import assert from 'node:assert/strict';
import test from 'node:test';
import { createMemoryService } from '@hh/memory/generation';
import { createMemoryProcessing } from '../dist/bootstrap/memory/memory-processing.js';

const context = {
  scope: { tenantId: 't', accountId: 'a', agentId: 'g' },
  principalId: 'a',
  requestId: 'r',
  traceId: 'r',
};

function createInMemoryStorage() {
  const tables = new Map();
  const table = (name) => {
    let map = tables.get(name);
    if (!map) {
      map = new Map();
      tables.set(name, map);
    }
    return map;
  };
  return {
    tables,
    transaction: async (_context, operation) =>
      operation({
        get: async (collection, id) => table(collection).get(id) ?? null,
        list: async (collection) => ({ items: [...table(collection).values()] }),
        put: async (collection, { id, expectedRevision, value }) => {
          const current = table(collection).get(id);
          assert.equal(expectedRevision, current?.revision ?? null);
          const row = { id, revision: (current?.revision ?? 0) + 1, value };
          table(collection).set(id, row);
          return row;
        },
        delete: async (collection, id) => {
          table(collection).delete(id);
        },
      }),
  };
}

test('memoryProcessing.close() aborts in-flight model generation and keeps queued events for retry', async () => {
  const storage = createInMemoryStorage();
  const eventTime = '2026-01-01T00:00:00.000Z';
  const eventRecord = {
    eventId: 'evt-abort-1',
    received: {
      receive_timestamp: eventTime,
      event: {
        timestamp: eventTime,
        client: { app: 'mail', detail: {} },
        body: 'Project kickoff is moved to Tuesday morning.',
      },
    },
    evaluation: {
      status: 'decided',
      decisions: [{ tag: 'do' }],
    },
  };
  await storage.transaction(context, async (tx) => {
    await tx.put('events', { id: eventRecord.eventId, expectedRevision: null, value: eventRecord });
    await tx.put('memory-event-queue', {
      id: eventRecord.eventId,
      expectedRevision: null,
      value: { eventId: eventRecord.eventId, received: eventRecord.received },
    });
  });

  let startedResolve;
  const generateStarted = new Promise((resolve) => {
    startedResolve = resolve;
  });
  let observedSignal;

  const model = {
    model: 'test-model',
    contextWindow: 128_000,
    generate: (_ctx, _request, options) =>
      new Promise((_resolve, reject) => {
        observedSignal = options?.signal;
        startedResolve();
        if (options?.signal?.aborted) {
          reject(options.signal.reason);
          return;
        }
        options?.signal?.addEventListener('abort', () => reject(options.signal.reason), {
          once: true,
        });
      }),
  };

  const processing = createMemoryProcessing({
    storage,
    model,
    conversations: {
      changes: async () => ({ cursor: 'c1', changes: [], hasMore: false }),
      history: async () => ({ items: [] }),
      syncCursor: async () => 'c1',
      list: async () => [],
      get: async () => {
        throw new Error('unexpected_conversation_get');
      },
    },
  });

  processing.resume(context);
  await generateStarted;
  assert.ok(observedSignal, 'expected AbortSignal to be passed to model.generate');
  assert.equal(observedSignal.aborted, false);

  const startedClose = Date.now();
  await processing.close();
  assert.ok(Date.now() - startedClose < 1000, 'expected close() to return promptly once aborted');
  assert.equal(observedSignal.aborted, true);

  const remaining = await storage.transaction(context, (tx) =>
    tx.get('memory-event-queue', eventRecord.eventId),
  );
  assert.ok(remaining, 'expected aborted event to remain in memory-event-queue for retry');
});

test('memoryProcessing skips enqueueing and draining events marked with memory_policy=skip', async () => {
  const storage = createInMemoryStorage();
  const eventTime = '2026-01-01T00:00:00.000Z';
  const skippedRecord = {
    eventId: 'evt-skip-snapshot',
    received: {
      receive_timestamp: eventTime,
      event: {
        request_id: 'snapshot:1',
        timestamp: eventTime,
        client: { os: 'service', app: 'channel.approvals', detail: {} },
        body: 'Hourly routine approval snapshot',
        memory_policy: 'skip',
      },
    },
    evaluation: {
      status: 'decided',
      decisions: [{ tag: 'do' }],
    },
  };
  let generated = 0;
  const processing = createMemoryProcessing({
    storage,
    model: {
      model: 'test-model',
      contextWindow: 128_000,
      generate: async () => {
        generated++;
        return { output: { memories: [], supersede: [], conflicts: [], promote: [] } };
      },
    },
    conversations: {
      changes: async () => ({ cursor: 'c1', changes: [], hasMore: false }),
      history: async () => ({ items: [] }),
      syncCursor: async () => 'c1',
      list: async () => [],
      get: async () => {
        throw new Error('unexpected_conversation_get');
      },
    },
  });

  await storage.transaction(context, async (tx) => {
    await tx.put('events', {
      id: skippedRecord.eventId,
      expectedRevision: null,
      value: skippedRecord,
    });
    await processing.enqueueEvent(tx, skippedRecord);
  });

  const queued = await storage.transaction(context, (tx) =>
    tx.get('memory-event-queue', skippedRecord.eventId),
  );
  assert.equal(queued, null);
  assert.equal(generated, 0);
  await processing.close();
});

test('MemoryService.generate propagates AbortSignal to candidate adjudication and skips batch commit', async () => {
  const storage = createInMemoryStorage();
  const controller = new AbortController();
  let calls = 0;

  const model = {
    model: 'test-model',
    contextWindow: 128_000,
    generate: async (_ctx, request, options) => {
      calls += 1;
      assert.equal(options?.signal, controller.signal);
      if (calls === 1) {
        return {
          output: {
            memories: [
              {
                key: 'k1',
                type: 'observation',
                certainty: 'confirmed',
                applicability: 'user',
                title: 'Tuesday kickoff',
                content: 'Project kickoff is moved to Tuesday morning.',
                originalTime: null,
                occurredAt: null,
                validFrom: null,
                validTo: null,
                uncertainty: null,
                evidence: [
                  {
                    sourceId: 'event:evt-adjudicate-1',
                    quote: 'Project kickoff is moved to Tuesday morning.',
                  },
                ],
              },
            ],
            supersede: [],
            conflicts: [],
            promote: [],
          },
        };
      }
      assert.ok(request.adjudication, 'expected second call to be candidate adjudication');
      return await new Promise((_resolve, reject) => {
        options?.signal?.addEventListener('abort', () => reject(options.signal.reason), {
          once: true,
        });
        controller.abort(new Error('shutdown_requested'));
      });
    },
  };

  const memory = createMemoryService(storage, model);
  await assert.rejects(
    memory.generate(
      context,
      {
        environment: {
          now: '2026-01-01T00:00:00.000Z',
          timezone: 'UTC',
          user: 'alice',
          goals: [],
        },
        events: [
          {
            sourceId: 'event:evt-adjudicate-1',
            role: 'event',
            origin: 'event',
            sourceTime: '2026-01-01T00:00:00.000Z',
            receivedAt: '2026-01-01T00:00:00.000Z',
            timezone: 'UTC',
            text: 'Project kickoff is moved to Tuesday morning.',
          },
        ],
        sessions: [],
      },
      { signal: controller.signal },
    ),
    /shutdown_requested/,
  );

  assert.equal(calls, 2);
  const committedBatches = await storage.transaction(context, (tx) => tx.list('memory-batches'));
  assert.equal(committedBatches.items.length, 0);
});
