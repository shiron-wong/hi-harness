import assert from 'node:assert/strict';
import test from 'node:test';
import { readFile, mkdtemp, rm } from 'node:fs/promises';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import {
  createEventService,
  createEventDecisionService,
} from '../../packages/events/dist/index.js';
import { openSqliteStorage } from '../../plugins/storage/sqlite/dist/index.js';
const fixture = JSON.parse(
  await readFile(new URL('../fixtures/decision/input.json', import.meta.url), 'utf8'),
);
const context = {
  scope: { tenantId: 'test', accountId: 'owner', agentId: 'agent' },
  principalId: 'owner',
  requestId: 'isolation',
  traceId: 'isolation',
};
const { batch_id: _id, events: _events, ...snapshot } = fixture;
async function storage(t) {
  const dataRoot = await mkdtemp(join(tmpdir(), 'hh-routing-isolation-'));
  const s = await openSqliteStorage({ dataRoot });
  t.after(async () => {
    await s.close();
    await rm(dataRoot, { recursive: true, force: true });
  });
  return s;
}

test('memory failure retries only the memory phase with frozen routing', async (t) => {
  const s = await storage(t);
  let routingCalls = 0,
    memoryCalls = 0,
    admitted = 0;
  const decision = createEventDecisionService({
    evaluate: async (c) => {
      if (c.memoryQuestions) {
        assert.equal(c.questions.length, 0);
        memoryCalls++;
        if (memoryCalls === 1) throw new Error('memory temporarily unavailable');
        return Object.fromEntries(c.memoryQuestions.map(({ id }) => [id, 'record']));
      }
      routingCalls++;
      return Object.fromEntries(c.questions.map(({ id }) => [id, 'record']));
    },
  });
  const service = createEventService({
    storage: s,
    snapshot: async () => snapshot,
    decision,
    memoryProfile: async () => 'USER_PROFILE_REFERENCE',
    onDecided: () => {
      admitted++;
    },
  });
  const r = await service.ingest(context, {
    ...fixture.events[0].event,
    request_id: 'memory-retry',
  });
  await service.processPending(context);
  const first = await service.get(context, r.eventId);
  assert.equal(first.evaluation.status, 'pending');
  const calls = routingCalls;
  await service.evaluate(context, r.eventId);
  const second = await service.get(context, r.eventId);
  assert.equal(second.evaluation.status, 'decided');
  assert.equal(second.memoryDecision.tag, 'record');
  assert.equal(routingCalls, calls);
  assert.equal(memoryCalls, 2);
  assert.equal(admitted, 1);
  assert.equal(second.delivery, undefined);
});

test('events with memory_policy=skip route normally without running memory worthiness decisions', async (t) => {
  const s = await storage(t);
  let routingCalls = 0,
    memoryCalls = 0;
  const decision = createEventDecisionService({
    supportsMemoryQuestion: true,
    evaluate: async (c) => {
      assert.equal(c.memoryQuestions?.length ?? 0, 0);
      assert.doesNotMatch(c.state, /memory_policy/);
      routingCalls++;
      return Object.fromEntries(c.questions.map(({ id }) => [id, 'record']));
    },
  });
  const service = createEventService({
    storage: s,
    snapshot: async () => snapshot,
    decision,
    memoryProfile: async () => {
      memoryCalls++;
      return 'USER_PROFILE_REFERENCE';
    },
  });
  const r = await service.ingest(context, {
    ...fixture.events[0].event,
    request_id: 'routine-snapshot',
    memory_policy: 'skip',
  });
  await service.processPending(context);
  const record = await service.get(context, r.eventId);
  assert.equal(record.evaluation.status, 'decided');
  assert.equal(record.memoryDecision, undefined);
  assert.ok(routingCalls >= 1);
  assert.equal(memoryCalls, 0);
});
