import { randomUUID } from 'node:crypto';
import { withModelUsageSource } from '@hh/model-usage';
import {
  ApplicationError,
  backgroundPauseFor,
  type BackgroundPause,
  dataScopeKey,
  hostTimezone,
  type EventRecord,
  type MessageView,
  type RequestContext,
} from '@hh/contracts';
import { createLogger } from '@hh/observability';
import {
  createMemoryService,
  createMemoryGenerationProjection,
  memorySourceFromEvent,
  type MemoryGenerationProjection,
  type MemoryEmbeddingConfig,
  type MemoryModel,
} from '@hh/memory/generation';
import type { MemoryService as RecallStore } from '@hh/memory';
import type { ConversationService } from '@hh/conversations';
import type { StorageService, StorageTransaction, StoredRecord } from '@hh/storage';
import { startLoop, type LoopHandle } from '../events/event-processing.js';

/** 巡检间隔：默认 60s 扫一次会话变更流；不做产品配置项，仅留环境变量便于本地联调。 */
const DEFAULTS = {
  sweepMs: 60_000,
  sessionMs: 15 * 60_000,
  eventMs: 15 * 60_000,
};
/** 事件信源每批最大条数。 */
const EVENT_BATCH_LIMIT = 20;
const STATE_ID = 'current';

/**
 * 每个会话的记忆生成进度：batchedSeq 是已进批提交的持久水位（0 表示会话历史从未进批），
 * historyPending 表示上次已触发的会话历史尚未读完，其余字段统计新到消息。
 */
interface ConversationPending {
  batchedSeq: number;
  historyPending?: boolean;
  lastSeq: number;
  lastAt: number;
  windowStartedAt?: number;
  nextWindowStartedAt?: number;
  batch?: { token: string; endSeq: number; retryAt: number };
  oldestEventAt: number | null;
  queries: number;
  eventCount: number;
}

interface MemoryProcessingState {
  cursor: string;
  conversations: Record<string, ConversationPending>;
}

type PendingMemoryEvent = Pick<EventRecord, 'eventId' | 'received'> & {
  /** 保持在途批次的成员不变，使生成服务可以复用已提交批次。 */
  batch?: { id: string; retryAt: number };
};

function eventAdmittedToMemory(record: EventRecord) {
  if (record.received.event.memory_policy === 'skip') return false;
  return (
    record.evaluation?.status === 'decided' &&
    (record.memoryDecision?.tag === 'record' ||
      record.evaluation.decisions.some(({ tag }) => tag === 'do' || tag === 'wait'))
  );
}

async function listPendingEvents(storage: StorageService, context: RequestContext) {
  const records: StoredRecord<PendingMemoryEvent>[] = [];
  let cursor: string | undefined;
  do {
    const page = await storage.transaction(
      context,
      (tx) =>
        tx.list<PendingMemoryEvent>('memory-event-queue', {
          limit: 100,
          ...(cursor ? { cursor } : {}),
        }),
      { stream: 'events' },
    );
    // Recheck legacy raw queue entries too, so deployment cannot bypass admission.
    for (const item of page.items) {
      const event = await storage.transaction(
        context,
        (tx) => tx.get<EventRecord>('events', item.id),
        { stream: 'events' },
      );
      if (!event) throw new Error('memory_event_source_missing');
      if (eventAdmittedToMemory(event.value)) records.push(item);
      else if (
        event.value.expiredAt ||
        event.value.evaluation?.status === 'decided' ||
        event.value.evaluation?.status === 'discarded'
      )
        await storage.transaction(context, (tx) => tx.delete('memory-event-queue', item.id), {
          stream: 'events',
        });
    }

    cursor = page.nextCursor;
  } while (cursor);
  return records;
}

function selectEventBatch(
  records: StoredRecord<PendingMemoryEvent>[],
  now: number,
  windowMs: number,
) {
  const ordered = records.sort(
    (a, b) =>
      a.value.received.receive_timestamp.localeCompare(b.value.received.receive_timestamp) ||
      a.id.localeCompare(b.id),
  );
  const waiting = ordered.filter(({ value }) => !value.batch);
  const windowEndsAt = waiting.length
    ? Date.parse(waiting[0]!.value.received.receive_timestamp) + windowMs
    : Infinity;
  const retries = ordered
    .flatMap(({ value }) => (value.batch ? [value.batch] : []))
    .sort((a, b) => a.retryAt - b.retryAt);
  const retry = retries[0];
  if (retry && retry.retryAt <= now && retry.retryAt <= windowEndsAt)
    return ordered.filter(({ value }) => value.batch?.id === retry.id);
  if (windowEndsAt > now) return [];
  return waiting
    .filter(({ value }) => Date.parse(value.received.receive_timestamp) <= windowEndsAt)
    .slice(0, EVENT_BATCH_LIMIT);
}

function emptyConversationState(): ConversationPending {
  return {
    batchedSeq: 0,
    lastSeq: 0,
    lastAt: 0,
    oldestEventAt: null,
    queries: 0,
    eventCount: 0,
  };
}

/**
 * 记忆信源：用户/助手对话消息，以及事件投递生成的 system 消息（origin=event）。
 * 其余 system 记录（内部状态、跨会话同步）不进批次，避免与其他会话重复生成。
 */
function isMemorySource(m: MessageView, includeEventMessages = true): boolean {
  return m.role !== 'system' || (includeEventMessages && m.origin === 'event');
}

/** 环境变量以秒为单位；缺省值直接以毫秒传入。 */
function readIntEnv(name: string, fallbackMs: number, minSeconds: number): number {
  const raw = process.env[name];
  if (!raw) return fallbackMs;
  const value = Number(raw);
  return Number.isFinite(value) && value >= minSeconds ? value * 1000 : fallbackMs;
}

export function createMemoryProcessing(deps: {
  flushProfileProjections?(context: RequestContext, allowOrganization: boolean): Promise<void>;
  canStartBackground?: import('@hh/contracts').BackgroundAdmissionCheck;
  storage: StorageService;
  conversations: Pick<ConversationService, 'changes' | 'history' | 'syncCursor' | 'list' | 'get'>;
  username?: (context: RequestContext) => Promise<string | undefined>;
  model: MemoryModel;
  /** Live account/Agent relevance data; it is background, never extraction evidence. */
  importanceContext?: (context: RequestContext) => Promise<{
    goals: string[];
    enterpriseContext?: string;
  }>;
  /** 每个会话归属 Agent 的记忆 wiki 目录；缺省不落 wiki 文件。 */
  wikiRoot?: (context: RequestContext) => Promise<string>;
  /** 每个会话归属 Agent 的 USER.md；缺省关闭晋升。 */
  userFile?: (context: RequestContext) => Promise<string | undefined>;
  /** OpenAI 兼容 embeddings 配置；缺省不做向量同步。 */
  embedding?: MemoryEmbeddingConfig;
  /** Desktop fallback that keeps vector recall available without a remote service. */
  localEmbedding?: boolean;
  /** Raw events are extracted before Decision; later delivery messages must not duplicate them. */
  rawEvents?: boolean;
  recallProjection?: MemoryGenerationProjection;
  recallStore?: RecallStore;
}) {
  const log = createLogger('memory-processing');
  const { model } = deps;
  const shutdown = new AbortController();
  const projection =
    deps.recallProjection ??
    (deps.recallStore && createMemoryGenerationProjection(deps.storage, deps.recallStore));

  const sweepMs = readIntEnv('HH_MEMORY_SWEEP_SECONDS', DEFAULTS.sweepMs, 10);
  const sessionMs = readIntEnv('HH_MEMORY_SESSION_SECONDS', DEFAULTS.sessionMs, 60);
  const eventMs = readIntEnv('HH_MEMORY_EVENT_SECONDS', DEFAULTS.eventMs, 60);

  async function drainChanges(context: RequestContext): Promise<MemoryProcessingState> {
    try {
      return await consumeChanges(context);
    } catch (error) {
      if (!(error instanceof ApplicationError) || error.code !== 'cursor_expired') throw error;
      // 变更流只保留最近一段记录，落后太多只能放弃过期计数重新对齐；
      // batchedSeq 水位不受影响，缺口由下一批 history 从水位处补齐。
      return rebaseCursor(context);
    }
  }

  async function consumeChanges(context: RequestContext): Promise<MemoryProcessingState> {
    // 事务回调内只做同步 KV 读写；conversations 自开存储事务，共用单连接队列，
    // 在事务内调用会互相等待造成死锁，必须全部移到事务外。
    const saved = await deps.storage.transaction(context, (tx) =>
      tx.get<MemoryProcessingState>('memory-processing', STATE_ID),
    );
    const state: MemoryProcessingState = saved?.value ?? { cursor: '', conversations: {} };
    if (!state.cursor) return rebaseCursor(context);
    let cursor = state.cursor;
    let pages = 0;
    let hasMore = true;
    while (hasMore && pages < 50) {
      const page = await deps.conversations.changes(context, cursor, 200);
      for (const change of page.changes) {
        if (change.type !== 'message.created') continue;
        const m = change.message;
        if (!isMemorySource(m, !deps.rawEvents)) continue;
        const pending = state.conversations[m.conversationId] ?? emptyConversationState();
        if (m.seq <= pending.batchedSeq) continue;
        const sourceAt =
          Math.floor(Math.min(Date.now(), Date.parse(m.createdAt)) / sessionMs) * sessionMs;
        if (pending.lastSeq <= pending.batchedSeq) pending.windowStartedAt = sourceAt;
        else pending.windowStartedAt ??= pending.lastAt || sourceAt;
        if (pending.batch && m.seq > pending.batch.endSeq) pending.nextWindowStartedAt ??= sourceAt;
        pending.lastSeq = Math.max(pending.lastSeq, m.seq);
        pending.lastAt = Math.max(pending.lastAt, Date.parse(m.createdAt));
        if (m.role === 'user') pending.queries += 1;
        if (m.origin === 'event') {
          pending.eventCount += 1;
          pending.oldestEventAt =
            pending.oldestEventAt === null
              ? Date.parse(m.createdAt)
              : Math.min(pending.oldestEventAt, Date.parse(m.createdAt));
        }
        state.conversations[m.conversationId] = pending;
      }
      cursor = page.cursor;
      hasMore = page.hasMore;
      pages += 1;
    }
    state.cursor = cursor;
    await deps.storage.transaction(context, (tx) =>
      tx.put('memory-processing', {
        id: STATE_ID,
        expectedRevision: saved?.revision ?? null,
        value: state,
      }),
    );
    return state;
  }

  async function rebaseCursor(context: RequestContext): Promise<MemoryProcessingState> {
    // Read the head first so concurrent arrivals remain visible in the next changes scan.
    const head = await deps.conversations.syncCursor(context);
    const conversations = await deps.conversations.list(context);
    return deps.storage.transaction(context, async (tx) => {
      const record = await tx.get<MemoryProcessingState>('memory-processing', STATE_ID);
      const state: MemoryProcessingState = record?.value ?? { cursor: '', conversations: {} };
      state.cursor = head;
      for (const { conversationId } of conversations) {
        const pending = state.conversations[conversationId] ?? emptyConversationState();
        pending.historyPending = true;
        state.conversations[conversationId] = pending;
      }
      await tx.put('memory-processing', {
        id: STATE_ID,
        expectedRevision: record?.revision ?? null,
        value: state,
      });
      return state;
    });
  }

  async function sweep(context: RequestContext) {
    if (shutdown.signal.aborted) return;
    const now = Date.now();
    try {
      await projection?.flush(context);
    } catch (error) {
      log.error('memory_processing.projection_pending', { error });
    }
    let pause: BackgroundPause | undefined;
    try {
      pause = backgroundPauseFor(await deps.canStartBackground?.(context));
    } catch (error) {
      pause = { reason: 'background_budget_unavailable' };
      log.error('memory_processing.budget_unavailable', { error });
    }
    try {
      await deps.flushProfileProjections?.(context, !pause && !shutdown.signal.aborted);
    } catch (error) {
      log.error('memory_processing.profile_projection_pending', { error });
    }
    if (pause) {
      // Continue tracking source changes while extraction is paused; do not lose the
      // first baseline or advance any generated-batch watermark.
      await drainChanges(context);
      return;
    }
    if (shutdown.signal.aborted) return;
    const queuedEvents = await listPendingEvents(deps.storage, context);
    if (shutdown.signal.aborted) return;
    const eventRecords = selectEventBatch(queuedEvents, now, eventMs);
    log.info('memory_processing.queue_scan', {
      queuePendingCount: queuedEvents.length,
      dueCount: eventRecords.length,
      eventMs,
      batchLimit: EVENT_BATCH_LIMIT,
      queueState: eventRecords.length ? 'due' : queuedEvents.length ? 'waiting' : 'empty',
    });
    const first = eventRecords[0];
    if (first) {
      const batch = { id: first.value.batch?.id ?? first.id, retryAt: Date.now() + eventMs };
      await deps.storage.transaction(
        context,
        async (tx) => {
          for (const record of eventRecords)
            await tx.put<PendingMemoryEvent>('memory-event-queue', {
              id: record.id,
              expectedRevision: record.revision,
              value: { ...record.value, batch },
            });
        },
        { stream: 'events' },
      );
      const eventStarted = Date.now();
      log.info('memory_processing.generation_started', {
        source: 'event',
        triggeredAt: new Date(eventStarted).toISOString(),
        windowMs: eventMs,
        retry: Boolean(first.value.batch),
        eventCount: eventRecords.length,
        sourceIds: eventRecords.map((record) => `event:${record.value.eventId}`),
        queueState: 'reserved',
      });
      try {
        await generateForEvents(context, eventRecords, eventStarted);
      } catch (error) {
        if (shutdown.signal.aborted) {
          log.info('memory_processing.generate_aborted', {
            source: 'event',
            eventCount: eventRecords.length,
            sourceIds: eventRecords.map((record) => `event:${record.value.eventId}`),
            queueState: 'retained_for_retry',
            elapsedMs: Date.now() - eventStarted,
          });
          return;
        }
        log.error('memory_processing.generate_failed', {
          code: 'unavailable',
          source: 'event',
          eventCount: eventRecords.length,
          sourceIds: eventRecords.map((record) => `event:${record.value.eventId}`),
          queueState: 'retained_for_retry',
          elapsedMs: Date.now() - eventStarted,
          error,
        });
      }
    }

    if (shutdown.signal.aborted) return;
    // Raw events must not wait behind the conversation change stream.  The
    // desktop collector can keep that stream busy while external events
    // are already durable in memory-event-queue.
    const state = await drainChanges(context);
    if (shutdown.signal.aborted) return;
    const due = Object.entries(state.conversations).filter(([, pending]) => {
      if (pending.batch) return now >= pending.batch.retryAt;
      return (
        pending.historyPending ||
        (pending.lastSeq > pending.batchedSeq &&
          now >= (pending.windowStartedAt ?? pending.lastAt) + sessionMs) ||
        (pending.oldestEventAt !== null && now >= pending.oldestEventAt + eventMs)
      );
    });
    for (const [conversationId, pending] of due) {
      if (shutdown.signal.aborted) return;
      const started = Date.now();
      try {
        await generateForConversation(context, conversationId, pending, started);
      } catch (error) {
        if (shutdown.signal.aborted) {
          log.info('memory_processing.generate_aborted', {
            source: 'session',
            conversationId,
            elapsedMs: Date.now() - started,
          });
          return;
        }
        log.error('memory_processing.generate_failed', {
          code: 'unavailable',
          conversationId,
          elapsedMs: Date.now() - started,
          error,
        });
      }
    }
  }

  async function generateForConversation(
    context: RequestContext,
    conversationId: string,
    pending: ConversationPending,
    started: number,
  ) {
    if (shutdown.signal.aborted) return;
    if (backgroundPauseFor(await deps.canStartBackground?.(context))) return;
    // 拉取该会话上个批次之后的所有消息，构成增量批次。
    const messages: MessageView[] = [];
    let afterSeq = pending.batchedSeq;
    const retry = pending.batch;
    const upperSeq = retry?.endSeq ?? (pending.historyPending ? Infinity : pending.lastSeq);
    let historyPending = false;
    for (let pages = 0; pages < 50; pages += 1) {
      const page = await deps.conversations.history(context, conversationId, {
        afterSeq,
        limit: 100,
      });
      for (const m of page.items) {
        if (m.seq > upperSeq) break;
        if (isMemorySource(m, !deps.rawEvents)) messages.push(m);
        afterSeq = Math.max(afterSeq, m.seq);
      }
      historyPending = Boolean(page.nextCursor) && page.items.length > 0;
      if (!historyPending || afterSeq >= upperSeq) break;
    }
    const batchEndSeq = afterSeq;
    if (retry && retry.endSeq !== batchEndSeq)
      throw new Error('memory_session_batch_source_missing');
    const token = randomUUID();
    const reservation = await deps.storage.transaction(context, async (tx) => {
      const record = await tx.get<MemoryProcessingState>('memory-processing', STATE_ID);
      const current = record?.value.conversations[conversationId];
      if (
        !record ||
        !current ||
        current.batchedSeq !== pending.batchedSeq ||
        (current.batch && current.batch.retryAt > started)
      )
        return false;
      current.batch = { token, endSeq: batchEndSeq, retryAt: started + sessionMs };
      await tx.put('memory-processing', {
        id: STATE_ID,
        expectedRevision: record.revision,
        value: record.value,
      });
      return true;
    });
    if (!reservation) return;
    const heartbeat = messages.length
      ? setInterval(
          () => {
            if (shutdown.signal.aborted) return;
            void deps.storage
              .transaction(context, async (tx) => {
                const record = await tx.get<MemoryProcessingState>('memory-processing', STATE_ID);
                const batch = record?.value.conversations[conversationId]?.batch;
                if (!record || batch?.token !== token) return;
                batch.retryAt = Date.now() + sessionMs;
                await tx.put('memory-processing', {
                  id: STATE_ID,
                  expectedRevision: record.revision,
                  value: record.value,
                });
              })
              .catch((error) =>
                log.error('memory_processing.lease_renewal_failed', { conversationId, error }),
              );
          },
          Math.min(sweepMs, sessionMs / 3),
        ).unref()
      : undefined;
    try {
      if (messages.length) {
        const sourceIds = messages.map((message) => `message:${message.messageId}`);
        log.info('memory_processing.generation_started', {
          source: 'session',
          conversationId,
          messageCount: messages.length,
          sourceIds,
          batchedSeq: pending.batchedSeq,
          batchEndSeq,
          triggeredAt: new Date(started).toISOString(),
          windowStartedAt: pending.windowStartedAt ?? pending.lastAt,
          windowMs: sessionMs,
          retry: Boolean(retry),
        });
        const userFile = deps.userFile ? await deps.userFile(context) : undefined;
        const memory = createMemoryService(deps.storage, model, {
          ...(deps.wikiRoot ? { wikiDir: await deps.wikiRoot(context) } : {}),
          ...(userFile ? { userFile } : {}),
          ...(deps.embedding ? { embedding: deps.embedding } : {}),
          ...(deps.localEmbedding ? { localEmbedding: true } : {}),
          ...(projection ? { recallProjection: projection } : {}),
        });
        const conversation = await deps.conversations.get(context, conversationId);
        const sessions = [
          {
            conversationId,
            messages: messages.map((m) => ({
              sourceId: `message:${m.messageId}`,
              conversationId,
              role: (m.origin === 'event'
                ? 'event'
                : m.role === 'assistant'
                  ? 'assistant'
                  : 'user') as 'event' | 'assistant' | 'user',
              sourceTime: m.createdAt,
              receivedAt: m.createdAt,
              timezone: hostTimezone(),
              text: m.text,
              // 对话消息标记为 session 信源，事件消息保留 event，供 wiki 溯源 frontmatter 使用。
              origin: (m.origin ?? 'session') as 'event' | 'session' | 'platform',
              preferenceEligible:
                m.role === 'user' && !m.origin && !m.cardResponse && !m.userInputReply,
              ...(m.sourceRef ? { sourceRef: m.sourceRef } : {}),
              ...(conversation.goalId ? { goalId: conversation.goalId } : {}),
            })),
          },
        ];
        if (shutdown.signal.aborted) return;
        const result = await memory.generate(
          context,
          {
            environment: {
              now: new Date().toISOString(),
              timezone: hostTimezone(),
              user: deps.username
                ? ((await deps.username(context)) ?? context.principalId)
                : context.principalId,
              goals: [],
              ...(await deps.importanceContext?.(context)),
            },
            events: [],
            sessions,
          },
          { signal: shutdown.signal },
        );
        log.info('memory_processing.batch_done', {
          code: 'ok',
          source: 'session',
          conversationId,
          messageCount: messages.length,
          sourceIds,
          batchEndSeq,
          created: result.created,
          reused: result.reused,
          updated: result.updated ?? 0,
          elapsedMs: Date.now() - started,
        });
      }
      // 大会话超过单次读取上限时，下一轮从持久水位继续补齐。
      await commitBatch(
        context,
        conversationId,
        token,
        batchEndSeq,
        historyPending && (pending.historyPending || afterSeq < upperSeq),
      );
    } finally {
      clearInterval(heartbeat);
    }
  }

  async function generateForEvents(
    context: RequestContext,
    records: StoredRecord<PendingMemoryEvent>[],
    started: number,
  ) {
    if (shutdown.signal.aborted) return;
    const events = records.map(({ value }) => memorySourceFromEvent(value, hostTimezone()));
    const userFile = deps.userFile ? await deps.userFile(context) : undefined;
    const memory = createMemoryService(deps.storage, model, {
      ...(deps.wikiRoot ? { wikiDir: await deps.wikiRoot(context) } : {}),
      ...(userFile ? { userFile } : {}),
      ...(deps.embedding ? { embedding: deps.embedding } : {}),
      ...(deps.localEmbedding ? { localEmbedding: true } : {}),
      ...(projection ? { recallProjection: projection } : {}),
    });
    if (shutdown.signal.aborted) return;
    const result = await memory.generate(
      context,
      {
        environment: {
          now: new Date().toISOString(),
          timezone: hostTimezone(),
          user: deps.username
            ? ((await deps.username(context)) ?? context.principalId)
            : context.principalId,
          goals: [],
          ...(await deps.importanceContext?.(context)),
        },
        events,
        sessions: [],
      },
      { signal: shutdown.signal },
    );
    log.info('memory_processing.batch_done', {
      code: 'ok',
      source: 'event',
      eventCount: records.length,
      sourceIds: events.map((event) => event.sourceId),
      elapsedMs: Date.now() - started,
      created: result.created,
      reused: result.reused,
      updated: result.updated ?? 0,
    });
    log.info('memory_processing.queue_consume_started', {
      eventCount: records.length,
      sourceIds: events.map((event) => event.sourceId),
      queueState: 'generated',
    });
    await deps.storage.transaction(
      context,
      async (tx) => {
        for (const record of records) await tx.delete('memory-event-queue', record.id);
      },
      { stream: 'events' },
    );
    log.info('memory_processing.queue_consumed', {
      eventCount: records.length,
      sourceIds: events.map((event) => event.sourceId),
      deletedCount: records.length,
      queueState: 'deleted_after_commit',
    });
  }

  /** 推进批次水位并清零计数；并发提交只前进不后退。 */
  async function commitBatch(
    context: RequestContext,
    conversationId: string,
    token: string,
    batchEndSeq: number,
    historyPending: boolean,
  ) {
    await deps.storage.transaction(context, async (tx) => {
      const record = await tx.get<MemoryProcessingState>('memory-processing', STATE_ID);
      const state = record?.value;
      if (!state) throw new Error('memory_processing_state_missing');
      const current = state.conversations[conversationId];
      if (current?.batch?.token !== token) return;
      delete current.batch;
      current.batchedSeq = batchEndSeq;
      current.historyPending = historyPending;
      current.lastSeq = Math.max(current.lastSeq, current.batchedSeq);
      current.queries = 0;
      current.eventCount = 0;
      current.oldestEventAt = null;
      if (current.lastSeq <= batchEndSeq) delete current.windowStartedAt;
      else
        current.windowStartedAt =
          current.nextWindowStartedAt ??
          Math.floor(Math.min(Date.now(), current.lastAt) / sessionMs) * sessionMs;
      delete current.nextWindowStartedAt;
      await tx.put('memory-processing', {
        id: STATE_ID,
        expectedRevision: record?.revision ?? null,
        value: state,
      });
    });
  }

  const handles = new Map<string, LoopHandle>();

  return {
    resume(context: RequestContext) {
      if (shutdown.signal.aborted) return;
      const key = JSON.stringify([dataScopeKey(context.scope), context.principalId]);
      if (handles.has(key)) return;
      const scan = () => withModelUsageSource(context, 'background', () => sweep(context));
      handles.set(key, startLoop(scan, sweepMs, 'from-start', 'memory-processing'));
    },
    async close() {
      shutdown.abort();
      await Promise.all([...handles.values()].map((handle) => handle.stop()));
      handles.clear();
    },
    async enqueueEvent(tx: StorageTransaction, record: EventRecord) {
      // Internal scheduler prompts are control signals, not user event facts.
      if (record.received.event.client.app === 'hh.scheduler') return;
      if (!eventAdmittedToMemory(record)) return;
      if (await tx.get('memory-event-admissions', record.eventId)) return;
      await tx.put('memory-event-admissions', {
        id: record.eventId,
        expectedRevision: null,
        value: true,
      });

      const inserted = !(await tx.get<PendingMemoryEvent>('memory-event-queue', record.eventId));
      if (inserted)
        await tx.put<PendingMemoryEvent>('memory-event-queue', {
          id: record.eventId,
          expectedRevision: null,
          value: { eventId: record.eventId, received: record.received },
        });
      log.info('memory_processing.queue_enqueued', {
        eventId: record.eventId,
        inserted,
        queueState: inserted ? 'pending' : 'already_pending',
        receivedAt: record.received.receive_timestamp,
        bodyBytes: Buffer.byteLength(JSON.stringify(record.received.event.body), 'utf8'),
      });
    },
  };
}
