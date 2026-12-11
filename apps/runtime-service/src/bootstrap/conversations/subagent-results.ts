import { createHash } from 'node:crypto';
import { join } from 'node:path';
import { ApplicationError, dataScopeKey, type RequestContext } from '@hh/contracts';
import type { ConversationService } from '@hh/conversations';
import type { ConfiguredRuntimeHost, RuntimeSubagentActivity } from '@hh/runtime';
import type { SqliteStorageHandle } from '@hh/storage';
type RunResult = NonNullable<Awaited<ReturnType<ConfiguredRuntimeHost['readSubagentResult']>>>;
import { writePrivateTextFile } from '@hh/fs';
import { createPromptService } from '@hh/prompts';

type RecordValue = {
  activity: RuntimeSubagentActivity;
  context: RequestContext;
  pending: boolean;
  lastDeliveredRunId?: string;
  result?: RunResult;
  resultPath?: string;
  suppressed?: string;
};
const collection = 'runtime-subagent-results';
const baseRetryDelayMs = 5_000;
const maxRetryDelayMs = 60_000;
const contextKey = (context: RequestContext) =>
  JSON.stringify([dataScopeKey(context.scope), context.principalId, context.delegationRef ?? null]);
const queueKey = (context: RequestContext) =>
  JSON.stringify([dataScopeKey(context.scope), context.principalId]);
const digest = (value: string) => createHash('sha256').update(value).digest('hex');

/** 读写共用宿主身份分区，保持已有结果文件路径不变。 */
export function subagentResultDirectory(directory: string, context: RequestContext): string {
  return join(directory, digest(contextKey(context)));
}

/** Receipts outlive the parent Run; the existing conversation queue owns execution and dedup. */
export function createSubagentResults(options: {
  storage: SqliteStorageHandle;
  runtimes: Pick<ConfiguredRuntimeHost, 'readSubagentResult'> &
    Partial<Pick<ConfiguredRuntimeHost, 'historyRoute'>>;
  conversations: ConversationService;
  directory: string;
  modelUsage?: Pick<import('@hh/model-usage').ModelUsageService, 'record'>;
  onError(error: unknown): void;
}) {
  const contexts = new Map<string, RequestContext>();
  const draining = new Map<string, Promise<void>>();
  const retries = new Map<string, { activityId: string; attempts: number; nextRetryAt: number }>();
  let closed = false;
  const { storage, runtimes, conversations } = options;
  async function drain(context: RequestContext) {
    const key = queueKey(context);
    const generation = contexts.get(key);
    const existing = draining.get(key);
    if (existing) return existing;
    const work = (async () => {
      let cursor: string | undefined;
      let outstanding = false;
      do {
        const page = await storage.transaction(context, (tx) =>
          tx.list<RecordValue>(collection, { limit: 100, ...(cursor ? { cursor } : {}) }),
        );
        for (const row of page.items) {
          const record = row.value;
          if (!record.pending || record.context.principalId !== context.principalId) continue;
          const backoff = retries.get(row.id);
          if (
            backoff &&
            backoff.activityId === record.activity.activityId &&
            Date.now() < backoff.nextRetryAt
          ) {
            outstanding = true;
            continue;
          }
          try {
            const origin = record.context;
            const parent = await conversations
              .get(origin, record.activity.conversationId)
              .catch((error: unknown) => {
                if (error instanceof ApplicationError && error.code === 'not_found') return null;
                throw error;
              });
            if (!parent) {
              retries.delete(row.id);
              continue;
            }
            const nativeSession =
              record.activity.nativeSession ??
              (parent.purpose === 'history'
                ? parent.historySession
                  ? true
                  : ((await runtimes.historyRoute?.(
                      origin,
                      record.activity.profileId,
                      record.activity.parentThreadId,
                    )) ?? 'native') === 'native'
                : false);
            let missingThread = false;
            const result =
              record.result ??
              (await runtimes
                .readSubagentResult(
                  origin,
                  record.activity.profileId,
                  record.activity.childThreadId,
                  nativeSession
                    ? { nativeSession: true, parentThreadId: record.activity.parentThreadId }
                    : undefined,
                )
                .catch((error: unknown) => {
                  if (error instanceof ApplicationError && error.code === 'not_found') {
                    missingThread = true;
                    return null;
                  }
                  throw error;
                }));
            if (missingThread) {
              const terminalActivity =
                record.activity.kind === 'completed' || record.activity.kind === 'interrupted';
              let parentActive = false;
              if (!terminalActivity && record.activity.parentRunId) {
                const parentTurn = await conversations
                  .getRun(origin, record.activity.parentRunId)
                  .catch((error: unknown) => {
                    if (error instanceof ApplicationError && error.code === 'not_found')
                      return null;
                    throw error;
                  });
                parentActive =
                  parentTurn !== null &&
                  (parentTurn.state === 'queued' || parentTurn.state === 'running');
              }
              if (!parentActive) {
                retries.delete(row.id);
                await storage.transaction(origin, async (tx) => {
                  const current = await tx.get<RecordValue>(collection, row.id);
                  if (current?.value.activity.activityId === record.activity.activityId)
                    await tx.put(collection, {
                      id: row.id,
                      expectedRevision: current.revision,
                      value: {
                        ...current.value,
                        pending: false,
                        suppressed: 'result_unavailable',
                      },
                    });
                });
                continue;
              }
              outstanding = true;
              continue;
            }
            if (!result || result.status === 'unknown') {
              retries.delete(row.id);
              outstanding = true;
              continue;
            }
            if (result.nativeId === record.lastDeliveredRunId) {
              retries.delete(row.id);
              if (record.activity.kind === 'completed' || record.activity.kind === 'interrupted')
                await storage.transaction(origin, async (tx) => {
                  const current = await tx.get<RecordValue>(collection, row.id);
                  if (current?.value.activity.activityId === record.activity.activityId)
                    await tx.put(collection, {
                      id: row.id,
                      expectedRevision: current.revision,
                      value: { ...current.value, pending: false },
                    });
                });
              if (record.activity.kind !== 'completed' && record.activity.kind !== 'interrupted')
                outstanding = true;
              continue;
            }
            // Persist the full result before enqueueing. A crash retries the same delivery key.
            const path =
              record.resultPath ??
              join(
                subagentResultDirectory(options.directory, origin),
                digest(row.id + result.nativeId) + '.md',
              );
            await writePrivateTextFile(
              path,
              result.text || `Subagent ${result.status}; no final text.\n`,
            );
            const saved = await storage.transaction(origin, async (tx) => {
              const current = await tx.get<RecordValue>(collection, row.id);
              if (!current || !current.value.pending) return null;
              return tx.put(collection, {
                id: row.id,
                expectedRevision: current.revision,
                value: { ...current.value, result, resultPath: path },
              });
            });
            if (!saved) continue;
            // Native history confirms the child turn but does not report its usage.
            await options.modelUsage?.record(origin, {
              id:
                'subagent:' +
                digest(JSON.stringify([record.activity.childThreadId, result.nativeId])),
              scenario:
                parent.purpose === 'goal'
                  ? 'goal_chat'
                  : parent.purpose === 'history'
                    ? 'side_chat'
                    : 'main_chat',
              sessionId: parent.conversationId,
              title: parent.title,
              sequence: 1,
            });
            const goal = parent.goalId
              ? await storage.goals.get(origin.scope, parent.goalId)
              : null;
            if (goal?.state === 'paused') {
              outstanding = true;
              continue;
            }
            let suppressed = goal && goal.state !== 'active' ? 'goal_inactive' : undefined;
            if (record.activity.parentRunId) {
              const turn = await conversations.getRun(origin, record.activity.parentRunId);
              if (turn.state === 'cancelled') suppressed = 'parent_cancelled';
            }
            const id = 'subagent-' + digest(row.id + result.nativeId);
            if (!suppressed)
              await conversations.deliver(origin, {
                conversationId: parent.conversationId,
                clientMessageId: id,
                wake: 'now',
                displayText: '',
                sourceRef: `subagent:${record.activity.childThreadId}:${result.nativeId}`,
                trigger: {
                  kind: 'platform',
                  sourceId: id,
                  summary: 'Background subagent returned a result',
                },
                text: (
                  await createPromptService().render({
                    id: 'runtime.subagent-result',
                    version: '1.6.0',
                    variables: {
                      status: result.status,
                      resultPath: path,
                      origin: record.activity.userRequested
                        ? 'Continuation of a direct user delegation'
                        : 'Background work result',
                    },
                  })
                ).text,
              });
            await storage.transaction(origin, async (tx) => {
              const current = await tx.get<RecordValue>(collection, row.id);
              if (!current || current.value.result?.nativeId !== result.nativeId) return;
              await tx.put(collection, {
                id: row.id,
                expectedRevision: current.revision,
                value: {
                  ...current.value,
                  pending: current.value.activity.activityId !== saved.value.activity.activityId,
                  lastDeliveredRunId: result.nativeId,
                  ...(suppressed ? { suppressed } : {}),
                },
              });
            });
            retries.delete(row.id);
          } catch (error) {
            // One inaccessible child must not prevent other completed tasks from returning.
            const attempts =
              (backoff?.activityId === record.activity.activityId ? backoff.attempts : 0) + 1;
            retries.set(row.id, {
              activityId: record.activity.activityId,
              attempts,
              nextRetryAt:
                attempts < 2
                  ? 0
                  : Date.now() + Math.min(maxRetryDelayMs, baseRetryDelayMs * 2 ** (attempts - 2)),
            });
            outstanding = true;
            options.onError(error);
          }
        }
        cursor = page.nextCursor;
      } while (cursor && !closed);
      if (!outstanding && contexts.get(key) === generation) contexts.delete(key);
    })();
    draining.set(key, work);
    try {
      await work;
    } finally {
      draining.delete(key);
    }
  }
  const timer = setInterval(() => {
    for (const context of contexts.values()) void drain(context).catch(options.onError);
  }, 5000);
  timer.unref();
  return {
    async observe(context: RequestContext, activity: RuntimeSubagentActivity) {
      if (closed) return;
      contexts.set(queueKey(context), structuredClone(context));
      const id = digest(
        activity.profileId + ':' + activity.parentThreadId + ':' + activity.childThreadId,
      );
      await storage.transaction(context, async (tx) => {
        const existing = await tx.get<RecordValue>(collection, id);
        if (existing?.value.activity.activityId === activity.activityId) return;
        retries.delete(id);
        await tx.put(collection, {
          id,
          expectedRevision: existing?.revision ?? null,
          value: {
            context: existing?.value.context ?? context,
            activity: {
              ...activity,
              userRequested:
                activity.userRequested ?? existing?.value.activity.userRequested ?? false,
              ...(activity.nativeSession || existing?.value.activity.nativeSession
                ? { nativeSession: true }
                : {}),
              ...(!activity.parentRunId && existing?.value.activity.parentRunId
                ? { parentRunId: existing.value.activity.parentRunId }
                : {}),
            },
            pending: true,
            ...(existing?.value.lastDeliveredRunId
              ? { lastDeliveredRunId: existing.value.lastDeliveredRunId }
              : {}),
          },
        });
      });
      if (activity.kind === 'completed' || activity.kind === 'interrupted') await drain(context);
    },
    async resume(context: RequestContext) {
      if (closed) return;
      contexts.set(queueKey(context), structuredClone(context));
      await drain(context);
    },
    isIdle() {
      return contexts.size === 0 && draining.size === 0;
    },
    async close() {
      closed = true;
      clearInterval(timer);
      await Promise.allSettled(draining.values());
    },
  };
}
