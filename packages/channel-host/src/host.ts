import {
  ChannelError,
  channelIdentitySchema,
  channelSettingsChangeSchema,
  type ChannelPresentation,
  dataScopeKey,
  EventSchema,
  type Event,
  type ChannelAdapter,
  type ChannelConnection,
  type ChannelIdentity,
  type ChannelPreparationProgress,
  type ToolDefinition,
  type RequestContext,
  type JsonValue,
  type AuthorizationFlow,
  type AuthorizationStatus,
  type ChannelSyncStatus,
  type ChannelErrorCode,
} from '@hh/contracts';
import { singleApplication, type ChannelRegistration } from '@hh/plugin-sdk';
import { randomUUID, createHash } from 'node:crypto';
import { createLogger } from '@hh/observability';
import { setTimeout as delay } from 'node:timers/promises';
import type { ChannelHost } from './api.js';
import type { ChannelHostDependencies } from './ports.js';

type Active = {
  owner: RequestContext;
  ingressKey?: string;
  adapter: ChannelAdapter;
  abort: AbortController;
  connection: ChannelConnection;
  calls: Set<Promise<unknown>>;
  syncs: Map<string, Promise<void>>;
  statuses: Map<string, ChannelSyncStatus>;
};
type BackgroundStatus = {
  active: Map<string, ChannelSyncStatus>;
  lastFailure?: ChannelSyncStatus;
};
type SavedBackgroundStatus = {
  active: ChannelSyncStatus[];
  lastFailure?: ChannelSyncStatus;
};

type ConnectionRetry = { delayMs: number; timer: NodeJS.Timeout };
type ConnectionStart = {
  retry?: ConnectionRetry;
  startSignal?: AbortSignal;
  initialIdentity?: ChannelIdentity;
  alreadyLocked?: boolean;
};

export function createChannelHost(deps: ChannelHostDependencies): ChannelHost {
  const log = createLogger('channel-host');
  const statusWrites = new Set<Promise<unknown>>();
  const watches = new Set<() => void>();
  const registrations = new Map<string, ChannelRegistration>();
  const deployments = new Map(
    (
      deps.deployments ??
      deps.channels.map((registration) => singleApplication({ registration, async close() {} }))
    ).map((d) => [d.manifest.id, d]),
  );
  for (const deployment of deployments.values()) deps.registry?.register(deployment);
  // Dynamic deployments belong to one assistant. Never publish them to the distribution registry.
  const mounted = new Map<string, ReturnType<typeof singleApplication>>();
  const retiring = new Set<string>();
  const packageKey = (context: RequestContext, pluginId: string) =>
    JSON.stringify([dataScopeKey(context.scope), context.principalId, pluginId]);
  const deploymentFor = (context: RequestContext, pluginId: string) =>
    deployments.get(pluginId) ?? mounted.get(packageKey(context, pluginId));
  function register(registration: ChannelRegistration) {
    const { connectionId: id, pollingGroups, syncGroups, plugin } = registration;
    if (registrations.has(id)) throw new Error('duplicate_connection');
    if (pollingGroups !== undefined && syncGroups !== undefined)
      throw new Error('conflicting_channel_sync_groups');
    if (syncGroups?.length === 0) throw new Error('invalid_channel_sync_group');
    for (const group of pollingGroups ?? []) {
      if (
        !Number.isSafeInteger(group.intervalMs) ||
        group.intervalMs <= 0 ||
        !Number.isSafeInteger(group.timeoutMs) ||
        group.timeoutMs <= 0
      )
        throw new Error('invalid_channel_polling_group');
    }
    const ids = new Set<string>();
    const sourceIds = new Set<string>();
    for (const group of pollingGroups ?? syncGroups ?? []) {
      if (!/^[a-zA-Z0-9_-]{1,100}$/.test(group.id) || ids.has(group.id))
        throw new Error(
          syncGroups ? 'invalid_channel_sync_group' : 'invalid_channel_polling_group',
        );
      ids.add(group.id);
      for (const sourceId of group.sourceIds ?? []) {
        if (
          sourceIds.has(sourceId) ||
          !plugin.presentation?.sources.some((source) => source.id === sourceId)
        )
          throw new Error(
            syncGroups ? 'invalid_channel_sync_source' : 'invalid_channel_polling_source',
          );
        sourceIds.add(sourceId);
      }
    }
    if (
      !/^[a-zA-Z0-9_-]{1,100}$/.test(id) ||
      plugin.manifest.kind !== 'channel' ||
      plugin.manifest.implementation === 'scaffold'
    )
      throw new Error('invalid_channel_registration');
    for (const tool of plugin.tools ?? []) validateTool(tool);
    registrations.set(id, registration);
  }
  function validateTool(tool: ToolDefinition) {
    const schema = tool.inputSchema as Record<string, JsonValue> | null;
    if (
      !schema ||
      schema.type !== 'object' ||
      !schema.properties ||
      Object.hasOwn(schema.properties as object, 'connectionId')
    )
      throw new Error('invalid_channel_tool_schema');
  }
  for (const registration of deps.channels) register(registration);
  const permitted = (context: RequestContext, id: string) => {
    const registration = registrations.get(id);
    const scope = registration?.scope;
    return (
      registration !== undefined &&
      !retiring.has(id) &&
      deps.registry?.policy(registration.plugin.manifest.id)?.enabled !== false &&
      (!registration.principalId || registration.principalId === context.principalId) &&
      (!scope || dataScopeKey(scope) === dataScopeKey(context.scope))
    );
  };
  const collectionGroups = (id: string) => {
    const registration = registrations.get(id);
    return registration?.syncGroups ?? registration?.pollingGroups;
  };
  const active = new Map<string, Active>();
  const ingress = new Map<string, Active>();
  function sharedConnections(context: RequestContext, id: string) {
    return [...active.values()].filter(
      ({ owner, connection }) =>
        connection.connectionId === id &&
        owner.scope.tenantId === context.scope.tenantId &&
        owner.scope.accountId === context.scope.accountId &&
        owner.principalId === context.principalId,
    );
  }
  const background = new Map<string, BackgroundStatus>();
  const lifetime = new AbortController();
  const queues = new Map<string, Promise<unknown>>();
  const connectionRetries = new Map<string, ConnectionRetry>();
  const startingConnections = new Map<
    AbortController,
    { identity: string; preparation?: ChannelPreparationProgress }
  >();
  const authorizationFlows = new Map<
    string,
    {
      owner: string;
      connectionId: string;
      expiresAt: number;
      status: AuthorizationStatus;
      abort: AbortController;
      work: Promise<void>;
    }
  >();
  let closed = false;
  // Collectors execute elsewhere. One host timer observes every active group independently.
  const watchdog = setInterval(() => {
    for (const check of watches) check();
  }, 1000);
  watchdog.unref();
  const localId = (context: RequestContext, id: string) =>
    JSON.stringify([context.principalId, id]);
  const groupKey = (context: RequestContext, id: string, groupId: string) =>
    JSON.stringify([context.principalId, id, groupId]);
  const key = (context: RequestContext, id: string) =>
    JSON.stringify([
      context.scope.tenantId,
      context.scope.accountId,
      context.scope.agentId,
      localId(context, id),
    ]);
  function serial<T>(context: RequestContext, id: string, operation: () => Promise<T>): Promise<T> {
    if (closed) return Promise.reject(new ChannelError('not_connected'));
    const identity = key(context, id);
    const previous = queues.get(identity) ?? Promise.resolve();
    const work = previous.catch(() => {}).then(operation);
    queues.set(identity, work);
    void work
      .finally(() => {
        if (queues.get(identity) === work) queues.delete(identity);
      })
      .catch(() => {});
    return work;
  }
  async function save(context: RequestContext, connection: ChannelConnection) {
    return deps.storage.transaction(context, async (tx) => {
      const id = localId(context, connection.connectionId);
      const previous = await tx.get<ChannelConnection & { presentation?: ChannelPresentation }>(
        'connections',
        id,
      );
      // Lifecycle transitions rebuild the state record. Keep the user's identity across them.
      const next =
        previous?.value.identity && !connection.identity
          ? { ...connection, identity: previous.value.identity }
          : connection;
      await tx.put('connections', {
        id,
        expectedRevision: previous?.revision ?? null,
        value: {
          ...next,
          ...(registrations.get(connection.connectionId)?.applicationId
            ? { presentation: registrations.get(connection.connectionId)?.plugin.presentation }
            : {}),
        },
      });
      return next;
    });
  }
  function bind(
    context: RequestContext,
    pluginId: string,
    applicationId: string,
    id: string,
    presentation?: ChannelPresentation,
  ) {
    const deployment = deploymentFor(context, pluginId);
    if (!deployment || deps.registry?.policy(pluginId)?.enabled === false)
      throw new ChannelError('unsupported');
    const registration = deployment.bind(context, applicationId, id);
    if (registration.plugin.manifest.id !== pluginId) throw new ChannelError('invalid_input');
    if (!deployment.registration) {
      if (registration.connectionId !== id) throw new ChannelError('invalid_input');
      register({
        ...registration,
        plugin:
          presentation && !registration.plugin.presentation?.userCreated
            ? { ...registration.plugin, presentation }
            : registration.plugin,
        applicationId,
        scope: context.scope,
        principalId: context.principalId,
      });
    }
    if (!permitted(context, registration.connectionId)) throw new ChannelError('unauthorized');
    return registration.connectionId;
  }
  async function loadBindings(context: RequestContext) {
    if (![...deployments.values()].some((d) => !d.registration)) return;
    await deps.storage.transaction(context, async (tx) => {
      let cursor: string | undefined;
      do {
        const page = await tx.list<ChannelConnection & { presentation?: ChannelPresentation }>(
          'connections',
          {
            limit: 100,
            ...(cursor ? { cursor } : {}),
          },
        );
        for (const { id, value } of page.items) {
          if (
            id !== localId(context, value.connectionId) ||
            registrations.has(value.connectionId) ||
            !value.applicationId ||
            !deployments.has(value.pluginId) ||
            deps.registry?.policy(value.pluginId)?.enabled === false
          )
            continue;
          try {
            bind(
              context,
              value.pluginId,
              value.applicationId,
              value.connectionId,
              value.presentation,
            );
          } catch {
            log.warn('channel.binding.unavailable', {
              pluginId: value.pluginId,
              connectionId: value.connectionId,
            });
          }
        }
        cursor = page.nextCursor;
      } while (cursor);
    });
  }
  async function recordFailure(
    context: RequestContext,
    entry: Pick<Active, 'connection'>,
    error: unknown,
  ): Promise<never> {
    const code = error instanceof ChannelError ? error.code : 'unavailable';
    entry.connection = {
      ...entry.connection,
      lastError: code,
      ...(code === 'unauthorized' ? { state: 'reauthorization_required' as const } : {}),
    };
    await save(context, entry.connection);
    throw new ChannelError(code);
  }
  async function interactive<T>(
    context: RequestContext,
    entry: Active,
    operation: () => Promise<T>,
  ): Promise<T> {
    const work = (async () => {
      try {
        return await operation();
      } catch (error) {
        if (error instanceof ChannelError && error.code === 'unauthorized')
          return recordFailure(context, entry, error);
        throw error;
      }
    })();
    entry.calls.add(work);
    try {
      return await work;
    } finally {
      entry.calls.delete(work);
    }
  }
  async function clearFailure(context: RequestContext, entry: Pick<Active, 'connection'>) {
    if (!entry.connection.lastError) return;
    entry.connection = await save(context, {
      connectionId: entry.connection.connectionId,
      pluginId: entry.connection.pluginId,
      ...(entry.connection.applicationId ? { applicationId: entry.connection.applicationId } : {}),
      state: entry.connection.state,
    });
  }
  function connected(context: RequestContext, id: string): Active | undefined {
    const entry = active.get(key(context, id));
    return !closed && entry?.connection.state === 'connected' && !entry.abort.signal.aborted
      ? entry
      : undefined;
  }
  function requireActive(context: RequestContext, id: string): Active {
    const entry = connected(context, id);
    if (entry && !permitted(context, id)) throw new ChannelError('unauthorized');
    if (!entry) throw new ChannelError('not_connected');
    return entry;
  }
  async function cancelAuthorization(context: RequestContext, id: string) {
    const flows = [...authorizationFlows.values()].filter(
      (flow) => flow.owner === key(context, id),
    );
    for (const flow of flows) flow.abort.abort();
    await Promise.all(flows.map((flow) => flow.work));
  }
  function cancelConnectionRetry(identity: string) {
    clearTimeout(connectionRetries.get(identity)?.timer);
    connectionRetries.delete(identity);
  }

  function scheduleConnectionRetry(context: RequestContext, id: string, delayMs: number) {
    const identity = key(context, id);
    if (closed || connectionRetries.has(identity)) return;
    const retry: ConnectionRetry = {
      delayMs,
      timer: setTimeout(() => {
        void host.connect(context, id, { retry }).then(
          () => initialSync(context, id),
          () => {
            // Connection failure is already persisted; only unavailable starts schedule another attempt.
          },
        );
      }, delayMs).unref(),
    };
    connectionRetries.set(identity, retry);
  }

  function initialSync(context: RequestContext, id: string) {
    if (registrations.get(id)?.syncGroups) return;
    if (active.get(key(context, id))?.adapter.sync)
      void host.sync(context, id).catch(() => {
        // Sync failure is persisted separately; a successful login must not be shown as a failed authorization.
      });
  }

  function persistStatus(context: RequestContext, id: string, status: ChannelSyncStatus) {
    const snapshot = structuredClone(status);
    const work = deps.storage
      .transaction(context, async (tx) => {
        const recordId = groupKey(context, id, status.groupId);
        const previous = await tx.get('channel_sync', recordId);
        await tx.put('channel_sync', {
          id: recordId,
          expectedRevision: previous?.revision ?? null,
          value: snapshot,
        });
      })
      .catch(() =>
        log.error('channel.sync.status_save_failed', { connectionId: id, groupId: status.groupId }),
      );
    statusWrites.add(work);
    void work.finally(() => statusWrites.delete(work));
  }

  async function pollingStatuses(
    context: RequestContext,
    id: string,
  ): Promise<ChannelSyncStatus[]> {
    const current = active.get(key(context, id));
    if (current) return structuredClone([...current.statuses.values()]);
    return deps.storage.transaction(context, async (tx) => {
      const result: ChannelSyncStatus[] = [];
      for (const group of collectionGroups(id) ?? [{ id: 'default' }]) {
        const saved = await tx.get<ChannelSyncStatus>(
          'channel_sync',
          groupKey(context, id, group.id),
        );
        if (saved) result.push(saved.value);
      }
      return result;
    });
  }

  async function backgroundStatus(context: RequestContext, id: string) {
    const identity = key(context, id);
    const current = background.get(identity);
    if (current) return current;
    const saved = await deps.storage.transaction(context, (tx) =>
      tx.get<SavedBackgroundStatus>('channel_sync_background', localId(context, id)),
    );
    const loaded = background.get(identity);
    if (loaded) return loaded;
    const restored: BackgroundStatus = {
      active: new Map(),
      ...(saved?.value.lastFailure ? { lastFailure: saved.value.lastFailure } : {}),
    };
    // There is no live plugin task after a process restart. Keep its unfinished evidence.
    for (const status of saved?.value.active ?? []) {
      if (status.state === 'running') status.error = 'interrupted';
      status.state = 'failed';
      status.endedAt = new Date().toISOString();
      restored.lastFailure = status;
    }
    background.set(identity, restored);
    return restored;
  }

  function reportBackground(
    context: RequestContext,
    id: string,
    state: BackgroundStatus,
    value: ChannelSyncStatus,
  ) {
    const status = structuredClone(value);
    const previous = state.active.get(status.runId);
    if (status.endedAt) state.active.delete(status.runId);
    else state.active.set(status.runId, status);
    if (['failed', 'stalled', 'cancel_stuck'].includes(status.state)) state.lastFailure = status;
    const fields = {
      connectionId: id,
      kind: 'background',
      ...status,
      elapsedMs: Date.now() - Date.parse(status.startedAt),
    };
    if (status.state === 'running') {
      log.info(previous ? 'channel.sync.progress' : 'channel.sync.started', fields);
    } else if (['failed', 'stalled', 'cancel_stuck'].includes(status.state)) {
      log.error(`channel.sync.${status.state}`, fields);
    } else {
      log.info('channel.sync.finished', fields);
    }
    // Progress is immediately visible in diagnostics; persist starts, outcomes and timeouts.
    if (previous?.state === status.state && !status.endedAt) return;
    const snapshot: SavedBackgroundStatus = structuredClone({
      active: [...state.active.values()],
      ...(state.lastFailure ? { lastFailure: state.lastFailure } : {}),
    });
    const work = deps.storage
      .transaction(context, async (tx) => {
        const recordId = localId(context, id);
        const previous = await tx.get('channel_sync_background', recordId);
        await tx.put('channel_sync_background', {
          id: recordId,
          expectedRevision: previous?.revision ?? null,
          value: snapshot,
        });
      })
      .catch(() =>
        log.error('channel.sync.status_save_failed', { connectionId: id, groupId: status.groupId }),
      );
    statusWrites.add(work);
    void work.finally(() => statusWrites.delete(work));
  }

  function reportPoll(
    context: RequestContext,
    id: string,
    entry: Pick<Active, 'connection' | 'abort' | 'calls' | 'statuses'>,
    value: ChannelSyncStatus,
  ) {
    if (!registrations.get(id)?.syncGroups?.some((group) => group.id === value.groupId))
      throw new ChannelError('invalid_input');
    const previous = entry.statuses.get(value.groupId);
    const status = structuredClone(value);
    if (!status.lastSuccessAt && previous?.lastSuccessAt)
      status.lastSuccessAt = previous.lastSuccessAt;
    if (!status.lastFailure && previous?.lastFailure) status.lastFailure = previous.lastFailure;
    if (status.state === 'succeeded' && status.endedAt) status.lastSuccessAt = status.endedAt;
    entry.statuses.set(status.groupId, status);
    const fields = {
      connectionId: id,
      kind: 'poll',
      ...status,
      elapsedMs: Date.now() - Date.parse(status.startedAt),
    };
    if (status.state === 'running') {
      log.info(
        previous?.runId === status.runId ? 'channel.sync.progress' : 'channel.sync.started',
        fields,
      );
    } else if (['failed', 'stalled', 'cancel_stuck'].includes(status.state)) {
      log.error(`channel.sync.${status.state}`, fields);
    } else {
      log.info('channel.sync.finished', fields);
    }
    if (previous?.runId !== status.runId || previous.state !== status.state || status.endedAt)
      persistStatus(context, id, status);

    let effect: Promise<unknown> | undefined;
    if (status.error === 'unauthorized') {
      entry.abort.abort();
      if (entry.connection.lastError !== 'unauthorized')
        effect = recordFailure(context, entry, new ChannelError('unauthorized'));
    } else if (
      status.endedAt &&
      status.error &&
      status.state !== 'cancelled' &&
      !entry.abort.signal.aborted
    ) {
      const codes: readonly ChannelErrorCode[] = [
        'unauthorized',
        'unavailable',
        'invalid_input',
        'unsupported',
        'not_connected',
        'not_found',
        'insufficient_scope',
        'unknown_outcome',
      ];
      effect = recordFailure(
        context,
        entry,
        new ChannelError(codes.find((code) => code === status.error) ?? 'unavailable'),
      );
    } else if (
      status.state === 'succeeded' &&
      !entry.abort.signal.aborted &&
      ![...entry.statuses.values()].some((item) => item.error)
    ) {
      effect = clearFailure(context, entry);
    }
    if (effect) {
      const work = effect.catch((error: unknown) => {
        if (!(error instanceof ChannelError))
          log.error('channel.sync.connection_save_failed', {
            connectionId: id,
            groupId: status.groupId,
          });
      });
      entry.calls.add(work);
      void work.finally(() => entry.calls.delete(work));
    }
  }

  function syncGroup(context: RequestContext, id: string, groupId: string): Promise<void> {
    const entry = requireActive(context, id);
    const configuredGroups = registrations.get(id)?.pollingGroups;
    const group =
      configuredGroups?.find((item) => item.id === groupId) ??
      (!configuredGroups?.length && groupId === 'default' && entry.adapter.terminateSync
        ? { timeoutMs: Infinity }
        : undefined);
    if (!group || !entry.adapter.sync) throw new ChannelError('invalid_input');
    const existing = entry.syncs.get(groupId);
    if (existing) return existing;
    const abort = new AbortController();
    const signal = AbortSignal.any([entry.abort.signal, lifetime.signal, abort.signal]);
    const previous = entry.statuses.get(groupId);
    const now = new Date().toISOString();
    const status: ChannelSyncStatus = {
      groupId,
      runId: randomUUID(),
      state: 'running',
      phase: 'starting',
      startedAt: now,
      lastProgressAt: now,
      ...(previous?.lastSuccessAt ? { lastSuccessAt: previous.lastSuccessAt } : {}),
      ...(previous?.lastFailure ? { lastFailure: previous.lastFailure } : {}),
      ...(previous?.error ? { error: previous.error } : {}),
    };
    entry.statuses.set(groupId, status);
    const fields = () => ({
      connectionId: id,
      groupId,
      runId: status.runId,
      phase: status.phase,
      elapsedMs: Date.now() - Date.parse(status.startedAt),
      lastProgressAt: status.lastProgressAt,
      ...(status.counts ? { counts: status.counts } : {}),
    });
    const started = performance.now();
    let lastProgress = started;
    let cancelledAt: number | undefined;
    let terminating = false;
    const cancelled = () => {
      cancelledAt = performance.now();
    };
    signal.addEventListener('abort', cancelled, { once: true });
    function timeout(reason: string) {
      if (signal.aborted) return;
      status.state = 'stalled';
      status.error = reason;
      status.lastFailure = {
        runId: status.runId,
        phase: status.phase,
        at: new Date().toISOString(),
        error: reason,
      };
      log.error('channel.sync.stalled', { ...fields(), reason });
      persistStatus(context, id, status);
      abort.abort(new Error(reason));
    }
    const check = () => {
      const now = performance.now();
      if (!signal.aborted) {
        if (now - started >= group.timeoutMs) timeout('deadline_exceeded');
        else if (now - lastProgress >= 90_000) timeout('no_progress');
      } else if (cancelledAt !== undefined && now - cancelledAt >= 5000 && !terminating) {
        terminating = true;
        status.state = 'cancel_stuck';
        log.error('channel.sync.cancel_stuck', fields());
        persistStatus(context, id, status);
        if (entry.adapter.terminateSync) {
          log.warn('channel.sync.terminating', fields());
          void entry.adapter.terminateSync(groupId).then(
            () => log.info('channel.sync.terminated', fields()),
            () => log.error('channel.sync.termination_failed', fields()),
          );
        }
      }
    };
    watches.add(check);
    log.info('channel.sync.started', fields());
    persistStatus(context, id, status);
    // Install the in-flight promise before invoking plugin code; scheduled/manual triggers join it.
    const work = Promise.resolve().then(async () => {
      try {
        await entry.adapter.sync!({
          groupId,
          signal,
          progress(phase, counts) {
            if (signal.aborted) return;
            status.phase = phase;
            status.lastProgressAt = new Date().toISOString();
            lastProgress = performance.now();
            if (counts) status.counts = counts;
            log.info('channel.sync.progress', fields());
          },
        });
        signal.throwIfAborted();
        if (![...entry.statuses.values()].some((item) => item !== status && item.error))
          await clearFailure(context, entry);
        signal.throwIfAborted();
        status.state = 'succeeded';
        delete status.error;
        status.lastSuccessAt = new Date().toISOString();
      } catch (error) {
        if (entry.abort.signal.aborted || lifetime.signal.aborted) {
          status.state = 'cancelled';
          delete status.error;
          log.info('channel.sync.cancelled', fields());
          throw error;
        }
        const code = error instanceof ChannelError ? error.code : 'unavailable';
        if (!abort.signal.aborted) {
          status.state = 'failed';
          status.error = code;
        }
        status.error ??= code;
        status.lastFailure = {
          runId: status.runId,
          phase: status.phase,
          at: new Date().toISOString(),
          error: status.error,
        };
        log.error('channel.sync.failed', { ...fields(), code: status.error });
        if (code === 'unauthorized') entry.abort.abort();
        await recordFailure(context, entry, error);
      } finally {
        watches.delete(check);
        signal.removeEventListener('abort', cancelled);
        status.endedAt = new Date().toISOString();
        log.info('channel.sync.finished', { ...fields(), state: status.state });
        persistStatus(context, id, status);
        entry.syncs.delete(groupId);
        entry.calls.delete(work);
      }
    });
    entry.syncs.set(groupId, work);
    entry.calls.add(work);
    return work;
  }
  const host: ChannelHost & {
    authorize(
      context: RequestContext,
      id: string,
      signal?: AbortSignal,
    ): Promise<AuthorizationFlow>;
    connect(
      context: RequestContext,
      id: string,
      options?: ConnectionStart,
    ): Promise<ChannelConnection>;
  } = {
    async mountPackage(context, plugin, restore) {
      const pluginId = plugin.manifest.id;
      const address = packageKey(context, pluginId);
      if (closed || deployments.has(pluginId) || mounted.has(address))
        throw new ChannelError('invalid_input');
      const id = 'npm-' + createHash('sha256').update(address).digest('hex').slice(0, 40);
      const registration: ChannelRegistration = {
        connectionId: id,
        scope: context.scope,
        principalId: context.principalId,
        plugin,
        ...(plugin.authorization && { authorization: plugin.authorization }),
      };
      const deployment = singleApplication({ registration, async close() {} });
      register(registration);
      mounted.set(address, deployment);
      async function stop() {
        if (mounted.get(address) !== deployment) return;
        const identity = key(context, id);
        retiring.add(id);
        try {
          if (closed) return;
          cancelConnectionRetry(identity);
          for (const [attempt, owner] of startingConnections)
            if (owner.identity === identity) attempt.abort();
          active.get(identity)?.abort.abort();
          await cancelAuthorization(context, id);
          await serial(context, id, async () => {
            cancelConnectionRetry(identity);
            const entry = active.get(identity);
            if (!entry) return;
            entry.abort.abort();
            await Promise.allSettled([...entry.calls]);
            try {
              await entry.adapter.stop(id);
            } finally {
              active.delete(identity);
            }
          });
        } finally {
          registrations.delete(id);
          mounted.delete(address);
          retiring.delete(id);
        }
      }
      // Cold start uses restore() after all plugin hooks have been initialized.
      try {
        if (restore) {
          const saved = await deps.storage.transaction(context, (tx) =>
            tx.get<ChannelConnection>('connections', localId(context, id)),
          );
          if (saved && (saved.value.state === 'connected' || saved.value.state === 'connecting')) {
            try {
              await host.connect(context, id);
            } catch (error) {
              // A failed replacement must not turn the previous user's connection off.
              await save(context, saved.value);
              throw error;
            }
          }
        }
        return { stop };
      } catch (error) {
        await stop();
        throw error;
      }
    },
    async applications(context, query = {}) {
      let cursors: Record<string, string> | undefined;
      if (query.cursor) {
        try {
          cursors = JSON.parse(query.cursor);
        } catch {
          throw new ChannelError('invalid_input');
        }
        if (
          !cursors ||
          typeof cursors !== 'object' ||
          Array.isArray(cursors) ||
          Object.values(cursors).some((c) => typeof c !== 'string')
        )
          throw new ChannelError('invalid_input');
      }
      const installed = [...deployments.values(), ...mounted.values()].filter(
        (d) =>
          (!cursors || Object.hasOwn(cursors, d.manifest.id)) &&
          deps.registry?.policy(d.manifest.id)?.enabled !== false &&
          (!d.registration || permitted(context, d.registration.connectionId)),
      );
      const pages = await Promise.allSettled(
        installed.map(async (d) => {
          const cursor = cursors?.[d.manifest.id];
          const { cursor: _cursor, ...filters } = query;
          const apps = await d.applications(context, { ...filters, ...(cursor ? { cursor } : {}) });
          if (apps.applications.some((app) => app.pluginId !== d.manifest.id || !app.applicationId))
            throw new ChannelError('invalid_input');
          return apps;
        }),
      );
      const next = Object.fromEntries(
        pages.flatMap((p, i) =>
          p.status === 'fulfilled' && p.value.nextCursor
            ? [[installed[i]!.manifest.id, p.value.nextCursor]]
            : [],
        ),
      );
      return {
        ...(Object.keys(next).length ? { nextCursor: JSON.stringify(next) } : {}),
        categories: [
          ...new Set(pages.flatMap((p) => (p.status === 'fulfilled' ? p.value.categories : []))),
        ].sort(),
        applications: pages.flatMap((p) => (p.status === 'fulfilled' ? p.value.applications : [])),
        unavailable: installed
          .filter((_, i) => pages[i]?.status === 'rejected')
          .map((d) => d.manifest.id),
      };
    },
    async add(context, pluginId, applicationId, identity) {
      const deployment = deploymentFor(context, pluginId);
      if (
        !deployment ||
        deps.registry?.policy(pluginId)?.enabled === false ||
        (deployment.registration && !permitted(context, deployment.registration.connectionId))
      )
        throw new ChannelError('unauthorized');
      const page = await deployment.applications(context, { applicationId });
      const app = page.applications.find(
        (item) => item.pluginId === pluginId && item.applicationId === applicationId,
      );
      if (!app) throw new ChannelError('invalid_input');
      if (
        Boolean(app.presentation.userCreated) !== Boolean(identity) ||
        (identity && deployment.registration)
      )
        throw new ChannelError('invalid_input');
      const initialIdentity = identity && channelIdentitySchema.parse(identity);
      const id = bind(context, pluginId, applicationId, randomUUID(), app.presentation);
      if (initialIdentity) {
        try {
          return await host.connect(context, id, { initialIdentity });
        } catch (error) {
          registrations.delete(id);
          throw error;
        }
      }
      return serial(context, id, async () => {
        const saved = await deps.storage.transaction(context, (tx) =>
          tx.get<ChannelConnection>('connections', localId(context, id)),
        );
        if (saved) return { ...saved.value, applicationId };
        const connection: ChannelConnection = {
          connectionId: id,
          pluginId,
          applicationId,
          state: 'disconnected',
        };
        await save(context, connection);
        return connection;
      });
    },
    async listDirectTools(context, catalog) {
      await loadBindings(context);
      const definitions = new Map<
        string,
        { pluginId: string; tool: ToolDefinition; ids: string[] }
      >();
      for (const [id, { plugin }] of registrations) {
        if (
          plugin.toolExposure !== 'direct' ||
          !permitted(context, id) ||
          (catalog !== 'registered' && !connected(context, id))
        )
          continue;
        for (const tool of plugin.tools ?? []) {
          const previous = definitions.get(tool.name);
          if (previous && previous.pluginId !== plugin.manifest.id)
            throw new Error('duplicate_channel_tool');
          if (previous) previous.ids.push(id);
          else definitions.set(tool.name, { pluginId: plugin.manifest.id, tool, ids: [id] });
        }
      }
      return [...definitions.values()].map(({ tool, ids }) => {
        const schema = tool.inputSchema as Record<string, JsonValue>;
        return {
          ...tool,
          inputSchema: {
            ...schema,
            properties: {
              ...(schema['properties'] as Record<string, JsonValue>),
              connectionId: {
                type: 'string',
                enum: ids.sort(),
                description: 'Connected channel account to use.',
              },
            },
            required: [...((schema['required'] as string[] | undefined) ?? []), 'connectionId'],
          },
        };
      });
    },
    toolExposure(context, id) {
      if (!permitted(context, id)) throw new ChannelError('unauthorized');
      return registrations.get(id)!.plugin.toolExposure ?? 'discovery';
    },
    async discover(context, id, query) {
      const entry = requireActive(context, id);
      if (entry.adapter.discover)
        return interactive(context, entry, () => entry.adapter.discover!(query));
      if (query.kind === 'events') return { items: [] };
      const tools = registrations.get(id)!.plugin.tools ?? [];
      const text = query.query?.toLowerCase() ?? '';
      const offset = Number(query.cursor ?? 0);
      if (!Number.isSafeInteger(offset) || offset < 0) throw new ChannelError('invalid_input');
      const limit = query.limit ?? 12;
      const matches = tools.filter((tool) =>
        query.id
          ? tool.name === query.id
          : (tool.name + ' ' + tool.description).toLowerCase().includes(text),
      );
      return {
        ...(offset + limit < matches.length ? { nextCursor: String(offset + limit) } : {}),
        items: matches.slice(offset, offset + limit).map((tool) => ({
          id: tool.name,
          name: tool.name,
          description: tool.description,
          ...(query.id ? { parameters: tool.inputSchema as Record<string, JsonValue> } : {}),
        })),
      };
    },
    async execute(context, id, name, args) {
      const entry = requireActive(context, id);
      if (
        !entry.adapter.invokeTool ||
        (!entry.adapter.discover &&
          !registrations.get(id)!.plugin.tools?.some((t) => t.name === name))
      )
        throw new ChannelError('unsupported');
      return interactive(context, entry, () => entry.adapter.invokeTool!(name, args));
    },
    async settings(context, id) {
      const entry = requireActive(context, id);
      return entry.adapter.settings
        ? interactive(context, entry, () => entry.adapter.settings!())
        : { subscriptions: [], listener: 'idle' };
    },
    async configure(context, id, input) {
      const change = channelSettingsChangeSchema.parse(input);
      return serial(context, id, async () => {
        const entry = requireActive(context, id);
        if (change.action === 'identity') {
          if (!registrations.get(id)?.plugin.presentation?.userCreated)
            throw new ChannelError('unsupported');
          entry.connection = await save(context, {
            ...entry.connection,
            identity: change.identity,
          });
          return;
        }
        if (!entry.adapter.configure) throw new ChannelError('unsupported');
        await entry.adapter.configure(change);
      });
    },
    async catalog(context) {
      const connections = await host.list(context);
      return Promise.all(
        connections.flatMap((connection) => {
          const presentation = registrations.get(connection.connectionId)!.plugin.presentation;
          if (!presentation) return [];
          let account;
          try {
            account = active.get(key(context, connection.connectionId))?.adapter.account?.();
          } catch {
            log.warn('channel.account.unavailable', { connectionId: connection.connectionId });
          }
          const mappedGroups =
            collectionGroups(connection.connectionId)?.filter((group) => group.sourceIds?.length) ??
            [];
          return [
            (async () => {
              const statuses = mappedGroups.length
                ? await pollingStatuses(context, connection.connectionId)
                : [];
              const eventSources = presentation.sources.filter(
                (source) => source.eventApp !== undefined,
              );
              const latestEvents = await Promise.all(
                eventSources.map(async (source) => {
                  const page = await deps.searchEvents(context, {
                    source: {
                      pluginId: connection.pluginId,
                      connectionId: connection.connectionId,
                      app: source.eventApp!,
                    },
                    limit: 1,
                  });
                  const latest = page.items[0]?.received.event.timestamp;
                  return latest ? [[source.id, latest] as const] : [];
                }),
              );
              const identity = key(context, connection.connectionId);
              const entry = active.get(identity);
              const adapter = entry?.adapter;
              const preparation = Array.from(startingConnections.values()).find(
                (entry) => entry.identity === identity && entry.preparation,
              )?.preparation;
              return {
                ...connection,
                ...(!deploymentFor(context, connection.pluginId)?.registration
                  ? { supportsAdditionalAccounts: true }
                  : {}),
                ...(adapter &&
                (adapter.discover ||
                  registrations.get(connection.connectionId)?.plugin.tools?.length)
                  ? { toolsSupported: true }
                  : {}),
                ...(adapter?.discover && adapter.configure ? { canSubscribe: true } : {}),
                ...(adapter?.settings ? { subscriptionsSupported: true } : {}),
                ...(entry?.ingressKey ? { canCopyIngressUrl: true } : {}),
                ...(preparation ? { preparation } : {}),
                presentation,
                ...(account ? { account } : {}),
                ...(registrations.get(connection.connectionId)?.authorization?.accountWide
                  ? {
                      sharedAuthorizationAgentIds: sharedConnections(
                        context,
                        connection.connectionId,
                      ).map(({ owner }) => owner.scope.agentId),
                    }
                  : {}),
                ...(eventSources.length
                  ? { sourceLatestEventAt: Object.fromEntries(latestEvents.flat()) }
                  : {}),
                ...(mappedGroups.length
                  ? {
                      sourcePolling: Object.fromEntries(
                        mappedGroups.flatMap((group) => {
                          const lastSuccessAt = statuses.find(
                            (status) => status.groupId === group.id,
                          )?.lastSuccessAt;
                          return group.sourceIds!.map((sourceId) => [
                            sourceId,
                            lastSuccessAt ? { lastSuccessAt } : {},
                          ]);
                        }),
                      ),
                    }
                  : {}),
              };
            })(),
          ];
        }),
      );
    },
    async beginConnection(context, id, choice) {
      const identity = key(context, id);
      const attempt = new AbortController();
      const entry: { identity: string; preparation?: ChannelPreparationProgress } = { identity };
      startingConnections.set(attempt, entry);
      try {
        if (closed) throw new ChannelError('not_connected');
        if (!registrations.has(id) || !permitted(context, id))
          throw new ChannelError('invalid_input');
        await registrations.get(id)?.prepareConnection?.(attempt.signal, (progress) => {
          entry.preparation = progress;
        });
        delete entry.preparation;
        attempt.signal.throwIfAborted();
        if (choice) {
          const authorization = registrations.get(id)?.authorization;
          const selection = await authorization?.choices?.(context);
          if (!authorization?.select || !selection?.choices.some((item) => item.id === choice))
            throw new ChannelError('invalid_input');
          await authorization.select(context, choice);
        }
        await host.connect(context, id, { startSignal: attempt.signal });
        initialSync(context, id);
        return { status: 'connected' };
      } catch (error) {
        if (
          !(error instanceof ChannelError) ||
          (error.code !== 'unauthorized' &&
            !(error.code === 'insufficient_scope' && registrations.get(id)?.authorization))
        )
          throw error;
        const selection = await registrations.get(id)?.authorization?.choices?.(context);
        if (selection && (!choice || !selection.choices.some((item) => item.id === choice)))
          return selection;

        return { status: 'authorizing', flow: await host.authorize(context, id, attempt.signal) };
      } finally {
        startingConnections.delete(attempt);
      }
    },
    async authorize(context, id, signal?: AbortSignal) {
      if (!registrations.has(id) || !permitted(context, id)) throw new ChannelError('unauthorized');
      const authorization = registrations.get(id)!.authorization;
      if (!authorization) throw new ChannelError('unsupported');
      if (signal?.aborted) throw new ChannelError('not_connected');
      await cancelAuthorization(context, id);
      if (closed || signal?.aborted) throw new ChannelError('not_connected');
      const openingId = randomUUID();
      const abort = new AbortController();
      const entry = {
        owner: key(context, id),
        connectionId: id,
        expiresAt: Infinity,
        status: 'pending' as AuthorizationStatus,
        abort,
        work: Promise.resolve(),
      };
      // Disconnect and shutdown can cancel the provider while it is obtaining the browser URL.
      authorizationFlows.set(openingId, entry);
      const opening = Promise.resolve().then(() => authorization.begin(context, abort.signal));
      entry.work = opening.then(
        () => {},
        () => {},
      );
      const flow = await opening.finally(() => authorizationFlows.delete(openingId));
      abort.signal.throwIfAborted();
      entry.expiresAt = Date.parse(flow.expiresAt);
      authorizationFlows.set(flow.flowId, entry);
      for (const [flowId, previous] of authorizationFlows)
        if (previous.expiresAt <= Date.now() && previous.status !== 'pending')
          authorizationFlows.delete(flowId);
      // Completion belongs to the service. Closing the connection page must not abandon an authorized source.
      entry.work = (async () => {
        try {
          while (Date.now() < Date.parse(flow.expiresAt)) {
            entry.abort.signal.throwIfAborted();
            const status = await authorization.status(context, flow.flowId);
            if (status === 'ready') {
              entry.abort.signal.throwIfAborted();
              await host.connect(context, id);
              initialSync(context, id);
              entry.status = 'ready';
              return;
            }
            if (status !== 'pending') {
              entry.status = status;
              return;
            }
            await delay(1000, undefined, { signal: entry.abort.signal });
          }
          entry.status = 'expired';
        } catch {
          entry.status = entry.abort.signal.aborted ? 'expired' : 'failed';
        } finally {
          abort.abort();
        }
      })();
      return flow;
    },
    async authorizationStatus(context, id) {
      const flow = authorizationFlows.get(id);
      if (!flow || flow.owner !== key(context, flow.connectionId))
        throw new ChannelError('unauthorized');
      return flow.status;
    },
    async revoke(context, id) {
      const authorization = registrations.get(id)?.authorization;
      const others = authorization?.accountWide
        ? sharedConnections(context, id)
            .map((entry) => entry.owner)
            .filter((owner) => owner.scope.agentId !== context.scope.agentId)
        : [];
      await Promise.all([context, ...others].map((owner) => host.disconnect(owner, id)));
      await authorization?.revoke(context);
    },
    async readOutputReplies(context, event, messageId, signal) {
      const { connection_id: id, plugin_id: pluginId } = event.client.detail;
      if (
        typeof id !== 'string' ||
        !permitted(context, id) ||
        !pluginId ||
        registrations.get(id)?.plugin.manifest.id !== pluginId
      )
        return null;
      const entry = requireActive(context, id);
      const read = entry.adapter.readOutputReplies?.bind(entry.adapter);
      return read ? interactive(context, entry, () => read(event, messageId, signal)) : null;
    },
    async invokeTool(context, name, input) {
      if (!input || typeof input !== 'object' || Array.isArray(input))
        throw new ChannelError('invalid_input');
      const { connectionId, ...parameters } = input as Record<string, JsonValue>;
      if (typeof connectionId !== 'string') throw new ChannelError('invalid_input');
      const plugin = registrations.get(connectionId)?.plugin;
      if (!plugin || !permitted(context, connectionId)) throw new ChannelError('unauthorized');
      if (!plugin.tools?.some((tool) => tool.name === name)) throw new ChannelError('unsupported');
      return host.execute(context, connectionId, name, parameters);
    },
    async request(context, id, method, path, input) {
      if (!registrations.has(id) || !permitted(context, id)) throw new ChannelError('unauthorized');
      const management = registrations.get(id)?.managementHttp;
      if (method === 'POST' && management?.path === path)
        return management.handle({ ...input, context });
      const entry = active.get(key(context, id));
      if (method === 'GET' && entry?.adapter.queryHttp) {
        requireActive(context, id);
        const query = entry.adapter.queryHttp.bind(entry.adapter);
        return interactive(context, entry, () => query(path, { ...input, context }));
      }
      if (method === 'POST' && entry?.adapter.updateHttp) {
        requireActive(context, id);
        const update = entry.adapter.updateHttp.bind(entry.adapter);
        return interactive(context, entry, () => update(path, { ...input, context }));
      }
      return serial(context, id, async () => {
        const activeEntry = requireActive(context, id);
        if (!activeEntry.adapter.handleHttp) throw new ChannelError('unsupported');
        try {
          return await activeEntry.adapter.handleHttp(method, path, { ...input, context });
        } catch (error) {
          if (error instanceof ChannelError && error.code === 'unauthorized')
            return recordFailure(context, activeEntry, error);
          throw error;
        }
      });
    },
    connect: (
      context: RequestContext,
      id: string,
      { retry, startSignal, initialIdentity, alreadyLocked }: ConnectionStart = {},
    ) => {
      const run = async () => {
        const identity = key(context, id);
        if (closed || startSignal?.aborted || (retry && connectionRetries.get(identity) !== retry))
          throw new ChannelError('not_connected');
        cancelConnectionRetry(identity);
        const plugin = registrations.get(id)?.plugin;
        if (!plugin || !permitted(context, id)) throw new ChannelError('invalid_input');
        const previous = active.get(identity);
        if (previous?.connection.state === 'connected') {
          await previous.adapter.refreshAccounts?.();
          return previous.connection;
        }
        if (previous) {
          previous.abort.abort();
          await Promise.allSettled([...previous.calls]);
          await previous.adapter.stop(id);
          active.delete(identity);
        }
        const abort = new AbortController();
        const signal = AbortSignal.any(
          startSignal
            ? [abort.signal, lifetime.signal, startSignal]
            : [abort.signal, lifetime.signal],
        );
        const starting: ChannelConnection = {
          connectionId: id,
          pluginId: plugin.manifest.id,
          applicationId: registrations.get(id)?.applicationId ?? plugin.manifest.id,
          state: 'connecting',
        };
        // A newly created channel becomes durable only once its receiver is ready.
        const connection = initialIdentity
          ? { ...starting, identity: initialIdentity }
          : await save(context, starting);
        const checkpointId = localId(context, id);
        let adapter: ChannelAdapter | undefined;
        const ownedEvent = (value: Event): Event => {
          signal.throwIfAborted();
          const event = EventSchema.parse(value);
          if (event.target) throw new ChannelError('invalid_input');
          return {
            ...event,
            request_id: `${id}:${event.request_id}`,
            client: {
              ...event.client,
              detail: {
                ...event.client.detail,
                ...(entry.connection.identity ? { app_name: entry.connection.identity.name } : {}),
                connection_id: id,
                plugin_id: plugin.manifest.id,
              },
            },
          };
        };
        let entry: Omit<Active, 'adapter'> = {
          owner: context,
          connection,
          abort,
          calls: new Set(),
          syncs: new Map(),
          statuses: new Map(),
        };
        try {
          const background = await backgroundStatus(context, id);
          for (const status of await pollingStatuses(context, id)) {
            if (!status.endedAt) {
              if (status.state === 'running') status.error = 'interrupted';
              status.state = 'failed';
              status.error ??= 'interrupted';
              status.endedAt = new Date().toISOString();
              status.lastFailure = {
                runId: status.runId,
                phase: status.phase,
                at: status.endedAt,
                error: status.error,
              };
              log.warn('channel.sync.interrupted', { connectionId: id, ...status.lastFailure });
              persistStatus(context, id, status);
            }
            entry.statuses.set(status.groupId, status);
          }
          adapter = await plugin.create({
            config: deps.registry?.policy(plugin.manifest.id)?.config ?? {},
            request: context,
            signal,
            reportSyncStatus: (status, kind = 'background') => {
              if (kind === 'poll') reportPoll(context, id, entry, status);
              else reportBackground(context, id, background, status);
            },
            async publish(value) {
              return deps.ingest(context, ownedEvent(value));
            },
            async publishBatch(values) {
              return deps.ingestBatch(context, values.map(ownedEvent));
            },
            async loadCheckpoint(connectionId, groupId) {
              if (connectionId !== id) throw new ChannelError('invalid_input');
              if (groupId !== undefined && !/^[a-zA-Z0-9_-]{1,100}$/.test(groupId))
                throw new ChannelError('invalid_input');
              return deps.storage.transaction(
                context,
                async (tx) =>
                  (
                    await tx.get<{ checkpoint: JsonValue }>(
                      'channel_checkpoints',
                      groupId === undefined ? checkpointId : groupKey(context, id, groupId),
                    )
                  )?.value.checkpoint ?? null,
                { stream: 'events' },
              );
            },
            async saveCheckpoint(connectionId, checkpoint, groupId, runSignal) {
              if (connectionId !== id) throw new ChannelError('invalid_input');
              if (groupId !== undefined && !/^[a-zA-Z0-9_-]{1,100}$/.test(groupId))
                throw new ChannelError('invalid_input');
              const writeSignal = runSignal ? AbortSignal.any([signal, runSignal]) : signal;
              writeSignal.throwIfAborted();
              await deps.storage.transaction(
                context,
                async (tx) => {
                  writeSignal.throwIfAborted();
                  const recordId =
                    groupId === undefined ? checkpointId : groupKey(context, id, groupId);
                  const previous = await tx.get('channel_checkpoints', recordId);
                  writeSignal.throwIfAborted();
                  await tx.put('channel_checkpoints', {
                    id: recordId,
                    expectedRevision: previous?.revision ?? null,
                    value: { checkpoint },
                  });
                  writeSignal.throwIfAborted();
                },
                { stream: 'events' },
              );
            },
            async deleteCheckpoint(connectionId, groupId, runSignal) {
              if (connectionId !== id) throw new ChannelError('invalid_input');
              if (groupId !== undefined && !/^[a-zA-Z0-9_-]{1,100}$/.test(groupId))
                throw new ChannelError('invalid_input');
              const writeSignal = runSignal ? AbortSignal.any([signal, runSignal]) : signal;
              writeSignal.throwIfAborted();
              await deps.storage.transaction(
                context,
                async (tx) => {
                  writeSignal.throwIfAborted();
                  const recordId =
                    groupId === undefined ? checkpointId : groupKey(context, id, groupId);
                  await tx.delete('channel_checkpoints', recordId);
                  writeSignal.throwIfAborted();
                },
                { stream: 'events' },
              );
            },
          });
          const activeEntry: Active = { ...entry, adapter };
          entry = activeEntry;
          active.set(identity, activeEntry);
          await adapter.start(connection);
          if (
            deps.loadIngressKey &&
            adapter.receive &&
            adapter.capabilities().ingress.includes('webhook')
          ) {
            const secret = await deps.loadIngressKey(context, id);
            signal.throwIfAborted();
            if (!secret || ingress.has(secret)) throw new ChannelError('unavailable');
            activeEntry.ingressKey = secret;
            ingress.set(secret, activeEntry);
            abort.signal.addEventListener('abort', () => ingress.delete(secret), { once: true });
          }
          if (entry.connection.lastError === 'unauthorized') throw new ChannelError('unauthorized');
          signal.throwIfAborted();
          entry.connection = { ...entry.connection, state: 'connected' };
          await save(context, entry.connection);
          if (entry.connection.lastError === 'unauthorized') throw new ChannelError('unauthorized');
          return entry.connection;
        } catch (error) {
          abort.abort();
          await adapter?.stop(id);
          await Promise.allSettled([...entry.calls]);
          active.delete(identity);
          // An npm package can carry another copy of the contracts module.
          const packageAuthorizationError =
            mounted.has(packageKey(context, plugin.manifest.id)) &&
            error instanceof Error &&
            error.name === 'ChannelError' &&
            'code' in error &&
            (error.code === 'unauthorized' || error.code === 'insufficient_scope')
              ? error.code
              : undefined;
          const code =
            entry.connection.lastError === 'unauthorized'
              ? 'unauthorized'
              : error instanceof ChannelError
                ? error.code
                : (packageAuthorizationError ?? 'unavailable');
          if (initialIdentity) throw new ChannelError(code);
          await save(context, {
            ...connection,
            state: code === 'unauthorized' ? 'reauthorization_required' : 'disconnected',
            lastError: code,
            ...(code === 'insufficient_scope' &&
            error instanceof ChannelError &&
            error.missingPermissionSources?.length
              ? { missingPermissionSources: error.missingPermissionSources }
              : {}),
          });
          if (code === 'unavailable' && registrations.get(id)?.enabledByDefault)
            scheduleConnectionRetry(
              context,
              id,
              retry ? Math.min(retry.delayMs * 2, 120_000) : 15_000,
            );
          throw new ChannelError(code);
        }
      };
      return alreadyLocked ? run() : serial(context, id, run);
    },
    async disconnect(context, id) {
      const identity = key(context, id);
      const abortStarting = () => {
        for (const [attempt, owner] of startingConnections) {
          if (owner.identity === identity) attempt.abort();
        }
      };
      abortStarting();
      cancelConnectionRetry(identity);
      await cancelAuthorization(context, id);
      abortStarting();
      active.get(identity)?.abort.abort();
      await serial(context, id, async () => {
        cancelConnectionRetry(identity);
        const plugin = registrations.get(id)?.plugin;
        if (!plugin || !permitted(context, id)) throw new ChannelError('invalid_input');
        const entry = active.get(key(context, id));
        if (entry) {
          entry.abort.abort();
          await Promise.allSettled([...entry.calls]);
          await entry.adapter.stop(id);
          active.delete(key(context, id));
        }
        await save(context, {
          connectionId: id,
          pluginId: plugin.manifest.id,
          applicationId: registrations.get(id)?.applicationId ?? plugin.manifest.id,
          state: 'disconnected',
        });
      });
    },
    list: async (context) => {
      await loadBindings(context);
      return deps.storage.transaction(context, async (tx) => {
        const result: ChannelConnection[] = [];
        for (const [id, { plugin }] of registrations) {
          if (!permitted(context, id)) continue;
          const saved = await tx.get<ChannelConnection>('connections', localId(context, id));
          if (!saved) continue;
          result.push({
            ...saved.value,
            applicationId: saved.value.applicationId ?? plugin.manifest.id,
          });
        }
        return result;
      });
    },
    async sync(context, id, groupId) {
      const registration = registrations.get(id);
      if (registration?.syncGroups) {
        const entry = requireActive(context, id);
        if (!entry.adapter.sync) throw new ChannelError('unsupported');
        const groups =
          groupId === undefined
            ? registration.syncGroups
            : registration.syncGroups.filter((group) => group.id === groupId);
        if (!groups.length) throw new ChannelError('invalid_input');
        const sync = entry.adapter.sync.bind(entry.adapter);
        const results = await Promise.allSettled(
          groups.map((group) =>
            interactive(context, entry, () =>
              sync({
                groupId: group.id,
                signal: entry.abort.signal,
                progress() {},
              }),
            ),
          ),
        );
        const failure = results.find((result) => result.status === 'rejected');
        if (failure?.status === 'rejected') throw failure.reason;
        return;
      }
      const groups = registration?.pollingGroups;
      if (groupId !== undefined) return syncGroup(context, id, groupId);
      if (groups?.length) {
        const results = await Promise.allSettled(
          groups.map((group) => syncGroup(context, id, group.id)),
        );
        const failure = results.find((result) => result.status === 'rejected');
        if (failure?.status === 'rejected') throw failure.reason;
        return;
      }
      if (requireActive(context, id).adapter.terminateSync)
        return syncGroup(context, id, 'default');
      return serial(context, id, async () => {
        const entry = requireActive(context, id);
        if (!entry.adapter.sync) throw new ChannelError('unsupported');
        try {
          await entry.adapter.sync();
          await clearFailure(context, entry);
        } catch (error) {
          await recordFailure(context, entry, error);
        }
      });
    },
    async diagnostics(context) {
      const connections = await host.list(context);
      return Promise.all(
        connections.map(async (connection) => {
          const groups = await pollingStatuses(context, connection.connectionId);
          const background = await backgroundStatus(context, connection.connectionId);
          const tasks = new Map(background.active);
          if (background.lastFailure && !tasks.has(background.lastFailure.runId))
            tasks.set(background.lastFailure.runId, background.lastFailure);
          return {
            ...connection,
            groups: [...groups, ...tasks.values()].map((status) => structuredClone(status)),
          };
        }),
      );
    },
    ingressKey(context, id) {
      const secret = requireActive(context, id).ingressKey;
      if (!secret) throw new ChannelError('unsupported');
      return secret;
    },
    resolveIngress(id, secret) {
      const entry = ingress.get(secret);
      if (
        !entry ||
        entry.connection.connectionId !== id ||
        requireActive(entry.owner, id) !== entry
      )
        throw new ChannelError('unauthorized');
      return entry.owner;
    },
    receive: (context, id, input) =>
      serial(context, id, async () => {
        const entry = requireActive(context, id);
        if (!entry.adapter.receive) throw new ChannelError('unsupported');
        try {
          const receipts = await entry.adapter.receive(input);
          await clearFailure(context, entry);
          return receipts;
        } catch (error) {
          return recordFailure(context, entry, error);
        }
      }),
    deliver: (context, input) =>
      serial(context, input.connectionId, async () => {
        const entry = requireActive(context, input.connectionId);
        if (!entry.adapter.capabilities().outbound) throw new ChannelError('unsupported');
        return entry.adapter.deliver(input);
      }),
    async restore(context) {
      if (closed) return;
      await loadBindings(context);
      if (closed) return;
      const needsPresentation = (
        record: ChannelConnection & { presentation?: ChannelPresentation },
        applicationId: string,
      ) =>
        !record.presentation ||
        (!record.presentation.logo &&
          record.presentation.name === applicationId &&
          !record.presentation.description);
      const raceLifetime = <T>(work: Promise<T>): Promise<T | undefined> => {
        if (closed || lifetime.signal.aborted) {
          void work.catch(() => {});
          return Promise.resolve(undefined);
        }
        return new Promise<T | undefined>((resolve, reject) => {
          const onAbort = () => {
            void work.catch(() => {});
            resolve(undefined);
          };
          lifetime.signal.addEventListener('abort', onAbort, { once: true });
          work.then(
            (value) => {
              lifetime.signal.removeEventListener('abort', onAbort);
              resolve(value);
            },
            (error) => {
              lifetime.signal.removeEventListener('abort', onAbort);
              reject(error);
            },
          );
        });
      };
      await Promise.allSettled(
        [...registrations.values()].map(async (registration) => {
          const id = registration.connectionId;
          try {
            if (closed || !permitted(context, id)) return;
            const initial = await deps.storage.transaction(context, (tx) =>
              tx.get<ChannelConnection & { presentation?: ChannelPresentation }>(
                'connections',
                localId(context, id),
              ),
            );
            if (closed) return;
            let prefetchedPresentation: ChannelPresentation | undefined;
            const deployment = deploymentFor(context, registration.plugin.manifest.id);
            if (
              initial &&
              registration.applicationId &&
              deployment &&
              !deployment.registration &&
              needsPresentation(initial.value, registration.applicationId)
            ) {
              try {
                const page = await raceLifetime(
                  deployment.applications(context, {
                    applicationId: registration.applicationId,
                  }),
                );
                if (closed || !page) return;
                const app = page.applications.find(
                  (a) =>
                    a.applicationId === registration.applicationId &&
                    a.pluginId === deployment.manifest.id,
                );
                if (app) prefetchedPresentation = app.presentation;
              } catch {
                log.warn('channel.presentation.unavailable', { connectionId: id });
              }
            }
            if (closed) return;
            await serial(context, id, async () => {
              const identity = key(context, id);
              const attempt = new AbortController();
              startingConnections.set(attempt, { identity });
              try {
                const currentRegistration = registrations.get(id);
                if (
                  closed ||
                  attempt.signal.aborted ||
                  !currentRegistration ||
                  !permitted(context, id)
                )
                  return;
                const current = await deps.storage.transaction(context, (tx) =>
                  tx.get<ChannelConnection & { presentation?: ChannelPresentation }>(
                    'connections',
                    localId(context, id),
                  ),
                );
                if (closed || attempt.signal.aborted) return;
                if (
                  prefetchedPresentation &&
                  current &&
                  currentRegistration.applicationId &&
                  needsPresentation(current.value, currentRegistration.applicationId)
                ) {
                  currentRegistration.plugin = {
                    ...currentRegistration.plugin,
                    presentation: prefetchedPresentation,
                  };
                  await save(context, current.value);
                }
                if (closed || attempt.signal.aborted) return;
                if (active.get(identity)?.connection.state === 'connected') return;
                if (
                  current?.value.state === 'connected' ||
                  current?.value.state === 'connecting' ||
                  (currentRegistration.enabledByDefault &&
                    (!current ||
                      (current.value.state === 'disconnected' &&
                        current.value.lastError === 'unavailable')))
                ) {
                  try {
                    await host.connect(context, id, {
                      startSignal: attempt.signal,
                      alreadyLocked: true,
                    });
                  } catch {
                    /* connect persists a safe diagnostic; one failed source must not disable others. */
                  }
                }
              } finally {
                startingConnections.delete(attempt);
              }
            });
          } catch {
            log.warn('channel.restore.failed', { connectionId: id });
          }
        }),
      );
    },
    async close() {
      closed = true;
      for (const retry of connectionRetries.values()) clearTimeout(retry.timer);
      connectionRetries.clear();
      // Cancel connecting adapters and active syncs before waiting for either queue.
      lifetime.abort();
      for (const attempt of startingConnections.keys()) attempt.abort();
      for (const entry of active.values()) entry.abort.abort();
      for (const flow of authorizationFlows.values()) flow.abort.abort();
      await Promise.all([...authorizationFlows.values()].map((flow) => flow.work));
      authorizationFlows.clear();
      await Promise.allSettled([...queues.values()]);
      const results = await Promise.allSettled(
        [...active.values()].map(async (entry) => {
          await Promise.allSettled([...entry.calls]);
          await entry.adapter.stop(entry.connection.connectionId);
        }),
      );
      active.clear();
      await Promise.allSettled([...statusWrites]);
      clearInterval(watchdog);
      if (results.some((result) => result.status === 'rejected'))
        throw new Error('channel_stop_failed');
    },
  };
  return host;
}
