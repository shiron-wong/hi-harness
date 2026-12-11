import { randomUUID } from 'node:crypto';
import { createLogger } from '@hh/observability';
import { listReferencePage, listReferenceProjects } from './reference-projects.js';
import {
  EventDispatchSchema,
  eventDispatchTools,
  eventDispatchTool,
  eventMaterialReadTool,
  EventMaterialReadSchema,
  ApplicationError,
  assertDataScope,
  dataScopeKey,
  isRuntimeKind,
} from '@hh/contracts';
import { WorkspaceError, type Harness, ExtensionBridge, type HookName } from '@hh/harness-adapter';
import type {
  RequestContext,
  ChatProfile,
  RuntimeCapabilities,
  SessionReferenceProjectsInput,
  RuntimeAdapter,
  RuntimeRunHandle,
  ToolOrigin,
} from '@hh/contracts';
import type {
  ConfiguredRuntimeHost,
  RuntimeHostOptions,
  RuntimeProfile,
  RuntimeProfileConfiguration,
  RuntimeBinding,
} from './api.js';
import { createToolExtension } from './tool-extension.js';
import { managedModelProviderPrefix } from './model-settings.js';
import type { PluginDefinition } from '@hh/plugin-sdk';

interface RuntimeConnection {
  harness: Harness;
  modelRoute?: string;
  entryPath?: string;
  entryIdentity?: string;
  isCurrent(): boolean;
  adapter: RuntimeAdapter;
  resolveToolOrigin(sessionId: string): ToolOrigin | null;
  idle(): boolean;
  closing?: Promise<void>;
  cacheKey: string;
  close(): Promise<void>;
}

interface DesktopDefaultAttempt {
  ready: Promise<RuntimeConnection>;
  capabilities?: RuntimeCapabilities;
  connected?: boolean;
  connection?: RuntimeConnection;
  recovery?: Promise<RuntimeConnection>;
  cleanup?: Promise<void>;
  failure?: unknown;
  failureCode?: ChatProfile['connectionFailure'];
  retire(error: unknown): Promise<void>;
}

interface DesktopDefaultStartup {
  attemptId: string;
  startedAt: number;
  signal: AbortSignal;
  ownResource(close: () => Promise<void>): void;
  onConnectionLost(): void;
  onConnectionRestored(): void;
}

const desktopStartupTimeoutMs = 40_000;

class DesktopStartupError extends Error {
  constructor(readonly code: NonNullable<ChatProfile['connectionFailure']>) {
    super(code);
  }
}

const startupLog = createLogger('runtime-host');

function productHistorySession({
  nativeSessionId,
  nativeSessionVersion,
  title,
  cwd,
  updatedAt,
}: import('@hh/contracts').RuntimeHistorySession) {
  return {
    nativeSessionId,
    nativeSessionVersion,
    title,
    ...(cwd !== undefined ? { cwd } : {}),
    ...(updatedAt !== undefined ? { updatedAt } : {}),
  };
}

export function createRuntimeHost(
  options: RuntimeHostOptions,
  initialProfiles: readonly RuntimeProfileConfiguration[],
): ConfiguredRuntimeHost {
  const profiles = new Map<string, RuntimeProfileConfiguration>();
  const owners = new Map<string, string>();
  function registerProfile(profile: RuntimeProfileConfiguration) {
    if (closed) throw new Error('runtime_host_closed');
    if (profiles.has(profile.profileId)) throw new Error('duplicate_runtime_profile');
    if (!isRuntimeKind(profile.kind)) throw new Error('invalid_runtime_profile');
    if (profile.resourceEndpoint) {
      if (!profile.scope?.agentId) throw new Error(profile.kind + '_agent_binding_required');
      const owner = dataScopeKey({ ...profile.scope, agentId: profile.scope.agentId });
      const endpoint = JSON.stringify([profile.kind, profile.resourceEndpoint]);
      if (owners.has(endpoint) && owners.get(endpoint) !== owner)
        throw new Error(
          profile.kind === 'openclaw'
            ? 'openclaw_gateway_binding_shared'
            : 'opencode_server_binding_shared',
        );
      owners.set(endpoint, owner);
    }
    profiles.set(profile.profileId, profile);
  }
  const referenceReaders = new Map<string, Harness>();
  const connections = new Map<string, Promise<RuntimeConnection>>();
  const desktopDefaults = new Map<string, DesktopDefaultAttempt>();
  const sessionAdapters = new Map<string, RuntimeAdapter>();
  const facades = new WeakMap<RuntimeAdapter, RuntimeAdapter>();
  const runAdapters = new Map<string, RuntimeAdapter>();
  let closed = false;
  for (const profile of initialProfiles) registerProfile(profile);
  const permitted = (context: RequestContext, profile: RuntimeProfileConfiguration) =>
    (!profile.principalId || profile.principalId === context.principalId) &&
    (!profile.scope ||
      (profile.scope.tenantId === context.scope.tenantId &&
        profile.scope.accountId === context.scope.accountId &&
        (!profile.scope.agentId || profile.scope.agentId === context.scope.agentId)));
  const modelTarget = (profile: RuntimeProfile) => ({
    kind: profile.kind,
    protocols: profile.modelProtocols ?? [],
  });
  const publicProfile = (p: RuntimeProfileConfiguration): RuntimeProfile => ({
    profileId: p.profileId,
    hostId: p.hostId,
    kind: p.kind,
    modelProtocols: p.modelProtocols ?? [],
    ...(p.hostTools === false ? { hostTools: false } : {}),
    ...(p.defaultPermission ? { defaultPermission: p.defaultPermission } : {}),
  });
  const connectionKey = (context: RequestContext, id: string) =>
    JSON.stringify([dataScopeKey(context.scope), context.principalId, id]);
  const revisions = new Map<string, number>();
  const cachePrefix = (context: RequestContext, id: string) =>
    connectionKey(context, id) + '\n' + (revisions.get(id) ?? 0) + '\n';
  const defaultKey = (context: RequestContext, profileId: string) =>
    cachePrefix(context, profileId) + 'native';
  const authorized = (context: RequestContext, id: string): RuntimeProfileConfiguration => {
    assertDataScope(context.scope);
    const profile = profiles.get(id);
    if (closed || !profile || !permitted(context, profile))
      throw new ApplicationError('forbidden', 'runtime_profile_forbidden');
    return profile;
  };
  const enabled = () => options.registry?.policy('hh-tools')?.enabled !== false;
  const definition = async (
    context: RequestContext,
    catalog?: 'registered',
    profile?: RuntimeProfileConfiguration,
  ) => {
    return {
      systemPrompt: enabled() ? options.systemPrompt : '',
      version: '3',
      tools:
        enabled() && profile?.hostTools !== false
          ? await options.tools.list(context, 'native', catalog)
          : [],
    };
  };
  async function sidechatTools(
    context: RequestContext,
    profile: RuntimeProfileConfiguration,
    catalog?: 'registered',
  ) {
    const names = options.sidechatToolNames;
    if (!names?.length || !['codex', 'pi'].includes(profile.kind)) return [];
    return (await definition(context, catalog)).tools.filter((tool) => names.includes(tool.name));
  }
  const createExtension = async (
    context: RequestContext,
    invoke: Parameters<typeof createToolExtension>[1] = (invocation) =>
      options.tools.invoke(context, invocation),
    profile?: RuntimeProfileConfiguration,
  ) => {
    if (!enabled()) return { id: 'hh-tools', version: '3', tools: [], systemPrompt: '' };
    const catalog = await definition(context, 'registered', profile);
    return createToolExtension(
      profile && options.managedSystemPrompt !== undefined
        ? { ...catalog, systemPrompt: options.managedSystemPrompt }
        : catalog,
      invoke,
      Object.fromEntries(
        (
          [
            'session.before',
            'session.after',
            'run.before',
            'run.after',
            'tool.before',
            'tool.after',
          ] as HookName[]
        ).map((name) => [
          name,
          (event: Parameters<NonNullable<RuntimeHostOptions['onHook']>>[1]) =>
            options.onHook?.(context, event) ?? Promise.resolve(),
        ]),
      ),
    );
  };
  const nativePlugin: PluginDefinition<import('@hh/harness-adapter').Extension, RequestContext> = {
    manifest: {
      id: 'hh-tools',
      name: 'PA 工具接入',
      description: '将 PA 已授权的工具接入 Codex、OpenClaw 等执行环境，让助手在处理任务时调用。',
      localization: {
        defaultLocale: 'zh-CN',
        translations: {
          en: {
            name: 'Assistant tool access',
            description:
              'Make authorized tools available to the assistant in runtimes such as Codex and OpenClaw.',
          },
        },
      },
      kind: 'runtime',
      version: '3',
      contractVersion: 1,
      implementation: 'experimental',
    },
    create: (context) => createExtension(context),
  };
  options.registry?.register(nativePlugin);
  const bridges = new Map<string, Promise<ExtensionBridge>>();
  const bridgeFor = (context: RequestContext) => {
    const key = JSON.stringify([dataScopeKey(context.scope), context.principalId]);
    let bridge = bridges.get(key);
    if (!bridge) {
      bridge = createExtension(structuredClone(context))
        .then((extension) =>
          ExtensionBridge.listen([
            ...(extension.tools ?? []),
            ...eventDispatchTools.map((tool) => ({
              ...tool,
              inputSchema: tool.inputSchema as Record<string, import('@hh/harness-adapter').Json>,
            })),
          ]),
        )
        .catch((error) => {
          bridges.delete(key);
          throw error;
        });
      bridges.set(key, bridge);
    }
    return bridge;
  };
  const connect = async (
    cacheKey: string,
    context: RequestContext,
    profile: RuntimeProfileConfiguration,
    selected?: Awaited<ReturnType<import('./api.js').RuntimeModelRegistry['resolve']>>,
    nativeSession = false,
    startup?: DesktopDefaultStartup,
  ): Promise<RuntimeConnection> => {
    const revision = revisions.get(profile.profileId);
    const trusted = structuredClone(context);
    let binding: RuntimeBinding;
    const invoke: Parameters<typeof createToolExtension>[1] = (invocation) =>
      profile.boundToolOrigin && options.invokeBoundTool
        ? options.invokeBoundTool(trusted, invocation, binding.resolveToolOrigin(invocation.runId))
        : options.tools.invoke(trusted, invocation);
    startup?.signal.throwIfAborted();
    const prepareExtension = async () =>
      nativeSession
        ? createToolExtension(
            {
              version: '1',
              systemPrompt: '',
              tools: await sidechatTools(trusted, profile, 'registered'),
            },
            invoke,
          )
        : createExtension(trusted, invoke, profile);
    const preparing = prepareExtension().catch((error: unknown) => {
      if (!startup) throw error;
      throw new DesktopStartupError('tool_catalog_failed');
    });
    if (startup) {
      // The native child and tools have independent preparation. Own the child before
      // waiting for the catalog, which may outlive this startup attempt.
      const toolPhase = (phase: 'tools_ready' | 'tools_failed') => {
        if (!startup.signal.aborted)
          startupLog.info('runtime.codex.default_startup', {
            attemptId: startup.attemptId,
            phase,
            elapsedMs: Math.round(performance.now() - startup.startedAt),
          });
      };
      void preparing.then(
        () => toolPhase('tools_ready'),
        () => toolPhase('tools_failed'),
      );
    }
    const resource = await profile.create({
      context: trusted,
      nativeSession,
      ...(startup
        ? { startup: { attemptId: startup.attemptId, startedAt: startup.startedAt } }
        : { extension: await preparing }),
      ...(selected ? { model: selected.model } : {}),
      ...(startup
        ? {
            onConnectionLost: startup.onConnectionLost,
            onConnectionRestored: startup.onConnectionRestored,
          }
        : {}),
      bridge: () => bridgeFor(trusted),
    });
    let disposal: Promise<void> | undefined;
    const closeResource = () => (startup ? (disposal ??= resource.close()) : resource.close());
    startup?.ownResource(closeResource);
    startup?.signal.throwIfAborted();
    const sdk = resource.harness;
    let extension: Awaited<typeof preparing>;
    if (startup) {
      const signal = startup.signal;
      let onAbort: () => void;
      const cancelled = new Promise<never>((_resolve, reject) => {
        onAbort = () => reject(signal.reason);
        signal.addEventListener('abort', onAbort, { once: true });
      });
      const ready = sdk.describe().then((info) => {
        if (info.availability !== 'ready') throw new DesktopStartupError('driver_unavailable');
      });
      try {
        [extension] = await Promise.race([Promise.all([preparing, ready]), cancelled]);
      } finally {
        signal.removeEventListener('abort', onAbort!);
      }
      signal.throwIfAborted();
      sdk.mount(extension);
    } else extension = await preparing;
    binding = await options
      .bindRuntime({
        harness: sdk,
        context: trusted,
        profile,
        nativeSession,
        extension,
        activeToolNames: async (session) =>
          (nativeSession
            ? await sidechatTools(trusted, profile)
            : (await definition(trusted, undefined, profile)).tools
          )
            .filter(
              (tool) =>
                !tool.interactiveOnly ||
                session?.purpose !== 'sidechat' ||
                session.sidechatOrigin === 'hh',
            )
            .map((tool) => tool.name),
        ...(selected?.beginRun ? { beginRun: selected.beginRun } : {}),
        ...(profile.artifactRoot ? { artifactRoot: profile.artifactRoot } : {}),
        product: {
          ...(options.storage ? { storage: options.storage } : {}),
          ...(options.onSubagentActivity
            ? {
                onSubagentActivity: (activityContext, activity) =>
                  options.onSubagentActivity!(activityContext, {
                    ...activity,
                    ...(nativeSession ? { nativeSession: true } : {}),
                  }),
              }
            : {}),
          ...(options.onSubagentError ? { onSubagentError: options.onSubagentError } : {}),
          ...(options.computerUseAccess ? { computerUseAccess: options.computerUseAccess } : {}),
        },
        bindSession(id, bound) {
          const key = connectionKey(trusted, profile.profileId) + '\n' + id;
          if (bound) sessionAdapters.set(key, binding.adapter);
          else sessionAdapters.delete(key);
        },
        bindRun(id, bound) {
          const key = connectionKey(trusted, profile.profileId) + '\n' + id;
          if (bound) runAdapters.set(key, binding.adapter);
          else runAdapters.delete(key);
        },
      })
      .catch(async (error) => {
        if (!startup) await closeResource();
        throw error;
      });
    return {
      harness: sdk,
      isCurrent: () => revision === revisions.get(profile.profileId),
      ...(resource.entryIdentity ? { entryIdentity: resource.entryIdentity } : {}),
      ...(resource.entryPath ? { entryPath: resource.entryPath } : {}),
      ...(selected ? { modelRoute: selected.model.baseUrl } : {}),
      adapter: binding.adapter,
      cacheKey,
      idle: binding.idle,
      resolveToolOrigin: binding.resolveToolOrigin,
      async close() {
        try {
          await binding.close();
        } finally {
          await closeResource();
        }
      },
    };
  };

  const unavailable = () => new ApplicationError('unavailable', '执行器暂不可用');
  function desktopDefaultStatus(
    context: RequestContext,
    profile: RuntimeProfileConfiguration,
  ): ChatProfile {
    const attempt = desktopDefaults.get(defaultKey(context, profile.profileId));
    return {
      ...publicProfile(profile),
      desktopDefaultConnection: true,
      ...(attempt?.connected && attempt.capabilities
        ? { availability: 'ready', capabilities: attempt.capabilities }
        : {
            availability: 'unavailable',
            ...(attempt && !attempt.cleanup && (!attempt.capabilities || attempt.recovery)
              ? { recovering: true }
              : attempt?.failureCode
                ? { connectionFailure: attempt.failureCode }
                : {}),
          }),
    };
  }
  function startDesktopDefault(
    context: RequestContext,
    profile: RuntimeProfileConfiguration,
    trigger: 'activation' | 'retry' | 'use' = 'use',
  ): Promise<RuntimeConnection> {
    const key = defaultKey(context, profile.profileId);
    const previous = desktopDefaults.get(key);
    if (previous && !previous.cleanup) {
      if (!previous.connection || previous.connected) return previous.ready;
      if (previous.recovery) return previous.recovery;
      const current = previous.connection;
      const recovery = (async () => {
        try {
          if ((await current.harness.reconnect()).availability !== 'ready')
            throw new DesktopStartupError('driver_unavailable');
          if (previous.cleanup) throw unavailable();
          previous.connected = true;
          delete previous.failureCode;
          return current;
        } catch (error) {
          previous.failureCode =
            error instanceof DesktopStartupError ? error.code : 'driver_unavailable';
          throw error;
        } finally {
          delete previous.recovery;
        }
      })();
      previous.recovery = recovery;
      return recovery;
    }
    if (previous && trigger === 'activation') return Promise.reject(previous.failure);
    const priorCleanup = previous?.cleanup;
    const trusted = structuredClone(context);
    const attemptId = randomUUID();
    const startedAt = performance.now();
    const mark = (
      phase: 'attempt_started' | 'factory_started' | 'ready' | 'retired' | 'reaped' | 'reap_failed',
      outcome?: 'host_close' | 'startup_failed' | 'transport_closed',
    ) =>
      startupLog.info('runtime.codex.default_startup', {
        attemptId,
        requestId: trusted.requestId,
        phase,
        ...((phase === 'retired' || phase === 'reap_failed') && attempt.failureCode
          ? { failureCode: attempt.failureCode }
          : {}),
        ...(phase === 'attempt_started' ? { trigger } : {}),
        ...(outcome ? { outcome } : {}),
        elapsedMs: Math.round(performance.now() - startedAt),
      });
    let resolveReady!: (connection: RuntimeConnection) => void;
    let rejectReady!: (error: unknown) => void;
    const ready = new Promise<RuntimeConnection>((resolve, reject) => {
      resolveReady = resolve;
      rejectReady = reject;
    });
    const controller = new AbortController();
    let closeResource: (() => Promise<void>) | undefined;
    let connection: RuntimeConnection | undefined;
    const attempt: DesktopDefaultAttempt = { ready, retire };
    mark('attempt_started');
    desktopDefaults.set(key, attempt);
    const timeout = setTimeout(
      () => retire(new DesktopStartupError('startup_deadline'), 'startup_failed'),
      desktopStartupTimeoutMs,
    );
    timeout.unref();
    const work = (async () => {
      await priorCleanup;
      controller.signal.throwIfAborted();
      mark('factory_started');
      connection = await connect(key, trusted, profile, undefined, false, {
        attemptId,
        startedAt,
        signal: controller.signal,
        ownResource(close) {
          closeResource = close;
        },
        onConnectionLost() {
          if (attempt.cleanup) return;
          attempt.connected = false;
          attempt.failureCode = 'transport_closed';
          if (!attempt.connection)
            retire(new DesktopStartupError('transport_closed'), 'transport_closed');
        },
        onConnectionRestored() {
          if (attempt.cleanup || !attempt.connection) return;
          attempt.connected = true;
          delete attempt.failureCode;
        },
      });
      controller.signal.throwIfAborted();
      const capabilities = await connection.adapter.capabilities();
      controller.signal.throwIfAborted();
      attempt.capabilities = capabilities;
      attempt.connection = connection;
      attempt.connected = true;
      clearTimeout(timeout);
      connections.set(key, attempt.ready);
      mark('ready');
      resolveReady(connection);
    })();
    function retire(
      error: unknown,
      outcome: 'host_close' | 'startup_failed' | 'transport_closed' = 'host_close',
    ): Promise<void> {
      if (attempt.cleanup) return attempt.cleanup;
      clearTimeout(timeout);
      const wasReady = attempt.connection !== undefined;
      attempt.failure = error;
      attempt.failureCode = error instanceof DesktopStartupError ? error.code : 'startup_failed';
      mark('retired', outcome);
      delete attempt.capabilities;
      attempt.connected = false;
      delete attempt.connection;
      if (connections.get(key) === attempt.ready) connections.delete(key);
      rejectReady(error);
      controller.abort(error);
      // Interrupt the handshake if the resource has arrived. If creation is still in
      // flight, this attempt owns and closes its late result before a retry can spawn.
      if (!wasReady) void closeResource?.().catch(() => {});
      attempt.cleanup = work
        .catch(() => {})
        .then(async () => {
          await priorCleanup;
          if (connection) await connection.close();
          else await closeResource?.();
        })
        .then(
          () => mark('reaped'),
          (error: unknown) => {
            attempt.failureCode = 'cleanup_failed';
            mark('reap_failed');
            throw error;
          },
        );
      void attempt.cleanup.catch(() => {});
      return attempt.cleanup;
    }
    void work.catch((error) => {
      retire(error, 'startup_failed');
    });
    void attempt.ready.catch(() => {});
    return attempt.ready;
  }
  const connectionFor = async (
    context: RequestContext,
    requested: RuntimeProfile,
    selection?: {
      model?: import('@hh/contracts').RuntimeModelSelection;
      conversationId: string;
      nativeSession?: boolean;
      nativeSessionId?: string;
    },
  ) => {
    const profile = authorized(context, requested.profileId);
    if (requested.kind !== profile.kind || requested.hostId !== profile.hostId)
      throw new Error('runtime_profile_mismatch');
    const selected =
      selection?.model?.configurationId || selection?.model?.accountProviderId
        ? await options.modelRegistry?.resolve(
            context,
            modelTarget(profile),
            selection.model,
            selection.conversationId,
          )
        : undefined;
    if ((selection?.model?.configurationId || selection?.model?.accountProviderId) && !selected)
      throw new Error('model_registry_unavailable');
    if (profile.desktopDefaultConnection && !selection?.nativeSession && !selected)
      return startDesktopDefault(context, profile);
    const key =
      cachePrefix(context, profile.profileId) +
      (selection?.nativeSession
        ? profile.nativeSessionScope === 'thread'
          ? 'sidechat:' + (selection.nativeSessionId ?? selection.conversationId)
          : profile.nativeSessionScope === 'conversation-model'
            ? 'sidechat:' +
              JSON.stringify([
                selection.conversationId,
                selected?.model.provider ?? selection.model?.provider,
                selected?.model.id ?? selection.model?.id,
              ])
            : 'sidechat'
        : selected
          ? JSON.stringify([selection?.conversationId, selected.model.provider])
          : 'native');
    let connection = connections.get(key);
    if (connection) {
      const current = await connection;
      if (current.closing) {
        await current.closing;
        if (connections.get(key) === connection) connections.delete(key);
        return connectionFor(context, requested, selection);
      }
    }
    if (
      connection &&
      selection?.nativeSession &&
      selection.nativeSessionId &&
      profile.nativeSessionScope === 'thread'
    ) {
      const previous = connection;
      const current = await previous;
      if (connections.get(key) !== previous) return connectionFor(context, requested, selection);
      if (current.modelRoute !== selected?.model.baseUrl) {
        if (!current.idle()) throw new Error('runtime_session_busy');
        const nativeId = selection.nativeSessionId;
        const replacement = (async () => {
          try {
            // A newly named thread can still belong to its creation connection.
            // Confirm it is readable before releasing that writer.
            await (await current.harness.workspace()).thread(nativeId);
          } catch (error) {
            if (connections.get(key) === connection) connections.set(key, previous);
            throw error;
          }
          if (!current.idle()) {
            if (connections.get(key) === connection) connections.set(key, previous);
            throw new Error('runtime_session_busy');
          }
          await (current.closing ??= current.close());
          return connect(key, context, profile, selected, true);
        })();
        connection = replacement.catch((error) => {
          if (connections.get(key) === connection) connections.delete(key);
          throw error;
        });
        connections.set(key, connection);
      }
    }
    if (!connection) {
      connection = connect(key, context, profile, selected, selection?.nativeSession).catch(
        (error) => {
          connections.delete(key);
          throw error;
        },
      );
      connections.set(key, connection);
    }
    return connection;
  };
  const acquire: ConfiguredRuntimeHost['acquire'] = async (context, requested, selection) => {
    const connection = await connectionFor(context, requested, selection);
    const adapter = connection.adapter;
    const cached = facades.get(adapter);
    if (cached) return cached;
    const prefix = connectionKey(context, requested.profileId) + '\n';
    async function releaseIdleConnection() {
      if (
        (connection.isCurrent() &&
          !(selection?.nativeSession
            ? profiles.get(requested.profileId)?.nativeSessionScope !== undefined
            : selection?.model?.configurationId || selection?.model?.accountProviderId)) ||
        !connection.idle()
      )
        return;
      const key = connection.cacheKey;
      const pending = connections.get(key);
      if (
        !pending ||
        (await pending) !== connection ||
        connections.get(key) !== pending ||
        !connection.idle()
      )
        return;
      // 关闭期间同键调用等待，关闭完成后只移除原实例。
      await closeCachedConnection(key, connection);
      if (connections.get(key) === pending) connections.delete(key);
    }
    const byRun = (handle: RuntimeRunHandle) => runAdapters.get(prefix + handle.runId) ?? adapter;
    const bySession = (id: string) => sessionAdapters.get(prefix + id) ?? adapter;
    // Execution reacquires by profile; route persisted Session/Run identities to their frozen connection.
    const facade: RuntimeAdapter = {
      ...adapter,
      isCurrent: connection.isCurrent,
      capabilities: (handle) => (handle ? byRun(handle) : adapter).capabilities(),
      async createSession(input) {
        try {
          if (connection.closing || !connection.isCurrent()) {
            await connection.closing;
            const current = await acquire(context, requested, selection);
            return current.createSession(input);
          }
          return await adapter.createSession(input);
        } catch (error) {
          await releaseIdleConnection();
          throw error;
        }
      },
      ...(adapter.updateSessionModel
        ? {
            updateSessionModel: (session, context) =>
              bySession(session.runtimeSessionId).updateSessionModel!(session, context),
          }
        : {}),
      ...(adapter.updateSessionSystemPrompt
        ? {
            updateSessionSystemPrompt: (session, context) =>
              bySession(session.runtimeSessionId).updateSessionSystemPrompt!(session, context),
          }
        : {}),
      send: (input) => bySession(input.runtimeSessionId).send(input),
      async *observe(handle, afterSequence) {
        yield* byRun(handle).observe(handle, afterSequence);
      },
      steer: (handle, instruction) => byRun(handle).steer(handle, instruction),
      interrupt: (handle) => byRun(handle).interrupt(handle),
      respondUserInput: (handle, id, answers) =>
        byRun(handle).respondUserInput!(handle, id, answers),
      respondApproval: (handle, id, decision) =>
        byRun(handle).respondApproval(handle, id, decision),
      reconcile: (handle) => byRun(handle).reconcile(handle),
      async closeSession(session) {
        const owner = sessionAdapters.get(prefix + session.runtimeSessionId);
        if (owner && owner !== adapter) return facades.get(owner)!.closeSession(session);
        await adapter.closeSession(session);
        await releaseIdleConnection();
      },
    };
    facades.set(adapter, facade);
    return facade;
  };
  async function closeCachedConnection(key: string, connection: RuntimeConnection) {
    const attempt = desktopDefaults.get(key);
    connection.closing ??= attempt ? attempt.retire(unavailable()) : connection.close();
    await connection.closing;
    if (desktopDefaults.get(key) === attempt) desktopDefaults.delete(key);
  }
  function exposesHistory(profile: RuntimeProfileConfiguration): boolean {
    return profile.historySidechat === true;
  }
  function historyProfile(context: RequestContext, profileId: string) {
    const profile = authorized(context, profileId);
    if (!exposesHistory(profile)) throw new Error('unsupported_history_source');
    return profile;
  }
  function historyConnection(context: RequestContext, profile: RuntimeProfileConfiguration) {
    return connectionFor(context, profile, { conversationId: '', nativeSession: true });
  }
  function inference(profile: RuntimeProfileConfiguration) {
    if (!profile.nativeInference)
      throw new ApplicationError('unavailable', 'graph_native_inference_unsupported');
    return profile.nativeInference;
  }
  return {
    async runEventDispatch(context, input) {
      const profile = authorized(context, input.profileId);
      const selection = input.model;
      const managed = Boolean(selection?.configurationId || selection?.accountProviderId);
      const resolved =
        managed && selection
          ? await options.modelRegistry?.resolve(
              context,
              modelTarget(profile),
              selection,
              'event-dispatch:' + input.conversationId,
            )
          : undefined;
      if (managed && !resolved) throw unavailable();
      const model = resolved?.model ?? selection;
      const extension = createToolExtension(
        {
          version: '1',
          systemPrompt: '',
          tools: eventDispatchTools,
        },
        async (call) => {
          input.signal.throwIfAborted();
          if (call.name === eventMaterialReadTool.name) {
            const output = await input.readMaterial(EventMaterialReadSchema.parse(call.input));
            return { callId: call.callId, isError: false, output };
          }
          if (call.name !== eventDispatchTool.name)
            throw new ApplicationError('forbidden', 'Unexpected dispatch tool');
          await input.submit(EventDispatchSchema.parse(call.input));
          return { callId: call.callId, isError: false, output: { committed: true } };
        },
      );
      input.signal.throwIfAborted();
      const resource = await profile.create({
        context,
        nativeSession: false,
        ephemeral: true,
        extension,
        bridge: () => bridgeFor(context),
        ...(resolved ? { model: resolved.model } : {}),
      });
      try {
        input.signal.throwIfAborted();
        const session = await resource.harness.createConversation({
          toolNames: eventDispatchTools.map((tool) => tool.name),
          ...(model
            ? { model: { id: model.id, ...(model.provider ? { provider: model.provider } : {}) } }
            : {}),
        });
        try {
          resolved?.beginRun?.(input.attemptId, 'side');
          await resource.harness.run(session.id, input.instruction, {
            signal: input.signal,
            userInputDeniedReason: 'Background event routing is unattended',
            authorizeTool: async ({ name }) =>
              eventDispatchTools.some((tool) => tool.name === name) ? 'allow' : 'deny',
          });
        } finally {
          await resource.harness.closeSession(session.id);
        }
      } finally {
        await resource.close();
      }
    },
    async completeSidechatTitle(context, profileId, input) {
      const profile = authorized(context, profileId);
      input.signal.throwIfAborted();
      const { model } = input;
      if (!profile.sidechatTitleInference) {
        if (
          profile.inference &&
          !model?.configurationId &&
          !model?.accountProviderId &&
          !model?.provider
        )
          return profile.inference.complete(context, {
            ...(model && { model: model.id }),
            prompt: input.prompt,
            maxOutputTokens: 96,
            signal: input.signal,
            namespace: 'sidechat-title',
          });
        throw new ApplicationError(
          'unavailable',
          'Sidechat title inference is unavailable on this profile',
        );
      }
      const managed = model?.configurationId || model?.accountProviderId;
      const route = managed
        ? await options.modelRegistry?.resolve(
            context,
            modelTarget(profile),
            model,
            input.conversationId,
            'one-shot',
          )
        : undefined;
      if (managed && !route)
        throw new ApplicationError('unavailable', 'Sidechat title model is unavailable');
      try {
        input.signal.throwIfAborted();
        route?.beginRun?.(randomUUID(), 'side');
        return await profile.sidechatTitleInference(context, input, route?.model);
      } finally {
        route?.release?.();
      }
    },
    async nativeInferenceModels(context, profileId) {
      const profile = authorized(context, profileId);
      if (profile.inference) return profile.inference.models?.(context) ?? [];
      if (!profile.nativeInference) return [];
      const { harness } = await connectionFor(context, profile);
      if (!harness.canListModels) return [];
      return (await harness.listModels()).filter(
        (model) =>
          model.source === 'native' && !model.provider?.startsWith(managedModelProviderPrefix),
      );
    },
    async checkInference(context, profileId) {
      const profile = authorized(context, profileId);
      if (profile.inference) return profile.inference.check(context, AbortSignal.timeout(4000));
      await inference(profile).check();
    },
    async complete(context, profileId, input) {
      if (profileId === undefined) {
        assertDataScope(context.scope);
        if (closed || !options.defaultInference)
          throw new ApplicationError('unavailable', 'graph_native_inference_unsupported');
        return options.defaultInference(context, input);
      }
      const profile = authorized(context, profileId);
      if (profile.inference)
        return profile.inference.complete(context, {
          ...(input.model ? { model: input.model } : {}),
          prompt: input.prompt,
          maxOutputTokens: input.maxOutputTokens,
          signal: input.signal,
          ...(input.namespace ? { namespace: input.namespace } : {}),
        });
      return inference(profile).complete(context, input);
    },
    async workspace(context, profileId) {
      const profile = authorized(context, profileId);
      const native = await historyConnection(context, profile);
      const client = await native.harness.workspace();
      return {
        ...client,
        createThread: async (input) => {
          // Each empty thread keeps its own writer until its first turn is persisted.
          const pendingId = 'pending-' + randomUUID();
          const connection = await connectionFor(context, profile, {
            conversationId: pendingId,
            nativeSession: true,
          });
          const pendingKey = connection.cacheKey;
          let thread;
          try {
            thread = await (await connection.harness.workspace()).createThread(input);
          } catch (error) {
            connections.delete(pendingKey);
            await connection.close();
            throw error;
          }
          connections.delete(pendingKey);
          connection.cacheKey =
            pendingKey.slice(0, pendingKey.lastIndexOf('\n') + 1) + 'sidechat:' + thread.id;
          connections.set(connection.cacheKey, Promise.resolve(connection));
          return thread;
        },
        async renameThread(threadId, name) {
          const key = cachePrefix(context, profile.profileId) + 'sidechat:' + threadId;
          const prepared = await connections.get(key);
          return (prepared ? await prepared.harness.workspace() : client).renameThread(
            threadId,
            name,
          );
        },
      };
    },
    historySources(context) {
      assertDataScope(context.scope);
      if (closed) throw new Error('runtime_host_closed');
      return [...profiles.values()]
        .filter((profile) => permitted(context, profile) && exposesHistory(profile))
        .map(({ profileId, kind }) => ({ profileId, kind }));
    },
    async historyRoute(context, profileId, nativeId) {
      const profile = authorized(context, profileId);
      return profile.historyRoute?.(nativeId) ?? 'native';
    },
    async listHistorySessions(context, profileId, input) {
      const profile = historyProfile(context, profileId);
      const { harness } = await historyConnection(context, profile);
      const page = await harness.searchHistory(input);
      return { ...page, items: page.items.map(productHistorySession) };
    },
    async readHistorySession(context, profileId, nativeId, cursor, limit) {
      const profile = historyProfile(context, profileId);
      const key = cachePrefix(context, profileId) + 'sidechat:' + nativeId;
      const writer = connections.get(key);
      const prepared = await writer;
      if (prepared?.closing) await prepared.closing;
      const connection =
        prepared && !prepared.closing ? prepared : await historyConnection(context, profile);
      let page;
      try {
        page = await connection.harness.readConversation(nativeId, cursor, limit);
      } catch (error) {
        // Read-only history can move to a reader after its prepared writer starts closing.
        if (connection !== prepared || (!connection.closing && connections.get(key) === writer))
          throw error;
        await connection.closing;
        const { harness } = await historyConnection(context, profile);
        page = await harness.readConversation(nativeId, cursor, limit);
      }
      return { ...page, session: productHistorySession(page.session) };
    },
    async isHistoryWriteLocked(context, profileId, nativeId) {
      const profile = authorized(context, profileId);
      if (!exposesHistory(profile) || profile.historyRoute?.(nativeId) === 'managed')
        return undefined;
      const writer = connections.get(cachePrefix(context, profileId) + 'sidechat:' + nativeId);
      const { harness } = await (writer ?? historyConnection(context, profile));
      return harness.isHistoryWriteLocked(nativeId);
    },
    referenceProviders(context) {
      assertDataScope(context.scope);
      if (closed) throw new Error('runtime_host_closed');
      return [...profiles.values()].flatMap((profile) => {
        if (!permitted(context, profile)) return [];
        if (!profile.referenceSource) return [];
        const { open, provider, ...source } = profile.referenceSource;
        const resource = async (): Promise<Harness> => {
          authorized(context, profile.profileId);
          const key = cachePrefix(context, profile.profileId);
          const cached = referenceReaders.get(key);
          if (cached) {
            if ((await cached.describe()).availability === 'ready') return cached;
            if (referenceReaders.get(key) !== cached) return resource();
            referenceReaders.delete(key);
            await cached.dispose();
            return resource();
          }
          const reader = await open();
          const existing = referenceReaders.get(key);
          if (key !== cachePrefix(context, profile.profileId)) {
            await reader.dispose();
            return resource();
          }
          if (existing || closed) {
            await reader.dispose();
            if (existing && !closed) return existing;
            throw new Error('runtime_host_closed');
          }
          referenceReaders.set(key, reader);
          return reader;
        };
        if (provider) return [provider(resource)];
        return [
          {
            ...source,
            list: async (query: string, cursor?: string) =>
              listReferencePage(await resource(), query, cursor),
            projects: async (input: Omit<SessionReferenceProjectsInput, 'sourceId'>) =>
              listReferenceProjects(await resource(), input),
            async read(input: { id?: string; url?: string }) {
              if (!input.id || input.url) throw new Error('invalid_codex_reference');
              const { id, title, updatedAt, content } = await (
                await resource()
              ).readReference(input.id);
              return { id, title, ...(updatedAt ? { updatedAt } : {}), content };
            },
          },
        ];
      });
    },
    async invalidateManagedEntry(kind, discoveredIdentity) {
      const changed = new Set(
        [...profiles.values()]
          .filter((p) => p.kind === kind && p.managedEntry)
          .map((p) => p.profileId),
      );
      if (discoveredIdentity !== undefined) {
        const stale = new Set<string>();
        await Promise.all(
          [...connections].map(async ([key, pending]) => {
            const id = JSON.parse(key.split('\n')[0]!)[2] as string;
            if (!changed.has(id)) return;
            const connection = await pending.catch(() => undefined);
            if (connection?.isCurrent() && connection.entryIdentity !== discoveredIdentity)
              stale.add(id);
          }),
        );
        for (const id of changed) if (!stale.has(id)) changed.delete(id);
      }
      for (const id of changed) revisions.set(id, (revisions.get(id) ?? 0) + 1);
      const affected = (key: string) => changed.has(JSON.parse(key.split('\n')[0]!)[2]);
      const cleanup: Promise<void>[] = [];
      for (const [key, reader] of referenceReaders)
        if (affected(key)) {
          referenceReaders.delete(key);
          cleanup.push(reader.dispose());
        }
      for (const [key, attempt] of desktopDefaults)
        if (affected(key) && !attempt.connection) {
          desktopDefaults.delete(key);
          cleanup.push(attempt.retire(unavailable()));
        }
      for (const [key, pending] of connections)
        if (affected(key))
          cleanup.push(
            pending.then(
              async (connection) => {
                if (
                  connections.get(key) !== pending ||
                  connection.isCurrent() ||
                  !connection.idle()
                )
                  return;
                await closeCachedConnection(key, connection);
                if (connections.get(key) === pending) connections.delete(key);
              },
              () => {},
            ),
          );
      await Promise.all(cleanup);
    },
    defaultEntryPath(context, kind) {
      for (const profile of profiles.values()) {
        if (!profile.managedEntry || profile.kind !== kind || !permitted(context, profile))
          continue;
        const current = desktopDefaults.get(defaultKey(context, profile.profileId))?.connection
          ?.entryPath;
        if (current) return current;
        const prefix = connectionKey(context, profile.profileId) + '\n';
        for (const [key, attempt] of desktopDefaults)
          if (key.startsWith(prefix) && attempt.connection?.entryPath)
            return attempt.connection.entryPath;
      }
    },
    registerProfile,
    async readSubagentResult(context, profileId, childThreadId, readOptions) {
      const profile = authorized(context, profileId);
      const translate = async (harness: Harness) => {
        try {
          return await harness.readSubagentResult(childThreadId);
        } catch (error) {
          if (error instanceof WorkspaceError && error.code === 'unavailable')
            throw new ApplicationError('not_found', 'Subagent thread not found');
          throw error;
        }
      };
      if (!readOptions?.nativeSession)
        return translate((await connectionFor(context, profile)).harness);
      const key = readOptions.parentThreadId
        ? cachePrefix(context, profileId) + 'sidechat:' + readOptions.parentThreadId
        : undefined;
      const writer = key ? connections.get(key) : undefined;
      const prepared = await writer;
      if (prepared?.closing) await prepared.closing;
      const connection =
        prepared && !prepared.closing ? prepared : await historyConnection(context, profile);
      try {
        return await translate(connection.harness);
      } catch (error) {
        if (
          connection !== prepared ||
          (!connection.closing && (!key || connections.get(key) === writer))
        )
          throw error;
        await connection.closing;
        return translate((await historyConnection(context, profile)).harness);
      }
    },
    list(context) {
      assertDataScope(context.scope);
      if (closed) throw new Error('runtime_host_closed');
      return [...profiles.values()].filter((p) => permitted(context, p)).map(publicProfile);
    },
    async computerUseApps(context) {
      assertDataScope(context.scope);
      if (closed) throw new Error('runtime_host_closed');
      const grants = (await options.computerUseAccess?.list(context)) ?? [];
      return grants.filter((grant) => {
        const profile = profiles.get(grant.profileId);
        return profile && permitted(context, profile);
      });
    },
    async revokeComputerUseApp(context, id) {
      assertDataScope(context.scope);
      if (closed || !options.computerUseAccess) throw new Error('runtime_app_grants_unavailable');
      await options.computerUseAccess.revoke(context, id);
    },
    async recordNativeHook(context, event) {
      if (!enabled()) throw new Error('runtime_extension_disabled');
      await options.onHook?.(context, structuredClone(event));
    },
    definition: async (context, profileId, catalog) => {
      return definition(context, catalog, profileId ? authorized(context, profileId) : undefined);
    },
    async nativeBridge(context, prepare = false) {
      assertDataScope(context.scope);
      if (closed) throw new Error('runtime_host_closed');
      if (
        !prepare &&
        ![...profiles.values()].some(
          (p) => ['openclaw', 'opencode'].includes(p.kind) && permitted(context, p),
        )
      )
        return null;
      return (await bridgeFor(context)).connection();
    },
    async resolveToolOrigin(context, sessionId) {
      assertDataScope(context.scope);
      if (closed) throw new Error('runtime_host_closed');
      for (const profile of profiles.values()) {
        if (!permitted(context, profile)) continue;
        for (const [key, connection] of connections) {
          if (!key.startsWith(connectionKey(context, profile.profileId) + '\n')) continue;
          const origin = (await connection).resolveToolOrigin(sessionId);
          if (origin) return origin;
        }
      }
      return null;
    },
    acquire,
    boundSessionAdapter(context, id, runtimeSessionId) {
      authorized(context, id);
      const owner = sessionAdapters.get(connectionKey(context, id) + '\n' + runtimeSessionId);
      return owner && facades.get(owner);
    },
    desktopDefaultStatus(context, id) {
      const profile = authorized(context, id);
      return profile.desktopDefaultConnection ? desktopDefaultStatus(context, profile) : undefined;
    },
    async startDesktopDefault(context, id, retry) {
      const profile = authorized(context, id);
      if (!profile.desktopDefaultConnection)
        throw new ApplicationError('forbidden', 'runtime_profile_forbidden');
      try {
        await startDesktopDefault(context, profile, retry ? 'retry' : 'activation');
      } catch {
        // Connection outcomes are reported by the same directory representation.
      }
      return desktopDefaultStatus(context, profile);
    },
    async capabilities(context, id) {
      const profile = authorized(context, id);
      return (await acquire(context, profile)).capabilities();
    },
    async models(context, id) {
      const profile = authorized(context, id);
      const start = performance.now();
      const connection = await connectionFor(context, profile);
      const connected = performance.now();
      const native = connection.harness.canListModels ? await connection.harness.listModels() : [];
      const nativeReady = performance.now();
      const registered = (await options.modelRegistry?.list(context, modelTarget(profile))) ?? [];
      options.onModelDiscovery?.(id, {
        requestId: context.requestId,
        connectionMs: connected - start,
        nativeMs: nativeReady - connected,
        registryMs: performance.now() - nativeReady,
      });
      return [
        // The native server can remember previously installed account models. Only the hi harness
        // registry can expose those with their current configuration and permissions.
        ...native.filter((model) => !model.provider?.startsWith(managedModelProviderPrefix)),
        ...registered,
      ];
    },
    async release(context, id) {
      authorized(context, id);
      const prefix = connectionKey(context, id) + '\n';
      const retiring = [];
      for (const [key, attempt] of desktopDefaults)
        if (key.startsWith(prefix)) {
          retiring.push(
            attempt.retire(unavailable()).then(() => {
              if (desktopDefaults.get(key) === attempt) desktopDefaults.delete(key);
            }),
          );
        }
      for (const [readerKey, reader] of referenceReaders)
        if (readerKey.startsWith(prefix)) {
          referenceReaders.delete(readerKey);
          await reader.dispose();
        }
      for (const [key, connection] of [...connections])
        if (key.startsWith(prefix)) {
          await (await connection).close();
          if (connections.get(key) === connection) connections.delete(key);
        }
      await Promise.all(retiring);
    },
    async close() {
      closed = true;
      const retiring = [...desktopDefaults.values()].map((attempt) =>
        attempt.retire(unavailable()),
      );
      const readers = [...referenceReaders.values()];
      referenceReaders.clear();
      await Promise.allSettled(readers.map((reader) => reader.dispose()));
      const results = await Promise.allSettled(connections.values());
      for (const result of results) if (result.status === 'fulfilled') await result.value.close();
      connections.clear();
      sessionAdapters.clear();
      runAdapters.clear();
      const owned = await Promise.allSettled(bridges.values());
      for (const bridge of owned) if (bridge.status === 'fulfilled') await bridge.value.dispose();
      bridges.clear();
      await Promise.all(retiring);
      desktopDefaults.clear();
    },
  };
}
