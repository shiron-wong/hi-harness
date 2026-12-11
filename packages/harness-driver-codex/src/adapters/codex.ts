import type {
  CodexOptions,
  ChatgptLogin,
  CodexStartupEvent,
} from '@hh/harness-driver-codex/contract';
export type { CodexOptions } from '@hh/harness-driver-codex/contract';
import { WorkspaceError, type WorkspacePort } from '@hh/harness-adapter/driver';
import { channel } from 'node:diagnostics_channel';
import { homedir } from 'node:os';
import { resolve } from 'node:path';
import { readCodexDesktopProjects } from './codex-desktop-projects.js';
import { isOrdinaryCommandExit } from '@hh/harness-adapter/driver';
import type {
  ApprovalDecision,
  DriverExecution,
  DriverPort,
  DriverCapabilities,
  CapabilityDescriptor,
  HarnessInfo,
  Json,
  RunResult,
  RunFailureReason,
  Snapshot,
  CustomModel,
  HarnessModel,
  TokenUsage,
  SubagentActivity,
} from '@hh/harness-adapter/driver';
import { z } from 'zod';
import { createReadStream } from 'node:fs';
import { createInterface } from 'node:readline';
import { customModels, customCatalog } from '@hh/harness-adapter/driver';
import { createHash } from 'node:crypto';
import { NativeRpcDeadlineError, NativeRpcError, Rpc } from './rpc.js';
import {
  codexWorkspaceProtocol,
  codexWorkspaceThreadSchema,
  type CodexNativeThread,
} from './codex-workspace.js';
import { codexHistoryProtocol } from './codex-history.js';
import { optional, traceText, toolFailureText } from '@hh/harness-adapter/driver';

type NativeThreadSettings = {
  model?: string;
  sandbox?: { type: string };
  activePermissionProfile?: { id: string } | null;
};

function approvals(mode: NonNullable<Snapshot['permission']>) {
  return {
    approvalPolicy: mode === 'full' ? 'never' : 'on-request',
    approvalsReviewer: mode === 'auto' ? 'auto_review' : 'user',
  };
}

const tokenCount = z.number().int().nonnegative().max(Number.MAX_SAFE_INTEGER);
const tokenUsageSchema = z.object({
  inputTokens: tokenCount,
  cachedInputTokens: tokenCount,
  outputTokens: tokenCount,
  reasoningOutputTokens: tokenCount,
  totalTokens: tokenCount,
});
const nativeUsageSchema = z.object({ total: tokenUsageSchema, last: tokenUsageSchema });
const shellPolicyResponse = z.object({
  config: z.object({
    shell_environment_policy: z
      .object({
        set: z.record(z.string(), z.string()).nullish(),
        include_only: z.array(z.string()).nullish(),
        filters: z.record(z.string(), z.enum(['include', 'exclude'])).nullish(),
      })
      .nullish(),
  }),
});
const usageKeys = [
  'inputTokens',
  'cachedInputTokens',
  'outputTokens',
  'reasoningOutputTokens',
  'totalTokens',
] as const;

const userInputParams = z.object({
  threadId: z.string().min(1),
  turnId: z.string().min(1),
  itemId: z.string().min(1),
  questions: z
    .array(
      z.object({
        id: z.string().min(1),
        header: z.string(),
        question: z.string().min(1),
        options: z.array(z.object({ label: z.string().min(1), description: z.string() })).nullish(),
        // Secret collection needs a separate, non-transcript path; reject explicitly for now.
        isSecret: z.literal(false).optional(),
      }),
    )
    .min(1)
    .max(3)
    .refine((qs) => new Set(qs.map((q) => q.id)).size === qs.length),
});
type TurnError = {
  message?: string;
  codexErrorInfo?: string | Record<string, unknown> | null;
};
function turnFailureDetails(error?: TurnError | null): string | undefined {
  if (!error) return undefined;
  const info = error.codexErrorInfo;
  const code = info && typeof info === 'object' ? Object.keys(info)[0] : info;
  const detail = code && typeof info === 'object' ? info?.[code] : undefined;
  const httpStatusCode =
    detail && typeof detail === 'object' && 'httpStatusCode' in detail
      ? detail.httpStatusCode
      : undefined;
  // 只提取错误摘要、原生分类与状态码，不复制回包中的请求、响应正文或附加字段。
  const summary = {
    ...(typeof error.message === 'string' && error.message ? { message: error.message } : {}),
    ...(typeof code === 'string' ? { code } : {}),
    ...(typeof httpStatusCode === 'number' ? { httpStatusCode } : {}),
  };
  return Object.keys(summary).length ? traceText(summary) : undefined;
}
function turnFailure(error?: TurnError | null): RunFailureReason {
  const info = error?.codexErrorInfo;
  const code = info && typeof info === 'object' ? Object.keys(info)[0] : info;
  const detail = code && typeof info === 'object' ? info?.[code] : undefined;
  let status =
    detail && typeof detail === 'object' && 'httpStatusCode' in detail
      ? detail.httpStatusCode
      : undefined;
  if (status === undefined && (!code || code === 'other') && error?.message) {
    try {
      // Some compatible providers return their structured HTTP error as the native message.
      const body = z
        .object({ status: z.number().int().min(100).max(599) })
        .safeParse(JSON.parse(error.message));
      if (body.success) status = body.data.status;
    } catch {
      // An ordinary diagnostic message is not evidence of an HTTP status.
    }
  }
  if (status === 400) return 'model_request_rejected';
  if (status === 401 || status === 403) return 'model_authorization_failed';
  if (status === 429) return 'model_rate_limited';
  if (typeof status === 'number' && status >= 500) return 'model_service_unavailable';
  switch (code) {
    case 'httpConnectionFailed':
    case 'responseStreamConnectionFailed':
    case 'responseStreamDisconnected':
      return 'runtime_connection_lost';
    case 'unauthorized':
      return 'model_authorization_failed';
    case 'usageLimitExceeded':
    case 'sessionBudgetExceeded':
      return 'model_quota_exhausted';
    case 'rateLimitExceeded':
      return 'model_rate_limited';
    case 'contextWindowExceeded':
      return 'model_context_exceeded';
    case 'serverOverloaded':
    case 'internalServerError':
      return 'model_service_unavailable';
    default:
      return 'runtime_failed';
  }
}

// Messages/control records have their own paths. Dynamic tools are emitted by
// Harness's item/tool/call callback, so their native items must not count twice.
const separatelyHandledItems = new Set([
  'userMessage',
  'hookPrompt',
  'agentMessage',
  'functionCallOutput',
  'plan',
  'reasoning',
  'dynamicToolCall',
  'subAgentActivity',
  'enteredReviewMode',
  'exitedReviewMode',
  'contextCompaction',
]);

/** Computer Use asks for app access through a binary MCP form, not a command approval. */
function computerUseApproval(params: Record<string, unknown>) {
  const meta = params._meta as Record<string, unknown> | undefined;
  const schema = params.requestedSchema as Record<string, unknown> | undefined;
  const target = meta?.tool_params as Record<string, unknown> | undefined;
  const display = Array.isArray(meta?.tool_params_display)
    ? meta.tool_params_display.find((item) => item?.name === 'app')
    : undefined;
  if (
    params.mode !== 'form' ||
    typeof params.serverName !== 'string' ||
    meta?.codex_approval_kind !== 'mcp_tool_call' ||
    meta.connector_id !== 'computer-use' ||
    typeof target?.app !== 'string' ||
    !target.app ||
    typeof display?.value !== 'string' ||
    !display.value ||
    schema?.type !== 'object' ||
    !schema.properties ||
    typeof schema.properties !== 'object' ||
    Array.isArray(schema.properties) ||
    Object.keys(schema.properties).length !== 0 ||
    (schema.required !== undefined &&
      (!Array.isArray(schema.required) || schema.required.length !== 0))
  )
    return undefined;
  return {
    server: params.serverName,
    appId: target.app,
    appName: display.value as string,
    persistable: Array.isArray(meta.persist) && meta.persist.includes('always'),
  };
}

/** What a native Codex item was asked to do: command, file changes, web action or tool arguments. */
function nativeInput(item: Record<string, unknown>): unknown {
  if (item['type'] === 'commandExecution') return item['command'];
  if (item['type'] === 'webSearch') return item['action'] ?? item['query'];
  if (item['type'] === 'fileChange')
    return (item['changes'] as { path?: unknown }[] | undefined)?.map((c) => c.path);
  return item['arguments'];
}
/** What a native Codex item produced: output, diffs, tool result or error. */
function nativeOutput(item: Record<string, unknown>): unknown {
  if (item['type'] === 'commandExecution')
    return (
      item['aggregatedOutput'] ??
      (item['exitCode'] !== undefined ? `exit ${String(item['exitCode'])}` : undefined)
    );
  if (item['type'] === 'fileChange') return item['changes'];
  if (item['type'] === 'webSearch') return item['error'] ?? item['results'];
  return item['error'] ?? item['result'];
}
const processDiagnostics = channel('hh.codex.processes');
const activityDiagnostics = channel('hh.codex.activity');
function logTiming(
  level: 'INFO' | 'WARN',
  event: string,
  fields: Record<string, number | boolean | string>,
): void {
  try {
    process.stderr.write(
      '[' +
        new Date().toISOString() +
        '][' +
        level +
        '][codex-driver][' +
        JSON.stringify({ ...fields, event }) +
        ']\n',
    );
  } catch {
    // Observability must never alter driver behavior.
  }
}

export class CodexDriver implements DriverPort {
  static readonly customModelProtocols = ['responses'] as const;
  readonly name = 'codex';
  readonly capabilities = {
    tools: true,
    systemPrompt: true,
    resume: true,
    events: true,
    sessionCwd: true,
    sessionEnvironment: true,
    models: true,
    modelSelection: true,
    permission: true,
  };
  private transport: { rpc: Rpc; ready: Promise<void> };
  private reconnecting: Promise<void> | undefined;
  private transportGeneration = 0;
  private readonly attachments = new Map<
    string,
    {
      snapshot: Snapshot;
      rpc: Rpc;
      pending?: Promise<void>;
    }
  >();
  private readonly subagents = new Set<Parameters<Rpc['listen']>[0]>();
  private get rpc() {
    return this.transport.rpc;
  }
  private get ready() {
    return this.transport.ready;
  }
  private version: string | null = null;
  private disposed = false;
  private disposing?: Promise<void>;
  private activityRevision = 0;
  private readonly activeRuns = new Map<
    string,
    {
      id: string;
      rpc: Rpc;
      interrupted: boolean;
      changes: Map<string, Json>;
      appApprovals: Map<string, Promise<ApprovalDecision>>;
      execution?: DriverExecution;
      pauseTimeout(): void;
      resumeTimeout(): void;
      unknown(): void;
    }
  >();
  private readonly tools = new Map<string, Parameters<DriverPort['run']>[2]>();
  private readonly custom: CustomModel[];
  constructor(private readonly options: CodexOptions) {
    this.custom = customModels(options.customModels);
    if (this.custom.some((model) => model.protocol !== 'responses'))
      throw new Error('Codex custom models require the Responses protocol');
    this.transport = this.openTransport();
  }
  private openTransport() {
    const options = this.options;
    const transportGeneration = ++this.transportGeneration;
    const startedAt = performance.now();
    const config: Record<string, string | number | boolean> = {
      'features.default_mode_request_user_input': true,
      ...(!options.preserveNativeSession && options.networkAccess !== false
        ? {
            default_permissions:
              options.sandbox === 'workspace-write'
                ? 'hh-workspace-network'
                : options.sandbox === 'danger-full-access'
                  ? ':danger-full-access'
                  : 'hh-read-only-network',
            'permissions.hh-read-only-network.extends': ':read-only',
            'permissions.hh-read-only-network.network.enabled': true,
            'permissions.hh-workspace-network.extends': ':workspace',
            'permissions.hh-workspace-network.network.enabled': true,
          }
        : {}),
      ...options.config,
      ...(options.modelProvider ? { model_provider: options.modelProvider } : {}),
    };
    const env = { ...(options.env ?? process.env) };
    // Codex's list index can omit threadSource, so distinguish this child from the desktop launcher.
    if (options.preserveNativeSession) env.CODEX_INTERNAL_ORIGINATOR_OVERRIDE = 'hh-sidechat';
    for (const model of this.custom) {
      const key = 'HH_CUSTOM_MODEL_' + createHash('sha256').update(model.provider).digest('hex');
      config[`model_providers.${model.provider}.name`] = model.name ?? model.provider;
      config[`model_providers.${model.provider}.base_url`] = model.baseUrl;
      config[`model_providers.${model.provider}.wire_api`] = 'responses';
      config[`model_providers.${model.provider}.requires_openai_auth`] = false;
      config[`model_providers.${model.provider}.supports_websockets`] = false;
      if (model.apiKey) {
        env[key] = model.apiKey;
        config[`model_providers.${model.provider}.env_key`] = key;
      }
    }
    let borrowedLogin: ChatgptLogin | undefined;
    const rpc = new Rpc(
      options.command ?? 'codex',
      [
        ...(options.commandArgs ?? []),
        'app-server',
        ...Object.entries(config).flatMap(([key, value]) => [
          '-c',
          `${key}=${typeof value === 'string' ? JSON.stringify(value) : String(value)}`,
        ]),
      ],
      { cwd: options.cwd, env },
      async (message) => {
        const p = message.params ?? {};
        if (message.method === 'account/chatgptAuthTokens/refresh') {
          const previous = borrowedLogin;
          const login = previous && (await options.readChatgptLogin?.());
          if (
            !previous ||
            !login ||
            login.chatgptAccountId !== previous.chatgptAccountId ||
            login.accessToken === previous.accessToken
          )
            throw new Error('Local Codex login needs renewal');
          borrowedLogin = login;
          return login;
        }
        if (message.method === 'item/tool/requestUserInput') {
          if (options.ephemeral) return { answers: {} };
          const request = userInputParams.parse(p);
          const run = this.activeRuns.get(request.threadId);
          if (!run?.execution || run.id !== request.turnId) throw new Error('Unbound user input');
          run.pauseTimeout();
          try {
            const answers = await run.execution.requestUserInput({
              id: 'codex:' + String(message.id),
              callId: request.itemId,
              questions: request.questions.map((q) => ({
                id: q.id,
                header: q.header,
                question: q.question,
                options: q.options ?? null,
              })),
            });
            return { answers };
          } finally {
            run.resumeTimeout();
          }
        }
        if (message.method === 'mcpServer/elicitation/request') {
          const app = computerUseApproval(p);
          const run = this.activeRuns.get(String(p.threadId));
          if (!app || !run?.execution || !run.id || (p.turnId != null && p.turnId !== run.id))
            return { action: 'cancel' };
          const key = JSON.stringify([app.server, app.appId]);
          let decision = run.appApprovals.get(key);
          if (!decision) {
            const execution = run.execution;
            decision = (async () => {
              run.pauseTimeout();
              try {
                if (await this.options.computerUseAllowed?.(app)) return 'allow';
                return await execution.approve({
                  id: 'codex:' + String(message.id),
                  source: 'native',
                  scope: 'run',
                  continuation: 'same-run',
                  callId: 'mcp:' + String(message.id),
                  kind: 'tool',
                  details: {
                    operation: 'computer-use',
                    server: app.server,
                    appId: app.appId,
                    appName: app.appName,
                    persistable: app.persistable && Boolean(this.options.computerUseAllowed),
                  },
                });
              } finally {
                run.resumeTimeout();
              }
            })();
            run.appApprovals.set(key, decision);
          }
          return { action: (await decision) === 'deny' ? 'decline' : 'accept', content: {} };
        }
        if (
          message.method === 'item/commandExecution/requestApproval' ||
          message.method === 'item/fileChange/requestApproval'
        ) {
          const run = this.activeRuns.get(String(p.threadId));
          if (!run || !run.execution || !run.id || run.id !== p.turnId)
            return { decision: 'decline' };
          if (typeof p.turnId !== 'string' || typeof p.itemId !== 'string')
            return { decision: 'decline' };
          run.id = p.turnId;
          run.execution.started(p.turnId);
          const details: Record<string, Json> = {};
          for (const key of ['command', 'cwd', 'reason', 'grantRoot'])
            if (typeof p[key] === 'string') details[key] = p[key];
          if (message.method === 'item/fileChange/requestApproval')
            details.changes = run.changes.get(p.itemId) ?? [];
          run.pauseTimeout();
          try {
            const decision = await run.execution.approve({
              id: 'codex:' + String(message.id),
              source: 'native',
              scope: 'run',
              continuation: 'same-run',
              callId: p.itemId,
              kind:
                message.method === 'item/fileChange/requestApproval' ? 'file-change' : 'command',
              details,
            });
            return {
              decision:
                decision === 'allow'
                  ? 'accept'
                  : decision === 'allow-session'
                    ? 'acceptForSession'
                    : 'decline',
            };
          } finally {
            run.resumeTimeout();
          }
        }
        if (message.method !== 'item/tool/call') throw new Error('Unsupported server request');
        const run = this.activeRuns.get(String(p.threadId));
        if (!run?.id || run.id !== p.turnId) throw new Error('Unbound native turn');
        const invoke = this.tools.get(String(p.threadId));
        if (!invoke) throw new Error('Unbound tool request');
        try {
          const args = typeof p.arguments === 'string' ? JSON.parse(p.arguments) : p.arguments;
          const result = await invoke(String(p.tool), args as Json, String(p.callId));
          return {
            success: true,
            contentItems: [{ type: 'inputText', text: JSON.stringify(result) }],
          };
        } catch (error) {
          return {
            success: false,
            contentItems: [{ type: 'inputText', text: toolFailureText(error) }],
          };
        }
      },
      options.onStartup
        ? (event) => {
            try {
              options.onStartup!({
                ...event,
                transportGeneration,
                transportElapsedMs: Math.round(performance.now() - startedAt),
              });
            } catch {
              // Optional diagnostics must not change native startup or cleanup.
            }
          }
        : undefined,
    );
    const processSnapshot = (message: unknown) => {
      if (!Array.isArray(message) || rpc.pid === undefined) return;
      const runs = [...this.activeRuns.values()].filter((run) => run.rpc === rpc);
      const execution = runs.length === 1 ? runs[0]?.execution : undefined;
      message.push({
        pid: rpc.pid,
        revision: this.activityRevision,
        active: runs.length > 0,
        activity: execution?.diagnosticActivity ?? 'other',
        conversation: execution?.diagnosticConversation,
      });
    };
    processDiagnostics.subscribe(processSnapshot);
    rpc.onExit(() => {
      processDiagnostics.unsubscribe(processSnapshot);
      if (this.disposed) return;
      options.onConnectionLost?.();
    });
    rpc.listen((message) => {
      for (const listener of this.subagents) listener(message);
    });
    const ready = rpc
      .request<{ userAgent?: string }>('initialize', {
        clientInfo: {
          name: options.preserveNativeSession ? 'hh-sidechat' : 'harness-adapter',
          version: '0.0.0',
        },
        capabilities: { experimentalApi: true },
      })
      .then(async (hello) => {
        rpc.startup('initialize_reply');
        this.version =
          hello.userAgent?.match(
            /(?:codex[^/]*\/|codex[^0-9]*)([0-9]+\.[0-9]+\.[0-9]+[^ ]*)/i,
          )?.[1] ?? null;
        rpc.notify('initialized');
        rpc.startup('initialized_sent');
        if (options.readChatgptLogin) rpc.startup('login_read_started');
        const login = await options.readChatgptLogin?.();
        if (options.readChatgptLogin)
          rpc.startup('login_read_finished', { outcome: login ? 'available' : 'absent' });
        if (options.modelProvider && options.modelProvider !== 'openai') return;
        if (!login) return;
        rpc.startup('login_attach_started');
        try {
          // An isolated home may contain a token snapshot for child CLIs. Always
          // attach the host's current login so refresh requests return to the host.
          await rpc.request('account/login/start', { type: 'chatgptAuthTokens', ...login }, 5_000);
          borrowedLogin = login;
          rpc.startup('login_attach_finished', { outcome: 'accepted' });
        } catch (error) {
          // Older Codex versions may reject external tokens. Keep native sign-in available.
          rpc.startup('login_attach_finished', { outcome: startupFailure(error) });
        }
      })
      .then(
        () => {
          if (this.disposed || rpc.closed) return;
          const version = this.version?.match(/^\d{1,4}\.\d{1,4}\.\d{1,4}/)?.[0];
          rpc.startup('driver_ready', version ? { version } : {});
        },
        (error: unknown) => {
          rpc.startup('driver_failed', { outcome: startupFailure(error) });
          throw error;
        },
      );
    // A constructor can be followed by an awaited method without unhandled rejection.
    void ready.catch(() => {});
    return { rpc, ready };
  }
  async reconnect(): Promise<HarnessInfo> {
    if (!this.options.reconnectOnDisconnect || this.disposed)
      throw new Error('Codex reconnect unavailable');
    if (this.reconnecting) await this.reconnecting;
    else if (this.rpc.closed) {
      const previous = this.rpc;
      const work = (async () => {
        await previous.dispose();
        if (this.disposed) throw new Error('Codex disposed');
        this.transport = this.openTransport();
        const { rpc, ready } = this.transport;
        const timeout = AbortSignal.timeout(40_000);
        let onTimeout: () => void;
        try {
          await Promise.race([
            ready,
            new Promise<never>((_, reject) => {
              onTimeout = () => reject(new NativeRpcDeadlineError());
              timeout.addEventListener('abort', onTimeout, { once: true });
            }),
          ]);
          if (rpc.closed) throw new Error('Codex transport closed');
          this.options.onConnectionRestored?.();
        } catch (error) {
          if (timeout.aborted) rpc.startup('driver_failed', { outcome: 'deadline' });
          await rpc.dispose();
          throw error;
        } finally {
          timeout.removeEventListener('abort', onTimeout!);
        }
      })();
      this.reconnecting = work;
      try {
        await work;
      } finally {
        this.reconnecting = undefined;
      }
    }
    return this.describe();
  }

  private async connected(): Promise<Rpc> {
    if (this.disposed) throw new Error('Codex disposed');
    if (this.options.reconnectOnDisconnect && (this.reconnecting || this.rpc.closed))
      await this.reconnect();
    const { rpc, ready } = this.transport;
    await ready;
    return rpc;
  }

  private rememberThread(id: string, snapshot: Snapshot, rpc: Rpc) {
    if (this.options.reconnectOnDisconnect)
      this.attachments.set(id, { snapshot: structuredClone(snapshot), rpc });
  }

  private async attachThread(id: string, rpc: Rpc): Promise<void> {
    const entry = this.attachments.get(id);
    if (!entry || entry.rpc === rpc) return;
    const pending = (entry.pending ??= (async () => {
      const snapshot = entry.snapshot;
      const result = await rpc.request<{ thread: { id: string } }>('thread/resume', {
        ...this.settings(snapshot),
        ...(await this.shellConfiguration(
          snapshot.cwd ?? this.options.cwd,
          undefined,
          snapshot.env,
        )),
        threadId: id,
      });
      if (result.thread.id !== id) throw new Error('Native resume identity mismatch');
      entry.rpc = rpc;
    })());
    try {
      await pending;
    } finally {
      if (entry.pending === pending) delete entry.pending;
    }
  }

  async prepareRun(id: string): Promise<void> {
    if (!this.options.reconnectOnDisconnect) return;
    const rpc = await this.connected();
    await this.attachThread(id, rpc);
  }
  /** Per-session permission overrides the profile defaults; omission keeps them. */
  private permission(mode: Snapshot['permission']) {
    const sandbox = this.options.sandbox ?? 'read-only';
    if (mode === 'full') return { ...approvals(mode), sandbox: 'danger-full-access' };
    const access =
      this.options.networkAccess === false || sandbox === 'danger-full-access'
        ? { sandbox }
        : {
            permissions: sandbox === 'read-only' ? 'hh-read-only-network' : 'hh-workspace-network',
          };
    if (mode) return { ...approvals(mode), ...access };
    return { approvalPolicy: this.options.approvalPolicy ?? 'on-request', ...access };
  }
  private nativeTurnPermissions(mode: Snapshot['permission'], thread: NativeThreadSettings) {
    if (!mode || !this.options.preserveNativeSession) return undefined;
    if (mode === 'full') return { ...approvals(mode), permissions: ':danger-full-access' };
    // Keep a native project's access rules when changing its reviewer. Leaving full must
    // also restore a restricted sandbox, or file operations would still bypass approval.
    if (!thread.sandbox || thread.sandbox.type === 'dangerFullAccess')
      return { ...approvals(mode), permissions: ':read-only' };
    return {
      ...approvals(mode),
      ...(thread.activePermissionProfile
        ? { permissions: thread.activePermissionProfile.id }
        : { sandboxPolicy: thread.sandbox }),
    };
  }
  private async shellConfiguration(cwd: string, nativeId?: string, sessionEnv?: Snapshot['env']) {
    const startedAt = performance.now();
    let loginMs = 0;
    let threadReadMs = 0;
    let shellEnvMs = 0;
    let configReadMs = 0;
    let outcome: 'ok' | 'error' = 'ok';
    let errorType: string | undefined;
    try {
      const loginStart = performance.now();
      // Child CLIs must see the current local login even when the parent uses a custom provider.
      await this.options.readChatgptLogin?.();
      loginMs = Math.round(performance.now() - loginStart);
      if (!this.options.shellEnvironment && !sessionEnv) return {};
      if (nativeId) {
        const threadReadStart = performance.now();
        const result = await this.rpc.request<{ thread: { cwd: string } }>('thread/read', {
          threadId: nativeId,
          includeTurns: false,
        });
        threadReadMs = Math.round(performance.now() - threadReadStart);
        cwd = z.string().min(1).parse(result.thread.cwd);
      }
      const shellEnvStart = performance.now();
      const values = {
        ...(await this.options.shellEnvironment?.prepare(undefined, sessionEnv, cwd)),
        ...sessionEnv,
      };
      shellEnvMs = Math.round(performance.now() - shellEnvStart);
      const configReadStart = performance.now();
      const policy = shellPolicyResponse.parse(
        await this.rpc.request('config/read', {
          cwd,
          includeLayers: false,
        }),
      ).config.shell_environment_policy;
      configReadMs = Math.round(performance.now() - configReadStart);
      const config: Record<string, Json> = {
        'shell_environment_policy.set': { ...policy?.set, ...values },
      };
      // Keep existing inheritance/exclusions. Only extend an existing allowlist with host values.
      if (policy?.filters && Object.values(policy.filters).includes('include')) {
        const filters = { ...policy.filters };
        for (const name of Object.keys(values)) {
          for (const key of Object.keys(filters))
            if (key.toLowerCase() === name.toLowerCase()) delete filters[key];
          filters[name] = 'include';
        }
        config['shell_environment_policy.filters'] = filters;
      } else if (policy?.include_only?.length) {
        config['shell_environment_policy.include_only'] = [
          ...policy.include_only,
          ...Object.keys(values),
        ];
      }
      return { config };
    } catch (error) {
      outcome = 'error';
      errorType = error instanceof Error ? error.name : 'Unknown';
      throw error;
    } finally {
      logTiming(outcome === 'error' ? 'WARN' : 'INFO', 'codex.shell_configuration', {
        hasShellEnv: Boolean(this.options.shellEnvironment),
        hasSessionEnv: Boolean(sessionEnv),
        hasNativeId: Boolean(nativeId),
        loginMs,
        threadReadMs,
        shellEnvMs,
        configReadMs,
        totalMs: Math.round(performance.now() - startedAt),
        outcome,
        ...(errorType ? { errorType } : {}),
      });
    }
  }
  private settings(snapshot: Snapshot): Record<string, unknown> {
    return {
      cwd: snapshot.cwd ?? this.options.cwd,
      ...(this.options.preserveNativeSession ? {} : this.permission(snapshot.permission)),
      baseInstructions: snapshot.systemPrompt || null,
      dynamicTools: snapshot.tools.map((t) => ({
        name: t.name,
        description: t.description,
        inputSchema: t.inputSchema,
      })),
      ...(snapshot.model || this.options.model
        ? { model: snapshot.model?.id ?? this.options.model }
        : {}),
      ...(snapshot.model?.provider || this.options.modelProvider
        ? { modelProvider: snapshot.model?.provider ?? this.options.modelProvider }
        : {}),
      ...(snapshot.model ? { allowProviderModelFallback: false } : {}),
    };
  }
  async listModels(): Promise<readonly HarnessModel[]> {
    const started = performance.now();
    const rpc = await this.connected();
    const readyMs = performance.now() - started;
    let rpcMs = 0;
    let pages = 0;
    const models: HarnessModel[] = [];
    const cursors = new Set<string>();
    let cursor: string | undefined;
    do {
      const rpcStarted = performance.now();
      const result = await rpc.request<{
        data: {
          model: string;
          displayName: string;
          supportedReasoningEfforts?: { reasoningEffort: string }[];
          defaultReasoningEffort?: string;
          description?: string;
          isDefault?: boolean;
          hidden?: boolean;
        }[];
        nextCursor?: string | null;
      }>('model/list', { limit: 100, includeHidden: false, ...(cursor ? { cursor } : {}) });
      rpcMs += performance.now() - rpcStarted;
      pages++;
      if (
        !Array.isArray(result.data) ||
        result.data.some(
          (m) => typeof m.model !== 'string' || !m.model || typeof m.displayName !== 'string',
        )
      )
        throw new Error('Invalid native model catalog');
      models.push(
        ...result.data
          .filter((m) => !m.hidden)
          .map((m) => ({
            id: m.model,
            name: m.displayName,
            source: 'native' as const,
            ...(m.supportedReasoningEfforts?.length
              ? {
                  reasoningEfforts: m.supportedReasoningEfforts.map(
                    (level) => level.reasoningEffort,
                  ),
                  ...optional('defaultReasoningEffort', m.defaultReasoningEffort),
                }
              : {}),
            ...(this.options.modelProvider ? { provider: this.options.modelProvider } : {}),
            ...(m.description ? { description: m.description } : {}),
            ...optional(
              'isDefault',
              this.options.model ? m.model === this.options.model : m.isDefault,
            ),
          })),
      );
      cursor = result.nextCursor ?? undefined;
      if (cursor !== undefined && (typeof cursor !== 'string' || cursors.has(cursor)))
        throw new Error('Invalid model catalog cursor');
      if (cursor) cursors.add(cursor);
    } while (cursor);
    this.options.onModelDiscovery?.({ readyMs, rpcMs, pages });
    if (models.length) {
      const account = await rpc
        .request<{
          account: unknown;
          requiresOpenaiAuth: boolean;
        }>('account/read', { refreshToken: false }, 5_000)
        .catch((error: unknown) => {
          // An account lookup can fail independently of configured providers.
          if (!(error instanceof NativeRpcError)) throw error;
          return null;
        });
      if (account?.requiresOpenaiAuth !== false && !account?.account)
        return customCatalog(this.custom);
    }
    return [...models, ...customCatalog(this.custom)];
  }
  async describeCapabilities(): Promise<DriverCapabilities> {
    const info = await this.describe();
    const ready: CapabilityDescriptor =
      info.availability === 'ready'
        ? { status: 'supported' }
        : { status: 'unavailable', reason: 'codex connection is unavailable' };
    return {
      protocolVersion: 1,
      capabilities: {
        'workspace.manage': this.options.preserveNativeSession
          ? ready
          : { status: 'unsupported', reason: 'Native workspace requires preserveNativeSession' },
        'history.search': this.options.preserveNativeSession
          ? ready
          : { status: 'unsupported', reason: 'Native history requires preserveNativeSession' },
        'history.read': this.options.preserveNativeSession
          ? ready
          : { status: 'unsupported', reason: 'Native history requires preserveNativeSession' },
        'session.create': ready,
        'session.resume': { ...ready, semantics: { modelProvider: 'fixed', tools: 'inherited' } },
        'session.fork': this.options.ephemeral
          ? { status: 'unsupported', reason: 'Fork requires a persistent target session' }
          : {
              ...ready,
              semantics: {
                independentConversation: true,
                isolatedEnvironment: false,
                acceptsTools: true,
                tools: 'inherited',
              },
              constraints: [
                'Native tool declarations are inherited; SDK bindings must match the source tools and do not replace their declarations',
              ],
            },
        'session.instructions': ready,
        'session.updateInstructions': this.options.ephemeral
          ? { status: 'unsupported', reason: 'Updating instructions requires a persistent session' }
          : ready,
        'session.updateModel': ready,
        'turn.start': ready,
        'turn.reconcile': ready,
        'turn.reconcilePersisted': ready,
      },
      configuration: [
        {
          name: 'cwd',
          scope: 'session',
          schema: { type: 'string', description: 'Absolute working directory' },
        },
        {
          name: 'model',
          scope: 'session',
          schema: {
            type: 'object',
            properties: { id: { type: 'string' }, provider: { type: 'string' } },
            required: ['id'],
            additionalProperties: false,
          },
        },
        { name: 'systemPrompt', scope: 'session', schema: { type: 'string' } },
        { name: 'permission', scope: 'session', schema: { enum: ['ask', 'auto', 'full'] } },
        {
          name: 'env',
          scope: 'session',
          schema: {
            type: 'object',
            additionalProperties: { type: 'string' },
            description: 'Frozen non-secret command environment',
          },
        },
        {
          name: 'preserveNativeSession',
          scope: 'connection',
          schema: {
            type: 'boolean',
            description:
              'Enable native history access without replacing source settings during resume',
          },
        },
      ],
    };
  }
  async describe(): Promise<HarnessInfo> {
    let available = true;
    try {
      await this.ready;
    } catch {
      available = false;
    }
    return {
      name: this.name,
      version: this.version,
      availability: available && !this.disposed && !this.rpc.closed ? 'ready' : 'unavailable',
      capabilities: {
        ...this.capabilities,
        interrupt: true,
        steer: true,
        currentRunSteer: true,
        nativeApprovals: 'run',
      },
    };
  }
  async interrupt(nativeSessionId: string, nativeRunId: string): Promise<void> {
    const run = this.activeRuns.get(nativeSessionId);
    if (!run || run.id !== nativeRunId) throw new Error('Native run not active');
    if (run.interrupted) return;
    run.interrupted = true;
    try {
      await run.rpc.request('turn/interrupt', { threadId: nativeSessionId, turnId: nativeRunId });
    } catch (error) {
      run.unknown();
      throw error;
    }
  }
  async steer(
    nativeSessionId: string,
    nativeRunId: string,
    input: string,
  ): Promise<import('@hh/harness-adapter/driver').ControlReceipt> {
    const run = this.activeRuns.get(nativeSessionId);
    if (!run || run.id !== nativeRunId)
      return {
        status: 'not_supported' as const,
        disposition: 'next-turn',
        reason: 'run_not_active',
      };
    const receipt = await run.rpc.request<{ turnId: string }>('turn/steer', {
      threadId: nativeSessionId,
      expectedTurnId: nativeRunId,
      input: [{ type: 'text', text: input }],
    });
    if (receipt.turnId !== nativeRunId) throw new Error('Native steer identity mismatch');
    return { status: 'accepted' };
  }
  private readonly sessionSettings = new Map<
    string,
    {
      model: string | undefined;
      effort: string | undefined;
      provider: string | undefined;
      defaultModel: string | undefined;
      env?: Snapshot['env'];
      turnPermissions?: ReturnType<CodexDriver['nativeTurnPermissions']>;
    }
  >();
  setModel(nativeId: string, model?: import('@hh/harness-adapter/driver').ModelSelection): void {
    const current = this.sessionSettings.get(nativeId);
    if (!current) throw new Error('Native session not owned');
    if (this.activeRuns.has(nativeId)) throw new Error('Native session busy');
    if (current.provider !== (model?.provider ?? this.options.modelProvider))
      throw new Error('In-session provider change unsupported');
    const next = model?.id ?? current.defaultModel;
    if (!next) throw new Error('Native default model unavailable');
    current.model = next;
    current.effort = model?.reasoningEffort;
    const attachment = this.attachments.get(nativeId);
    if (attachment) {
      if (model) attachment.snapshot.model = structuredClone(model);
      else delete attachment.snapshot.model;
    }
  }
  private historyClient?: ReturnType<typeof codexHistoryProtocol>;
  private nativeHistory() {
    if (!this.options.preserveNativeSession)
      throw new Error('Native history requires native session mode');
    this.historyClient ??= codexHistoryProtocol(
      this.rpc,
      this.ready,
      this.options,
      this.options.excludeHistory,
      (id) => this.preparedNativeThreads.has(id),
    );
    return this.historyClient;
  }
  async listHistorySessions(
    input: {
      query?: string;
      limit?: number;
      cursor?: string;
    } = {},
  ) {
    const reader = this.nativeHistory();
    const items = [];
    let cursor = input.cursor;
    do {
      const remaining = input.limit === undefined ? 100 : input.limit - items.length;
      const page = await reader.list(input.query ?? '', cursor, Math.min(remaining, 100));
      items.push(
        ...page.items.map((item) => ({
          nativeSessionId: item.id,
          nativeSessionVersion: item.id,
          title: item.title,
          metadata: item.metadata,
          ...(item.cwd ? { cwd: item.cwd } : {}),
          updatedAt: Date.parse(item.updatedAt),
        })),
      );
      cursor = page.nextCursor;
      if (input.limit !== undefined && items.length >= input.limit) break;
    } while (cursor);
    const limited = input.limit === undefined ? items : items.slice(0, input.limit);
    return {
      items: limited,
      ...(input.limit !== undefined && cursor ? { nextCursor: cursor } : {}),
    };
  }
  async readHistorySession(nativeId: string, cursor?: string, limit?: number) {
    const result = await this.nativeHistory().read(nativeId, cursor, limit);
    return {
      session: {
        nativeSessionId: result.id,
        nativeSessionVersion: result.id,
        title: result.title,
        metadata: result.metadata,
        updatedAt: Date.parse(result.updatedAt),
        ...(result.cwd ? { cwd: result.cwd } : {}),
      },
      ...(result.model ? { model: result.model } : {}),
      messages: result.messages,
      ...(result.nextCursor ? { nextCursor: result.nextCursor } : {}),
    };
  }
  isHistoryWriteLocked(nativeId: string) {
    return this.nativeHistory().isWriteLocked(nativeId);
  }
  private workspaceClient?: ReturnType<typeof codexWorkspaceProtocol>;
  private nativeWorkspace() {
    if (!this.options.preserveNativeSession)
      throw new Error('Native workspace requires native session mode');
    this.workspaceClient ??= codexWorkspaceProtocol(this.rpc, this.ready);
    return this.workspaceClient;
  }
  workspace(): WorkspacePort {
    const client = this.nativeWorkspace();
    return {
      projects: client.projects,
      project: client.project,
      createProject: client.createProject,
      updateProject: client.updateProject,
      moveProject: client.moveProject,
      deleteProject: client.deleteProject,
      threads: client.threads,
      thread: client.thread,
      containsThread: client.containsThread,
      prepareThread: (input, tools) => this.prepareNativeThread({ ...input, dynamicTools: tools }),
      renameThread: client.renameThread,
      assignThread: client.assignThread,
      archiveThread: client.archiveThread,
      unarchiveThread: client.unarchiveThread,
      deleteThread: client.deleteThread,
      desktopProjects: () =>
        readCodexDesktopProjects(
          resolve(
            this.options.cwd,
            (this.options.env ?? process.env).CODEX_HOME ?? resolve(homedir(), '.codex'),
          ),
        ),
    };
  }
  private readonly nativeSessionTools = new Map<string, Snapshot['tools']>();
  private readonly preparedNativeThreads = new Map<
    string,
    { thread: CodexNativeThread } & NativeThreadSettings
  >();
  /** Starts in the execution connection so an empty thread can accept its first turn without resume. */
  private async prepareNativeThread(input: {
    dynamicTools?: Snapshot['tools'];
    projectId: string | null;
    cwd?: string;
    runtimeWorkspaceRoots?: string[];
  }): Promise<CodexNativeThread> {
    if (!this.options.preserveNativeSession)
      throw new Error('Native thread preparation requires native session mode');
    const startedAt = performance.now();
    let connectedMs = 0;
    let shellConfigMs = 0;
    let threadStartMs = 0;
    let outcome: 'ok' | 'error' = 'ok';
    let errorType: string | undefined;
    try {
      const readyStart = performance.now();
      await this.ready;
      connectedMs = Math.round(performance.now() - readyStart);
      const shellStart = performance.now();
      const shell = await this.shellConfiguration(input.cwd ?? this.options.cwd);
      shellConfigMs = Math.round(performance.now() - shellStart);
      const threadStartAt = performance.now();
      try {
        const result = await this.rpc.request<{ thread: unknown } & NativeThreadSettings>(
          'thread/start',
          {
            ...input,
            ...shell,
            ephemeral: false,
            historyMode: 'legacy',
          },
        );
        threadStartMs = Math.round(performance.now() - threadStartAt);
        const thread = codexWorkspaceThreadSchema.parse(result.thread);
        this.preparedNativeThreads.set(thread.id, { ...result, thread });
        this.nativeSessionTools.set(thread.id, structuredClone(input.dynamicTools ?? []));
        return thread;
      } catch (error) {
        threadStartMs = Math.round(performance.now() - threadStartAt);
        if (error instanceof NativeRpcError)
          throw new WorkspaceError(error.code === -32601 ? 'unsupported' : 'rejected');
        throw new WorkspaceError('unknown');
      }
    } catch (error) {
      outcome = 'error';
      errorType = error instanceof Error ? error.name : 'Unknown';
      throw error;
    } finally {
      logTiming(outcome === 'error' ? 'WARN' : 'INFO', 'codex.prepare_native_thread', {
        toolCount: input.dynamicTools?.length ?? 0,
        connectedMs,
        shellConfigMs,
        threadStartMs,
        totalMs: Math.round(performance.now() - startedAt),
        outcome,
        ...(errorType ? { errorType } : {}),
      });
    }
  }
  async create(snapshot: Snapshot): Promise<string> {
    const startedAt = performance.now();
    let connectedMs = 0;
    let shellConfigMs = 0;
    let threadStartMs = 0;
    let outcome: 'ok' | 'error' = 'ok';
    let errorType: string | undefined;
    try {
      const connectedStart = performance.now();
      const rpc = await this.connected();
      connectedMs = Math.round(performance.now() - connectedStart);
      const shellStart = performance.now();
      const cwd = snapshot.cwd ?? this.options.cwd;
      const { config } = await this.shellConfiguration(cwd, undefined, snapshot.env);
      let threadConfig = config;
      if (this.options.disableMcpServers) {
        // Codex merges empty tables with the native profile. Disable each effective server by name.
        const response = z
          .object({
            config: z.object({ mcp_servers: z.record(z.string(), z.unknown()).optional() }),
          })
          .parse(await rpc.request('config/read', { cwd, includeLayers: false }));
        const servers = Object.keys(response.config.mcp_servers ?? {});
        threadConfig = {
          ...config,
          mcp_servers: Object.fromEntries(servers.map((name) => [name, { enabled: false }])),
        };
      }
      shellConfigMs = Math.round(performance.now() - shellStart);
      const threadStartAt = performance.now();
      const result = await rpc.request<{ thread: { id: string } } & NativeThreadSettings>(
        'thread/start',
        {
          ...this.settings(snapshot),
          ...(threadConfig && { config: threadConfig }),
          ...(this.options.ephemeral ? { ephemeral: true } : {}),
          ...(this.options.threadSource ? { threadSource: this.options.threadSource } : {}),
        },
      );
      threadStartMs = Math.round(performance.now() - threadStartAt);
      this.nativeSessionTools.set(result.thread.id, structuredClone(snapshot.tools));
      this.sessionSettings.set(result.thread.id, {
        env: snapshot.env,
        effort: snapshot.model?.reasoningEffort,
        turnPermissions: this.nativeTurnPermissions(snapshot.permission, result),
        model: snapshot.model?.id ?? this.options.model,
        defaultModel: this.options.model ?? (snapshot.model ? undefined : result.model),
        provider: snapshot.model?.provider ?? this.options.modelProvider,
      });
      this.rememberThread(result.thread.id, snapshot, rpc);
      return result.thread.id;
    } catch (error) {
      outcome = 'error';
      errorType = error instanceof Error ? error.name : 'Unknown';
      throw error;
    } finally {
      logTiming(outcome === 'error' ? 'WARN' : 'INFO', 'codex.thread_create', {
        ephemeral: Boolean(this.options.ephemeral),
        toolCount: snapshot.tools.length,
        connectedMs,
        shellConfigMs,
        threadStartMs,
        totalMs: Math.round(performance.now() - startedAt),
        outcome,
        ...(errorType ? { errorType } : {}),
      });
    }
  }
  async fork(nativeId: string, snapshot: Snapshot): Promise<string> {
    const rpc = await this.connected();
    await this.attachThread(nativeId, rpc);
    const settings = this.settings(snapshot);
    delete settings.dynamicTools;
    delete settings.allowProviderModelFallback;
    if (snapshot.cwd === undefined) delete settings.cwd;
    const result = await rpc.request<{ thread: { id: string } } & NativeThreadSettings>(
      'thread/fork',
      {
        ...settings,
        ...(await this.shellConfiguration(
          snapshot.cwd ?? this.options.cwd,
          snapshot.cwd === undefined ? nativeId : undefined,
          snapshot.env,
        )),
        threadId: nativeId,
        attachToSource: false,
        deferGoalContinuation: true,
        ...(this.options.threadSource ? { threadSource: this.options.threadSource } : {}),
      },
    );
    if (!result.thread.id || result.thread.id === nativeId)
      throw new Error('Native fork did not return an independent session');
    const inheritedTools = this.nativeSessionTools.get(nativeId);
    if (inheritedTools) this.nativeSessionTools.set(result.thread.id, inheritedTools);
    this.sessionSettings.set(result.thread.id, {
      env: snapshot.env,
      effort: snapshot.model?.reasoningEffort,
      turnPermissions: this.nativeTurnPermissions(snapshot.permission, result),
      model: snapshot.model?.id ?? this.options.model,
      defaultModel: this.options.model ?? (snapshot.model ? undefined : result.model),
      provider: snapshot.model?.provider ?? this.options.modelProvider,
    });
    this.rememberThread(result.thread.id, snapshot, rpc);
    return result.thread.id;
  }
  async readSessionTools(nativeId: string): Promise<Snapshot['tools'] | undefined> {
    const known = this.nativeSessionTools.get(nativeId);
    if (known) return structuredClone(known);
    await this.ready;
    const response = await this.rpc.request('thread/read', {
      threadId: nativeId,
      includeTurns: false,
    });
    const { thread } = z
      .object({ thread: z.object({ id: z.string(), path: z.string().nullable() }) })
      .parse(response);
    if (thread.id !== nativeId) throw new Error('Native session identity mismatch');
    if (thread.path === null) return undefined;
    const stream = createReadStream(thread.path, { encoding: 'utf8' });
    const lines = createInterface({ input: stream, crlfDelay: Infinity });
    try {
      const line = (await lines[Symbol.asyncIterator]().next()).value;
      if (line === undefined) return undefined;
      const header = z
        .object({
          type: z.literal('session_meta'),
          payload: z.object({
            id: z.string(),
            dynamic_tools: z
              .array(
                z.object({
                  type: z.literal('function').optional(),
                  name: z.string(),
                  description: z.string(),
                  inputSchema: z.record(z.string(), z.json()),
                }),
              )
              .optional(),
          }),
        })
        .parse(JSON.parse(line));
      if (header.payload.id !== nativeId) throw new Error('Native session identity mismatch');
      const tools = (header.payload.dynamic_tools ?? []).map(
        ({ name, description, inputSchema }) => ({ name, description, inputSchema }),
      );
      this.nativeSessionTools.set(nativeId, tools);
      return structuredClone(tools);
    } finally {
      lines.close();
      stream.destroy();
    }
  }
  async readSessionModel(nativeId: string) {
    await this.ready;
    const result = await this.rpc.request<{ thread: unknown }>('thread/read', {
      threadId: nativeId,
      includeTurns: false,
    });
    const thread = codexWorkspaceThreadSchema.parse(result.thread);
    const { config } = z
      .object({
        config: z.object({ model: z.string().nullish(), model_provider: z.string().nullish() }),
      })
      .parse(await this.rpc.request('config/read', { cwd: thread.cwd, includeLayers: false }));
    const model = this.options.model ?? config.model;
    const provider = this.options.modelProvider ?? config.model_provider;
    return {
      current: {
        ...(thread.model ? { id: thread.model } : {}),
        ...(thread.modelProvider ? { provider: thread.modelProvider } : {}),
      },
      connectionDefault: {
        ...(model ? { id: model } : {}),
        ...(provider ? { provider } : {}),
      },
    };
  }
  sessionVersion(nativeId: string): string {
    return nativeId;
  }
  expectSessionVersion(nativeId: string, version: string): void {
    if (nativeId !== version) throw new Error('Native session identity mismatch');
  }
  async resume(nativeId: string, snapshot: Snapshot): Promise<void> {
    const rpc = await this.connected();
    const prepared = this.preparedNativeThreads.get(nativeId);
    if (prepared && snapshot.env) {
      // Naming a new sidechat persists its empty history before the host attaches it.
      // Verify persistence before releasing the only writer; resume ignores config
      // on a loaded thread, but an unnamed, unsaved thread cannot be resumed at all.
      await rpc.request('thread/read', { threadId: nativeId, includeTurns: true });
      await rpc.request('thread/unsubscribe', { threadId: nativeId });
    }
    const result =
      (snapshot.env ? undefined : prepared) ??
      (await rpc.request<{ thread: { id: string } } & NativeThreadSettings>('thread/resume', {
        ...(!this.options.preserveNativeSession ? this.settings(snapshot) : {}),
        ...(await this.shellConfiguration(
          snapshot.cwd ?? this.options.cwd,
          this.options.preserveNativeSession ? nativeId : undefined,
          snapshot.env,
        )),
        threadId: nativeId,
      }));
    if (result.thread.id !== nativeId) throw new Error('Native resume identity mismatch');
    this.sessionSettings.set(
      nativeId,
      this.options.preserveNativeSession
        ? {
            effort: snapshot.model?.reasoningEffort,
            env: snapshot.env,
            turnPermissions: this.nativeTurnPermissions(snapshot.permission, result),
            model: snapshot.model?.id,
            defaultModel: snapshot.model?.id ?? result.model,
            provider: snapshot.model?.provider ?? this.options.modelProvider,
          }
        : {
            env: snapshot.env,
            effort: snapshot.model?.reasoningEffort,
            model: snapshot.model?.id ?? this.options.model,
            defaultModel: this.options.model ?? (snapshot.model ? undefined : result.model),
            provider: snapshot.model?.provider ?? this.options.modelProvider,
          },
    );
    this.rememberThread(nativeId, snapshot, rpc);
  }
  async setSystemPrompt(nativeId: string, systemPrompt: string): Promise<void> {
    const rpc = await this.connected();
    await this.attachThread(nativeId, rpc);
    const shell = await this.shellConfiguration(
      this.options.cwd,
      nativeId,
      this.sessionSettings.get(nativeId)?.env,
    );
    // Codex ignores baseInstructions on thread/resume for a thread still loaded in the
    // app-server; unsubscribe first so resume rebuilds from the rollout with the new value.
    await rpc.request('thread/unsubscribe', { threadId: nativeId });
    const result = await rpc.request<{ thread: { id: string } }>('thread/resume', {
      threadId: nativeId,
      baseInstructions: systemPrompt || null,
      ...shell,
    });
    if (result.thread.id !== nativeId) throw new Error('Native prompt update identity mismatch');
    const attachment = this.attachments.get(nativeId);
    if (attachment) attachment.snapshot.systemPrompt = systemPrompt;
  }
  async close(nativeId: string): Promise<void> {
    const attachment = this.attachments.get(nativeId);
    if (!attachment || (attachment.rpc === this.rpc && !this.rpc.closed)) {
      await this.ready;
      await this.rpc.request('thread/unsubscribe', { threadId: nativeId });
    }
    this.attachments.delete(nativeId);
    this.sessionSettings.delete(nativeId);
  }
  reconcilePersisted(nativeId: string, runId: string): Promise<RunResult> {
    return this.reconcile(nativeId, runId);
  }
  reconcile(nativeId: string, runId: string): Promise<RunResult> {
    return this.inspectTurn(nativeId, runId);
  }
  private async inspectTurn(
    nativeId: string,
    runId: string,
    exitedOnWake = false,
  ): Promise<RunResult & { itemId?: string }> {
    const unknown: RunResult = { nativeId: runId, status: 'unknown', text: '' };
    try {
      const rpc = await this.connected();
      const result = await rpc.request<{
        thread: {
          id: string;
          turns: {
            id: string;
            status: string;
            error?: TurnError | null;
            items: { id?: string; type: string; text?: string }[];
          }[];
        };
      }>('thread/read', { threadId: nativeId, includeTurns: true });
      if (result.thread.id !== nativeId) throw new Error('Native session identity mismatch');
      const turn = result.thread.turns.find((t) => t.id === runId);
      if (!turn) return unknown;
      // A local app-server can exit before persisting the final turn status.
      if (exitedOnWake && turn.status === 'inProgress')
        return {
          nativeId: runId,
          status: 'failed',
          text: '',
          failureReason: 'runtime_wake_interrupted',
        };
      const answer = turn.items.filter((item) => item.type === 'agentMessage').at(-1);
      return {
        nativeId: runId,
        status:
          turn.status === 'completed'
            ? 'completed'
            : turn.status === 'failed'
              ? 'failed'
              : turn.status === 'interrupted'
                ? 'cancelled'
                : 'unknown',
        ...(turn.status === 'failed'
          ? {
              failureReason: turnFailure(turn.error),
              ...optional('failureDetails', turnFailureDetails(turn.error)),
            }
          : {}),
        text: answer?.text ?? '',
        ...(answer?.id ? { itemId: answer.id } : {}),
      };
    } catch {
      return unknown;
    }
  }
  async run(
    nativeId: string,
    input: string,
    callTool: Parameters<DriverPort['run']>[2],
    signal?: AbortSignal,
    execution?: DriverExecution,
  ): Promise<RunResult> {
    const { rpc, ready } = this.transport;
    await ready;
    signal?.throwIfAborted();
    if (this.tools.has(nativeId)) throw new Error('Native session busy');
    this.tools.set(nativeId, callTool);
    let timer: ReturnType<typeof setTimeout>;
    let remainingMs = this.options.timeoutMs ?? 120000;
    let segmentStarted = 0;
    let pendingApprovals = 0;
    let ended = false;
    let accepted = false;
    const active = {
      id: '',
      rpc,
      interrupted: false,
      changes: new Map<string, Json>(),
      appApprovals: new Map<string, Promise<ApprovalDecision>>(),
      ...(execution ? { execution } : {}),
      unknown: () => unknown(),
      pauseTimeout() {
        if (accepted) return;
        if (pendingApprovals++ === 0) {
          remainingMs -= performance.now() - segmentStarted;
          clearTimeout(timer);
        }
      },
      resumeTimeout() {
        if (accepted) return;
        if (--pendingApprovals === 0 && !ended) {
          segmentStarted = performance.now();
          timer = setTimeout(unknown, remainingMs);
        }
      },
    };
    this.activeRuns.set(nativeId, active);
    this.activityRevision++;
    if (activityDiagnostics.hasSubscribers) activityDiagnostics.publish(undefined);
    let turnId = '';
    const streamedItems = new Set<string>();
    let pendingError: TurnError | undefined;
    let retrying = false;
    let text = '';
    let previousUsage: TokenUsage | undefined;
    let usage: TokenUsage | undefined;
    let settle: (value: RunResult) => void = () => {};
    const finished = new Promise<RunResult>((resolve) => {
      settle = resolve;
    });
    const unknown = (failureReason: RunFailureReason = 'runtime_timeout') =>
      settle({ nativeId: turnId, status: 'unknown', text, failureReason });
    // A suspended host stops servicing timers. Only inspect the exact accepted turn
    // after a long gap, including when the first callback on wake is an RPC event.
    let lastObserved = Date.now();
    let recoveryUntil = 0;
    let inspecting = false;
    let disconnected = false;
    function recovering() {
      const now = Date.now();
      if (now - lastObserved >= 30_000) recoveryUntil = now + 120_000;
      lastObserved = now;
      return now < recoveryUntil;
    }
    const stopExit = rpc.onExit(() => {
      disconnected = true;
      if (!turnId || !recovering()) unknown('runtime_connection_lost');
    });
    const wakeCheck = setInterval(() => {
      if (!recovering()) {
        if (disconnected) {
          if (
            rpc.processExited &&
            turnId &&
            !active.interrupted &&
            !signal?.aborted &&
            !this.disposed
          )
            settle({
              nativeId: turnId,
              status: 'failed',
              text,
              failureReason: 'runtime_wake_interrupted',
            });
          else unknown('runtime_connection_lost');
        }
        return;
      }
      if (!turnId || inspecting || ended) return;
      inspecting = true;
      void this.inspectTurn(
        nativeId,
        turnId,
        disconnected &&
          rpc.processExited &&
          !active.interrupted &&
          !signal?.aborted &&
          !this.disposed,
      ).then((result) => {
        inspecting = false;
        if (ended || result.status === 'unknown') return;
        if (result.status === 'completed' && result.text)
          execution?.emit({
            type: 'text.replace',
            itemId: result.itemId ?? 'wake-' + turnId,
            text: result.text,
          });
        settle(result);
      });
    }, 5_000);

    const stop = rpc.listen((message) => {
      const p = message.params;
      if (p?.threadId !== nativeId) return;
      if (typeof p.turnId === 'string' && active.id && p.turnId !== active.id) return;
      if (message.method === 'thread/tokenUsage/updated' && p.turnId === active.id && active.id) {
        const parsed = nativeUsageSchema.safeParse(p.tokenUsage);
        if (parsed.success) {
          const { total, last } = parsed.data;
          // The first notification can contain history from a resumed thread. Only
          // its last model call belongs to this Run; later cumulative deltas also
          // cover intermediate updates. Repeated snapshots add nothing.
          const delta = { ...last };
          if (previousUsage)
            for (const key of usageKeys) delta[key] = total[key] - previousUsage[key];
          if (usageKeys.every((key) => delta[key] >= 0 && last[key] <= total[key])) {
            const next = { ...delta };
            for (const key of usageKeys) next[key] += usage?.[key] ?? 0;
            const checked = tokenUsageSchema.safeParse(next);
            if (checked.success && (!usage || usageKeys.some((key) => delta[key] !== 0))) {
              usage = checked.data;
              execution?.emit({ type: 'usage.updated', usage });
            }
            previousUsage = total;
          }
        }
      }
      if (
        message.method === 'serverRequest/resolved' &&
        (typeof p.requestId === 'string' || typeof p.requestId === 'number')
      ) {
        execution?.expireApproval('codex:' + String(p.requestId));
        execution?.expireUserInput('codex:' + String(p.requestId));
      }
      if (message.method === 'error' && active.id && p.turnId === active.id) {
        if (p.error && typeof p.error === 'object') pendingError = p.error as TurnError;
        if (p.willRetry === true && !retrying) {
          retrying = true;
          execution?.emit({ type: 'run.retrying', active: true });
        }
      }
      if (message.method === 'turn/started') {
        const turn = p.turn as { id: string };
        turnId = active.id = turn.id;
        accepted = true;
        clearTimeout(timer);
        execution?.started(turn.id);
      }
      if (
        message.method === 'item/agentMessage/delta' &&
        typeof p.delta === 'string' &&
        typeof p.itemId === 'string'
      ) {
        if (retrying) {
          retrying = false;
          pendingError = undefined;
          execution?.emit({ type: 'run.retrying', active: false });
        }
        streamedItems.add(p.itemId);
        execution?.emit({ type: 'text.delta', itemId: p.itemId, text: p.delta });
      }
      const item = p.item as
        | {
            id?: string;
            type?: string;
            name?: string;
            tool?: string;
            status?: string;
            text?: string;
          }
        | undefined;
      if (item?.id && item.type === 'fileChange' && message.method === 'item/started') {
        const changes = (p.item as { changes?: { path?: unknown; diff?: unknown }[] }).changes;
        active.changes.set(
          item.id,
          Array.isArray(changes)
            ? changes
                .filter(
                  (change) => typeof change.path === 'string' && typeof change.diff === 'string',
                )
                .map((change) => ({ path: change.path as string, diff: change.diff as string }))
            : [],
        );
      }
      if (item?.id && item.type && !separatelyHandledItems.has(item.type)) {
        const name = item.tool ?? item.name ?? item.type!;
        const detail = p.item as Record<string, unknown>;
        if (message.method === 'item/started')
          execution?.emit({
            type: 'tool.started',
            callId: item.id,
            name,
            source: 'native',
            ...optional('input', traceText(nativeInput(detail) ?? detail)),
          });
        if (message.method === 'item/completed') {
          const ordinaryCommandExit =
            item.type === 'commandExecution' &&
            item.status === 'failed' &&
            isOrdinaryCommandExit(detail['exitCode']);
          execution?.emit({
            type: 'tool.completed',
            callId: item.id,
            name,
            source: 'native',
            failed: item.status === 'failed' || item.status === 'declined',
            ...(ordinaryCommandExit ? { errorCode: 'command_nonzero_exit' } : {}),
            ...optional('output', traceText(nativeOutput(detail) ?? detail)),
          });
        }
      }
      if (message.method === 'item/completed') {
        const item = p.item as { type?: string; text?: string } | undefined;
        if (item?.type === 'contextCompaction') execution?.emit({ type: 'context.compacted' });
        if (item?.type === 'agentMessage') {
          text = item.text ?? '';
          const id = (p.item as { id?: string }).id;
          if (id && !streamedItems.has(id))
            execution?.emit({ type: 'text.replace', itemId: id, text: item.text ?? '' });
        }
      }
      if (message.method === 'turn/completed') {
        const turn = p.turn as { id: string; status: string; error?: TurnError | null };
        if (active.id && turn.id !== active.id) return;
        turnId = active.id = turn.id;
        accepted = true;
        clearTimeout(timer);
        execution?.started(turn.id);
        settle({
          nativeId: turn.id,
          status:
            turn.status === 'completed'
              ? 'completed'
              : turn.status === 'interrupted'
                ? 'cancelled'
                : turn.status === 'failed'
                  ? 'failed'
                  : 'unknown',
          ...(turn.status === 'failed'
            ? {
                failureReason: turnFailure(turn.error ?? pendingError),
                ...optional('failureDetails', turnFailureDetails(turn.error ?? pendingError)),
              }
            : {}),
          text,
        });
      }
    });
    const abort = () => {
      if (turnId) void this.interrupt(nativeId, turnId).catch(() => {});
    };
    signal?.addEventListener('abort', abort, { once: true });
    segmentStarted = performance.now();
    timer = setTimeout(unknown, remainingMs);
    try {
      const settings = this.sessionSettings.get(nativeId);
      const dispatch = rpc
        .request<{ turn: { id: string } }>('turn/start', {
          threadId: nativeId,
          input: [{ type: 'text', text: input }],
          ...(settings?.model ? { model: settings.model } : {}),
          ...(settings?.effort ? { effort: settings.effort } : {}),
          ...settings?.turnPermissions,
        })
        .then(
          (started) => {
            if (active.id && active.id !== started.turn.id)
              throw new Error('Native run identity mismatch');
            turnId = active.id = started.turn.id;
            accepted = true;
            this.preparedNativeThreads.delete(nativeId);
            clearTimeout(timer);
            execution?.started(turnId);
            if (signal?.aborted) abort();
            return finished;
          },
          (error: unknown) => {
            if (accepted) return finished;
            throw error;
          },
        );
      const result = await Promise.race([dispatch, finished]);
      if (
        recovering() &&
        turnId &&
        !signal?.aborted &&
        !active.interrupted &&
        (result.status === 'cancelled' ||
          (result.status === 'failed' && result.failureReason === 'runtime_connection_lost'))
      )
        return { ...result, status: 'failed', failureReason: 'runtime_wake_interrupted' };
      return result.nativeId ? result : { ...result, nativeId: turnId };
    } catch {
      return {
        nativeId: turnId,
        status: 'unknown',
        text,
        failureReason: 'runtime_connection_lost',
      };
    } finally {
      ended = true;
      clearInterval(wakeCheck);
      clearTimeout(timer);
      stop();
      stopExit();
      signal?.removeEventListener('abort', abort);
      this.tools.delete(nativeId);
      this.activeRuns.delete(nativeId);
      this.activityRevision++;
      if (activityDiagnostics.hasSubscribers) activityDiagnostics.publish(undefined);
    }
  }
  subscribeSubagents(listener: (activity: SubagentActivity) => void): () => void {
    const receive: Parameters<Rpc['listen']>[0] = (message) => {
      if (message.method !== 'item/completed') return;
      const p = message.params;
      const item = p?.item as Record<string, unknown> | undefined;
      if (item?.type !== 'subAgentActivity') return;
      if (
        typeof p?.threadId !== 'string' ||
        typeof item.agentThreadId !== 'string' ||
        typeof item.id !== 'string' ||
        !['started', 'interacted', 'interrupted', 'completed'].includes(String(item.kind))
      )
        return;
      listener({
        parentThreadId: p.threadId,
        childThreadId: item.agentThreadId,
        activityId: item.id,
        kind: item.kind as SubagentActivity['kind'],
      });
    };
    this.subagents.add(receive);
    return () => {
      this.subagents.delete(receive);
    };
  }

  async readSubagentResult(nativeThreadId: string): Promise<RunResult | null> {
    const rpc = await this.connected();
    // Read persisted history without resuming the child or generating a model turn.
    try {
      await rpc.request('thread/read', { threadId: nativeThreadId, includeTurns: false });
    } catch (error) {
      if (error instanceof NativeRpcError && error.reason === 'thread_not_found')
        throw new WorkspaceError('unavailable', 'Subagent thread is unavailable');
      throw error;
    }
    const page = await rpc.request<{
      data: { id: string; status: string; items: { type: string; text?: string }[] }[];
    }>('thread/turns/list', {
      threadId: nativeThreadId,
      limit: 1,
      sortDirection: 'desc',
      itemsView: 'full',
    });
    const turn = page.data[0];
    if (!turn || !['completed', 'failed', 'interrupted'].includes(turn.status)) return null;
    return {
      nativeId: turn.id,
      status:
        turn.status === 'completed'
          ? 'completed'
          : turn.status === 'interrupted'
            ? 'cancelled'
            : 'failed',
      text: turn.items.filter((item) => item.type === 'agentMessage').at(-1)?.text ?? '',
    };
  }

  async dispose(): Promise<void> {
    this.disposing ??= (async () => {
      this.disposed = true;
      try {
        await this.rpc.dispose();
      } finally {
        await this.options.shellEnvironment?.dispose();
      }
    })();
    return this.disposing;
  }
}

function startupFailure(error: unknown): NonNullable<CodexStartupEvent['outcome']> {
  if (error instanceof NativeRpcDeadlineError) return 'deadline';
  if (error instanceof NativeRpcError) return 'rejected';
  return 'failed';
}
