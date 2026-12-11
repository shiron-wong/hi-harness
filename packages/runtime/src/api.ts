import type {
  RequestContext,
  RuntimeAdapter,
  RuntimeCapabilities,
  RuntimeKind,
} from '@hh/contracts';
export interface RuntimeProfile {
  profileId: string;
  kind: RuntimeKind;
  hostId: string;
  /** Set to false when the native protocol has no hi harness tool bridge. */
  hostTools?: boolean;

  modelProtocols?: readonly import('@hh/contracts').RuntimeModelProtocol[];
  /** Derived product default; omitted preserves an explicit native profile policy. */
  defaultPermission?: import('@hh/contracts').RuntimePermission;
}
export interface RuntimeHost {
  models?(
    context: RequestContext,
    profileId: string,
  ): Promise<readonly import('@hh/contracts').RuntimeModel[]>;
  capabilities(context: RequestContext, profileId: string): Promise<RuntimeCapabilities>;
  acquire(
    context: RequestContext,
    profile: RuntimeProfile,
    selection?: {
      model?: import('@hh/contracts').RuntimeModelSelection;
      conversationId: string;
      nativeSession?: boolean;
      /** Native history thread whose prepared connection must be retained for its first turn. */
      nativeSessionId?: string;
    },
  ): Promise<RuntimeAdapter>;
  release(context: RequestContext, profileId: string): Promise<void>;
}

export interface RuntimeProfileConfiguration extends RuntimeProfile {
  /** Set by the built-in desktop Codex assembly for its unqualified connection. */
  desktopDefaultConnection?: boolean;
  /** SDK tool calls on the built-in local connections carry their owning binding. */
  boundToolOrigin?: boolean;
  /** Trusted, stateless inference supplied by the distribution for this Profile. */
  inference?: {
    models?(context: RequestContext): Promise<readonly import('@hh/contracts').RuntimeModel[]>;
    check(context: RequestContext, signal: AbortSignal): Promise<void>;
    complete(
      context: RequestContext,
      input: {
        prompt: string;
        maxOutputTokens: number;
        signal: AbortSignal;
        model?: string;
        /** 用途命名空间，进入 X-Session-Key（如 memory-compress / graph），隔离会话轨迹。 */
        namespace?: string;
      },
    ): Promise<string>;
  };
  /** @deprecated Cards use request_output for every profile. */
  cardTools?: 'host' | 'native';
  /** Whether this trusted Profile supports browsing and continuing native history. */
  historySidechat?: boolean;
  /** Runtime-owned product routing, before selecting a connection. */
  historyRoute?(nativeId: string | undefined): 'managed' | 'native';
  /** Optional restrictions on a shared profile template. Connections always belong to one Agent. */
  principalId?: string;
  scope?: import('@hh/contracts').AccountScope & { agentId?: string };
  /** Scope of native sidechat connections, as declared by the registered profile. */
  nativeSessionScope?: 'thread' | 'conversation-model';
  referenceSource?: import('@hh/contracts').SessionReferenceSource & {
    open(): import('@hh/harness-adapter').Harness | Promise<import('@hh/harness-adapter').Harness>;
    provider?(
      resource: () => Promise<import('@hh/harness-adapter').Harness>,
    ): import('@hh/contracts').SessionReferenceProvider;
  };
  resourceEndpoint?: string;
  managedEntry?: boolean;
  artifactRoot?: string;
  /** Isolated one-shot transport using this profile's native sidechat credentials. */
  sidechatTitleInference?(
    context: RequestContext,
    input: Parameters<ConfiguredRuntimeHost['completeSidechatTitle']>[2],
    customModel?: import('@hh/harness-adapter').CustomModel,
  ): Promise<string>;
  nativeInference?: {
    check(): Promise<void>;
    complete(
      context: RequestContext,
      input: Parameters<ConfiguredRuntimeHost['complete']>[2],
    ): Promise<string>;
  };
  create(
    input: {
      context: RequestContext;
      nativeSession: boolean;
      ephemeral?: boolean;
      model?: import('@hh/harness-adapter').CustomModel;
      onConnectionLost?(): void;
      onConnectionRestored?(): void;
      bridge(): Promise<import('@hh/harness-adapter').ExtensionBridge>;
    } & (
      | { extension: import('@hh/harness-adapter').Extension; startup?: never }
      | {
          /** The trusted default Codex factory opens the child while Host prepares its extension. */
          extension?: never;
          startup: { attemptId: string; startedAt: number };
        }
    ),
  ): Promise<{
    harness: import('@hh/harness-adapter').Harness;
    entryPath?: string;
    entryIdentity?: string;
    close(): Promise<void>;
  }>;
}
export interface RuntimeSubagentActivity {
  profileId: string;
  conversationId: string;
  parentRunId?: string;
  /** Derived from the parent Run trigger, never from descendant text. */
  userRequested?: boolean;
  /** True when the parent session ran against the native history home rather than the isolated home. */
  nativeSession?: boolean;
  parentThreadId: string;
  childThreadId: string;
  activityId: string;
  kind: import('@hh/harness-adapter').SubagentActivity['kind'];
}
export interface RuntimeHostOptions {
  /** Trusted distribution opt-in for tools in local native sidechats. */
  sidechatToolNames?: readonly string[];
  /** Distribution-selected local fallback for background inference. */
  defaultInference?: NonNullable<RuntimeProfileConfiguration['inference']>['complete'];
  bindRuntime(input: RuntimeBindingInput): Promise<RuntimeBinding>;
  storage?: import('@hh/storage').StorageService;
  onSubagentActivity?: (
    context: RequestContext,
    activity: RuntimeSubagentActivity,
  ) => Promise<void>;
  onSubagentError?: (error: unknown) => void;
  modelRegistry?: RuntimeModelRegistry;
  onModelDiscovery?: (
    profileId: string,
    timing:
      | { requestId: string; connectionMs: number; nativeMs: number; registryMs: number }
      | { readyMs: number; rpcMs: number; pages: number },
  ) => void;
  registry?: import('@hh/plugin-sdk').PluginRegistry;
  tools: import('@hh/contracts').ToolService;
  invokeBoundTool?(
    context: RequestContext,
    invocation: import('@hh/contracts').ToolInvocation,
    origin: import('@hh/contracts').ToolOrigin | null,
  ): Promise<import('@hh/contracts').ToolResult>;
  systemPrompt: string;
  /** Managed conversations may supply the product instructions per session. */
  managedSystemPrompt?: string;
  computerUseAccess?: import('@hh/policy').ComputerUseAccess;
  onHook?: (
    context: RequestContext,
    event: Readonly<import('@hh/harness-adapter').HookEvent>,
  ) => Promise<void>;
}
export interface ConfiguredRuntimeHost extends RuntimeHost {
  runEventDispatch(
    context: RequestContext,
    input: {
      profileId: string;
      conversationId: string;
      model?: import('@hh/contracts').RuntimeModelSelection;
      attemptId: string;
      readMaterial: import('@hh/contracts').EventMaterialReader;
      instruction: string;
      signal: AbortSignal;
      submit(value: import('@hh/contracts').EventDispatch): Promise<void>;
    },
  ): Promise<void>;
  completeSidechatTitle(
    context: RequestContext,
    profileId: string,
    input: {
      conversationId: string;
      model?: import('@hh/contracts').RuntimeModelSelection;
      prompt: string;
      signal: AbortSignal;
    },
  ): Promise<string>;
  nativeInferenceModels(
    context: RequestContext,
    profileId: string,
  ): Promise<readonly import('@hh/contracts').RuntimeModel[]>;
  /** Readiness check for isolated Profile inference. Does not open a conversation. */
  checkInference(context: RequestContext, profileId: string): Promise<void>;
  /** Isolated one-shot inference through the Profile or the distribution default. */
  complete(
    context: RequestContext,
    profileId: string | undefined,
    input: {
      model?: string;
      provider?: string;
      prompt: string;
      maxOutputTokens: number;
      signal: AbortSignal;
      /** 用途命名空间，进入 Profile 推理的 X-Session-Key（如 memory-compress / graph）。 */
      namespace?: string;
    },
  ): Promise<string>;
  referenceProviders(context: RequestContext): import('@hh/contracts').SessionReferenceProvider[];
  workspace(
    context: RequestContext,
    profileId: string,
  ): ReturnType<import('@hh/harness-adapter').Harness['workspace']>;
  historySources(context: RequestContext): Pick<RuntimeProfile, 'profileId' | 'kind'>[];
  historyRoute?(
    context: RequestContext,
    profileId: string,
    nativeId: string | undefined,
  ): Promise<'managed' | 'native'>;
  listHistorySessions(
    context: RequestContext,
    profileId: string,
    input: {
      query?: string;
      limit?: number;
      cursor?: string;
    },
  ): Promise<import('@hh/contracts').RuntimeHistorySessionPage>;
  readHistorySession(
    context: RequestContext,
    profileId: string,
    nativeId: string,
    cursor?: string,
    limit?: number,
  ): Promise<import('@hh/contracts').RuntimeHistoryPage>;
  isHistoryWriteLocked?(
    context: RequestContext,
    profileId: string,
    nativeId: string,
  ): Promise<boolean | undefined>;
  /** Host-internal recovery of a descendant previously observed on an owned parent. */
  readSubagentResult(
    context: RequestContext,
    profileId: string,
    childThreadId: string,
    options?: { nativeSession?: boolean; parentThreadId?: string },
  ): Promise<import('@hh/harness-adapter').RunResult | null>;
  /** Register a trusted host-owned profile without restarting conversations. */
  invalidateManagedEntry(
    kind: RuntimeProfile['kind'],
    discoveredIdentity?: string | null,
  ): Promise<void>;
  defaultEntryPath(context: RequestContext, kind: RuntimeProfile['kind']): string | undefined;
  registerProfile(profile: RuntimeProfileConfiguration): void;
  list(context: RequestContext): RuntimeProfile[];
  /** Cached desktop status. Undefined means the profile follows ordinary readiness checks. */
  desktopDefaultStatus?(
    context: RequestContext,
    profileId: string,
  ): import('@hh/contracts').ChatProfile | undefined;
  startDesktopDefault?(
    context: RequestContext,
    profileId: string,
    retry: boolean,
  ): Promise<import('@hh/contracts').ChatProfile>;
  boundSessionAdapter?(
    context: RequestContext,
    profileId: string,
    runtimeSessionId: string,
  ): RuntimeAdapter | undefined;
  computerUseApps(context: RequestContext): Promise<import('@hh/contracts').ComputerUseAppGrant[]>;
  revokeComputerUseApp(context: RequestContext, id: string): Promise<void>;
  /** Resolve a managed SDK/native session only while its current product Run is executing. */
  resolveToolOrigin(
    context: RequestContext,
    sessionId: string,
  ): Promise<import('@hh/contracts').ToolOrigin | null>;
  recordNativeHook(
    context: RequestContext,
    event: import('@hh/harness-adapter').HookEvent,
  ): Promise<void>;
  definition(
    context: RequestContext,
    profileId?: string,
    catalog?: 'registered',
  ): Promise<RuntimeExtensionDefinition>;
  /** Private plugin connection metadata; never returned to the desktop or model. */
  nativeBridge(
    context: RequestContext,
    prepare?: boolean,
  ): Promise<import('@hh/harness-adapter').BridgeConnection | null>;
  close(): Promise<void>;
}

export interface RuntimeExtensionDefinition {
  systemPrompt: string;
  version: string;
  tools: readonly import('@hh/contracts').ToolDefinition[];
}

export interface RuntimeModelTarget {
  kind: RuntimeKind;
  protocols: readonly import('@hh/contracts').RuntimeModelProtocol[];
}

export interface RuntimeModelRegistry {
  list(
    context: RequestContext,
    target: RuntimeModelTarget,
  ): Promise<readonly import('@hh/contracts').RuntimeModel[]>;
  resolve(
    context: RequestContext,
    target: RuntimeModelTarget,
    selection: import('@hh/contracts').RuntimeModelSelection,
    conversationId: string,
    lifetime?: 'one-shot',
  ): Promise<{
    release?(): void;
    model: import('@hh/harness-adapter').CustomModel;
    beginRun?(runId: string, namespace?: 'direct' | 'side' | 'goal'): void;
  }>;
}

/** One product Runtime binding per Host-owned Harness connection. */
export interface RuntimeBindingInput {
  artifactRoot?: string;
  harness: import('@hh/harness-adapter').Harness;
  context: RequestContext;
  profile: RuntimeProfile;
  nativeSession: boolean;
  extension: import('@hh/harness-adapter').Extension;
  activeToolNames(
    session?: Pick<import('@hh/contracts').CreateRuntimeSessionInput, 'purpose' | 'sidechatOrigin'>,
  ): Promise<readonly string[]>;
  beginRun?(runId: string, namespace?: 'direct' | 'side' | 'goal'): void;
  bindSession(id: string, bound: boolean): void;
  bindRun(id: string, bound: boolean): void;
  product: Pick<
    RuntimeHostOptions,
    'onSubagentActivity' | 'onSubagentError' | 'computerUseAccess' | 'storage'
  >;
}
export interface RuntimeBinding {
  adapter: RuntimeAdapter;
  idle(): boolean;
  resolveToolOrigin(sessionId: string): import('@hh/contracts').ToolOrigin | null;
  close(): Promise<void>;
}
