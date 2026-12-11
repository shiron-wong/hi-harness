import type {
  AgentDefineProvider,
  OutputChannel,
  JsonValue,
  MessageView,
  PluginCapability,
  PluginHttpRequest,
  PluginHttpResponse,
  PluginManifest,
  PluginPrompt,
  PluginPromptResult,
  PluginPromptTransformResult,
  PluginView,
  RequestContext,
  ChannelAdapter,
  ChannelSyncStatus,
  Event,
  EventReceipt,
  ToolDefinition,
  ChannelPresentation,
  DecisionProvider,
  Page,
  PageQuery,
  ToolInvocation,
  ToolService,
  ChannelDelivery,
  ChannelDeliveryReceipt,
} from '@hh/contracts';
import type { StorageFormatRegistration, StorageService, StoredRecord } from '@hh/storage';

/** Progress event reported during an encapsulated offline storage migration. */
export interface StorageMigrationProgressEvent {
  readonly phase: 'schema' | 'copy' | 'check' | 'verify';
  readonly completed: number;
  readonly total?: number;
  readonly detail?: string;
  /** Monotonic millisecond timestamp (`Math.round(performance.now())`) captured at emit time. */
  readonly atMs?: number;
}

export interface StorageV1ToV2MigrationRequest {
  readonly sourceFilePath: string;
  readonly targetDir: string;
  readonly mode?: 'initialize' | 'replace';
  /** Unique per-run identifier recorded into `v2-meta.json` for crash-recovery verification. */
  readonly migrationRunId?: string;
  /** Stable OS file identity (`dev:ino`) of the source SQLite v1 file recorded into `v2-meta.json`. */
  readonly sourceFileKey?: string;
  /** Explicit legacy ownership scope required only when auto-upgrading pre-v4 v1 databases. */
  readonly legacyScope?: import('@hh/contracts').DataScope;
  /** Explicit legacy workspace ID required only when auto-upgrading pre-v4 v1 databases. */
  readonly legacyWorkspaceId?: string;
  /** Whether anomalous legacy rows (orphan FKs/FTS, invalid scopes) are quarantined (default true). */
  readonly quarantineAnomalies?: boolean;
  /** When true, fail closed on legacy anomalies instead of quarantining them. */
  readonly strictAnomalies?: boolean;
  /** Override minimum free disk headroom in bytes for preflight check (default 512 MiB). */
  readonly minFreeSpaceHeadroomBytes?: number;
  readonly signal?: AbortSignal;
  readonly onProgress?: (progress: StorageMigrationProgressEvent) => void;
}

export interface StorageV2ToV2MigrationRequest {
  readonly sourceDir: string;
  readonly targetDir: string;
  readonly mode?: 'initialize' | 'replace';
  /** Override minimum free disk headroom in bytes for preflight check (default 512 MiB). */
  readonly minFreeSpaceHeadroomBytes?: number;
  readonly signal?: AbortSignal;
  readonly onProgress?: (progress: StorageMigrationProgressEvent) => void;
}

/** Optional encapsulated offline startup migration hooks supplied by a storage plugin. */
export interface StorageOfflineMigratorHooks {
  readonly migrateFromV1?: (options: StorageV1ToV2MigrationRequest) => Promise<unknown>;
  readonly migrateFromV2?: (options: StorageV2ToV2MigrationRequest) => Promise<unknown>;
  readonly cleanupAbandonedStaging?: (
    parentDir: string,
    targetDir?: string,
  ) => Promise<readonly string[]>;
}

/** Installed storage plugin registration, available before Runtime opens its first backend. */
export interface StoragePluginRegistration extends StorageOfflineMigratorHooks {
  readonly manifest: PluginManifest & { kind: 'storage' };
  readonly storageFormat: StorageFormatRegistration;
}

/** Storage plugin export shape for `kind: 'storage'` plugin modules. */
export interface StoragePluginDefinition extends StorageOfflineMigratorHooks {
  readonly manifest: PluginManifest & { kind: 'storage' };
  readonly storageFormat?: StorageFormatRegistration;
  create?():
    | StorageFormatRegistration
    | readonly StorageFormatRegistration[]
    | Promise<StorageFormatRegistration | readonly StorageFormatRegistration[]>;
}

/** Process-level provider plugin, selected before per-Agent extensions are initialized. */
export interface AgentDefineProviderPlugin {
  manifest: PluginManifest & { kind: 'agent-definition' };
  create(
    input: AgentDefineProviderFactoryInput,
  ): AgentDefineProvider | Promise<AgentDefineProvider>;
}
export interface AgentDefineProviderFactoryInput {
  /** Only hh.json agent.config, never the complete file or model credentials. */
  config: Readonly<Record<string, JsonValue>>;
  baseDirectory: string;
}
export interface CreateAgentDefineProviderInput extends AgentDefineProviderFactoryInput {
  providerId: string;
  plugins: readonly AgentDefineProviderPlugin[];
}

export interface PluginStorageRead {
  context: RequestContext;
  collection: string;
  id: string;
  record: StoredRecord<JsonValue> | null;
}
export interface PluginStorageWrite {
  context: RequestContext;
  collection: string;
  id: string;
  expectedRevision: number | null;
  value: JsonValue;
}
export interface StorageInterceptor {
  /** Exact collection names, included in host registration grants. */
  collections: readonly string[];
  afterRead?(input: PluginStorageRead): Promise<JsonValue | null>;
  beforeWrite?(input: PluginStorageWrite): Promise<JsonValue>;
  /** May veto deletion by throwing; runs inside the caller's transaction. */
  beforeDelete?(input: PluginStorageRead): Promise<void>;
}
export interface PluginNotifications {
  message: MessageView;
  conversation: import('@hh/contracts').ConversationChange;
  event: Event;
}
export interface PluginHostContext {
  hooks: {
    /** Receive committed records only. Errors cannot change the original transaction. */
    on<K extends keyof PluginNotifications>(
      topic: K,
      handler: (value: PluginNotifications[K]) => Promise<void> | void,
    ): void;
  };
  resources: {
    /** Run cleanup in reverse registration order even when setup fails. */
    defer(cleanup: () => void | Promise<void>): void;
    interval(callback: () => void | Promise<void>, milliseconds: number): void;
    listen(
      target: EventTarget,
      event: string,
      listener: (event: globalThis.Event) => void | Promise<void>,
    ): void;
  };
  /** Current invocation actor; outside a host invocation, the activation context. Scope stays fixed. */
  readonly request: RequestContext;
  readonly config: Readonly<Record<string, JsonValue>>;
  readonly signal: AbortSignal;
  secrets: {
    read(ref: string): Promise<string | null>;
    write(ref: string, value: string): Promise<void>;
    delete(ref: string): Promise<void>;
  };
  tools: {
    register(
      definition: ToolDefinition,
      handle: (call: ToolInvocation) => Promise<JsonValue>,
      available?: () => Promise<boolean>,
    ): void;
  };
  /** Uses tools:register grant. Channels are scoped to this activation and disappear on disable. */
  outputs: { register(channel: OutputChannel): void };
  events: { get(id: string): Promise<Event | null> };
  ideas: {
    register(
      definition: import('@hh/contracts').IdeaDefinition,
      prepare: (
        context: RequestContext,
        selection: JsonValue,
        signal: AbortSignal,
        locale: import('@hh/contracts').IdeaLocale,
      ) => Promise<import('@hh/contracts').IdeaPreparation>,
    ): void;
  };
  http: {
    /** Literal relative path under /v1/plugins/:id/http. */
    register(route: {
      method: 'GET' | 'POST';
      path: string;
      handle(request: PluginHttpRequest & { signal: AbortSignal }): Promise<PluginHttpResponse>;
    }): void;
  };
  channels: {
    deliver(input: ChannelDelivery): Promise<ChannelDeliveryReceipt>;
    /** Invoke a registered source tool without waiting behind background collection. */
    invokeTool(name: string, input: JsonValue): Promise<JsonValue>;
    request(
      connectionId: string,
      method: 'GET' | 'POST',
      path: string,
      input: Pick<PluginHttpRequest, 'query' | 'body'>,
    ): Promise<PluginHttpResponse>;
  };
  conversations: {
    push(input: { conversationId: string; messageKey: string; text: string }): Promise<MessageView>;
  };
  prompts: {
    transform(
      handler: (prompt: PluginPrompt) => Promise<string | PluginPromptTransformResult>,
    ): void;
  };
  storage: {
    list(query: PageQuery): Promise<Page<Pick<StoredRecord<JsonValue>, 'value' | 'revision'>>>;
    /** Plugin-owned state, automatically scoped to Account/Agent and plugin. */
    get(id: string): Promise<StoredRecord<JsonValue> | null>;
    put(input: {
      id: string;
      expectedRevision: number | null;
      value: JsonValue;
    }): Promise<StoredRecord<JsonValue>>;
    /** Pure transforms inside caller transaction; exceptions roll back. */
    intercept(interceptor: StorageInterceptor): void;
  };
}
export interface PluginLifecycle {
  start?(): Promise<void>;
  stop(): Promise<void>;
}
export interface ChannelPluginContext {
  request: RequestContext;
  signal: AbortSignal;
  /** Safe collection status. Poll reports belong to registered syncGroups; omitted kind is background. */
  reportSyncStatus?(status: ChannelSyncStatus, kind?: 'poll' | 'background'): void;
  config: Readonly<Record<string, JsonValue>>;
  publish(event: Event): Promise<EventReceipt>;
  publishBatch(events: readonly Event[]): Promise<readonly EventReceipt[]>;
  loadCheckpoint(connectionId: string, groupId?: string): Promise<JsonValue | null>;
  saveCheckpoint(
    connectionId: string,
    checkpoint: JsonValue,
    groupId?: string,
    runSignal?: AbortSignal,
  ): Promise<void>;
  deleteCheckpoint?(connectionId: string, groupId?: string, runSignal?: AbortSignal): Promise<void>;
}
/** Shared factory shape; each host supplies only the capabilities belonging to its family. */
export interface PluginDefinition<
  T = PluginLifecycle | void,
  C = T extends ChannelAdapter ? ChannelPluginContext : PluginHostContext,
> {
  manifest: PluginManifest;
  /** Static tool schemas for native catalogs that are fixed when a runtime starts. */
  tools?: readonly ToolDefinition[];
  migrate?: PluginMigration;
  create(context: C): Promise<T>;
}
/** Definitions are available before connecting; execution belongs to the connected adapter. */
export interface ChannelPluginDefinition extends PluginDefinition<ChannelAdapter> {
  /** Static Direct tools keep their names in the model catalog. Defaults to Discovery. */
  toolExposure?: 'direct' | 'discovery';
  presentation?: ChannelPresentation;
}

/** Provider-specific configuration parsing and construction belong to the provider package. */
export interface DecisionProviderPlugin {
  manifest: PluginManifest & { kind: 'decision' };
  desktop?: Omit<import('@hh/contracts').DesktopDecisionContribution, 'providerId'>;
  listModels?(endpoint: string): Promise<string[]>;
  parseConfig(value: unknown): Readonly<Record<string, JsonValue | undefined>>;
  create(config: Readonly<Record<string, JsonValue | undefined>>): DecisionProvider;
}

export type { DesktopDecisionContribution } from '@hh/contracts';
export interface PackageChannel extends ChannelPluginDefinition {
  presentation: ChannelPresentation;
  authorization?: import('./channel-deployment.js').ChannelAuthorization;
}
export type PluginMigration = (
  value: JsonValue,
  from: number,
  to: number,
) => JsonValue | Promise<JsonValue>;
export interface PluginRegistration {
  loadChannel?(): Promise<PackageChannel>;
  migrate?: PluginMigration;
  definition: PluginDefinition;
  /** Host-controlled grants, independent of requested capabilities. */
  grants: readonly PluginCapability[];
  storageCollections?: readonly string[];
  /** File-managed process-wide policy; never saved to the Agent's settings ledger or exposed in views. */
  staticConfiguration?: PluginStaticConfiguration;
  /** Initial defaults only; persisted Agent choices and static policy take precedence. */
  defaults?: PluginStaticConfiguration;
  readAsset?(path: string): Promise<{ bytes: Uint8Array; contentType: string }>;
}

export interface DecisionHttpConfig {
  endpoint: string;
  token?: string | undefined;
  headers?: Readonly<Record<string, string>> | undefined;
  timeoutMs?: number | undefined;
}
export interface PluginStaticConfiguration {
  enabled: boolean;
  config?: Readonly<Record<string, JsonValue>>;
}
export interface PluginHost {
  outputs(context: RequestContext): Promise<OutputChannel[]>;
  tools: ToolService;
  catalog(context?: RequestContext): readonly import('./registry.js').PluginCatalogEntry[];
  install(
    context: RequestContext,
    spec: string,
    allow?: readonly string[],
  ): Promise<import('@hh/contracts').PluginInstallation>;
  update(
    context: RequestContext,
    options: import('@hh/contracts').PluginUpdateOptions,
  ): Promise<import('@hh/contracts').PluginUpdateResult[]>;
  uninstall(
    context: RequestContext,
    target: string,
  ): Promise<import('@hh/contracts').PluginUninstallResult>;
  register(registration: PluginRegistration): void;
  initialize(context: RequestContext): Promise<void>;
  list(context: RequestContext): Promise<readonly PluginView[]>;
  configure(
    context: RequestContext,
    pluginId: string,
    config: Readonly<Record<string, JsonValue>>,
  ): Promise<PluginView>;
  enable(context: RequestContext, pluginId: string): Promise<PluginView>;
  disable(context: RequestContext, pluginId: string): Promise<PluginView>;
  ui(
    context: RequestContext,
    platform: import('@hh/contracts').PluginPlatform,
  ): Promise<import('@hh/contracts').PluginUiSnapshot>;
  asset(
    context: RequestContext,
    pluginId: string,
    version: string,
    activationId: string,
    path: string,
  ): Promise<{ bytes: Uint8Array; contentType: string }>;
  startIdea(
    context: RequestContext,
    pluginId: string,
    ideaId: string,
    input: unknown,
  ): Promise<import('@hh/contracts').IdeaStartResult>;
  ideaStatus(
    context: RequestContext,
    pluginId: string,
    ideaId: string,
    input: unknown,
  ): Promise<import('@hh/contracts').IdeaStatus[]>;
  handleHttp(
    context: RequestContext,
    pluginId: string,
    method: string,
    path: string,
    input: Pick<PluginHttpRequest, 'query' | 'body'>,
  ): Promise<PluginHttpResponse>;
  transformPrompt(context: RequestContext, prompt: PluginPrompt): Promise<PluginPromptResult>;
  wrapStorage(storage: StorageService): StorageService;
  close(): Promise<void>;
}

/** Account-authenticated model access. Distribution supplies trusted providers; no client credentials. */
export interface AccountModelProvider {
  /** Optional protocol for tool-free host inference, independent of native Harness support. */
  inferenceProtocol?: import('@hh/contracts').RuntimeModelProtocol;
  /** Explicitly integrated Harness/protocol pairs, supplied by the distribution plugin. */
  runtimes: Partial<
    Record<
      import('@hh/contracts').RuntimeKind,
      readonly import('@hh/contracts').RuntimeModelProtocol[]
    >
  >;
  id: string;
  name: string;
  models(
    context: RequestContext,
    protocol?: import('@hh/contracts').RuntimeModelProtocol,
  ): Promise<readonly import('@hh/contracts').RuntimeModel[]>;
  forward(
    context: RequestContext,
    input: {
      model: string;
      protocol: import('@hh/contracts').RuntimeModelProtocol;
      conversationId: string;
      runId: string;
      /** Trusted host purpose for upstream observation; never used to grant access. */
      namespace?: string;
      body: Record<string, unknown>;
      /** Report the final request body at the provider's outbound boundary. Headers stay private. */
      onModelRequest?(body: Record<string, unknown>): void;
      /** Observe the provider response before translation, preserving the original stream. */
      onModelResponse?(response: Response, protocol: 'openai' | 'responses' | 'google'): Response;
      signal: AbortSignal;
    },
  ): Promise<Response>;
}
