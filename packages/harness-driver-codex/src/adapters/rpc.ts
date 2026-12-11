import {
  spawn,
  type ChildProcessWithoutNullStreams,
  type SpawnOptionsWithoutStdio,
} from 'node:child_process';
import { createInterface } from 'node:readline';
import { UserInputDeniedError } from '@hh/harness-adapter/driver';
import type { CodexStartupEvent } from '@hh/harness-driver-codex/contract';
type Message = {
  id?: number | string;
  method?: string;
  params?: Record<string, unknown>;
  result?: unknown;
  error?: unknown;
};
export class NativeRpcError extends Error {
  constructor(
    readonly code: number | undefined,
    readonly reason?: 'active_writer' | 'thread_not_found',
  ) {
    super('Native RPC rejected request');
  }
}
export class NativeRpcDeadlineError extends Error {
  constructor() {
    super('Native RPC deadline; outcome may be unknown');
  }
}
export class Rpc {
  private readonly child: ChildProcessWithoutNullStreams;
  private readonly pending = new Map<
    number,
    {
      resolve: (value: unknown) => void;
      reject: (error: Error) => void;
      timer: ReturnType<typeof setTimeout>;
      threadId: string | undefined;
      method: string;
    }
  >();
  private readonly listeners = new Set<(message: Message) => void>();
  private readonly exits = new Set<() => void>();
  private sequence = 0;
  private stopped = false;
  private disposing?: Promise<void>;
  private stdoutBytes = 0;
  private stderrBytes = 0;
  constructor(
    command: string,
    args: string[],
    options: SpawnOptionsWithoutStdio,
    private readonly incoming: (message: Message) => Promise<unknown>,
    private readonly onStartup?: (event: CodexStartupEvent) => void,
  ) {
    this.child = spawn(command, args, { ...options, stdio: 'pipe' });
    // Native stderr may contain credentials or prompts; drain, do not expose it.
    if (onStartup) {
      this.child.stdout.on('data', (chunk: Buffer) => {
        this.stdoutBytes += chunk.length;
      });
      this.child.stderr.on('data', (chunk: Buffer) => {
        this.stderrBytes += chunk.length;
      });
      this.child.once('spawn', () => this.startup('process_spawned'));
    } else this.child.stderr.resume();
    const lines = createInterface({ input: this.child.stdout });
    lines.on('line', (line) => {
      if (this.stopped) return;
      let message: Message;
      try {
        const parsed: unknown = JSON.parse(line);
        if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed))
          throw new Error('Invalid RPC frame');
        message = parsed as Message;
      } catch {
        this.fail('原生进程返回了非法 RPC 数据', 'invalid_frame');
        this.child.kill('SIGTERM');
        return;
      }
      if (message.method && message.id !== undefined) {
        const id = message.id;
        void this.incoming(message)
          .then(
            (result) => this.send({ id, result }),
            (error: unknown) =>
              this.send({
                id,
                error: {
                  code: -32601,
                  message:
                    error instanceof UserInputDeniedError
                      ? error.message
                      : 'Unsupported or rejected request',
                },
              }),
          )
          .catch(() => {});
      } else if (message.id !== undefined) {
        const request = this.pending.get(Number(message.id));
        if (!request) return;
        this.pending.delete(Number(message.id));
        clearTimeout(request.timer);
        if (message.error) {
          const error = message.error as { code?: unknown; message?: unknown };
          const writerConflict =
            request.threadId &&
            error.code === -32600 &&
            error.message === `thread ${request.threadId} already has an active writer`;
          const threadNotFound =
            !writerConflict &&
            request.method === 'thread/read' &&
            error.code === -32600 &&
            typeof error.message === 'string' &&
            /^(thread not loaded|no rollout found|invalid thread id|thread not found)\b/i.test(
              error.message,
            );
          request.reject(
            writerConflict && request.method === 'thread/resume'
              ? new Error('runtime_session_busy')
              : new NativeRpcError(
                  typeof error.code === 'number' ? error.code : undefined,
                  writerConflict
                    ? 'active_writer'
                    : threadNotFound
                      ? 'thread_not_found'
                      : undefined,
                ),
          );
        } else request.resolve(message.result);
      } else for (const listener of this.listeners) listener(message);
    });
    this.child.on('error', (error: NodeJS.ErrnoException) =>
      this.fail(`原生进程错误；code=${error.code ?? '未提供'}`, 'spawn_error'),
    );
    this.child.on('exit', (code, signal) => {
      this.startup('process_exited', { exitCode: code, signal });
      lines.close();
      this.fail(`原生进程退出；exitCode=${code ?? '无'}; signal=${signal ?? '无'}`, 'process_exit');
    });
    this.child.stdin.on('error', (error: NodeJS.ErrnoException) =>
      this.fail(`原生进程输入管道错误；code=${error.code ?? '未提供'}`, 'stdin_error'),
    );
  }
  startup(phase: CodexStartupEvent['phase'], fields?: Omit<CodexStartupEvent, 'phase'>): void {
    this.onStartup?.({
      phase,
      ...(this.child.pid !== undefined ? { pid: this.child.pid } : {}),
      stdoutBytes: this.stdoutBytes,
      stderrBytes: this.stderrBytes,
      ...fields,
    });
  }
  private fail(reason: string, outcome: NonNullable<CodexStartupEvent['outcome']>): void {
    if (this.stopped) return;
    this.stopped = true;
    this.startup('transport_closed', { outcome });
    for (const request of this.pending.values()) {
      clearTimeout(request.timer);
      // 只附带协议定位和生命周期信息，不暴露命令参数、RPC 正文或原生 stderr。
      request.reject(
        new Error(
          `Native RPC disconnected; outcome may be unknown\n断开原因：${reason}\n` +
            `rpcMethod=${request.method}; pid=${this.child.pid ?? '未提供'}; threadId=${request.threadId ?? '未提供'}`,
        ),
      );
    }
    this.pending.clear();
    for (const listener of this.exits) listener();
  }
  private send(message: Message): void {
    if (this.stopped) throw new Error('Native RPC disconnected');
    const frame = JSON.stringify({ ...message, jsonrpc: '2.0' }) + '\n';
    if (this.onStartup && message.method === 'initialize') {
      this.child.stdin.write(frame, (error) => {
        if (!error) this.startup('initialize_written');
      });
    } else this.child.stdin.write(frame);
  }
  notify(method: string): void {
    this.send({ method });
  }
  request<T>(method: string, params: Record<string, unknown>, timeoutMs = 30000): Promise<T> {
    if (this.stopped) return Promise.reject(new Error('Native RPC disconnected'));
    return new Promise<T>((resolve, reject) => {
      const id = ++this.sequence;
      const timer = setTimeout(() => {
        this.pending.delete(id);
        reject(new NativeRpcDeadlineError());
      }, timeoutMs);
      this.pending.set(id, {
        resolve: (value) => resolve(value as T),
        reject,
        timer,
        method,
        threadId: typeof params.threadId === 'string' ? params.threadId : undefined,
      });
      try {
        this.send({ id, method, params });
      } catch (error) {
        clearTimeout(timer);
        this.pending.delete(id);
        reject(error);
      }
    });
  }
  listen(listener: (message: Message) => void): () => void {
    this.listeners.add(listener);
    return () => {
      this.listeners.delete(listener);
    };
  }
  onExit(listener: () => void): () => void {
    this.exits.add(listener);
    return () => {
      this.exits.delete(listener);
    };
  }
  get pid(): number | undefined {
    return this.stopped ? undefined : this.child.pid;
  }
  get processExited(): boolean {
    return this.child.exitCode !== null || this.child.signalCode !== null;
  }
  get closed(): boolean {
    return this.stopped;
  }
  dispose(): Promise<void> {
    return (this.disposing ??= this.disposeChild());
  }
  private async disposeChild(): Promise<void> {
    if (!this.child.pid || this.child.exitCode !== null || this.child.signalCode) return;
    this.fail('宿主主动释放连接', 'host_close');
    if (process.platform === 'win32') this.child.stdin.end();
    else this.child.kill('SIGTERM');
    await new Promise<void>((resolve) => {
      const force = setTimeout(() => {
        this.child.kill('SIGKILL');
      }, 2000);
      const done = () => {
        clearTimeout(force);
        resolve();
      };
      this.child.once('exit', done);
      if (this.child.exitCode !== null || this.child.signalCode) {
        this.child.off('exit', done);
        done();
      }
    });
  }
}
