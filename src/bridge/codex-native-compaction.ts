import * as childProcess from 'child_process';
import * as readline from 'readline';
import { HostSuspensionGuard, monotonicNowMs } from './host-suspension';
import { TokenUsageComponent } from './types';
import { getProcessBirthId, getProcessBirthIdAsync } from './platform';
import { requestWindowsJobStop, startWindowsJob, windowsJobOf } from './windows-job';
import { windowsJobProcessScope, type ProcessScopeRef } from './process-scope';
import type { WindowsJobScopeIdentity } from './windows-job';
import { randomUUID } from 'crypto';

export interface CodexCompactionRequest {
  executable: string;
  sessionId: string;
  cwd: string;
  model: string;
  expectedProviderId?: string;
  operationId: string;
  role: 'developer' | 'reviewer';
  timeoutMs?: number;
  cancelled?: () => boolean;
  jobDirectory?: string;
  scopeIdentity?: Omit<WindowsJobScopeIdentity, 'launchId'>;
  onProcessScopeReserved?: (scope: ProcessScopeRef) => void | Promise<void>;
  onChildPid?: (pid: number | undefined, birthId?: string, child?: childProcess.ChildProcess) => void | Promise<void>;
  onSpawnNotStarted?: () => void | Promise<void>;
  onUsage?: (usage: TokenUsageComponent | undefined) => void | Promise<void>;
}

export const MAX_NATIVE_COMPACTION_ACTIVE_MS = 120_000;
export const MAX_NATIVE_RECOVERY_PROBE_ACTIVE_MS = 30_000;

export interface CodexCompactionResult {
  threadId: string;
  nativeTurnId: string;
  model: string;
  provider: string;
  processExitCode: number;
  usage?: TokenUsageComponent;
}

async function spawnAppServer(request: CodexCompactionRequest, stderr: 'ignore' | 'pipe'): Promise<childProcess.ChildProcess> {
  const args = ['app-server', '--listen', 'stdio://', '-c', 'mcp_servers={}', '-c', 'hooks={}'];
  const options: childProcess.SpawnOptions = {
    cwd: request.cwd, windowsHide: true, stdio: ['pipe', 'pipe', stderr], env: { ...process.env },
  };
  if (process.platform === 'win32' && request.jobDirectory) {
    if (!request.scopeIdentity || !request.onProcessScopeReserved) {
      throw new Error('Windows native maintenance requires a durable v2 process-scope reservation callback.');
    }
    const scope = windowsJobProcessScope.reserve(request.jobDirectory, { ...request.scopeIdentity, launchId: randomUUID() });
    let notStartedReceipt = false;
    let spawnAttempted = false;
    const settleNotStarted = async () => {
      if (!windowsJobProcessScope.recordNotStarted(scope, true)) {
        throw new Error('Could not publish durable evidence that the Windows native process never started.');
      }
      notStartedReceipt = true;
      await request.onSpawnNotStarted?.();
    };
    try {
      await request.onProcessScopeReserved(scope);
      if (request.cancelled?.()) {
        await settleNotStarted();
        throw new Error('Native maintenance cancelled before the scoped process was started.');
      }
      const ownerBirthId = getProcessBirthId(process.pid);
      if (!ownerBirthId) {
        await settleNotStarted();
        throw new Error('Controller process identity is unavailable; native process was not started.');
      }
      // Once spawnBlocked is invoked, a synchronous launch error does not prove
      // that no helper escaped. Keep the reservation unresolved for recovery.
      spawnAttempted = true;
      return windowsJobProcessScope.spawnBlocked(scope, request.executable, args, options,
        request.jobDirectory, ownerBirthId);
    } catch (error: any) {
      if (notStartedReceipt) throw error;
      if (!spawnAttempted) {
        try { await settleNotStarted(); }
        catch (settleError: any) {
          throw new Error(`${String(error?.message || error)}; could not settle proven no-start: ${String(settleError?.message || settleError)}`);
        }
      } else {
        throw new Error(`${String(error?.message || error)}; scoped process launch was attempted and its outcome remains unconfirmed.`);
      }
      throw error;
    }
  }
  return childProcess.spawn(request.executable, args, options);
}

function stopAppServer(child: childProcess.ChildProcess): void {
  const job = windowsJobOf(child);
  if (job) requestWindowsJobStop(job);
  else child.kill();
}

interface RpcMessage { id?: number | string; method?: string; result?: any; error?: { code?: number; message?: string }; params?: any; }

/** A private stdio app-server client. It never starts a model-authored turn. */
export class CodexNativeCompaction {
  /** Read-only same-ID recovery check; this never submits a turn or compaction request. */
  public async probeResume(request: CodexCompactionRequest): Promise<boolean> {
    const timeoutMs = Math.min(request.timeoutMs ?? MAX_NATIVE_RECOVERY_PROBE_ACTIVE_MS, MAX_NATIVE_RECOVERY_PROBE_ACTIVE_MS);
    const startedAt = monotonicNowMs();
    const guard = new HostSuspensionGuard(); guard.start();
    const remaining = () => {
      guard.sync(); const now = monotonicNowMs();
      return timeoutMs - (now - startedAt - guard.suspendedWithin(startedAt, now));
    };
    let child: childProcess.ChildProcess;
    try {
      child = await spawnAppServer(request, 'ignore');
      if (!child.stdin || !child.stdout) throw new Error('Codex recovery probe stdio is unavailable.');
    } catch (error) {
      guard.stop();
      throw error;
    }
    const reader = readline.createInterface({ input: child.stdout });
    const waiters = new Map<string, { resolve: (value: RpcMessage) => void; reject: (error: Error) => void }>();
    let id = 0; let processError: Error | undefined; let exited = false;
    reader.on('line', (line) => {
      if (Buffer.byteLength(line, 'utf8') > 1 << 20) { processError = new Error('Codex recovery probe line exceeded 1 MiB.'); try { stopAppServer(child); } catch {} return; }
      let message: RpcMessage; try { message = JSON.parse(line); } catch { return; }
      if (message.id !== undefined) {
        const waiter = waiters.get(String(message.id));
        if (waiter) { waiters.delete(String(message.id)); waiter.resolve(message); }
        else if (message.method) child.stdin?.write(`${JSON.stringify({ jsonrpc: '2.0', id: message.id, error: { code: -32000, message: 'Read-only recovery probe rejects server requests.' } })}\n`);
      }
    });
    child.on('error', (error) => { processError = error; for (const waiter of waiters.values()) waiter.reject(error); waiters.clear(); });
    child.on('exit', (code) => { exited = true; const error = processError || new Error(`Codex recovery probe exited (${code ?? -1}).`); for (const waiter of waiters.values()) waiter.reject(error); waiters.clear(); });
    const rpc = async (method: string, params: unknown): Promise<RpcMessage> => {
      const requestId = ++id; child.stdin!.write(`${JSON.stringify({ jsonrpc: '2.0', id: requestId, method, params })}\n`);
      while (remaining() > 0) {
        if (request.cancelled?.()) throw new Error('Codex recovery probe cancelled.');
        if (processError) throw processError;
        const response = await new Promise<RpcMessage | undefined>((resolve, reject) => {
          const timer = setTimeout(() => resolve(undefined), 75);
          waiters.set(String(requestId), { resolve: (value) => { clearTimeout(timer); resolve(value); }, reject });
        });
        if (response) { if (response.error) throw new Error(response.error.message || `${method} failed.`); return response; }
      }
      throw new Error('Codex same-session recovery probe timed out.');
    };
    const close = async (): Promise<void> => {
      reader.close(); child.stdin?.end();
      const closeStartedAt = monotonicNowMs();
      while (!exited && remaining() > timeoutMs - 2_000) await new Promise((resolve) => setTimeout(resolve, 25));
      if (!exited) { try { stopAppServer(child); } catch {} }
      while (!exited && remaining() > timeoutMs - 7_000 && monotonicNowMs() - closeStartedAt < 7_000) await new Promise((resolve) => setTimeout(resolve, 25));
      if (!exited) throw new Error('Codex recovery probe process exit could not be confirmed.');
      await request.onChildPid?.(undefined);
    };
    try {
      const birthId = child.pid ? await getProcessBirthIdAsync(child.pid!) : undefined;
      await request.onChildPid?.(child.pid, birthId, child);
      startWindowsJob(child);
      await rpc('initialize', { clientInfo: { name: 'agent-mesh-bridge', title: 'Agent Mesh Bridge', version: '1.0.0' }, capabilities: null });
      child.stdin.write(`${JSON.stringify({ jsonrpc: '2.0', method: 'initialized', params: {} })}\n`);
      const response = await rpc('thread/resume', { threadId: request.sessionId, cwd: request.cwd, model: request.model, approvalPolicy: 'never', sandbox: 'read-only', excludeTurns: true, config: { mcp_servers: {}, hooks: {} } });
      const thread = response.result?.thread;
      const healthy = thread?.id === request.sessionId && thread?.cwd === request.cwd && thread?.model === request.model && thread?.status?.type === 'idle';
      await close();
      if (child.exitCode !== 0) throw new Error(`Codex recovery probe exited ${child.exitCode ?? -1}.`);
      return !!healthy;
    } catch (error) {
      try { stopAppServer(child); } catch {}
      try { await close(); } catch (closeError: any) { throw new Error(`${String((error as any)?.message || error)}; ${closeError?.message || closeError}`); }
      throw error;
    } finally { guard.stop(); }
  }

  public async compact(request: CodexCompactionRequest): Promise<CodexCompactionResult> {
    const threadId = request.sessionId.trim();
    if (!/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i.test(threadId)) {
      throw new Error('Codex compaction requires a canonical thread UUID.');
    }
    if (!request.cwd || !request.model) throw new Error('Codex compaction requires the existing worktree and resolved model.');
    const timeoutMs = Math.min(request.timeoutMs ?? MAX_NATIVE_COMPACTION_ACTIVE_MS, MAX_NATIVE_COMPACTION_ACTIVE_MS);
    const guard = new HostSuspensionGuard();
    guard.start();
    const startedAt = monotonicNowMs();
    const remainingMs = () => {
      guard.sync();
      const now = monotonicNowMs();
      return timeoutMs - (now - startedAt - guard.suspendedWithin(startedAt, now));
    };
    let child: childProcess.ChildProcess;
    try {
      child = await spawnAppServer(request, 'pipe');
      if (!child.pid) {
        await request.onSpawnNotStarted?.();
        throw new Error('Codex app-server did not start; no native child PID was created.');
      }
      if (!child.stdin || !child.stdout) throw new Error('Codex app-server stdio is unavailable.');
    } catch (error) {
      guard.stop();
      throw error;
    }
    let activeChildPid: number | undefined = child.pid;
    let compactSettled = false;
    const reportPid = async (pid: number | undefined, birthId?: string) => { activeChildPid = pid; await request.onChildPid?.(pid, birthId, pid ? child : undefined); };
    const reportMainExit = () => { if (compactSettled && activeChildPid === child.pid) void reportPid(undefined); };
    child.once('exit', reportMainExit);
    let nextId = 0;
    const notifications: RpcMessage[] = [];
    let protocolError: Error | undefined;
    const waiters = new Map<string, { resolve: (message: RpcMessage) => void; reject: (error: Error) => void }>();
    const lineReader = readline.createInterface({ input: child.stdout });
    const rejectServerRequests = (message: RpcMessage): void => {
      if (message.id === undefined || !message.method) return;
      child.stdin?.write(`${JSON.stringify({ jsonrpc: '2.0', id: message.id, error: { code: -32000, message: 'Native compaction does not accept approvals or tool requests.' } })}\n`);
      stopAppServer(child);
    };
    lineReader.on('line', (line) => {
      if (Buffer.byteLength(line, 'utf8') > 1 << 20) {
        protocolError = new Error('Codex app-server emitted a line larger than 1 MiB.');
        try { stopAppServer(child); } catch {}
        return;
      }
      let message: RpcMessage;
      try { message = JSON.parse(line); } catch { return; }
      if (message.id !== undefined && waiters.has(String(message.id))) {
        const waiter = waiters.get(String(message.id))!;
        waiters.delete(String(message.id));
        waiter.resolve(message);
      } else if (message.method && message.id === undefined) {
        if (message.params?.threadId === threadId && ['item/completed', 'turn/completed', 'thread/tokenUsage/updated'].includes(message.method)) {
          notifications.push(message);
          if (notifications.length > 2048) notifications.shift();
        }
      } else {
        rejectServerRequests(message);
      }
    });
    child.stderr?.on('data', () => {});
    child.on('error', (error) => { protocolError = error; for (const waiter of waiters.values()) waiter.reject(error); waiters.clear(); });
    child.on('exit', (code) => {
      const error = protocolError || new Error(`Codex app-server exited before completing the request (code ${code ?? -1}).`);
      for (const waiter of waiters.values()) waiter.reject(error);
      waiters.clear();
    });
    const rpc = async (method: string, params: unknown): Promise<RpcMessage> => {
      if (request.cancelled?.()) throw new Error('Native compaction cancelled.');
      const id = ++nextId;
      child.stdin!.write(`${JSON.stringify({ jsonrpc: '2.0', id, method, params })}\n`);
      while (remainingMs() > 0) {
        if (request.cancelled?.()) throw new Error('Native compaction cancelled.');
        if (protocolError) throw protocolError;
        const response = await new Promise<RpcMessage | undefined>((resolve, reject) => {
          const timer = setTimeout(() => resolve(undefined), 100);
          waiters.set(String(id), { resolve: (message) => { clearTimeout(timer); resolve(message); }, reject });
        });
        if (!response) continue;
        if (response.error) throw new Error(response.error.message || `${method} failed (${response.error.code ?? 'unknown'}).`);
        return response;
      }
      throw new Error(`${method} exceeded the ${timeoutMs} ms total active maintenance budget.`);
    };
    const waitForTurn = async (from: number): Promise<any> => {
      while (remainingMs() > 0) {
        if (request.cancelled?.()) throw new Error('Native compaction cancelled.');
        if (protocolError) throw protocolError;
        const completed = notifications.slice(from).find((message) => message.method === 'turn/completed' && message.params?.threadId === threadId);
        if (completed) return completed.params.turn;
        await new Promise((resolve) => setTimeout(resolve, 100));
      }
      throw new Error('Codex did not complete the compaction turn within the total active maintenance budget.');
    };
    const close = async (): Promise<number> => {
      lineReader.close();
      if (child.exitCode !== null) return child.exitCode ?? -1;
      child.stdin?.end();
      let killedAt: number | undefined;
      const closeDeadline = monotonicNowMs() + Math.max(0, Math.min(remainingMs(), 5_000));
      while (child.exitCode === null) {
        guard.sync();
        const now = monotonicNowMs();
        if (request.cancelled?.() || remainingMs() <= 0 || monotonicNowMs() >= closeDeadline) {
          if (killedAt === undefined) { killedAt = now - guard.suspendedWithin(startedAt, now); try { stopAppServer(child); } catch {} }
        }
        if (killedAt !== undefined && now - guard.suspendedWithin(startedAt, now) - killedAt >= 5_000) throw new Error('Could not confirm Codex app-server process exit after termination.');
        await new Promise((resolve) => setTimeout(resolve, 50));
      }
      return child.exitCode ?? -1;
    };

    try {
      const birthId = child.pid ? await getProcessBirthIdAsync(child.pid) : undefined;
      await reportPid(child.pid, birthId);
      startWindowsJob(child);
      await rpc('initialize', { clientInfo: { name: 'agent-mesh-bridge', title: 'Agent Mesh Bridge', version: '1.0.0' }, capabilities: null });
      child.stdin.write(`${JSON.stringify({ jsonrpc: '2.0', method: 'initialized', params: {} })}\n`);
      const resumed = await rpc('thread/resume', {
        threadId, cwd: request.cwd, model: request.model, approvalPolicy: 'never', sandbox: 'read-only', excludeTurns: true,
        config: { mcp_servers: {}, hooks: {} },
      });
      const thread = resumed.result?.thread;
      if (!thread || thread.id !== threadId || thread.cwd !== request.cwd || thread.model !== request.model) {
        throw new Error('Codex did not resume the same thread, worktree, and requested model.');
      }
      if (request.expectedProviderId && thread.modelProvider !== request.expectedProviderId) {
        throw new Error(`Codex resumed provider ${thread.modelProvider || 'unknown'}, which does not match certified provider ${request.expectedProviderId}.`);
      }
      if (thread.status?.type !== 'idle') {
        throw new Error(`Codex thread is not confirmed idle (${thread.status?.type || 'unknown'}).`);
      }
      const before = notifications.length;
      await rpc('thread/compact/start', { threadId });
      const turn = await waitForTurn(before);
      if (turn?.status !== 'completed' || !turn.id) throw new Error(`Codex compaction turn ended with status ${turn?.status || 'unknown'}.`);
      const item = notifications.slice(before).find((message) =>
        message.method === 'item/completed' && message.params?.threadId === threadId &&
        message.params?.turnId === turn.id && message.params?.item?.type === 'contextCompaction');
      if (!item) throw new Error('Codex compaction turn completed without its matching contextCompaction item.');
      const usageEvent = notifications.slice(before).find((message) =>
        message.method === 'thread/tokenUsage/updated' && message.params?.threadId === threadId &&
        message.params?.turnId === turn.id && message.params?.tokenUsage?.last);
      const usage = usageEvent ? codexCompactionUsage(usageEvent.params.tokenUsage.last, request) : undefined;
      // Usage is a protected ledger write. Await it before closing the app
      // server or acknowledging its process exit so its CAS cannot race the
      // maintenance terminal transition.
      await request.onUsage?.(usage);
      const exitCode = await close();
      if (exitCode !== 0) throw new Error(`Codex app-server exited ${exitCode} after reporting compaction completion.`);
      // Release the completed compaction process before the read-only verifier
      // reserves and binds its own process scope under the same maintenance run.
      if (activeChildPid === child.pid) await reportPid(undefined);
      await this.verifyPersisted({ ...request, onChildPid: reportPid }, turn.id, thread.modelProvider, remainingMs, guard);
      return { threadId, nativeTurnId: turn.id, model: thread.model, provider: thread.modelProvider, processExitCode: exitCode, usage };
    } catch (error) {
      try { stopAppServer(child); } catch {}
      try {
        await close();
        await request.onChildPid?.(undefined);
      } catch (closeError: any) {
        throw new Error(`${String((error as any)?.message || error)}; ${closeError?.message || closeError}`);
      }
      throw error;
    } finally {
      compactSettled = true;
      reportMainExit();
      guard.stop();
    }
  }

  private async verifyPersisted(
    request: CodexCompactionRequest,
    turnId: string,
    provider: string,
    remainingMs: () => number,
    guard: HostSuspensionGuard,
  ): Promise<void> {
    const verifierStartedAt = monotonicNowMs();
    const verifierActiveNow = () => {
      guard.sync();
      const now = monotonicNowMs();
      return now - guard.suspendedWithin(verifierStartedAt, now);
    };
    const child = await spawnAppServer(request, 'ignore');
    if (!child.stdin || !child.stdout) throw new Error('Codex persistence verifier stdio is unavailable.');
    let verifierSettled = false;
    const reportVerifierExit = () => { if (verifierSettled) void request.onChildPid?.(undefined); };
    child.once('exit', reportVerifierExit);
    const birthId = child.pid ? await getProcessBirthIdAsync(child.pid) : undefined;
    try {
      await request.onChildPid?.(child.pid, birthId, child);
      startWindowsJob(child);
    } catch (error) {
      stopAppServer(child);
      throw error;
    }
    const reader = readline.createInterface({ input: child.stdout });
    const waiters = new Map<string, { resolve: (value: RpcMessage) => void; reject: (error: Error) => void }>();
    let id = 0;
    let processError: Error | undefined;
    let exited = false;
    reader.on('line', (line) => {
      if (Buffer.byteLength(line, 'utf8') > 1 << 20) { processError = new Error('Codex persistence verifier line exceeded 1 MiB.'); try { stopAppServer(child); } catch {}; return; }
      let message: RpcMessage;
      try { message = JSON.parse(line); } catch { return; }
      if (message.id !== undefined) {
        const waiter = waiters.get(String(message.id));
        if (waiter) { waiters.delete(String(message.id)); waiter.resolve(message); }
      }
    });
    child.on('error', (error) => { processError = error; for (const waiter of waiters.values()) waiter.reject(error); waiters.clear(); });
    child.on('exit', (code) => {
      const error = processError || new Error(`Codex persistence verifier exited before completion (code ${code ?? -1}).`);
      for (const waiter of waiters.values()) waiter.reject(error);
      waiters.clear();
    });
    const rpc = async (method: string, params: unknown): Promise<RpcMessage> => {
      const requestId = ++id;
      waiters.set(String(requestId), { resolve: () => {}, reject: () => {} });
      child.stdin!.write(`${JSON.stringify({ jsonrpc: '2.0', id: requestId, method, params })}\n`);
      while (remainingMs() > 0) {
        if (request.cancelled?.()) throw new Error('Codex persistence check cancelled.');
        if (processError) throw processError;
        const response = await new Promise<RpcMessage | undefined>((resolve, reject) => {
          const timer = setTimeout(() => resolve(undefined), 100);
          waiters.set(String(requestId), { resolve: (message) => { clearTimeout(timer); resolve(message); }, reject });
        });
        if (response) return response;
      }
      throw new Error(`Codex persistence check exceeded the total active maintenance budget at ${method}.`);
    };
    const close = async () => {
      reader.close();
      if (child.exitCode !== null) { exited = true; return; }
      child.stdin?.end();
      let killedAt: number | undefined;
      const closeDeadline = verifierActiveNow() + Math.max(0, Math.min(remainingMs(), 5_000));
      while (child.exitCode === null) {
        const activeNow = verifierActiveNow();
        if (request.cancelled?.() || remainingMs() <= 0 || activeNow >= closeDeadline) {
          if (killedAt === undefined) { killedAt = activeNow; try { stopAppServer(child); } catch {} }
        }
        if (killedAt !== undefined && activeNow - killedAt >= 5_000) throw new Error('Could not confirm Codex persistence verifier process exit.');
        await new Promise((resolve) => setTimeout(resolve, 50));
      }
      exited = true;
    };
    try {
      await rpc('initialize', { clientInfo: { name: 'agent-mesh-bridge', title: 'Agent Mesh Bridge', version: '1.0.0' }, capabilities: null });
      child.stdin.write(`${JSON.stringify({ jsonrpc: '2.0', method: 'initialized', params: {} })}\n`);
      const response = await rpc('thread/resume', {
        threadId: request.sessionId.trim(), cwd: request.cwd, model: request.model,
        approvalPolicy: 'never', sandbox: 'read-only', excludeTurns: false,
        config: { mcp_servers: {}, hooks: {} },
      });
      if (response.error) throw new Error(response.error.message || 'Codex could not reload the compacted session.');
      const thread = response.result?.thread;
      const persisted = thread?.turns?.some((turn: any) => turn.id === turnId &&
        turn.status === 'completed' && turn.items?.some((item: any) => item.type === 'contextCompaction'));
      if (thread?.id !== request.sessionId.trim() || thread?.cwd !== request.cwd ||
          thread?.model !== request.model || thread?.modelProvider !== provider || !persisted) {
        throw new Error('Codex did not reload the same model, provider, worktree, and completed compaction item.');
      }
      await close();
      if (child.exitCode !== 0) throw new Error(`Codex persistence verifier exited ${child.exitCode ?? -1}.`);
    } catch (error) {
      try { stopAppServer(child); } catch {}
      if (!exited) await close();
      throw error;
    } finally {
      verifierSettled = true;
      if (exited || child.exitCode !== null) await request.onChildPid?.(undefined);
    }
  }
}

function codexCompactionUsage(value: any, request: CodexCompactionRequest): TokenUsageComponent | undefined {
  const input = value?.inputTokens;
  const cached = value?.cachedInputTokens;
  const cacheWrite = value?.cacheWriteInputTokens;
  const output = value?.outputTokens;
  if (![input, cached, cacheWrite, output].every((counter) => Number.isFinite(counter) && counter >= 0) ||
      cached + cacheWrite > input || input + output === 0) return undefined;
  return {
    id: request.operationId, kind: 'native_compaction', role: request.role, agent: 'codex', model: request.model,
    uncachedInputTokens: input - cached - cacheWrite,
    cacheReadTokens: cached,
    cacheWriteTokens: cacheWrite,
    outputTokens: output,
    reasoningTokens: Number.isFinite(value?.reasoningOutputTokens) ? value.reasoningOutputTokens : undefined,
    nativeTotalTokens: Number.isFinite(value?.totalTokens) ? value.totalTokens : undefined,
    source: 'native_reported', available: true,
  };
}
