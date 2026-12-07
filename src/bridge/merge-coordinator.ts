import {
  bindWindowsMergeJob, finishWindowsMergeJob, openWindowsMergeJob, reserveWindowsProcessScope,
  spawnWindowsJob, spawnWindowsMergeJob, startWindowsJob, startWindowsMergeJob, stopWindowsJob,
  waitWindowsProcessScopeBound, windowsJobFinished, windowsJobOf, type WindowsJobBinding,
} from './windows-job';
import { taskArtifactBase } from './round-log';
import { requireDeliveryTarget } from './types';
import { assertDedicatedTask } from './types';
import * as crypto from 'crypto';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { spawn, spawnSync } from 'child_process';
import { TaskStore } from './task-store';
import { DelegationThread, isMergeReview } from './types';
import { gitOutput, gitExecutable } from './git-worktree';
import { TaskExecutionRegistry } from './task-execution-registry';
import { getProcessBirthId, killProcessTree, sampleWindowsDescendantIdentities } from './platform';
import { REPOSITORY_REQUEST, type RepositoryMutationLock } from './windows-merge-repository';
import { taskValidationDir } from './round-log';
import { resolveNodeCommand } from './deepseek-harness';
import { createMergeLog, noteMergeFailure } from './merge-recovery';
import { writeMergeTransaction } from './merge-transaction-journal';

const sleep = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));
const CHILD_ACK_TIMEOUT_MS = 10_000;

function childHasExited(child: ReturnType<typeof spawn>): boolean {
  // On Windows the open process handle prevents PID reuse until libuv
  // closes it and reports exit in the same event-loop callback.
  return child.exitCode !== null || child.signalCode !== null;
}

export { buildPosixLockHelperCommand, MeshFileLock } from './mesh-file-lock';
import { MeshFileLock, MeshLockHelperEvidence, meshMergeLockPath, meshRepositoryMergeLockPath, meshTargetMergeLockPath, resolveGitMergeLockIdentity, verifyGitMergeTargetRef } from './mesh-file-lock';
import { mergeLockProtocolStatus } from './merge-lock-protocol';

type MergeWorktree = NonNullable<DelegationThread['worktree']>;
type MergeFailurePhase = 'conflict' | 'validation_failed';

export interface MergeFailureReview {
  phase: MergeFailurePhase;
  sourceCommit: string;
  targetOldCommit: string;
  resolutionPath?: string;
  history: NonNullable<DelegationThread['mergeHistory']>[number];
}

export interface RepositoryReleaseUnconfirmed {
  identity: { runId: string; operationId: string; generation: number; round: number };
  helper: MeshLockHelperEvidence;
  reason: string;
}

export interface MergeResult {
  status: 'merged' | 'no_changes' | MergeFailurePhase | 'stale' | 'blocked';
  message: string;
  commit?: string;
  review?: MergeFailureReview;
  repositoryReleaseUnconfirmed?: RepositoryReleaseUnconfirmed;
}

export function recordMergeFailureReview(thread: DelegationThread, worktree: MergeWorktree,
  review: MergeFailureReview, error: string): void {
  const { phase, sourceCommit, targetOldCommit, resolutionPath, history } = review;
  const { at, conflictFiles } = history;
  if (resolutionPath) {
    worktree.mergeResolutionPath = resolutionPath;
    worktree.mergeResolutionSubmitted = false;
    worktree.mergeResolutionSourceCommit = sourceCommit;
  }
  const code = phase === 'validation_failed' ? (error.match(/exit\s+(-?\d+)/i)?.[1] || 'VALIDATION_FAILED') : 'CONFLICT';
  const budget = noteMergeFailure(thread, phase, code, error, conflictFiles);
  thread.mergeHistory = [...(thread.mergeHistory || []), { ...history, ...budget, number: (thread.mergeHistory?.length || 0) + 1 }];
  worktree.integration = { phase, error: history.error, targetOldCommit, sourceCommit, conflictFiles, updatedAt: at };
  thread.summary.lastOutputSnippet = `${phase}: ${history.error}`;
  thread.updatedAt = at;
}

export { VALIDATION_MANIFEST, readValidationStrategy, validationNodeDirs } from './merge-validation';
export type { ValidationStep, ValidationStrategy } from './merge-validation';
import { readValidationStrategy, validationNodeDirs, type ValidationStep } from './merge-validation';

export class MergeCoordinator {
  private validationTestTimeoutMs?: number;
  private readonly executions: TaskExecutionRegistry;
  private readonly lock: MeshFileLock;
  private repositoryMutationLock?: RepositoryMutationLock;
  private readonly attemptLogs = new Map<string, { id: string; number: number; path: string; logFileNumber: number; candidateTree?: string }>();
  private activeChildPidCallback?: (pid: number, childProcess?: ReturnType<typeof spawn>, childBirthId?: string) => void | Promise<void>;

  private async spawnJobIfV2(threadId: string, command: string, args: string[], cwd: string, env?: NodeJS.ProcessEnv, shell = false) {
    const task = this.store.getTask(threadId);
    if (process.platform !== 'win32' || !this.activeChildPidCallback || task?.execution?.version !== 2 || !task.artifactDir) return;
    const nativeLease = this.lock.getNativeJobLease();
    // This process is itself a confirmed member of the shared native Job.
    // Windows Job inheritance puts all of its descendants in that same Job,
    // so they need no second launcher/host connection.
    if (nativeLease && process.env.MESH_NATIVE_MERGE_WORKER === '1') {
      // Inheriting the native target Job does not enroll the child in the
      // repository tree. Use the gated launcher below for shared Git work.
      if (this.repositoryMutationLock) return;
      return spawn(command, args, { cwd, env, shell, windowsHide: true, stdio: ['pipe', 'pipe', 'pipe'] });
    }
    if (nativeLease) return spawnWindowsMergeJob(command, args, { cwd, env, shell, windowsHide: true, stdio: ['pipe', 'pipe', 'pipe'] },
      path.join(task.artifactDir, 'worker_log'), getProcessBirthId(process.pid) ?? '', nativeLease);
    return spawnWindowsJob(command, args, { cwd, env, shell, windowsHide: true, stdio: ['pipe', 'pipe', 'pipe'] },
      path.join(task.artifactDir, 'worker_log'), getProcessBirthId(process.pid) ?? '');
  }

  private async spawnMergeChild(threadId: string, command: string, args: string[], cwd: string, env?: NodeJS.ProcessEnv, shell = false) {
    if (!this.activeChildPidCallback && !this.repositoryMutationLock) {
      return { child: spawn(command, args, { cwd, env, shell, windowsHide: true, detached: process.platform !== 'win32' && !!this.repositoryMutationLock, stdio: ['ignore', 'pipe', 'pipe'] }) };
    }
    const jobChild = await this.spawnJobIfV2(threadId, command, args, cwd, env, shell);
    if (jobChild) {
      return { child: jobChild, start: async () => {
        const nativeLease = this.lock.getNativeJobLease();
        if (nativeLease && windowsJobOf(jobChild)?.sharedJobName) openWindowsMergeJob(jobChild);
        else startWindowsJob(jobChild);
        jobChild.stdin!.end();
      } };
    }
    // Keep the real command behind the run binding and the OS lock helper ACK.
    // EOF without the start byte means the owner exited before admission.
    const script = `
      const { spawn } = require('node:child_process');
      process.stdin.once('data', data => {
        process.stdin.destroy();
        if (data[0] !== 49) return;
        const { command, args, shell } = JSON.parse(process.argv[1]);
        const child = spawn(command, args, { shell, windowsHide: true, stdio: ['ignore', 'inherit', 'inherit'] });
        child.on('error', error => console.error(error.message));
        child.on('close', code => { process.exitCode = code ?? 1; });
      });
    `;
    const node = process.versions.electron ? resolveNodeCommand() : process.execPath;
    const child = spawn(node, ['-e', script, JSON.stringify({ command, args, shell })],
      { cwd, env, windowsHide: true, detached: process.platform !== 'win32' && !!this.repositoryMutationLock, stdio: ['pipe', 'pipe', 'pipe'] });
    child.stdin!.on('error', (error) => child.emit('error', error));
    return { child, start: () => { child.stdin!.end('1'); } };
  }

  /** Used for landing recovery after the task has paused/deleted. Keep a shared
   * checkout write behind the same pre-start target/repository tree receipts. */
  private async loggedRepositoryRecoveryGit(threadId: string, cwd: string, args: string[]): Promise<string> {
    if (!this.repositoryMutationLock) throw new Error('Repository recovery Git write has no admitted repository lock.');
    const registration = this.store.getTask(threadId)
      ? this.executions.begin(threadId, this.store.getTask(threadId)?.currentRound || 0, 'merge-git-recovery', cwd)
      : undefined;
    let child: ReturnType<typeof spawn>; let start: (() => void | Promise<void>) | undefined;
    try { ({ child, start } = await this.spawnMergeChild(threadId, gitExecutable(this.storageDir), args, cwd)); }
    catch (error) { if (registration) this.executions.end(registration); throw error; }
    const stdout: Buffer[] = []; const stderr: Buffer[] = [];
    child.stdout?.on('data', (chunk: Buffer) => stdout.push(Buffer.from(chunk)));
    child.stderr?.on('data', (chunk: Buffer) => stderr.push(Buffer.from(chunk)));
    const completion = new Promise<{ code: number | null; error?: Error }>((resolve) => {
      let error: Error | undefined;
      child.once('error', (failure) => { error = failure; });
      child.once('close', (code) => resolve({ code, error }));
    });
    let recoveryBirthId: string | undefined;
    try {
      if (!child.pid) throw new Error('Repository recovery Git launcher did not receive a PID.');
      const native = this.lock.getNativeJobLease();
      const birthId = child.pid && (!native || process.platform !== 'win32') ? getProcessBirthId(child.pid) : undefined;
      recoveryBirthId = birthId;
      if (registration) this.executions.attachChildPid(child.pid, registration);
      if (process.platform !== 'win32' || !native) await this.lock.attachChildPid(child.pid);
      if (this.activeChildPidCallback && child.pid) await this.activeChildPidCallback(child.pid, child, birthId);
      await this.repositoryMutationLock.attachChildPid(child.pid, undefined, birthId);
      if (start) await start();
      else child.stdin?.end();
      const result = await completion;
      if (result.error || result.code !== 0) throw new Error(`Repository recovery Git command failed (${args.join(' ')}): ${String(Buffer.concat(stderr).toString().trim() || result.error?.message || `exit ${result.code}`)}`);
      return Buffer.concat(stdout).toString().trim();
    } catch (error) {
      child.stdin?.destroy();
      if (child.pid) killProcessTree(child, recoveryBirthId, true);
      await completion;
      throw error;
    } finally { if (registration) this.executions.end(registration); }
  }

  constructor(
    private readonly store: TaskStore,
    private readonly storageDir: string,
    lock?: MeshFileLock,
    private readonly requestReview?: (thread: DelegationThread) => void,
    private readonly repositoryLockFactory?: (lockPath: string) => RepositoryMutationLock,
  ) {
    this.lock = lock || new MeshFileLock(meshMergeLockPath(storageDir));
    this.executions = new TaskExecutionRegistry(storageDir);
  }

  public getLock(): MeshFileLock {
    return this.lock;
  }

  private async loggedGit(threadId: string, cwd: string, args: string[], raw = false, allowPausedStashRecovery = false): Promise<string> {
    const thread = this.store.getTask(threadId);
    const sourceCommit = thread?.worktree?.approvedCommit;
    const isAllowed = () => {
      const latest = this.store.getTask(threadId);
      return !!sourceCommit && (this.isMergeStillAllowed(threadId, sourceCommit) ||
        (allowPausedStashRecovery && latest?.status === 'paused' && !latest.cleanup && latest.worktree?.approvedCommit === sourceCommit));
    };
    if (!sourceCommit || !isAllowed()) throw new Error('Merge task was paused or deleted before Git could start.');
    const logPath = this.attemptLogs.get(threadId)?.path;
    if (logPath) fs.appendFileSync(logPath, `\n$ git ${args.join(' ')}\n`, 'utf8');
    const registration = this.executions.begin(threadId, thread?.currentRound || 0, 'merge-git', cwd);
    let child: ReturnType<typeof spawn>;
    let start: (() => void | Promise<void>) | undefined;
    try { ({ child, start } = await this.spawnMergeChild(threadId, gitExecutable(this.storageDir), args, cwd)); }
    catch (error) { this.executions.end(registration); throw error; }
    const windows = process.platform === 'win32';
    const nativeJobForChild = this.lock.getNativeJobLease();
    let childBirthId = child.pid && (!windows || nativeJobForChild) ? getProcessBirthId(child.pid) : undefined;
    let stdout = ''; let stderr = ''; let trackingError: Error | undefined;
    try { this.executions.attachChildPid(child.pid, registration); }
    catch (error) { trackingError = error as Error; killProcessTree(child, childBirthId, true); }
    const record = (chunk: Buffer, isStdout: boolean) => {
      if (isStdout) stdout += chunk.toString();
      else stderr = (stderr + chunk.toString()).slice(-16_000);
      if (logPath) try { fs.appendFileSync(logPath, chunk); } catch (error) { trackingError = error as Error; killProcessTree(child, childBirthId, true); }
    };
    child.stdout!.on('data', (chunk: Buffer) => record(chunk, true));
    child.stderr!.on('data', (chunk: Buffer) => record(chunk, false));
    let resolveResult!: (result: { code: number | null; error?: Error }) => void;
    const completion = new Promise<{ code: number | null; error?: Error }>((resolve) => { resolveResult = resolve; });
    // An `error` event reports a failed spawn/pipe, not that the process is gone:
    // resolving on it would end the registration and detach the lock while a
    // spawned tree is still running. Record it and settle on `close` only.
    let childError: Error | undefined;
    child.once('error', (error) => { childError = error; });
    child.once('close', (code) => resolveResult({ code, error: childError }));
    const timer = setTimeout(() => killProcessTree(child, childBirthId, true), 30_000);
    timer.unref?.();
    const nativeLeaseForChild = this.lock.getNativeJobLease();
    try {
      const cancelled = () => !isAllowed();
      const nativeJob = nativeJobForChild;
      if (nativeJob && process.env.MESH_NATIVE_MERGE_WORKER !== '1' && child.pid) {
        const bound = await bindWindowsMergeJob(child, nativeJob);
        if (bound.pid !== child.pid) throw new Error('Native merge launcher PID changed before controller binding.');
        childBirthId = bound.birthId;
      }
      if (windows && !trackingError && !nativeJob) {
        try {
          const birthId = await this.lock.attachChildPid(child.pid, cancelled);
          if (child.pid && !childHasExited(child)) {
            if (typeof birthId === 'string') childBirthId = birthId;
            else {
              // The OS may observe exit before Node delivers the close event.
              const closed = await Promise.race([completion.then(() => true), sleep(100).then(() => false)]);
              if (!closed) throw new Error('Mesh lock helper could not identify a Git child that had not closed.');
            }
          }
        } catch (error) {
          trackingError = error as Error;
          // A failed binding cannot authorize rediscovery by numeric PID.
          // Closing the unopened start gate below lets the launcher exit.
        }
      }
      // The child is already spawned: a rejected identity binding must stop this
      // subtree and be surfaced, never skip straight to the cleanup in `finally`.
      try { if (child.pid && !trackingError && (!windows || nativeJob || (childBirthId && !childHasExited(child)))) await this.activeChildPidCallback?.(child.pid, child, childBirthId); }
      catch (error: any) {
        trackingError = error as Error;
        if (error?.code !== 'CHILD_BINDING_IN_PROGRESS') killProcessTree(child, childBirthId, true);
      }
      try { if (!windows && !trackingError) await this.lock.attachChildPid(child.pid, cancelled); }
      catch (error) { trackingError = error as Error; killProcessTree(child, childBirthId, true); }
      try {
        if (this.repositoryMutationLock && this.repositoryMutationLock !== this.lock && !trackingError) {
          await this.repositoryMutationLock.attachChildPid(child.pid, cancelled, childBirthId);
        }
      } catch (error) { trackingError = error as Error; killProcessTree(child, childBirthId, true); }
      if (start && !trackingError) {
        try { await start(); }
        catch (error) { trackingError = error as Error; killProcessTree(child, childBirthId, true); }
      }
      else if (start) child.stdin!.end();
      const result = await completion;
      if (logPath) fs.appendFileSync(logPath, `\n[exit ${result.code}]\n`, 'utf8');
      if (trackingError || result.error || result.code !== 0) throw new Error(`Git command failed (${args.join(' ')}): ${trackingError?.message || result.error?.message || stderr.trim() || `exit ${result.code}`}`);
      return raw ? stdout : stdout.trim();
    } finally {
      if (nativeLeaseForChild && process.env.MESH_NATIVE_MERGE_WORKER !== '1') await finishWindowsMergeJob(child, nativeLeaseForChild).catch(() => false);
      clearTimeout(timer); this.lock.detachChildPid(child.pid); this.repositoryMutationLock?.detachChildPid(child.pid); this.executions.end(registration);
    }
  }

  /** Approval is tied to the exact clean task commit, then serialized with target read through durable ledger write. */
  async mergeApproved(threadId: string): Promise<MergeResult> {
    const thread = this.store.getTask(threadId);
    if (!thread?.worktree) throw new Error(`Task ${threadId} has no worktree for Git lock identity.`);
    const target = requireDeliveryTarget(thread.worktree);
    verifyGitMergeTargetRef(target.repositoryPath, target.ref, this.storageDir);
    const identity = resolveGitMergeLockIdentity(target.repositoryPath, thread.worktree.commonDir, this.storageDir);
    const lockPath = meshTargetMergeLockPath(this.storageDir, identity.commonDir, target.ref);
    const protocolStatus = mergeLockProtocolStatus(this.storageDir);
    if (protocolStatus === 'blocked') throw new Error('Merge lock protocol gate exists but is invalid or this process did not explicitly opt in; Git delivery is stopped.');
    // Until the explicitly enabled cutover gate is present, participate in the
    // old global mutex for the whole operation. This lets direct v1 callers
    // safely finish under the old protocol and makes a live old helper a hard
    // barrier instead of a best-effort probe.
    let legacyRelease: (() => void) | undefined;
    const useSplitProtocol = mergeLockProtocolStatus(this.storageDir) === 'split';
    const targetAlreadyInjected = path.resolve(this.lock.lockPath) === path.resolve(lockPath);
    if (!useSplitProtocol && !targetAlreadyInjected) {
      const legacyFence = this.lock;
      legacyRelease = await legacyFence.acquire(undefined, () => this.isLegacyFenceWaitCancelled(threadId, thread.worktree!.approvedCommit!));
      if (!legacyRelease) return { status: 'stale', message: 'Task was paused or deleted while waiting for the legacy merge protocol fence.' };
      if (mergeLockProtocolStatus(this.storageDir) !== 'legacy') {
        const released = await legacyFence.releaseAndConfirm(legacyRelease);
        if (!released) throw new Error('Legacy merge admission lost the protocol transition race and lock release is unconfirmed.');
        return { status: 'stale', message: 'Merge protocol changed while waiting for the legacy fence; retry through the active protocol.' };
      }
      (this as any).__legacyFence = legacyFence;
    }
    const scoped = new MergeCoordinator(this.store, this.storageDir,
      path.resolve(this.lock.lockPath) === path.resolve(lockPath) ? this.lock : new MeshFileLock(lockPath), this.requestReview);
    this.copyCoordinatorHooks(scoped);
    try {
      for (;;) {
        const result = await scoped.mergeApprovedOnce(threadId);
        if (!('retryTarget' in result)) return result;
      }
    } finally {
      if (legacyRelease) {
        const legacyFence = (this as any).__legacyFence as MeshFileLock;
        const released = await legacyFence.releaseAndConfirm(legacyRelease);
        delete (this as any).__legacyFence;
        if (!released) throw new Error('Legacy merge protocol fence release could not be confirmed; recovery is required.');
      }
    }
  }

  async mergeApprovedAttempt(
    threadId: string,
    onChildPid?: (pid: number, childProcess?: ReturnType<typeof spawn>, childBirthId?: string) => void | Promise<void>,
    externalLease?: () => void,
    inProcessNativeWorker = false,
    lockOverride?: MeshFileLock,
    scoped = false,
  ): Promise<MergeResult> {
    if (!scoped) {
      const thread = this.store.getTask(threadId);
      if (!thread?.worktree) throw new Error(`Task ${threadId} has no worktree for Git lock identity.`);
      const target = requireDeliveryTarget(thread.worktree);
      verifyGitMergeTargetRef(target.repositoryPath, target.ref, this.storageDir);
      const identity = resolveGitMergeLockIdentity(target.repositoryPath, thread.worktree.commonDir, this.storageDir);
      const lockPath = meshTargetMergeLockPath(this.storageDir, identity.commonDir, target.ref);
      let legacyRelease: (() => void) | undefined;
      const protocolStatus = mergeLockProtocolStatus(this.storageDir);
      if (protocolStatus === 'blocked') throw new Error('Merge lock protocol gate exists but is invalid or this process did not explicitly opt in; Git delivery is stopped.');
      if (protocolStatus === 'legacy' && path.resolve(this.lock.lockPath) !== path.resolve(lockPath)) {
        const legacyFence = this.lock;
        legacyRelease = await legacyFence.acquire(undefined, () => this.isLegacyFenceWaitCancelled(threadId, thread.worktree!.approvedCommit!));
        if (!legacyRelease) return { status: 'stale', message: 'Task was paused or deleted while waiting for the legacy merge protocol fence.' };
        if (mergeLockProtocolStatus(this.storageDir) !== 'legacy') {
          const released = await legacyFence.releaseAndConfirm(legacyRelease);
          if (!released) throw new Error('Legacy merge admission lost the protocol transition race and lock release is unconfirmed.');
          return { status: 'stale', message: 'Merge protocol changed while waiting for the legacy fence; retry through the active protocol.' };
        }
        (this as any).__pendingLegacyFence = legacyFence;
      }
      const lock = lockOverride || (path.resolve(this.lock.lockPath) === path.resolve(lockPath) ? this.lock : new MeshFileLock(lockPath));
      const isolated = new MergeCoordinator(this.store, this.storageDir, lock, this.requestReview, this.repositoryLockFactory);
      this.copyCoordinatorHooks(isolated);
      if ((this as any).__pendingLegacyFence) {
        (isolated as any).__legacyFence = (this as any).__pendingLegacyFence;
        delete (this as any).__pendingLegacyFence;
      }
      try { return await isolated.mergeApprovedAttempt(threadId, onChildPid, externalLease, inProcessNativeWorker, lock, true); }
      finally {
        if (legacyRelease) {
          const legacyFence = (isolated as any).__legacyFence as MeshFileLock;
          const released = await legacyFence.releaseAndConfirm(legacyRelease);
          delete (isolated as any).__legacyFence;
          if (!released) throw new Error('Legacy merge protocol fence release could not be confirmed; recovery is required.');
        }
      }
    }
    const nativeLease = this.lock.getNativeJobLease();
    if (!inProcessNativeWorker && process.platform === 'win32' && externalLease && nativeLease) {
      return this.runNativeMergeWorker(threadId, onChildPid, nativeLease);
    }
    this.activeChildPidCallback = onChildPid;
    try {
      const result = await this.mergeApprovedOnce(threadId, externalLease);
      if ('retryTarget' in result) {
        return { status: 'stale', message: result.message };
      }
      return result;
    } finally {
      this.activeChildPidCallback = undefined;
    }
  }

  /** Preserve explicit per-instance test/fault-injection hooks when the public
   * entrypoint creates its lock-domain-scoped coordinator. */
  private copyCoordinatorHooks(target: MergeCoordinator): void {
    target.validationTestTimeoutMs = this.validationTestTimeoutMs;
    const prototype = MergeCoordinator.prototype as any;
    for (const key of Object.keys(this)) {
      if (key === '__nativeWorkerTestHooksFile') {
        (target as any)[key] = (this as any)[key];
        continue;
      }
      if (typeof (this as any)[key] === 'function' && typeof prototype[key] === 'function') {
        // Keep the override's dynamic receiver scoped to the new target lock.
        // Test hooks commonly close over an original method but rely on `this`
        // for the active lock/run fields.
        (target as any)[key] = (this as any)[key];
      }
    }
  }

  private isLegacyFenceWaitCancelled(threadId: string, approvedCommit: string): boolean {
    const latest = this.store.getTask(threadId);
    return !latest || latest.status === 'paused' || !!latest.cleanup ||
      latest.worktree?.approvedCommit !== approvedCommit;
  }

  private async runNativeMergeWorker(
    threadId: string,
    onChildPid: ((pid: number, childProcess?: ReturnType<typeof spawn>, childBirthId?: string) => void | Promise<void>) | undefined,
    lease: NonNullable<ReturnType<MeshFileLock['getNativeJobLease']>>,
  ): Promise<MergeResult> {
    const task = this.store.getTask(threadId);
    if (!task?.artifactDir) throw new Error('Native merge worker requires a persisted task artifact directory.');
    const worktree = task.worktree!;
    const deliveryTarget = requireDeliveryTarget(worktree);
    const commonDir = resolveGitMergeLockIdentity(deliveryTarget.repositoryPath, worktree.commonDir, this.storageDir).commonDir;
    const repositoryDomain = { kind: 'repository' as const, commonDir };
    const repositoryLock = new MeshFileLock(meshRepositoryMergeLockPath(this.storageDir, commonDir), repositoryDomain);
    const { threadId: originalThreadId, runId, operationId, generation } = lease.identity;
    const ownerContext = { threadId: originalThreadId, runId, operationId, generation, deliveryTarget, purpose: 'merge' as const };
    const workerScript = path.join(__dirname, 'windows-merge-worker.js');
    if (!fs.existsSync(workerScript)) throw new Error(`Native merge worker script is missing: ${workerScript}`);
    const workerRequest = JSON.stringify({ storageDir: this.storageDir, threadId, lockPath: this.lock.lockPath,
      identity: lease.identity, lease, testHooksFile: (this as any).__nativeWorkerTestHooksFile });
    const child = await spawnWindowsMergeJob(process.execPath, [workerScript, workerRequest], {
      cwd: this.storageDir, env: process.env, windowsHide: true, stdio: ['pipe', 'pipe', 'pipe'],
    }, path.join(taskArtifactBase(threadId, this.storageDir, task.artifactDir), 'worker_log'), getProcessBirthId(process.pid) || '', lease);
    let stdout = '';
    let stderr = '';
    let messageBuffer = '';
    let lastRequest = 0;
    let workerClosed = false;
    let bound = false;
    let release: (() => void) | undefined;
    let helper: MeshLockHelperEvidence | undefined;
    let registrationClosed = false;
    let requests = Promise.resolve();
    const registered = new Set<number>();
    const closeRepositoryLock = async (): Promise<boolean> => {
      if (!release) return true;
      registrationClosed = true;
      const hooksFile = (this as any).__nativeWorkerTestHooksFile as string | undefined;
      if (hooksFile && fs.existsSync(hooksFile)) {
        const hooks = JSON.parse(fs.readFileSync(hooksFile, 'utf8'));
        if (hooks.repositoryReleaseUnconfirmedOnce) {
          hooks.repositoryReleaseUnconfirmedOnce = false;
          hooks.repositoryReleaseUnconfirmedInjected = true;
          const temporary = hooksFile + '.' + process.pid + '.tmp';
          fs.writeFileSync(temporary, JSON.stringify(hooks));
          fs.renameSync(temporary, hooksFile);
          release();
          return false;
        }
      }
      // Registration drain, guardian proof publication, and helper exit each have an independent bound.
      const confirmed = await repositoryLock.releaseAndConfirm(release, 3 * CHILD_ACK_TIMEOUT_MS);
      if (confirmed) release = undefined;
      return confirmed;
    };

    const handleRequest = async (message: { id: number; operation: string; pid?: number; birthId?: string }) => {
      if (!bound || workerClosed || !Number.isSafeInteger(message.id) || message.id <= lastRequest) throw new Error('Invalid or stale repository lock request.');
      lastRequest = message.id;
      const active = this.lock.getNativeJobLease();
      if (active?.token !== lease.token || active.statePath !== lease.statePath || active.jobName !== lease.jobName ||
          active.hostPid !== lease.hostPid || active.hostBirthId !== lease.hostBirthId) throw new Error('Original target lease changed.');
      const marker = windowsJobOf(child);
      const binding = marker && fs.readFileSync(marker.prefix + '.child-bound', 'utf8').trim().split(':');
      if (!binding || binding.length !== 3 || binding[2] !== lease.jobName || !/^\d+$/.test(binding[0]) ||
          !/^\d+$/.test(binding[1]) || getProcessBirthId(Number(binding[0])) !== binding[1]) {
        throw new Error('Original native merge worker is unverified.');
      }
      const isJobMember = (pid: string, birthId: string) => spawnSync(
        path.resolve(__dirname, '../../bin/agent-bridge-windows-job.exe'),
        ['--query-tree-member', lease.jobName, pid, birthId],
        { windowsHide: true, timeout: 5_000 },
      ).status === 0;
      if (!isJobMember(binding[0], binding[1])) throw new Error('Original worker is outside the target Job.');
      if (message.operation === 'release') return { confirmed: await closeRepositoryLock() };
      if (registrationClosed) throw new Error('Repository registration is closed.');
      if (message.operation === 'acquire') {
        if (!release) {
          const cancelled = () => {
            const current = this.store.getTask(threadId);
            return workerClosed || current?.status !== 'merging' || current.cleanup !== undefined ||
              current.execution?.run?.id !== runId || current.execution.operationId !== operationId ||
              current.execution.generation !== generation || current.worktree?.approvedCommit !== worktree.approvedCommit;
          };
          release = await repositoryLock.acquire(undefined, cancelled, undefined, false, false,
            { ...ownerContext, lockDomain: repositoryDomain }, ownerContext);
          helper = repositoryLock.getActiveHelperEvidence();
        }
        return { acquired: !!release, helper };
      }
      const pid = message.pid;
      if (!release || typeof pid !== 'number' || !Number.isSafeInteger(pid) || pid <= 0) throw new Error('Repository child request is missing its active lease or PID.');
      if (message.operation === 'detach') {
        if (registered.delete(pid)) repositoryLock.detachChildPid(pid);
        return {};
      }
      if (message.operation !== 'attach') throw new Error('Unknown repository lock operation.');
      const descendants = await sampleWindowsDescendantIdentities(Number(binding[0]), binding[1]);
      const identity = descendants.find(item => item.pid === pid);
      if (workerClosed || !identity?.birthId || (message.birthId !== undefined && message.birthId !== identity.birthId) ||
          !isJobMember(String(pid), identity.birthId)) throw new Error('Repository child is not an exact descendant in the target Job.');
      const birthId = await repositoryLock.attachChildPid(pid, () => workerClosed, identity.birthId);
      if (birthId !== identity.birthId) throw new Error('Repository lease did not acknowledge the exact child.');
      registered.add(pid);
      return { birthId };
    };
    child.stdin?.on('error', () => { /* Worker exit may close the reply pipe. */ });
    child.stdout?.setEncoding('utf8'); child.stderr?.setEncoding('utf8');
    child.stdout?.on('data', (chunk: string) => {
      messageBuffer += chunk;
      const lines = messageBuffer.split(/\r?\n/);
      messageBuffer = lines.pop() || '';
      for (const line of lines) {
        if (!line.startsWith(REPOSITORY_REQUEST)) { stdout += line + '\n'; continue; }
        let message: Parameters<typeof handleRequest>[0];
        try { message = JSON.parse(line.slice(REPOSITORY_REQUEST.length)); } catch { continue; }
        if (!message || typeof message !== 'object') continue;
        requests = requests.then(async () => {
          let reply;
          try { reply = { id: message.id, ok: true, ...await handleRequest(message) }; }
          catch (error) { reply = { id: message.id, ok: false, error: String(error) }; }
          if (!workerClosed) child.stdin?.write(JSON.stringify(reply) + '\n');
        });
      }
    });
    child.stderr?.on('data', (chunk: string) => { stderr += chunk; });
    const closeResult = new Promise<{ code: number | null; signal: NodeJS.Signals | null; error?: Error }>((resolve) => {
      let childError: Error | undefined;
      child.once('error', (error) => { childError = error; });
      child.once('close', (code, signal) => { workerClosed = true; resolve({ code, signal, error: childError }); });
    });
    try {
      const identity = await bindWindowsMergeJob(child, lease);
      if (identity.pid !== child.pid) throw new Error('Native merge worker launcher binding changed before controller registration.');
      await onChildPid?.(identity.pid, child, identity.birthId);
      bound = true;
      openWindowsMergeJob(child);
      const closed = await closeResult;
      await requests;
      const line = stdout.trim().split(/\r?\n/).filter(Boolean).pop();
      if (closed.code !== 0 || !line) throw new Error(`Native merge worker failed (${closed.code ?? closed.signal ?? 'unknown'}): ${stderr.trim() || closed.error?.message || 'no result received'}`);
      const response = JSON.parse(line) as { result?: MergeResult; error?: { message?: string } };
      if (response.error) throw new Error(response.error.message || 'Native merge worker failed without a message.');
      if (!response.result || typeof response.result.status !== 'string') throw new Error('Native merge worker returned an invalid result.');
      let workerReceiptConfirmed = false;
      try { workerReceiptConfirmed = await finishWindowsMergeJob(child, lease); }
      catch (error) { if (!response.result.repositoryReleaseUnconfirmed) throw error; }
      if (!workerReceiptConfirmed && !response.result.repositoryReleaseUnconfirmed) {
        throw new Error('Native merge worker exited without a matching launcher completion receipt.');
      }
      if (release && !response.result.repositoryReleaseUnconfirmed) throw new Error('Native merge worker left an active repository lease.');
      try { this.store.ensureUpToDate(); }
      catch (error) { if (!response.result.repositoryReleaseUnconfirmed) throw error; }
      return response.result;
    } catch (error) {
      workerClosed = true;
      const stopped = bound && await this.lock.stopNativeJobSubtree().catch(() => false);
      await requests;
      if (release && (!stopped || !await closeRepositoryLock().catch(() => false))) {
        const reason = 'Repository landing helper release was not confirmed after native merge worker exit.';
        return { status: 'blocked', message: reason, repositoryReleaseUnconfirmed: {
          identity: { runId, operationId, generation, round: task.execution!.round },
          helper: { ...helper, channelPath: helper?.channelPath || repositoryLock.lockPath + '.owner.json',
            lockPath: repositoryLock.lockPath, lockDomain: repositoryDomain, reason },
          reason,
        } };
      }
      throw error;
    }
  }

  private async mergeApprovedOnce(
    threadId: string,
    externalLease?: () => void,
  ): Promise<MergeResult | (MergeResult & { retryTarget: true })> {
    let thread = this.store.getTask(threadId);
    if (thread) assertDedicatedTask(thread);
    if (!thread?.worktree?.targetRef || !thread.worktree.approvedCommit) throw new Error(`Task ${threadId} has no approved isolated worktree commit.`);
    requireDeliveryTarget(thread.worktree);
    if (isMergeReview(thread)) {
      thread = structuredClone(thread);
      thread.status = 'queued'; thread.queuePhase = 'merge';
      this.store.upsertTask(thread);
    }
    if (!(thread.status === 'queued' && thread.queuePhase === 'merge') && thread.status !== 'merging') throw new Error(`Task ${threadId} is not waiting to merge.`);
    const worktree = thread.worktree!;
    const repoPath = requireDeliveryTarget(worktree).repositoryPath;
    const targetRef = requireDeliveryTarget(worktree).ref;
    const gitIdentity = resolveGitMergeLockIdentity(repoPath, worktree.commonDir, this.storageDir);
    const repositoryDomain = { kind: 'repository' as const, commonDir: gitIdentity.commonDir };
    const repositoryPath = meshRepositoryMergeLockPath(this.storageDir, gitIdentity.commonDir);
    const repositoryLock = this.repositoryLockFactory?.(repositoryPath) ?? new MeshFileLock(repositoryPath, repositoryDomain);
    let releaseRepositoryLock: (() => void) | undefined;
    let repositoryReleased = true;
    let repositoryReleaseUnconfirmed: RepositoryReleaseUnconfirmed | undefined;
    const acquireRepositoryLock = async (): Promise<boolean> => {
      if (releaseRepositoryLock) return true;
      const latest = this.store.getTask(threadId);
      const run = latest?.execution?.version === 2 ? latest.execution.run : undefined;
      const deliveryTarget = requireDeliveryTarget(worktree);
      const ownerContext = { threadId, runId: run?.id || `v1:${threadId}:${sourceCommit}`,
        operationId: latest?.execution?.operationId || `merge:${threadId}:${sourceCommit}`,
        generation: latest?.execution?.generation || 1, deliveryTarget, purpose: 'merge' as const };
      const nativeIdentity = { ...ownerContext, lockDomain: repositoryDomain };
      releaseRepositoryLock = await repositoryLock.acquire(undefined, () => !this.isMergeStillAllowed(threadId, sourceCommit), undefined,
        false, false, nativeIdentity, ownerContext);
      if (releaseRepositoryLock) this.repositoryMutationLock = repositoryLock;
      return !!releaseRepositoryLock;
    };
    const sourceCommit = worktree.approvedCommit!;
    const mergeExecution = thread.execution?.version === 2 && thread.execution.run ? {
      runId: thread.execution.run.id, operationId: thread.execution.operationId,
      generation: thread.execution.generation, round: thread.execution.round,
    } : undefined;
    const interruptionCount = thread.interruptions?.length || 0;
    const stillCurrent = () => this.isMergeStillAllowed(threadId, sourceCommit) &&
      (this.store.getTask(threadId)?.interruptions?.length || 0) === interruptionCount;
    const release = externalLease ? undefined : await this.lock.acquire(undefined, () => !stillCurrent());
    if (!externalLease && !release) return { status: 'stale', message: 'Task was paused or deleted while waiting for local integration.' };
    let startedTargetCommit = '';
    try {
      // This is intentionally the first target read in the critical section.
      if (!stillCurrent()) return { status: 'stale', message: 'Task was paused or deleted before integration started.' };
      if (!this.isMergeStillAllowed(threadId, sourceCommit)) return { status: 'stale', message: 'Task was paused or deleted before integration started.' };
      // Recheck the existing physical ref after acquiring its target lock. A
      // Windows case alias can otherwise resolve to a different lock key but
      // still name the same loose ref for Git's read/update-ref commands.
      verifyGitMergeTargetRef(repoPath, targetRef, this.storageDir);
      {
        const latest = structuredClone(this.store.getTask(threadId)!);
        const number = (latest.mergeHistory?.length || 0) + 1;
        const safeId = threadId.replace(/[^A-Za-z0-9_-]/g, '_');
        const dir = path.join(taskArtifactBase(latest.threadId, this.storageDir, latest.artifactDir), 'merge_log');
        const { logPath, logFileNumber } = createMergeLog(dir, safeId, number, `Merge attempt ${number} for ${threadId}\n`);
        const id = crypto.randomUUID();
        this.attemptLogs.set(threadId, { id, number, path: logPath, logFileNumber, candidateTree: worktree.approvedSnapshot?.tree });
        const updated = structuredClone(latest);
        updated.status = 'merging';
        updated.queuePhase = undefined;
        updated.updatedAt = new Date().toISOString();
        updated.mergeHistory = [...(updated.mergeHistory || []), { id, number, at: new Date().toISOString(), phase: 'attempt', result: 'started',
          logPath, logFileNumber, targetRef, sourceCommit: worktree.approvedSnapshot?.sourceCommit, candidateCommit: sourceCommit, candidateTree: worktree.approvedSnapshot?.tree,
          retryGeneration: updated.mergeControl?.retryGeneration || 0,
          decisionId: [...(updated.mergeHistory || [])].reverse().find((entry) => entry.phase === 'decision' && entry.result === 'answered')?.decisionId }];
        this.store.upsertTask(updated);
      }
      if (!fs.existsSync(worktree.path)) {
        const moved = (await this.loggedGit(threadId, repoPath, ['worktree', 'list', '--porcelain'])).split(/\r?\n\r?\n/)
          .map((value) => ({ branch: value.match(/^branch (.+)$/m)?.[1], worktree: value.match(/^worktree (.+)$/m)?.[1] }))
          .find((item) => item.branch === `refs/heads/${worktree.taskBranch}` && item.worktree && fs.existsSync(item.worktree));
        if (!moved?.worktree) {
          const reason = `Task worktree ${worktree.path} is missing and no registered worktree for ${worktree.taskBranch} was found.`;
          this.finishBlocked(threadId, reason, '', sourceCommit); return { status: 'blocked', message: reason };
        }
        const updated = structuredClone(this.store.getTask(threadId)!); updated.worktree!.path = moved.worktree; updated.workspace.executionPath = moved.worktree; this.store.upsertTask(updated);
        worktree.path = moved.worktree; thread.workspace.executionPath = moved.worktree;
      }
      const lockedCheckout = worktree.approvedSnapshot ? undefined : await this.readCheckoutState(worktree.path, threadId);
      if (lockedCheckout && (lockedCheckout.head !== sourceCommit || lockedCheckout.dirty)) {
        this.markNeedsReview(thread, `Approved commit ${sourceCommit} changed while waiting for integration (HEAD ${lockedCheckout.head}, dirty worktree present).`);
        return { status: 'stale', message: 'The approved task worktree changed while waiting; reviewer must inspect the new state.' };
      }
      const targetOldCommit = await this.loggedGit(threadId, repoPath, ['rev-parse', '--verify', `${targetRef}^{commit}`]);
      startedTargetCommit = targetOldCommit;
      const attempt = this.attemptLogs.get(threadId);
      if (attempt) {
        attempt.candidateTree ||= await this.loggedGit(threadId, repoPath, ['rev-parse', '--verify', `${sourceCommit}^{tree}`]);
        const latest = this.store.getTask(threadId)!; const updated = structuredClone(latest);
        updated.mergeHistory = [...(updated.mergeHistory || []), { id: crypto.randomUUID(), number: (updated.mergeHistory?.length || 0) + 1,
          at: new Date().toISOString(), phase: 'target', result: 'read', attemptId: attempt.id, targetRef, targetOldCommit,
          candidateCommit: sourceCommit, candidateTree: attempt.candidateTree }];
        this.store.upsertTask(updated);
      }
      const txPath = this.transactionPath(threadId);
      const prior = this.readTransaction(txPath);
      if (prior?.phase === 'resolution_rebase_prepared' && prior.sourceCommit === sourceCommit && worktree.mergeResolutionSubmitted &&
          prior.validationPath && prior.validationPath !== worktree.mergeResolutionPath) {
        const candidate = path.resolve(prior.validationPath);
        const root = path.resolve(thread.artifactDir ? taskValidationDir(thread.artifactDir) : path.join(this.storageDir, 'merge-worktrees'));
        const samePath = (a: string, b: string) => process.platform === 'win32' ? a.toLowerCase() === b.toLowerCase() : a === b;
        const registered = (await this.loggedGit(threadId, repoPath, ['worktree', 'list', '--porcelain'])).split(/\r?\n/)
          .some((line) => line.startsWith('worktree ') && samePath(path.resolve(line.slice(9)), candidate));
        const checkout = samePath(path.dirname(candidate), root) && path.basename(candidate).startsWith(`${threadId}-`) && registered && fs.existsSync(candidate)
          ? await this.readCheckoutState(candidate, threadId) : undefined;
        if (checkout && checkout.head === prior.targetOldCommit && !checkout.dirty) {
          const latest = this.store.getTask(threadId)!; const updated = structuredClone(latest);
          if (updated.worktree!.mergeResolutionPath) updated.worktree!.supersededMergeResolutionPaths = [...new Set([...(updated.worktree!.supersededMergeResolutionPaths || []), updated.worktree!.mergeResolutionPath])];
          updated.worktree!.mergeResolutionPath = candidate;
          this.store.upsertTask(updated);
          worktree.mergeResolutionPath = candidate; worktree.supersededMergeResolutionPaths = updated.worktree!.supersededMergeResolutionPaths;
        }
      }
      let recovered = false;
      if (prior?.candidateCommit && prior.sourceCommit === sourceCommit &&
          ['validated', 'stash_creating', 'stash_created', 'ref_updated', 'checkout_synced', 'stash_restoring', 'stash_applied', 'stash_cleanup_started', 'stash_cleanup_prepared', 'stash_reflog_published', 'stash_ref_published', 'stash_cleanup_rolled_back', 'stash_cleanup_needs_recovery', 'stash_restored', 'stash_restore_conflict', 'ledger_written'].includes(prior.phase)) {
        if (prior.candidateCommit === targetOldCommit) recovered = true;
        else {
          try { await this.loggedGit(threadId, repoPath, ['merge-base', '--is-ancestor', prior.candidateCommit, targetOldCommit]); recovered = true; }
          catch { recovered = false; }
        }
      }
      if (recovered) {
        if (!await acquireRepositoryLock()) return { status: 'stale', message: 'Task was paused or deleted while waiting for repository recovery lock.' };
        return await this.recoverLandedTransaction(threadId, repoPath, targetRef, sourceCommit, prior, {
          alreadySyncedCommit: targetOldCommit, syncThreadId: threadId, executionIdentity: mergeExecution,
          message: 'Recovered completed merge transaction.',
        });
      }
      if (prior?.stashToken && prior.phase === 'stash_restore_conflict') {
        const reason = 'The previous landing stash needs manual recovery before another merge attempt.';
        this.finishBlocked(threadId, reason, prior.targetOldCommit, sourceCommit, prior.checkoutPath);
        return { status: 'blocked', message: reason };
      }
      if (prior?.stashToken && !['stash_restored', 'stash_restore_conflict', 'ledger_written'].includes(prior.phase)) {
        if (!await acquireRepositoryLock()) return { status: 'stale', message: 'Task was paused or deleted while waiting for stash recovery lock.' };
        const restored = await this.restoreLandingStash(threadId, prior, txPath);
        if (prior.stashCleanupPending) return await this.finishStashRecoveryPending(threadId, prior);
        if (!restored) {
          const reason = 'The previous landing stash could not be safely restored; its checkout and stash were preserved.';
          this.finishBlocked(threadId, reason, prior.targetOldCommit, sourceCommit, prior.checkoutPath);
          return { status: 'blocked', message: reason };
        }
      }
      let resolutionPath = worktree.mergeResolutionSubmitted ? worktree.mergeResolutionPath : undefined;
      if (resolutionPath && (worktree.mergeResolutionSourceCommit || worktree.integration?.sourceCommit) !== sourceCommit) {
        const reason = 'The submitted resolution belongs to a different approved candidate.';
        this.finishBlocked(threadId, reason, worktree.integration?.targetOldCommit || '', sourceCommit);
        return { status: 'blocked', message: reason };
      }
      if (resolutionPath && worktree.integration?.targetOldCommit !== targetOldCommit) {
        const oldTarget = worktree.integration?.targetOldCommit;
        let prepared = prior?.phase === 'resolution_rebase_prepared' && prior.sourceCommit === sourceCommit && prior.validationPath === resolutionPath ? prior : undefined;
        if (!oldTarget) {
          const reason = 'Target changed while a resolution update was in progress; the resolution workspace was preserved.';
          this.finishBlocked(threadId, reason, oldTarget || '', sourceCommit, undefined, resolutionPath);
          return { status: 'blocked', message: reason };
        }
        const replaceResolution = async (previousResolution: string): Promise<string> => {
          const scratchRoot = thread.artifactDir ? taskValidationDir(thread.artifactDir) : path.join(this.storageDir, 'merge-worktrees');
          fs.mkdirSync(scratchRoot, { recursive: true });
          const nextResolution = path.join(scratchRoot, `${threadId}-${crypto.randomUUID()}`);
          // If the ledger update is interrupted, recovery can adopt the registered clean checkout.
          prepared.validationPath = nextResolution;
          prepared.targetOldCommit = targetOldCommit;
          this.writeTransaction(txPath, prepared);
          await this.loggedGit(threadId, repoPath, ['worktree', 'add', '--detach', nextResolution, targetOldCommit]);
          const latest = this.store.getTask(threadId)!;
          const updated = structuredClone(latest);
          updated.worktree!.supersededMergeResolutionPaths = [...new Set([...(updated.worktree!.supersededMergeResolutionPaths || []), previousResolution])];
          updated.worktree!.mergeResolutionPath = nextResolution;
          this.store.upsertTask(updated);
          worktree.supersededMergeResolutionPaths = updated.worktree!.supersededMergeResolutionPaths;
          worktree.mergeResolutionPath = nextResolution;
          return nextResolution;
        };
        let head = await this.loggedGit(threadId, resolutionPath, ['rev-parse', '--verify', 'HEAD^{commit}']);
        if (prepared && prepared.targetOldCommit !== targetOldCommit) {
          let mergeInProgress = false;
          try { await this.loggedGit(threadId, resolutionPath, ['rev-parse', '--verify', 'MERGE_HEAD']); mergeInProgress = true; } catch {}
          if (head === prepared.targetOldCommit &&
              !mergeInProgress &&
              !(await this.loggedGit(threadId, resolutionPath, ['diff', '--name-only'])) &&
              !(await this.loggedGit(threadId, resolutionPath, ['ls-files', '--others', '--exclude-standard'])) &&
              !(await this.loggedGit(threadId, resolutionPath, ['ls-files', '--others', '--ignored', '--exclude-standard'])) &&
              (await this.loggedGit(threadId, resolutionPath, ['write-tree'])) === (await this.loggedGit(threadId, repoPath, ['rev-parse', `${head}^{tree}`]))) {
            await this.loggedGit(threadId, resolutionPath, ['reset', '--hard', targetOldCommit]);
            head = targetOldCommit;
          } else if (head !== oldTarget || mergeInProgress) {
            resolutionPath = await replaceResolution(resolutionPath);
            head = targetOldCommit;
          }
          prepared.targetOldCommit = targetOldCommit; this.writeTransaction(txPath, prepared);
        }
        let resolutionCommit: string = prepared?.resolutionCommit;
        if (!prepared) {
          if (head !== oldTarget || await this.loggedGit(threadId, resolutionPath, ['diff', '--name-only', '--diff-filter=U']) ||
              await this.loggedGit(threadId, resolutionPath, ['diff', '--name-only']) || await this.loggedGit(threadId, resolutionPath, ['ls-files', '--others', '--exclude-standard'])) {
            const reason = 'Resolution workspace HEAD changed, or it has unstaged, untracked, or unresolved files; it was preserved.';
            this.finishBlocked(threadId, reason, oldTarget, sourceCommit, undefined, resolutionPath);
            return { status: 'blocked', message: reason };
          }
          const tree = await this.loggedGit(threadId, resolutionPath, ['write-tree']);
          resolutionCommit = await this.loggedGit(threadId, resolutionPath, ['-c', 'user.name=Agent Mesh Bridge', '-c', 'user.email=agent-mesh-bridge@localhost', 'commit-tree', tree, '-p', oldTarget, '-m', `Resolution ${threadId}`]);
          await this.loggedGit(threadId, repoPath, ['update-ref', `refs/mesh/resolutions/${threadId}`, resolutionCommit]);
          prepared = { threadId, sourceCommit, targetOldCommit, validationPath: resolutionPath,
            phase: 'resolution_rebase_prepared', resolutionCommit, resolutionBaseCommit: oldTarget, at: new Date().toISOString() };
          this.writeTransaction(txPath, prepared);
        }
        if (!this.isMergeStillAllowed(threadId, sourceCommit)) return { status: 'stale', message: 'Task was paused or deleted before updating the resolution.' };
        if (head === oldTarget) {
          if (await this.loggedGit(threadId, resolutionPath, ['write-tree']) !== await this.loggedGit(threadId, repoPath, ['rev-parse', `${resolutionCommit}^{tree}`]) ||
              await this.loggedGit(threadId, resolutionPath, ['diff', '--name-only']) || await this.loggedGit(threadId, resolutionPath, ['ls-files', '--others', '--exclude-standard'])) {
            const reason = 'The staged resolution changed after its recovery snapshot was saved; it was preserved.';
            this.finishBlocked(threadId, reason, oldTarget, sourceCommit, undefined, resolutionPath);
            return { status: 'blocked', message: reason };
          }
          if (await this.loggedGit(threadId, resolutionPath, ['ls-files', '--others', '--ignored', '--exclude-standard', '--directory'])) {
            // A hard reset can overwrite ignored files that the new target tracks.
            resolutionPath = await replaceResolution(resolutionPath);
          } else {
            await this.loggedGit(threadId, resolutionPath, ['reset', '--hard', targetOldCommit]);
          }
        } else if (head !== targetOldCommit) {
          const reason = 'Resolution workspace HEAD changed during recovery; it was preserved.';
          this.finishBlocked(threadId, reason, oldTarget, sourceCommit, undefined, resolutionPath);
          return { status: 'blocked', message: reason };
        }
        let merging = false;
        try { await this.loggedGit(threadId, resolutionPath, ['rev-parse', '--verify', 'MERGE_HEAD']); merging = true; } catch {}
        if (!merging) {
          if (await this.loggedGit(threadId, resolutionPath, ['diff', '--name-only']) || await this.loggedGit(threadId, resolutionPath, ['ls-files', '--others', '--exclude-standard']) ||
              await this.loggedGit(threadId, resolutionPath, ['ls-files', '--others', '--ignored', '--exclude-standard'])) {
            const reason = 'Resolution workspace gained unstaged, untracked, or ignored files during recovery; it was preserved.';
            this.finishBlocked(threadId, reason, oldTarget, sourceCommit, undefined, resolutionPath);
            return { status: 'blocked', message: reason };
          }
          try { await this.loggedGit(threadId, resolutionPath, ['merge', '--no-commit', '--no-ff', resolutionCommit]); }
          catch (error) {
            if (!this.isMergeStillAllowed(threadId, sourceCommit)) return { status: 'stale', message: 'Task was paused or deleted during resolution merge.' };
            const conflicts = (await this.loggedGit(threadId, resolutionPath, ['diff', '--name-only', '--diff-filter=U'])).split(/\r?\n/).filter(Boolean);
            if (!conflicts.length) {
              const message = `Could not merge the saved resolution: ${String(error)}`;
              this.finishBlocked(threadId, message, oldTarget, sourceCommit, undefined, resolutionPath);
              return { status: 'blocked', message };
            }
            const message = `Resolution conflicts with advanced target ${targetOldCommit}: ${conflicts.join(', ') || String(error)}`;
            return this.finishMergeFailure(threadId, 'conflict', message, targetOldCommit, sourceCommit, conflicts, resolutionPath);
          }
        }
        const conflicts = (await this.loggedGit(threadId, resolutionPath, ['diff', '--name-only', '--diff-filter=U'])).split(/\r?\n/).filter(Boolean);
        if (conflicts.length) {
          const message = `Resolution conflicts with advanced target ${targetOldCommit}: ${conflicts.join(', ')}`;
          return this.finishMergeFailure(threadId, 'conflict', message, targetOldCommit, sourceCommit, conflicts, resolutionPath);
        }
        worktree.integration = { ...worktree.integration!, phase: 'waiting', targetOldCommit, sourceCommit, updatedAt: new Date().toISOString() };
        thread.updatedAt = worktree.integration.updatedAt;
        this.store.upsertTask(thread);
      }
      const priorValidationCleanup = prior?.validationPath && prior.validationPath !== resolutionPath &&
        !(worktree.supersededMergeResolutionPaths || []).includes(prior.validationPath) ? prior.validationPath : undefined;
      const execution = thread.execution?.version === 2 ? thread.execution : undefined;
      const tx = {
        threadId, sourceCommit, targetOldCommit, targetRef, repositoryPath: repoPath, phase: 'preparing', at: new Date().toISOString(),
        executionIdentity: execution?.run ? {
          runId: execution.run.id, operationId: execution.operationId,
          generation: execution.generation, round: execution.round,
        } : undefined,
      } as any;
      this.writeTransaction(txPath, tx);
      const scratchRoot = thread.artifactDir
        ? taskValidationDir(thread.artifactDir)
        : path.join(this.storageDir, 'merge-worktrees');
      const scratch = resolutionPath || path.join(scratchRoot, `${threadId}-${crypto.randomUUID()}`);
      fs.mkdirSync(scratchRoot, { recursive: true });
      tx.validationPath = scratch; this.writeTransaction(txPath, tx);
      let added = !!resolutionPath;
      let validationCommit: string | undefined;
      let validationResult: 'passed' | 'failed' | 'cancelled' | undefined;
      let retainForResolution = !!resolutionPath;
      try {
        if (!resolutionPath) { added = true; await this.loggedGit(threadId, repoPath, ['worktree', 'add', '--detach', scratch, targetOldCommit]); }
        try { if (!resolutionPath) await this.loggedGit(threadId, scratch, ['merge', '--no-commit', '--no-ff', sourceCommit]); }
        catch (error) {
          if (!this.isMergeStillAllowed(threadId, sourceCommit)) { validationResult = 'cancelled'; return { status: 'stale', message: 'Task was paused or deleted during merge.' }; }
          const conflicts = (await this.loggedGit(threadId, scratch, ['diff', '--name-only', '--diff-filter=U'])).split(/\r?\n/).filter(Boolean);
          if (!conflicts.length) {
            const message = `Git could not start the merge: ${String(error)}`;
            retainForResolution = true;
            this.finishBlocked(threadId, message, targetOldCommit, sourceCommit, undefined, scratch);
            return { status: 'blocked', message };
          }
          const message = `Merge conflict against ${targetOldCommit}: ${conflicts.join(', ') || String(error)}`;
          retainForResolution = true;
          return this.finishMergeFailure(threadId, 'conflict', message, targetOldCommit, sourceCommit, conflicts, scratch);
        }
        if (resolutionPath && (await this.loggedGit(threadId, scratch, ['rev-parse', '--verify', 'HEAD^{commit}']) !== targetOldCommit || await this.loggedGit(threadId, scratch, ['diff', '--name-only', '--diff-filter=U']) || await this.loggedGit(threadId, scratch, ['diff', '--name-only']) || await this.loggedGit(threadId, scratch, ['ls-files', '--others', '--exclude-standard']))) {
          return this.finishMergeFailure(threadId, 'conflict', 'Resolution workspace changed or contains unstaged or unresolved files.', targetOldCommit, sourceCommit, undefined, scratch);
        }
        const treeBeforeValidation = await this.loggedGit(threadId, scratch, ['write-tree']);
        const validation = await this.validate(scratch, repoPath, threadId, sourceCommit);
        validationResult = !this.isMergeStillAllowed(threadId, sourceCommit) ? 'cancelled' : validation.ok ? 'passed' : 'failed';
        tx.validationResult = validationResult; this.writeTransaction(txPath, tx);
        const validationAttempt = this.attemptLogs.get(threadId);
        const validationThread = this.store.getTask(threadId);
        if (validationAttempt && validationThread) {
          const updated = structuredClone(validationThread);
          updated.mergeHistory = [...(updated.mergeHistory || []), { id: crypto.randomUUID(), number: (updated.mergeHistory?.length || 0) + 1,
            at: new Date().toISOString(), phase: 'validation', result: validationResult, attemptId: validationAttempt.id,
            exitCode: validation.ok ? 0 : Number(validation.error.match(/exit\s+(-?\d+)/i)?.[1] || -1) }];
          this.store.upsertTask(updated);
        }
        if (!validation.ok) {
          if (!this.isMergeStillAllowed(threadId, sourceCommit)) { validationResult = 'cancelled'; return { status: 'stale', message: 'Task was paused or deleted during combined validation.' }; }
          retainForResolution = true;
          return this.finishMergeFailure(threadId, 'validation_failed', validation.error, targetOldCommit, sourceCommit, undefined, scratch);
        }
        if (!this.isMergeStillAllowed(threadId, sourceCommit)) { validationResult = 'cancelled'; return { status: 'stale', message: 'Task was paused or deleted during combined validation.' }; }
        const validatedCheckout = worktree.approvedSnapshot ? undefined : await this.readCheckoutState(worktree.path, threadId);
        if (validatedCheckout && (validatedCheckout.head !== sourceCommit || validatedCheckout.dirty)) {
          this.markNeedsReview(thread, `Approved commit ${sourceCommit} changed during combined validation (HEAD ${validatedCheckout.head}, dirty worktree present).`);
          return { status: 'stale', message: 'The approved task worktree changed during validation; reviewer must inspect the new state.' };
        }
        const validationTree = await this.loggedGit(threadId, scratch, ['write-tree']);
        if (validationTree !== treeBeforeValidation || await this.loggedGit(threadId, scratch, ['diff', '--name-only'])) {
          const error = 'Combined validation changed the staged or tracked working tree; the tested tree cannot be safely integrated.';
          retainForResolution = true;
          return this.finishMergeFailure(threadId, 'validation_failed', error, targetOldCommit, sourceCommit, undefined, scratch);
        }
        const candidateCommit = await this.createValidatedCandidate(threadId, scratch, validationTree, targetOldCommit, sourceCommit);
        validationCommit = candidateCommit;
        tx.validationCommit = validationCommit;
        tx.phase = 'validated'; tx.candidateCommit = candidateCommit; this.writeTransaction(txPath, tx);
        retainForResolution = true;
        if (!this.isMergeStillAllowed(threadId, sourceCommit)) { validationResult = 'cancelled'; return { status: 'stale', message: 'Task was paused or deleted before the validated integration could be written.' }; }
        // The target lock remains held; shared checkout, stash and ref writes
        // begin only after this boundary acquires the repository lock.
        const landValidatedCandidate = async (): Promise<MergeResult & { retryTarget?: boolean }> => {
          if (!await acquireRepositoryLock()) return { status: 'stale', message: 'Task was paused or deleted while waiting for repository landing lock.' };
          if (priorValidationCleanup) await this.cleanupValidationWorktree(repoPath, threadId, priorValidationCleanup);
          const beforeLanding = await this.syncCheckedOutTarget(repoPath, targetRef, candidateCommit, true, targetOldCommit, threadId);
          if (beforeLanding.commit && beforeLanding.commit !== targetOldCommit) {
            const current = this.store.getTask(threadId);
            if (current) {
              const updated = structuredClone(current);
              updated.mergeHistory = [...(updated.mergeHistory || []), { id: crypto.randomUUID(), number: (updated.mergeHistory?.length || 0) + 1,
                at: new Date().toISOString(), phase: 'blocked', result: 'failed', errorCode: 'TARGET_MOVED',
                targetRef, targetOldCommit, targetCommit: beforeLanding.commit, candidateCommit: sourceCommit, attemptId: this.attemptLogs.get(threadId)?.id }];
              this.store.upsertTask(updated);
            }
            return { status: 'blocked', message: 'Target advanced; retrying integration.', retryTarget: true };
          }
          if (!beforeLanding.ok) {
            this.finishBlocked(threadId, beforeLanding.error, targetOldCommit, sourceCommit, beforeLanding.path, retainForResolution ? scratch : undefined);
            return { status: 'blocked', message: beforeLanding.error };
          }
          if (beforeLanding.path) {
            tx.checkoutPath = beforeLanding.path;
            try {
              await this.createLandingStash(threadId, tx, txPath);
              const ignored = (await this.loggedGit(threadId, beforeLanding.path, ['ls-files', '--others', '--ignored', '--exclude-standard', '--directory', '-z'], true)).split('\0').filter(Boolean);
              const incoming = (await this.loggedGit(threadId, repoPath, ['diff', '--name-only', '--diff-filter=AMRT', '-z', targetOldCommit, candidateCommit], true)).split('\0').filter(Boolean);
              const normalize = (value: string) => process.platform === 'win32' ? value.replace(/\/$/, '').toLowerCase() : value.replace(/\/$/, '');
              const blockers = ignored.filter((file) => incoming.some((name) => {
                const a = normalize(file); const b = normalize(name);
                return a === b || a.startsWith(`${b}/`) || b.startsWith(`${a}/`);
              }));
              if (blockers.length) throw new Error(`Ignored checkout files prevent synchronization: ${blockers.join(', ')}`);
              await this.loggedGit(threadId, beforeLanding.path, ['read-tree', '-n', '-u', '-m', targetOldCommit, candidateCommit]);
            } catch (error) {
              await this.restoreLandingStash(threadId, tx, txPath);
              if (tx.stashCleanupPending) return await this.finishStashRecoveryPending(threadId, tx);
              throw error;
            }
          }
          if (!this.isMergeStillAllowed(threadId, sourceCommit)) { await this.restoreLandingStash(threadId, tx, txPath); if (tx.stashCleanupPending) return await this.finishStashRecoveryPending(threadId, tx); validationResult = 'cancelled'; return { status: 'stale', message: 'Task was paused or deleted before the target ref update.' }; }
          // update-ref's old-value argument prevents overwriting a ref changed outside this lock.
          try {
            verifyGitMergeTargetRef(repoPath, targetRef, this.storageDir);
            await this.loggedGit(threadId, repoPath, ['update-ref', targetRef, candidateCommit, targetOldCommit]);
          } catch (error) {
            const restored = await this.restoreLandingStash(threadId, tx, txPath);
            if (tx.stashCleanupPending) return await this.finishStashRecoveryPending(threadId, tx);
            if (!restored) throw new Error(`Could not restore local changes after target update failed: ${String(error)}`);
            const latestTarget = await this.loggedGit(threadId, repoPath, ['rev-parse', '--verify', `${targetRef}^{commit}`]);
            if (latestTarget === targetOldCommit) throw error;
            const current = this.store.getTask(threadId);
            if (current) {
              const updated = structuredClone(current);
              updated.mergeHistory = [...(updated.mergeHistory || []), { id: crypto.randomUUID(), number: (updated.mergeHistory?.length || 0) + 1,
                at: new Date().toISOString(), phase: 'blocked', result: 'failed', errorCode: 'CAS_FAILED',
                error: String(error).slice(-5000), targetRef, targetOldCommit, targetCommit: latestTarget,
                candidateCommit: sourceCommit, attemptId: this.attemptLogs.get(threadId)?.id }];
              this.store.upsertTask(updated);
            }
            return { status: 'blocked', message: 'Target advanced; retrying integration against its latest commit.', retryTarget: true };
          }
          tx.phase = 'ref_updated'; this.writeTransaction(txPath, tx);
          const synced = await this.syncCheckedOutTarget(repoPath, targetRef, candidateCommit, false, targetOldCommit, threadId);
          if (!synced.ok) { this.finishBlocked(threadId, synced.error, targetOldCommit, sourceCommit, synced.path, retainForResolution ? scratch : undefined); return { status: 'blocked', message: synced.error }; }
          tx.phase = 'checkout_synced'; this.writeTransaction(txPath, tx);
          await this.restoreLandingStash(threadId, tx, txPath);
          if (tx.stashCleanupPending) return await this.finishStashRecoveryPending(threadId, tx);
          const validationStatus = await this.removeValidationWorktree(repoPath, scratch, threadId) ? 'cleaned' : 'present'; added = validationStatus === 'present';
          await this.finishMerged(threadId, synced.commit || candidateCommit, targetOldCommit, synced.path, this.validationRecord(scratch, validationCommit, validationResult, validationStatus), candidateCommit, mergeExecution);
          tx.phase = 'ledger_written'; this.writeTransaction(txPath, tx);
        return { status: 'merged', message: 'Merged and validated.', commit: synced.commit || candidateCommit };
        };
        return await landValidatedCandidate();
      } finally {
        if (added && retainForResolution) {
          this.recordValidation(threadId, scratch, validationCommit, 'present', validationResult);
        } else if (added) {
          // Worktree removal mutates common-dir metadata. Acquire the repo
          // lock after validation, and retain the path if cancellation or an
          // unconfirmed lock domain prevents safe cleanup.
          let canClean = !!releaseRepositoryLock;
          if (!canClean) canClean = await acquireRepositoryLock();
          const validationStatus = canClean && await this.removeValidationWorktree(repoPath, scratch, threadId) ? 'cleaned' : 'present';
          this.recordValidation(threadId, scratch, validationCommit, validationStatus, validationResult);
        }
      }
    } catch (error) {
      const failedAttempt = this.attemptLogs.get(threadId);
      if (failedAttempt) try { fs.appendFileSync(failedAttempt.path, `\n[error] ${String(error)}\n`, 'utf8'); } catch {}
      // If update-ref succeeded but a later transaction/ledger write failed,
      // retain the landed fact and finish the same transaction before reporting.
      if (await this.hasLandedCandidate(threadId)) {
        const tx = this.readTransaction(this.transactionPath(threadId));
        if (tx?.candidateCommit) {
          // A restart or late failure can enter here before the ordinary
          // recovery branch has acquired the shared repository mutation lock.
          // Never repair a landing transaction outside target -> repository.
          if (!await acquireRepositoryLock()) {
            throw new Error(`Landed merge transaction ${threadId} is retained for recovery because its repository lock could not be acquired.`);
          }
          return await this.recoverLandedTransaction(threadId, repoPath, targetRef, sourceCommit, tx, {
            alreadySyncedCommit: tx.candidateCommit,
            syncThreadId: this.isMergeStillAllowed(threadId, sourceCommit) ? threadId : undefined,
            recoveryThreadId: threadId, executionIdentity: mergeExecution,
            message: 'Recovered target update after a durable ledger write failure.',
          });
        }
      }
      if (!this.isMergeStillAllowed(threadId, sourceCommit)) return { status: 'stale', message: 'Task was paused or deleted during integration.' };
      if (/Could not durably persist task/i.test(String(error))) throw error;
      const latest = this.store.getTask(threadId);
      if (latest?.status === 'merging' && latest.worktree?.deliveryTarget) {
        const reason = `Could not safely deliver to ${targetRef}: ${String(error)}`;
        // A prepared resolution is still based on its previous target even if
        // the checkout reset completed before the interruption.  The durable
        // transaction uses that base to replay the saved resolution safely.
        const resolutionBase = worktree.mergeResolutionSubmitted ? worktree.integration?.targetOldCommit : undefined;
        this.finishBlocked(threadId, reason, resolutionBase || startedTargetCommit || latest.worktree?.integration?.targetOldCommit || '', sourceCommit, undefined,
          latest.worktree.validation?.path);
        return { status: 'blocked', message: reason };
      }
      throw error;
    } finally {
      if (releaseRepositoryLock) {
        let repositoryHelper: MeshLockHelperEvidence | undefined;
        try { repositoryHelper = repositoryLock.getActiveHelperEvidence(); } catch {}
        let releaseError: unknown;
        try { repositoryReleased = await repositoryLock.releaseAndConfirm(releaseRepositoryLock); }
        catch (error) { repositoryReleased = false; releaseError = error; }
        this.repositoryMutationLock = undefined;
        if (!repositoryReleased) {
          const reason = 'Repository landing helper release was not confirmed; the exact repository domain remains quarantined.' +
            (releaseError ? ' ' + String(releaseError) : '');
          const helper: MeshLockHelperEvidence = {
            ...repositoryHelper,
            channelPath: repositoryHelper?.channelPath || repositoryLock.lockPath + '.owner.json',
            lockPath: repositoryLock.lockPath,
            lockDomain: repositoryDomain,
            reason,
          };
          if (mergeExecution) {
            repositoryReleaseUnconfirmed = { identity: mergeExecution, helper, reason };
            // A revision race is not evidence of exit. The result stays unconfirmed
            // even if the write succeeds, so the controller must enforce it too.
            let evidencePersisted = false;
            try {
              for (let attempt = 0; attempt < 3; attempt++) {
                const current = this.store.reloadTask(threadId);
                const execution = current?.execution;
                if (execution?.version !== 2 || execution.run?.id !== mergeExecution.runId ||
                    execution.operationId !== mergeExecution.operationId || execution.generation !== mergeExecution.generation ||
                    execution.round !== mergeExecution.round || current?.cleanup) break;
                try {
                  await this.store.transitionExecution(threadId, execution.revision, (task) => {
                    const control = task.execution;
                    const run = control?.run;
                    if (control?.version !== 2 || run?.id !== mergeExecution.runId ||
                        control.operationId !== mergeExecution.operationId || control.generation !== mergeExecution.generation ||
                        control.round !== mergeExecution.round || task.cleanup) throw new Error('Repository release run changed.');
                    run.state = 'stopping'; run.unconfirmed = true; run.step = 'repository_lock_release_unconfirmed';
                    // Preserve the target helper until the controller confirms its exit.
                    run.repositoryLockHelper = { ...helper, reason, observedAt: new Date().toISOString() };
                    run.settlementPending = true;
                    if (task.status !== 'paused') {
                      const interruption = { kind: 'error' as const, reason: 'REPOSITORY_LOCK_RELEASE_UNCONFIRMED',
                        at: new Date().toISOString(), by: 'merge_coordinator' };
                      task.interruption = interruption; task.interruptions = [...(task.interruptions || []), interruption];
                    }
                  });
                  evidencePersisted = true;
                  break;
                } catch (error: any) {
                  if (!String(error?.message || error).toLowerCase().includes('revision mismatch') || attempt === 2) break;
                }
              }
            } catch (error) {
              console.error('[MergeCoordinator] Could not reload repository release evidence for ' + threadId + ':', error);
            }
            if (!evidencePersisted) {
              try {
                const file = this.transactionPath(threadId);
                const transaction = this.readTransaction(file);
                const transactionRun = transaction?.recoveryExecutionIdentity || transaction?.executionIdentity;
                const sameTransaction = transaction?.threadId === threadId && transactionRun?.runId === mergeExecution.runId &&
                  transactionRun.operationId === mergeExecution.operationId && transactionRun.generation === mergeExecution.generation &&
                  transactionRun.round === mergeExecution.round;
                if (sameTransaction) this.writeTransaction(file, { ...transaction, repositoryReleaseUnconfirmed });
              } catch (error) {
                console.error('[MergeCoordinator] Could not journal repository release evidence for ' + threadId + ':', error);
              }
            }
          } else {
            const current = this.store.getTask(threadId);
            if (current?.status === 'merging') this.finishBlocked(threadId, reason, startedTargetCommit, sourceCommit);
          }
        }
      }
      const attempt = this.attemptLogs.get(threadId);
      try {
        const latest = this.store.getTask(threadId);
        if (attempt && latest?.status === 'paused') {
          fs.appendFileSync(attempt.path, '\n[cancelled]\n', 'utf8');
          const updated = structuredClone(latest);
          updated.mergeHistory = [...(updated.mergeHistory || []), { id: crypto.randomUUID(), number: (updated.mergeHistory?.length || 0) + 1,
            at: new Date().toISOString(), phase: 'attempt', result: 'cancelled', attemptId: attempt.id }];
          this.store.upsertTask(updated);
        }
      } catch (error) { console.error(`[MergeCoordinator] Could not record cancellation for ${threadId}:`, error); }
      this.attemptLogs.delete(threadId);
      let targetReleased = true;
      if (!externalLease) targetReleased = await this.lock.releaseAndConfirm(release);
      if (!targetReleased || !repositoryReleased) {
        const current = this.store.getTask(threadId);
        if (current?.status === 'merging' && current.execution?.version !== 2) this.finishBlocked(threadId,
          `${targetReleased ? 'Repository' : 'Target'} lock helper exit could not be confirmed; the lock domain remains protected for recovery.`,
          startedTargetCommit, sourceCommit);
      }
      if (repositoryReleaseUnconfirmed) {
        return { status: 'blocked', message: repositoryReleaseUnconfirmed.reason, repositoryReleaseUnconfirmed };
      }
    }
  }

  /** Finish one already-landed transaction under the target and repository locks. */
  private async recoverLandedTransaction(threadId: string, repoPath: string, targetRef: string, sourceCommit: string,
    tx: any, options: { alreadySyncedCommit: string; syncThreadId?: string; recoveryThreadId?: string; message: string; executionIdentity?: { runId: string; operationId: string; generation: number; round: number } }): Promise<MergeResult> {
    if (!this.repositoryMutationLock) throw new Error('Landed transaction recovery requires the repository lock.');
    const file = this.transactionPath(threadId);
    if (options.executionIdentity) {
      const current = this.store.reloadTask(threadId);
      const execution = current?.execution;
      if (execution?.version !== 2 || execution.run?.id !== options.executionIdentity.runId ||
          execution.operationId !== options.executionIdentity.operationId || execution.generation !== options.executionIdentity.generation ||
          execution.round !== options.executionIdentity.round || execution.phase !== 'merge' || current?.status !== 'merging' ||
          execution.run.state === 'stopping' || execution.run.unconfirmed || current.cleanup ||
          current.worktree?.approvedCommit !== sourceCommit || current.worktree.deliveryTarget?.ref !== targetRef ||
          current.worktree.deliveryTarget.repositoryPath !== repoPath) {
        throw new Error('Landed transaction recovery run or target changed before admission.');
      }
      tx.recoveryExecutionIdentity = options.executionIdentity;
      this.writeTransaction(file, tx);
    }
    const stashPhases = ['stash_restoring', 'stash_applied', 'stash_cleanup_started', 'stash_cleanup_prepared',
      'stash_reflog_published', 'stash_ref_published', 'stash_cleanup_rolled_back', 'stash_cleanup_needs_recovery',
      'stash_restored', 'stash_restore_conflict', 'ledger_written'];
    const sync = tx.phase === 'checkout_synced' || stashPhases.includes(tx.phase)
      ? { ok: true, error: '', path: tx.checkoutPath, commit: options.alreadySyncedCommit }
      : await this.syncCheckedOutTarget(repoPath, targetRef, tx.candidateCommit, false, tx.targetOldCommit,
        options.syncThreadId, options.recoveryThreadId);
    if (!sync.ok) {
      this.finishBlocked(threadId, sync.error, tx.targetOldCommit, sourceCommit, sync.path);
      return { status: 'blocked', message: sync.error };
    }
    if (!stashPhases.includes(tx.phase)) { tx.phase = 'checkout_synced'; this.writeTransaction(file, tx); }
    await this.restoreLandingStash(threadId, tx, file);
    if (tx.stashCleanupPending) return await this.finishStashRecoveryPending(threadId, tx);
    const validationStatus = tx.validationPath ? await this.cleanupValidationWorktree(repoPath, threadId, tx.validationPath) : undefined;
    await this.finishMerged(threadId, sync.commit || tx.candidateCommit, tx.targetOldCommit, sync.path,
      tx.validationPath ? this.validationRecord(tx.validationPath, tx.validationCommit, tx.validationResult, validationStatus) : undefined,
      tx.candidateCommit, options.executionIdentity);
    tx.phase = 'ledger_written'; this.writeTransaction(file, tx);
    return { status: 'merged', message: options.message, commit: sync.commit || tx.candidateCommit };
  }

  /** Materialize exactly the tree that passed validation while the target lock is held. */
  private async createValidatedCandidate(threadId: string, scratch: string, validationTree: string,
    targetOldCommit: string, sourceCommit: string): Promise<string> {
    const candidateCommit = await this.loggedGit(threadId, scratch, ['-c', 'user.name=Agent Mesh Bridge', '-c', 'user.email=agent-mesh-bridge@localhost', 'commit-tree', validationTree, '-p', targetOldCommit, '-p', sourceCommit, '-m', `Merge ${threadId}`]);
    if (await this.loggedGit(threadId, scratch, ['rev-parse', `${candidateCommit}^{tree}`]) !== validationTree || await this.loggedGit(threadId, scratch, ['write-tree']) !== validationTree) {
      throw new Error('The recorded validation commit does not match the combined tree that was validated.');
    }
    return candidateCommit;
  }

  private async createLandingStash(threadId: string, tx: any, file: string): Promise<void> {
    const cwd = tx.checkoutPath as string;
    if (!await this.loggedGit(threadId, cwd, ['status', '--porcelain', '--untracked-files=all'])) return;
    tx.stashBefore = (await this.loggedGit(threadId, cwd, ['for-each-ref', '--format=%(objectname)', 'refs/stash'])) || null;
    tx.stashToken = `mesh-landing-${threadId}-${crypto.randomUUID()}`;
    tx.phase = 'stash_creating'; this.writeTransaction(file, tx);
    await this.loggedGit(threadId, cwd, ['-c', 'core.autocrlf=false', 'stash', 'push', '--include-untracked', '-m', tx.stashToken]);
    const matches = this.findLandingStash(cwd, tx.stashToken);
    if (matches.length !== 1 || matches[0].sha === tx.stashBefore) throw new Error('Could not uniquely identify the newly created landing stash.');
    tx.stashSha = matches[0].sha; tx.phase = 'stash_created'; this.writeTransaction(file, tx);
    if (await this.loggedGit(threadId, cwd, ['status', '--porcelain', '--untracked-files=all'])) throw new Error('Target checkout is not clean after creating the landing stash.');
  }

  private listLandingStashes(cwd: string): Array<{ ref: string; sha: string; message: string }> {
    return gitOutput(cwd, ['stash', 'list', '--format=%gd%x09%H%x09%gs']).split(/\r?\n/).filter(Boolean).map((line) => {
      const [ref, sha, ...message] = line.split('\t'); return { ref, sha, message: message.join('\t') };
    });
  }

  private findLandingStash(cwd: string, token: string, entries = this.listLandingStashes(cwd)): Array<{ ref: string; sha: string }> {
    return entries.filter((entry) => entry.message.endsWith(`: ${token}`)).map(({ ref, sha }) => ({ ref, sha }));
  }

  private readStashFilePaths(cwd: string): { commonDir: string; ref: string; reflog: string } | undefined {
    const [format, ...paths] = gitOutput(cwd, ['rev-parse', '--show-ref-format', '--path-format=absolute',
      '--git-common-dir', '--git-path', 'refs/stash', '--git-path', 'logs/refs/stash']).split(/\r?\n/);
    if (format !== 'files') return undefined;
    const [commonDir, ref, reflog] = paths;
    if (paths.length === 3 && paths.every((entry) => path.isAbsolute(entry))) return { commonDir, ref, reflog };
    // Fall back to individual reads if a path contains a newline.
    return {
      commonDir: gitOutput(cwd, ['rev-parse', '--path-format=absolute', '--git-common-dir']),
      ref: gitOutput(cwd, ['rev-parse', '--path-format=absolute', '--git-path', 'refs/stash']),
      reflog: gitOutput(cwd, ['rev-parse', '--path-format=absolute', '--git-path', 'logs/refs/stash']),
    };
  }

  private writeLockedGitFile(file: string, data: Buffer): void {
    const temporary = `${file}.mesh-${crypto.randomUUID()}.lock`;
    const mode = fs.statSync(file).mode & 0o777;
    try {
      const fd = fs.openSync(temporary, 'wx', mode);
      try { fs.writeFileSync(fd, data); fs.fsyncSync(fd); } finally { fs.closeSync(fd); }
      fs.renameSync(temporary, file);
      if (process.platform !== 'win32') { const dir = fs.openSync(path.dirname(file), 'r'); try { fs.fsyncSync(dir); } finally { fs.closeSync(dir); } }
    } finally { try { fs.unlinkSync(temporary); } catch {} }
  }

  private async removeMultipleLandingStash(threadId: string, cwd: string, tx: any, file: string): Promise<boolean> {
    const stashPaths = this.readStashFilePaths(cwd);
    if (!stashPaths) return false;
    const common = fs.realpathSync(stashPaths.commonDir);
    const refPath = path.join(common, 'refs', 'stash');
    const logPath = path.join(common, 'logs', 'refs', 'stash');
    const samePath = (a: string, b: string) => process.platform === 'win32' ? a.toLowerCase() === b.toLowerCase() : a === b;
    if (!samePath(path.resolve(stashPaths.ref), refPath) || !samePath(path.resolve(stashPaths.reflog), logPath)) return false;
    const parse = (data: Buffer, contiguous = true): Array<{ old: string; next: string; tail: string }> => {
      if (data.length > 2 * 1024 * 1024 || !data.length || data[data.length - 1] !== 10) throw new Error('Stash reflog is empty, malformed, or exceeds the cleanup limit.');
      const lines = data.toString('latin1').slice(0, -1).split('\n');
      if (lines.length > 10000) throw new Error('Stash reflog exceeds the cleanup entry limit.');
      const result = lines.map((line) => {
        const match = /^([0-9a-f]+) ([0-9a-f]+) ([^\n]*\t[^\n]*)$/i.exec(line);
        if (!match || match[1].length !== tx.stashSha.length || match[2].length !== tx.stashSha.length) throw new Error('Stash reflog contains an invalid entry.');
        return { old: match[1], next: match[2], tail: match[3] };
      });
      if (contiguous && (!/^0+$/.test(result[0].old) || result.some((entry, index) => index > 0 && entry.old !== result[index - 1].next))) throw new Error('Stash reflog history is not contiguous.');
      return result;
    };
    const encode = (entries: Array<{ old: string; next: string; tail: string }>) => Buffer.from(entries.map((entry) => `${entry.old} ${entry.next} ${entry.tail}\n`).join(''), 'latin1');
    const build = (head: string, before: Buffer) => {
      const entries = parse(before);
      if (entries[entries.length - 1].next !== head) throw new Error('Stash ref and reflog do not agree.');
      const indexes = entries.map((entry, index) => entry.next === tx.stashSha && entry.tail.endsWith(`: ${tx.stashToken}`) ? index : -1).filter((index) => index >= 0);
      if (indexes.length !== 1 || entries.length < 2) throw new Error('Landing stash identity is not unique in a multi-entry reflog.');
      const index = indexes[0]; const removed = entries[index]; entries.splice(index, 1);
      if (index < entries.length) entries[index].old = removed.old;
      return { after: encode(entries), afterRef: entries[entries.length - 1].next };
    };
    const prepare = (head: string, before: Buffer) => {
      const { after, afterRef } = build(head, before);
      tx.stashCleanup = { common, beforeRef: head, afterRef, beforeLog: before.toString('base64'), afterLog: after.toString('base64') };
      // From this point a process interruption can leave either the original or
      // the proposed reflog/ref pair on disk. Publish the recovery intent before
      // the first protected metadata write so pause/delete and tombstone recovery
      // cannot mistake a prepared journal for a completed merge.
      tx.phase = 'stash_cleanup_prepared';
      tx.stashCleanupPending = true;
      tx.stashRestoreError = 'Stash metadata publication was interrupted or is in progress.';
      this.writeTransaction(file, tx);
      return { after, afterRef: tx.stashCleanup.afterRef as string };
    };
    const apply = (head: string) => {
      if (!fs.lstatSync(refPath).isFile() || !fs.lstatSync(logPath).isFile()) throw new Error('Stash ref or reflog is not a regular file.');
      if (fs.statSync(logPath).size > 2 * 1024 * 1024) throw new Error('Stash reflog exceeds the cleanup size limit.');
      const refContents = fs.readFileSync(refPath, 'utf8');
      if (refContents !== `${head}\n` && refContents !== head) throw new Error('Stash ref changed while obtaining its lock.');
      let current = fs.readFileSync(logPath);
      let evidence = tx.stashCleanup;
      if (evidence && !samePath(evidence.common, common)) throw new Error('Stash cleanup repository identity changed.');
      if (evidence && (typeof evidence.beforeLog !== 'string' || typeof evidence.afterLog !== 'string' ||
          evidence.beforeLog.length > 2_796_208 || evidence.afterLog.length > 2_796_208)) throw new Error('Stash cleanup evidence is invalid or exceeds its size limit.');
      let before = evidence ? Buffer.from(evidence.beforeLog, 'base64') : undefined;
      let after = evidence ? Buffer.from(evidence.afterLog, 'base64') : undefined;
      if (!evidence || (before && current.length > before.length && current.subarray(0, before.length).equals(before))) {
        const next = prepare(head, current); evidence = tx.stashCleanup; before = Buffer.from(evidence.beforeLog, 'base64'); after = next.after;
      }
      if (!before || !after) throw new Error('Stash cleanup evidence is missing.');
      const expected = build(evidence.beforeRef, before);
      if (!after.equals(expected.after) || evidence.afterRef !== expected.afterRef) throw new Error('Stash cleanup evidence does not match its original reflog.');
      if (current.equals(before) && head === evidence.beforeRef) {
        this.writeLockedGitFile(logPath, after);
        tx.phase = 'stash_reflog_published'; this.writeTransaction(file, tx);
        current = after;
      }
      if (current.equals(after) && (head === evidence.beforeRef || head === evidence.afterRef)) {
        if (head !== evidence.afterRef) this.writeLockedGitFile(refPath, Buffer.from(`${evidence.afterRef}\n`, 'ascii'));
        tx.phase = 'stash_ref_published'; this.writeTransaction(file, tx);
        return true;
      }
      if (current.length > after.length && current.subarray(0, after.length).equals(after)) {
        const suffix = current.subarray(after.length); const appended = parse(Buffer.concat([Buffer.from(`${'0'.repeat(tx.stashSha.length)} ${evidence.afterRef} mesh <mesh@localhost> 0 +0000\tanchor\n`, 'ascii'), suffix]), false);
        if (appended[1]?.old === evidence.beforeRef && evidence.beforeRef !== evidence.afterRef) appended[1].old = evidence.afterRef;
        if (appended[1]?.old !== evidence.afterRef || appended[appended.length - 1].next !== head || appended.slice(1).some((entry) => entry.next === tx.stashSha && entry.tail.endsWith(`: ${tx.stashToken}`)) || appended.slice(2).some((entry, index) => entry.old !== appended[index + 1].next)) throw new Error('Stash reflog changed in an unrecognizable way after cleanup.');
        this.writeLockedGitFile(logPath, Buffer.concat([after, encode(appended.slice(1))]));
        tx.phase = 'stash_ref_published'; this.writeTransaction(file, tx);
        return true;
      }
      throw new Error('Stash cleanup state changed and cannot be safely reconciled.');
    };
    const lockPath = `${refPath}.lock`;
    const markerRoot = path.join(common, 'agent-mesh-bridge', 'stash-locks');
    const ownsLock = (markerPath: string, marker: string) => {
      const lock = fs.lstatSync(lockPath); const owner = fs.lstatSync(markerPath);
      return lock.isFile() && owner.isFile() && lock.dev === owner.dev && lock.ino === owner.ino && fs.readFileSync(lockPath, 'utf8') === marker;
    };
    const priorLock = tx.stashCleanupLock;
    let markerPath = ''; let marker = ''; let owned = false; let protectOnExit = false;
    if (priorLock) {
      const expectedMarker = path.join(markerRoot, priorLock.token || '');
      if (!/^[0-9a-f-]{36}$/i.test(priorLock.token || '') || !Number.isInteger(priorLock.ownerPid) || priorLock.ownerPid <= 0 || !samePath(priorLock.markerPath || '', expectedMarker)) throw new Error('Stash lock recovery metadata is invalid.');
      if (priorLock.ownerPid !== process.pid) {
        try {
          process.kill(priorLock.ownerPid, 0);
          // The global merge lock proves a live previous owner has handed off this protected recovery.
          if (tx.phase !== 'stash_cleanup_needs_recovery' || !tx.stashCleanupPending) throw new Error('The previous stash cleanup owner is still alive.');
        } catch (failure: any) { if (failure?.code !== 'ESRCH') throw failure; }
      }
      const priorMarker = `mesh-stash-lock ${priorLock.token}\n`;
      try {
        if (fs.existsSync(lockPath)) {
          let ownedByPrior = false;
          try { ownedByPrior = ownsLock(expectedMarker, priorMarker); } catch (failure: any) { if (failure?.code !== 'ENOENT') throw failure; }
          if (ownedByPrior) {
            markerPath = expectedMarker; marker = priorMarker; owned = true; protectOnExit = true;
            priorLock.ownerPid = process.pid; this.writeTransaction(file, tx);
          } else if (fs.readFileSync(lockPath, 'utf8') === priorMarker) throw new Error('Cannot prove ownership of the stale stash lock.');
        }
      } catch (failure: any) { if (failure?.code !== 'ENOENT') throw failure; }
      if (!owned) {
        try { if (fs.readFileSync(expectedMarker, 'utf8') === priorMarker) fs.unlinkSync(expectedMarker); } catch (failure: any) { if (failure?.code !== 'ENOENT') throw failure; }
        delete tx.stashCleanupLock; this.writeTransaction(file, tx);
      }
    }
    if (!owned) {
      const token = crypto.randomUUID();
      fs.mkdirSync(markerRoot, { recursive: true });
      markerPath = path.join(markerRoot, token); marker = `mesh-stash-lock ${token}\n`;
      const fd = fs.openSync(markerPath, 'wx', 0o600);
      try { fs.writeFileSync(fd, marker); fs.fsyncSync(fd); } finally { fs.closeSync(fd); }
      tx.stashCleanupLock = { token, markerPath, ownerPid: process.pid };
      try { this.writeTransaction(file, tx); } catch (failure) { try { fs.unlinkSync(markerPath); } catch {} throw failure; }
    }
    const release = (): boolean => {
      if (owned) {
        try {
          if (fs.existsSync(lockPath)) {
            if (!ownsLock(markerPath, marker)) return false;
            fs.unlinkSync(lockPath);
          }
        } catch { return false; }
      }
      try { if (fs.readFileSync(markerPath, 'utf8') === marker) fs.unlinkSync(markerPath); } catch {}
      owned = false; return true;
    };
    const releaseOnExit = () => { if (!protectOnExit) release(); };
    process.once('exit', releaseOnExit);
    try {
      for (let attempt = 0; !owned && attempt < 100; attempt++) {
        try { fs.linkSync(markerPath, lockPath); owned = true; break; }
        catch (failure: any) {
          if (failure?.code !== 'EEXIST') throw failure;
          if (!this.isMergeStillAllowed(threadId, tx.sourceCommit)) return false;
          await sleep(100);
        }
      }
      if (!owned) return false;
      const head = gitOutput(cwd, ['for-each-ref', '--format=%(objectname)', 'refs/stash']);
      if (!/^[0-9a-f]{40,64}$/i.test(head)) return false;
      try {
        const result = apply(head);
        delete tx.stashCleanupPending; delete tx.stashRestoreError; protectOnExit = false;
        return result;
      } catch (failure) {
        const evidence = tx.stashCleanup;
        if (!evidence) throw failure;
        try {
          if (!samePath(evidence.common, common) || typeof evidence.beforeLog !== 'string' || typeof evidence.afterLog !== 'string' || evidence.beforeLog.length > 2_796_208 || evidence.afterLog.length > 2_796_208) throw new Error('Invalid stash cleanup evidence.');
          const before = Buffer.from(evidence.beforeLog, 'base64'); const after = Buffer.from(evidence.afterLog, 'base64');
          const expected = build(evidence.beforeRef, before);
          if (!after.equals(expected.after) || evidence.afterRef !== expected.afterRef) throw new Error('Stash cleanup evidence does not match its original reflog.');
          const actualLog = fs.readFileSync(logPath); const actualRef = fs.readFileSync(refPath, 'utf8').trim();
          if (actualLog.equals(after) && actualRef === evidence.afterRef) {
            tx.phase = 'stash_ref_published'; delete tx.stashCleanupPending; delete tx.stashRestoreError; this.writeTransaction(file, tx);
            protectOnExit = false; return true;
          }
          if (actualLog.equals(after) && actualRef === evidence.beforeRef && evidence.beforeRef !== evidence.afterRef) {
            protectOnExit = true;
            this.writeLockedGitFile(logPath, before);
            if (!fs.readFileSync(logPath).equals(before) || fs.readFileSync(refPath, 'utf8').trim() !== evidence.beforeRef) throw new Error('Stash reflog rollback could not be verified.');
            tx.phase = 'stash_cleanup_rolled_back'; tx.stashCleanupPending = true; tx.stashRestoreError = String(failure);
            this.writeTransaction(file, tx); protectOnExit = false; return false;
          }
          if (actualLog.equals(before) && actualRef === evidence.beforeRef) throw failure;
          throw new Error('Stash ref and reflog cannot be safely reconciled after publication failure.');
        } catch (recoveryFailure) {
          if (recoveryFailure === failure && !protectOnExit) throw failure;
          protectOnExit = true; tx.phase = 'stash_cleanup_needs_recovery'; tx.stashCleanupPending = true;
          tx.stashRestoreError = `${String(failure)}; rollback: ${String(recoveryFailure)}`;
          try { this.writeTransaction(file, tx); } catch {}
          return false;
        }
      }
    } finally {
      process.removeListener('exit', releaseOnExit);
      if (!protectOnExit) {
        if (!release()) { process.once('exit', releaseOnExit); this.writeTransaction(file, tx); throw new Error('Could not safely release the stash ref lock; recovery metadata was retained.'); }
        delete tx.stashCleanupLock; this.writeTransaction(file, tx);
      }
    }
  }

  private async removeSoleLandingStash(threadId: string, cwd: string, sha: string, token: string, recoverMissingLog = false): Promise<boolean> {
    if (!/^[0-9a-f]{40,64}$/i.test(sha)) throw new Error('Invalid landing stash SHA.');
    const registration = this.executions.begin(threadId, this.store.getTask(threadId)?.currentRound || 0, 'merge-git', cwd);
    let child: ReturnType<typeof spawn>;
    const executable = gitExecutable(this.storageDir);
    try { child = await this.spawnJobIfV2(threadId, executable, ['update-ref', '--stdin'], cwd) ??
      spawn(executable, ['update-ref', '--stdin'], { cwd, windowsHide: true, detached: process.platform !== 'win32' && !!this.repositoryMutationLock, stdio: ['pipe', 'pipe', 'pipe'] }); }
    catch (failure) { this.executions.end(registration); throw failure; }
    const windows = process.platform === 'win32';
    const nativeJobForValidation = this.lock.getNativeJobLease();
    let childBirthId = child.pid && (!windows || nativeJobForValidation) ? getProcessBirthId(child.pid) : undefined;
    let output = ''; let error = ''; let prepared = false; let committed = false;
    const completion = new Promise<boolean>((resolve) => {
      child.stdin!.on('error', (failure) => { error += failure.message; });
      child.stdout!.on('data', (chunk: Buffer) => {
        output += chunk.toString();
        if (!prepared && output.includes('prepare: ok')) {
          prepared = true;
          try {
            const entries = this.listLandingStashes(cwd);
            const matches = this.findLandingStash(cwd, token, entries);
            const stashPaths = this.readStashFilePaths(cwd);
            const reflog = stashPaths && path.resolve(cwd, stashPaths.reflog);
            const rawLog = reflog && fs.existsSync(reflog) ? fs.readFileSync(reflog, 'utf8') : undefined;
            const lines = rawLog?.endsWith('\n') ? rawLog.slice(0, -1).split('\n') : [];
            const line = lines.length === 1 ? lines[0].match(/^([0-9a-f]+) ([0-9a-f]+) [^\n]*\t([^\n]*)$/i) : undefined;
            committed = entries.length === 1 && matches.length === 1 && matches[0].sha === sha &&
              !!line && line[1].length === sha.length && /^0+$/.test(line[1]) && line[2] === sha && line[3].endsWith(`: ${token}`);
            if (recoverMissingLog && stashPaths && rawLog === undefined && entries.length === 0 && matches.length === 0) committed = true;
            child.stdin!.end(committed ? 'commit\n' : 'abort\n');
          } catch (failure) { error = String(failure); child.stdin!.end('abort\n'); }
        }
      });
      child.stderr!.on('data', (chunk: Buffer) => { error += chunk.toString(); });
      // A failed helper start is not a completed removal: keep the outcome
      // pending until the process actually closes.
      child.once('error', (failure) => { error += failure.message; });
      child.once('close', (code) => resolve(code === 0 && committed && output.includes('commit: ok')));
    });
    const timer = setTimeout(() => killProcessTree(child, childBirthId, true), 30_000);
    timer.unref?.();
    try {
      if (!child.pid) throw new Error('Git stash cleanup process has no PID.');
      this.executions.attachChildPid(child.pid, registration);
      const nativeJob = this.lock.getNativeJobLease();
      const birthId = nativeJob ? getProcessBirthId(child.pid) : await this.lock.attachChildPid(child.pid);
      if (windows) {
        if (typeof birthId !== 'string' || childHasExited(child)) throw new Error('Could not verify the Git stash cleanup child identity from the mesh lock helper.');
        childBirthId = birthId;
      }
      if (nativeJob && process.env.MESH_NATIVE_MERGE_WORKER !== '1') {
        const bound = await bindWindowsMergeJob(child, nativeJob);
        if (bound.pid !== child.pid) throw new Error('Native stash cleanup launcher PID changed before controller binding.');
        childBirthId = bound.birthId;
      }
      if (this.repositoryMutationLock && this.repositoryMutationLock !== this.lock) {
        await this.repositoryMutationLock.attachChildPid(child.pid, undefined, childBirthId);
      }
      await this.activeChildPidCallback?.(child.pid, child, childBirthId);
      if (nativeJob && process.env.MESH_NATIVE_MERGE_WORKER !== '1') openWindowsMergeJob(child);
      else startWindowsJob(child);
      child.stdin!.write(`start\noption no-deref\ndelete refs/stash ${sha}\nprepare\n`);
      const removed = await completion;
      if (nativeJob && process.env.MESH_NATIVE_MERGE_WORKER !== '1' && !await finishWindowsMergeJob(child, nativeJob)) throw new Error('Native merge host could not persist the stash cleanup launcher exit receipt.');
      if (!removed && error) {
        const log = this.attemptLogs.get(threadId)?.path;
        if (log) fs.appendFileSync(log, `\n[local stash cleanup] ${error}\n`, 'utf8');
      }
      return removed;
    } catch (failure) { child.stdin!.end(); killProcessTree(child, childBirthId, true); await completion; throw failure; }
    finally {
      clearTimeout(timer); this.lock.detachChildPid(child.pid); this.repositoryMutationLock?.detachChildPid(child.pid);
      this.executions.end(registration);
    }
  }

  private async restoreLandingStash(threadId: string, tx: any, file: string): Promise<boolean> {
    if (!tx.stashToken || tx.phase === 'stash_restored' || tx.phase === 'ledger_written') return true;
    if (tx.phase === 'stash_restore_conflict') return false;
    const cwd = tx.checkoutPath as string;
    const log = this.attemptLogs.get(threadId)?.path;
    let error = '';
    try {
      if (tx.phase === 'stash_restoring') throw new Error('Stash restoration was interrupted; its result is uncertain. The stash and checkout were left untouched.');
      const multiRecovery = ['stash_cleanup_prepared', 'stash_reflog_published', 'stash_ref_published', 'stash_cleanup_rolled_back', 'stash_cleanup_needs_recovery'].includes(tx.phase);
      const alreadyApplied = tx.phase === 'stash_applied' || tx.phase === 'stash_cleanup_started' || multiRecovery;
      const recoveringCleanup = tx.phase === 'stash_cleanup_started';
      const matches = multiRecovery ? [] : this.findLandingStash(cwd, tx.stashToken);
      if (!alreadyApplied) {
        if (matches.length !== 1 || (tx.stashSha && matches[0].sha !== tx.stashSha) || matches[0].sha === tx.stashBefore) throw new Error('The landing stash cannot be uniquely identified.');
        tx.stashSha = matches[0].sha;
        tx.phase = 'stash_restoring'; this.writeTransaction(file, tx);
        if (gitOutput(cwd, ['rev-parse', '--verify', `${matches[0].ref}^{commit}`]) !== tx.stashSha) throw new Error('The landing stash moved before restoration.');
        if (log) fs.appendFileSync(log, `\n[local stash restore] ${matches[0].ref} ${tx.stashSha}\n`, 'utf8');
        await this.loggedGit(threadId, cwd, ['-c', 'core.autocrlf=false', 'stash', 'apply', '--index', tx.stashSha], false, true);
        tx.phase = 'stash_applied'; this.writeTransaction(file, tx);
      }
      if (!multiRecovery) { tx.phase = 'stash_cleanup_started'; this.writeTransaction(file, tx); }
      const currentStashRef = recoveringCleanup && matches.length === 0
        ? gitOutput(cwd, ['for-each-ref', '--format=%(objectname)', 'refs/stash']) : undefined;
      let removed = recoveringCleanup && matches.length === 0 && !currentStashRef;
      const uncertain = recoveringCleanup && matches.length === 0 && !!currentStashRef && currentStashRef !== tx.stashSha;
      if (uncertain) {
        tx.stashCleanupUncertain = true;
        tx.stashRestoreError = 'The stash reflog changed after cleanup started; the cleanup outcome is uncertain and other entries were left untouched.';
      }
      try {
        if (multiRecovery) removed = await this.removeMultipleLandingStash(threadId, cwd, tx, file);
        else if (!removed && !uncertain) {
          removed = await this.removeSoleLandingStash(threadId, cwd, tx.stashSha, tx.stashToken, recoveringCleanup);
          if (!removed && (!recoveringCleanup || matches.length === 1)) removed = await this.removeMultipleLandingStash(threadId, cwd, tx, file);
        }
      } catch (failure) {
        tx.stashRestoreError = `Stash cleanup failed: ${String(failure)}`;
        if (tx.stashCleanup && !tx.stashCleanupPending) {
          try { removed = await this.removeMultipleLandingStash(threadId, cwd, tx, file); }
          catch (recoveryFailure) { tx.stashCleanupUncertain = true; tx.stashRestoreError += `; recovery: ${String(recoveryFailure)}`; }
        }
      }
      if (multiRecovery && !removed && !tx.stashCleanupPending) {
        tx.phase = 'stash_cleanup_needs_recovery'; tx.stashCleanupPending = true;
        tx.stashRestoreError ||= 'Stash metadata recovery could not be confirmed; its journal was retained.';
        this.writeTransaction(file, tx);
      }
      if (tx.stashCleanupPending) return false;
      tx.stashRetained = !removed;
      if (removed) { delete tx.stashRestoreError; delete tx.stashCleanupUncertain; }
      if (!removed && !tx.stashRestoreError) tx.stashRestoreError = 'The restored stash was retained because the reflog contains other entries or its identity could not be verified under the Git ref lock.';
      tx.phase = 'stash_restored'; this.writeTransaction(file, tx);
      if (log) fs.appendFileSync(log, removed ? '[local stash restore] completed; stash removed\n' : `[local stash restore] applied; ${tx.stashSha} retained: ${tx.stashRestoreError}\n`, 'utf8');
      return true;
    } catch (failure) {
      if (tx.stashCleanupPending) throw failure;
      if (tx.phase === 'stash_restored' && !tx.stashRetained) throw failure;
      error = String(failure);
    }
    tx.phase = 'stash_restore_conflict'; tx.stashRestoreError = error; this.writeTransaction(file, tx);
    if (log) fs.appendFileSync(log, `\n[local stash restore] ${error}\n`, 'utf8');
    return false;
  }

  private async readCheckoutState(cwd: string, threadId?: string): Promise<{ head: string; dirty: boolean; unstagedOrUntracked: boolean }> {
    const args = ['status', '--porcelain=v2', '--branch', '--no-ahead-behind', '-z', '--untracked-files=all'];
    const output = threadId ? await this.loggedGit(threadId, cwd, args, true) : gitOutput(cwd, args);
    const records = output.split('\0');
    const oidHeader = '# branch.oid ';
    let head = '';
    let dirty = false;
    let unstagedOrUntracked = false;
    for (let index = 0; index < records.length; index++) {
      const record = records[index];
      if (record.startsWith(oidHeader)) head = record.slice(oidHeader.length);
      if (!record || record.startsWith('# ')) continue;
      dirty = true;
      const [kind, xy, submodule] = record.split(' ', 3);
      const dirtySubmodule = submodule?.startsWith('S') && (submodule[2] === 'M' || submodule[3] === 'U');
      if ((kind !== '1' && kind !== '2') || xy?.[1] !== '.' || dirtySubmodule) {
        unstagedOrUntracked = true;
      }
      // A rename's original path occupies the next NUL-delimited field.
      if (kind === '2') index++;
    }
    if (!/^[0-9a-f]{40}(?:[0-9a-f]{24})?$/i.test(head)) throw new Error(`Git checkout ${cwd} has no valid committed HEAD.`);
    return { head, dirty, unstagedOrUntracked };
  }

  private async syncCheckedOutTarget(repoPath: string, targetRef: string, commit: string, preflight = false, previousCommit?: string,
    threadId?: string, recoveryThreadId?: string): Promise<{ ok: boolean; error: string; path?: string; commit?: string }> {
    const run = (cwd: string, args: string[]) => threadId ? this.loggedGit(threadId, cwd, args) :
      this.repositoryMutationLock ? this.loggedRepositoryRecoveryGit(recoveryThreadId || 'recovery', cwd, args) : Promise.resolve(gitOutput(cwd, args));
    const head = (cwd: string) => run(cwd, ['rev-parse', '--verify', 'HEAD^{commit}']);
    const targetCommit = await run(repoPath, ['rev-parse', '--verify', `${targetRef}^{commit}`]);
    const rows = (await run(repoPath, ['worktree', 'list', '--porcelain'])).split(/\r?\n\r?\n/);
    const row = rows.map((value) => ({ value, branch: value.match(/^branch (.+)$/m)?.[1], worktree: value.match(/^worktree (.+)$/m)?.[1] }))
      .find((item) => item.branch === targetRef);
    if (preflight) {
      if (!row?.worktree) return { ok: true, error: '', commit: targetCommit };
      if (!fs.existsSync(row.worktree)) return { ok: false, error: `Target branch ${targetRef} is registered at missing worktree ${row.worktree}; restore or remove that worktree registration, then retry merge.` };
      if (targetCommit !== previousCommit || await head(row.worktree) !== targetCommit) return { ok: false, path: row.worktree, commit: targetCommit, error: `Target branch ${targetRef} changed before landing.` };
      return { ok: true, error: '', path: row.worktree, commit: targetCommit };
    }
    if (targetCommit !== commit) {
      try { await run(repoPath, ['merge-base', '--is-ancestor', commit, targetCommit]); }
      catch { return { ok: false, path: row?.worktree, error: `Target branch ${targetRef} moved to unrelated commit ${targetCommit}; the bridge did not report this task as delivered.` }; }
    }
    if (!row?.worktree) return { ok: true, error: '', commit: targetCommit };
    if (!fs.existsSync(row.worktree)) return { ok: false, error: `Target branch ${targetRef} is registered at missing worktree ${row.worktree}; restore or remove that worktree registration, then retry merge.` };
    const checkout = await this.readCheckoutState(row.worktree, threadId);
    if (checkout.head === targetCommit && !checkout.dirty) return { ok: true, error: '', path: row.worktree, commit: targetCommit };
    const stagedTree = previousCommit && await run(row.worktree, ['write-tree']);
    const indexIsPriorTarget = !!previousCommit && stagedTree === await run(repoPath, ['rev-parse', `${previousCommit}^{tree}`]);
    if (!previousCommit || !indexIsPriorTarget || checkout.unstagedOrUntracked) return { ok: false, path: row.worktree, error: `Target checkout ${row.worktree} no longer matches the pre-merge target; preserve or inspect its files, then retry. The bridge did not overwrite local changes.` };
    try {
      await run(row.worktree, ['read-tree', '-u', '-m', previousCommit, targetCommit]);
      const latestTarget = await run(repoPath, ['rev-parse', '--verify', `${targetRef}^{commit}`]);
      const synced = latestTarget === targetCommit ? await this.readCheckoutState(row.worktree, threadId) : undefined;
      if (!synced || synced.head !== latestTarget || synced.dirty) {
        return { ok: false, path: row.worktree, error: `Target branch ${targetRef} changed while its checkout was synchronizing; inspect ${row.worktree} and retry. The task was not marked completed.` };
      }
    } catch (error) { return { ok: false, path: row.worktree, error: `Could not safely synchronize checked-out target ${targetRef} at ${row.worktree}: ${String(error)}. The bridge did not discard local files.` }; }
    return { ok: true, error: '', path: row.worktree, commit: targetCommit };
  }

  private recordValidation(threadId: string, validationPath: string, commit: string | undefined, status: 'passed' | 'failed' | 'cancelled' | 'cleaned' | 'present', result?: 'passed' | 'failed' | 'cancelled'): void {
    const current = this.store.getTask(threadId); if (!current?.worktree) return;
    const thread = structuredClone(current);
    thread.worktree!.validation = { path: validationPath, commit, status, result, updatedAt: new Date().toISOString() };
    if (thread.status === 'completed' || thread.status === 'failed') thread.finalSummary = undefined;
    thread.updatedAt = new Date().toISOString(); this.store.upsertTask(thread);
  }

  private async cleanupValidationWorktree(repoPath: string, threadId: string, validationPath: string): Promise<'cleaned' | 'present'> {
    const candidate = path.resolve(validationPath);
    const allowedRoots = [path.resolve(this.storageDir, 'merge-worktrees')];
    const thread = this.store.getTask(threadId);
    if (thread?.artifactDir) allowedRoots.push(path.resolve(taskValidationDir(thread.artifactDir)));
    const allowed = allowedRoots.some((root) => candidate.startsWith(`${root}${path.sep}`));
    if (!allowed || !path.basename(candidate).startsWith(`${threadId}-`)) return 'present';
    const status = await this.removeValidationWorktree(repoPath, candidate, threadId) ? 'cleaned' : 'present';
    this.recordValidation(threadId, candidate, undefined, status);
    return status;
  }

  private async removeValidationWorktree(repoPath: string, validationPath: string, threadId: string): Promise<boolean> {
    try {
      if (fs.existsSync(validationPath)) await this.loggedGit(threadId, repoPath, ['worktree', 'remove', '--force', validationPath]);
      const registered = (await this.loggedGit(threadId, repoPath, ['worktree', 'list', '--porcelain'])).split(/\r?\n/).some((line) => line === `worktree ${validationPath}`);
      return !fs.existsSync(validationPath) && !registered;
    } catch { return false; }
  }

  private validationRecord(validationPath: string, commit: string | undefined, result?: 'passed' | 'failed' | 'cancelled', status: 'cleaned' | 'present' = 'present'): NonNullable<DelegationThread['worktree']>['validation'] {
    return { path: validationPath, commit, status, result, updatedAt: new Date().toISOString() };
  }

  private async finishStashRecoveryPending(threadId: string, tx: any): Promise<MergeResult> {
    const current = this.store.getTask(threadId);
    const message = `Stash metadata cleanup requires recovery (${tx.phase}): ${tx.stashRestoreError || 'publication was interrupted'}`;
    if (!current?.worktree) return { status: 'blocked', message };
    const thread = structuredClone(current); const worktree = thread.worktree!; const at = new Date().toISOString();
    let landedTarget: string | undefined;
    try {
      const repo = requireDeliveryTarget(worktree).repositoryPath;
      const ref = requireDeliveryTarget(worktree).ref;
      const target = gitOutput(repo, ['rev-parse', '--verify', `${ref}^{commit}`]);
      if (target !== tx.candidateCommit) gitOutput(repo, ['merge-base', '--is-ancestor', tx.candidateCommit, target]);
      landedTarget = target;
    } catch {}
    if (thread.execution?.version !== 2 && thread.status !== 'paused') thread.status = 'reviewing';
    const pendingIntegration = { ...worktree.integration, phase: 'blocked' as const, sourceCommit: tx.sourceCommit, candidateCommit: tx.candidateCommit,
      targetOldCommit: tx.targetOldCommit, targetPath: tx.checkoutPath, stashRecoveryPending: true, stashRecoveryLockHeld: tx.phase === 'stash_cleanup_needs_recovery',
      ...(landedTarget ? { targetCommit: landedTarget, mergedCommit: tx.candidateCommit } : {}),
      stashRestore: { status: 'stash_cleanup_uncertain', sha: tx.stashSha, error: tx.stashRestoreError }, error: message, updatedAt: at };
    const pendingHistory = [...(thread.mergeHistory || []), { id: crypto.randomUUID(), number: (thread.mergeHistory?.length || 0) + 1,
      at, phase: 'stash_cleanup', result: 'pending', error: message, errorCode: 'STASH_CLEANUP_PENDING', attemptId: this.attemptLogs.get(threadId)?.id }];
    worktree.integration = pendingIntegration;
    thread.mergeHistory = pendingHistory;
    thread.summary.lastOutputSnippet = message; thread.updatedAt = at;
    if (thread.execution?.version === 2) {
      // Ordinary upsertTask intentionally ignores persisted V2 records. Keep
      // the active merge run intact and publish only recovery evidence through
      // the task's revision-checked execution transition.
      const expected = thread.execution;
      const runId = expected.run?.id;
      if (!runId || expected.phase !== 'merge' || thread.status !== 'merging' || thread.cleanup) {
        throw new Error(`Cannot record landed stash recovery for ${threadId} without its active v2 merge run.`);
      }
      for (let attempt = 0; attempt < 3; attempt++) {
        const fresh = this.store.reloadTask(threadId);
        if (fresh?.execution?.version !== 2 || fresh.execution.run?.id !== runId ||
            fresh.execution.operationId !== expected.operationId || fresh.execution.generation !== expected.generation ||
            fresh.execution.phase !== 'merge' || fresh.status !== 'merging' || fresh.cleanup) {
          throw new Error(`Cannot record landed stash recovery for ${threadId}: v2 merge identity changed.`);
        }
        try {
          await this.store.transitionExecution(threadId, fresh.execution.revision, (latest) => {
            if (latest.execution?.version !== 2 || latest.execution.run?.id !== runId ||
                latest.execution.operationId !== expected.operationId || latest.execution.generation !== expected.generation ||
                latest.execution.phase !== 'merge' || latest.status !== 'merging' || latest.cleanup) {
              throw new Error(`Cannot record landed stash recovery for ${threadId}: v2 merge identity changed.`);
            }
            latest.worktree!.integration = pendingIntegration;
            latest.mergeHistory = pendingHistory;
            latest.summary.lastOutputSnippet = message;
          });
          break;
        } catch (error: any) {
          if (attempt === 2 || !String(error?.message || error).includes('revision mismatch')) throw error;
        }
      }
    } else this.store.upsertTask(thread);
    return landedTarget ? { status: 'merged', message: `The merge is landed, but ${message}`, commit: tx.candidateCommit } : { status: 'blocked', message };
  }

  private finishBlocked(threadId: string, reason: string, targetOldCommit: string, sourceCommit: string, targetPath?: string, resolutionPath?: string): void {
    const current = this.store.getTask(threadId); if (!current?.worktree) return;
    const thread = structuredClone(current);
    thread.status = 'reviewing';
    if (resolutionPath) { thread.worktree!.mergeResolutionPath = resolutionPath; thread.worktree!.mergeResolutionSourceCommit = sourceCommit; }
    thread.worktree!.integration = { ...thread.worktree!.integration, phase: 'blocked', error: reason, targetOldCommit, targetPath, sourceCommit, updatedAt: new Date().toISOString() };
    if (thread.worktree!.approvedCommit) {
      const code = /uncommitted|dirty|no longer matches/i.test(reason) ? 'DIRTY_CHECKOUT' : /update-ref|cannot lock ref|expected/i.test(reason) ? 'CAS_FAILED' :
        /permission|denied|unauthori[sz]ed/i.test(reason) ? 'PERMISSION' : /target.*(?:advanced|changed|moved)/i.test(reason) ? 'TARGET_MOVED' : 'BLOCKED';
      const budget = noteMergeFailure(thread, 'blocked', code, reason);
      thread.mergeHistory = [...(thread.mergeHistory || []), { id: crypto.randomUUID(), number: (thread.mergeHistory?.length || 0) + 1,
        at: new Date().toISOString(), phase: 'blocked', result: 'failed', error: reason.slice(-5000), errorCode: code,
        targetRef: requireDeliveryTarget(thread.worktree!).ref, targetOldCommit, candidateCommit: sourceCommit,
        candidateTree: this.attemptLogs.get(threadId)?.candidateTree, attemptId: this.attemptLogs.get(threadId)?.id, ...budget }];
    }
    thread.summary.lastOutputSnippet = reason; thread.updatedAt = new Date().toISOString(); this.store.upsertTask(thread);
    if (thread.worktree!.approvedCommit && thread.status === 'reviewing') {
      const timer = setTimeout(() => {
        const latest = this.store.getTask(threadId);
        if (latest?.status === 'reviewing' && latest.worktree?.integration?.phase === 'blocked') this.requestReview?.(latest);
      }, 0);
      timer.unref();
    }
  }

  private async spawnValidationChild(
    threadId: string, step: ValidationStep, cwd: string, env: NodeJS.ProcessEnv,
  ): Promise<{ child: ReturnType<typeof spawn>; start?: () => void | Promise<void>; validationScope?: WindowsJobBinding }> {
    const nativeJob = this.lock.getNativeJobLease();
    if (process.platform !== 'win32' || !nativeJob || process.env.MESH_NATIVE_MERGE_WORKER !== '1') {
      return this.spawnMergeChild(threadId, step.command, step.args, cwd, env, step.needsShell);
    }

    // The outer Job supervises the merge worker. A nested Job lets the worker
    // stop and account for just this validation subtree, including a cmd.exe
    // wrapper's descendants, while it records the validation failure.
    const directory = path.join(taskArtifactBase(threadId, this.storageDir, this.store.getTask(threadId)?.artifactDir), 'worker_log');
    const validationScope = reserveWindowsProcessScope(directory, { ...nativeJob.identity, launchId: crypto.randomUUID() });
    const child = spawnWindowsJob(step.command, step.args, { cwd, env, shell: step.needsShell,
      windowsHide: true, stdio: ['ignore', 'pipe', 'pipe'] }, directory, getProcessBirthId(process.pid) || '', undefined, validationScope);
    return { child, start: () => startWindowsJob(child), validationScope };
  }

  private async validate(cwd: string, repositoryPath: string, threadId: string, sourceCommit: string): Promise<{ ok: boolean; error: string }> {
    const strategy = readValidationStrategy(cwd);
    if (!strategy.ok) {
      const logPath = this.attemptLogs.get(threadId)?.path;
      if (logPath) fs.appendFileSync(logPath, `Validation strategy failed: ${strategy.error}\n`, 'utf8');
      return { ok: false, error: strategy.error };
    }
    const registration = this.executions.begin(threadId, this.store.getTask(threadId)?.currentRound || 0, 'merge-validation', cwd);
    const sourceModules = path.join(repositoryPath, 'node_modules');
    const scratchModules = path.join(cwd, 'node_modules');
    let linkedModules = false;
    try {
    if (strategy.kind === 'package-scripts' && fs.existsSync(sourceModules) && !fs.existsSync(scratchModules)) {
      try { fs.symlinkSync(sourceModules, scratchModules, process.platform === 'win32' ? 'junction' : 'dir'); linkedModules = true; }
      catch (error: any) { return { ok: false, error: `Could not expose the installed project dependencies to the temporary validation worktree: ${error?.message || error}` }; }
    }
    for (const step of strategy.steps) {
      const pathKey = Object.keys(process.env).find((key) => key.toLowerCase() === 'path') || 'PATH';
      const binPath = path.join(repositoryPath, 'node_modules', '.bin');
      const searchPath = [binPath, ...validationNodeDirs(), process.env[pathKey] || '']
        .filter((entry) => !!entry)
        .join(path.delimiter);
      const env = { ...process.env, [pathKey]: searchPath };
      delete env.MESH_NATIVE_MERGE_WORKER;
      const logPath = this.attemptLogs.get(threadId)?.path;
      const timeoutMs = step.label === 'npm test' ? this.validationTestTimeoutMs ?? step.timeoutMs : step.timeoutMs;
      const timeoutMinutes = timeoutMs / 60_000;
      if (logPath) fs.appendFileSync(logPath, `\n$ ${step.command} ${step.args.join(' ')}\n${step.label} timeout: ${timeoutMinutes} minutes\n`, 'utf8');
      const { child, start, validationScope } = await this.spawnValidationChild(threadId, step, cwd, env);
      const windows = process.platform === 'win32';
      let childBirthId = (!windows || validationScope) && child.pid ? getProcessBirthId(child.pid) : undefined;
      let output = '';
      let trackingError: Error | undefined;
      try { this.executions.attachChildPid(child.pid, registration); }
      catch (error) { trackingError = error as Error; killProcessTree(child, childBirthId, true); }
      let resolveResult!: (result: { code: number | null; output: string }) => void;
      const resultPromise = new Promise<{ code: number | null; output: string }>((resolve) => { resolveResult = resolve; });
      const record = (chunk: Buffer) => {
        output = (output + chunk.toString()).slice(-8192);
        if (logPath) try { fs.appendFileSync(logPath, chunk); } catch (error) { trackingError = error as Error; killProcessTree(child, childBirthId, true); }
      };
      child.stdout!.on('data', record);
      child.stderr!.on('data', record);
      let timedOut = false;
      let escalatedStop: Promise<void> | undefined;
      const escalateValidationStop = () => escalatedStop ??= (async () => {
        record(Buffer.from('Validation Job exit unconfirmed; stopping the original native merge Job.\n'));
        if (!await this.lock.stopNativeJobSubtree()) {
          record(Buffer.from('Native merge Job exit unconfirmed; retaining merge protection.\n'));
        }
      })();
      const timer = setTimeout(() => {
        timedOut = true;
        if (validationScope) {
          record(Buffer.from(step.label + ' reached its deadline; stopping the validation Job.\n'));
          void stopWindowsJob(validationScope, 2 * CHILD_ACK_TIMEOUT_MS).then(async stopped => {
            if (!stopped) await escalateValidationStop();
          }).catch(error => { trackingError = error as Error; });
          return;
        }
        if (windowsJobOf(child)) {
          killProcessTree(child, childBirthId, true);
          return;
        }
        child.kill('SIGTERM');
        setTimeout(() => child.kill('SIGKILL'), 5_000).unref();
      }, timeoutMs);
      timer.unref?.();
      child.on('close', (code) => { clearTimeout(timer); resolveResult({ code, output }); });
      // Spawn/pipe failure is not proof of exit: stop the tree and let `close`
      // settle the result so the lock is not detached under a live process.
      child.on('error', (error) => {
        if (!trackingError) trackingError = error;
        killProcessTree(child, childBirthId, true);
      });
      const cancelled = () => !this.isMergeStillAllowed(threadId, sourceCommit);
      const nativeJob = this.lock.getNativeJobLease();
      if (validationScope && !trackingError) {
        try {
          if (!child.pid || !childBirthId || !await waitWindowsProcessScopeBound(validationScope, child.pid, childBirthId)) {
            throw new Error('Native validation Job launcher did not publish its exact binding.');
          }
          this.executions.attachChildPid(child.pid, registration, childBirthId, validationScope);
        } catch (error) {
          trackingError = error as Error;
          killProcessTree(child, childBirthId, true);
        }
      }
      if (nativeJob && process.env.MESH_NATIVE_MERGE_WORKER !== '1' && child.pid) {
        const bound = await bindWindowsMergeJob(child, nativeJob);
        if (bound.pid !== child.pid) throw new Error('Native validation launcher PID changed before controller binding.');
        childBirthId = bound.birthId;
      }
      if (windows && !trackingError && !nativeJob) {
        try {
          const birthId = await this.lock.attachChildPid(child.pid, cancelled);
          if (child.pid && !childHasExited(child)) {
            if (typeof birthId === 'string') childBirthId = birthId;
            else if (!await Promise.race([resultPromise.then(() => true), sleep(100).then(() => false)])) {
              throw new Error('Mesh lock helper could not identify a validation child that had not closed.');
            }
          }
        } catch (error) {
          trackingError = error as Error;
          if (child.pid && !childHasExited(child)) {
            childBirthId = getProcessBirthId(child.pid);
            killProcessTree(child, childBirthId, true);
          }
        }
      }
      try { if (!windows && !trackingError) await this.lock.attachChildPid(child.pid, cancelled); }
      catch (error) { trackingError = error as Error; killProcessTree(child, childBirthId, true); }
      try {
        if (child.pid && !trackingError && (!windows || nativeJob || (childBirthId && !childHasExited(child)))) {
          await this.activeChildPidCallback?.(child.pid, child, childBirthId);
        }
      }
      catch (error: any) {
        trackingError = error as Error;
        if (error?.code !== 'CHILD_BINDING_IN_PROGRESS') killProcessTree(child, childBirthId, true);
      }
      if (start && !trackingError) {
        try { await start(); }
        catch (error) { trackingError = error as Error; killProcessTree(child, childBirthId, true); }
      }
      else if (start) child.stdin?.end();
      const result = await resultPromise;
      if (validationScope && !windowsJobFinished(validationScope)) {
        await escalateValidationStop();
        throw new Error('Native validation Job exited without a matching terminal receipt.');
      }
      if (nativeJob && process.env.MESH_NATIVE_MERGE_WORKER !== '1' && !await finishWindowsMergeJob(child, nativeJob)) trackingError = trackingError || new Error('Native merge host could not persist the validation launcher exit receipt.');
      this.lock.detachChildPid(child.pid);
      const code = trackingError ? -1 : result.code;
      if (timedOut) {
        const message = `${step.label} timed out after ${timeoutMinutes} minutes (exit ${code})`;
        if (logPath) fs.appendFileSync(logPath, `\n${message}\n`, 'utf8');
        return { ok: false, error: `${message}: ${trackingError?.message || result.output}` };
      }
      if (logPath) fs.appendFileSync(logPath, `\n${step.label} ${code === 0 ? 'passed' : `failed (exit ${code})`}\n`, 'utf8');
      if (code !== 0) return { ok: false, error: `${step.label} failed (exit ${code}): ${trackingError?.message || result.output}` };
      if (!this.isMergeStillAllowed(threadId, sourceCommit)) return { ok: false, error: 'Task was paused or deleted during combined validation.' };
    }
    return { ok: true, error: '' };
    } finally {
      if (linkedModules) { try { fs.unlinkSync(scratchModules); } catch {} }
      this.executions.end(registration);
    }
  }

  private isMergeStillAllowed(threadId: string, sourceCommit: string): boolean {
    const latest = this.store.getTask(threadId);
    return !!latest && (latest.status === 'merging' || (latest.status === 'queued' && latest.queuePhase === 'merge')) && latest.worktree?.approvedCommit === sourceCommit;
  }

  private markNeedsReview(thread: DelegationThread, reason: string): void {
    thread = structuredClone(thread);
    thread.status = 'reviewing'; thread.worktree!.approvedCommit = undefined;
    thread.worktree!.integration = { phase: 'ready', error: reason, updatedAt: new Date().toISOString() };
    thread.summary.lastOutputSnippet = reason; thread.updatedAt = new Date().toISOString(); this.store.upsertTask(thread);
    const timer = setTimeout(() => {
      const latest = this.store.getTask(thread.threadId);
      if (latest?.status === 'reviewing') this.requestReview?.(latest);
    }, 0);
    timer.unref();
  }

  private finishMergeFailure(threadId: string, phase: MergeFailurePhase, error: string, targetOldCommit: string, sourceCommit: string, conflictFiles?: string[], resolutionPath?: string): MergeResult {
    const current = this.store.getTask(threadId);
    if (!current?.worktree || !this.isMergeStillAllowed(threadId, sourceCommit)) {
      return { status: 'stale', message: 'Task changed before its merge failure could be recorded.' };
    }
    const worktree = current.worktree;
    const at = new Date().toISOString();
    const number = (current.mergeHistory?.length || 0) + 1;
    const safeId = threadId.replace(/[^A-Za-z0-9_-]/g, '_');
    const dir = path.join(taskArtifactBase(current.threadId, this.storageDir, current.artifactDir), 'merge_log');
    const attempt = this.attemptLogs.get(threadId);
    let logPath = current.execution?.version === 2 ? attempt?.path : undefined;
    let logFileNumber = logPath ? attempt?.logFileNumber : undefined;
    if (!logPath) {
      try {
        ({ logPath, logFileNumber } = createMergeLog(dir, safeId, number, `${phase}: ${error}\n`));
      } catch { logPath = undefined; }
    }
    const review: MergeFailureReview = {
      phase, sourceCommit, targetOldCommit, resolutionPath, history: {
        id: crypto.randomUUID(), number, at, phase, result: 'failed', attemptId: attempt?.id,
        error: error.slice(-5000), errorCode: phase === 'conflict' ? 'CONFLICT' : 'VALIDATION_FAILED', logPath, logFileNumber, exitCode: phase === 'conflict' ? 1 : Number(error.match(/exit\s+(-?\d+)/i)?.[1] || -1), targetRef: requireDeliveryTarget(worktree).ref,
        targetOldCommit, candidateCommit: sourceCommit, candidateTree: attempt?.candidateTree || worktree.approvedSnapshot?.tree, conflictFiles,
      },
    };
    const file = this.transactionPath(threadId);
    if (current.execution?.version === 2) {
      // The run owner records the handoff only after the merge subtree and lock are settled.
      this.writeTransaction(file, { threadId, sourceCommit, targetOldCommit, phase, error, conflictFiles, at });
      return { status: phase, message: error, review };
    }
    const thread = structuredClone(current);
    thread.status = 'reviewing';
    recordMergeFailureReview(thread, thread.worktree!, review, error);
    this.store.upsertTask(thread);
    this.writeTransaction(file, { threadId, sourceCommit, targetOldCommit, phase, error, conflictFiles, at: new Date().toISOString() });
    const timer = setTimeout(() => {
      const latest = this.store.getTask(threadId);
      if (latest && (latest.status === 'reviewing' || (latest.status === 'merging' && latest.worktree?.mergeResolutionPath === resolutionPath))) this.requestReview?.(latest);
    }, 0);
    timer.unref();
    return { status: phase, message: error };
  }

  private async finishMerged(threadId: string, commit: string, targetOldCommit?: string, targetPath?: string, validation?: NonNullable<DelegationThread['worktree']>['validation'], mergedCommit = commit, executionIdentity?: { runId: string; operationId: string; generation: number; round: number }): Promise<void> {
    const current = this.store.getTask(threadId); if (!current?.worktree) return;
    const thread = structuredClone(current);
    const worktree = thread.worktree!;
    const tx = this.readTransaction(this.transactionPath(threadId));
    const stashRestore = tx?.stashToken ? { status: tx.stashCleanupUncertain ? 'stash_cleanup_uncertain' : tx.stashRetained && tx.phase === 'stash_restored' ? 'stash_restored_retained' : tx.phase, sha: tx.stashSha, error: tx.stashRestoreError } : undefined;
    if (thread.mergeControl) thread.mergeControl = { ...thread.mergeControl, revision: thread.mergeControl.revision + 1, failureFingerprint: undefined, consecutiveRetries: 0 };
    if (this.attemptLogs.has(threadId) && targetOldCommit && !(thread.mergeHistory || []).some((entry) => entry.mergedCommit === mergedCommit)) {
      const repo = requireDeliveryTarget(worktree).repositoryPath;
      const changedFiles = (this.isMergeStillAllowed(threadId, worktree.approvedCommit || '')
        ? await this.loggedGit(threadId, repo, ['diff', '--name-status', `${targetOldCommit}..${mergedCommit}`])
        : gitOutput(repo, ['diff', '--name-status', `${targetOldCommit}..${mergedCommit}`])).split(/\r?\n/).filter(Boolean);
      const number = (thread.mergeHistory?.length || 0) + 1;
      thread.mergeHistory = [...(thread.mergeHistory || []), { id: crypto.randomUUID(), number, at: new Date().toISOString(),
        phase: 'merged', result: 'merged', targetRef: requireDeliveryTarget(worktree).ref, targetOldCommit,
        targetCommit: commit, sourceCommit: worktree.approvedSnapshot?.sourceCommit, candidateCommit: worktree.approvedCommit, candidateTree: this.attemptLogs.get(threadId)?.candidateTree || worktree.approvedSnapshot?.tree, mergedCommit, changedFiles, exitCode: 0, attemptId: this.attemptLogs.get(threadId)?.id }];
    }
    if (stashRestore && !(thread.mergeHistory || []).some((entry) => entry.phase === 'stash_restore' && entry.attemptId === this.attemptLogs.get(threadId)?.id)) {
      thread.mergeHistory = [...(thread.mergeHistory || []), { id: crypto.randomUUID(), number: (thread.mergeHistory?.length || 0) + 1,
        at: new Date().toISOString(), phase: 'stash_restore', result: stashRestore.status, error: stashRestore.error, attemptId: this.attemptLogs.get(threadId)?.id }];
    }
    if (thread.execution?.version !== 2) thread.status = 'completed'; worktree.integration = { ...worktree.integration, phase: 'merged', targetOldCommit, targetCommit: commit, targetPath, mergedCommit, stashRecoveryPending: false, landingRecoveryPending: false, stashRecoveryLockHeld: false, stashRestore, error: undefined, updatedAt: new Date().toISOString() };
    if (worktree.deliveryTarget) worktree.deliveryTarget.checkoutPath = targetPath;
    if (validation) worktree.validation = validation;
    if (thread.execution?.version !== 2) worktree.mergePending = false; thread.updatedAt = new Date().toISOString();
    if (thread.execution?.version === 2) {
      const expected = thread.execution;
      const expectedRunId = expected.run?.id;
      if (!expectedRunId || expected.phase !== 'merge' || !executionIdentity ||
          executionIdentity.runId !== expectedRunId || executionIdentity.operationId !== expected.operationId ||
          executionIdentity.generation !== expected.generation || executionIdentity.round !== expected.round ||
          tx?.sourceCommit !== worktree.approvedCommit || (tx.targetRef && tx.targetRef !== worktree.deliveryTarget?.ref) ||
          (tx.repositoryPath && tx.repositoryPath !== worktree.deliveryTarget?.repositoryPath)) {
        throw new Error(`Cannot record merged task ${threadId}: transaction identity changed.`);
      }
      for (let attempt = 0; attempt < 3; attempt++) {
        const fresh = this.store.reloadTask(threadId);
        if (fresh?.execution?.version !== 2 || fresh.execution.run?.id !== expectedRunId ||
            fresh.execution.operationId !== expected.operationId || fresh.execution.generation !== expected.generation ||
            fresh.execution.round !== expected.round || fresh.execution.run.state === 'stopping' || fresh.execution.run.unconfirmed ||
            fresh.execution.phase !== 'merge' || fresh.status !== 'merging' || fresh.cleanup) {
          throw new Error(`Cannot finalize merged task ${threadId}: v2 merge identity changed.`);
        }
        try {
          await this.store.transitionExecution(threadId, fresh.execution.revision, (current) => {
            if (current.execution?.version !== 2 || current.execution.run?.id !== expectedRunId ||
                current.execution.operationId !== expected.operationId || current.execution.generation !== expected.generation ||
                current.execution.round !== expected.round || current.execution.run.state === 'stopping' || current.execution.run.unconfirmed ||
                current.execution.phase !== 'merge' || current.status !== 'merging' || current.cleanup ||
                current.worktree?.approvedCommit !== worktree.approvedCommit ||
                current.worktree?.deliveryTarget?.ref !== worktree.deliveryTarget?.ref ||
                current.worktree?.deliveryTarget?.repositoryPath !== worktree.deliveryTarget?.repositoryPath) {
              throw new Error(`Cannot finalize merged task ${threadId}: v2 merge identity changed.`);
            }
            current.mergeControl = thread.mergeControl;
            current.mergeHistory = thread.mergeHistory;
            const latestWorktree = current.worktree!;
            latestWorktree.integration = { ...latestWorktree.integration!, phase: 'merging', targetOldCommit, targetCommit: commit, targetPath, mergedCommit,
              stashRecoveryPending: false, landingRecoveryPending: false, stashRecoveryLockHeld: false, stashRestore, error: undefined, updatedAt: thread.updatedAt };
            if (latestWorktree.deliveryTarget) latestWorktree.deliveryTarget.checkoutPath = targetPath;
            if (validation) latestWorktree.validation = validation;
          });
          break;
        } catch (error: any) {
          if (attempt === 2 || !String(error?.message || error).includes('revision mismatch')) throw error;
        }
      }
    } else this.store.upsertTask(thread);
  }

  /** Read a quarantine journal left when the run ledger could not be updated. */
  public pendingRepositoryRelease(threadId: string): RepositoryReleaseUnconfirmed | undefined {
    const tx = this.readTransaction(this.transactionPath(threadId));
    return tx?.threadId === threadId ? tx.repositoryReleaseUnconfirmed : undefined;
  }

  /** Verified landed transaction for the originating run; settlement remains with the controller. */
  public async getLandedRunEvidence(threadId: string, identity: { runId: string; operationId?: string; generation?: number; round?: number }): Promise<{
    sourceCommit: string; mergedCommit: string; targetOldCommit: string; targetCommit: string;
    targetRef: string; repositoryPath: string; targetPath?: string;
  } | undefined> {
    const tx = this.readTransaction(this.transactionPath(threadId));
    const pending = tx?.repositoryReleaseUnconfirmed;
    if (pending?.identity?.runId === identity.runId && pending.identity.operationId === identity.operationId &&
        pending.identity.generation === identity.generation && pending.identity.round === identity.round) return undefined;
    const thread = this.store.reloadTask(threadId);
    const target = thread?.worktree?.deliveryTarget;
    const original = tx?.recoveryExecutionIdentity || tx?.executionIdentity;
    if (!tx || tx.threadId !== threadId || !['stash_restored', 'ledger_written'].includes(tx.phase) ||
        !target || !tx.sourceCommit || tx.sourceCommit !== thread?.worktree?.approvedCommit ||
        !tx.candidateCommit || !tx.targetOldCommit ||
        (tx.targetRef && tx.targetRef !== target.ref) || (tx.repositoryPath && tx.repositoryPath !== target.repositoryPath) ||
        !original || original.runId !== identity.runId || original.operationId !== identity.operationId ||
        original.generation !== identity.generation || original.round !== identity.round) return undefined;
    try {
      const targetCommit = gitOutput(target.repositoryPath, ['rev-parse', '--verify', target.ref + '^{commit}']);
      if (targetCommit !== tx.candidateCommit) gitOutput(target.repositoryPath, ['merge-base', '--is-ancestor', tx.candidateCommit, targetCommit]);
      return { sourceCommit: tx.sourceCommit, mergedCommit: tx.candidateCommit, targetOldCommit: tx.targetOldCommit,
        targetCommit, targetRef: target.ref, repositoryPath: target.repositoryPath, targetPath: tx.checkoutPath };
    } catch { return undefined; }
  }

  /** True when the target ref contains a candidate whose ledger write is pending. */
  public async hasLandedCandidate(threadId: string): Promise<boolean> {
    const tx = this.readTransaction(this.transactionPath(threadId));
    const thread = this.store.getTask(threadId);
    if (!tx?.candidateCommit || !thread?.worktree?.deliveryTarget) return false;
    try {
      const run = (args: string[]) => Promise.resolve(gitOutput(thread.worktree!.repositoryPath!, args));
      const head = await run(['rev-parse', '--verify', `${thread.worktree.deliveryTarget.ref}^{commit}`]);
      if (head === tx.candidateCommit) return true;
      try { await run(['merge-base', '--is-ancestor', tx.candidateCommit, head]); return true; } catch { return false; }
    } catch { return false; }
  }

  /** Durable stash journal proof used when the task-ledger pending CAS is exhausted. */
  public hasPendingStashCleanupJournal(threadId: string): boolean {
    const tx = this.readTransaction(this.transactionPath(threadId));
    return tx?.threadId === threadId && (tx.stashCleanupPending === true ||
      // Older transactions could publish the reflog phase before setting the
      // boolean. That phase proves metadata publication is only half complete.
      tx.phase === 'stash_reflog_published' ||
      // A worker can exit immediately after the target CAS, before recording
      // checkout synchronization or stash restoration. The original landing
      // stash is still part of the unfinished transaction and must be
      // recovered under the next merge lease rather than settled as complete.
      (['stash_created', 'validated', 'ref_updated', 'checkout_synced', 'stash_restoring', 'stash_applied',
        'stash_cleanup_started', 'stash_cleanup_prepared', 'stash_ref_published', 'stash_cleanup_rolled_back',
        'stash_cleanup_needs_recovery'].includes(tx.phase)));
  }

  public getLandedPendingStashRecovery(threadId: string): {
    phase: string;
    sourceCommit: string;
    candidateCommit: string;
    targetOldCommit: string;
    targetRef: string;
    targetCommit: string;
    checkoutPath?: string;
    stashSha: string;
    error: string;
    stashRecoveryLockHeld: boolean;
    executionIdentity?: { runId: string; operationId: string; generation: number; round: number };
  } | undefined {
    const tx = this.readTransaction(this.transactionPath(threadId));
    const thread = this.store.reloadTask(threadId);
    const worktree = thread?.worktree;
    const landedButUnsettled = tx && [
      'validated', 'stash_created', 'ref_updated', 'checkout_synced', 'stash_restoring', 'stash_applied',
      'stash_cleanup_started', 'stash_cleanup_prepared', 'stash_reflog_published', 'stash_ref_published',
      'stash_cleanup_rolled_back', 'stash_cleanup_needs_recovery', 'stash_restore_conflict',
    ].includes(tx.phase);
    if (!tx || tx.threadId !== threadId ||
        !(tx.stashCleanupPending === true || tx.phase === 'stash_reflog_published' || landedButUnsettled) ||
        !tx.candidateCommit || !tx.sourceCommit || !tx.targetOldCommit || !worktree?.approvedCommit ||
        tx.sourceCommit !== worktree.approvedCommit || !worktree.deliveryTarget) return undefined;
    try {
      const { repositoryPath, ref } = requireDeliveryTarget(worktree);
      const targetCommit = gitOutput(repositoryPath, ['rev-parse', '--verify', `${ref}^{commit}`]);
      if (targetCommit !== tx.candidateCommit) gitOutput(repositoryPath, ['merge-base', '--is-ancestor', tx.candidateCommit, targetCommit]);
      return {
        phase: String(tx.phase), sourceCommit: tx.sourceCommit, candidateCommit: tx.candidateCommit,
        targetOldCommit: tx.targetOldCommit, targetRef: ref, targetCommit, checkoutPath: tx.checkoutPath,
        stashSha: tx.stashSha || '', error: tx.stashRestoreError || 'Landing transaction remains incomplete.',
        stashRecoveryLockHeld: tx.phase === 'stash_cleanup_needs_recovery',
        executionIdentity: tx.executionIdentity,
      };
    } catch { return undefined; }
  }

  private transactionPath(threadId: string): string { return path.join(this.storageDir, 'merge-transactions', `${threadId}.json`); }
  private readTransaction(file: string): any { try { return JSON.parse(fs.readFileSync(file, 'utf8')); } catch { return undefined; } }
  private writeTransaction(file: string, value: unknown): void {
    writeMergeTransaction(file, value, (this as any).__transactionRename);
  }
}
