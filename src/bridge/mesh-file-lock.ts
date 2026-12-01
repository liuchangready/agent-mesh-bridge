import * as crypto from 'crypto';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { spawn } from 'child_process';
import { WindowsTaskLock, windowsMeshMutexName } from './windows-process-helper';
import { getProcessBirthId, probeProcessIdentity, probeProcessIdentityAsync } from './platform';
import { requestWindowsMergeHost } from './windows-merge-host';
import { bindWindowsMergeJob, finishWindowsMergeJob, openWindowsMergeJob, spawnWindowsMergeJob } from './windows-job';

const sleep = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));
const CHILD_ACK_TIMEOUT_MS = 10_000;
export interface NativeMergeRunIdentity {
  threadId: string;
  runId: string;
  operationId: string;
  generation: number;
  deliveryTarget: { branch: string; ref: string; repositoryPath: string; checkoutPath?: string; baseCommit?: string };
}
const lockPathKey = (value: string): string => {
  const resolved = path.resolve(value);
  return process.platform === 'win32' ? resolved.toLowerCase() : resolved;
};

export interface MeshLockHelperEvidence {
  pid?: number;
  birthId?: string;
  channelPath: string;
  reason?: string;
  native?: { mutexName: string; token: string; statePath: string; jobName: string; hostPid: number; hostBirthId: string; identity: NativeMergeRunIdentity };
}

export class MeshLockAcquisitionError extends Error {
  constructor(
    message: string,
    public readonly certainty: 'not_acquired' | 'unconfirmed',
    public readonly helper: MeshLockHelperEvidence,
    options?: ErrorOptions,
  ) {
    super(message, options);
    this.name = 'MeshLockAcquisitionError';
  }
}

function hasCompleteNativeReleaseReceipt(receipt: any): boolean {
  const proof = receipt?.releaseProof;
  const run = receipt?.run;
  const proofRun = proof?.run;
  const target = run?.deliveryTarget;
  const completeRun = typeof run?.threadId === 'string' && !!run.threadId && typeof run?.runId === 'string' && !!run.runId &&
    typeof run?.operationId === 'string' && !!run.operationId && Number.isSafeInteger(run?.generation) && run.generation > 0 &&
    typeof target?.branch === 'string' && !!target.branch && target.ref === `refs/heads/${target.branch}` &&
    typeof target?.repositoryPath === 'string' && path.isAbsolute(target.repositoryPath);
  const sameRun = !!run && !!proofRun && run.threadId === proofRun.threadId && run.runId === proofRun.runId &&
    run.operationId === proofRun.operationId && run.generation === proofRun.generation &&
    run.deliveryTarget?.branch === proofRun.deliveryTarget?.branch && run.deliveryTarget?.ref === proofRun.deliveryTarget?.ref &&
    run.deliveryTarget?.repositoryPath === proofRun.deliveryTarget?.repositoryPath &&
    run.deliveryTarget?.checkoutPath === proofRun.deliveryTarget?.checkoutPath &&
    run.deliveryTarget?.baseCommit === proofRun.deliveryTarget?.baseCommit;
  return completeRun && receipt?.version === 2 && receipt?.state === 'released' && typeof receipt?.mutexName === 'string' &&
    typeof receipt?.token === 'string' && !!receipt.token && typeof receipt?.jobName === 'string' && !!receipt.jobName &&
    Number.isSafeInteger(receipt?.hostPid) && typeof receipt?.hostBirthId === 'string' && !!receipt.hostBirthId &&
    proof?.token === receipt.token && proof?.mutexName === receipt.mutexName && proof?.jobName === receipt.jobName &&
    proof?.hostPid === receipt.hostPid && proof?.hostBirthId === receipt.hostBirthId &&
    proof?.subtreeExitConfirmed === true && proof?.activeProcesses === 0 && sameRun &&
    Array.isArray(receipt?.launchers) && receipt.launchers.every((launcher: any) => launcher?.state === 'finished' &&
      Number.isSafeInteger(launcher?.pid) && typeof launcher?.birthId === 'string' && !!launcher.birthId &&
      launcher?.jobName === receipt.jobName && typeof launcher?.id === 'string' && !!launcher.id &&
      typeof launcher?.prefix === 'string' && path.isAbsolute(launcher.prefix));
}

function readOptionalText(filePath: string): string | undefined {
  try { return fs.readFileSync(filePath, 'utf8'); }
  catch (error: any) {
    if (error?.code === 'ENOENT') return undefined;
    throw error;
  }
}

interface MeshLockLease {
  token: string;
  helper: import('child_process').ChildProcess;
  helperPid?: number;
  helperBirthId?: string;
  channelPath: string;
  childAcks: Map<number, { resolve: (birthId?: string) => void; reject: (error: Error) => void; timer: NodeJS.Timeout; timeout: NodeJS.Timeout }>;
  childBirthIds: Map<number, string>;
  detachedChildren: Set<number>;
  releasePromise?: Promise<boolean>;
}

interface NativeMeshLockLease {
  token: string;
  mutexName: string;
  statePath: string;
  jobName: string;
  hostPid: number;
  hostBirthId: string;
  identity: NativeMergeRunIdentity;
  releaseError?: string;
  releasePromise?: Promise<boolean>;
}

interface NativeCleanupLockLease {
  token: string;
  mutexName: string;
  statePath: string;
  jobName: string;
  hostPid: number;
  hostBirthId: string;
  identity: { threadId: string; cleanupToken: string; ownerPid: number; ownerBirthId: string; storageDir: string; tombstonePath: string };
}

export function buildPosixLockHelperCommand(lockPath: string, channelPath: string, tryOnly = false): { command: string; args: string[] } {
  const script = `use Fcntl qw(:flock);
use Time::HiRes qw(usleep);
open my $f, ">>", $ARGV[0] or die $!;
$channel = $ARGV[1];
if ($ARGV[2]) {
  if (!flock($f, LOCK_EX|LOCK_NB)) { open my $busy, ">", "$channel.busy"; print $busy "busy"; close $busy; exit 0; }
} else { flock($f, LOCK_EX) or die $!; }
$|=1;
open my $ready, ">", "$channel.ready" or die $!;
print $ready "ready";
close $ready;
print "LOCKED\\n";
my @children;
my $release=0;
while(!$release){
  my $line=<STDIN>;
  if(!defined $line){$release=1;last}
  if($line=~/^RELEASE/){$release=1}
  elsif($line=~/^CHILD (\\d+)/){push @children,$1;open my $ack, ">", "$channel.child.$1" or die $!;print $ack "tracked";close $ack;print "CHILD-TRACKED $1\\n"}
  elsif($line=~/^EXIT (\\d+)/){my $pid=$1;@children=grep{$_!=$pid}@children}
}
while(@children){@children=grep{kill(0,$_)}@children;usleep(100000)}
unlink "$channel.ready";
unlink glob "$channel.child.*"`;
  return { command: 'perl', args: tryOnly ? ['-e', script, lockPath, channelPath, '1'] : ['-e', script, lockPath, channelPath] };
}

/**
 * The mesh-wide merge lock path for a given bridge home.
 *
 * The real home (`~/.agent-mesh-bridge`) owns the one shared lock that
 * serializes merges across every process. Any other home — a test fixture, a
 * task's isolated storage — must use its own lock inside that directory:
 * otherwise every isolated fixture in a concurrently executed test file
 * contends for the single global lock and blocks for the full held duration.
 */
export function meshMergeLockPath(storageDir: string): string {
  const meshHome = path.join(os.homedir(), '.agent-mesh-bridge');
  let resolved: string | undefined;
  try {
    resolved = path.resolve(storageDir);
    if (resolved === path.resolve(meshHome)) {
      return path.join(os.homedir(), '.agent-mesh-bridge', 'merge.lock');
    }
  } catch {}
  return path.join(resolved || storageDir, 'merge.lock');
}

export class MeshFileLock {
  private static readonly locallyHeldPaths = new Set<string>();
  readonly lockPath: string;
  private activeLease?: MeshLockLease;
  private activeNativeLease?: NativeMeshLockLease;
  private activeNativeCleanupLease?: NativeCleanupLockLease;
  private activeWindowsTaskLock?: { lock: WindowsTaskLock; release: () => Promise<void> };
  constructor(lockPath = path.join(os.homedir(), '.agent-mesh-bridge', 'merge.lock')) {
    this.lockPath = lockPath;
  }

  public async acquireWindowsCleanupLock(identity: { threadId: string; cleanupToken: string; ownerPid: number; ownerBirthId: string; storageDir: string; tombstonePath: string }): Promise<(() => Promise<void>) | undefined> {
    if (process.platform !== 'win32') throw new Error('Native Windows cleanup lock is only available on Windows.');
    if (!identity.threadId || !identity.cleanupToken || !identity.ownerPid || !identity.ownerBirthId || !path.isAbsolute(identity.storageDir) ||
        !path.isAbsolute(identity.tombstonePath) || path.resolve(identity.tombstonePath) !== path.resolve(identity.storageDir, 'deleted_tasks.log')) {
      throw new MeshLockAcquisitionError('Protected Git cleanup requires a complete durable tombstone cleanup identity.', 'unconfirmed', { channelPath: this.lockPath });
    }
    fs.mkdirSync(path.dirname(this.lockPath), { recursive: true });
    const token = crypto.randomUUID();
    const mutexName = windowsMeshMutexName(this.lockPath);
    const indexPath = `${this.lockPath}.native-host.json`;
    const statePath = path.join(`${this.lockPath}.native-receipts`, `${token}.json`);
    const cleanupIdentity = identity as unknown as Record<string, unknown>;
    const acquired = await requestWindowsMergeHost('cleanup-acquire', mutexName, token, 5_000, statePath, cleanupIdentity, undefined, indexPath);
    if (acquired.status === 'busy') return undefined;
    if (acquired.status !== 'acquired' || !acquired.hostPid || !acquired.hostBirthId || !acquired.jobName) {
      throw new MeshLockAcquisitionError(`Native Windows cleanup lock is unconfirmed: ${acquired.error || acquired.status}.`, 'unconfirmed', { channelPath: statePath });
    }
    const lease: NativeCleanupLockLease = { token, mutexName, statePath, jobName: acquired.jobName, hostPid: acquired.hostPid,
      hostBirthId: acquired.hostBirthId, identity };
    this.activeNativeCleanupLease = lease;
    return async () => {
      if (this.activeNativeCleanupLease !== lease) throw new MeshLockAcquisitionError('Native cleanup lease identity changed before release.', 'unconfirmed', { channelPath: statePath });
      const reply = await requestWindowsMergeHost('cleanup-release', mutexName, token, CHILD_ACK_TIMEOUT_MS, statePath, cleanupIdentity, undefined, indexPath,
        { pid: lease.hostPid, birthId: lease.hostBirthId });
      const released = reply.status === 'released' && reply.activeProcesses === 0 && reply.subtreeExitConfirmed === true;
      if (!released) throw new MeshLockAcquisitionError('Native Windows cleanup host did not persist an exact release receipt; Git assets must remain retained.', 'unconfirmed', { pid: lease.hostPid, birthId: lease.hostBirthId, channelPath: statePath });
      this.activeNativeCleanupLease = undefined;
    };
  }

  /** Run Git cleanup under the active cleanup lease and inside its native Job Object subtree. */
  public async runWindowsCleanupChild(identity: NativeCleanupLockLease['identity'], command: string, args: readonly string[], cwd: string, receiptDirectory: string): Promise<void> {
    const lease = this.activeNativeCleanupLease;
    if (!lease || lease.identity.threadId !== identity.threadId || lease.identity.cleanupToken !== identity.cleanupToken ||
        lease.identity.ownerPid !== identity.ownerPid || lease.identity.ownerBirthId !== identity.ownerBirthId || lease.identity.storageDir !== identity.storageDir ||
        lease.identity.tombstonePath !== identity.tombstonePath) {
      throw new MeshLockAcquisitionError('Git cleanup child does not match the active tombstone lease.', 'unconfirmed', { channelPath: this.lockPath });
    }
    const nativeLease = { mutexName: lease.mutexName, token: lease.token, statePath: lease.statePath, jobName: lease.jobName,
      hostPid: lease.hostPid, hostBirthId: lease.hostBirthId, identity: lease.identity as unknown as NativeMergeRunIdentity };
    const launcher = await spawnWindowsMergeJob(command, args, { cwd, windowsHide: true, stdio: ['ignore', 'pipe', 'pipe'] },
      receiptDirectory, getProcessBirthId(process.pid) || '', nativeLease);
    let stdout = ''; let stderr = '';
    launcher.stdout?.setEncoding('utf8'); launcher.stderr?.setEncoding('utf8');
    launcher.stdout?.on('data', (chunk: string) => { stdout += chunk; });
    launcher.stderr?.on('data', (chunk: string) => { stderr = (stderr + chunk).slice(-8_000); });
    try {
      await bindWindowsMergeJob(launcher, nativeLease);
      openWindowsMergeJob(launcher);
      const result = await new Promise<{ code: number | null; signal: NodeJS.Signals | null; error?: Error }>((resolve, reject) => {
        let spawnError: Error | undefined;
        launcher.once('error', (error) => { spawnError = error; });
        launcher.once('close', (code, signal) => resolve({ code, signal, error: spawnError }));
      });
      const finished = await finishWindowsMergeJob(launcher, nativeLease);
      if (!finished) throw new MeshLockAcquisitionError('Cleanup launcher exit was not confirmed by the native Job host.', 'unconfirmed', { pid: launcher.pid, channelPath: lease.statePath });
      if (result.error || result.code !== 0) {
        throw new Error(`Protected Git cleanup exited ${result.code ?? result.signal ?? 'unknown'}${result.error ? `: ${result.error.message}` : ''}${stderr ? `: ${stderr.trim()}` : ''}${stdout ? `\n${stdout.trim()}` : ''}`);
      }
    } catch (error) {
      if (launcher.exitCode === null && launcher.signalCode === null) {
        try { launcher.kill(); } catch {}
      }
      throw error;
    }
  }

  get isHeld(): boolean {
    return Boolean(this.activeLease || this.activeNativeLease || this.activeNativeCleanupLease || this.activeWindowsTaskLock);
  }

  public hasLocalOwner(): boolean {
    const key = lockPathKey(this.lockPath);
    return MeshFileLock.locallyHeldPaths.has(key);
  }

  public getActiveHelperEvidence(): MeshLockHelperEvidence | undefined {
    const lease = this.activeLease;
    if (this.activeNativeLease) {
      const native = this.activeNativeLease;
      return { pid: native.hostPid, birthId: native.hostBirthId, channelPath: native.statePath, reason: native.releaseError,
        native: { mutexName: native.mutexName, token: native.token, statePath: native.statePath, jobName: native.jobName,
          hostPid: native.hostPid, hostBirthId: native.hostBirthId, identity: native.identity } };
    }
    return lease ? { pid: lease.helperPid, birthId: lease.helperBirthId, channelPath: lease.channelPath } : undefined;
  }

  public confirmHelperExit(evidence: MeshLockHelperEvidence): boolean {
    if (evidence.native) {
      try {
        const receipt = JSON.parse(fs.readFileSync(evidence.native.statePath, 'utf8'));
        const proof = receipt?.releaseProof;
        const sameRun = (left: any, right: any) => left?.threadId === right?.threadId && left?.runId === right?.runId &&
          left?.operationId === right?.operationId && left?.generation === right?.generation &&
          left?.deliveryTarget?.branch === right?.deliveryTarget?.branch && left?.deliveryTarget?.ref === right?.deliveryTarget?.ref &&
          left?.deliveryTarget?.repositoryPath === right?.deliveryTarget?.repositoryPath && left?.deliveryTarget?.checkoutPath === right?.deliveryTarget?.checkoutPath &&
          left?.deliveryTarget?.baseCommit === right?.deliveryTarget?.baseCommit;
        const sameIdentity = sameRun(receipt?.run, evidence.native.identity) && sameRun(proof?.run, evidence.native.identity);
        return hasCompleteNativeReleaseReceipt(receipt) && receipt?.mutexName === evidence.native.mutexName &&
          receipt?.token === evidence.native.token && receipt?.jobName === evidence.native.jobName && receipt?.hostPid === evidence.native.hostPid &&
          receipt?.hostBirthId === evidence.native.hostBirthId && proof?.token === receipt.token && proof?.jobName === receipt.jobName &&
          proof?.hostPid === receipt.hostPid && proof?.hostBirthId === receipt.hostBirthId && proof?.subtreeExitConfirmed === true &&
          proof?.activeProcesses === 0 && sameIdentity;
      } catch { return false; }
    }
    if (!evidence.pid || !evidence.birthId) return false;
    const state = probeProcessIdentity(evidence.pid, evidence.birthId);
    if (state !== 'exited') return false;
    const released = readOptionalText(`${evidence.channelPath}.released`)?.trim().split(':');
    if (released && (Number(released[0]) !== evidence.pid || released[1] !== evidence.birthId)) return false;
    // Exact helper process exit releases the OS mutex/flock even if it crashed
    // before publishing the optional acknowledgement file.
    return true;
  }

  /** Return immutable native Job exit evidence only after the full exact receipt check. */
  public confirmedNativeJobExitProof(evidence: MeshLockHelperEvidence): Record<string, unknown> | undefined {
    if (!evidence.native || !this.confirmHelperExit(evidence)) return undefined;
    try {
      const receipt = JSON.parse(fs.readFileSync(evidence.native.statePath, 'utf8'));
      return {
        mutexName: receipt.mutexName, token: receipt.token, jobName: receipt.jobName,
        hostPid: receipt.hostPid, hostBirthId: receipt.hostBirthId,
        run: structuredClone(receipt.run), releaseProof: structuredClone(receipt.releaseProof),
      };
    } catch { return undefined; }
  }

  dispose(): void {
    if (this.activeWindowsTaskLock) {
      const active = this.activeWindowsTaskLock;
      void active.release().finally(() => {
        if (this.activeWindowsTaskLock === active) this.activeWindowsTaskLock = undefined;
        MeshFileLock.locallyHeldPaths.delete(lockPathKey(this.lockPath));
      });
    }
    if (this.activeNativeLease) {
      const lease = this.activeNativeLease;
      if (!lease.releasePromise) lease.releasePromise = this.releaseNativeLease(lease);
      void lease.releasePromise.then((ok) => { if (ok && this.activeNativeLease === lease) { this.activeNativeLease = undefined; MeshFileLock.locallyHeldPaths.delete(lockPathKey(this.lockPath)); } });
    }
    if (this.activeLease) {
      const lease = this.activeLease;
      lease.releasePromise = this.waitForLeaseRelease(lease);
      this.signalRelease(lease);
      MeshFileLock.locallyHeldPaths.delete(lockPathKey(this.lockPath));
      this.activeLease = undefined;
    }
  }

  /** Release the specific acquired lease and wait for its OS helper to exit. */
  public async releaseAndConfirm(
    release: (() => void) | undefined,
    timeoutMs: number = CHILD_ACK_TIMEOUT_MS,
  ): Promise<boolean> {
    if (!release) return true;
    const native = this.activeNativeLease;
    if (native) {
      try { release(); } catch { return false; }
      const pending = native.releasePromise;
      if (!pending) return false;
      const confirmed = await Promise.race([pending, new Promise<boolean>((resolve) => { const timer = setTimeout(() => resolve(false), timeoutMs); timer.unref?.(); })]);
      if (confirmed && this.activeNativeLease === native) { this.activeNativeLease = undefined; MeshFileLock.locallyHeldPaths.delete(lockPathKey(this.lockPath)); }
      return confirmed;
    }

    const windowsTask = this.activeWindowsTaskLock;
    if (windowsTask) {
      try { release(); } catch { return false; }
      let timer: NodeJS.Timeout | undefined;
      const confirmed = await Promise.race([windowsTask.release().then(() => true, () => false), new Promise<boolean>((resolve) => {
        timer = setTimeout(() => resolve(false), timeoutMs); timer.unref?.();
      })]);
      if (timer) clearTimeout(timer);
      if (confirmed && this.activeWindowsTaskLock === windowsTask) {
        this.activeWindowsTaskLock = undefined;
        MeshFileLock.locallyHeldPaths.delete(lockPathKey(this.lockPath));
      }
      return confirmed;
    }

    const lease = this.activeLease;
    try { release(); } catch { return false; }
    if (!lease) return false;
    const pending = lease.releasePromise;
    if (!pending) return false;
    let timer: NodeJS.Timeout | undefined;
    const timeout = new Promise<boolean>((resolve) => {
      timer = setTimeout(() => resolve(false), timeoutMs);
      timer.unref?.();
    });
    const confirmed = await Promise.race([pending, timeout]);
    if (timer) clearTimeout(timer);
    if (!confirmed) return false;
    try {
      const owner = JSON.parse(fs.readFileSync(`${this.lockPath}.owner.json`, 'utf8'));
      return owner?.token !== lease.token;
    } catch (error: any) {
      return error?.code === 'ENOENT';
    }
  }

  public getNativeJobLease(): { mutexName: string; token: string; statePath: string; jobName: string; hostPid: number; hostBirthId: string; identity: NativeMergeRunIdentity } | undefined {
    const lease = this.activeNativeLease;
    return lease ? { mutexName: lease.mutexName, token: lease.token, statePath: lease.statePath, jobName: lease.jobName,
      hostPid: lease.hostPid, hostBirthId: lease.hostBirthId, identity: lease.identity } : undefined;
  }

  /** Bind a short-lived merge worker to the already-owned native Job lease. */
  public adoptNativeJobLease(lease: { mutexName: string; token: string; statePath: string; jobName: string; hostPid: number; hostBirthId: string; identity: NativeMergeRunIdentity }): void {
    if (process.platform !== 'win32' || this.activeNativeLease || this.activeLease || !lease.token || !lease.jobName || !lease.hostBirthId) {
      throw new MeshLockAcquisitionError('Cannot adopt an absent, conflicting, or unverified native merge lease.', 'unconfirmed', { channelPath: lease.statePath });
    }
    const receipt = JSON.parse(fs.readFileSync(lease.statePath, 'utf8'));
    const proofMatches = receipt?.state === 'active' && receipt?.mutexName === lease.mutexName && receipt?.token === lease.token &&
      receipt?.jobName === lease.jobName && receipt?.hostPid === lease.hostPid && receipt?.hostBirthId === lease.hostBirthId &&
      receipt?.run?.runId === lease.identity.runId && receipt?.run?.operationId === lease.identity.operationId &&
      receipt?.run?.generation === lease.identity.generation && receipt?.run?.threadId === lease.identity.threadId;
    if (!proofMatches) throw new MeshLockAcquisitionError('Native merge worker lease receipt does not match its durable run identity.', 'unconfirmed', { channelPath: lease.statePath });
    this.activeNativeLease = { ...lease };
    MeshFileLock.locallyHeldPaths.add(lockPathKey(this.lockPath));
  }

  /** Stop and confirm the complete shared native Job subtree without releasing its mutex. */
  public async stopNativeJobSubtree(timeoutMs = CHILD_ACK_TIMEOUT_MS): Promise<boolean> {
    const lease = this.activeNativeLease;
    if (!lease) return false;
    try {
      // The host uses a bounded 10s Job/launcher completion window. Leave a
      // separate response margin so the local RPC cannot time out just before
      // the host persists exact process-handle exit evidence.
      const reply = await requestWindowsMergeHost('stop', lease.mutexName, lease.token, Math.max(timeoutMs + 5_000, 15_000), lease.statePath,
        lease.identity as unknown as Record<string, unknown>, undefined, undefined,
        { pid: lease.hostPid, birthId: lease.hostBirthId });
      if (reply.status !== 'stopped' || reply.activeProcesses !== 0 || reply.subtreeExitConfirmed !== true) {
        lease.releaseError = reply.error || `Native Job stop was not confirmed (${reply.status}).`;
        return false;
      }
      const receipt = JSON.parse(fs.readFileSync(lease.statePath, 'utf8'));
      const sameRun = (left: any, right: any) => left?.threadId === right?.threadId && left?.runId === right?.runId &&
        left?.operationId === right?.operationId && left?.generation === right?.generation &&
        left?.deliveryTarget?.branch === right?.deliveryTarget?.branch && left?.deliveryTarget?.ref === right?.deliveryTarget?.ref &&
        left?.deliveryTarget?.repositoryPath === right?.deliveryTarget?.repositoryPath &&
        left?.deliveryTarget?.checkoutPath === right?.deliveryTarget?.checkoutPath && left?.deliveryTarget?.baseCommit === right?.deliveryTarget?.baseCommit;
      const matches = receipt?.version === 2 && receipt?.state === 'active' && receipt?.mutexName === lease.mutexName &&
        receipt?.token === lease.token && receipt?.hostPid === lease.hostPid && receipt?.hostBirthId === lease.hostBirthId &&
        receipt?.jobName === lease.jobName && sameRun(receipt?.run, lease.identity) && Array.isArray(receipt?.launchers) &&
        receipt.launchers.every((launcher: any) => launcher?.state === 'finished' && launcher?.jobName === lease.jobName &&
          Number.isSafeInteger(launcher?.pid) && typeof launcher?.birthId === 'string' && !!launcher.birthId);
      if (!matches) { lease.releaseError = 'Native Job stop was acknowledged without a matching durable launcher exit receipt.'; return false; }
      lease.releaseError = undefined;
      return true;
    } catch (error) { lease.releaseError = (error as Error)?.message || String(error); return false; }
  }

  private async releaseNativeLease(lease: NativeMeshLockLease): Promise<boolean> {
    try {
      const reply = await requestWindowsMergeHost('release', lease.mutexName, lease.token, CHILD_ACK_TIMEOUT_MS, lease.statePath,
        lease.identity as unknown as Record<string, unknown>, undefined, undefined,
        { pid: lease.hostPid, birthId: lease.hostBirthId });
      if (reply.status !== 'released') { lease.releaseError = reply.error || `Native host rejected release with status ${reply.status}.`; return false; }
      const confirmed = this.confirmHelperExit({ pid: lease.hostPid, birthId: lease.hostBirthId, channelPath: lease.statePath,
        native: { mutexName: lease.mutexName, token: lease.token, statePath: lease.statePath, jobName: lease.jobName,
          hostPid: lease.hostPid, hostBirthId: lease.hostBirthId, identity: lease.identity } });
      if (!confirmed) lease.releaseError = 'Native host reply was released, but the durable release receipt did not match the acquired host, Job, token, and run.';
      return confirmed;
    } catch (error) { lease.releaseError = (error as Error)?.message || String(error); return false; }
  }

  async acquire(onWait?: () => void, cancelled?: () => boolean, timeoutMs?: number, tryOnly = false, nativeWindowsV2TryLock = false, nativeRunIdentity?: NativeMergeRunIdentity): Promise<(() => void) | undefined> {
    if (cancelled?.()) return undefined;
    // The native V2 lease owns admission through the complete merge operation.
    if (process.platform === 'win32' && tryOnly && nativeWindowsV2TryLock) {
      if (!nativeRunIdentity || !Number.isInteger(nativeRunIdentity.generation) || !nativeRunIdentity.operationId || !nativeRunIdentity.runId || !nativeRunIdentity.threadId) {
        throw new MeshLockAcquisitionError('Native Windows merge admission requires a complete durable run identity.', 'unconfirmed', { channelPath: this.lockPath });
      }
      fs.mkdirSync(path.dirname(this.lockPath), { recursive: true });
      const probeToken = crypto.randomUUID();
      const mutexName = windowsMeshMutexName(this.lockPath);
      const indexPath = `${this.lockPath}.native-host.json`;
      const statePath = path.join(`${this.lockPath}.native-receipts`, `${probeToken}.json`);
      let probe;
      try {
        probe = await requestWindowsMergeHost('acquire', mutexName, probeToken, timeoutMs ?? 5_000, statePath,
          nativeRunIdentity as unknown as Record<string, unknown>, undefined, indexPath);
      } catch (error) {
        // Reconcile a possibly late acquire in request order. The native host
        // treats release of an absent token as an idempotent acknowledgement.
        throw new MeshLockAcquisitionError(`Native Windows merge host failed: ${(error as Error).message}`, 'unconfirmed', { channelPath: `${this.lockPath}.${probeToken}` }, { cause: error });
      }
      if (probe.status === 'busy') return undefined;
      if (probe.status === 'unconfirmed') {
        throw new MeshLockAcquisitionError(`Native Windows merge lock remains quarantined: ${probe.error || 'prior owner evidence is unresolved'}`, 'unconfirmed', { channelPath: `${this.lockPath}.${probeToken}` });
      }
      if (probe.status !== 'acquired') {
        throw new MeshLockAcquisitionError(`Native Windows merge host rejected the lock probe: ${probe.error || probe.status}`, 'not_acquired', { channelPath: `${this.lockPath}.${probeToken}` });
      }
      if (!probe.jobName || !probe.hostPid || !probe.hostBirthId) throw new MeshLockAcquisitionError('Native merge host acquired the mutex without complete host/Job identity.', 'unconfirmed', { channelPath: `${this.lockPath}.${probeToken}` });
      const lease: NativeMeshLockLease = { token: probeToken, mutexName, statePath, jobName: probe.jobName, hostPid: probe.hostPid, hostBirthId: probe.hostBirthId, identity: nativeRunIdentity };
      this.activeNativeLease = lease;
      MeshFileLock.locallyHeldPaths.add(lockPathKey(this.lockPath));
      return () => {
        if (this.activeNativeLease !== lease) return;
        if (!lease.releasePromise) lease.releasePromise = this.releaseNativeLease(lease);
      };
    }
    if (process.platform === 'win32') {
      // Task-scoped Windows short locks have their own native process host.
      // Only the shared merge.lock must use the V2 merge host and a real run.
      if (path.basename(this.lockPath).toLowerCase() !== 'merge.lock') {
        if (this.activeWindowsTaskLock) return undefined;
        const lock = new WindowsTaskLock(this.lockPath);
        const release = await lock.acquire(onWait, cancelled, timeoutMs ?? CHILD_ACK_TIMEOUT_MS);
        if (!release) return undefined;
        this.activeWindowsTaskLock = { lock, release };
        MeshFileLock.locallyHeldPaths.add(lockPathKey(this.lockPath));
        return () => {
          const active = this.activeWindowsTaskLock;
          if (!active || active.release !== release) return;
          void release().finally(() => {
            if (this.activeWindowsTaskLock === active) this.activeWindowsTaskLock = undefined;
            MeshFileLock.locallyHeldPaths.delete(lockPathKey(this.lockPath));
          });
        };
      }
      throw new MeshLockAcquisitionError('Windows Git writes require the native merge host and a fixed deliveryTarget; the legacy helper protocol is unavailable.', 'not_acquired', { channelPath: this.lockPath });
    }
    let windowsHelperIdentity: MeshLockHelperEvidence | undefined;
    let deadline = timeoutMs === undefined ? undefined : Date.now() + timeoutMs;
    fs.mkdirSync(path.dirname(this.lockPath), { recursive: true });
    const token = crypto.randomUUID();
    const channelPath = `${this.lockPath}.${token}`;
    const child = this.startLockHelper(token, channelPath, tryOnly);
    const childAcks = new Map<number, { resolve: (birthId?: string) => void; reject: (error: Error) => void; timer: NodeJS.Timeout; timeout: NodeJS.Timeout }>();
    const childBirthIds = new Map<number, string>();
    const detachedChildren = new Set<number>();
    let output = '';
    let stdoutUtf8 = '';
    let stdoutUtf16 = '';
    let acquired = false;
    let helperBusy = false;
    let readyPoll: NodeJS.Timeout;
    let readyTimeout: NodeJS.Timeout;
    let settleReady!: (error?: Error) => void;
    const ready = new Promise<void>((resolve, reject) => {
      let settled = false;
      settleReady = (error) => {
        if (settled) return;
        settled = true;
        clearInterval(readyPoll);
        clearTimeout(readyTimeout);
        if (error) reject(error); else resolve();
      };
      const checkReady = () => {
        if (tryOnly && fs.existsSync(`${channelPath}.busy`)) {
          helperBusy = true;
          settleReady();
          return;
        }
        if (process.platform === 'win32' && !acquired) {
          const errorPath = fs.existsSync(`${channelPath}.launch-error`) ? `${channelPath}.launch-error` :
            fs.existsSync(`${channelPath}.error`) ? `${channelPath}.error` : undefined;
          if (errorPath) {
            try { output += fs.readFileSync(errorPath, 'utf8'); fs.unlinkSync(errorPath); } catch {}
            settleReady(new Error(`Mesh lock helper failed before acquiring the OS lock: ${output}`));
            return;
          }
          if (fs.existsSync(`${channelPath}.done`)) {
            try { fs.unlinkSync(`${channelPath}.done`); } catch {}
            settleReady(new Error(`Mesh lock helper exited before acquiring the OS lock: ${output}`));
            return;
          }
          if (!windowsHelperIdentity) {
            windowsHelperIdentity = this.readPublishedHelperIdentity(channelPath, 'started');
            if (windowsHelperIdentity) {
              clearTimeout(readyTimeout);
              if (timeoutMs !== undefined) deadline = Date.now() + timeoutMs;
            }
          }
          if (windowsHelperIdentity && !this.isPidAlive(windowsHelperIdentity.pid)) {
            settleReady(new Error(`Mesh lock helper process ${windowsHelperIdentity.pid} exited before acquiring the OS lock.`));
            return;
          }
        }
        const helperReady = fs.existsSync(`${channelPath}.ready`) || stdoutUtf8.includes('LOCKED') || stdoutUtf16.includes('LOCKED');
        if (acquired || !helperReady || (process.platform === 'win32' && !windowsHelperIdentity)) return;
        acquired = true;
        try { fs.unlinkSync(`${channelPath}.ready`); } catch {}
        settleReady();
      };
      child.stderr?.on('data', (chunk: Buffer) => { output += chunk.toString(); });
      child.stdout?.on('data', (chunk: Buffer) => {
        stdoutUtf8 += chunk.toString();
        stdoutUtf16 += chunk.toString('utf16le');
        output += chunk.toString();
        checkReady();
      });
      child.once('error', (error) => settleReady(error));
      child.once('close', (code) => {
        if (process.platform === 'win32') {
          checkReady();
          if (acquired || helperBusy || windowsHelperIdentity) return;
          if (fs.existsSync(`${channelPath}.helper-pid`)) return;
          try {
            const errorPath = `${channelPath}.launch-error`;
            if (fs.existsSync(errorPath)) output += fs.readFileSync(errorPath, 'utf8');
          } catch {}
          settleReady(new Error(`Mesh lock helper launcher exited before starting its worker (${code}): ${output}`));
          return;
        }
        try {
          const errorPath = `${channelPath}.error`;
          if (fs.existsSync(errorPath)) { output += fs.readFileSync(errorPath, 'utf8'); fs.unlinkSync(errorPath); }
        } catch {}
        const error = new Error(`Mesh lock helper exited before acquiring or tracking the OS lock (${code}): ${output}`);
        if (!acquired) settleReady(error);
        for (const [pid, waiter] of childAcks) {
          clearInterval(waiter.timer);
          clearTimeout(waiter.timeout);
          if (fs.existsSync(`${channelPath}.child.${pid}`)) waiter.resolve();
          else waiter.reject(error);
        }
        childAcks.clear();
      });
      readyPoll = setInterval(checkReady, 25);
      if (process.platform === 'win32') {
        readyTimeout = setTimeout(() => {
          checkReady();
          if (!windowsHelperIdentity && !helperBusy) settleReady(new Error('Timed out waiting for the mesh lock helper identity.'));
        }, 15_000);
      }
    });
    void ready.catch(() => undefined);
    while (!acquired) {
      if (cancelled?.()) {
        settleReady(new Error('Mesh lock acquisition cancelled.'));
        const stopped = await this.stopUnleasedHelper(child, channelPath, windowsHelperIdentity);
        if (!this.stopWasConfirmed(stopped)) throw new MeshLockAcquisitionError(
          `Cancelled merge helper exit is unconfirmed (releasedAck=${Boolean(readOptionalText(`${channelPath}.released`))}, process=${stopped.evidence.pid && stopped.evidence.birthId ? probeProcessIdentity(stopped.evidence.pid, stopped.evidence.birthId) : 'unknown'}).`,
          'unconfirmed', stopped.evidence,
        );
        return undefined;
      }
      if (deadline !== undefined && Date.now() >= deadline) {
        settleReady(new Error('Mesh lock acquisition timed out.'));
        const stopped = await this.stopUnleasedHelper(child, channelPath, windowsHelperIdentity);
        if (!this.stopWasConfirmed(stopped)) throw new MeshLockAcquisitionError('Timed out merge helper exit is unconfirmed.', 'unconfirmed', stopped.evidence);
        if (tryOnly) throw new MeshLockAcquisitionError('Mesh lock helper did not complete its bounded acquisition handshake.', 'not_acquired', stopped.evidence);
        return undefined;
      }
      let got: boolean;
      try { got = await Promise.race([ready.then(() => true), sleep(100).then(() => false)]); }
      catch (error) {
        const stopped = await this.stopUnleasedHelper(child, channelPath, windowsHelperIdentity);
        throw new MeshLockAcquisitionError(String((error as Error)?.message || error), this.stopWasConfirmed(stopped) ? 'not_acquired' : 'unconfirmed', stopped.evidence, { cause: error });
      }
      if (got) break;
      onWait?.();
    }
    if (cancelled?.()) {
      settleReady(new Error('Mesh lock acquisition cancelled.'));
      const stopped = await this.stopUnleasedHelper(child, channelPath, windowsHelperIdentity);
      if (!this.stopWasConfirmed(stopped)) throw new MeshLockAcquisitionError('Cancelled merge helper exit is unconfirmed.', 'unconfirmed', stopped.evidence);
      return undefined;
    }
    if (helperBusy) {
      try { await this.confirmBusyHelperExit(child, channelPath, timeoutMs ?? CHILD_ACK_TIMEOUT_MS); }
      catch (error) {
        throw new MeshLockAcquisitionError(String((error as Error)?.message || error), 'unconfirmed', this.readHelperEvidence(channelPath), { cause: error });
      }
      try { fs.unlinkSync(`${channelPath}.busy`); } catch {}
      return undefined;
    }
    const ownerFile = `${this.lockPath}.owner.json`;
    const temp = `${ownerFile}.${process.pid}.${token}.tmp`;
    const helperPid = child.pid;
    let helperBirthId: string | undefined;
    try {
      helperBirthId = helperPid ? getProcessBirthId(helperPid) : undefined;
      fs.writeFileSync(temp, JSON.stringify({ token, pid: process.pid, birthId: getProcessBirthId(process.pid), helperPid, helperBirthId, acquiredAt: Date.now() }));
      fs.renameSync(temp, ownerFile);
    } catch (error) {
      try { fs.unlinkSync(temp); } catch {}
      const stopped = await this.stopUnleasedHelper(child, channelPath);
      throw new MeshLockAcquisitionError(String((error as Error)?.message || error), stopped.confirmed ? 'not_acquired' : 'unconfirmed', stopped.evidence, { cause: error });
    }
    const lease: MeshLockLease = { token, helper: child, helperPid, helperBirthId, channelPath, childAcks, childBirthIds, detachedChildren };
    this.activeLease = lease;
    MeshFileLock.locallyHeldPaths.add(lockPathKey(this.lockPath));
    const release = () => {
      if (this.activeLease !== lease) return;
      try {
        const owner = JSON.parse(fs.readFileSync(ownerFile, 'utf8'));
        if (owner.token === token) fs.unlinkSync(ownerFile);
      } catch {}
      this.activeLease = undefined;
      MeshFileLock.locallyHeldPaths.delete(lockPathKey(this.lockPath));
      lease.releasePromise = this.waitForLeaseRelease(lease);
      this.signalRelease(lease);
    };
    return release;
  }

  attachChildPid(pid: number | undefined, cancelled?: () => boolean, expectedBirthId?: string): Promise<string | void> {
    const lease = this.activeLease;
    if (!pid || !lease) return Promise.resolve();
    if (cancelled?.()) return Promise.reject(new Error('Child registration cancelled because the merge task is no longer active.'));
    const registeredBirthId = lease.childBirthIds.get(pid);
    if (expectedBirthId && registeredBirthId === expectedBirthId && this.isPidAlive(lease.helperPid) &&
        !fs.existsSync(`${lease.channelPath}.error`) && !fs.existsSync(`${lease.channelPath}.done`)) {
      return Promise.resolve(registeredBirthId);
    }
    lease.detachedChildren.delete(pid);
    return new Promise<string | void>((resolve, reject) => {
      const ackPath = `${lease.channelPath}.child.${pid}`;
      const finish = (error?: Error, birthId?: string) => {
        const pending = lease.childAcks.get(pid);
        if (!pending) return;
        lease.childAcks.delete(pid);
        clearInterval(pending.timer);
        clearTimeout(pending.timeout);
        if (error) pending.reject(error);
        else {
          if (birthId && !lease.detachedChildren.has(pid)) lease.childBirthIds.set(pid, birthId);
          pending.resolve(birthId);
        }
      };
      const timer = setInterval(() => {
        if (fs.existsSync(ackPath)) {
          try {
            const ack = process.platform === 'win32' ? fs.readFileSync(ackPath, 'utf8') : 'missing';
            fs.unlinkSync(ackPath);
            const birthId = /^tracked:([0-9]+)$/.exec(ack)?.[1];
            if (!birthId && ack !== 'missing') throw new Error('Invalid mesh lock child acknowledgement.');
            finish(undefined, birthId);
          } catch (error) { finish(error as Error); }
          return;
        }
        const errorPath = `${lease.channelPath}.error`;
        if (fs.existsSync(errorPath)) {
          let message = 'Mesh lock helper failed while registering a child.';
          try { message += ` ${fs.readFileSync(errorPath, 'utf8')}`; fs.unlinkSync(errorPath); } catch {}
          finish(new Error(message));
          return;
        }
        if (fs.existsSync(`${lease.channelPath}.done`)) {
          try { fs.unlinkSync(`${lease.channelPath}.done`); } catch {}
          finish(new Error('Mesh lock helper exited before acknowledging the child.'));
          return;
        }
        if (cancelled?.()) {
          finish(new Error('Child registration cancelled because the merge task is no longer active.'));
          return;
        }
        const helperAlive = process.platform === 'win32'
          ? this.isPidAlive(lease.helperPid)
          : lease.helper.exitCode === null && lease.helper.signalCode === null;
        if (!helperAlive) finish(new Error('Mesh lock helper exited before acknowledging the child.'));
      }, 25);
      // Keep the caller alive until the helper acknowledges the tracked child.
      const timeout = setTimeout(
        () => finish(new Error(`Timed out waiting ${CHILD_ACK_TIMEOUT_MS}ms for the mesh lock helper to acknowledge child ${pid}.`)),
        CHILD_ACK_TIMEOUT_MS,
      );
      lease.childAcks.set(pid, { resolve, reject, timer, timeout });
      if (process.platform === 'win32') {
        try {
          const commandPath = `${lease.channelPath}.command.child.${pid}`;
          const tempPath = `${commandPath}.${crypto.randomUUID()}.tmp`;
          fs.writeFileSync(tempPath, 'CHILD');
          fs.renameSync(tempPath, commandPath);
        } catch (error) {
          finish(error as Error);
        }
      } else {
        try {
          lease.helper.stdin!.write(`CHILD ${pid}\n`, (error) => {
            if (error) finish(error);
          });
        } catch (error) {
          finish(error as Error);
        }
      }
    });
  }

  detachChildPid(pid: number | undefined): void {
    const lease = this.activeLease;
    if (!pid || !lease) return;
    lease.detachedChildren.add(pid);
    lease.childBirthIds.delete(pid);
    if (process.platform === 'win32') {
      try { fs.writeFileSync(`${lease.channelPath}.command.exit.${pid}`, 'EXIT'); } catch {}
    } else {
      try { lease.helper.stdin!.write(`EXIT ${pid}\n`); } catch {}
    }
  }

  private signalRelease(lease: MeshLockLease): void {
    if (process.platform === 'win32') {
      try { fs.writeFileSync(`${lease.channelPath}.release`, 'release'); } catch {}
    } else {
      try { lease.helper.stdin!.write('RELEASE\n'); lease.helper.stdin!.end(); } catch {}
    }
  }

  private waitForLeaseRelease(lease: MeshLockLease): Promise<boolean> {
    if (process.platform !== 'win32') {
      if (lease.helper.exitCode !== null || lease.helper.signalCode !== null) return Promise.resolve(true);
      return new Promise<boolean>((resolve) => {
        let settled = false;
        const finish = (confirmed: boolean) => {
          if (settled) return;
          settled = true;
          clearTimeout(timeout);
          lease.helper.removeListener('close', onClose);
          lease.helper.removeListener('error', onError);
          resolve(confirmed);
        };
        const onClose = () => finish(true);
        const onError = () => finish(false);
        const timeout = setTimeout(() => finish(false), CHILD_ACK_TIMEOUT_MS);
        timeout.unref?.();
        lease.helper.once('close', onClose);
        lease.helper.once('error', onError);
        if (lease.helper.exitCode !== null || lease.helper.signalCode !== null) finish(true);
      });
    }

    return new Promise<boolean>((resolve) => {
      let settled = false;
      const releasedPath = `${lease.channelPath}.released`;
      const finish = (confirmed: boolean) => {
        if (settled) return;
        settled = true;
        clearInterval(poll);
        clearTimeout(timeout);
        if (confirmed) try { fs.unlinkSync(releasedPath); } catch {}
        resolve(confirmed);
      };
      const check = () => {
        if (fs.existsSync(releasedPath)) finish(true);
      };
      const poll = setInterval(check, 25);
      poll.unref?.();
      const timeout = setTimeout(() => finish(false), CHILD_ACK_TIMEOUT_MS);
      timeout.unref?.();
      check();
    });
  }

  private startLockHelper(token: string, channelPath: string, tryOnly = false): import('child_process').ChildProcess {
    if (process.platform === 'win32') throw new Error('Windows lock helpers were removed; use the native merge host.');
    const { command, args } = buildPosixLockHelperCommand(this.lockPath, channelPath, tryOnly);
    const helper = spawn(command, args, { stdio: ['pipe', 'pipe', 'pipe'], detached: true }) as import('child_process').ChildProcessWithoutNullStreams;
    helper.unref?.();
    return helper;
  }

  private isPidAlive(pid?: number): boolean {
    if (!pid || pid <= 0) return false;
    try { process.kill(pid, 0); return true; } catch (error) { return (error as NodeJS.ErrnoException)?.code === 'EPERM'; }
  }

  /** A busy marker is only an acquisition result; wait for the helper's exit ACK too. */
  private async confirmBusyHelperExit(launcher: import('child_process').ChildProcess, channelPath: string, timeoutMs: number): Promise<void> {
    if (process.platform !== 'win32') {
      const deadline = Date.now() + Math.max(timeoutMs, 1_000);
      if (launcher.exitCode !== null || launcher.signalCode !== null) return;
      await new Promise<void>((resolve, reject) => {
        const timer = setTimeout(() => reject(new Error('Busy merge lock helper did not exit within its bounded handshake.')), Math.max(1, deadline - Date.now()));
        launcher.once('close', () => { clearTimeout(timer); resolve(); });
        if (launcher.exitCode !== null || launcher.signalCode !== null) { clearTimeout(timer); resolve(); }
      });
      return;
    }
    // The contention budget ends at the busy result. Helper cleanup and
    // exact process exit still need their own bounded acknowledgement.
    const deadline = Date.now() + Math.max(timeoutMs, CHILD_ACK_TIMEOUT_MS);
    while (Date.now() < deadline) {
      const receipt = this.readPublishedHelperIdentity(channelPath, 'released');
      if (receipt?.pid && receipt.birthId && await probeProcessIdentityAsync(receipt.pid, receipt.birthId) === 'exited') return;
      await sleep(25);
    }
    throw new Error('Busy merge lock helper exit/release acknowledgement is unverified.');
  }

  private readPublishedHelperIdentity(channelPath: string, marker: 'started' | 'released'): MeshLockHelperEvidence | undefined {
    const text = readOptionalText(`${channelPath}.${marker}`);
    const match = /^(\d+):(\d+)$/.exec(text?.trim() || '');
    if (!match || Number(match[1]) <= 0) return undefined;
    return { pid: Number(match[1]), birthId: match[2], channelPath };
  }

  private readHelperEvidence(channelPath: string): MeshLockHelperEvidence {
    const published = this.readPublishedHelperIdentity(channelPath, 'released') ?? this.readPublishedHelperIdentity(channelPath, 'started');
    if (published) return published;
    const pidText = readOptionalText(`${channelPath}.helper-pid`)?.trim();
    const birthId = readOptionalText(`${channelPath}.helper-birth`)?.trim();
    return { pid: pidText && /^\d+$/.test(pidText) ? Number(pidText) : undefined, birthId: birthId && /^\d+$/.test(birthId) ? birthId : undefined, channelPath };
  }

  private stopWasConfirmed(result: { confirmed: boolean; evidence: MeshLockHelperEvidence }): boolean {
    return result.confirmed || this.confirmHelperExit(result.evidence);
  }

  private async stopUnleasedHelper(
    launcher: import('child_process').ChildProcess,
    channelPath: string,
    knownIdentity?: MeshLockHelperEvidence,
  ): Promise<{ confirmed: boolean; evidence: MeshLockHelperEvidence }> {
    if (process.platform !== 'win32') {
      if (launcher.exitCode === null && launcher.signalCode === null) launcher.kill();
      if (launcher.exitCode !== null || launcher.signalCode !== null) return { confirmed: true, evidence: { pid: launcher.pid, birthId: launcher.pid ? getProcessBirthId(launcher.pid) : undefined, channelPath } };
      const closed = await new Promise<boolean>((resolve) => {
        const timer = setTimeout(() => resolve(false), 1_000);
        launcher.once('close', () => { clearTimeout(timer); resolve(true); });
      });
      return { confirmed: closed, evidence: { pid: launcher.pid, birthId: launcher.pid ? getProcessBirthId(launcher.pid) : undefined, channelPath } };
    }
    try { fs.writeFileSync(`${channelPath}.cancel`, 'cancel'); } catch {}
    const readEvidence = () => knownIdentity ?? this.readHelperEvidence(channelPath);
    let evidence = readEvidence();
    const waitUntil = async (until: number): Promise<boolean> => {
      while (Date.now() < until) {
        evidence = readEvidence();
        if (this.confirmHelperExit(evidence)) return true;
        const launchError = readOptionalText(`${channelPath}.launch-error`);
        if (!evidence.pid && launchError && (launcher.exitCode !== null || launcher.signalCode !== null)) return true;
        await sleep(25);
      }
      return false;
    };
    if (await waitUntil(Date.now() + 1_000)) {
      if (launcher.exitCode === null && launcher.signalCode === null) {
        await new Promise<void>((resolve) => { launcher.once('close', () => resolve()); setTimeout(resolve, 500).unref?.(); });
      }
      return { confirmed: true, evidence };
    }
    evidence = readEvidence();
    if (evidence.pid && evidence.birthId && probeProcessIdentity(evidence.pid, evidence.birthId) === 'alive') {
      try { process.kill(evidence.pid, 'SIGKILL'); } catch {}
      if (await waitUntil(Date.now() + 1_000)) {
        if (launcher.exitCode === null && launcher.signalCode === null) {
          await new Promise<void>((resolve) => { launcher.once('close', () => resolve()); setTimeout(resolve, 500).unref?.(); });
        }
        return { confirmed: true, evidence };
      }
    }
    if (launcher.exitCode === null && launcher.signalCode === null) {
      try { launcher.kill(); } catch {}
      await new Promise<void>((resolve) => { launcher.once('close', () => resolve()); setTimeout(resolve, 500).unref?.(); });
    }
    return { confirmed: false, evidence: readEvidence() };
  }
}
