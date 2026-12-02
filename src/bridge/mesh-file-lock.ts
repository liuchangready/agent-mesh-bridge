import * as crypto from 'crypto';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { spawn } from 'child_process';
import { spawnSync } from 'child_process';
import { WindowsTaskLock, windowsMeshMutexName, windowsPowerShell } from './windows-process-helper';
import { collectDescendantsAsync, getProcessBirthId, getProcessBirthIds, probeProcessIdentity, probeProcessIdentityAsync } from './platform';
import { requestWindowsMergeHost } from './windows-merge-host';
import { bindWindowsMergeJob, finishWindowsMergeJob, openWindowsMergeJob, spawnWindowsMergeJob } from './windows-job';
import { gitExecutable, spawnGitSync, verifyExactLocalBranchRef } from './git-worktree';
import { readNativeMergeRecord } from './shutdown-preflight';

const sleep = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));
const CHILD_ACK_TIMEOUT_MS = 10_000;
const WINDOWS_HELPER_START_TIMEOUT_MS = 30_000;
export interface NativeMergeRunIdentity {
  threadId: string;
  runId: string;
  operationId: string;
  generation: number;
  deliveryTarget: { branch: string; ref: string; repositoryPath: string; checkoutPath?: string; baseCommit?: string };
  lockDomain?: { kind: 'target'; commonDir: string; ref: string } | { kind: 'repository'; commonDir: string };
}
const lockPathKey = (value: string): string => {
  const resolved = path.resolve(value);
  return process.platform === 'win32' ? resolved.toLowerCase() : resolved;
};

/** Resolve a lock identity only from Git's view of the checked-out repository.
 * realpath folds linked worktrees and path aliases onto the common Git dir. */
export function resolveGitMergeLockIdentity(repositoryPath: string, expectedCommonDir?: string, storageDir?: string): { commonDir: string } {
  if (!path.isAbsolute(repositoryPath)) throw new Error(`Cannot identify merge lock domain: repository path is not absolute (${repositoryPath}).`);
  const result = spawnGitSync(gitExecutable(storageDir), repositoryPath, ['rev-parse', '--path-format=absolute', '--git-common-dir'], undefined, 10_000);
  if (result.error || result.status !== 0) throw new Error(`Cannot identify merge lock domain for ${repositoryPath}: ${String(result.stderr || result.error?.message || `git exit ${result.status}`).trim()}`);
  const reported = String(result.stdout || '').trim();
  if (!path.isAbsolute(reported)) throw new Error(`Git returned a non-absolute common dir for ${repositoryPath}: ${reported || '(empty)'}.`);
  let commonDir: string;
  try { commonDir = fs.realpathSync(reported); }
  catch (error: any) { throw new Error(`Cannot canonicalize Git common dir ${reported}: ${error?.message || error}`); }
  if (expectedCommonDir) {
    let expected: string;
    try { expected = fs.realpathSync(expectedCommonDir); }
    catch (error: any) { throw new Error(`Recorded Git common dir ${expectedCommonDir} cannot be verified: ${error?.message || error}`); }
    if (lockPathKey(commonDir) !== lockPathKey(expected)) throw new Error(`Git common dir mismatch: recorded ${expected}, verified ${commonDir}.`);
  }
  return { commonDir: process.platform === 'win32' ? commonDir.toLowerCase() : commonDir };
}

export function verifyGitMergeTargetRef(repositoryPath: string, ref: string, storageDir?: string): void {
  verifyExactLocalBranchRef(repositoryPath, ref, storageDir);
}

function lockDomainPath(storageDir: string, kind: 'repository' | 'target', commonDir: string, ref?: string): string {
  if (kind === 'target' && (!ref || !ref.startsWith('refs/heads/'))) throw new Error(`Cannot derive target lock without a full local branch ref: ${ref || '(missing)'}.`);
  const digest = crypto.createHash('sha256').update(process.platform === 'win32' ? commonDir.toLowerCase() : commonDir)
    .update('\0').update(ref || '').digest('hex');
  return path.join(path.resolve(storageDir), 'merge-locks', kind, `${digest}.lock`);
}

function protectedTreeIsEmpty(tree: ScopedMeshLockOwnerRecord['protectedTrees'][number]): boolean {
  if (tree.state !== 'bound') return false;
  if (tree.kind === 'windows-native-job') {
    if (process.platform !== 'win32') return false;
    try {
      const receipt = JSON.parse(fs.readFileSync(tree.statePath, 'utf8'));
      const sameRun = (left: any, right: any) => left?.threadId === right?.threadId && left?.runId === right?.runId &&
        left?.operationId === right?.operationId && left?.generation === right?.generation &&
        left?.deliveryTarget?.branch === right?.deliveryTarget?.branch && left?.deliveryTarget?.ref === right?.deliveryTarget?.ref &&
        left?.deliveryTarget?.repositoryPath === right?.deliveryTarget?.repositoryPath && left?.deliveryTarget?.checkoutPath === right?.deliveryTarget?.checkoutPath &&
        left?.deliveryTarget?.baseCommit === right?.deliveryTarget?.baseCommit && JSON.stringify(left?.lockDomain) === JSON.stringify(right?.lockDomain);
      return receipt?.state === 'active' && receipt?.mutexName === tree.mutexName && receipt?.token === tree.token &&
        receipt?.jobName === tree.jobName && receipt?.hostPid === tree.hostPid && receipt?.hostBirthId === tree.hostBirthId &&
        receipt?.admissionClosed === true && receipt?.stopExitConfirmed === true && sameRun(receipt?.run, tree.identity) &&
        Array.isArray(receipt?.launchers) && receipt.launchers.every((item: any) => item?.state === 'finished' && item?.jobName === tree.jobName &&
          Number.isSafeInteger(item?.pid) && typeof item?.birthId === 'string' && !!item.birthId);
    } catch { return false; }
  }
  if (tree.kind === 'posix-process-group') {
    try { process.kill(-tree.processGroupId, 0); return false; }
    catch (error: any) { return error?.code === 'ESRCH'; }
  }
  if (process.platform !== 'win32' || !tree.jobName || !tree.guardianPid || !tree.guardianBirthId) return false;
  const executable = path.resolve(__dirname, '../../bin/agent-bridge-windows-job.exe');
  const result = spawnSync(executable, ['--query-tree', tree.jobName], { encoding: 'utf8', windowsHide: true, timeout: 5_000 });
  return !result.error && (result.status === 0 || result.status === 2);
}

/** Shared fail-closed proof for released repository owner receipts. The same
 * durable fields are checked by release confirmation, mutex takeover and the
 * read-only startup preflight. A consumed ACK is not needed once exact helper,
 * child and process-tree exit has been independently re-probed. */
export function verifyScopedRepositoryOwnerExitReceipt(owner: any, lockPath: string,
  domain: Extract<NativeMergeRunIdentity['lockDomain'], { kind: 'repository' }>): { confirmed: boolean; reason?: string } {
  const key = (value: string) => lockPathKey(value);
  const exactChannel = typeof owner?.token === 'string' && /^[A-Za-z0-9-]{8,128}$/.test(owner.token) &&
    typeof owner?.channelPath === 'string' && key(owner.channelPath) === key(`${lockPath}.${owner.token}`);
  const run = owner?.runIdentity;
  const context = owner?.ownerContext;
  const runBound = run === undefined || (run?.threadId === context?.threadId && run?.runId === context?.runId &&
    run?.operationId === context?.operationId && run?.generation === context?.generation && run?.lockDomain?.kind === 'repository' &&
    key(run.lockDomain.commonDir || '') === key(domain.commonDir));
  if (owner?.version !== 1 || typeof owner?.lockPath !== 'string' || key(owner.lockPath) !== key(lockPath) || owner?.lockDomain?.kind !== 'repository' ||
      key(owner.lockDomain.commonDir || '') !== key(domain.commonDir) || !exactChannel || typeof owner.releaseRequested !== 'boolean' ||
      !Number.isSafeInteger(owner.ownerPid) || typeof owner.ownerBirthId !== 'string' || !owner.ownerBirthId ||
      !Number.isSafeInteger(owner.helperPid) || typeof owner.helperBirthId !== 'string' || !owner.helperBirthId ||
      !context || typeof context.threadId !== 'string' || !context.threadId || !runBound ||
      !Array.isArray(owner.protectedChildren) || !Array.isArray(owner.protectedTrees) || owner.protectedTreeScanError) {
    return { confirmed: false, reason: 'repository owner receipt is incomplete, mismatched, or not released' };
  }
  const ownerState = probeProcessIdentity(owner.ownerPid, owner.ownerBirthId);
  if (ownerState !== 'exited' && owner.releaseRequested !== true) return { confirmed: false, reason: `repository owner is ${ownerState} without a durable release request` };
  const helperState = probeProcessIdentity(owner.helperPid, owner.helperBirthId);
  if (helperState !== 'exited') return { confirmed: false, reason: `repository helper is ${helperState}` };
  for (const child of owner.protectedChildren) {
    if (!Number.isSafeInteger(child?.pid) || typeof child?.birthId !== 'string' || !child.birthId || child.state !== 'registered' ||
        probeProcessIdentity(child.pid, child.birthId) !== 'exited') return { confirmed: false, reason: 'a protected child is live, unknown, or lacks an exact exit identity' };
  }
  for (const tree of owner.protectedTrees) {
    if (!protectedTreeIsEmpty(tree)) return { confirmed: false, reason: 'a protected process tree is live or cannot be verified empty' };
    if (tree.kind === 'windows-job' && (!tree.guardianPid || !tree.guardianBirthId ||
        probeProcessIdentity(tree.guardianPid, tree.guardianBirthId) !== 'exited')) return { confirmed: false, reason: 'repository tree guardian exit is not confirmed' };
  }
  if (owner.predecessorReceipt) {
    const predecessor = verifyScopedRepositoryOwnerExitReceipt({ ...owner.predecessorReceipt, version: 1, lockPath }, lockPath, domain);
    if (!predecessor.confirmed) return { confirmed: false, reason: `predecessor receipt is unresolved: ${predecessor.reason || 'unknown proof failure'}` };
  }
  return { confirmed: true };
}

export function meshRepositoryMergeLockPath(storageDir: string, commonDir: string): string {
  return lockDomainPath(storageDir, 'repository', commonDir);
}

export function meshTargetMergeLockPath(storageDir: string, commonDir: string, ref: string): string {
  return lockDomainPath(storageDir, 'target', commonDir, ref);
}

export interface MeshLockHelperEvidence {
  pid?: number;
  birthId?: string;
  channelPath: string;
  lockPath?: string;
  lockDomain?: { kind: 'target'; commonDir: string; ref: string } | { kind: 'repository'; commonDir: string };
  ownerToken?: string;
  runIdentity?: NativeMergeRunIdentity;
  ownerContext?: MeshLockOwnerContext;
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
    run.deliveryTarget?.baseCommit === proofRun.deliveryTarget?.baseCommit &&
    JSON.stringify(run.lockDomain) === JSON.stringify(proofRun.lockDomain);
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
  lockDomain?: NativeMergeRunIdentity['lockDomain'];
  ownerContext?: MeshLockOwnerContext;
  ownerFile: string;
  ownerRecord: ScopedMeshLockOwnerRecord;
  childAcks: Map<number, { resolve: (birthId?: string) => void; reject: (error: Error) => void; timer: NodeJS.Timeout; timeout: NodeJS.Timeout }>;
  childBirthIds: Map<number, string>;
  detachedChildren: Set<number>;
  releasePromise?: Promise<boolean>;
  nativeJobBoundary?: { mutexName: string; token: string; statePath: string; jobName: string; hostPid: number; hostBirthId: string; identity: NativeMergeRunIdentity };
  protectedTreeWatcher?: NodeJS.Timeout;
  protectedTreeScanActive?: boolean;
}

export interface MeshLockOwnerContext {
  threadId?: string;
  runId?: string;
  operationId?: string;
  generation?: number;
  deliveryTarget?: NativeMergeRunIdentity['deliveryTarget'];
  purpose?: 'merge' | 'cleanup' | 'recovery';
}

interface ScopedMeshLockOwnerRecord {
  version: 1;
  token: string;
  lockPath: string;
  lockDomain: NativeMergeRunIdentity['lockDomain'];
  channelPath: string;
  ownerPid: number;
  ownerBirthId: string;
  pid: number;
  birthId: string;
  helperPid: number;
  helperBirthId: string;
  ownerContext?: MeshLockOwnerContext;
  runIdentity?: NativeMergeRunIdentity;
  acquiredAt: number;
  releaseRequested: boolean;
  protectedChildren: Array<{ pid: number; birthId: string; state: 'registered' }>;
  protectedTrees: Array<
    | { kind: 'windows-job'; pid: number; birthId: string; guardianPid?: number; guardianBirthId?: string; jobName: string; state: 'enrolling' | 'bound' }
    | { kind: 'posix-process-group'; pid: number; birthId: string; processGroupId: number; state: 'bound' }
    | { kind: 'windows-native-job'; mutexName: string; token: string; statePath: string; jobName: string; hostPid: number; hostBirthId: string; identity: NativeMergeRunIdentity; state: 'bound' }
  >;
  predecessorReceipt?: {
    token: string;
    channelPath: string;
    ownerPid: number;
    ownerBirthId: string;
    helperPid: number;
    helperBirthId: string;
    lockDomain: NativeMergeRunIdentity['lockDomain'];
    runIdentity?: NativeMergeRunIdentity;
    ownerContext?: MeshLockOwnerContext;
    protectedChildren: Array<{ pid: number; birthId: string; state: 'registered' }>;
    protectedTrees: ScopedMeshLockOwnerRecord['protectedTrees'];
    releaseRequested: boolean;
    confirmedAt: string;
  };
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
my @children; my @groups;
my $release=0;
while(!$release){
  my $line=<STDIN>;
  if(!defined $line){$release=1;last}
  if($line=~/^RELEASE/){$release=1}
  elsif($line=~/^CHILD (\\d+) (\\d+)/){push @children,$1;push @groups,$2;open my $ack, ">", "$channel.child.$1" or die $!;print $ack "tracked";close $ack;print "CHILD-TRACKED $1\\n"}
  elsif($line=~/^CHILD (\\d+)/){push @children,$1;push @groups,$1;open my $ack, ">", "$channel.child.$1" or die $!;print $ack "tracked";close $ack;print "CHILD-TRACKED $1\\n"}
  elsif($line=~/^EXIT (\\d+)/){my $pid=$1;@children=grep{$_!=$pid}@children}
}
while(@children || @groups){@children=grep{kill(0,$_)}@children;@groups=grep{kill(0,-$_)}@groups;usleep(100000)}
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
  readonly lockDomain?: NativeMergeRunIdentity['lockDomain'];
  private activeLease?: MeshLockLease;
  private activeNativeLease?: NativeMeshLockLease;
  private activeNativeCleanupLease?: NativeCleanupLockLease;
  private activeWindowsTaskLock?: { lock: WindowsTaskLock; release: () => Promise<void> };
  constructor(lockPath = path.join(os.homedir(), '.agent-mesh-bridge', 'merge.lock'), lockDomain?: NativeMergeRunIdentity['lockDomain']) {
    this.lockPath = lockPath;
    this.lockDomain = lockDomain;
  }

  private writeOwnerRecord(ownerFile: string, record: ScopedMeshLockOwnerRecord): void {
    const temp = `${ownerFile}.${process.pid}.${record.token}.tmp`;
    fs.writeFileSync(temp, JSON.stringify(record));
    fs.renameSync(temp, ownerFile);
  }

  private retireOwnerRecord(lease: MeshLockLease): boolean {
    try {
      const owner = JSON.parse(fs.readFileSync(lease.ownerFile, 'utf8'));
      if (owner?.token !== lease.token || owner?.channelPath !== lease.channelPath) {
        const predecessor = owner?.predecessorReceipt;
        return predecessor?.token === lease.token && predecessor?.channelPath === lease.channelPath &&
          predecessor?.helperPid === lease.helperPid && predecessor?.helperBirthId === lease.helperBirthId &&
          predecessor?.ownerPid === lease.ownerRecord.ownerPid && predecessor?.ownerBirthId === lease.ownerRecord.ownerBirthId &&
          JSON.stringify(predecessor?.lockDomain) === JSON.stringify(lease.lockDomain) && typeof predecessor?.confirmedAt === 'string';
      }
      // Repository owner receipts are the durable recovery journal. Leave the
      // last confirmed owner in place; the next repository owner will verify
      // it under the acquired OS mutex and atomically publish its predecessor
      // receipt with the new owner. This avoids a release/next-acquire unlink
      // race that could erase the evidence being checked by the successor.
      if (lease.lockDomain?.kind === 'repository') return true;
      fs.unlinkSync(lease.ownerFile);
      return true;
    } catch (error: any) { return error?.code === 'ENOENT'; }
  }

  private async waitForIdentityExit(pid: number, birthId: string, timeoutMs: number): Promise<'exited' | 'alive' | 'unknown'> {
    const deadline = Date.now() + timeoutMs;
    let state = await probeProcessIdentityAsync(pid, birthId);
    while (state !== 'exited' && Date.now() < deadline) {
      await sleep(25);
      state = await probeProcessIdentityAsync(pid, birthId);
    }
    return state;
  }

  private protectedTreeIsEmpty(tree: ScopedMeshLockOwnerRecord['protectedTrees'][number]): boolean {
    return protectedTreeIsEmpty(tree);
  }

  private startProtectedTreeWatcher(lease: MeshLockLease): void {
    if (lease.lockDomain?.kind !== 'repository' || lease.protectedTreeWatcher) return;
    const timer = setInterval(() => {
      if (lease.protectedTreeScanActive) return;
      lease.protectedTreeScanActive = true;
      void (async () => {
        try {
          const owner = JSON.parse(fs.readFileSync(lease.ownerFile, 'utf8'));
          if (owner?.token !== lease.token || owner?.channelPath !== lease.channelPath || owner?.lockDomain?.kind !== 'repository') return;
          const known = new Map<string, { pid: number; birthId: string }>();
          const recoveryRoots = new Set<string>();
          if (owner.protectedTreeScanError && process.platform === 'win32') {
            for (const tree of owner.protectedTrees as ScopedMeshLockOwnerRecord['protectedTrees']) {
              if (tree.kind !== 'windows-job') continue;
              const root = tree.pid + ':' + tree.birthId;
              recoveryRoots.add(root);
              known.set(root, { pid: tree.pid, birthId: tree.birthId });
            }
          }
          for (const child of owner.protectedChildren as ScopedMeshLockOwnerRecord['protectedChildren']) {
            known.set(child.pid + ':' + child.birthId, child);
          }
          const discovered = new Map<string, { pid: number; birthId: string }>();
          for (const [identity, { pid, birthId }] of known) {
            if (!recoveryRoots.has(identity) && await probeProcessIdentityAsync(pid, birthId) !== 'alive') continue;
            for (const descendant of await collectDescendantsAsync(pid, birthId)) {
              const ids = await getProcessBirthIds([descendant]);
              const childBirth = ids.get(descendant);
              if (!childBirth) {
                const state = probeProcessIdentity(descendant);
                if (state === 'exited') continue;
                throw new Error(`Process-tree descendant ${descendant} has no exact birth identity (${state}).`);
              }
              discovered.set(descendant + ':' + childBirth, { pid: descendant, birthId: childBirth });
            }
          }
          const latest = JSON.parse(fs.readFileSync(lease.ownerFile, 'utf8'));
          if (latest?.token !== lease.token || latest?.channelPath !== lease.channelPath || latest?.lockDomain?.kind !== 'repository') return;
          const children = Array.isArray(latest.protectedChildren) ? latest.protectedChildren : [];
          for (const { pid, birthId } of discovered.values()) {
            if (!children.some((item: any) => item.pid === pid && item.birthId === birthId)) {
              children.push({ pid, birthId, state: 'registered' });
            }
          }
          latest.protectedChildren = children;
          delete latest.protectedTreeScanError;
          this.writeOwnerRecord(lease.ownerFile, latest);
          lease.ownerRecord = latest;
        } catch (error) {
          try {
            const owner = JSON.parse(fs.readFileSync(lease.ownerFile, 'utf8'));
            if (owner?.token === lease.token) { owner.protectedTreeScanError = String((error as Error)?.message || error); this.writeOwnerRecord(lease.ownerFile, owner); }
          } catch {}
        } finally { lease.protectedTreeScanActive = false; }
      })();
    }, 25);
    timer.unref?.();
    lease.protectedTreeWatcher = timer;
  }

  private stopProtectedTreeWatcher(lease: MeshLockLease): void {
    clearInterval(lease.protectedTreeWatcher);
    lease.protectedTreeWatcher = undefined;
  }

  private async confirmRepositoryLeaseSubtreeExit(lease: MeshLockLease, timeoutMs = CHILD_ACK_TIMEOUT_MS): Promise<boolean> {
    if (lease.lockDomain?.kind !== 'repository') return true;
    let current: any;
    try { current = JSON.parse(fs.readFileSync(lease.ownerFile, 'utf8')); } catch { return false; }
    const scanDeadline = Date.now() + timeoutMs;
    while (current?.token === lease.token && current?.channelPath === lease.channelPath &&
           current.protectedTreeScanError && Date.now() < scanDeadline) {
      await sleep(50);
      try { current = JSON.parse(fs.readFileSync(lease.ownerFile, 'utf8')); } catch { return false; }
    }
    if (current?.token !== lease.token || current?.channelPath !== lease.channelPath) {
      const predecessor = current?.predecessorReceipt;
      if (!(predecessor?.token === lease.token && predecessor?.channelPath === lease.channelPath &&
        predecessor?.helperPid === lease.helperPid && predecessor?.helperBirthId === lease.helperBirthId &&
        predecessor?.ownerPid === lease.ownerRecord.ownerPid && predecessor?.ownerBirthId === lease.ownerRecord.ownerBirthId &&
        JSON.stringify(predecessor?.lockDomain) === JSON.stringify(lease.lockDomain) &&
        typeof predecessor?.confirmedAt === 'string' && !Number.isNaN(Date.parse(predecessor.confirmedAt)))) return false;
      return verifyScopedRepositoryOwnerExitReceipt({ ...predecessor, version: 1, lockPath: this.lockPath }, this.lockPath, lease.lockDomain).confirmed;
    }
    if (current?.token !== lease.token || current?.channelPath !== lease.channelPath || current?.lockPath !== this.lockPath ||
        current?.lockDomain?.kind !== 'repository' || lockPathKey(current.lockDomain.commonDir || '') !== lockPathKey(lease.lockDomain.commonDir) ||
        current?.releaseRequested !== true || !Array.isArray(current?.protectedChildren) || !Array.isArray(current?.protectedTrees) || current?.protectedTreeScanError) return false;
    if (!lease.helperPid || !lease.helperBirthId || await this.waitForIdentityExit(lease.helperPid, lease.helperBirthId, timeoutMs) !== 'exited') return false;
    const ownerState = await probeProcessIdentityAsync(current.ownerPid, current.ownerBirthId);
    if (ownerState !== 'exited' && current.releaseRequested !== true) return false;
    for (const child of current.protectedChildren) {
      if (!Number.isSafeInteger(child?.pid) || !child?.birthId || child?.state !== 'registered' ||
          await this.waitForIdentityExit(child.pid, child.birthId, timeoutMs) !== 'exited') return false;
    }
    for (const tree of current.protectedTrees) {
      if (!this.protectedTreeIsEmpty(tree)) return false;
      if (tree.kind === 'windows-job' && await this.waitForIdentityExit(tree.guardianPid!, tree.guardianBirthId!, timeoutMs) !== 'exited') return false;
    }
    return verifyScopedRepositoryOwnerExitReceipt(current, this.lockPath, lease.lockDomain).confirmed;
  }

  private async confirmPreviousRepositoryOwner(ownerFile: string, domain: Extract<NativeMergeRunIdentity['lockDomain'], { kind: 'repository' }>, timeoutMs = CHILD_ACK_TIMEOUT_MS): Promise<ScopedMeshLockOwnerRecord | undefined> {
    let previous: any;
    try { previous = JSON.parse(fs.readFileSync(ownerFile, 'utf8')); }
    catch (error: any) {
      if (error?.code === 'ENOENT') return undefined;
      throw new Error(`Prior repository lock owner evidence is unreadable: ${error?.message || error}`);
    }
    const sameCommonDir = typeof previous?.lockDomain?.commonDir === 'string' &&
      lockPathKey(previous.lockDomain.commonDir) === lockPathKey(domain.commonDir);
    const exactChannel = typeof previous?.channelPath === 'string' &&
      lockPathKey(previous.channelPath).startsWith(`${lockPathKey(this.lockPath)}.`) &&
      typeof previous?.token === 'string' && lockPathKey(previous.channelPath) === lockPathKey(`${this.lockPath}.${previous.token}`);
    if (previous?.protectedTreeScanError && Array.isArray(previous?.protectedTrees) && Array.isArray(previous?.protectedChildren)) {
      // Rebuild a complete descendant snapshot from the durable root birth ID.
      // On Windows this can still discover children after the owner and root
      // have exited because process-table ancestry retains ParentProcessId.
      // Never clear an error without a successful exact-identity scan.
      try {
        for (const tree of previous.protectedTrees) {
          if (tree.kind !== 'windows-job') continue;
          const descendants = await collectDescendantsAsync(tree.pid, tree.birthId);
          const identities = await getProcessBirthIds(descendants);
          for (const pid of descendants) {
            const birthId = identities.get(pid);
            if (!birthId) {
              if (probeProcessIdentity(pid) === 'exited') continue;
              throw new Error(`Process-tree descendant ${pid} still has no exact birth identity.`);
            }
            if (!previous.protectedChildren.some((child: any) => child.pid === pid && child.birthId === birthId)) {
              previous.protectedChildren.push({ pid, birthId, state: 'registered' });
            }
          }
        }
        delete previous.protectedTreeScanError;
        this.writeOwnerRecord(ownerFile, previous);
      } catch (error) {
        throw new Error(`Prior repository process-tree scan remains unresolved after a fresh recovery scan: ${(error as Error)?.message || error}`);
      }
    }
    const contextMatchesRun = !previous?.runIdentity || (previous.runIdentity.threadId === previous?.ownerContext?.threadId &&
      previous.runIdentity.runId === previous?.ownerContext?.runId && previous.runIdentity.operationId === previous?.ownerContext?.operationId &&
      previous.runIdentity.generation === previous?.ownerContext?.generation && previous.runIdentity.lockDomain?.kind === 'repository' &&
      lockPathKey(previous.runIdentity.lockDomain.commonDir || '') === lockPathKey(previous?.lockDomain?.commonDir || ''));
    if (previous?.version !== 1 || lockPathKey(previous?.lockPath || '') !== lockPathKey(this.lockPath) || previous?.lockDomain?.kind !== 'repository' ||
        !sameCommonDir || !exactChannel || !Number.isSafeInteger(previous?.ownerPid) || !previous?.ownerBirthId ||
        !Number.isSafeInteger(previous?.helperPid) || !previous?.helperBirthId ||
        (previous?.runIdentity?.lockDomain?.kind !== 'repository' && !(typeof previous?.ownerContext?.threadId === 'string' && previous.ownerContext.threadId)) ||
        (previous?.runIdentity?.lockDomain?.kind === 'repository' && lockPathKey(previous.runIdentity.lockDomain.commonDir || '') !== lockPathKey(domain.commonDir)) ||
        !contextMatchesRun || (previous?.ownerContext && (!previous.ownerContext.runId || !previous.ownerContext.operationId || !Number.isSafeInteger(previous.ownerContext.generation))) ||
        !Array.isArray(previous?.protectedChildren) || !Array.isArray(previous?.protectedTrees) || previous?.protectedTreeScanError || typeof previous?.releaseRequested !== 'boolean') {
      const details = [
        previous?.protectedTreeScanError ? `tree scan: ${previous.protectedTreeScanError}` : undefined,
        !Array.isArray(previous?.protectedChildren) ? 'protectedChildren missing' : undefined,
        !Array.isArray(previous?.protectedTrees) ? 'protectedTrees missing' : undefined,
        previous?.runIdentity?.lockDomain?.kind !== 'repository' && !previous?.ownerContext?.threadId ? 'run identity missing' : undefined,
      ].filter(Boolean).join('; ');
      throw new Error(`Prior repository lock owner is missing an exact run, helper, domain, or protected-subtree receipt.${details ? ` ${details}` : ''}`);
    }
    const helperState = await this.waitForIdentityExit(previous.helperPid, previous.helperBirthId, timeoutMs);
    if (helperState !== 'exited') throw new Error(`Prior repository helper is ${helperState}; the domain remains quarantined.`);
    for (const child of previous.protectedChildren) {
      if (!Number.isSafeInteger(child?.pid) || !child?.birthId || child?.state !== 'registered') {
        throw new Error('Prior repository lock has an incomplete protected-subtree identity; the domain remains quarantined.');
      }
      const childState = await this.waitForIdentityExit(child.pid, child.birthId, timeoutMs);
      if (childState !== 'exited') throw new Error(`Prior repository protected child ${child.pid} is ${childState}; the domain remains quarantined.`);
    }
    for (const tree of previous.protectedTrees) {
      if (!this.protectedTreeIsEmpty(tree)) throw new Error('Prior repository process-tree boundary is active or unverifiable; the domain remains quarantined.');
      if (tree.kind === 'windows-job' && (!tree.guardianPid || !tree.guardianBirthId ||
          await this.waitForIdentityExit(tree.guardianPid, tree.guardianBirthId, timeoutMs) !== 'exited')) {
        throw new Error('Prior repository tree guardian is not confirmed exited; the domain remains quarantined.');
      }
    }
    const ownerState = await probeProcessIdentityAsync(previous.ownerPid, previous.ownerBirthId);
    if (ownerState !== 'exited' && previous.releaseRequested !== true) {
      throw new Error(`Prior repository owner is ${ownerState} without a durable release request; the domain remains quarantined.`);
    }
    const exitReceipt = verifyScopedRepositoryOwnerExitReceipt(previous, this.lockPath, domain);
    if (!exitReceipt.confirmed) throw new Error(`Prior repository exit receipt is not confirmed: ${exitReceipt.reason || 'unknown proof failure'}.`);
    // The mutex/flock has already been acquired by this helper. Keep the exact
    // predecessor receipt in the successor owner record so a concurrent
    // release confirmer can distinguish verified handoff from an overwrite.
    const current = JSON.parse(fs.readFileSync(ownerFile, 'utf8'));
    if (current?.token !== previous.token || current?.channelPath !== previous.channelPath) {
      throw new Error('Prior repository owner changed during exit verification; the domain remains quarantined.');
    }
    return previous as ScopedMeshLockOwnerRecord;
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
    return lease ? { pid: lease.helperPid, birthId: lease.helperBirthId, channelPath: lease.channelPath,
      lockPath: this.lockPath, lockDomain: lease.lockDomain, ownerToken: lease.token,
      runIdentity: lease.ownerRecord.runIdentity, ownerContext: lease.ownerRecord.ownerContext } : undefined;
  }

  public confirmHelperExit(evidence: MeshLockHelperEvidence): boolean {
    if (evidence.lockDomain) {
      const domain = evidence.lockDomain;
      const storageDir = path.dirname(path.dirname(path.dirname(path.resolve(evidence.lockPath || ''))));
      const expectedPath = domain.kind === 'repository'
        ? meshRepositoryMergeLockPath(storageDir, domain.commonDir)
        : meshTargetMergeLockPath(storageDir, domain.commonDir, domain.ref);
      if (!evidence.lockPath || path.resolve(expectedPath) !== path.resolve(evidence.lockPath) ||
          !evidence.channelPath.startsWith(`${path.resolve(evidence.lockPath)}.`)) return false;
    }
    if (evidence.native) {
      try {
        const receipt = JSON.parse(fs.readFileSync(evidence.native.statePath, 'utf8'));
        const proof = receipt?.releaseProof;
        const sameRun = (left: any, right: any) => left?.threadId === right?.threadId && left?.runId === right?.runId &&
          left?.operationId === right?.operationId && left?.generation === right?.generation &&
          left?.deliveryTarget?.branch === right?.deliveryTarget?.branch && left?.deliveryTarget?.ref === right?.deliveryTarget?.ref &&
          left?.deliveryTarget?.repositoryPath === right?.deliveryTarget?.repositoryPath && left?.deliveryTarget?.checkoutPath === right?.deliveryTarget?.checkoutPath &&
          left?.deliveryTarget?.baseCommit === right?.deliveryTarget?.baseCommit &&
          JSON.stringify(left?.lockDomain) === JSON.stringify(right?.lockDomain);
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
    if (evidence.lockDomain?.kind === 'repository') {
      if (!evidence.lockPath || !evidence.ownerToken) return false;
      try {
        const owner = JSON.parse(fs.readFileSync(`${evidence.lockPath}.owner.json`, 'utf8'));
        const current = owner?.token === evidence.ownerToken && owner?.channelPath === evidence.channelPath ? owner : undefined;
        const predecessor = owner?.predecessorReceipt?.token === evidence.ownerToken && owner?.predecessorReceipt?.channelPath === evidence.channelPath
          ? owner.predecessorReceipt : undefined;
        const receipt: any = current || predecessor;
        if (!receipt || receipt.helperPid !== evidence.pid || receipt.helperBirthId !== evidence.birthId ||
            receipt.lockDomain?.kind !== 'repository' || lockPathKey(receipt.lockDomain.commonDir || '') !== lockPathKey(evidence.lockDomain.commonDir) ||
            !Array.isArray(receipt.protectedChildren) || !Array.isArray(receipt.protectedTrees) || receipt.protectedTreeScanError ||
            JSON.stringify(receipt.runIdentity) !== JSON.stringify(evidence.runIdentity) || JSON.stringify(receipt.ownerContext) !== JSON.stringify(evidence.ownerContext)) return false;
        const normalized = { ...receipt, version: 1, lockPath: evidence.lockPath,
          channelPath: evidence.channelPath };
        if (!verifyScopedRepositoryOwnerExitReceipt(normalized, evidence.lockPath, evidence.lockDomain).confirmed) return false;
      } catch { return false; }
    }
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
      void lease.releasePromise.then(async (confirmed) => {
        if (confirmed && await this.confirmRepositoryLeaseSubtreeExit(lease)) this.retireOwnerRecord(lease);
      });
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
      // This awaited boundary must keep the host alive until release evidence
      // arrives or the bounded timeout fires. An unref'ed timeout lets Node
      // exit with the durable run still awaiting subtree confirmation.
      let timer: NodeJS.Timeout | undefined;
      const confirmed = await Promise.race([pending, new Promise<boolean>((resolve) => { timer = setTimeout(() => resolve(false), timeoutMs); })]);
      if (timer) clearTimeout(timer);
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
    });
    const confirmed = await Promise.race([pending, timeout]);
    if (timer) clearTimeout(timer);
    if (!confirmed) return false;
    if (!await this.confirmRepositoryLeaseSubtreeExit(lease, timeoutMs)) return false;
    const retired = this.retireOwnerRecord(lease);
    if (retired) this.stopProtectedTreeWatcher(lease);
    return retired;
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

  async acquire(onWait?: () => void, cancelled?: () => boolean, timeoutMs?: number, tryOnly = false, nativeWindowsV2TryLock = false,
    nativeRunIdentity?: NativeMergeRunIdentity, ownerContext?: MeshLockOwnerContext): Promise<(() => void) | undefined> {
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
      // Git fences and scoped locks need exact worker and subtree receipts.
      const isMergeLock = path.basename(this.lockPath).toLowerCase() === 'merge.lock' ||
        this.lockDomain || path.basename(path.dirname(path.dirname(this.lockPath))) === 'merge-locks';
      if (!isMergeLock) {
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
    }
    let windowsHelperIdentity: MeshLockHelperEvidence | undefined;
    // On Windows the contention budget starts after exact worker identity is published.
    let deadline = process.platform === 'win32' || timeoutMs === undefined ? undefined : Date.now() + timeoutMs;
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
        }, WINDOWS_HELPER_START_TIMEOUT_MS);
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
    const effectiveDomain = nativeRunIdentity?.lockDomain || this.lockDomain;
    let previousRepositoryOwner: ScopedMeshLockOwnerRecord | undefined;
    if (effectiveDomain?.kind === 'repository') {
      const provisionalLease = { helper: child, channelPath, helperPid: process.platform === 'win32' ? windowsHelperIdentity?.pid : child.pid } as MeshLockLease;
      try {
        previousRepositoryOwner = await this.confirmPreviousRepositoryOwner(`${this.lockPath}.owner.json`, effectiveDomain, timeoutMs ?? CHILD_ACK_TIMEOUT_MS);
      } catch (error: any) {
        this.signalRelease(provisionalLease);
        await this.waitForLeaseRelease(provisionalLease);
        let prior: any;
        try { prior = JSON.parse(fs.readFileSync(`${this.lockPath}.owner.json`, 'utf8')); } catch {}
        throw new MeshLockAcquisitionError(`Repository lock domain is quarantined by unresolved predecessor evidence: ${error?.message || error}`,
          'unconfirmed', { pid: prior?.helperPid, birthId: prior?.helperBirthId,
            lockPath: this.lockPath, channelPath: prior?.channelPath || `${this.lockPath}.owner.json`, lockDomain: effectiveDomain }, { cause: error });
      }
    }
    const ownerFile = `${this.lockPath}.owner.json`;
    const temp = `${ownerFile}.${process.pid}.${token}.tmp`;
    const helperPid = process.platform === 'win32' ? windowsHelperIdentity?.pid : child.pid;
    let helperBirthId: string | undefined;
    try {
      helperBirthId = process.platform === 'win32'
        ? windowsHelperIdentity?.birthId
        : (helperPid ? getProcessBirthId(helperPid) : undefined);
      const ownerBirthId = getProcessBirthId(process.pid);
      if (effectiveDomain?.kind === 'repository' && (!helperPid || !helperBirthId || !ownerBirthId ||
          (!ownerContext?.threadId && !nativeRunIdentity?.threadId))) {
        throw new Error('Repository lock owner cannot be persisted without exact owner, helper, run and domain identities.');
      }
      const ownerRecord: ScopedMeshLockOwnerRecord = { version: 1, token, lockPath: this.lockPath,
        lockDomain: effectiveDomain, channelPath, ownerPid: process.pid, ownerBirthId: ownerBirthId || '', pid: process.pid, birthId: ownerBirthId || '',
        helperPid: helperPid || 0, helperBirthId: helperBirthId || '', ownerContext, runIdentity: nativeRunIdentity,
        acquiredAt: Date.now(), releaseRequested: false, protectedChildren: [], protectedTrees: [],
        ...(previousRepositoryOwner ? { predecessorReceipt: { token: previousRepositoryOwner.token,
          channelPath: previousRepositoryOwner.channelPath, ownerPid: previousRepositoryOwner.ownerPid,
          ownerBirthId: previousRepositoryOwner.ownerBirthId, helperPid: previousRepositoryOwner.helperPid,
          helperBirthId: previousRepositoryOwner.helperBirthId, lockDomain: previousRepositoryOwner.lockDomain,
          runIdentity: previousRepositoryOwner.runIdentity, ownerContext: previousRepositoryOwner.ownerContext,
          protectedChildren: previousRepositoryOwner.protectedChildren, protectedTrees: previousRepositoryOwner.protectedTrees,
          releaseRequested: previousRepositoryOwner.releaseRequested,
          confirmedAt: new Date().toISOString() } } : {}) };
      this.writeOwnerRecord(ownerFile, ownerRecord);
      try { fs.unlinkSync(temp); } catch {}
      const lease: MeshLockLease = { token, helper: child, helperPid, helperBirthId, channelPath,
        lockDomain: effectiveDomain, ownerContext, ownerFile, ownerRecord, childAcks, childBirthIds, detachedChildren };
      this.activeLease = lease;
      MeshFileLock.locallyHeldPaths.add(lockPathKey(this.lockPath));
      const release = () => {
        if (this.activeLease !== lease) return;
        try {
          const owner = JSON.parse(fs.readFileSync(ownerFile, 'utf8'));
          if (owner.token === token) {
            owner.releaseRequested = true;
            this.writeOwnerRecord(ownerFile, owner);
            lease.ownerRecord = owner;
          }
        } catch {}
        this.activeLease = undefined;
        MeshFileLock.locallyHeldPaths.delete(lockPathKey(this.lockPath));
        lease.releasePromise = this.waitForLeaseRelease(lease);
        this.signalRelease(lease);
      };
      if (process.platform === 'win32' && !nativeWindowsV2TryLock) {
        const nativeStatePath = `${this.lockPath}.native-host.json`;
        try {
          const previous = JSON.parse(fs.readFileSync(nativeStatePath, 'utf8'));
          const released = path.basename(this.lockPath).toLowerCase() === 'merge.lock'
            ? readNativeMergeRecord(path.dirname(this.lockPath))?.state === 'released'
            : previous?.mutexName === windowsMeshMutexName(this.lockPath) && hasCompleteNativeReleaseReceipt(previous);
          if (!released) {
            throw new Error('A prior native merge lease is not backed by a complete release receipt.');
          }
        } catch (error: any) {
          if (error?.code !== 'ENOENT') {
            await this.releaseAndConfirm(release, CHILD_ACK_TIMEOUT_MS);
            throw new MeshLockAcquisitionError(`Native merge lease evidence is unresolved: ${error?.message || error}`,
              'unconfirmed', { channelPath: nativeStatePath }, { cause: error });
          }
        }
      }
      return release;
    } catch (error) {
      try { fs.unlinkSync(temp); } catch {}
      const stopped = await this.stopUnleasedHelper(child, channelPath, windowsHelperIdentity);
      throw new MeshLockAcquisitionError(String((error as Error)?.message || error), stopped.confirmed ? 'not_acquired' : 'unconfirmed', stopped.evidence, { cause: error });
    }
  }

  async attachChildPid(pid: number | undefined, cancelled?: () => boolean, expectedBirthId?: string): Promise<string | void> {
    const lease = this.activeLease;
    if (!pid || !lease) return Promise.resolve();
    if (cancelled?.()) return Promise.reject(new Error('Child registration cancelled because the merge task is no longer active.'));
    const registeredBirthId = lease.childBirthIds.get(pid);
    if (expectedBirthId && registeredBirthId === expectedBirthId && this.isPidAlive(lease.helperPid) &&
        !fs.existsSync(`${lease.channelPath}.error`) && !fs.existsSync(`${lease.channelPath}.done`)) {
      return Promise.resolve(registeredBirthId);
    }
    const childBirthId = expectedBirthId || getProcessBirthId(pid);
    let trackedPid = pid;
    let trackedBirthId = childBirthId;
    let processGroupId: number | undefined;
    if (lease.lockDomain?.kind === 'repository') {
      const initialState = childBirthId ? probeProcessIdentity(pid, childBirthId) : probeProcessIdentity(pid);
      if (initialState === 'exited') return Promise.resolve(childBirthId);
      if (!childBirthId || initialState !== 'alive') {
        return Promise.reject(new Error(`Cannot register repository-protected child ${pid} without a live exact birth identity.`));
      }
      try {
        const current = JSON.parse(fs.readFileSync(lease.ownerFile, 'utf8'));
        if (current?.token !== lease.token || current?.channelPath !== lease.channelPath ||
            current?.lockDomain?.kind !== 'repository' || lockPathKey(current.lockDomain.commonDir || '') !== lockPathKey(lease.lockDomain.commonDir)) {
          throw new Error('Repository owner record changed before child registration.');
        }
        current.protectedTrees = Array.isArray(current.protectedTrees) ? current.protectedTrees : [];
        if (process.platform === 'win32') {
          // Windows can recycle a PID before this repository lease finishes.
          const treeKey = crypto.createHash('sha256').update(pid + ':' + childBirthId).digest('base64url').slice(0, 16);
          const jobName = 'Local\\AgentMeshRepoTree-' + lease.token.replace(/-/g, '') + '-' + treeKey;
          const treePrefix = lease.channelPath + '.tree.' + treeKey;
          const tree: ScopedMeshLockOwnerRecord['protectedTrees'][number] = { kind: 'windows-job', pid, birthId: childBirthId, jobName, state: 'enrolling' };
          current.protectedTrees.push(tree);
          this.writeOwnerRecord(lease.ownerFile, current);
          lease.ownerRecord = current;
          const guardian = spawn(path.resolve(__dirname, '../../bin/agent-bridge-windows-job.exe'),
            ['--protect-tree', jobName, String(pid), childBirthId, treePrefix], { stdio: ['ignore', 'ignore', 'pipe'], detached: true, windowsHide: true });
          let guardianError = '';
          guardian.stderr?.on('data', (chunk: Buffer) => { guardianError += chunk.toString(); });
          guardian.unref?.();
          if (!guardian.pid) throw new Error('Repository process-tree guardian did not start.');
          const guardianBirthId = getProcessBirthId(guardian.pid);
          const boundPath = `${treePrefix}.bound`;
          const deadline = Date.now() + CHILD_ACK_TIMEOUT_MS;
          let bound = false;
          while (Date.now() < deadline) {
            const marker = readOptionalText(boundPath)?.trim();
            if (marker === `${pid}:${childBirthId}:${jobName}` && guardianBirthId && probeProcessIdentity(guardian.pid, guardianBirthId) === 'alive') { bound = true; break; }
            if (guardian.exitCode !== null || guardian.signalCode !== null) break;
            await sleep(20);
          }
          if (!bound) throw new Error(`Windows repository Job did not durably confirm process-tree enrollment. ${guardianError.trim()}`);
          const latest = JSON.parse(fs.readFileSync(lease.ownerFile, 'utf8')) as ScopedMeshLockOwnerRecord;
          const enrolled = latest.protectedTrees.find(entry => entry.kind === 'windows-job' &&
            entry.pid === pid && entry.birthId === childBirthId && entry.jobName === jobName);
          if (latest.token !== lease.token || latest.channelPath !== lease.channelPath || enrolled?.kind !== 'windows-job' ||
              enrolled.state !== 'enrolling' || latest.releaseRequested) {
            throw new Error('Repository owner record changed during process-tree enrollment.');
          }
          enrolled.guardianPid = guardian.pid;
          enrolled.guardianBirthId = guardianBirthId!;
          enrolled.state = 'bound';
          latest.protectedChildren.push({ pid, birthId: childBirthId, state: 'registered' });
          latest.protectedChildren.push({ pid: guardian.pid, birthId: guardianBirthId!, state: 'registered' });
          this.writeOwnerRecord(lease.ownerFile, latest);
          lease.ownerRecord = latest;
          trackedPid = guardian.pid;
          trackedBirthId = guardianBirthId;
        } else {
          const observedGroup = Number(spawnSync('ps', ['-o', 'pgid=', '-p', String(pid)], { encoding: 'utf8', windowsHide: true, timeout: 3_000 }).stdout?.trim());
          if (!Number.isSafeInteger(observedGroup) || observedGroup !== pid) {
            throw new Error(`Repository-protected child ${pid} is not an isolated process-group leader; shared Git writes are refused.`);
          }
          processGroupId = observedGroup;
          const prior = current.protectedTrees.find((entry: any) => entry.pid === pid);
          if (prior && (prior.birthId !== childBirthId || prior.processGroupId !== processGroupId)) throw new Error(`Repository child PID ${pid} was reused before registration completed.`);
          if (!prior) current.protectedTrees.push({ kind: 'posix-process-group', pid, birthId: childBirthId, processGroupId, state: 'bound' });
          current.protectedChildren = Array.isArray(current.protectedChildren) ? current.protectedChildren : [];
          if (!current.protectedChildren.some((entry: any) => entry.pid === pid && entry.birthId === childBirthId)) current.protectedChildren.push({ pid, birthId: childBirthId, state: 'registered' });
          this.writeOwnerRecord(lease.ownerFile, current);
          lease.ownerRecord = current;
        }
      } catch (error) { return Promise.reject(error); }
      this.startProtectedTreeWatcher(lease);
    }
    lease.detachedChildren.delete(pid);
    return new Promise<string | void>((resolve, reject) => {
      const ackPath = `${lease.channelPath}.child.${trackedPid}`;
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
            const acknowledgedBirthId = /^tracked:([0-9]+)$/.exec(ack)?.[1];
            if (!acknowledgedBirthId && ack !== 'missing') throw new Error('Invalid mesh lock child acknowledgement.');
            if (acknowledgedBirthId && trackedBirthId && acknowledgedBirthId !== trackedBirthId) throw new Error('Mesh lock helper acknowledged a different child process birth identity.');
            if (lease.lockDomain?.kind === 'repository' && (!childBirthId || probeProcessIdentity(pid, childBirthId) === 'unknown')) {
              throw new Error('Repository-protected child identity became unknown during helper registration.');
            }
            finish(undefined, childBirthId || acknowledgedBirthId);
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
          const commandPath = `${lease.channelPath}.command.child.${trackedPid}`;
          const tempPath = `${commandPath}.${crypto.randomUUID()}.tmp`;
          fs.writeFileSync(tempPath, 'CHILD');
          fs.renameSync(tempPath, commandPath);
        } catch (error) {
          finish(error as Error);
        }
      } else {
        try {
        lease.helper.stdin!.write(`CHILD ${trackedPid}${processGroupId ? ` ${processGroupId}` : ''}\n`, (error) => {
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
    if (process.platform === 'win32') {
      const mutexName = windowsMeshMutexName(this.lockPath);
      const helperPath = `${this.lockPath}.${token}.mutex-helper.ps1`;
      const script = `$ErrorActionPreference = 'Stop'
$mutex = [System.Threading.Mutex]::new($false, $args[0])
$channel = $args[1]
$helperPath = $args[2]
$ownerPid = [int]$args[3]
$tryOnly = $args[4] -eq '1'
$workerStart = (Get-Process -Id $PID -ErrorAction Stop).StartTime.ToFileTimeUtc()
[System.IO.File]::WriteAllText($channel + '.helper-birth', [string]$workerStart)
$held = $false
$ownerStart = (Get-Process -Id $ownerPid -ErrorAction Stop).StartTime.ToUniversalTime().Ticks
$children = [System.Collections.Generic.Dictionary[int,long]]::new()
$childPrefix = [System.IO.Path]::GetFileName($channel + '.command.child.')
$exitPrefix = [System.IO.Path]::GetFileName($channel + '.command.exit.')
function Test-OwnerAlive {
  try { $owner = Get-Process -Id $ownerPid -ErrorAction Stop; return $owner.StartTime.ToUniversalTime().Ticks -eq $ownerStart } catch { return $false }
}
try {
  $started = $channel + '.started'
  [System.IO.File]::WriteAllText($started + '.tmp', ([string]$PID + ':' + [string]$workerStart))
  [System.IO.File]::Move($started + '.tmp', $started)
  if ($tryOnly) {
    try { $held = $mutex.WaitOne(0) } catch [System.Threading.AbandonedMutexException] { $held = $true }
    if (-not $held) { [System.IO.File]::WriteAllText($channel + '.busy', 'busy'); return }
  }
  while (-not $held -and (Test-OwnerAlive) -and -not (Test-Path -LiteralPath ($channel + '.cancel'))) {
    try { $held = $mutex.WaitOne(100) } catch [System.Threading.AbandonedMutexException] { $held = $true }
  }
  if (-not $held -or (Test-Path -LiteralPath ($channel + '.cancel'))) { return }
  [System.IO.File]::WriteAllText($channel + '.ready', 'ready')
  $release = $false
  while (-not $release) {
    foreach ($command in (Get-ChildItem -Path ($channel + '.command.child.*') -ErrorAction SilentlyContinue)) {
      $pidValue = 0
      $pidText = $command.Name.Substring($childPrefix.Length)
      # Ignore temporary files until the writer atomically publishes the PID-only name.
      if (-not [int]::TryParse($pidText, [ref]$pidValue)) { continue }
      $ack = 'missing'
      try {
        $startedAt = (Get-Process -Id $pidValue -ErrorAction Stop).StartTime
        $children[$pidValue] = $startedAt.ToUniversalTime().Ticks
        $ack = 'tracked:' + $startedAt.ToFileTimeUtc().ToString([System.Globalization.CultureInfo]::InvariantCulture)
      } catch { }
      $ackPath = $channel + '.child.' + $pidValue
      $temporaryAck = $ackPath + '.tmp'
      [System.IO.File]::WriteAllText($temporaryAck, $ack)
      [System.IO.File]::Move($temporaryAck, $ackPath)
      Remove-Item -LiteralPath $command.FullName -Force -ErrorAction SilentlyContinue
    }
    foreach ($command in (Get-ChildItem -Path ($channel + '.command.exit.*') -ErrorAction SilentlyContinue)) {
      $pidValue = 0
      $pidText = $command.Name.Substring($exitPrefix.Length)
      if (-not [int]::TryParse($pidText, [ref]$pidValue)) { continue }
      $children.Remove($pidValue)
      Remove-Item -LiteralPath $command.FullName -Force -ErrorAction SilentlyContinue
    }
    $release = (Test-Path -LiteralPath ($channel + '.release')) -or (Test-Path -LiteralPath ($channel + '.cancel')) -or -not (Test-OwnerAlive)
    if (-not $release) { Start-Sleep -Milliseconds 25 }
  }
  while ($children.Count -gt 0) {
    foreach ($pidValue in @($children.Keys)) { try { $process = Get-Process -Id $pidValue -ErrorAction Stop; if ($process.StartTime.ToUniversalTime().Ticks -ne $children[$pidValue]) { $children.Remove($pidValue) } } catch { $children.Remove($pidValue) } }
    if ($children.Count -gt 0) { Start-Sleep -Milliseconds 100 }
  }
} catch {
  [System.IO.File]::WriteAllText($channel + '.error', ($_ | Out-String))
} finally {
  if ($held) { $mutex.ReleaseMutex() }
  $mutex.Dispose()
  Get-ChildItem -Path ($channel + '.*') -ErrorAction SilentlyContinue | Where-Object { $_.Name -notin @(([System.IO.Path]::GetFileName($channel + '.error')), ([System.IO.Path]::GetFileName($channel + '.done')), ([System.IO.Path]::GetFileName($channel + '.busy'))) } | Remove-Item -Force -ErrorAction SilentlyContinue
  [System.IO.File]::WriteAllText($channel + '.done', 'done')
  Remove-Item -LiteralPath ($channel + '.done') -Force -ErrorAction SilentlyContinue
  Remove-Item -LiteralPath $helperPath -Force -ErrorAction SilentlyContinue
  [System.IO.File]::WriteAllText($channel + '.released', ([string]$PID + ':' + [string]$workerStart))
}
`;
      fs.writeFileSync(helperPath, script, 'utf8');
      const launcherPath = `${helperPath}.launch.ps1`;
      fs.writeFileSync(launcherPath, `$ErrorActionPreference = 'Stop'
$workerArgs = @('-NoLogo', '-NoProfile', '-NonInteractive', '-ExecutionPolicy', 'Bypass', '-File', $args[0], $args[1], $args[2], $args[0], $args[3], $args[4])
$command = 'powershell.exe ' + (($workerArgs | ForEach-Object { '"' + $_.Replace('"', '""') + '"' }) -join ' ')
try {
  $startup = New-CimInstance -ClassName Win32_ProcessStartup -ClientOnly -Property @{ ShowWindow = [uint16]0 }
  $result = Invoke-CimMethod -ClassName Win32_Process -MethodName Create -Arguments @{ CommandLine = $command; ProcessStartupInformation = $startup }
  if ($result.ReturnValue -ne 0) { throw "Win32_Process.Create returned $($result.ReturnValue)" }
  [System.IO.File]::WriteAllText($args[2] + '.helper-pid', [string]$result.ProcessId)
} catch {
  [System.IO.File]::WriteAllText($args[2] + '.launch-error', ($_ | Out-String))
  exit 1
}
`, 'utf8');
      const helper = spawn(windowsPowerShell, ['-NoLogo', '-NoProfile', '-NonInteractive', '-ExecutionPolicy', 'Bypass', '-File', launcherPath, helperPath, mutexName, channelPath, String(process.pid), tryOnly ? '1' : '0'], { stdio: 'ignore', windowsHide: true });
      helper.unref?.();
      helper.once('close', () => { try { fs.unlinkSync(launcherPath); } catch {} });
      return helper;
    }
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
