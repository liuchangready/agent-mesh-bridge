import * as crypto from 'crypto';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { spawn } from 'child_process';
import { spawnSync } from 'child_process';
import { WindowsTaskLock, windowsMeshMutexName, windowsPowerShell } from './windows-process-helper';
import { collectDescendantsAsync, getProcessBirthId, getProcessBirthIds, probeProcessIdentity, probeProcessIdentityAsync, releaseWindowsRepositorySnapshot, sampleWindowsRepositoryDescendantIdentities } from './platform';
import { requestWindowsMergeHost } from './windows-merge-host';
import { bindWindowsMergeJob, finishWindowsMergeJob, openWindowsMergeJob, spawnWindowsMergeJob } from './windows-job';
import { gitExecutable, spawnGitSync, verifyExactLocalBranchRef } from './git-worktree';
import { readNativeMergeRecord } from './shutdown-preflight';

const sleep = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));
const CHILD_ACK_TIMEOUT_MS = 10_000;

let repositoryExitSnapshotProvider: (() => unknown) | undefined;
/** Test hook for the exit-only repository snapshot fallback. */
export function setRepositoryExitSnapshotProvider(provider?: () => unknown): void { repositoryExitSnapshotProvider = provider; }

export function repositorySnapshotShowsNewerIdentity(rows: unknown, pid: number, birthId: string): boolean {
  if (!Array.isArray(rows) || !Number.isSafeInteger(pid) || pid <= 0 || !/^\d{1,19}$/.test(birthId)) return false;
  const matches = rows.filter(row => row?.ProcessId === pid);
  if (matches.length !== 1 || typeof matches[0].Created !== 'string' || !/^\d{1,19}$/.test(matches[0].Created)) return false;
  try { const original = BigInt(birthId); const current = BigInt(matches[0].Created); return original > 0n && current > original && current <= 0x7fffffffffffffffn; } catch { return false; }
}

function repositoryChildExited(pid: number, birthId: string): boolean {
  const state = probeProcessIdentity(pid, birthId);
  if (state !== 'unknown' || process.platform !== 'win32') return state === 'exited';
  try {
    const rows = repositoryExitSnapshotProvider ? repositoryExitSnapshotProvider() : (() => {
      const result = spawnSync(path.resolve(__dirname, '../../bin/agent-bridge-windows-job.exe'), ['--process-snapshot'], { encoding: 'utf8', windowsHide: true, timeout: 5000, maxBuffer: 32 * 1024 * 1024 });
      if (result.status !== 0 || result.error) throw new Error('Native process snapshot failed.');
      return JSON.parse(result.stdout);
    })();
    return repositorySnapshotShowsNewerIdentity(rows, pid, birthId);
  } catch { return false; }
}
const WINDOWS_HELPER_START_TIMEOUT_MS = 30_000;
class GuardianCommitNotificationError extends Error {
  constructor(message: string, readonly identity?: string) { super(message); }
}
class GuardianPendingRegistrationError extends Error {}
class ScopedRepositoryScanError extends Error {
  constructor(readonly pid: number, readonly birthId: string, cause: unknown) {
    super(`Repository process scan failed for ${pid}/${birthId}: ${String((cause as Error)?.message || cause)}`);
  }
}
class UnresolvedScopedRepositoryScanGap extends Error {}
class RepositoryScanProbeUnavailable extends Error {
  constructor(readonly pid: number, readonly birthId: string, state: string) {
    super(`Cannot verify repository scan source ${pid}/${birthId}: ${state}.`);
  }
}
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

function repositoryGuardianPrefix(lockPath: string, token: string, pid: number, birthId: string): string {
  const key = crypto.createHash('sha256').update(lockPathKey(lockPath)).update('\0').update(token)
    .update('\0').update(String(pid)).update('\0').update(birthId).digest('hex').slice(0, 32);
  return path.join(path.dirname(lockPath), `guardian-${key}`);
}

function repositoryExitWitness(owner: any, lockPath: string, kind: 'helper' | 'guardian', pid: number, birthId: string, tree?: any): { prefix: string; marker: string } {
  const binding = Buffer.from(JSON.stringify({ lockPath: lockPathKey(lockPath), domain: owner.lockDomain, token: owner.token,
    channel: lockPathKey(owner.channelPath), run: owner.runIdentity ?? null, context: owner.ownerContext ?? null,
    ...(owner.witnessTargetLease !== undefined ? { targetLease: owner.witnessTargetLease } : {}),
    ownerPid: owner.ownerPid, ownerBirthId: owner.ownerBirthId, helperPid: owner.helperPid, helperBirthId: owner.helperBirthId,
    kind, pid, birthId, tree: tree ? { pid: tree.pid, birthId: tree.birthId, jobName: tree.jobName, guardianBinding: tree.guardianBinding } : null })).toString('base64');
  const hash = crypto.createHash('sha256').update(binding).digest('hex').slice(0, 32);
  return { prefix: path.join(path.dirname(lockPath), `exit-witness-${hash}`), marker: `${pid}:${birthId}|${binding}` };
}

function repositoryWitnessConfirmed(owner: any, lockPath: string, kind: 'helper' | 'guardian', pid: number, birthId: string, tree?: any): boolean {
  if (owner.processExitWitnessProtocol !== 'native-handle-v1') return false;
  const witness = repositoryExitWitness(owner, lockPath, kind, pid, birthId, tree);
  return readOptionalText(witness.prefix + '.bound') === witness.marker && readOptionalText(witness.prefix + '.exited') === witness.marker;
}

export type RepositoryWitnessTargetLease = { mutexName: string; token: string; statePath: string; jobName: string; hostPid: number; hostBirthId: string };

async function startRepositoryExitWitness(owner: any, lockPath: string, kind: 'helper' | 'guardian', pid: number, birthId: string, tree?: any): Promise<void> {
  const witness = repositoryExitWitness(owner, lockPath, kind, pid, birthId, tree);
  const binding = witness.marker.slice(witness.marker.indexOf('|') + 1);
  if (fs.existsSync(witness.prefix + '.bound') || fs.existsSync(witness.prefix + '.exited')) throw new Error('Repository witness identity already has a receipt.');
  const child = spawn(path.resolve(__dirname, '../../bin/agent-bridge-windows-job.exe'),
    ['--witness-process-bound', String(pid), birthId, witness.prefix, binding], { stdio: 'ignore', detached: true, windowsHide: true });
  let spawnFailed = false;
  child.on('error', () => { spawnFailed = true; });
  child.unref();
  const deadline = Date.now() + CHILD_ACK_TIMEOUT_MS;
  while (Date.now() < deadline) {
    if (readOptionalText(witness.prefix + '.bound') === witness.marker) return;
    if (spawnFailed || child.exitCode !== null || child.signalCode !== null) break;
    await sleep(20);
  }
  throw new Error(`Exact ${kind} exit witness could not bind the original process.`);
}

function repositoryGuardianBinding(owner: any, lockPath: string, tree: any): string {
  const context = owner?.ownerContext;
  const run = owner?.runIdentity;
  if (!owner?.token || !owner?.channelPath || owner?.lockDomain?.kind !== 'repository' || !owner.lockDomain.commonDir ||
      !Number.isSafeInteger(owner.ownerPid) || !owner.ownerBirthId || !Number.isSafeInteger(owner.helperPid) || !owner.helperBirthId ||
      !context?.threadId || !context?.runId || !context?.operationId || !Number.isSafeInteger(context?.generation) || context.generation < 1 ||
      (run && (run.threadId !== context.threadId || run.runId !== context.runId || run.operationId !== context.operationId || run.generation !== context.generation))) {
    throw new Error('Repository guardian requires an exact run, lock domain, owner and helper binding.');
  }
  const prefix = repositoryGuardianPrefix(lockPath, owner.token, tree.pid, tree.birthId);
  return Buffer.from(JSON.stringify({ lockPath: lockPathKey(lockPath), token: owner.token,
    channelPath: lockPathKey(owner.channelPath), lockDomain: owner.lockDomain,
    ownerPid: String(owner.ownerPid), ownerBirthId: owner.ownerBirthId,
    helperPid: String(owner.helperPid), helperBirthId: owner.helperBirthId,
    runIdentity: owner.runIdentity ?? null, ownerContext: owner.ownerContext ?? null,
    rootPid: String(tree.pid), rootBirthId: tree.birthId, jobName: tree.jobName, prefix })).toString('base64');
}

function repositoryGuardianSeal(owner: any, lockPath: string, tree: any): string {
  if (tree.kind !== 'windows-job' || tree.state !== 'bound' || !Number.isSafeInteger(tree.pid) || !tree.birthId || !tree.jobName ||
      !Number.isSafeInteger(tree.guardianPid) || !tree.guardianBirthId || !Array.isArray(owner.protectedChildren) ||
      tree.guardianBinding !== repositoryGuardianBinding(owner, lockPath, tree)) throw new Error('Repository guardian binding is incomplete.');
  const root = owner.protectedChildren.filter((child: any) => child.pid === tree.pid && child.birthId === tree.birthId && child.state === 'registered');
  const guardian = owner.protectedChildren.filter((child: any) => child.pid === tree.guardianPid && child.birthId === tree.guardianBirthId && child.state === 'registered');
  if (root.length !== 1 || guardian.length !== 1) throw new Error('Repository guardian root or guardian registration is incomplete.');
  const children = owner.protectedChildren.filter((child: any) => child.witnessedBy?.rootPid === tree.pid && child.witnessedBy?.rootBirthId === tree.birthId)
    .map((child: any) => {
      const witness = child.witnessedBy;
      if (child.state !== 'registered' || !Number.isSafeInteger(child.pid) || child.pid <= 0 || !/^\d+$/.test(child.birthId || '') ||
          witness.guardianPid !== tree.guardianPid || witness.guardianBirthId !== tree.guardianBirthId || witness.jobName !== tree.jobName) {
        throw new Error('Repository guardian child registration is mismatched.');
      }
      return `${child.pid}.${child.birthId}`;
    }).sort();
  if (new Set(children).size !== children.length) throw new Error('Repository guardian child registration contains duplicates.');
  return JSON.stringify({ binding: tree.guardianBinding, guardianPid: String(tree.guardianPid), guardianBirthId: tree.guardianBirthId, children, finalScan: 'complete' });
}

function repositoryGuardianDrain(owner: any, lockPath: string, tree: any): string {
  const seal = JSON.parse(repositoryGuardianSeal(owner, lockPath, tree));
  return `${seal.binding}|${seal.guardianPid}|${seal.guardianBirthId}|${seal.children.join(',')}`;
}

function repositorySealDecision(owner: any, lockPath: string): { version: 1; seals: string[] } {
  if (!Array.isArray(owner.protectedTrees) || !owner.protectedTrees.length || !Array.isArray(owner.protectedChildren) ||
      !Array.isArray(owner.pendingProtectedChildren) || owner.pendingProtectedChildren.length || owner.protectedTreeScanError ||
      owner.protectedTreeScanFailureScope || owner.protectedTreeScanGaps?.length || owner.protectedTreeUnscopedScanError ||
      owner.protectedTreeProbeFailure || (owner.protectedTreeProbeFailures !== undefined && (!Array.isArray(owner.protectedTreeProbeFailures) || owner.protectedTreeProbeFailures.length)) || owner.guardianCommitError) throw new Error('Repository final seal decision is incomplete.');
  const seals = owner.protectedTrees.map((tree: any) => repositoryGuardianSeal(owner, lockPath, tree));
  if (new Set(seals).size !== seals.length) throw new Error('Repository final seal decision has duplicate trees.');
  const covered = new Set<string>();
  for (const tree of owner.protectedTrees) {
    covered.add(`${tree.pid}:${tree.birthId}`); covered.add(`${tree.guardianPid}:${tree.guardianBirthId}`);
    for (const child of owner.protectedChildren) if (child.witnessedBy?.rootPid === tree.pid && child.witnessedBy?.rootBirthId === tree.birthId) covered.add(`${child.pid}:${child.birthId}`);
  }
  if (!owner.protectedChildren.every((child: any) => child.state === 'registered' && covered.has(`${child.pid}:${child.birthId}`))) throw new Error('Repository seal decision omits a protected identity.');
  return { version: 1, seals };
}

function repositoryCommittedGuardianSeal(owner: any, lockPath: string, tree: any): string {
  const seal = JSON.parse(repositoryGuardianSeal(owner, lockPath, tree));
  if (owner.guardianSealDecision !== undefined) {
    const decision = repositorySealDecision(owner, lockPath);
    if (JSON.stringify(owner.guardianSealDecision) !== JSON.stringify(decision)) throw new Error('Repository seal decision changed.');
    seal.decisionHash = crypto.createHash('sha256').update(JSON.stringify(decision)).digest('hex');
  }
  return JSON.stringify(seal);
}

function verifyRepositoryGuardianTreeProof(owner: any, lockPath: string, tree: any, requireExit = true): boolean {
  try {
    const proof = JSON.parse(fs.readFileSync(repositoryGuardianPrefix(lockPath, owner.token, tree.pid, tree.birthId) + '.proof', 'utf8'));
    return proof?.version === 1 && proof?.binding === tree.guardianBinding && proof?.seal === repositoryCommittedGuardianSeal(owner, lockPath, tree) &&
      proof?.drained === repositoryGuardianDrain(owner, lockPath, tree) && proof?.result === 'exited' && proof?.activeProcesses === 0 &&
      typeof proof?.completedAt === 'string' && !Number.isNaN(Date.parse(proof.completedAt)) &&
      (!requireExit || (owner.processExitWitnessProtocol !== undefined
        ? repositoryWitnessConfirmed(owner, lockPath, 'guardian', tree.guardianPid, tree.guardianBirthId, tree)
        : probeProcessIdentity(tree.guardianPid, tree.guardianBirthId) === 'exited'));
  } catch { return false; }
}

function verifyRepositoryGuardianProofs(owner: any, lockPath: string): boolean {
  try {
    if (owner.guardianExitProofProtocol !== 'guardian-exit-v1' || process.platform !== 'win32' || !Array.isArray(owner.protectedTrees) ||
        !owner.protectedTrees.length || !Array.isArray(owner.protectedChildren)) return false;
    const covered = new Set<string>();
    if (owner.guardianSealDecision !== undefined && JSON.stringify(owner.guardianSealDecision) !== JSON.stringify(repositorySealDecision(owner, lockPath))) return false;
    for (const tree of owner.protectedTrees) {
      if (!verifyRepositoryGuardianTreeProof(owner, lockPath, tree)) return false;
      covered.add(`${tree.pid}:${tree.birthId}`); covered.add(`${tree.guardianPid}:${tree.guardianBirthId}`);
      for (const child of owner.protectedChildren) if (child.witnessedBy?.rootPid === tree.pid && child.witnessedBy?.rootBirthId === tree.birthId) covered.add(`${child.pid}:${child.birthId}`);
    }
    return owner.protectedChildren.every((child: any) => child?.state === 'registered' && covered.has(`${child.pid}:${child.birthId}`));
  } catch { return false; }
}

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
      !Array.isArray(owner.protectedChildren) || !Array.isArray(owner.protectedTrees)) {
    return { confirmed: false, reason: 'repository owner receipt is incomplete, mismatched, or not released' };
  }
  const hasGuardianProof = owner.guardianExitProofProtocol !== undefined;
  if (owner.helperWitnessEnrollment !== undefined) return { confirmed: false, reason: 'repository helper witness enrollment is incomplete' };
  if (owner.pendingProtectedChildren !== undefined && (!Array.isArray(owner.pendingProtectedChildren) || owner.pendingProtectedChildren.length > 0)) {
    return { confirmed: false, reason: 'repository owner has unconfirmed protected process identities' };
  }
  if (owner.guardianCommitError) return { confirmed: false, reason: 'repository guardian commit notification is unresolved' };
  if (owner.protectedTreeScanFailureScope !== undefined) return { confirmed: false, reason: 'repository scoped scan gap remains unresolved' };
  if (owner.protectedTreeScanGaps !== undefined && (!Array.isArray(owner.protectedTreeScanGaps) || owner.protectedTreeScanGaps.length > 0)) return { confirmed: false, reason: 'repository scan gaps remain unresolved' };
  if (owner.protectedTreeUnscopedScanError !== undefined) return { confirmed: false, reason: 'repository unscoped scan error remains unresolved' };
  if (owner.protectedTreeProbeFailure !== undefined) return { confirmed: false, reason: 'repository scan source identity is unresolved' };
  if (owner.protectedTreeProbeFailures !== undefined && (!Array.isArray(owner.protectedTreeProbeFailures) || owner.protectedTreeProbeFailures.length)) return { confirmed: false, reason: 'repository scan source identities are unresolved' };
  if (owner.protectedTreeScanError) return { confirmed: false, reason: 'repository process scan remains unresolved' };
  if (hasGuardianProof && !verifyRepositoryGuardianProofs(owner, lockPath)) return { confirmed: false, reason: 'required repository guardian exit proof is unavailable or mismatched' };
  const ownerState = probeProcessIdentity(owner.ownerPid, owner.ownerBirthId);
  if (ownerState !== 'exited' && owner.releaseRequested !== true) return { confirmed: false, reason: `repository owner is ${ownerState} without a durable release request` };
  if (owner.processExitWitnessProtocol !== undefined) {
    if (!repositoryWitnessConfirmed(owner, lockPath, 'helper', owner.helperPid, owner.helperBirthId)) return { confirmed: false, reason: 'repository helper exact exit witness is unavailable' };
  } else {
    const helperState = probeProcessIdentity(owner.helperPid, owner.helperBirthId);
    if (helperState !== 'exited') return { confirmed: false, reason: `repository helper is ${helperState}` };
  }
  for (const child of hasGuardianProof ? [] : owner.protectedChildren) {
    if (!Number.isSafeInteger(child?.pid) || typeof child?.birthId !== 'string' || !child.birthId || child.state !== 'registered' ||
        !repositoryChildExited(child.pid, child.birthId)) return { confirmed: false, reason: 'a protected child is live, unknown, or lacks an exact exit identity' };
  }
  for (const tree of hasGuardianProof ? [] : owner.protectedTrees) {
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
  repositoryClosing?: boolean;
  repositoryRegistrationsInFlight?: number;
  repositoryClosingRegistrationError?: string;
  repositoryClosePublishError?: string;
  repositoryReleaseState?: 'pending' | 'failed' | 'released';
  repositoryReleaseStage?: string;
  repositoryReleaseCallerTimedOut?: boolean;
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
  guardianExitProofProtocol?: 'guardian-exit-v1';
  processExitWitnessProtocol?: 'native-handle-v1';
  helperWitnessEnrollment?: 'pending';
  witnessTargetLease?: RepositoryWitnessTargetLease;
  guardianSealDecision?: { version: 1; seals: string[] };
  protectedChildren: Array<{ pid: number; birthId: string; state: 'registered'; witnessedBy?: {
    guardianPid: number; guardianBirthId: string; jobName: string; rootPid: number; rootBirthId: string;
  } }>;
  pendingProtectedChildren?: Array<{ pid: number; birthId: string; sourcePid: number; sourceBirthId: string; jobName?: string;
    candidateTrees: Array<{ pid: number; birthId: string; jobName: string }> }>;
  guardianCommitError?: string;
  guardianCommitErrorIdentity?: string;
  protectedTreeScanFailureScope?: { pid: number; birthId: string };
  protectedTreeScanGaps?: Array<{ pid: number; birthId: string; rootPid?: number; rootBirthId?: string; jobName?: string; guardianPid?: number; guardianBirthId?: string; error: string }>;
  protectedTreeUnscopedScanError?: string;
  protectedTreeProbeFailure?: { pid: number; birthId: string };
  protectedTreeProbeFailures?: Array<{ pid: number; birthId: string; rootPid: number; rootBirthId: string; jobName: string; guardianPid: number; guardianBirthId: string }>;
  protectedTrees: Array<
    | { kind: 'windows-job'; pid: number; birthId: string; guardianPid?: number; guardianBirthId?: string; guardianBinding?: string; jobName: string; state: 'enrolling' | 'bound' }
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
    pendingProtectedChildren?: ScopedMeshLockOwnerRecord['pendingProtectedChildren'];
    guardianCommitError?: string;
    protectedTreeScanFailureScope?: ScopedMeshLockOwnerRecord['protectedTreeScanFailureScope'];
    protectedTreeScanGaps?: ScopedMeshLockOwnerRecord['protectedTreeScanGaps'];
    protectedTreeUnscopedScanError?: string;
    protectedTreeProbeFailure?: ScopedMeshLockOwnerRecord['protectedTreeProbeFailure'];
    protectedTreeProbeFailures?: ScopedMeshLockOwnerRecord['protectedTreeProbeFailures'];
    protectedTrees: ScopedMeshLockOwnerRecord['protectedTrees'];
    releaseRequested: boolean;
    guardianExitProofProtocol?: ScopedMeshLockOwnerRecord['guardianExitProofProtocol'];
    processExitWitnessProtocol?: ScopedMeshLockOwnerRecord['processExitWitnessProtocol'];
    witnessTargetLease?: ScopedMeshLockOwnerRecord['witnessTargetLease'];
    guardianSealDecision?: ScopedMeshLockOwnerRecord['guardianSealDecision'];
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
  private closingRepositoryLease?: MeshLockLease;
  private readonly repositoryReleaseLeases = new WeakMap<() => void, MeshLockLease>();
  private activeNativeLease?: NativeMeshLockLease;
  private activeNativeCleanupLease?: NativeCleanupLockLease;
  private activeWindowsTaskLock?: { lock: WindowsTaskLock; release: () => Promise<void> };
  private async startWitness(owner: ScopedMeshLockOwnerRecord, kind: 'helper' | 'guardian', pid: number, birthId: string, tree?: any): Promise<void> {
    if (process.env.MESH_NATIVE_MERGE_WORKER === '1') throw new Error('Shared merge worker cannot own a repository lock.');
    return startRepositoryExitWitness(owner, this.lockPath, kind, pid, birthId, tree);
  }
  constructor(lockPath = path.join(os.homedir(), '.agent-mesh-bridge', 'merge.lock'), lockDomain?: NativeMergeRunIdentity['lockDomain']) {
    this.lockPath = lockPath;
    this.lockDomain = lockDomain;
  }

  private writeOwnerRecord(ownerFile: string, record: ScopedMeshLockOwnerRecord, durable = false): void {
    const temp = `${ownerFile}.${process.pid}.${record.token}.tmp`;
    if (durable) {
      const fd = fs.openSync(temp, 'w');
      try { fs.writeFileSync(fd, JSON.stringify(record)); fs.fsyncSync(fd); } finally { fs.closeSync(fd); }
    } else fs.writeFileSync(temp, JSON.stringify(record));
    const original = readOptionalText(ownerFile);
    for (let attempt = 0; ; attempt++) {
      try { fs.renameSync(temp, ownerFile); break; }
      catch (error: any) {
        if (process.platform !== 'win32' || !['EPERM', 'EACCES', 'EBUSY'].includes(error?.code) || attempt >= 19) throw error;
        Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 10);
        if (readOptionalText(ownerFile) !== original) throw new Error('Repository owner changed during atomic publication retry.');
      }
    }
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
      void this.scanProtectedTrees(lease);
    }, 25);
    timer.unref?.();
    lease.protectedTreeWatcher = timer;
  }

  private async scanProtectedTrees(lease: MeshLockLease, finalScan = false): Promise<boolean> {
    if (lease.protectedTreeScanActive) return false;
    lease.protectedTreeScanActive = true;
        try {
          const owner = JSON.parse(fs.readFileSync(lease.ownerFile, 'utf8'));
          if (owner?.token !== lease.token || owner?.channelPath !== lease.channelPath || owner?.lockDomain?.kind !== 'repository' ||
              !Array.isArray(owner.protectedTrees) || !Array.isArray(owner.protectedChildren)) throw new Error('Repository owner changed or its process records are incomplete during scanning.');
          await this.replayGuardianCommitNotifications(lease);
          if (owner.pendingProtectedChildren !== undefined && !Array.isArray(owner.pendingProtectedChildren)) throw new Error('Repository pending process identities are malformed.');
          let pendingUnresolved = false;
          if (owner.pendingProtectedChildren?.length) {
            try { await this.registerPendingProtectedChildren(lease); }
            catch (error) { if (error instanceof GuardianCommitNotificationError) throw error; pendingUnresolved = true; }
          }
          const refreshed = JSON.parse(fs.readFileSync(lease.ownerFile, 'utf8'));
          if (refreshed?.token !== lease.token || refreshed?.channelPath !== lease.channelPath ||
              (refreshed.pendingProtectedChildren !== undefined && !Array.isArray(refreshed.pendingProtectedChildren))) {
            throw new Error('Repository owner changed during protected process registration.');
          }
          if (refreshed.protectedTreePendingError && refreshed.protectedTreeScanError === refreshed.protectedTreePendingError) {
            delete refreshed.protectedTreeScanError;
            delete refreshed.protectedTreePendingError;
            this.writeOwnerRecord(lease.ownerFile, refreshed);
          }
          Object.assign(owner, refreshed);
          const known = new Map<string, { pid: number; birthId: string }>();
          const recoveryRoots = new Set<string>();
          if ((owner.protectedTreeScanError || owner.protectedTreeProbeFailure !== undefined || owner.protectedTreeProbeFailures !== undefined || owner.protectedTreeScanGaps !== undefined ||
              owner.protectedTreeUnscopedScanError !== undefined || owner.protectedTreeScanFailureScope !== undefined) && process.platform === 'win32') {
            if (owner.protectedTreeScanGaps !== undefined && !Array.isArray(owner.protectedTreeScanGaps)) throw new Error('Repository scan gap list is malformed.');
            for (const gap of owner.protectedTreeScanGaps || []) {
              if (!Number.isSafeInteger(gap?.pid) || gap.pid <= 0 || typeof gap.birthId !== 'string' || !gap.birthId ||
                  !Number.isSafeInteger(gap.rootPid) || !gap.rootBirthId || !gap.jobName || !gap.guardianPid || !gap.guardianBirthId ||
                  !owner.protectedTrees.some((tree: any) => tree.kind === 'windows-job' && tree.state === 'bound' && tree.pid === gap.rootPid &&
                    tree.birthId === gap.rootBirthId && tree.jobName === gap.jobName && tree.guardianPid === gap.guardianPid && tree.guardianBirthId === gap.guardianBirthId)) {
                throw new Error('Repository scan gap is incomplete or mismatched.');
              }
              const key = gap.pid + ':' + gap.birthId;
              recoveryRoots.add(key); known.set(key, { pid: gap.pid, birthId: gap.birthId });
            }
            const scope = owner.protectedTreeScanFailureScope;
            if (scope !== undefined) {
              if (!Number.isSafeInteger(scope?.pid) || scope.pid <= 0 || typeof scope.birthId !== 'string' || !scope.birthId) throw new Error('Repository scan failure scope is malformed.');
              const matchesTree = owner.protectedTrees.some((tree: any) => tree.kind === 'windows-job' && tree.pid === scope.pid && tree.birthId === scope.birthId);
              const matchesWitness = owner.protectedChildren.some((child: any) => child.pid === scope.pid && child.birthId === scope.birthId && child.witnessedBy &&
                owner.protectedTrees.some((tree: any) => tree.kind === 'windows-job' && tree.state === 'bound' &&
                  tree.pid === child.witnessedBy.rootPid && tree.birthId === child.witnessedBy.rootBirthId && tree.jobName === child.witnessedBy.jobName &&
                  tree.guardianPid === child.witnessedBy.guardianPid && tree.guardianBirthId === child.witnessedBy.guardianBirthId));
              if (!matchesTree && !matchesWitness) throw new Error('Repository scan failure scope is not bound to a protected tree.');
              const key = scope.pid + ':' + scope.birthId;
              recoveryRoots.add(key); known.set(key, { pid: scope.pid, birthId: scope.birthId });
            }
            const probeFailure = owner.protectedTreeProbeFailure;
            if (owner.protectedTreeProbeFailures !== undefined && !Array.isArray(owner.protectedTreeProbeFailures)) throw new Error('Repository probe failures are malformed.');
            for (const failure of owner.protectedTreeProbeFailures || []) {
              if (!owner.protectedTrees.some((tree: any) => tree.kind === 'windows-job' && tree.state === 'bound' && tree.pid === failure.rootPid && tree.birthId === failure.rootBirthId && tree.jobName === failure.jobName && tree.guardianPid === failure.guardianPid && tree.guardianBirthId === failure.guardianBirthId) || failure.pid !== failure.rootPid || failure.birthId !== failure.rootBirthId) throw new Error('Repository probe failure binding is mismatched.');
              const key = failure.pid + ':' + failure.birthId; recoveryRoots.add(key); known.set(key, failure);
            }
            if (probeFailure !== undefined) {
              if (!Number.isSafeInteger(probeFailure?.pid) || probeFailure.pid <= 0 || typeof probeFailure.birthId !== 'string' || !probeFailure.birthId ||
                  !owner.protectedTrees.some((tree: any) => tree.kind === 'windows-job' && tree.pid === probeFailure.pid && tree.birthId === probeFailure.birthId)) {
                throw new Error('Repository scan probe failure is malformed or not bound to a protected root.');
              }
              const key = probeFailure.pid + ':' + probeFailure.birthId;
              recoveryRoots.add(key); known.set(key, { pid: probeFailure.pid, birthId: probeFailure.birthId });
            }
            if ((!scope && !probeFailure && !(owner.protectedTreeProbeFailures || []).length && !(owner.protectedTreeScanGaps || []).length) || owner.protectedTreeUnscopedScanError !== undefined) {
              for (const tree of owner.protectedTrees as ScopedMeshLockOwnerRecord['protectedTrees']) {
                if (tree.kind !== 'windows-job') continue;
                const root = tree.pid + ':' + tree.birthId;
                recoveryRoots.add(root);
                known.set(root, { pid: tree.pid, birthId: tree.birthId });
              }
            }
          }
          if (finalScan && owner.protectedTreeScanError && recoveryRoots.size === 0) throw new Error('Cannot clear a scan error without an exact recovery root.');
          for (const child of owner.protectedChildren as ScopedMeshLockOwnerRecord['protectedChildren']) {
            known.set(child.pid + ':' + child.birthId, child);
          }
          const discovered = new Map<string, { pid: number; birthId: string }>();
          const successfulScans = new Set<string>();
          const drained = new Set<string>();
          if (finalScan && process.platform === 'win32') {
            for (const tree of owner.protectedTrees) {
              if (tree.kind !== 'windows-job' || !tree.guardianPid || !tree.guardianBirthId) continue;
              try {
                const prefix = repositoryGuardianPrefix(this.lockPath, lease.token, tree.pid, tree.birthId);
                if (readOptionalText(prefix + '.drained') !== repositoryGuardianDrain(owner, this.lockPath, tree) ||
                    probeProcessIdentity(tree.guardianPid, tree.guardianBirthId) !== 'alive') continue;
                drained.add(`${tree.pid}:${tree.birthId}`);
                for (const child of owner.protectedChildren) if (child.witnessedBy?.rootPid === tree.pid && child.witnessedBy?.rootBirthId === tree.birthId) drained.add(`${child.pid}:${child.birthId}`);
              } catch { /* Incomplete drain evidence cannot suppress a probe. */ }
            }
          }
          for (const [identity, { pid, birthId }] of known) {
            const state = await probeProcessIdentityAsync(pid, birthId);
            const source = owner.protectedChildren.find((item: any) => item.pid === pid && item.birthId === birthId);
            const tree = owner.protectedTrees.find((item: any) => item.kind === 'windows-job' && item.state === 'bound' &&
              ((item.pid === pid && item.birthId === birthId) || (source?.witnessedBy?.rootPid === item.pid &&
               source?.witnessedBy?.rootBirthId === item.birthId && source?.witnessedBy?.guardianPid === item.guardianPid &&
               source?.witnessedBy?.guardianBirthId === item.guardianBirthId && source?.witnessedBy?.jobName === item.jobName)));
            let anchored = false;
            let witnessedExit = false;
            if (process.platform === 'win32' && tree?.guardianPid && tree.guardianBirthId && probeProcessIdentity(tree.guardianPid, tree.guardianBirthId) === 'alive') {
              const prefix = repositoryGuardianPrefix(this.lockPath, lease.token, tree.pid, tree.birthId);
              const marker = tree.pid === pid && tree.birthId === birthId ? prefix + '.bound' : prefix + `.accepted.${pid}.${birthId}`;
              const expected = tree.pid === pid && tree.birthId === birthId ? `${pid}:${birthId}:${tree.jobName}` :
                `${pid}:${birthId}:${tree.guardianPid}:${tree.guardianBirthId}:${tree.jobName}`;
              anchored = readOptionalText(marker)?.trim() === expected;
              if (anchored) {
                const name = `${pid}.${birthId}`;
                witnessedExit = readOptionalText(prefix + '.observed-exit.' + name) ===
                  `${tree.guardianBinding}|${name}|${tree.guardianPid}|${tree.guardianBirthId}|${tree.jobName}`;
              }
            }
            const hasExactGap = (owner.protectedTreeScanFailureScope?.pid === pid && owner.protectedTreeScanFailureScope?.birthId === birthId) ||
              (owner.protectedTreeScanGaps || []).some((gap: any) => gap.pid === pid && gap.birthId === birthId);
            const witnessedProbeRecovery = anchored && witnessedExit && !hasExactGap && ((owner.protectedTreeProbeFailure?.pid === pid && owner.protectedTreeProbeFailure?.birthId === birthId) || (owner.protectedTreeProbeFailures || []).some((entry: any) => entry.pid === pid && entry.birthId === birthId));
            const drainedIdentity = finalScan && !hasExactGap && drained.has(identity);
            if ((finalScan && !drainedIdentity && !witnessedProbeRecovery && state === 'unknown') || (recoveryRoots.has(identity) && state !== 'alive' && !witnessedProbeRecovery)) {
              if ((owner.protectedTreeScanFailureScope?.pid === pid && owner.protectedTreeScanFailureScope?.birthId === birthId) ||
                  (owner.protectedTreeScanGaps || []).some((gap: any) => gap.pid === pid && gap.birthId === birthId)) {
                throw new UnresolvedScopedRepositoryScanGap(`Cannot resolve repository scan gap for ${pid}/${birthId}: the recorded process is ${state}.`);
              }
              throw new RepositoryScanProbeUnavailable(pid, birthId, state);
            }
            if (!recoveryRoots.has(identity) && state !== 'alive' && !drainedIdentity) continue;
            if (!recoveryRoots.has(identity) && owner.protectedTrees.some((tree: any) => tree.kind === 'windows-job' &&
                tree.guardianPid === pid && tree.guardianBirthId === birthId)) continue;
            if (process.platform === 'win32' && (state === 'alive' || drainedIdentity || witnessedProbeRecovery)) {
              let pendingFound = false;
              let snapshot;
              try {
                snapshot = await sampleWindowsRepositoryDescendantIdentities(pid, birthId, anchored);
                if (anchored && probeProcessIdentity(tree.guardianPid, tree.guardianBirthId) !== 'alive') throw new Error('Repository guardian exited during the anchored process snapshot.');
              }
              catch (error) { if (snapshot) releaseWindowsRepositorySnapshot(snapshot); throw new ScopedRepositoryScanError(pid, birthId, error); }
              try {
              successfulScans.add(identity);
              for (const descendant of snapshot) {
                if (!Number.isSafeInteger(descendant.pid) || !descendant.birthId) throw new Error('Windows snapshot returned an incomplete process identity.');
                const latest = JSON.parse(fs.readFileSync(lease.ownerFile, 'utf8'));
                if (latest?.token !== lease.token || latest?.channelPath !== lease.channelPath || latest?.lockDomain?.kind !== 'repository' ||
                    !Array.isArray(latest.protectedChildren) || !Array.isArray(latest.protectedTrees) ||
                    (latest.pendingProtectedChildren !== undefined && !Array.isArray(latest.pendingProtectedChildren))) throw new Error('Repository owner changed before descendant registration.');
                if (latest.protectedChildren.some((item: any) => item.pid === descendant.pid && item.birthId === descendant.birthId)) continue;
                if (latest.pendingProtectedChildren === undefined && !finalScan) {
                  // Records created before the witness protocol retain their
                  // legacy conservative PID verification path.
                  discovered.set(descendant.pid + ':' + descendant.birthId, { pid: descendant.pid, birthId: descendant.birthId });
                  continue;
                }
                const tree = latest.protectedTrees.find((item: any) => item.kind === 'windows-job' && item.pid === pid && item.birthId === birthId);
                const pending = latest.pendingProtectedChildren || [];
                if (!pending.some((item: any) => item.pid === descendant.pid && item.birthId === descendant.birthId)) {
                  pending.push({ pid: descendant.pid, birthId: descendant.birthId, sourcePid: pid, sourceBirthId: birthId,
                    ...(tree?.jobName ? { jobName: tree.jobName } : {}),
                    candidateTrees: latest.protectedTrees.filter((item: any) => item.kind === 'windows-job')
                      .map((item: any) => ({ pid: item.pid, birthId: item.birthId, jobName: item.jobName })) });
                }
                latest.pendingProtectedChildren = pending;
                this.writeOwnerRecord(lease.ownerFile, latest);
                lease.ownerRecord = latest;
                pendingFound = true;
              }
              if (pendingFound) {
                try { await this.registerPendingProtectedChildren(lease); }
                catch (error) { if (error instanceof GuardianCommitNotificationError) throw error; pendingUnresolved = true; }
              }
              } finally { releaseWindowsRepositorySnapshot(snapshot); }
              continue;
            }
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
          if (latest?.token !== lease.token || latest?.channelPath !== lease.channelPath || latest?.lockDomain?.kind !== 'repository' ||
              !Array.isArray(latest.protectedChildren)) throw new Error('Repository owner changed or its process records are incomplete during scan commit.');
          const children = latest.protectedChildren;
          if (latest.pendingProtectedChildren?.length || pendingUnresolved && !Array.isArray(latest.pendingProtectedChildren)) {
            throw new GuardianPendingRegistrationError('Repository owner has unconfirmed protected process identities.');
          }
          for (const { pid, birthId } of discovered.values()) {
            if (!children.some((item: any) => item.pid === pid && item.birthId === birthId)) {
              // No new-style guardian ACK exists yet. Do not close admission
              // after discovering an identity that has not been registered.
              if (finalScan) throw new Error(`Final repository scan found an unacknowledged child ${pid}/${birthId}.`);
              children.push({ pid, birthId, state: 'registered' });
            }
          }
          latest.protectedChildren = children;
          if (latest.protectedTreeScanFailureScope || latest.protectedTreeScanGaps?.length || latest.protectedTreeUnscopedScanError !== undefined) throw new UnresolvedScopedRepositoryScanGap('A repository scan gap requires durable guardian coverage before it can be cleared.');
          if (latest.protectedTreeProbeFailure) {
            const probe = latest.protectedTreeProbeFailure;
            if (!successfulScans.has(probe.pid + ':' + probe.birthId)) throw new RepositoryScanProbeUnavailable(probe.pid, probe.birthId, 'not successfully rescanned');
            delete latest.protectedTreeProbeFailure;
          }
          if (latest.protectedTreeProbeFailures !== undefined) {
            if (!Array.isArray(latest.protectedTreeProbeFailures) || latest.protectedTreeProbeFailures.some((entry: any) => !successfulScans.has(entry.pid + ':' + entry.birthId))) throw new Error('Repository probe failures remain unresolved.');
            delete latest.protectedTreeProbeFailures;
          }
          delete latest.protectedTreeScanError;
          this.writeOwnerRecord(lease.ownerFile, latest);
          lease.ownerRecord = latest;
          return true;
        } catch (error) {
          try {
            const owner = JSON.parse(fs.readFileSync(lease.ownerFile, 'utf8'));
            if (owner?.token === lease.token) {
              if (error instanceof GuardianCommitNotificationError) {
                if (!owner.guardianCommitError) {
                  owner.guardianCommitError = error.message;
                  owner.guardianCommitErrorIdentity = error.identity;
                }
              }
              else {
                const existingScope = owner.protectedTreeScanFailureScope;
                if (error instanceof RepositoryScanProbeUnavailable) {
                  const tree = owner.protectedTrees.find((item: any) => item.kind === 'windows-job' && item.state === 'bound' && item.pid === error.pid && item.birthId === error.birthId && item.guardianPid && item.guardianBirthId && item.jobName);
                  if (!tree || (owner.protectedTreeProbeFailures !== undefined && !Array.isArray(owner.protectedTreeProbeFailures))) owner.protectedTreeUnscopedScanError ||= 'Repository probe failure cannot be bound to its guardian.';
                  else {
                    owner.protectedTreeProbeFailures ||= [];
                    if (!owner.protectedTreeProbeFailures.some((item: any) => item.pid === error.pid && item.birthId === error.birthId)) owner.protectedTreeProbeFailures.push({ pid: error.pid, birthId: error.birthId, rootPid: tree.pid, rootBirthId: tree.birthId, jobName: tree.jobName, guardianPid: tree.guardianPid, guardianBirthId: tree.guardianBirthId });
                  }
                } else if (error instanceof ScopedRepositoryScanError) {
                  if (owner.protectedTreeScanGaps !== undefined && !Array.isArray(owner.protectedTreeScanGaps)) {
                    owner.protectedTreeUnscopedScanError ||= 'Repository scan gap list is malformed.';
                  } else {
                    const gaps = owner.protectedTreeScanGaps || [];
                    const remember = (pid: number, birthId: string, message: string) => {
                      if (gaps.some((gap: any) => gap.pid === pid && gap.birthId === birthId)) return;
                      let tree = (owner.protectedTrees || []).find((item: any) => item.kind === 'windows-job' && item.state === 'bound' && item.pid === pid && item.birthId === birthId);
                      if (!tree) {
                        const source = (owner.protectedChildren || []).find((item: any) => item.pid === pid && item.birthId === birthId && item.witnessedBy);
                        const witness = source?.witnessedBy;
                        if (witness) tree = (owner.protectedTrees || []).find((item: any) => item.kind === 'windows-job' && item.state === 'bound' &&
                          item.pid === witness.rootPid && item.birthId === witness.rootBirthId && item.jobName === witness.jobName &&
                          item.guardianPid === witness.guardianPid && item.guardianBirthId === witness.guardianBirthId);
                      }
                      gaps.push({ pid, birthId, ...(tree ? { rootPid: tree.pid, rootBirthId: tree.birthId, jobName: tree.jobName,
                        guardianPid: tree.guardianPid, guardianBirthId: tree.guardianBirthId } : {}), error: message });
                      if (!tree?.guardianPid || !tree?.guardianBirthId) owner.protectedTreeUnscopedScanError ||= 'A scan failure could not be bound to an exact repository guardian.';
                    };
                    if (existingScope?.pid && existingScope?.birthId) remember(existingScope.pid, existingScope.birthId, String(owner.protectedTreeScanError || 'Previously recorded scan failure.'));
                    else if (owner.protectedTreeScanError && !gaps.length) owner.protectedTreeUnscopedScanError ||= String(owner.protectedTreeScanError);
                    remember(error.pid, error.birthId, error.message);
                    owner.protectedTreeScanGaps = gaps;
                    if (!existingScope && !owner.protectedTreeScanError) owner.protectedTreeScanFailureScope = { pid: error.pid, birthId: error.birthId };
                  }
                } else if (!(error instanceof UnresolvedScopedRepositoryScanGap) && !(error instanceof GuardianPendingRegistrationError)) {
                  owner.protectedTreeUnscopedScanError ||= String((error as Error)?.message || error);
                }
                const message = String((error as Error)?.message || error);
                if (error instanceof GuardianPendingRegistrationError) {
                  if (!owner.protectedTreeScanError || owner.protectedTreeScanError === owner.protectedTreePendingError) {
                    owner.protectedTreePendingError = message;
                    owner.protectedTreeScanError = message;
                  }
                } else owner.protectedTreeScanError = message;
              }
              this.writeOwnerRecord(lease.ownerFile, owner);
            }
          } catch {}
          return false;
        } finally { lease.protectedTreeScanActive = false; }
  }

  private async registerPendingProtectedChildren(lease: MeshLockLease): Promise<void> {
    // Publish every exact, unambiguous binding before waiting on any one
    // candidate. A missing PID must not prevent another live process from
    // reaching its guardian while its identity can still be held.
    const initial = JSON.parse(fs.readFileSync(lease.ownerFile, 'utf8')) as ScopedMeshLockOwnerRecord;
    if (initial.token !== lease.token || initial.channelPath !== lease.channelPath || initial.lockDomain?.kind !== 'repository' ||
        !Array.isArray(initial.pendingProtectedChildren) || !Array.isArray(initial.protectedChildren) || !Array.isArray(initial.protectedTrees)) {
      throw new Error('Repository pending registration owner is incomplete or changed.');
    }
    for (const candidate of initial.pendingProtectedChildren) {
      const trees = initial.protectedTrees.filter((tree): tree is Extract<ScopedMeshLockOwnerRecord['protectedTrees'][number], { kind: 'windows-job' }> =>
        tree.kind === 'windows-job' && tree.state === 'bound' && !!tree.guardianPid && !!tree.guardianBirthId &&
        Array.isArray(candidate.candidateTrees) && candidate.candidateTrees.some(item => item.jobName === tree.jobName && item.pid === tree.pid && item.birthId === tree.birthId) &&
        (!candidate.jobName || tree.jobName === candidate.jobName) &&
        ((candidate.sourcePid === tree.pid && candidate.sourceBirthId === tree.birthId) || initial.protectedChildren.some(item =>
          item.pid === candidate.sourcePid && item.birthId === candidate.sourceBirthId && item.witnessedBy?.jobName === tree.jobName &&
          item.witnessedBy?.rootPid === tree.pid && item.witnessedBy?.rootBirthId === tree.birthId &&
          item.witnessedBy?.guardianPid === tree.guardianPid && item.witnessedBy?.guardianBirthId === tree.guardianBirthId)));
      if (trees.length !== 1 || !Number.isSafeInteger(candidate.pid) || candidate.pid <= 0 || !/^\d+$/.test(candidate.birthId)) continue;
      const tree = trees[0];
      if (probeProcessIdentity(tree.guardianPid!, tree.guardianBirthId!) !== 'alive') continue;
      const prefix = repositoryGuardianPrefix(this.lockPath, lease.token, tree.pid, tree.birthId);
      const name = candidate.pid + '.' + candidate.birthId;
      const request = prefix + '.register.' + name;
      if (!fs.existsSync(request) && !fs.existsSync(prefix + '.accepted.' + name)) {
        const temp = prefix + '.registration-new.' + crypto.randomUUID();
        fs.writeFileSync(temp, 'register', { flag: 'wx' });
        fs.renameSync(temp, request);
      }
    }
    const attempted = new Set<string>();
    while (true) {
      const owner = JSON.parse(fs.readFileSync(lease.ownerFile, 'utf8')) as ScopedMeshLockOwnerRecord;
      if (owner.token !== lease.token || owner.channelPath !== lease.channelPath || owner.lockDomain?.kind !== 'repository' ||
          !Array.isArray(owner.protectedTrees) || !Array.isArray(owner.protectedChildren) || !Array.isArray(owner.pendingProtectedChildren)) {
        throw new Error('Repository pending registration owner is incomplete or changed.');
      }
      const candidate = owner.pendingProtectedChildren.find(item => !attempted.has(JSON.stringify(item)));
      if (!candidate) {
        if (owner.pendingProtectedChildren.length) throw new Error('Repository owner has unconfirmed protected process identities.');
        return;
      }
      attempted.add(JSON.stringify(candidate));
      const candidates = owner.protectedTrees.filter((tree): tree is Extract<ScopedMeshLockOwnerRecord['protectedTrees'][number], { kind: 'windows-job' }> =>
        tree.kind === 'windows-job' && tree.state === 'bound' && !!tree.guardianPid && !!tree.guardianBirthId &&
        Array.isArray(candidate.candidateTrees) && candidate.candidateTrees.some(item => item.jobName === tree.jobName && item.pid === tree.pid && item.birthId === tree.birthId) &&
        (!candidate.jobName || tree.jobName === candidate.jobName) &&
        ((candidate.sourcePid === tree.pid && candidate.sourceBirthId === tree.birthId) || owner.protectedChildren.some(item =>
          item.pid === candidate.sourcePid && item.birthId === candidate.sourceBirthId && item.witnessedBy?.jobName === tree.jobName &&
          item.witnessedBy?.rootPid === tree.pid && item.witnessedBy?.rootBirthId === tree.birthId &&
          item.witnessedBy?.guardianPid === tree.guardianPid && item.witnessedBy?.guardianBirthId === tree.guardianBirthId)));
      if (candidates.length !== 1) continue;
      const tree = candidates[0];
      const guardianState = tree.guardianPid && tree.guardianBirthId ? probeProcessIdentity(tree.guardianPid, tree.guardianBirthId) : 'unknown';
      if (!Number.isSafeInteger(candidate.pid) || candidate.pid <= 0 || !/^\d+$/.test(candidate.birthId) ||
          !tree.guardianPid || !tree.guardianBirthId || guardianState !== 'alive') {
        continue;
      }
      const prefix = repositoryGuardianPrefix(this.lockPath, lease.token, tree.pid, tree.birthId);
      const name = candidate.pid + '.' + candidate.birthId;
      const request = prefix + '.register.' + name;
      const accepted = prefix + '.accepted.' + name;
      if (!fs.existsSync(request) && !fs.existsSync(accepted)) {
        const temp = prefix + '.registration-new.' + crypto.randomUUID();
        fs.writeFileSync(temp, 'register', { flag: 'wx' });
        fs.renameSync(temp, request);
      }
      const expected = `${candidate.pid}:${candidate.birthId}:${tree.guardianPid}:${tree.guardianBirthId}:${tree.jobName}`;
      const deadline = Date.now() + CHILD_ACK_TIMEOUT_MS;
      while (Date.now() < deadline && !fs.existsSync(accepted)) {
        const unconfirmed = readOptionalText(prefix + '.unconfirmed.' + name);
        if (unconfirmed?.startsWith(`${tree.guardianBinding}|${name}|${tree.jobName}|${tree.guardianPid}|${tree.guardianBirthId}|`)) break;
        if (probeProcessIdentity(tree.guardianPid, tree.guardianBirthId) !== 'alive') break;
        await sleep(25);
      }
      if (readOptionalText(accepted)?.trim() !== expected || probeProcessIdentity(tree.guardianPid, tree.guardianBirthId) !== 'alive') {
        // Even an invalid or mismatched unconfirmed marker leaves this exact
        // identity pending; it is never an ACK or exit proof.
        continue;
      }
      const latest = JSON.parse(fs.readFileSync(lease.ownerFile, 'utf8')) as ScopedMeshLockOwnerRecord;
      if (latest.token !== lease.token || latest.channelPath !== lease.channelPath || !Array.isArray(latest.pendingProtectedChildren) ||
          !Array.isArray(latest.protectedChildren) || !Array.isArray(latest.protectedTrees) ||
          !latest.pendingProtectedChildren.some(item => JSON.stringify(item) === JSON.stringify(candidate)) ||
          !latest.protectedTrees.some(item => item.kind === 'windows-job' && item.pid === tree.pid && item.birthId === tree.birthId &&
            item.jobName === tree.jobName && item.guardianPid === tree.guardianPid && item.guardianBirthId === tree.guardianBirthId && item.state === 'bound')) {
        throw new Error('Repository owner or guardian changed before registration commit.');
      }
      if (!latest.protectedChildren.some(item => item.pid === candidate.pid && item.birthId === candidate.birthId)) {
        latest.protectedChildren.push({ pid: candidate.pid, birthId: candidate.birthId, state: 'registered', witnessedBy: {
          guardianPid: tree.guardianPid, guardianBirthId: tree.guardianBirthId, jobName: tree.jobName, rootPid: tree.pid, rootBirthId: tree.birthId,
        } });
      }
      latest.pendingProtectedChildren.splice(latest.pendingProtectedChildren.findIndex(item => JSON.stringify(item) === JSON.stringify(candidate)), 1);
      this.writeOwnerRecord(lease.ownerFile, latest);
      lease.ownerRecord = latest;
      this.publishGuardianCommit(prefix, name);
    }
  }

  private publishGuardianCommit(prefix: string, name: string): void {
    const committed = prefix + '.committed.' + name;
    if (fs.existsSync(committed)) {
      if (readOptionalText(committed)?.trim() !== 'committed') throw new GuardianCommitNotificationError(`Guardian commit marker for ${name} is invalid.`, name);
      return;
    }
    const temp = prefix + '.commit-new.' + crypto.randomUUID();
    try {
      fs.writeFileSync(temp, 'committed', { flag: 'wx' });
      fs.renameSync(temp, committed);
    } catch (error) {
      try { fs.unlinkSync(temp); } catch {}
      throw new GuardianCommitNotificationError(`Guardian commit notification for ${name} failed: ${String((error as Error)?.message || error)}`, name);
    }
  }

  private async replayGuardianCommitNotifications(lease: MeshLockLease): Promise<void> {
    const owner = JSON.parse(fs.readFileSync(lease.ownerFile, 'utf8')) as ScopedMeshLockOwnerRecord;
    if (owner.token !== lease.token || owner.channelPath !== lease.channelPath || owner.lockDomain?.kind !== 'repository' ||
        !Array.isArray(owner.protectedChildren) || !Array.isArray(owner.protectedTrees)) throw new GuardianCommitNotificationError('Repository owner changed before guardian commit replay.');
    const verifiedBindings = new Set<string>();
    for (const child of owner.protectedChildren) {
      const binding = child.witnessedBy;
      if (!binding) continue;
      const trees = owner.protectedTrees.filter(tree => tree.kind === 'windows-job' && tree.state === 'bound' && tree.pid === binding.rootPid &&
        tree.birthId === binding.rootBirthId && tree.jobName === binding.jobName && tree.guardianPid === binding.guardianPid && tree.guardianBirthId === binding.guardianBirthId);
      if (trees.length !== 1 || !Number.isSafeInteger(child.pid) || !/^\d+$/.test(child.birthId)) throw new GuardianCommitNotificationError('Repository guardian commit binding is incomplete or mismatched.', child.pid + '.' + child.birthId);
      const prefix = repositoryGuardianPrefix(this.lockPath, lease.token, binding.rootPid, binding.rootBirthId);
      const name = child.pid + '.' + child.birthId;
      const accepted = `${child.pid}:${child.birthId}:${binding.guardianPid}:${binding.guardianBirthId}:${binding.jobName}`;
      if (readOptionalText(prefix + '.accepted.' + name)?.trim() !== accepted) throw new GuardianCommitNotificationError(`Guardian acknowledgement for ${name} is missing or mismatched.`, name);
      if (!fs.existsSync(prefix + '.committed.' + name) && probeProcessIdentity(binding.guardianPid, binding.guardianBirthId) !== 'alive') {
        throw new GuardianCommitNotificationError(`Guardian for ${name} is not available for commit replay.`, name);
      }
      this.publishGuardianCommit(prefix, name);
      verifiedBindings.add(name);
    }
    if (owner.guardianCommitError) {
      if (!owner.guardianCommitErrorIdentity || !verifiedBindings.has(owner.guardianCommitErrorIdentity)) throw new GuardianCommitNotificationError('Guardian commit error has no remaining verifiable binding.');
      const latest = JSON.parse(fs.readFileSync(lease.ownerFile, 'utf8')) as ScopedMeshLockOwnerRecord;
      if (latest.token !== lease.token || latest.channelPath !== lease.channelPath || JSON.stringify(latest.protectedChildren) !== JSON.stringify(owner.protectedChildren) ||
          JSON.stringify(latest.protectedTrees) !== JSON.stringify(owner.protectedTrees)) throw new GuardianCommitNotificationError('Repository owner changed during guardian commit replay.');
      delete latest.guardianCommitError;
      delete latest.guardianCommitErrorIdentity;
      this.writeOwnerRecord(lease.ownerFile, latest);
      lease.ownerRecord = latest;
    }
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
    if (!lease.helperPid || !lease.helperBirthId) return false;
    if (current.processExitWitnessProtocol === undefined && await this.waitForIdentityExit(lease.helperPid, lease.helperBirthId, timeoutMs) !== 'exited') return false;
    if (current.processExitWitnessProtocol !== undefined && current.guardianExitProofProtocol === undefined) {
      const deadline = Date.now() + timeoutMs;
      while (!repositoryWitnessConfirmed(current, this.lockPath, 'helper', lease.helperPid, lease.helperBirthId)) {
        if (Date.now() >= deadline) return false;
        await sleep(25);
      }
    }
    if (current.guardianExitProofProtocol !== undefined) {
      const deadline = Date.now() + timeoutMs;
      do {
        if (verifyScopedRepositoryOwnerExitReceipt(current, this.lockPath, lease.lockDomain).confirmed) return true;
        if (Date.now() >= deadline) return false;
        await sleep(25);
        try { current = JSON.parse(fs.readFileSync(lease.ownerFile, 'utf8')); } catch { return false; }
        if (current?.token !== lease.token || current?.channelPath !== lease.channelPath) return this.confirmRepositoryLeaseSubtreeExit(lease, Math.max(0, deadline - Date.now()));
      } while (true);
    }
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
    if (previous?.helperWitnessEnrollment !== undefined) throw new Error('Prior repository helper witness enrollment is incomplete; the domain remains quarantined.');
    if (previous?.guardianExitProofProtocol !== undefined) {
      if (!previous?.helperPid || !previous?.helperBirthId || (previous.processExitWitnessProtocol === undefined && await this.waitForIdentityExit(previous.helperPid, previous.helperBirthId, timeoutMs) !== 'exited')) {
        throw new Error('Prior repository helper exit is unconfirmed; the domain remains quarantined.');
      }
      const deadline = Date.now() + timeoutMs;
      let proof = verifyScopedRepositoryOwnerExitReceipt(previous, this.lockPath, domain);
      while (!proof.confirmed && previous.processExitWitnessProtocol !== undefined && Date.now() < deadline) {
        await sleep(25);
        proof = verifyScopedRepositoryOwnerExitReceipt(previous, this.lockPath, domain);
      }
      if (!proof.confirmed) throw new Error(`Prior repository exit receipt is not confirmed: ${proof.reason || 'unknown proof failure'}.`);
      const current = JSON.parse(fs.readFileSync(ownerFile, 'utf8'));
      if (current?.token !== previous.token || current?.channelPath !== previous.channelPath) throw new Error('Prior repository owner changed during exit verification; the domain remains quarantined.');
      return previous as ScopedMeshLockOwnerRecord;
    }
    if (previous?.protectedTreeScanFailureScope !== undefined) {
      throw new Error('Prior repository scoped scan gap requires durable guardian coverage; the domain remains quarantined.');
    }
    if (previous?.protectedTreeScanGaps !== undefined && (!Array.isArray(previous.protectedTreeScanGaps) || previous.protectedTreeScanGaps.length > 0)) {
      throw new Error('Prior repository scan gaps require durable guardian coverage; the domain remains quarantined.');
    }
    if (previous?.protectedTreeUnscopedScanError !== undefined) {
      throw new Error('Prior repository unscoped scan error remains unresolved; the domain remains quarantined.');
    }
    if (previous?.protectedTreeProbeFailure !== undefined) {
      throw new Error('Prior repository scan source identity remains unresolved; the domain remains quarantined.');
    }
    if (previous?.protectedTreeProbeFailures !== undefined && (!Array.isArray(previous.protectedTreeProbeFailures) || previous.protectedTreeProbeFailures.length)) throw new Error('Prior repository scan source identities remain unresolved; the domain remains quarantined.');
    if (previous?.protectedTreeScanError && Array.isArray(previous?.protectedTrees) && Array.isArray(previous?.protectedChildren)) {
      if (previous.pendingProtectedChildren !== undefined && (!Array.isArray(previous.pendingProtectedChildren) || previous.pendingProtectedChildren.length > 0)) {
        throw new Error('Prior repository owner has unconfirmed protected process identities; the domain remains quarantined.');
      }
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
    if (previous?.pendingProtectedChildren !== undefined && (!Array.isArray(previous.pendingProtectedChildren) || previous.pendingProtectedChildren.length > 0)) {
      throw new Error('Prior repository owner has unconfirmed protected process identities; the domain remains quarantined.');
    }
    if (previous?.guardianCommitError) throw new Error('Prior repository guardian commit notification is unresolved; the domain remains quarantined.');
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
    if (previous.processExitWitnessProtocol !== undefined) {
      const deadline = Date.now() + timeoutMs;
      while (!repositoryWitnessConfirmed(previous, this.lockPath, 'helper', previous.helperPid, previous.helperBirthId)) {
        if (Date.now() >= deadline) throw new Error('Prior repository helper exact exit witness is unavailable; the domain remains quarantined.');
        await sleep(25);
      }
    } else {
      const helperState = await this.waitForIdentityExit(previous.helperPid, previous.helperBirthId, timeoutMs);
      if (helperState !== 'exited') throw new Error(`Prior repository helper is ${helperState}; the domain remains quarantined.`);
    }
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

  public confirmRepositoryHelperWitness(evidence: MeshLockHelperEvidence): boolean {
    if (evidence.lockDomain?.kind !== 'repository' || !evidence.lockPath || !evidence.ownerToken || !evidence.pid || !evidence.birthId || lockPathKey(evidence.lockPath) !== lockPathKey(this.lockPath)) return false;
    try {
      const owner = JSON.parse(fs.readFileSync(`${this.lockPath}.owner.json`, 'utf8'));
      return owner.token === evidence.ownerToken && owner.channelPath === evidence.channelPath && owner.helperPid === evidence.pid && owner.helperBirthId === evidence.birthId &&
        owner.lockDomain?.kind === 'repository' && lockPathKey(owner.lockDomain.commonDir || '') === lockPathKey(evidence.lockDomain.commonDir) &&
        JSON.stringify(owner.runIdentity) === JSON.stringify(evidence.runIdentity) && JSON.stringify(owner.ownerContext) === JSON.stringify(evidence.ownerContext) &&
        repositoryWitnessConfirmed(owner, this.lockPath, 'helper', evidence.pid, evidence.birthId);
    } catch { return false; }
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
    if (evidence.lockDomain?.kind !== 'repository' && probeProcessIdentity(evidence.pid, evidence.birthId) !== 'exited') return false;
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
      if (process.platform === 'win32' && lease.lockDomain?.kind === 'repository') {
        this.beginRepositoryClose(lease);
        this.startRepositoryReleaseAttempt(lease);
      } else {
        lease.releasePromise = this.waitForLeaseRelease(lease);
        this.signalRelease(lease);
      }
      void lease.releasePromise!.then(async (confirmed) => {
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
    const repositoryLease = this.repositoryReleaseLeases.get(release);
    if (repositoryLease) {
      if (this.activeLease === repositoryLease) {
        try { release(); } catch { return false; }
      } else if (repositoryLease.repositoryReleaseState === 'failed' && this.closingRepositoryLease === repositoryLease &&
          (!this.activeLease || this.activeLease === repositoryLease) && !this.activeNativeLease && !this.activeNativeCleanupLease) {
        if (repositoryLease.repositoryClosePublishError && !repositoryLease.repositoryClosingRegistrationError) this.beginRepositoryClose(repositoryLease);
        this.startRepositoryReleaseAttempt(repositoryLease);
      }
      return this.confirmLeaseRelease(repositoryLease, timeoutMs);
    }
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
    return this.confirmLeaseRelease(lease, timeoutMs);
  }

  public repositoryReleaseDiagnostic(release: () => void): string {
    const lease = this.repositoryReleaseLeases.get(release);
    if (!lease) return 'no repository lease for release handle';
    try {
      const owner = JSON.parse(fs.readFileSync(lease.ownerFile, 'utf8'));
      const trees = (owner.protectedTrees || []).map((tree: any) => {
        const prefix = repositoryGuardianPrefix(this.lockPath, lease.token, tree.pid, tree.birthId);
        return { pid: tree.pid, birthId: tree.birthId, guardianPid: tree.guardianPid, guardianBirthId: tree.guardianBirthId,
          drained: fs.existsSync(prefix + '.drained'), seal: fs.existsSync(prefix + '.seal'), proof: fs.existsSync(prefix + '.proof'),
          exitWitness: tree.guardianPid && tree.guardianBirthId ? repositoryWitnessConfirmed(owner, this.lockPath, 'guardian', tree.guardianPid, tree.guardianBirthId, tree) : false };
      });
      return JSON.stringify({ token: lease.token, stage: lease.repositoryReleaseStage, state: lease.repositoryReleaseState,
        scanError: owner.protectedTreeScanError, scanGaps: owner.protectedTreeScanGaps, probeFailure: owner.protectedTreeProbeFailure,
        pending: owner.pendingProtectedChildren, commitError: owner.guardianCommitError,
        helperExitWitness: lease.helperPid && lease.helperBirthId ? repositoryWitnessConfirmed(owner, this.lockPath, 'helper', lease.helperPid, lease.helperBirthId) : false, trees, owner });
    } catch (error) { return JSON.stringify({ token: lease.token, stage: lease.repositoryReleaseStage, state: lease.repositoryReleaseState, error: String(error) }); }
  }

  public repositoryReleaseInProgress(release: () => void): boolean {
    const lease = this.repositoryReleaseLeases.get(release);
    return !!lease && lease.repositoryReleaseCallerTimedOut === true && (lease.repositoryReleaseState === 'pending' || lease.repositoryReleaseState === 'released');
  }

  private async confirmLeaseRelease(lease: MeshLockLease, timeoutMs: number): Promise<boolean> {
    const pending = lease.releasePromise;
    if (!pending) return false;
    lease.repositoryReleaseCallerTimedOut = false;
    let timer: NodeJS.Timeout | undefined;
    const timeout = new Promise<boolean>((resolve) => {
      timer = setTimeout(() => resolve(false), timeoutMs);
    });
    const confirmed = await Promise.race([pending, timeout]);
    if (timer) clearTimeout(timer);
    if (!confirmed) { if (lease.repositoryReleaseState === 'pending') { lease.repositoryReleaseCallerTimedOut = true; lease.repositoryReleaseStage = `outer wait timed out during ${lease.repositoryReleaseStage || 'release'}`; } return false; }
    lease.repositoryReleaseStage = 'verify complete repository receipt';
    if (!await this.confirmRepositoryLeaseSubtreeExit(lease, timeoutMs)) return false;
    lease.repositoryReleaseStage = 'retire owner';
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
        ...(process.platform === 'win32' && effectiveDomain?.kind === 'repository' ? { pendingProtectedChildren: [] } : {}),
        ...(previousRepositoryOwner ? { predecessorReceipt: { token: previousRepositoryOwner.token,
          channelPath: previousRepositoryOwner.channelPath, ownerPid: previousRepositoryOwner.ownerPid,
          ownerBirthId: previousRepositoryOwner.ownerBirthId, helperPid: previousRepositoryOwner.helperPid,
          helperBirthId: previousRepositoryOwner.helperBirthId, lockDomain: previousRepositoryOwner.lockDomain,
          runIdentity: previousRepositoryOwner.runIdentity, ownerContext: previousRepositoryOwner.ownerContext,
          protectedChildren: previousRepositoryOwner.protectedChildren, protectedTrees: previousRepositoryOwner.protectedTrees,
          ...(previousRepositoryOwner.pendingProtectedChildren !== undefined ? { pendingProtectedChildren: previousRepositoryOwner.pendingProtectedChildren } : {}),
          ...(previousRepositoryOwner.guardianCommitError ? { guardianCommitError: previousRepositoryOwner.guardianCommitError } : {}),
          ...(previousRepositoryOwner.protectedTreeScanFailureScope !== undefined ? { protectedTreeScanFailureScope: previousRepositoryOwner.protectedTreeScanFailureScope } : {}),
          ...(previousRepositoryOwner.protectedTreeScanGaps !== undefined ? { protectedTreeScanGaps: previousRepositoryOwner.protectedTreeScanGaps } : {}),
          ...(previousRepositoryOwner.protectedTreeUnscopedScanError !== undefined ? { protectedTreeUnscopedScanError: previousRepositoryOwner.protectedTreeUnscopedScanError } : {}),
          ...(previousRepositoryOwner.protectedTreeProbeFailure !== undefined ? { protectedTreeProbeFailure: previousRepositoryOwner.protectedTreeProbeFailure } : {}),
          ...(previousRepositoryOwner.protectedTreeProbeFailures !== undefined ? { protectedTreeProbeFailures: previousRepositoryOwner.protectedTreeProbeFailures } : {}),
          releaseRequested: previousRepositoryOwner.releaseRequested,
          ...(previousRepositoryOwner.guardianExitProofProtocol !== undefined ? { guardianExitProofProtocol: previousRepositoryOwner.guardianExitProofProtocol } : {}),
          ...(previousRepositoryOwner.processExitWitnessProtocol !== undefined ? { processExitWitnessProtocol: previousRepositoryOwner.processExitWitnessProtocol } : {}),
          ...(previousRepositoryOwner.witnessTargetLease !== undefined ? { witnessTargetLease: previousRepositoryOwner.witnessTargetLease } : {}),
          ...(previousRepositoryOwner.guardianSealDecision !== undefined ? { guardianSealDecision: previousRepositoryOwner.guardianSealDecision } : {}),
          confirmedAt: new Date().toISOString() } } : {}) };
      if (process.platform === 'win32' && effectiveDomain?.kind === 'repository') {
        ownerRecord.processExitWitnessProtocol = 'native-handle-v1';
        ownerRecord.helperWitnessEnrollment = 'pending';
        this.writeOwnerRecord(ownerFile, ownerRecord, true);
        await this.startWitness(ownerRecord, 'helper', ownerRecord.helperPid, ownerRecord.helperBirthId);
        const enrolled = JSON.parse(fs.readFileSync(ownerFile, 'utf8')) as ScopedMeshLockOwnerRecord;
        if (enrolled.token !== ownerRecord.token || enrolled.channelPath !== ownerRecord.channelPath || enrolled.helperPid !== ownerRecord.helperPid ||
            enrolled.helperBirthId !== ownerRecord.helperBirthId || enrolled.ownerPid !== ownerRecord.ownerPid || enrolled.ownerBirthId !== ownerRecord.ownerBirthId ||
            enrolled.helperWitnessEnrollment !== 'pending' || JSON.stringify(enrolled.lockDomain) !== JSON.stringify(ownerRecord.lockDomain) ||
            JSON.stringify(enrolled.runIdentity) !== JSON.stringify(ownerRecord.runIdentity) || JSON.stringify(enrolled.ownerContext) !== JSON.stringify(ownerRecord.ownerContext) ||
            JSON.stringify(enrolled.witnessTargetLease) !== JSON.stringify(ownerRecord.witnessTargetLease) || JSON.stringify(enrolled) !== JSON.stringify(ownerRecord)) {
          throw new Error('Repository helper witness enrollment changed before commit.');
        }
        delete ownerRecord.helperWitnessEnrollment;
      }
      this.writeOwnerRecord(ownerFile, ownerRecord);
      try { fs.unlinkSync(temp); } catch {}
      const lease: MeshLockLease = { token, helper: child, helperPid, helperBirthId, channelPath,
        lockDomain: effectiveDomain, ownerContext, ownerFile, ownerRecord, childAcks, childBirthIds, detachedChildren };
      this.activeLease = lease;
      MeshFileLock.locallyHeldPaths.add(lockPathKey(this.lockPath));
      const release = () => {
        if (this.activeLease !== lease) return;
        if (process.platform === 'win32' && lease.lockDomain?.kind === 'repository') {
          this.beginRepositoryClose(lease);
          this.activeLease = undefined;
          MeshFileLock.locallyHeldPaths.delete(lockPathKey(this.lockPath));
          this.startRepositoryReleaseAttempt(lease);
          return;
        }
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
      if (process.platform === 'win32' && lease.lockDomain?.kind === 'repository') this.repositoryReleaseLeases.set(release, lease);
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
    if (!pid) return;
    if (!lease) {
      if (this.closingRepositoryLease) throw new Error('Repository lock is closing; child registration was not admitted.');
      return;
    }
    if (lease.repositoryClosing) throw new Error('Repository lock is closing; child registration was not admitted.');
    if (process.platform === 'win32' && lease.lockDomain?.kind === 'repository') {
      lease.repositoryRegistrationsInFlight = (lease.repositoryRegistrationsInFlight || 0) + 1;
      try { return await this.attachChildPidInLease(lease, pid, cancelled, expectedBirthId); }
      catch (error) {
        if (lease.repositoryClosing) lease.repositoryClosingRegistrationError = String((error as Error)?.message || error);
        throw error;
      }
      finally { lease.repositoryRegistrationsInFlight = (lease.repositoryRegistrationsInFlight || 1) - 1; }
    }
    return this.attachChildPidInLease(lease, pid, cancelled, expectedBirthId);
  }

  private async attachChildPidInLease(lease: MeshLockLease, pid: number, cancelled?: () => boolean, expectedBirthId?: string): Promise<string | void> {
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
          // Publish the fail-closed protocol requirement before the guardian
          // can acknowledge the root and before its Git start gate opens.
          current.guardianExitProofProtocol = 'guardian-exit-v1';
          // Windows can recycle a PID before this repository lease finishes.
          const treeKey = crypto.createHash('sha256').update(pid + ':' + childBirthId).digest('base64url').slice(0, 16);
          const jobName = 'Local\\AgentMeshRepoTree-' + lease.token.replace(/-/g, '') + '-' + treeKey;
          const treePrefix = repositoryGuardianPrefix(this.lockPath, lease.token, pid, childBirthId);
          const tree: ScopedMeshLockOwnerRecord['protectedTrees'][number] = { kind: 'windows-job', pid, birthId: childBirthId, jobName, state: 'enrolling' };
          tree.guardianBinding = repositoryGuardianBinding(current, this.lockPath, tree);
          current.protectedTrees.push(tree);
          this.writeOwnerRecord(lease.ownerFile, current);
          lease.ownerRecord = current;
          const guardian = spawn(path.resolve(__dirname, '../../bin/agent-bridge-windows-job.exe'),
            ['--protect-tree-v2', jobName, String(pid), childBirthId, treePrefix, tree.guardianBinding], { stdio: ['ignore', 'ignore', 'pipe'], detached: true, windowsHide: true });
          let guardianError = '';
          guardian.stderr?.on('data', (chunk: Buffer) => { guardianError += chunk.toString(); });
          guardian.once('close', code => { if (code && guardianError.trim()) console.warn(`[MeshFileLock] Repository guardian exited (${code}): ${guardianError.trim()}`); });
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
          const pendingOwner = JSON.parse(fs.readFileSync(lease.ownerFile, 'utf8')) as ScopedMeshLockOwnerRecord;
          const pendingTree = pendingOwner.protectedTrees.find(entry => entry.kind === 'windows-job' && entry.pid === pid && entry.birthId === childBirthId && entry.jobName === jobName);
          if (pendingOwner.token !== lease.token || pendingOwner.channelPath !== lease.channelPath || pendingTree?.kind !== 'windows-job' ||
              pendingTree.state !== 'enrolling' || pendingTree.guardianBinding !== tree.guardianBinding || !guardianBirthId) {
            throw new Error('Repository guardian enrollment changed before witness registration.');
          }
          pendingTree.guardianPid = guardian.pid;
          pendingTree.guardianBirthId = guardianBirthId;
          this.writeOwnerRecord(lease.ownerFile, pendingOwner, true);
          lease.ownerRecord = pendingOwner;
          if (current.processExitWitnessProtocol === 'native-handle-v1') {
            await this.startWitness(pendingOwner, 'guardian', guardian.pid, guardianBirthId, pendingTree);
          }
          const latest = JSON.parse(fs.readFileSync(lease.ownerFile, 'utf8')) as ScopedMeshLockOwnerRecord;
          const enrolled = latest.protectedTrees.find(entry => entry.kind === 'windows-job' &&
            entry.pid === pid && entry.birthId === childBirthId && entry.jobName === jobName);
          if (latest.token !== lease.token || latest.channelPath !== lease.channelPath || enrolled?.kind !== 'windows-job' ||
              enrolled.state !== 'enrolling' || enrolled.guardianPid !== guardian.pid || enrolled.guardianBirthId !== guardianBirthId || enrolled.guardianBinding !== tree.guardianBinding ||
              JSON.stringify(latest.witnessTargetLease) !== JSON.stringify(pendingOwner.witnessTargetLease) ||
              (latest.releaseRequested && !lease.repositoryClosing)) {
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

  private beginRepositoryClose(lease: MeshLockLease): void {
    lease.repositoryClosing = true;
    this.closingRepositoryLease = lease;
    try {
      const owner = JSON.parse(fs.readFileSync(lease.ownerFile, 'utf8')) as ScopedMeshLockOwnerRecord;
      if (owner.token !== lease.token || owner.channelPath !== lease.channelPath || owner.lockDomain?.kind !== 'repository') throw new Error('Repository owner changed before release.');
      owner.releaseRequested = true;
      this.writeOwnerRecord(lease.ownerFile, owner, owner.guardianSealDecision !== undefined);
      lease.ownerRecord = owner;
      lease.repositoryClosePublishError = undefined;
    } catch (error: any) {
      if (process.platform === 'win32' && ['EPERM', 'EACCES', 'EBUSY'].includes(error?.code)) lease.repositoryClosePublishError = String(error.message || error);
      else lease.repositoryClosingRegistrationError = String(error?.message || error);
    }
  }

  /** Drain admitted work before telling the Windows repository helper to release.
   * This is only a registration boundary; it does not create an exit proof. */
  private startRepositoryReleaseAttempt(lease: MeshLockLease): void {
    if (lease.repositoryReleaseState === 'pending') return;
    lease.repositoryReleaseState = 'pending';
    lease.repositoryReleaseStage = 'load owner and close registrations';
    lease.releasePromise = this.releaseRepositoryLeaseAfterRegistrations(lease).then(
      confirmed => { lease.repositoryReleaseState = confirmed ? 'released' : 'failed'; return confirmed; },
      () => { lease.repositoryReleaseState = 'failed'; return false; },
    );
  }

  private async releaseRepositoryLeaseAfterRegistrations(lease: MeshLockLease): Promise<boolean> {
    let frozen: ScopedMeshLockOwnerRecord;
    try {
      frozen = JSON.parse(fs.readFileSync(lease.ownerFile, 'utf8'));
      if (frozen.token !== lease.token || frozen.channelPath !== lease.channelPath) return false;
      if (frozen.guardianSealDecision !== undefined) {
        this.stopProtectedTreeWatcher(lease);
        if (lease.protectedTreeScanActive || (lease.repositoryRegistrationsInFlight || 0) > 0 || lease.childAcks.size > 0 ||
            JSON.stringify(frozen.guardianSealDecision) !== JSON.stringify(repositorySealDecision(frozen, this.lockPath))) return false;
        lease.ownerRecord = frozen;
        return this.completeRepositoryGuardianRelease(lease);
      }
    } catch { return false; }
    lease.repositoryReleaseStage = 'drain registrations and scan';
    if (lease.ownerRecord.guardianExitProofProtocol !== undefined) this.startProtectedTreeWatcher(lease);
    const deadline = Date.now() + CHILD_ACK_TIMEOUT_MS;
    while ((lease.protectedTreeScanActive || (lease.repositoryRegistrationsInFlight || 0) > 0 || lease.childAcks.size > 0) && Date.now() < deadline) {
      await sleep(25);
    }
    if (lease.protectedTreeScanActive || (lease.repositoryRegistrationsInFlight || 0) > 0 || lease.childAcks.size > 0 || lease.repositoryClosingRegistrationError || lease.repositoryClosePublishError) return false;
    let finalScanComplete = false;
    while (!finalScanComplete && Date.now() < deadline) {
      if (lease.ownerRecord.guardianExitProofProtocol !== undefined) {
      lease.repositoryReleaseStage = 'wait for guardian drain';
      let drained = false;
      while (Date.now() < deadline) {
        try {
          const owner = JSON.parse(fs.readFileSync(lease.ownerFile, 'utf8')) as ScopedMeshLockOwnerRecord;
          if (owner.token !== lease.token || owner.channelPath !== lease.channelPath || !Array.isArray(owner.protectedTrees)) return false;
          drained = owner.protectedTrees.length > 0 && owner.protectedTrees.every(tree => {
            if (tree.kind !== 'windows-job' || !tree.guardianPid || !tree.guardianBirthId ||
                probeProcessIdentity(tree.guardianPid, tree.guardianBirthId) !== 'alive') return false;
            const prefix = repositoryGuardianPrefix(this.lockPath, lease.token, tree.pid, tree.birthId);
            return readOptionalText(prefix + '.drained') === repositoryGuardianDrain(owner, this.lockPath, tree);
          });
        } catch { drained = false; }
        if (drained) break;
        await sleep(25);
      }
      if (!drained) return false;
      }
      lease.repositoryReleaseStage = 'final scan and registration';
      this.stopProtectedTreeWatcher(lease);
      while (lease.protectedTreeScanActive && Date.now() < deadline) await sleep(25);
      if (lease.protectedTreeScanActive || !await this.scanProtectedTrees(lease, true)) return false;
      try {
        const owner = JSON.parse(fs.readFileSync(lease.ownerFile, 'utf8')) as ScopedMeshLockOwnerRecord;
        if (owner.token !== lease.token || owner.channelPath !== lease.channelPath || !Array.isArray(owner.protectedTrees)) return false;
        finalScanComplete = owner.guardianExitProofProtocol === undefined || owner.protectedTrees.every(tree => {
          if (tree.kind !== 'windows-job' || !tree.guardianPid || !tree.guardianBirthId ||
              probeProcessIdentity(tree.guardianPid, tree.guardianBirthId) !== 'alive') return false;
          return readOptionalText(repositoryGuardianPrefix(this.lockPath, lease.token, tree.pid, tree.birthId) + '.drained') ===
            repositoryGuardianDrain(owner, this.lockPath, tree);
        });
      } catch { return false; }
      if (!finalScanComplete) this.startProtectedTreeWatcher(lease);
    }
    if (!finalScanComplete) return false;
    lease.repositoryReleaseStage = 'persist seal decision';
    try {
      const owner = JSON.parse(fs.readFileSync(lease.ownerFile, 'utf8')) as ScopedMeshLockOwnerRecord & { protectedTreeScanError?: string };
      if (owner.token !== lease.token || owner.channelPath !== lease.channelPath || owner.lockDomain?.kind !== 'repository' ||
          owner.protectedTreeScanError || owner.guardianCommitError || !Array.isArray(owner.protectedChildren) || !Array.isArray(owner.protectedTrees) ||
          owner.protectedTrees.some(tree => tree.state !== 'bound')) return false;
      owner.releaseRequested = true;
      if (owner.guardianExitProofProtocol !== undefined) owner.guardianSealDecision = repositorySealDecision(owner, this.lockPath);
      this.writeOwnerRecord(lease.ownerFile, owner, owner.guardianSealDecision !== undefined);
      lease.ownerRecord = owner;
    } catch { return false; }
    return this.completeRepositoryGuardianRelease(lease);
  }

  private async completeRepositoryGuardianRelease(lease: MeshLockLease): Promise<boolean> {
    lease.repositoryReleaseStage = 'publish seals and verify guardian proofs';
    if (lease.ownerRecord.guardianExitProofProtocol !== undefined && !await this.sealRepositoryGuardians(lease)) return false;
    lease.repositoryReleaseStage = 'wait for helper release';
    const released = this.waitForLeaseRelease(lease);
    this.signalRelease(lease);
    const confirmed = await released;
    if (confirmed && this.closingRepositoryLease === lease) this.closingRepositoryLease = undefined;
    return confirmed;
  }

  private async sealRepositoryGuardians(lease: MeshLockLease): Promise<boolean> {
    try {
      const owner = JSON.parse(fs.readFileSync(lease.ownerFile, 'utf8')) as ScopedMeshLockOwnerRecord;
      if (owner.token !== lease.token || owner.channelPath !== lease.channelPath || owner.guardianExitProofProtocol !== 'guardian-exit-v1' ||
          !owner.releaseRequested || !Array.isArray(owner.protectedTrees) || !owner.protectedTrees.length ||
          !Array.isArray(owner.protectedChildren) || !Array.isArray(owner.pendingProtectedChildren) || owner.pendingProtectedChildren.length ||
          owner.guardianSealDecision === undefined || JSON.stringify(owner.guardianSealDecision) !== JSON.stringify(repositorySealDecision(owner, this.lockPath))) return false;
      if (!owner.protectedTrees.every(tree => tree.kind === 'windows-job')) return false;
      const trees = owner.protectedTrees as Array<Extract<ScopedMeshLockOwnerRecord['protectedTrees'][number], { kind: 'windows-job' }>>;
      const seals = trees.map(tree => ({ tree, text: repositoryCommittedGuardianSeal(owner, this.lockPath, tree) }));
      const covered = new Set<string>();
      for (const { tree } of seals) {
        if (tree.kind !== 'windows-job' || !tree.guardianPid || !tree.guardianBirthId) return false;
        covered.add(`${tree.pid}:${tree.birthId}`); covered.add(`${tree.guardianPid}:${tree.guardianBirthId}`);
        for (const child of owner.protectedChildren) if (child.witnessedBy?.rootPid === tree.pid && child.witnessedBy.rootBirthId === tree.birthId) covered.add(`${child.pid}:${child.birthId}`);
      }
      if (!owner.protectedChildren.every(child => child.state === 'registered' && covered.has(`${child.pid}:${child.birthId}`))) return false;
      for (const { tree, text } of seals) {
        const prefix = repositoryGuardianPrefix(this.lockPath, lease.token, tree.pid, tree.birthId);
        if (fs.existsSync(prefix + '.proof')) {
          if (!verifyRepositoryGuardianTreeProof(owner, this.lockPath, tree, false)) return false;
          const exitDeadline = Date.now() + CHILD_ACK_TIMEOUT_MS;
          while (!verifyRepositoryGuardianTreeProof(owner, this.lockPath, tree) && Date.now() < exitDeadline) await sleep(25);
          if (!verifyRepositoryGuardianTreeProof(owner, this.lockPath, tree)) return false;
          continue;
        }
        if (probeProcessIdentity(tree.guardianPid!, tree.guardianBirthId!) !== 'alive') return false;
        if (readOptionalText(prefix + '.drained') !== repositoryGuardianDrain(owner, this.lockPath, tree)) return false;
        const sealPath = prefix + '.seal';
        if (fs.existsSync(sealPath)) {
          if (fs.readFileSync(sealPath, 'utf8') !== text) return false;
        } else {
          const temp = prefix + '.seal-new.' + crypto.randomUUID();
          let fd: number | undefined;
          try {
            fd = fs.openSync(temp, 'wx', 0o600); fs.writeFileSync(fd, text); fs.fsyncSync(fd); fs.closeSync(fd); fd = undefined;
            fs.renameSync(temp, sealPath);
          } catch (error) { if (fd !== undefined) try { fs.closeSync(fd); } catch {} try { fs.unlinkSync(temp); } catch {} throw error; }
        }
      }
      const deadline = Date.now() + CHILD_ACK_TIMEOUT_MS;
      while (Date.now() < deadline) {
        if (seals.every(({ tree, text }) => verifyRepositoryGuardianTreeProof(owner, this.lockPath, tree) ||
          readOptionalText(repositoryGuardianPrefix(this.lockPath, lease.token, tree.pid, tree.birthId) + '.sealed') === text)) return true;
        // A guardian can publish its proof and exit just before its independent
        // handle witness publishes .exited. Only the complete receipt can win;
        // an exited numeric PID is not a reason to abort this bounded wait.
        await sleep(25);
      }
      return false;
    } catch { return false; }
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
        else if (lease.lockDomain?.kind === 'repository' && lease.ownerRecord.guardianExitProofProtocol !== undefined &&
                 lease.helperPid && lease.helperBirthId && (lease.ownerRecord.processExitWitnessProtocol !== undefined
                   ? repositoryWitnessConfirmed(lease.ownerRecord, this.lockPath, 'helper', lease.helperPid, lease.helperBirthId)
                   : probeProcessIdentity(lease.helperPid, lease.helperBirthId) === 'exited')) finish(true);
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
