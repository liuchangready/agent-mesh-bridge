import * as fs from 'fs';
import * as path from 'path';
import { randomUUID } from 'crypto';
import { DelegationThread, ExecutionPhase, findInFlightRound, findPausedReworkHandoff, isReviewerBootstrapPending, requireDeliveryTarget } from './types';
import { validateV2ExecutionEligibility } from './execution-gate';
import { probeProcessIdentity } from './platform';
import { gitOutput } from './git-worktree';
import { TASK_DATA_ROOT_DIRNAME } from './task-data-dir';
import { windowsMeshMutexName } from './windows-process-helper';
import { meshRepositoryMergeLockPath, meshTargetMergeLockPath, resolveGitMergeLockIdentity, verifyGitMergeTargetRef, verifyScopedRepositoryOwnerExitReceipt } from './mesh-file-lock';
import { SessionOwnershipStore } from './session-ownership';
import { WORKER_LOG_DIRNAME } from './round-log';
import { inspectWindowsProcessScopeEvidence } from './windows-job';

export interface PreflightComponentVersion {
  component: string;
  version?: string;
  source?: string;
}

export interface CutoverBlocker {
  code: string;
  threadId?: string;
  evidence: string;
}

export interface ShutdownPreflightReport {
  ready: boolean;
  checkedAt: string;
  expectedVersion: string;
  components: PreflightComponentVersion[];
  blockers: CutoverBlocker[];
  preservedMergeHandoffs?: PreservedMergeHandoff[];
  preservedPausedReworks?: PreservedPausedRework[];
}

export interface PreservedPausedRework {
  threadId: string;
  operationId: string;
  generation: number;
  round: number;
  pausedAt: string;
  worktreePath: string;
  targetRef: string;
  reviewerRunId: string;
  exitReceipt: string;
}

export interface PreservedMergeHandoff {
  threadId: string;
  operationId: string;
  generation: number;
  round: number;
  sourceRunId?: string;
  approvedCommit: string;
  commonDir: string;
  targetRef: string;
}

export interface RuntimeComponentExpectation {
  component: string;
  version: string;
  path: string;
  packageRoot: string;
}

export interface RuntimeActivationReport {
  /** General v2 startup readiness. Git locks check scoped evidence at acquisition. */
  ready: boolean;
  checkedAt: string;
  inventoryPath: string;
  blockers: CutoverBlocker[];
  mergeBlockers: Array<CutoverBlocker & { record: string }>;
  scopedMergeBlockers: Array<CutoverBlocker & { lockPath: string }>;
  components: RuntimeComponentExpectation[];
}

interface PreflightOwnerRecord {
  pid?: number;
  birthId?: string;
  childPid?: number;
  childBirthId?: string;
  helperPid?: number;
  helperBirthId?: string;
  helperChannelPath?: string;
  helperReleaseAck?: string;
  helperChildPids?: number[];
  mergeToken?: string;
  runIdentity?: any;
  scopedLockPath?: string;
  scopedRepositoryReceipt?: 'confirmed' | 'unresolved';
  repositoryReceiptReason?: string;
  channelHelperPid?: number;
  channelHelperBirthId?: string;
  threadId?: string;
  agent?: string;
  source: string;
}

const NATIVE_MERGE_RECORD = 'merge.lock.native-host.json';
const NATIVE_MERGE_OWNER = 'native merge host lease without release receipt';
const SCOPED_NATIVE_MERGE_OWNER = 'unreleased scoped native merge lease ';
const REVIEWER_BOOTSTRAP_TTL_MS = 30 * 60 * 1000;

function scopedMergeBlocker(owner: PreflightOwnerRecord): RuntimeActivationReport['scopedMergeBlockers'][number] | undefined {
  const lockPath = owner.scopedLockPath;
  if (!lockPath) return undefined;
  if (owner.scopedRepositoryReceipt === 'unresolved') return {
    code: 'REPOSITORY_LOCK_DOMAIN_QUARANTINED', threadId: owner.threadId, lockPath,
    evidence: `${owner.source} does not prove complete exit of its exact repository lock domain: ${owner.repositoryReceiptReason || 'receipt is unresolved'}.`,
  };
  if (owner.source.startsWith(SCOPED_NATIVE_MERGE_OWNER)) return {
    code: 'NATIVE_MERGE_LEASE_UNCONFIRMED', threadId: owner.threadId, lockPath,
    evidence: `${owner.source} has no exact release receipt for its protected Job subtree.`,
  };
  return undefined;
}

function safeThreadName(threadId: string): string {
  return String(threadId || '').replace(/[^A-Za-z0-9_.-]/g, '_');
}

function readText(file: string): string | undefined {
  try { return fs.readFileSync(file, 'utf8'); }
  catch (error: any) { if (error?.code === 'ENOENT') return undefined; throw error; }
}

export function readNativeMergeRecord(storageDir: string, tombstones?: any[]): { state: 'active' | 'released'; owner: PreflightOwnerRecord } | undefined {
  const mergeLockPath = path.join(storageDir, 'merge.lock');
  const content = readText(path.join(storageDir, NATIVE_MERGE_RECORD));
  if (content === undefined) return undefined;
  const state = JSON.parse(content);
  const run = state?.run;
  const cleanup = state?.cleanup;
  const target = run?.deliveryTarget;
  const proof = state?.releaseProof;
  const matchingRun = (left: any, right: any) => !!left && !!right && left.threadId === right.threadId && left.runId === right.runId &&
    left.operationId === right.operationId && left.generation === right.generation && left.deliveryTarget?.branch === right.deliveryTarget?.branch &&
    left.deliveryTarget?.ref === right.deliveryTarget?.ref && left.deliveryTarget?.repositoryPath === right.deliveryTarget?.repositoryPath &&
    left.deliveryTarget?.checkoutPath === right.deliveryTarget?.checkoutPath && left.deliveryTarget?.baseCommit === right.deliveryTarget?.baseCommit;
  if (!state || typeof state !== 'object' || state.version !== 2 || state.mutexName !== windowsMeshMutexName(mergeLockPath) ||
      typeof state.token !== 'string' || !['active', 'released'].includes(state.state) ||
      !Number.isSafeInteger(state.hostPid) || typeof state.hostBirthId !== 'string' ||
      typeof state.jobName !== 'string' || !state.jobName ||
      (!!run === !!cleanup) ||
      (run && (typeof run.threadId !== 'string' || typeof run.runId !== 'string' || typeof run.operationId !== 'string' ||
        !Number.isSafeInteger(run.generation) || !target || typeof target.branch !== 'string' ||
        target.ref !== `refs/heads/${target.branch}` || typeof target.repositoryPath !== 'string' || !path.isAbsolute(target.repositoryPath))) ||
      (cleanup && (typeof cleanup.threadId !== 'string' || typeof cleanup.cleanupToken !== 'string' || !cleanup.cleanupToken ||
        !Number.isSafeInteger(cleanup.ownerPid) || typeof cleanup.ownerBirthId !== 'string' || !cleanup.ownerBirthId ||
        typeof cleanup.storageDir !== 'string' || path.resolve(cleanup.storageDir) !== path.resolve(storageDir) ||
        typeof cleanup.tombstonePath !== 'string' || path.resolve(cleanup.tombstonePath) !== path.resolve(cleanup.storageDir, 'deleted_tasks.log')))) {
    throw new Error('native merge host receipt schema or mutex identity is invalid');
  }
  const matchingCleanup = (left: any, right: any) => !!left && !!right && left.threadId === right.threadId &&
    left.cleanupToken === right.cleanupToken && left.ownerPid === right.ownerPid && left.ownerBirthId === right.ownerBirthId &&
    path.resolve(left.storageDir || '') === path.resolve(right.storageDir || '') &&
    path.resolve(left.tombstonePath || '') === path.resolve(right.tombstonePath || '');
  const validLaunchers = (launchers: any, jobName: string) => Array.isArray(launchers) && launchers.every((launcher: any) =>
    launcher && launcher.state === 'finished' && Number.isSafeInteger(launcher.pid) && launcher.pid > 0 &&
    typeof launcher.birthId === 'string' && !!launcher.birthId && launcher.jobName === jobName &&
    typeof launcher.id === 'string' && /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i.test(launcher.id) &&
    typeof launcher.prefix === 'string' && path.isAbsolute(launcher.prefix) && path.basename(launcher.prefix) === `bridge-job-${launcher.id}`);
  const sameLaunchers = (left: any, right: any) => Array.isArray(left) && Array.isArray(right) && left.length === right.length &&
    [...left].sort((a, b) => String(a?.id).localeCompare(String(b?.id))).every((launcher, index) => {
      const other = [...right].sort((a, b) => String(a?.id).localeCompare(String(b?.id)))[index];
      return launcher?.id === other?.id && launcher?.prefix === other?.prefix && launcher?.state === other?.state &&
        launcher?.pid === other?.pid && launcher?.birthId === other?.birthId && launcher?.jobName === other?.jobName;
    });
  const proofLaunchersMatch = (record: any, required: boolean) => {
    if (!Object.prototype.hasOwnProperty.call(record || {}, 'launchers')) return !required;
    return validLaunchers(record.launchers, state.jobName) && sameLaunchers(state.launchers, record.launchers);
  };
  if (state.state === 'released') {
    const receiptPath = typeof state.receiptPath === 'string' ? path.resolve(state.receiptPath) : '';
    const expectedReceiptPath = path.resolve(path.join(`${mergeLockPath}.native-receipts`, `${state.token}.json`));
    if (!receiptPath || receiptPath !== expectedReceiptPath) throw new Error('native merge release receipt path is not bound to its exact token');
    let durableReceipt: any;
    try { durableReceipt = JSON.parse(fs.readFileSync(receiptPath, 'utf8')); }
    catch (error: any) { throw new Error(`native merge release receipt is missing or unreadable: ${error?.message || error}`); }
    const exactProof = (record: any) => record?.token === state.token && record?.mutexName === state.mutexName &&
      record?.jobName === state.jobName && record?.hostPid === state.hostPid && record?.hostBirthId === state.hostBirthId &&
      record?.subtreeExitConfirmed === true && record?.activeProcesses === 0 &&
      proofLaunchersMatch(record, !!cleanup) &&
      (run ? matchingRun(run, record.run) : matchingCleanup(cleanup, record.cleanup));
    if (!exactProof(proof) || !exactProof(durableReceipt?.releaseProof) ||
        durableReceipt?.version !== state.version || durableReceipt?.mutexName !== state.mutexName ||
        durableReceipt?.state !== 'released' || durableReceipt?.token !== state.token || durableReceipt?.jobName !== state.jobName ||
        durableReceipt?.hostPid !== state.hostPid || durableReceipt?.hostBirthId !== state.hostBirthId ||
        (cleanup ? state.activeProcesses !== 0 : Object.prototype.hasOwnProperty.call(state, 'activeProcesses') && state.activeProcesses !== 0) ||
        (cleanup ? durableReceipt?.activeProcesses !== 0 : Object.prototype.hasOwnProperty.call(durableReceipt || {}, 'activeProcesses') && durableReceipt.activeProcesses !== 0) ||
        state.activeProcesses !== durableReceipt?.activeProcesses ||
        !validLaunchers(state.launchers, state.jobName) || !validLaunchers(durableReceipt?.launchers, state.jobName) ||
        !sameLaunchers(state.launchers, durableReceipt?.launchers) ||
        !(run ? matchingRun(run, durableReceipt.run) : matchingCleanup(cleanup, durableReceipt.cleanup)) ||
        (cleanup && (!proofLaunchersMatch(proof, true) || !proofLaunchersMatch(durableReceipt?.releaseProof, true)))) {
      throw new Error('native merge release receipt does not prove the matching host, Job subtree, and lease identity');
    }
    if (cleanup) {
      const entries = tombstones ?? (readText(path.join(storageDir, 'deleted_tasks.log')) || '')
        .split(/\r?\n/).filter(Boolean).map(line => JSON.parse(line));
      const latest = [...entries].reverse().find((entry: any) => entry?.threadId === cleanup.threadId);
      const manifest = latest?.cleanupManifest;
      if (!latest || latest.cleanupToken !== cleanup.cleanupToken || manifest?.token !== cleanup.cleanupToken ||
          !['pending', 'running', 'complete'].includes(manifest?.stage)) {
        throw new Error(`native cleanup release receipt has no exact durable tombstone for ${cleanup.threadId}/${cleanup.cleanupToken}`);
      }
    }
  } else if (state.state !== 'active') {
    throw new Error('native merge host lease state is invalid');
  }
  return {
    state: state.state,
    owner: { pid: state.hostPid, birthId: state.hostBirthId, threadId: cleanup?.threadId ?? run.threadId,
      source: cleanup ? 'native cleanup host lease without exact release receipt' : NATIVE_MERGE_OWNER },
  };
}

function readExecutionOwner(storageDir: string, source: string): PreflightOwnerRecord | undefined {
  const content = readText(path.join(storageDir, source));
  if (content === undefined) return undefined;
  const item = JSON.parse(content);
  if (!item || typeof item !== 'object') throw new Error('invalid execution owner record');
  return {
    pid: Number.isSafeInteger(item.pid) ? item.pid : undefined,
    birthId: typeof item.birthId === 'string' ? item.birthId : undefined,
    childPid: Number.isSafeInteger(item.childPid) ? item.childPid : undefined,
    childBirthId: typeof item.childBirthId === 'string' ? item.childBirthId : undefined,
    threadId: typeof item.threadId === 'string' ? item.threadId : undefined,
    agent: typeof item.agent === 'string' ? item.agent : undefined,
    source,
  };
}

/** Read task and legacy execution records without constructing TaskStore or
 * TaskExecutionRegistry (both are allowed to create directories/watchers). */
export function loadShutdownPreflightSnapshot(storageDir: string): {
  tasks: DelegationThread[];
  tombstones: any[];
  owners: PreflightOwnerRecord[];
  readErrors: string[];
  emptyLedgerNeedsInitialization: boolean;
  pendingCoordination: string[];
  pendingMergeTransactions: Array<{ threadId?: string; path: string; phase?: string }>;
} {
  const tasks: DelegationThread[] = [];
  const tombstones: any[] = [];
  const owners: PreflightOwnerRecord[] = [];
  const readErrors: string[] = [];
  const missingLedger: string[] = [];
  const pendingCoordination: string[] = [];
  const pendingMergeTransactions: Array<{ threadId?: string; path: string; phase?: string }> = [];
  try {
    const content = readText(path.join(storageDir, 'deleted_tasks.log'));
    if (content) for (const line of content.split(/\r?\n/).filter(Boolean)) {
      try { tombstones.push(JSON.parse(line)); }
      catch (error: any) { readErrors.push(`deleted_tasks.log: ${error?.message || error}`); }
    }
  } catch (error: any) { readErrors.push(`deleted_tasks.log: ${error?.message || error}`); }
  const tombstonedIds = new Set(tombstones.map((entry) => entry?.threadId).filter((id): id is string => typeof id === 'string'));
  const threadsDir = path.join(storageDir, 'threads');
  let threadEntries: string[] = [];
  try { threadEntries = fs.readdirSync(threadsDir); }
  catch (error: any) {
    (error?.code === 'ENOENT' ? missingLedger : readErrors).push(`threads/: ${error?.message || error}`);
  }
  for (const name of threadEntries.filter((name) => name.endsWith('.json'))) {
    const file = path.join(threadsDir, name);
    try {
      const item = JSON.parse(fs.readFileSync(file, 'utf8'));
      if (!item || typeof item.threadId !== 'string') throw new Error('missing threadId');
      if (tombstonedIds.has(item.threadId)) continue;
      tasks.push(item as DelegationThread);
    } catch (error: any) { readErrors.push(`${path.relative(storageDir, file)}: ${error?.message || error}`); }
  }
  const threadIds = new Set(tasks.map((task) => task.threadId));
  const aggregatePath = path.join(storageDir, 'delegation_threads.json');
  let aggregateMissing = false;
  try {
    const aggregate = JSON.parse(fs.readFileSync(aggregatePath, 'utf8'));
    if (!Array.isArray(aggregate)) throw new Error('aggregate is not an array');
    for (const item of aggregate) {
      if (typeof item?.threadId === 'string' && tombstonedIds.has(item.threadId)) continue;
      if (typeof item?.threadId !== 'string' || !threadIds.has(item.threadId)) {
        readErrors.push(`delegation_threads.json: aggregate entry ${String(item?.threadId)} has no matching per-thread record.`);
      }
    }
  } catch (error: any) {
    aggregateMissing = error?.code === 'ENOENT';
    (aggregateMissing ? missingLedger : readErrors).push(`delegation_threads.json: ${error?.message || error}`);
  }
  for (const directory of ['executions', 'leases']) {
    const root = path.join(storageDir, directory);
    let names: string[] = [];
    try { names = fs.readdirSync(root).filter((name) => name.endsWith('.json') || name.endsWith('.lock')); }
    catch (error: any) { if (error?.code !== 'ENOENT') readErrors.push(`${directory}/: ${error?.message || error}`); }
    for (const name of names) {
      const source = directory + '/' + name;
      try {
        const owner = readExecutionOwner(storageDir, source);
        if (owner) owners.push(owner);
      } catch (error: any) { readErrors.push(source + ': ' + (error?.message || error)); }
    }
  }
  const legacyExecutionOwner = path.join(storageDir, 'execution.lock');
  try {
    const item = JSON.parse(fs.readFileSync(legacyExecutionOwner, 'utf8'));
    owners.push({ pid: item.pid, birthId: item.birthId, childPid: item.childPid, childBirthId: item.childBirthId,
      threadId: item.threadId, source: 'execution.lock' });
  } catch (error: any) { if (error?.code !== 'ENOENT') readErrors.push(`execution.lock: ${error?.message || error}`); }
  const mergeLockPath = path.join(storageDir, 'merge.lock');
  try {
    const record = readNativeMergeRecord(storageDir, tombstones);
    if (record?.state === 'active') owners.push(record.owner);
  } catch (error: any) { readErrors.push(NATIVE_MERGE_RECORD + ': ' + (error?.message || error)); }
  const mergeOwner = `${mergeLockPath}.owner.json`;
  const readMergeChannel = (channelPath: string, source: string, owner?: any) => {
    const helperPidText = readText(`${channelPath}.helper-pid`)?.trim();
    const helperBirthId = readText(`${channelPath}.helper-birth`)?.trim();
    const channelHelperPid = helperPidText && /^\d+$/.test(helperPidText) ? Number(helperPidText) : undefined;
    const releaseAck = readText(`${channelPath}.released`)?.trim();
    const childPids: number[] = [];
    const dir = path.dirname(channelPath);
    const prefix = `${path.basename(channelPath)}.child.`;
    try {
      for (const name of fs.readdirSync(dir)) {
        if (!name.startsWith(prefix)) continue;
        const pid = Number(name.slice(prefix.length));
        if (Number.isSafeInteger(pid) && pid > 0) childPids.push(pid);
      }
    } catch (error: any) { if (error?.code !== 'ENOENT') readErrors.push(`${path.relative(storageDir, dir)}: ${error?.message || error}`); }
    return {
      ...(owner && Number.isSafeInteger(owner.pid) ? { pid: owner.pid } : {}),
      ...(owner && typeof owner.birthId === 'string' ? { birthId: owner.birthId } : {}),
      ...(owner && Number.isSafeInteger(owner.childPid) ? { childPid: owner.childPid } : {}),
      ...(owner && typeof owner.childBirthId === 'string' ? { childBirthId: owner.childBirthId } : {}),
      ...(owner && Number.isSafeInteger(owner.helperPid) ? { helperPid: owner.helperPid } :
        helperPidText && /^\d+$/.test(helperPidText) ? { helperPid: Number(helperPidText) } : {}),
      ...(owner && typeof owner.helperBirthId === 'string' ? { helperBirthId: owner.helperBirthId } :
        helperBirthId ? { helperBirthId } : {}),
      ...(channelHelperPid ? { channelHelperPid } : {}),
      ...(helperBirthId ? { channelHelperBirthId: helperBirthId } : {}),
      helperChannelPath: channelPath,
      helperReleaseAck: releaseAck,
      helperChildPids: childPids,
      ...(path.basename(channelPath).match(/^merge\.lock\.([A-Za-z0-9-]{8,128})$/)?.[1]
        ? { mergeToken: path.basename(channelPath).match(/^merge\.lock\.([A-Za-z0-9-]{8,128})$/)![1] } : {}),
      ...(owner && typeof owner.threadId === 'string' ? { threadId: owner.threadId } : {}),
      ...(owner?.runIdentity && typeof owner.runIdentity === 'object' ? { runIdentity: owner.runIdentity } : {}),
      source,
    } as PreflightOwnerRecord;
  };
  const mergeOwnerSeen = new Set<string>();
  try {
    const item = JSON.parse(fs.readFileSync(mergeOwner, 'utf8'));
    if (!item || typeof item !== 'object' || typeof item.token !== 'string' || !/^[A-Za-z0-9-]{8,128}$/.test(item.token)) {
      throw new Error('merge owner record has no valid token');
    }
    const channelPath = `${mergeLockPath}.${item.token}`;
    mergeOwnerSeen.add(item.token);
    owners.push(readMergeChannel(channelPath, 'merge.lock.owner.json', item));
  } catch (error: any) { if (error?.code !== 'ENOENT') readErrors.push(`merge.lock.owner.json: ${error?.message || error}`); }
  // A helper can be spawned before it publishes merge.lock.owner.json. Inspect
  // its actual per-acquisition channel files and launch scripts as well; the
  // absence of the owner file is not proof that the OS mutex was never taken.
  let rootEntries: string[] = [];
  try { rootEntries = fs.readdirSync(storageDir); }
  catch (error: any) { if (error?.code !== 'ENOENT') readErrors.push(`storage root: ${error?.message || error}`); }
  const channelTokens = new Set<string>();
  for (const name of rootEntries) {
    const match = name.match(/^merge\.lock\.([A-Za-z0-9-]{8,128})\.(?:helper-pid|helper-birth|released|ready|busy|done|error|launch-error|child\.\d+|command\.child\.\d+|command\.exit\.\d+)$/);
    if (match) channelTokens.add(match[1]);
    const scriptMatch = name.match(/^merge\.lock\.([A-Za-z0-9-]{8,128})\.mutex-helper\.ps1(?:\.launch\.ps1)?$/);
    if (scriptMatch) channelTokens.add(scriptMatch[1]);
    if (/^merge\.lock\.owner\.json\..+\.tmp$/.test(name)) {
      // The owner rename window is deliberately a blocker: the helper may
      // already own the OS lock while no durable owner has been published.
      const temp = path.join(storageDir, name);
      let pid: number | undefined;
      const ownerMatch = name.match(/^merge\.lock\.owner\.json\.(\d+)\.([A-Za-z0-9-]{8,128})\.tmp$/);
      if (ownerMatch) { pid = Number(ownerMatch[1]); channelTokens.add(ownerMatch[2]); }
      owners.push({ pid, source: `merge owner publication ${path.basename(temp)}` });
    }
  }
  for (const token of channelTokens) {
    if (mergeOwnerSeen.has(token)) continue;
    owners.push(readMergeChannel(`${mergeLockPath}.${token}`, `unpublished merge helper channel ${token}`));
  }
  // The repo/ref lock tree is a separate admission domain. Inspect every
  // durable owner and helper channel, including unpublished owner windows;
  // cutover must prove both the old global lock and all scoped locks drained.
  const scopedLockRoot = path.join(storageDir, 'merge-locks');
  const scopedHelperChannels = new Set<string>();
  const scanScopedLocks = (directory: string) => {
    let entries: fs.Dirent[];
    try { entries = fs.readdirSync(directory, { withFileTypes: true }); }
    catch (error: any) { if (error?.code !== 'ENOENT') readErrors.push(`${path.relative(storageDir, directory)}: ${error?.message || error}`); return; }
    for (const entry of entries) {
      const file = path.join(directory, entry.name);
      if (entry.isDirectory()) { scanScopedLocks(file); continue; }
      if (!entry.isFile()) continue;
      if (entry.name.endsWith('.owner.json')) {
        try {
          const item = JSON.parse(fs.readFileSync(file, 'utf8'));
          if (!item || typeof item.token !== 'string' || !/^[A-Za-z0-9-]{8,128}$/.test(item.token)) throw new Error('scoped lock owner has no valid token');
          const channelPath = file.slice(0, -'.owner.json'.length) + `.${item.token}`;
          const relativeOwnerPath = path.relative(scopedLockRoot, file).replace(/\\/g, '/');
          const source = `merge-locks/${relativeOwnerPath}`;
          const owner = readMergeChannel(channelPath, source, item);
          if (relativeOwnerPath.startsWith('repository/')) {
            if (item?.lockDomain?.kind !== 'repository' || typeof item.lockDomain.commonDir !== 'string' || !path.isAbsolute(item.lockDomain.commonDir)) {
              throw new Error('repository owner receipt has no absolute, verified common-dir identity');
            }
            const lockPath = meshRepositoryMergeLockPath(storageDir, item.lockDomain.commonDir);
            if (path.resolve(file) !== `${lockPath}.owner.json`) throw new Error('repository owner receipt is indexed under the wrong lock path');
            const proof = verifyScopedRepositoryOwnerExitReceipt(item, lockPath, item.lockDomain);
            owner.scopedLockPath = lockPath;
            owner.scopedRepositoryReceipt = proof.confirmed ? 'confirmed' : 'unresolved';
            owner.repositoryReceiptReason = proof.reason;
            owner.threadId = item?.runIdentity?.threadId || item?.ownerContext?.threadId || owner.threadId;
          }
          owners.push(owner);
        } catch (error: any) { readErrors.push(`${path.relative(storageDir, file)}: ${error?.message || error}`); }
      } else if (entry.name.endsWith('.native-host.json')) {
        try {
          const lockPath = file.slice(0, -'.native-host.json'.length);
          const state = JSON.parse(fs.readFileSync(file, 'utf8'));
          const run = state?.run; const target = run?.deliveryTarget; const proof = state?.releaseProof;
          if (state?.version !== 2 || state?.mutexName !== windowsMeshMutexName(lockPath) || typeof state?.token !== 'string' ||
              !['active', 'released'].includes(state?.state) || !Number.isSafeInteger(state?.hostPid) || typeof state?.hostBirthId !== 'string' ||
              typeof run?.threadId !== 'string' || typeof run?.runId !== 'string' || typeof run?.operationId !== 'string' ||
              !Number.isSafeInteger(run?.generation) || !target || target.ref !== `refs/heads/${target.branch}` ||
              typeof target.repositoryPath !== 'string' || !path.isAbsolute(target.repositoryPath)) throw new Error('scoped native merge receipt identity is invalid');
          const domain = run.lockDomain;
          let scopedLockPath: string | undefined;
          if (domain !== undefined) {
            if (typeof domain?.commonDir !== 'string' || !path.isAbsolute(domain.commonDir)) throw new Error('scoped native merge receipt has no absolute common dir');
            if (domain.kind === 'repository') scopedLockPath = meshRepositoryMergeLockPath(storageDir, domain.commonDir);
            if (domain.kind === 'target' && domain.ref === target.ref) scopedLockPath = meshTargetMergeLockPath(storageDir, domain.commonDir, domain.ref);
            if (scopedLockPath !== path.resolve(lockPath)) throw new Error('scoped native merge receipt is indexed under the wrong lock path');
          }
          if (state.state === 'active') owners.push({ pid: state.hostPid, birthId: state.hostBirthId, threadId: run.threadId, scopedLockPath,
            source: `${SCOPED_NATIVE_MERGE_OWNER}${path.relative(scopedLockRoot, file)}` });
          else if (proof?.token !== state.token || proof?.mutexName !== state.mutexName || proof?.jobName !== state.jobName ||
              proof?.hostPid !== state.hostPid || proof?.hostBirthId !== state.hostBirthId || proof?.subtreeExitConfirmed !== true ||
              proof?.activeProcesses !== 0 || proof?.run?.threadId !== run.threadId || proof?.run?.runId !== run.runId ||
              proof?.run?.operationId !== run.operationId || proof?.run?.generation !== run.generation || !Array.isArray(state.launchers) ||
              state.launchers.some((launcher: any) => launcher?.state !== 'finished' || !Number.isSafeInteger(launcher?.pid) || !launcher?.birthId)) {
            throw new Error('scoped native release receipt does not prove its exact run and complete process subtree');
          }
        } catch (error: any) { if (error?.code !== 'ENOENT') readErrors.push(`${path.relative(storageDir, file)}: ${error?.message || error}`); }
      } else if (/\.lock\.[A-Za-z0-9-]{8,128}\.(?:helper-pid|helper-birth|released|ready|busy|done|error|launch-error|child\.\d+|command\.child\.\d+|command\.exit\.\d+)$/.test(entry.name)) {
        const channelPath = file.replace(/\.(?:helper-pid|helper-birth|released|ready|busy|done|error|launch-error|child\.\d+|command\.child\.\d+|command\.exit\.\d+)$/, '');
        scopedHelperChannels.add(channelPath);
      }
    }
  };
  scanScopedLocks(scopedLockRoot);
  const publishedChannels = new Set(owners.map((owner) => owner.helperChannelPath));
  for (const channelPath of scopedHelperChannels) {
    if (publishedChannels.has(channelPath)) continue;
    const relativeChannel = path.relative(scopedLockRoot, channelPath).replace(/\\/g, '/');
    owners.push(readMergeChannel(channelPath, `unpublished scoped merge helper ${relativeChannel}`));
  }
  const transactionDir = path.join(storageDir, 'merge-transactions');
  let transactionFiles: string[] = [];
  try { transactionFiles = fs.readdirSync(transactionDir).filter((name) => name.endsWith('.json')); }
  catch (error: any) { if (error?.code !== 'ENOENT') readErrors.push(`merge-transactions/: ${error?.message || error}`); }
  for (const name of transactionFiles) {
    const file = path.join(transactionDir, name);
    try {
      const item = JSON.parse(fs.readFileSync(file, 'utf8'));
      const completed = item?.phase === 'ledger_written' && !item.stashCleanupPending && !item.stashCleanupLock && !item.stashRestoreError;
      if (!completed) pendingMergeTransactions.push({ threadId: typeof item?.threadId === 'string' ? item.threadId : undefined,
        path: path.relative(storageDir, file).replace(/\\/g, '/'), phase: typeof item?.phase === 'string' ? item.phase : undefined });
    } catch (error: any) { readErrors.push(`${path.relative(storageDir, file)}: ${error?.message || error}`); }
  }
  // Old independent wake/bootstrap intent is not imported by the v2 engine.
  // It must be consumed or explicitly dispositioned before cutover. Read the
  // records without constructing their services (which would create dirs).
  const collectFiles = (directory: string, predicate: (relative: string) => boolean) => {
    const root = path.join(storageDir, directory);
    const visit = (absolute: string) => {
      let entries: fs.Dirent[];
      try { entries = fs.readdirSync(absolute, { withFileTypes: true }); }
      catch (error: any) { if (error?.code !== 'ENOENT') readErrors.push(`${path.relative(storageDir, absolute)}: ${error?.message || error}`); return; }
      for (const entry of entries) {
        const file = path.join(absolute, entry.name);
        const relative = path.relative(storageDir, file).replace(/\\/g, '/');
        if (entry.isDirectory()) visit(file);
        else if (entry.isFile() && predicate(relative)) pendingCoordination.push(relative);
      }
    };
    visit(root);
  };
  collectFiles('wakes', (relative) => relative.includes('/pending/') && relative.endsWith('.json'));
  collectFiles('bootstrap', (relative) => relative.endsWith('.json'));
  const now = Date.now();
  for (const task of tasks) {
    const dir = task.artifactDir ? path.join(task.artifactDir, 'bootstrap') : undefined;
    if (!dir) continue;
    let names: string[] = [];
    try { names = fs.readdirSync(dir).filter((name) => name.endsWith('.json')); }
    catch (error: any) { if (error?.code !== 'ENOENT') readErrors.push(`${dir}: ${error?.message || error}`); }
    for (const name of names) {
      const file = path.join(dir, name);
      try {
        const record = JSON.parse(fs.readFileSync(file, 'utf8'));
        const created = Date.parse(record?.createdAt || '');
        if (!record || record.threadId !== task.threadId || typeof record.token !== 'string' || !record.token ||
            !Number.isFinite(created)) throw new Error('invalid task bootstrap credential schema');
        if (created <= now && now - created <= REVIEWER_BOOTSTRAP_TTL_MS) {
          pendingCoordination.push(path.relative(storageDir, file).replace(/\\/g, '/'));
        }
      } catch (error: any) { readErrors.push(`${path.relative(storageDir, file)}: ${error?.message || error}`); }
    }
  }
  let emptyLedgerNeedsInitialization = false;
  if (missingLedger.length) {
    const hasTaskRecords = !aggregateMissing || threadEntries.length > 0 || owners.length > 0 ||
      pendingCoordination.length > 0 || transactionFiles.length > 0 || rootEntries.some((name) =>
        name === 'deleted_tasks.log' || name.startsWith('delegation_threads.json.tmp.'));
    // A configured artifact root can be shared by installations. Only this
    // Bridge home's own task records and private default task directory can
    // establish that it already had a ledger.
    let hasLocalArtifacts = false;
    if (!hasTaskRecords) {
      const localTasks = path.join(storageDir, TASK_DATA_ROOT_DIRNAME);
      try { hasLocalArtifacts = fs.readdirSync(localTasks).some((name) => name.startsWith('thread_')); }
      catch (error: any) {
        if (error?.code !== 'ENOENT') readErrors.push(`${localTasks}: ${error?.message || error}`);
      }
    }
    emptyLedgerNeedsInitialization = !hasTaskRecords && !hasLocalArtifacts && readErrors.length === 0;
    if (!emptyLedgerNeedsInitialization) readErrors.push(...missingLedger);
  }
  return { tasks, tombstones, owners, readErrors, emptyLedgerNeedsInitialization, pendingCoordination, pendingMergeTransactions };
}

/** Initialize a fresh ledger on runtime startup. The standalone preflight CLI only reads it. */
export function prepareRuntimePreflightSnapshot(storageDir: string): ReturnType<typeof loadShutdownPreflightSnapshot> {
  const snapshot = loadShutdownPreflightSnapshot(storageDir);
  if (!snapshot.emptyLedgerNeedsInitialization) return snapshot;

  const aggregatePath = path.join(storageDir, 'delegation_threads.json');
  const temporary = path.join(storageDir, `.initial-ledger-${randomUUID()}.tmp`);
  try {
    fs.mkdirSync(path.join(storageDir, 'threads'), { recursive: true });
    fs.writeFileSync(temporary, '[]', { flag: 'wx' });
    try { fs.linkSync(temporary, aggregatePath); }
    catch (error: any) { if (error?.code !== 'EEXIST') throw error; }
  } catch (error: any) {
    snapshot.readErrors.push(`Could not initialize delegation_threads.json: ${error?.message || error}`);
    return snapshot;
  } finally {
    try { fs.unlinkSync(temporary); } catch {}
  }
  const initialized = loadShutdownPreflightSnapshot(storageDir);
  if (initialized.emptyLedgerNeedsInitialization) {
    initialized.readErrors.push('Could not initialize delegation_threads.json: the ledger is still missing.');
  }
  return initialized;
}

function historicalDeliveryProblem(task: DelegationThread, targetCommits: Map<string, string>, storageDir?: string): string | undefined {
  const worktree = task.worktree as any;
  if (!worktree) return undefined;
  const integration = worktree.integration || {};
  if (worktree.mergePending || integration.stashCleanupPending || integration.stashRecoveryLockHeld || integration.recoveryRequired) {
    return 'Git delivery or stash recovery remains pending.';
  }
  if (integration.phase === 'no_changes') return undefined;
  if (integration.phase !== 'merged') return `Git integration phase is ${integration.phase || 'unknown'}.`;

  const target = worktree.deliveryTarget;
  const ref = target?.ref || worktree.targetRef;
  const repositoryPath = target?.repositoryPath || worktree.repositoryPath || worktree.mainPath;
  const approvedCommit = worktree.approvedCommit || [...(task.mergeHistory || [])].reverse()
    .find((entry: any) => entry?.phase === 'merged' && typeof entry.candidateCommit === 'string')?.candidateCommit;
  const isCommitId = (value: unknown): value is string => typeof value === 'string' && /^(?:[a-f0-9]{40}|[a-f0-9]{64})$/i.test(value);
  if (typeof ref !== 'string' || !/^refs\/heads\/[A-Za-z0-9._/-]+$/.test(ref) || ref.includes('..') || ref.includes('@{') ||
      typeof repositoryPath !== 'string' || !path.isAbsolute(repositoryPath) ||
      !isCommitId(approvedCommit)) {
    return 'Merged status lacks a pinned local branch, repository path, or approved commit proof.';
  }
  const ancestors = [approvedCommit, integration.targetCommit, integration.mergedCommit]
    .filter((value): value is string => typeof value === 'string');
  if (!ancestors.every(isCommitId)) return 'Merged status has an invalid recorded Git delivery commit.';

  try {
    const run = (args: string[]) => gitOutput(repositoryPath, args, storageDir);
    const key = JSON.stringify([repositoryPath, ref]);
    const targetCommit = targetCommits.get(key) ?? run(['rev-parse', '--verify', `${ref}^{commit}`]);
    targetCommits.set(key, targetCommit);
    // The target is the only independent tip if it contains every recorded commit.
    const independentTips = run(['merge-base', '--independent', targetCommit, ...new Set(ancestors)]);
    if (independentTips !== targetCommit) return 'Pinned delivery ref does not prove the approved merge is present.';
  } catch (error: any) {
    return `Pinned delivery ref does not prove the approved merge is present: ${error?.stderr?.toString?.().trim() || error?.message || error}`;
  }
  return undefined;
}

function inspectUnstartedMergeHandoff(task: DelegationThread, storageDir: string): PreservedMergeHandoff | undefined {
  const { execution, worktree } = task;
  const next = execution?.next;
  const snapshot = worktree?.approvedSnapshot;
  const integration = worktree?.integration;
  if (task.status !== 'queued' || task.queuePhase !== 'merge' || task.reviewFlow !== 'dedicated' ||
      !validateV2ExecutionEligibility(task).eligible || isReviewerBootstrapPending(task) ||
      task.reviewBlocked || (task.reviewWake && !task.reviewWake.gaveUp) || (task.decision && !task.decision.answer) ||
      findInFlightRound(task) || task.mergeHistory?.length) return undefined;

  // A merge blocked at admission has neither spent its budget nor started a transaction.
  if (!execution || execution.phase !== 'merge' || execution.purpose || execution.run || execution.attempt !== 0 ||
      execution.autoRetriesUsed !== 0 || execution.budget?.spentActiveMs !== 0 || execution.lastOutcome ||
      execution.queue?.reason !== 'merge_lock' || execution.queue.notBefore !== undefined ||
      next?.phase !== 'merge' || next.purpose || next.round !== execution.round ||
      !Number.isSafeInteger(next.round) || next.round <= 0 ||
      !Number.isSafeInteger(execution.generation) || execution.generation < 1 ||
      !task.rounds?.some((round) => round.round === next.round && round.status === 'completed')) return undefined;

  if (worktree?.mergePending !== true || !snapshot || worktree.approvedCommit !== snapshot.commit ||
      worktree.validation || worktree.mergeResolutionPath || worktree.mergeResolutionSubmitted ||
      integration?.phase !== 'waiting' || integration.sourceCommit !== snapshot.commit ||
      integration.targetOldCommit || integration.targetCommit || integration.candidateCommit || integration.mergedCommit ||
      integration.landingRecoveryPending || integration.stashRecoveryPending || integration.stashRecoveryLockHeld ||
      integration.stashRestore || (integration as { recoveryRequired?: unknown }).recoveryRequired) return undefined;

  if (!/^[A-Za-z0-9_-]+$/.test(task.threadId) ||
      ![snapshot.commit, snapshot.tree, snapshot.sourceCommit].every((sha) => typeof sha === 'string' && /^(?:[a-f0-9]{40}|[a-f0-9]{64})$/.test(sha))) {
    throw new Error('The approved snapshot or task candidate ref identity is invalid.');
  }
  const target = requireDeliveryTarget(worktree);
  if (!worktree.commonDir || !path.isAbsolute(worktree.commonDir)) throw new Error('The task has no pinned Git common directory.');
  const { commonDir } = resolveGitMergeLockIdentity(target.repositoryPath, worktree.commonDir, storageDir);
  resolveGitMergeLockIdentity(worktree.path, worktree.commonDir, storageDir);
  verifyGitMergeTargetRef(target.repositoryPath, target.ref, storageDir);
  const git = (...args: string[]) => gitOutput(target.repositoryPath, args, storageDir);
  const candidate = git('show-ref', '--verify', '--hash', `refs/mesh/candidates/${task.threadId}`);
  if (candidate !== snapshot.commit ||
      git('rev-list', '--parents', '-n', '1', snapshot.commit) !== `${snapshot.commit} ${snapshot.sourceCommit}` ||
      git('rev-parse', '--verify', `${snapshot.commit}^{tree}`) !== snapshot.tree) {
    throw new Error('The pinned Git candidate does not match the approved commit, parent and tree.');
  }
  return {
    threadId: task.threadId, operationId: execution.operationId, generation: execution.generation, round: next.round,
    sourceRunId: next.sourceRunId, approvedCommit: snapshot.commit, commonDir, targetRef: target.ref,
  };
}

/** Preserve an accepted, unstarted rework only after proving the source review exited. */
function inspectPausedRework(task: DelegationThread, storageDir: string, probe: typeof probeProcessIdentity): PreservedPausedRework | undefined {
  const round = findPausedReworkHandoff(task);
  const { execution, worktree } = task;
  if (!round || !execution || task.reviewFlow !== 'dedicated' || !validateV2ExecutionEligibility(task).eligible ||
      isReviewerBootstrapPending(task) || task.reviewWake || task.failure || task.decision && !task.decision.answer ||
      execution.run || execution.next || execution.queue || findInFlightRound(task) ||
      round.output || round.error || round.assessment || round.executorAgent || round.tokenUsage ||
      !worktree || worktree.approvedCommit || worktree.integration || task.mergeHistory?.length ||
      !task.artifactDir || !path.isAbsolute(task.artifactDir) ||
      !task.receiverSessionCaptured || !task.reviewerSessionCaptured) return undefined;

  const ownership = new SessionOwnershipStore(storageDir);
  for (const role of ['developer', 'reviewer'] as const) {
    const sessionId = role === 'developer' ? task.receiverSessionId : task.reviewerSessionId;
    const agent = role === 'developer' ? task.targetAgent : task.initiatorAgent;
    const assignment = task.nativeSessionAssignments?.[role];
    if (!sessionId || !assignment || !ownership.verify({ ...assignment, agent, sessionId, role, threadId: task.threadId }).ok) {
      throw new Error(`The paused rework has no verified ${role} session binding.`);
    }
  }
  const target = requireDeliveryTarget(worktree);
  const worktreePath = fs.realpathSync(worktree.path);
  if (!worktree.commonDir || !path.isAbsolute(worktree.commonDir) ||
      gitOutput(worktreePath, ['symbolic-ref', '--quiet', 'HEAD'], storageDir) !== `refs/heads/${worktree.taskBranch}`) {
    throw new Error('The paused rework worktree or its pinned task branch cannot be verified.');
  }
  resolveGitMergeLockIdentity(target.repositoryPath, worktree.commonDir, storageDir);
  resolveGitMergeLockIdentity(worktreePath, worktree.commonDir, storageDir);
  verifyGitMergeTargetRef(target.repositoryPath, target.ref, storageDir);

  const pausedAt = task.interruption!.at;
  const pauseTime = Date.parse(pausedAt);
  if (!Number.isFinite(pauseTime) || Date.parse(round.timestamp) > pauseTime) throw new Error('The pause timestamp is invalid.');
  const logs = path.join(fs.realpathSync(task.artifactDir), WORKER_LOG_DIRNAME);
  if (!fs.lstatSync(logs).isDirectory()) throw new Error('The pinned task log directory is invalid.');
  const ids = new Set(fs.readdirSync(logs).flatMap(name => {
    const match = /^bridge-job-([a-f0-9-]{36})\.(?:bound|gate|done)(?:\..+)?$/.exec(name);
    return match ? [match[1]] : [];
  }));
  const exitedAtPause: Array<{ reviewerRunId: string; exitReceipt: string }> = [];
  for (const id of ids) {
    const prefix = path.join(logs, `bridge-job-${id}`);
    const exitReceipt = prefix + '.done';
    const stat = fs.lstatSync(exitReceipt);
    if (!stat.isFile() || stat.size > 16_384) throw new Error('The task has an invalid process scope receipt.');
    const receipt = JSON.parse(fs.readFileSync(exitReceipt, 'utf8'));
    if (receipt.operationId !== execution.operationId || receipt.generation !== execution.generation) continue;
    const evidence = inspectWindowsProcessScopeEvidence({
      backend: 'windows-job', id, scopeId: id, prefix,
      threadId: task.threadId, operationId: execution.operationId, generation: execution.generation,
      runId: receipt.runId, launchId: receipt.launchId,
    });
    if (receipt.backend !== 'windows-job' || receipt.id !== id || receipt.prefix !== prefix ||
        evidence.state !== 'exited' || (evidence.launcher && probe(evidence.launcher.pid, evidence.launcher.birthId) !== 'exited')) {
      throw new Error('The paused review has an unconfirmed process scope exit.');
    }
    if (evidence.result === 'exited' && evidence.launcher && receipt.receiptSource === 'windows-job-helper-v1' &&
        Date.parse(receipt.completedAt) >= pauseTime) {
      exitedAtPause.push({ reviewerRunId: receipt.runId, exitReceipt });
    }
  }
  if (exitedAtPause.length !== 1) throw new Error('The pause does not have exactly one matching reviewer exit receipt.');
  return { threadId: task.threadId, operationId: execution.operationId, generation: execution.generation,
    round: round.round, pausedAt, worktreePath, targetRef: target.ref, ...exitedAtPause[0] };
}

/** Pure, read-only cutover decision. An omitted/unverifiable identity or
 * component version is a blocker, never an implicit green result. */
export function inspectShutdownPreflight(input: {
  storageDir?: string;
  tasks: DelegationThread[];
  tombstones?: any[];
  owners?: Array<PreflightOwnerRecord>;
  readErrors?: string[];
  pendingCoordination?: string[];
  pendingMergeTransactions?: Array<{ threadId?: string; path: string; phase?: string }>;
  expectedVersion: string;
  components?: PreflightComponentVersion[];
  requiredComponents?: string[];
  mergeLockCutover?: boolean;
  probe?: (pid: number, birthId?: string) => 'alive' | 'exited' | 'unknown';
}): ShutdownPreflightReport {
  const blockers: CutoverBlocker[] = [];
  const preservedMergeHandoffs: PreservedMergeHandoff[] = [];
  const preservedPausedReworks: PreservedPausedRework[] = [];
  const historicalTargetCommits = new Map<string, string>();
  const components = input.components || [];
  const required = input.requiredComponents || ['extension-host', 'standalone-mcp'];
  for (const name of required) {
    const matches = components.filter((entry) => entry.component === name);
    if (matches.length !== 1 || !matches[0].version) {
      blockers.push({ code: 'HOST_VERSION_UNVERIFIED', evidence: `${name} version is missing or ambiguous.` });
    } else if (matches[0].version !== input.expectedVersion) {
      blockers.push({ code: 'MIXED_HOST_VERSIONS', evidence: `${name}=${matches[0].version}, expected ${input.expectedVersion}${matches[0].source ? ` (${matches[0].source})` : ''}.` });
    }
  }
  for (const error of input.readErrors || []) blockers.push({ code: 'PREFLIGHT_READ_ERROR', evidence: error });
  for (const record of input.pendingCoordination || []) blockers.push({ code: 'LEGACY_COORDINATION_REMAINS', evidence: `${record} must be consumed or safely dispositioned by the old runtime before cutover.` });
  const probe = input.probe || probeProcessIdentity;
  const inspectIdentity = (pid: number | undefined, birthId: string | undefined, source: string, threadId?: string) => {
    if (!pid) return;
    if (!birthId) {
      blockers.push({ code: 'PROCESS_IDENTITY_UNVERIFIED', threadId, evidence: `${source} has PID ${pid} without birthId.` });
      return;
    }
    const state = probe(pid, birthId);
    if (state !== 'exited') blockers.push({ code: state === 'alive' ? 'PROCESS_STILL_ALIVE' : 'PROCESS_IDENTITY_UNVERIFIED', threadId,
      evidence: `${source} PID ${pid}/${birthId} is ${state}.` });
  };
  for (const owner of input.owners || []) {
    const scopedBlocker = scopedMergeBlocker(owner);
    if (scopedBlocker) {
      blockers.push(scopedBlocker);
      continue;
    }
    if (owner.source === 'native cleanup host lease without exact release receipt') {
      // A dead host and a missing tombstone cannot prove that its protected
      // Git subtree exited. Keep shutdown blocked until exact release proof
      // has replaced the active native lease record.
      blockers.push({ code: 'NATIVE_CLEANUP_LEASE_UNCONFIRMED', threadId: owner.threadId,
        evidence: `Native cleanup host lease is still marked active for ${owner.pid || 'unknown PID'}/${owner.birthId || 'missing birthId'}; host exit alone does not prove its protected Git cleanup subtree exited.` });
      continue;
    }
    inspectIdentity(owner.pid, owner.birthId, owner.source || 'execution owner', owner.threadId);
    inspectIdentity(owner.childPid, owner.childBirthId, `${owner.source || 'execution owner'} child`, owner.threadId);
    inspectIdentity(owner.helperPid, owner.helperBirthId, `${owner.source || 'merge lock'} helper`, owner.threadId);
    for (const pid of owner.helperChildPids || []) blockers.push({ code: 'MERGE_LOCK_CHILD_UNVERIFIED', threadId: owner.threadId,
      evidence: `${owner.source || 'merge lock'} helper channel retains child PID ${pid} without durable birthId/exit evidence.` });
    if (owner.source?.includes('merge') || owner.helperChannelPath) {
      if (!owner.helperPid || !owner.helperBirthId) blockers.push({ code: 'MERGE_HELPER_IDENTITY_UNVERIFIED', threadId: owner.threadId,
        evidence: `${owner.source || 'merge lock'} has no exact helper PID/birthId.` });
      else {
        const helperState = probe(owner.helperPid, owner.helperBirthId);
        const ack = owner.helperReleaseAck?.split(':');
        const exactAck = !!ack && Number(ack[0]) === owner.helperPid && ack[1] === owner.helperBirthId;
        const released = helperState === 'exited' && (process.platform !== 'win32' || exactAck);
        if (helperState !== 'exited' || !released) blockers.push({
          code: helperState === 'alive' ? 'MERGE_HELPER_STILL_ALIVE' : 'MERGE_HELPER_RELEASE_UNVERIFIED', threadId: owner.threadId,
          evidence: `${owner.source || 'merge lock'} helper PID ${owner.helperPid}/${owner.helperBirthId} is ${helperState}; exact release acknowledgement ${exactAck ? 'present' : 'missing or mismatched'}.`,
        });
      }
    }
  }
  for (const thread of input.tasks) {
    let preserved: PreservedMergeHandoff | undefined;
    let pausedRework: PreservedPausedRework | undefined;
    if (input.mergeLockCutover && input.storageDir &&
        !blockers.some((item) => item.threadId === thread.threadId) &&
        !input.pendingMergeTransactions?.some((item) => item.threadId === thread.threadId)) {
      try {
        preserved = inspectUnstartedMergeHandoff(thread, input.storageDir);
        pausedRework = inspectPausedRework(thread, input.storageDir, probe);
      } catch (error: any) {
        blockers.push({ code: thread.status === 'paused' ? 'PAUSED_REWORK_UNVERIFIED' : 'QUEUED_MERGE_HANDOFF_UNVERIFIED',
          threadId: thread.threadId, evidence: String(error?.message || error) });
      }
      if (preserved) preservedMergeHandoffs.push(preserved);
      if (pausedRework) preservedPausedReworks.push(pausedRework);
    }
    if (thread.status === 'paused' && !pausedRework) blockers.push({ code: 'PAUSED_TASK', threadId: thread.threadId, evidence: 'Task is paused and requires old-version resume or explicit disposition.' });
    if (thread.status === 'wait_decision') blockers.push({ code: 'WAITING_FOR_DECISION', threadId: thread.threadId, evidence: 'Task has a pending user decision.' });
    if (!preserved && !pausedRework && thread.status !== 'completed') blockers.push({ code: 'UNDELIVERED_TASK', threadId: thread.threadId, evidence: `Task status is ${thread.status}; delivery/terminal disposition is incomplete.` });
    if (thread.reviewWake && !thread.reviewWake.gaveUp) blockers.push({ code: 'PENDING_WAKE', threadId: thread.threadId,
      evidence: `Reviewer wake for round ${thread.reviewWake.round} is pending${thread.reviewWake.autoRetryAt ? ` until ${thread.reviewWake.autoRetryAt}` : ''}.` });
    if (!preserved && thread.worktree?.approvedCommit && !['merged', 'no_changes'].includes(thread.worktree.integration?.phase || '')) {
      blockers.push({ code: 'UNDELIVERED_APPROVAL', threadId: thread.threadId,
        evidence: `Approved commit ${thread.worktree.approvedCommit} is not recorded as merged or no_changes.` });
    }
    const deliveryProblem = thread.status === 'completed' ? historicalDeliveryProblem(thread, historicalTargetCommits, input.storageDir) : undefined;
    if (deliveryProblem) blockers.push({ code: 'UNDELIVERED_TASK', threadId: thread.threadId, evidence: deliveryProblem });
    if (!preserved && thread.execution?.next) blockers.push({ code: 'PENDING_HANDOFF', threadId: thread.threadId,
      evidence: `Durable ${thread.execution.next.phase} handoff from ${thread.execution.next.sourceRunId || 'unknown source run'} is unconsumed.` });
    const inFlight = (thread.rounds || []).filter((round) => round.status === 'running');
    for (const round of inFlight) blockers.push({ code: 'IN_FLIGHT_ROUND', threadId: thread.threadId,
      evidence: `Round ${round.round} (${round.type}) is still recorded running, regardless of thread terminal status.` });
    if (thread.decision && !thread.decision.answer) blockers.push({ code: 'PENDING_DECISION', threadId: thread.threadId,
      evidence: `Decision ${thread.decision.id} for ${thread.decision.phase} has no durable answer.` });
    if (!preserved && thread.execution?.queue) blockers.push({ code: 'PENDING_RETRY_OR_QUEUE', threadId: thread.threadId,
      evidence: `Execution is queued for ${thread.execution.queue.reason}${thread.execution.queue.notBefore ? ` until ${thread.execution.queue.notBefore}` : ''}.` });
    if (thread.reviewBootstrap && ['pending', 'launching'].includes(thread.reviewBootstrap.phase)) blockers.push({ code: 'PENDING_BOOTSTRAP', threadId: thread.threadId,
      evidence: `Reviewer bootstrap is ${thread.reviewBootstrap.phase}.` });
    const run = thread.execution?.run;
    if (run) {
      if (!run.owner?.pid || !run.owner.birthId) blockers.push({ code: 'PROCESS_IDENTITY_UNVERIFIED', threadId: thread.threadId,
        evidence: `Run ${run.id} has no complete controller PID/birthId.` });
      inspectIdentity(run.owner?.pid, run.owner?.birthId, 'run owner', thread.threadId);
      inspectIdentity(run.child?.pid, run.child?.birthId, 'run child', thread.threadId);
      inspectIdentity(run.mergeLockHelper?.pid, run.mergeLockHelper?.birthId, 'merge lock helper', thread.threadId);
      for (const tree of run.subtrees || []) {
        inspectIdentity(tree.root.pid, tree.root.birthId, 'captured subtree root', thread.threadId);
        for (const child of tree.descendants) inspectIdentity(child.pid, child.birthId, 'captured descendant', thread.threadId);
      }
      blockers.push({ code: 'RUN_RECORD_REMAINS', threadId: thread.threadId,
        evidence: `execution.version=${thread.execution?.version ?? 'unknown'} run ${run.id} remains recorded (${run.state}/${run.step}).` });
    }
    if (thread.cleanup) blockers.push({ code: 'CLEANUP_IN_PROGRESS', threadId: thread.threadId, evidence: `${thread.cleanup.action} cleanup token ${thread.cleanup.token} remains active.` });
    const worktree = thread.worktree as any;
    if (worktree?.integration?.stashCleanupPending || worktree?.integration?.stashRecoveryLockHeld || worktree?.integration?.recoveryRequired) {
      blockers.push({ code: 'GIT_RECOVERY_PENDING', threadId: thread.threadId,
        evidence: `Task worktree integration recovery remains pending (${worktree.integration.stashRecoveryLockHeld ? 'stash recovery lock held' : 'cleanup/recovery marker'}).` });
    }
    if (thread.execution && thread.execution.version !== 2 && thread.status !== 'completed') blockers.push({ code: 'LEGACY_TASK_NOT_DRAINED', threadId: thread.threadId,
      evidence: `execution.version=${thread.execution.version} is historical but task is not terminal.` });
  }
  const latestTombstones = new Map<string, any>();
  for (const item of input.tombstones || []) if (typeof item?.threadId === 'string') latestTombstones.set(item.threadId, item);
  for (const [threadId, tombstone] of latestTombstones) {
    const manifest = tombstone.cleanupManifest;
    if (!manifest || manifest.stage === 'complete' || tombstone.cleanupComplete) continue;
    const run = manifest.execution?.run;
    const proof = manifest.runExitProof;
    if (run && (!proof || proof.runId !== run.id || proof.operationId !== manifest.execution?.operationId || proof.generation !== manifest.execution?.generation)) {
      blockers.push({ code: 'DELETED_RUN_PROTECTED', threadId,
        evidence: `Deleted task retains run ${run.id} without matching process-tree and resource exit acknowledgement.` });
      inspectIdentity(run.owner?.pid, run.owner?.birthId, 'deleted run owner', threadId);
      inspectIdentity(run.child?.pid, run.child?.birthId, 'deleted run child', threadId);
      for (const tree of run.subtrees || []) {
        inspectIdentity(tree.root?.pid, tree.root?.birthId, 'deleted captured subtree root', threadId);
        for (const child of tree.descendants || []) inspectIdentity(child.pid, child.birthId, 'deleted captured descendant', threadId);
        if (tree.windowsJob) blockers.push({ code: 'DELETED_JOB_RECEIPT_RETAINED', threadId,
          evidence: `Deleted run ${run.id} retains Windows Job receipt ${tree.windowsJob.id}.` });
      }
      if (run.mergeLockHelper) inspectIdentity(run.mergeLockHelper.pid, run.mergeLockHelper.birthId, 'deleted merge helper', threadId);
    }
    if (manifest.retainResources) blockers.push({ code: 'DELETED_RESOURCES_RETAINED', threadId,
      evidence: `Deleted task resources remain retained under cleanup token ${manifest.token || tombstone.cleanupToken || 'unknown'}.` });
    blockers.push({ code: 'DELETED_CLEANUP_PENDING', threadId,
      evidence: `Deleted task cleanup token ${manifest.token || tombstone.cleanupToken || 'unknown'} is ${manifest.stage || 'pending'}.` });
  }
  const mergeTransactions = input.pendingMergeTransactions || [];
  for (const transaction of mergeTransactions) blockers.push({ code: 'GIT_RECOVERY_PENDING', threadId: transaction.threadId,
    evidence: `${transaction.path} is in phase ${transaction.phase || 'unknown'} and requires merge recovery.` });
  return {
    ready: blockers.length === 0, checkedAt: new Date().toISOString(), expectedVersion: input.expectedVersion, components, blockers,
    ...(input.mergeLockCutover ? { preservedMergeHandoffs, preservedPausedReworks } : {}),
  };
}

/**
 * Admission check run before any v2 scanner or dispatcher is enabled. The
 * operator-created inventory is immutable evidence from the cutover preflight;
 * it records the exact installed entrypoints and every previously observed
 * host process. Current v2 ledger runs are deliberately allowed through this
 * gate so the ordinary run recovery classifier can resume safely after a v2
 * restart.
 */
export function inspectV2RuntimeActivation(input: {
  storageDir: string;
  tasks: DelegationThread[];
  tombstones?: any[];
  owners?: PreflightOwnerRecord[];
  readErrors?: string[];
  pendingCoordination?: string[];
  pendingMergeTransactions?: Array<{ threadId?: string; path: string; phase?: string }>;
  components: RuntimeComponentExpectation[];
  probe?: (pid: number, birthId?: string) => 'alive' | 'exited' | 'unknown';
}): RuntimeActivationReport {
  const inventoryPath = path.join(input.storageDir, 'v2-runtime-components.json');
  const blockers: CutoverBlocker[] = [];
  const mergeBlockers: RuntimeActivationReport['mergeBlockers'] = [];
  const scopedMergeBlockers: RuntimeActivationReport['scopedMergeBlockers'] = [];
  const historicalTargetCommits = new Map<string, string>();
  const probe = input.probe || probeProcessIdentity;
  let inventory: any;
  try {
    const content = readText(inventoryPath);
    if (content === undefined) {
      blockers.push({ code: 'RUNTIME_COMPONENT_INVENTORY_UNVERIFIED',
        evidence: `Verified v2 runtime component inventory is missing at ${inventoryPath}. Complete the cutover preflight and supply the inventory to enable scheduling.` });
    } else {
      inventory = JSON.parse(content);
    }
  }
  catch (error: any) { blockers.push({ code: 'RUNTIME_COMPONENT_INVENTORY_UNVERIFIED', evidence: `${path.basename(inventoryPath)}: ${error?.message || error}` }); }
  if (!inventory || inventory.schemaVersion !== 1 || inventory.cutoverApproved !== true || !Array.isArray(inventory.components)) {
    if (!blockers.some((item) => item.code === 'RUNTIME_COMPONENT_INVENTORY_UNVERIFIED')) blockers.push({ code: 'RUNTIME_COMPONENT_INVENTORY_UNVERIFIED', evidence: 'Runtime inventory is missing, incomplete, or has no explicit cutover approval.' });
  }
  const canonical = (value: string): string | undefined => {
    try { const resolved = fs.realpathSync(value); return process.platform === 'win32' ? resolved.toLowerCase() : resolved; }
    catch { return undefined; }
  };
  const inventoryByName = new Map<string, any>();
  for (const entry of Array.isArray(inventory?.components) ? inventory.components : []) {
    if (!entry || typeof entry.component !== 'string' || inventoryByName.has(entry.component)) {
      blockers.push({ code: 'RUNTIME_COMPONENT_INVENTORY_UNVERIFIED', evidence: 'Runtime inventory contains an invalid or duplicate component entry.' });
      continue;
    }
    inventoryByName.set(entry.component, entry);
  }
  for (const expected of input.components) {
    const entry = inventoryByName.get(expected.component);
    if (!entry) {
      if (Array.isArray(inventory?.components)) {
        blockers.push({ code: 'RUNTIME_COMPONENT_UNVERIFIED', evidence: `${expected.component} inventory entry is missing.` });
      }
      continue;
    }
    const actualEntryPath = canonical(expected.path);
    const inventoryEntryPath = typeof entry.path === 'string' ? canonical(entry.path) : undefined;
    const actualRoot = canonical(expected.packageRoot);
    const inventoryRoot = typeof entry.packageRoot === 'string' ? canonical(entry.packageRoot) : undefined;
    let actualPackageVersion: string | undefined;
    try { actualPackageVersion = JSON.parse(fs.readFileSync(path.join(expected.packageRoot, 'package.json'), 'utf8')).version; }
    catch (error: any) { blockers.push({ code: 'RUNTIME_COMPONENT_UNVERIFIED', evidence: `${expected.component} package metadata cannot be read: ${error?.message || error}` }); }
    if (!actualEntryPath || !inventoryEntryPath || actualEntryPath !== inventoryEntryPath || !actualRoot || !inventoryRoot || actualRoot !== inventoryRoot) {
      blockers.push({ code: 'RUNTIME_COMPONENT_PATH_MISMATCH', evidence: `${expected.component} inventory path does not match the loaded entrypoint/package (${expected.path}).` });
    }
    if (entry.version !== expected.version || actualPackageVersion !== expected.version) {
      blockers.push({ code: 'RUNTIME_COMPONENT_VERSION_MISMATCH', evidence: `${expected.component} inventory=${String(entry.version)}, loaded=${expected.version}, package=${String(actualPackageVersion)}.` });
    }
    if (entry.completeProcessInventory !== true || !Array.isArray(entry.previousProcesses)) {
      blockers.push({ code: 'RUNTIME_PROCESS_INVENTORY_UNVERIFIED', evidence: `${expected.component} has no complete prior-process inventory.` });
    } else {
      for (const previous of entry.previousProcesses) {
        if (!Number.isSafeInteger(previous?.pid) || typeof previous?.birthId !== 'string' || !previous.birthId ||
            typeof previous?.version !== 'string' || typeof previous?.path !== 'string' || !path.isAbsolute(previous.path)) {
          blockers.push({ code: 'RUNTIME_PROCESS_IDENTITY_UNVERIFIED', evidence: `${expected.component} has an incomplete prior process record.` });
          continue;
        }
        const state = probe(previous.pid, previous.birthId);
        if (state !== 'exited') blockers.push({ code: state === 'alive' ? 'RUNTIME_OLD_PROCESS_ALIVE' : 'RUNTIME_PROCESS_IDENTITY_UNVERIFIED',
          evidence: `${expected.component} prior ${previous.version} process ${previous.pid}/${previous.birthId} at ${previous.path} is ${state}.` });
      }
    }
  }
  const expectedNames = new Set(input.components.map((item) => item.component));
  for (const name of inventoryByName.keys()) {
    if (!expectedNames.has(name)) blockers.push({ code: 'RUNTIME_COMPONENT_UNVERIFIED', evidence: `Runtime inventory contains unverified component ${name}.` });
  }
  for (const error of input.readErrors || []) blockers.push({ code: 'PREFLIGHT_READ_ERROR', evidence: error });
  const v2BootstrapPaths = new Set(input.tasks.filter((task) => task.execution?.version === 2 && task.artifactDir)
    .map((task) => path.resolve(task.artifactDir!, 'bootstrap', `${safeThreadName(task.threadId)}.json`)));
  const v2TasksById = new Map(input.tasks.filter((task) => task.execution?.version === 2).map((task) => [task.threadId, task]));
  const protectedV2OwnerSources = new Set<string>();
  for (const owner of input.owners || []) {
    const task = owner.threadId ? v2TasksById.get(owner.threadId) : [...v2TasksById.values()].find((candidate) => {
      const candidateRun = candidate.execution?.run;
      return !!candidateRun && candidateRun.owner.pid === owner.pid && candidateRun.owner.birthId === owner.birthId &&
        candidateRun.mergeLockHelper?.channelPath === owner.helperChannelPath;
    });
    if (owner.source === 'native cleanup host lease without exact release receipt') {
      // A dead cleanup host is not proof that its Git child subtree exited.
      // Keep both startup activation and shutdown blocked until the indexed
      // and immutable cleanup receipts agree on the exact completed lease.
      blockers.push({ code: 'NATIVE_CLEANUP_LEASE_UNCONFIRMED', threadId: owner.threadId,
        evidence: `Native cleanup host lease is still marked active for ${owner.pid || 'unknown PID'}/${owner.birthId || 'missing birthId'}; host exit alone does not prove its protected Git cleanup subtree exited.` });
      continue;
    }
    const run = task?.execution?.run;
    if (!run) continue;
    const identities = [run.owner, run.child, ...(run.subtrees || []).flatMap((tree) => [tree.root, ...tree.descendants])]
      .filter((item): item is NonNullable<typeof item> => !!item);
    const matches = (pid?: number, birthId?: string) => !pid || identities.some((identity) => identity.pid === pid &&
      !!birthId && identity.birthId === birthId);
    const source = owner.source || '';
    const leaseOwner = /^executions\//.test(source) && !!owner.pid && !!owner.birthId && matches(owner.pid, owner.birthId) &&
      (!owner.childPid || !!owner.childBirthId && matches(owner.childPid, owner.childBirthId));
    const helper = run.mergeLockHelper;
    const exactChannel = !!helper && !!owner.helperChannelPath &&
      path.resolve(owner.helperChannelPath) === path.resolve(helper.channelPath) &&
      (!owner.mergeToken || path.basename(owner.helperChannelPath).includes(`.${owner.mergeToken}`));
    const exactMergeOwner = (source === 'merge.lock.owner.json' || source.startsWith('merge-locks/')) && task?.status === 'merging' && task.execution?.phase === 'merge' &&
      ['starting', 'active', 'stopping'].includes(run.state) && owner.pid === run.owner.pid && owner.birthId === run.owner.birthId &&
      !!helper && owner.helperPid === helper.pid && owner.helperBirthId === helper.birthId &&
      owner.channelHelperPid === helper.pid && owner.channelHelperBirthId === helper.birthId && exactChannel &&
      (source === 'merge.lock.owner.json' || (owner.runIdentity?.threadId === task.threadId && owner.runIdentity?.runId === run.id &&
        owner.runIdentity?.operationId === task.execution?.operationId && owner.runIdentity?.generation === task.execution?.generation &&
        owner.runIdentity?.deliveryTarget?.ref === task.worktree?.deliveryTarget?.ref &&
        owner.runIdentity?.deliveryTarget?.repositoryPath === task.worktree?.deliveryTarget?.repositoryPath)) &&
      (!owner.childPid || matches(owner.childPid, owner.childBirthId)) &&
      (!owner.helperChildPids?.length || owner.helperChildPids.every((pid) => identities.some((identity) => identity.pid === pid)));
    if (leaseOwner || exactMergeOwner) protectedV2OwnerSources.add(source);
  }
  for (const coordination of input.pendingCoordination || []) {
    const absolute = path.resolve(input.storageDir, coordination);
    if (v2BootstrapPaths.has(absolute)) continue;
    const normalized = coordination.replace(/\\/g, '/');
    if (protectedV2OwnerSources.has(normalized)) continue;
    blockers.push({ code: 'LEGACY_COORDINATION_REMAINS', evidence: `${coordination} must be consumed or safely dispositioned before v2 activation.` });
  }
  const inspectRuntimeIdentity = (pid: number | undefined, birthId: string | undefined, label: string, threadId: string) => {
    if (!pid) return;
    const state = birthId ? probe(pid, birthId) : 'unknown';
    if (state !== 'exited') blockers.push({ code: state === 'alive' ? 'RUNTIME_OLD_PROCESS_ALIVE' : 'RUNTIME_PROCESS_IDENTITY_UNVERIFIED', threadId,
      evidence: `${label} PID ${pid}/${birthId || 'missing birthId'} is ${state}.` });
  };
  for (const owner of input.owners || []) {
    const source = owner.source || 'process owner';
    if (protectedV2OwnerSources.has(source)) continue;
    const scopedBlocker = scopedMergeBlocker(owner);
    if (scopedBlocker) {
      // The exact lock rechecks this evidence before shared writes. Startup
      // must also allow merges to validate before taking the repository lock.
      scopedMergeBlockers.push(scopedBlocker);
      continue;
    }
    // A confirmed receipt is a release journal; the former owner may still be running.
    if (owner.scopedRepositoryReceipt === 'confirmed') continue;
    if (owner.scopedRepositoryReceipt === 'unresolved') {
      blockers.push({ code: 'REPOSITORY_LOCK_DOMAIN_QUARANTINED', threadId: owner.threadId,
        evidence: `${source} has unresolved process-tree exit evidence without an exact lock path.` });
      continue;
    }
    if (source.startsWith(SCOPED_NATIVE_MERGE_OWNER)) {
      blockers.push({ code: 'NATIVE_MERGE_LEASE_UNCONFIRMED', threadId: owner.threadId,
        evidence: `${source} has no exact release receipt for its protected Job subtree.` });
      continue;
    }
    if (source === NATIVE_MERGE_OWNER) {
      // The protected Job needs a durable exit receipt even if the host PID is gone.
      mergeBlockers.push({ code: 'NATIVE_MERGE_LEASE_UNCONFIRMED', threadId: owner.threadId, record: NATIVE_MERGE_RECORD,
        evidence: 'Native merge host lease is still marked active for ' + (owner.pid || 'unknown PID') + '/' +
          (owner.birthId || 'missing birthId') + '; host exit alone does not prove its protected Job subtree exited.' });
      continue;
    }
    const task = owner.threadId ? v2TasksById.get(owner.threadId) : undefined;
    // Only canonical registrations attributable to a known v2 merge can be scoped.
    const mergeRegistration = task?.reviewFlow === 'dedicated' && task.execution?.phase === 'merge' &&
      source === 'executions/' + safeThreadName(task.threadId) + '.json' &&
      (owner.agent === 'merge-git' || owner.agent === 'merge-validation');
    const check = (pid: number | undefined, birthId: string | undefined, label: string) => {
      if (!pid) return;
      const state = birthId ? probe(pid, birthId) : 'unknown';
      if (state === 'exited') return;
      const blocker = { code: state === 'alive' ? 'RUNTIME_OLD_PROCESS_ALIVE' : 'RUNTIME_PROCESS_IDENTITY_UNVERIFIED',
        threadId: owner.threadId, evidence: source + ' ' + label + ' PID ' + pid + '/' + (birthId || 'missing birthId') + ' is ' + state + '.' };
      if (mergeRegistration) mergeBlockers.push({ ...blocker, record: source });
      else blockers.push(blocker);
    };
    check(owner.pid, owner.birthId, 'owner');
    check(owner.childPid, owner.childBirthId, 'child');
    check(owner.helperPid, owner.helperBirthId, 'merge helper');
    for (const pid of owner.helperChildPids || []) blockers.push({ code: 'MERGE_LOCK_CHILD_UNVERIFIED', threadId: owner.threadId,
      evidence: `${source} retains child PID ${pid} without durable birthId/exit evidence.` });
    if (source.includes('merge') && owner.helperPid && owner.helperBirthId) {
      const state = probe(owner.helperPid, owner.helperBirthId);
      const ack = owner.helperReleaseAck?.split(':');
      const exactAck = !!ack && Number(ack[0]) === owner.helperPid && ack[1] === owner.helperBirthId;
      if (state !== 'exited' || (process.platform === 'win32' && !exactAck)) blockers.push({
        code: state === 'alive' ? 'MERGE_HELPER_STILL_ALIVE' : 'MERGE_HELPER_RELEASE_UNVERIFIED', threadId: owner.threadId,
        evidence: `${source} helper release is not confirmed (identity=${state}, exact ACK=${exactAck}).`,
      });
    }
  }
  for (const task of input.tasks) {
    if (task.execution?.version === 2) continue;
    const run = task.execution?.run;
    if (run) {
      if (!run.owner?.pid || !run.owner.birthId) blockers.push({ code: 'RUNTIME_PROCESS_IDENTITY_UNVERIFIED', threadId: task.threadId,
        evidence: `Historical run ${run.id} has no complete controller PID/birthId.` });
      inspectRuntimeIdentity(run.owner?.pid, run.owner?.birthId, 'Historical run owner', task.threadId);
      inspectRuntimeIdentity(run.child?.pid, run.child?.birthId, 'Historical run child', task.threadId);
      inspectRuntimeIdentity(run.mergeLockHelper?.pid, run.mergeLockHelper?.birthId, 'Historical merge helper', task.threadId);
      for (const tree of run.subtrees || []) {
        inspectRuntimeIdentity(tree.root.pid, tree.root.birthId, 'Historical subtree root', task.threadId);
        for (const child of tree.descendants) inspectRuntimeIdentity(child.pid, child.birthId, 'Historical descendant', task.threadId);
      }
      blockers.push({ code: 'RUN_RECORD_REMAINS', threadId: task.threadId,
        evidence: `Historical execution.version=${task.execution?.version ?? 'unknown'} run ${run.id} remains recorded (${run.state}/${run.step}).` });
    }
    if (task.execution?.next) blockers.push({ code: 'PENDING_HANDOFF', threadId: task.threadId,
      evidence: `Historical ${task.execution.next.phase} handoff from ${task.execution.next.sourceRunId || 'unknown source run'} remains unconsumed.` });
    if (task.cleanup) blockers.push({ code: 'CLEANUP_IN_PROGRESS', threadId: task.threadId,
      evidence: `Historical ${task.cleanup.action} cleanup token ${task.cleanup.token} remains active.` });
    const deliveryProblem = historicalDeliveryProblem(task, historicalTargetCommits, input.storageDir);
    if (task.status !== 'completed' || (task.rounds || []).some((round) => round.status === 'running') ||
        (task.decision && !task.decision.answer) || (task.execution?.queue) ||
        (task.reviewWake && !task.reviewWake.gaveUp) ||
        (task.reviewBootstrap && ['pending', 'launching'].includes(task.reviewBootstrap.phase)) || deliveryProblem || task.failure?.stage === 'merge') {
      blockers.push({ code: 'HISTORICAL_TASK_NOT_DRAINED', threadId: task.threadId,
        evidence: `Historical task retains active status, undelivered Git work, or in-flight decision, retry, wake, bootstrap, or round state (${task.status})${deliveryProblem ? `: ${deliveryProblem}` : '.'}` });
    }
  }
  const v2TaskIds = new Set(input.tasks.filter((task) => task.execution?.version === 2).map((task) => task.threadId));
  for (const transaction of input.pendingMergeTransactions || []) {
    if (transaction.threadId && v2TaskIds.has(transaction.threadId)) continue;
    blockers.push({ code: 'GIT_RECOVERY_PENDING', threadId: transaction.threadId,
      evidence: `${transaction.path} is in phase ${transaction.phase || 'unknown'} and requires legacy recovery.` });
  }
  const latestDeleted = new Map<string, any>();
  for (const tombstone of input.tombstones || []) if (typeof tombstone?.threadId === 'string') latestDeleted.set(tombstone.threadId, tombstone);
  for (const [threadId, tombstone] of latestDeleted) {
    const manifest = tombstone.cleanupManifest;
    if (!manifest || manifest.stage === 'complete' || tombstone.cleanupComplete) continue;
    const run = manifest.execution?.run;
    const proof = manifest.runExitProof;
    const runExitConfirmed = !!run?.id && !!proof && !!manifest.execution.operationId &&
      Number.isSafeInteger(manifest.execution.generation) && proof.runId === run.id &&
      proof.operationId === manifest.execution.operationId && proof.generation === manifest.execution.generation;
    const integration = manifest.thread?.worktree?.integration;
    // The tombstone keeps task-local assets protected while unrelated v2 runs recover.
    if (manifest.execution?.version === 2 && manifest.stage === 'pending' &&
        manifest.thread?.threadId === threadId && typeof manifest.token === 'string' &&
        !!manifest.token && manifest.token === tombstone.cleanupToken &&
        !manifest.legacyStopPending && !manifest.previousCleanup && (!run || runExitConfirmed) &&
        !integration?.stashRecoveryPending && !integration?.stashRecoveryLockHeld &&
        !integration?.stashCleanupPending && !integration?.recoveryRequired) continue;

    if (run && !runExitConfirmed) {
      blockers.push({ code: 'DELETED_RUN_PROTECTED', threadId,
        evidence: `Deleted task run ${run.id} has no matching process-tree/Job exit acknowledgement.` });
      inspectRuntimeIdentity(run.owner?.pid, run.owner?.birthId, 'Deleted run owner', threadId);
      inspectRuntimeIdentity(run.child?.pid, run.child?.birthId, 'Deleted run child', threadId);
      for (const tree of run.subtrees || []) {
        inspectRuntimeIdentity(tree.root?.pid, tree.root?.birthId, 'Deleted subtree root', threadId);
        for (const child of tree.descendants || []) inspectRuntimeIdentity(child.pid, child.birthId, 'Deleted subtree descendant', threadId);
        if (tree.windowsJob) blockers.push({ code: 'DELETED_JOB_RECEIPT_RETAINED', threadId,
          evidence: `Deleted task retains Windows Job receipt ${tree.windowsJob.id}.` });
      }
      if (run.mergeLockHelper) inspectRuntimeIdentity(run.mergeLockHelper.pid, run.mergeLockHelper.birthId, 'Deleted merge helper', threadId);
    }
    if (manifest.retainResources) blockers.push({ code: 'DELETED_RESOURCES_RETAINED', threadId,
      evidence: `Deleted task resources remain protected by token ${manifest.token || tombstone.cleanupToken || 'unknown'}.` });
    blockers.push({ code: 'DELETED_CLEANUP_PENDING', threadId,
      evidence: `Deleted task cleanup is ${manifest.stage || 'pending'} under token ${manifest.token || tombstone.cleanupToken || 'unknown'}.` });
  }
  return { ready: blockers.length === 0, checkedAt: new Date().toISOString(), inventoryPath, blockers, mergeBlockers, scopedMergeBlockers, components: input.components };
}

/** Recheck the evidence seen at startup before a merge or a start on its owning task. */
export function createMergeRecoveryCheck(
  storageDir: string,
  blockers: RuntimeActivationReport['mergeBlockers'],
): (threadId: string, phase: ExecutionPhase) => boolean {
  const records = new Map(blockers.map(item => [item.record, item.threadId]));
  const exitUnconfirmed = (pid?: number, birthId?: string) => !!pid && (!birthId || probeProcessIdentity(pid, birthId) !== 'exited');
  return (threadId, phase) => {
    for (const [record, ownerThreadId] of records) {
      if (phase !== 'merge' && ownerThreadId !== threadId) continue;
      try {
        if (record === NATIVE_MERGE_RECORD) {
          const current = readNativeMergeRecord(storageDir);
          if (!current || (current.state === 'active' && (phase === 'merge' || current.owner.threadId === threadId))) return true;
        } else {
          const owner = readExecutionOwner(storageDir, record);
          if (owner && (owner.threadId !== ownerThreadId || !owner.pid || exitUnconfirmed(owner.pid, owner.birthId) ||
              exitUnconfirmed(owner.childPid, owner.childBirthId))) return true;
        }
      } catch {
        // Unreadable evidence cannot establish that recovery has finished.
        return true;
      }
    }
    return false;
  };
}
