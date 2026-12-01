import { test, type TestContext } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { spawn, spawnSync } from 'child_process';
import { createRequire } from 'module';
import { resolveGitRepository, createTaskWorktree, commitTaskChanges, gitOutput } from '../bridge/git-worktree';
import { buildPosixLockHelperCommand, MergeCoordinator, MeshFileLock, type MergeResult } from '../bridge/merge-coordinator';
import { TaskRoleLock } from '../bridge/task-role-lock';
import { TaskStore } from '../bridge/task-store';
import { DelegationThread } from '../bridge/types';
import { TaskControlService } from '../bridge/task-control';
import { MeshLockAcquisitionError, type MeshLockHelperEvidence } from '../bridge/mesh-file-lock';
import { windowsMeshMutexName } from '../bridge/windows-process-helper';
import { AgentDetector } from '../bridge/agent-detector';
import { AutonomousRunner } from '../bridge/autonomous-runner';
import { CallbackManager } from '../bridge/callback-manager';
import { TaskExecutionRegistry } from '../bridge/task-execution-registry';
import { ReworkController } from '../bridge/rework-controller';
import { getProcessBirthId, probeProcessIdentity } from '../bridge/platform';
import { bindWindowsMergeJob, openWindowsMergeJob, spawnWindowsMergeJob } from '../bridge/windows-job';
import { requestWindowsMergeHost, windowsMergeHostStartupCount } from '../bridge/windows-merge-host';
import { gitExe, git, initRepo, thread, waitFor, waitForExit, waitForProcessExit, waitForValidationStart } from './git-worktree-fixture';

function trackValidationMerges(
  t: TestContext, root: string, signals: string, store: TaskStore, control: TaskControlService,
) {
  const active = new Map<string, Promise<MergeResult>>();
  t.after(async () => {
    let timeout: NodeJS.Timeout | undefined;
    try {
      const outstanding = [...active];
      for (const [threadId] of outstanding) {
        const status = store.getTask(threadId)?.status;
        try {
          if (status === 'queued' || status === 'merging') control.pauseTask(threadId, 'Validation fixture teardown', 'test');
        } finally {
          fs.writeFileSync(path.join(signals, `${threadId}.release`), 'release');
        }
      }
      if (outstanding.length) {
        await Promise.race([
          Promise.allSettled(outstanding.map(([, merge]) => merge)),
          new Promise<never>((_, reject) => {
            timeout = setTimeout(() => reject(new Error(`Merge cleanup timed out; fixture retained at ${root}`)), 60_000);
          }),
        ]);
      }
    } finally {
      clearTimeout(timeout);
      store.dispose();
      delete process.env.MESH_VALIDATION_SIGNAL_DIR;
      delete process.env.MESH_VALIDATION_HOLD_THREAD;
    }
    await fs.promises.rm(root, { recursive: true, force: true, maxRetries: 10, retryDelay: 100 });
  });
  return (threadId: string, merge: Promise<MergeResult>) => {
    active.set(threadId, merge);
    const done = () => { active.delete(threadId); };
    void merge.then(done, done);
    return merge;
  };
}

async function waitForProcessState(pid: number, expected: 'alive' | 'exited', timeoutMs = 5000): Promise<boolean> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const birthId = getProcessBirthId(pid);
    const state = birthId ? probeProcessIdentity(pid, birthId) : 'exited';
    if (state === expected) return true;
    await new Promise(resolve => setTimeout(resolve, 25));
  }
  return false;
}

test('unpublished child command files survive helper scans without losing child protection', { skip: process.platform === 'win32' }, async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-lock-unpublished-'));
  const lockPath = path.join(root, 'merge.lock');
  const lock = new MeshFileLock(lockPath);
  const contender = new MeshFileLock(lockPath);
  const child = spawn(process.execPath, ['-e', 'setInterval(() => {}, 1000)'], { stdio: 'ignore', windowsHide: true });
  let helperPid: number | undefined;
  t.after(async () => {
    child.kill('SIGKILL');
    await waitForExit(child);
    lock.dispose(); contender.dispose();
    if (helperPid) await waitForProcessExit(helperPid);
    fs.rmSync(root, { recursive: true, force: true, maxRetries: 10, retryDelay: 100 });
  });
  const release = await lock.acquire();
  assert.ok(release);
  const lease = (lock as any).activeLease;
  helperPid = lease.helperPid ?? lease.helper.pid;
  const childTemp = `${lease.channelPath}.command.child.${child.pid}.unpublished.tmp`;
  const exitTemp = `${lease.channelPath}.command.exit.${child.pid}.unpublished.tmp`;
  fs.writeFileSync(childTemp, 'CHILD');
  fs.writeFileSync(exitTemp, 'EXIT');
  const birthId = (await lock.attachChildPid(child.pid)) || '';
  if (process.platform === 'win32') {
    assert.match(birthId || '', /^\d+$/);
    assert.equal(birthId, getProcessBirthId(child.pid!));
    assert.equal(await lock.attachChildPid(child.pid, undefined, birthId), birthId, 'the same lease reuses its exact verified child ACK');
  }
  await new Promise((resolve) => setTimeout(resolve, 100));
  assert.ok(fs.existsSync(childTemp), 'a writer must retain its temporary file until atomic publication');
  assert.ok(fs.existsSync(exitTemp), 'an unpublished exit command must be ignored');
  release();
  const early = await contender.acquire(undefined, undefined, 10_000, true);
  assert.equal(early, undefined, 'the live registered child must still protect the lock');
  child.kill('SIGKILL');
  await waitForExit(child);
  const afterExit = await contender.acquire(undefined, undefined, 5000);
  assert.ok(afterExit, 'the lock becomes available after the registered child exits');
  afterExit();
});

test('Windows native merge mutex serializes Git cleanup and validates cleanup release identity', { skip: process.platform !== 'win32' }, async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-native-cleanup-lock-'));
  const lockPath = path.join(root, 'merge.lock');
  const mergeLock = new MeshFileLock(lockPath);
  const cleanupLock = new MeshFileLock(lockPath);
  const identity = { threadId: 'cleanup-mutex-task', runId: 'cleanup-mutex-run', operationId: 'cleanup-mutex-op', generation: 1,
    deliveryTarget: { branch: 'mesh-cleanup-mutex', ref: 'refs/heads/mesh-cleanup-mutex', repositoryPath: root, checkoutPath: root, baseCommit: 'c'.repeat(40) } };
  const cleanupIdentity = { threadId: identity.threadId, cleanupToken: 'tombstone-cleanup-token', ownerPid: process.pid,
    ownerBirthId: getProcessBirthId(process.pid)!, storageDir: root, tombstonePath: path.join(root, 'deleted_tasks.log') };
  const tombstone = (cleanupToken = cleanupIdentity.cleanupToken, ownerBirthId = cleanupIdentity.ownerBirthId) => JSON.stringify({
    threadId: identity.threadId, cleanupToken, cleanupManifest: { token: cleanupToken, stage: 'pending', retainResources: true,
      thread: { threadId: identity.threadId, worktree: { path: path.join(root, 'worktree'), taskBranch: `mesh/task/${identity.threadId}` } },
      owner: { pid: process.pid, birthId: ownerBirthId } },
  });
  fs.writeFileSync(cleanupIdentity.tombstonePath, tombstone());
  t.after(() => { mergeLock.dispose(); cleanupLock.dispose(); fs.rmSync(root, { recursive: true, force: true, maxRetries: 10, retryDelay: 100 }); });
  fs.unlinkSync(cleanupIdentity.tombstonePath);
  await assert.rejects(cleanupLock.acquireWindowsCleanupLock(cleanupIdentity), /unconfirmed|cleanup/i, 'missing tombstones are rejected');
  fs.writeFileSync(cleanupIdentity.tombstonePath, '{damaged-json\n');
  await assert.rejects(cleanupLock.acquireWindowsCleanupLock(cleanupIdentity), /unconfirmed|cleanup/i, 'a damaged tombstone cannot authorize cleanup');
  fs.writeFileSync(cleanupIdentity.tombstonePath, tombstone('different-token'));
  await assert.rejects(cleanupLock.acquireWindowsCleanupLock(cleanupIdentity), /unconfirmed|cleanup/i, 'unregistered cleanup tokens are rejected');
  fs.writeFileSync(cleanupIdentity.tombstonePath, tombstone());
  await assert.rejects(cleanupLock.acquireWindowsCleanupLock({ ...cleanupIdentity, ownerBirthId: '1' }), /unconfirmed|cleanup/i,
    'a mismatched owner birth id cannot claim the current cleaner process');
  fs.writeFileSync(cleanupIdentity.tombstonePath, tombstone());
  const releaseMerge = await mergeLock.acquire(undefined, undefined, 5_000, true, true, identity);
  assert.ok(releaseMerge);
  assert.equal(await cleanupLock.acquireWindowsCleanupLock(cleanupIdentity), undefined, 'cleanup waits while native merge owns the shared mutex');
  assert.equal(await mergeLock.releaseAndConfirm(releaseMerge), true);
  const mergeIndexPath = `${lockPath}.native-host.json`;
  const oldMergeIndex = JSON.parse(fs.readFileSync(mergeIndexPath, 'utf8'));
  const oldMergeReceiptPath = oldMergeIndex.receiptPath as string;
  const oldMergeReceipt = JSON.parse(fs.readFileSync(oldMergeReceiptPath, 'utf8'));
  const legacyMergeReceipt = (receipt: any) => {
    const releaseProof = { ...receipt.releaseProof };
    delete releaseProof.launchers; // deployed v2 merge hosts put launchers only on the top-level receipt
    return { ...receipt, releaseProof };
  };
  const oldIndexBytes = JSON.stringify(legacyMergeReceipt(oldMergeIndex));
  const oldReceiptBytes = JSON.stringify(legacyMergeReceipt(oldMergeReceipt));
  fs.writeFileSync(mergeIndexPath, oldIndexBytes);
  fs.writeFileSync(oldMergeReceiptPath, oldReceiptBytes);
  const releaseCleanup = await cleanupLock.acquireWindowsCleanupLock(cleanupIdentity);
  assert.ok(releaseCleanup, 'cleanup accepts the exact deployed v2 merge receipt with top-level finished launcher evidence');
  assert.equal(fs.readFileSync(oldMergeReceiptPath, 'utf8'), oldReceiptBytes, 'successor admission never rewrites the deployed receipt');
  const lease = JSON.parse(fs.readFileSync(lockPath + '.native-host.json', 'utf8'));
  const wrong = await requestWindowsMergeHost('cleanup-release', lease.mutexName, lease.token, 2_000, lease.receiptPath,
    { ...cleanupIdentity, cleanupToken: 'wrong-tombstone-token' }, undefined, lockPath + '.native-host.json', { pid: lease.hostPid, birthId: lease.hostBirthId });
  assert.equal(wrong.status, 'error', 'a correct lease token cannot release a mismatched cleanup identity');
  assert.equal(await mergeLock.acquire(undefined, undefined, 5_000, true, true, identity), undefined, 'mismatched release leaves the global mutex held');
  await cleanupLock.runWindowsCleanupChild(cleanupIdentity, process.execPath, ['-e', 'process.exit(0)'], root, path.join(root, 'launchers'));
  await releaseCleanup();
  const receiptPath = lease.receiptPath as string;
  const immutableRelease = JSON.parse(fs.readFileSync(receiptPath, 'utf8'));
  const unfinishedProof = { ...immutableRelease, releaseProof: { ...immutableRelease.releaseProof,
    launchers: immutableRelease.releaseProof.launchers.map((launcher: any) => ({ ...launcher, state: 'active' })) } };
  fs.writeFileSync(receiptPath, JSON.stringify(unfinishedProof));
  const tamperedProbe = await requestWindowsMergeHost('acquire', lease.mutexName, 'tampered-cleanup-merge-probe', 5_000,
    path.join(`${lockPath}.native-receipts`, 'tampered-cleanup-merge-probe.json'), identity, undefined, `${lockPath}.native-host.json`);
  assert.equal(tamperedProbe.status, 'unconfirmed', `native merge successor result: ${JSON.stringify(tamperedProbe)}`);
  await assert.rejects(mergeLock.acquire(undefined, undefined, 5_000, true, true, identity), /unconfirmed|receipt/i,
    'a merge successor rejects a release proof with an unfinished cleanup launcher');
  await assert.rejects(cleanupLock.acquireWindowsCleanupLock(cleanupIdentity), /unconfirmed|receipt/i,
    'a cleanup successor rejects the same unfinished launcher proof');
  fs.writeFileSync(receiptPath, JSON.stringify(immutableRelease));
  const mismatchedJob = { ...immutableRelease, jobName: `${immutableRelease.jobName}_tampered`,
    releaseProof: { ...immutableRelease.releaseProof, jobName: `${immutableRelease.jobName}_tampered` } };
  fs.writeFileSync(receiptPath, JSON.stringify(mismatchedJob));
  await assert.rejects(mergeLock.acquire(undefined, undefined, 5_000, true, true, identity), /unconfirmed|receipt/i,
    'a merge successor rejects an independent cleanup receipt whose Job differs from the unchanged index');
  await assert.rejects(cleanupLock.acquireWindowsCleanupLock(cleanupIdentity), /unconfirmed|receipt/i,
    'a cleanup successor rejects the same mismatched Job evidence');
  fs.writeFileSync(receiptPath, JSON.stringify(immutableRelease));
  const retryCleanup = await cleanupLock.acquireWindowsCleanupLock(cleanupIdentity);
  assert.ok(retryCleanup, 'exact durable cleanup evidence can retry after a completed release');
  await retryCleanup();
  const retry = await mergeLock.acquire(undefined, undefined, 5_000, true, true, identity);
  assert.ok(retry, 'a complete cleanup release receipt permits a later merge retry');
  assert.equal(await mergeLock.releaseAndConfirm(retry), true);

  const legacyMergeLock = new MeshFileLock(path.join(root, 'legacy-merge.lock'));
  const legacyIdentity = { ...identity, threadId: 'legacy-merge-receipt-task', runId: 'legacy-merge-receipt-run',
    operationId: 'legacy-merge-receipt-op' };
  const firstLegacyAcquire = await legacyMergeLock.acquire(undefined, undefined, 5_000, true, true, legacyIdentity);
  assert.ok(firstLegacyAcquire);
  assert.equal(await legacyMergeLock.releaseAndConfirm(firstLegacyAcquire), true);
  const legacyIndexPath = `${legacyMergeLock.lockPath}.native-host.json`;
  const deployedIndex = JSON.parse(fs.readFileSync(legacyIndexPath, 'utf8'));
  const deployedPath = deployedIndex.receiptPath as string;
  const deployedReceipt = JSON.parse(fs.readFileSync(deployedPath, 'utf8'));
  for (const record of [deployedIndex, deployedReceipt]) delete record.releaseProof.launchers;
  const deployedBytes = JSON.stringify(deployedReceipt);
  fs.writeFileSync(legacyIndexPath, JSON.stringify(deployedIndex));
  fs.writeFileSync(deployedPath, deployedBytes);
  const upgradedMergeRetry = await legacyMergeLock.acquire(undefined, undefined, 5_000, true, true, legacyIdentity);
  assert.ok(upgradedMergeRetry, 'the native merge successor accepts the exact legacy v2 receipt format');
  assert.equal(await legacyMergeLock.releaseAndConfirm(upgradedMergeRetry), true);
  assert.equal(fs.readFileSync(deployedPath, 'utf8'), deployedBytes, 'legacy receipt is read without migration or rewrite');
  legacyMergeLock.dispose();
});

test('Windows cleanup lease retains the shared mutex until a root-exited Git subtree is empty', { skip: process.platform !== 'win32' }, async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-cleanup-job-tree-'));
  const lockPath = path.join(root, 'merge.lock');
  const cleaner = new MeshFileLock(lockPath); const merge = new MeshFileLock(lockPath); const otherCleaner = new MeshFileLock(lockPath);
  const threadId = 'cleanup-job-tree'; const cleanupToken = 'cleanup-job-tree-token';
  const identity = { threadId, cleanupToken, ownerPid: process.pid, ownerBirthId: getProcessBirthId(process.pid)!, storageDir: root, tombstonePath: path.join(root, 'deleted_tasks.log') };
  fs.writeFileSync(identity.tombstonePath, JSON.stringify({ threadId, cleanupToken, cleanupManifest: { token: cleanupToken,
    stage: 'pending', retainResources: true, thread: { threadId, worktree: { path: path.join(root, 'worktree'), taskBranch: `mesh/task/${threadId}` } } } }));
  t.after(() => { cleaner.dispose(); merge.dispose(); otherCleaner.dispose(); fs.rmSync(root, { recursive: true, force: true, maxRetries: 10, retryDelay: 100 }); });
  const release = await cleaner.acquireWindowsCleanupLock(identity); assert.ok(release);
  const retainedAsset = path.join(root, 'worktree', 'tracked.txt'); fs.mkdirSync(path.dirname(retainedAsset)); fs.writeFileSync(retainedAsset, 'retain until exact Job exit');
  const marker = path.join(root, 'grandchild.json');
  const gitStatus = `require('child_process').execFileSync(${JSON.stringify(gitExe)}, ['-C', ${JSON.stringify(root)}, 'status', '--porcelain'], {stdio:'ignore'});`;
  const source = `const fs=require('fs'),cp=require('child_process');${gitStatus}const c=cp.spawn(process.execPath,['-e',"setInterval(()=>{},1000)"],{stdio:'ignore',detached:true});c.unref();fs.writeFileSync(${JSON.stringify(marker)},JSON.stringify({root:process.pid,child:c.pid}));process.exitCode=7;setImmediate(()=>process.exit(7));`;
  initRepo(root);
  await assert.rejects(cleaner.runWindowsCleanupChild(identity, process.execPath, ['-e', source], root, path.join(root, 'launchers')), /exited 7/);
  const pids = JSON.parse(fs.readFileSync(marker, 'utf8')) as { root: number; child: number };
  assert.equal(await waitForProcessState(pids.root, 'exited'), true, 'the cleanup root has exited while its child remains in the Job');
  assert.equal(await waitForProcessState(pids.child, 'alive'), true, 'grandchild is still alive');
  const earlyRelease = await requestWindowsMergeHost('cleanup-release', windowsMeshMutexName(lockPath),
    JSON.parse(fs.readFileSync(`${lockPath}.native-host.json`, 'utf8')).token, 2_000,
    JSON.parse(fs.readFileSync(`${lockPath}.native-host.json`, 'utf8')).receiptPath, identity, undefined,
    `${lockPath}.native-host.json`, { pid: JSON.parse(fs.readFileSync(`${lockPath}.native-host.json`, 'utf8')).hostPid,
      birthId: JSON.parse(fs.readFileSync(`${lockPath}.native-host.json`, 'utf8')).hostBirthId });
  assert.equal(earlyRelease.status, 'unconfirmed', 'active descendants prevent a released receipt');
  assert.equal(fs.existsSync(retainedAsset), true, 'unconfirmed cleanup exit evidence leaves Git assets untouched');
  const mergeRun = { threadId, runId: 'cleanup-job-merge-run', operationId: 'cleanup-job-merge-op', generation: 1,
    deliveryTarget: { branch: 'mesh-cleanup-job', ref: 'refs/heads/mesh-cleanup-job', repositoryPath: root, checkoutPath: root, baseCommit: 'd'.repeat(40) } };
  assert.equal(await merge.acquire(undefined, undefined, 1_000, true, true, mergeRun), undefined, 'merge remains blocked during cleanup subtree lifetime');
  assert.equal(await otherCleaner.acquireWindowsCleanupLock(identity), undefined, 'a second cleanup remains blocked');
  const killedChild = spawnSync('taskkill', ['/PID', String(pids.child), '/F'], { windowsHide: true, encoding: 'utf8' });
  assert.equal(killedChild.status, 0, killedChild.stderr || killedChild.stdout);
  assert.equal(await waitForProcessState(pids.child, 'exited'), true);
  await release();
  const mergeRetry = await merge.acquire(undefined, undefined, 5_000, true, true, mergeRun);
  assert.ok(mergeRetry, 'merge admission resumes only after exact Job subtree exit and release');
  assert.equal(await merge.releaseAndConfirm(mergeRetry), true);
  const cleanupRetry = await cleaner.acquireWindowsCleanupLock(identity);
  assert.ok(cleanupRetry, 'another cleanup can retry after the completed release'); await cleanupRetry();
});

test('Windows cleanup host loss kills its Job subtree but leaves receipt unresolved and assets retryable', { skip: process.platform !== 'win32' }, async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-cleanup-host-loss-'));
  const lockPath = path.join(root, 'merge.lock'); const lock = new MeshFileLock(lockPath); const contender = new MeshFileLock(lockPath);
  const threadId = 'cleanup-host-loss'; const cleanupToken = 'cleanup-host-loss-token'; const asset = path.join(root, 'task-worktree-kept');
  const identity = { threadId, cleanupToken, ownerPid: process.pid, ownerBirthId: getProcessBirthId(process.pid)!, storageDir: root, tombstonePath: path.join(root, 'deleted_tasks.log') };
  fs.writeFileSync(asset, 'retain until cleanup is retried');
  fs.writeFileSync(identity.tombstonePath, JSON.stringify({ threadId, cleanupToken, cleanupManifest: { token: cleanupToken, stage: 'pending', retainResources: true,
    thread: { threadId, worktree: { path: asset, taskBranch: `mesh/task/${threadId}` } } } }));
  const release = await lock.acquireWindowsCleanupLock(identity); assert.ok(release);
  const lease = JSON.parse(fs.readFileSync(`${lockPath}.native-host.json`, 'utf8'));
  const marker = path.join(root, 'child-pid');
  const launcher = await spawnWindowsMergeJob(process.execPath, ['-e', `require('fs').writeFileSync(${JSON.stringify(marker)},String(process.pid));setInterval(()=>{},1000)`],
    { stdio: 'ignore' }, path.join(root, 'launchers'), getProcessBirthId(process.pid!) || '', {
      mutexName: lease.mutexName, token: lease.token, statePath: lease.receiptPath, jobName: lease.jobName, hostPid: lease.hostPid,
      hostBirthId: lease.hostBirthId, identity: identity as any,
    } as any);
  await bindWindowsMergeJob(launcher, { mutexName: lease.mutexName, token: lease.token, statePath: lease.receiptPath,
    jobName: lease.jobName, hostPid: lease.hostPid, hostBirthId: lease.hostBirthId, identity: identity as any } as any);
  openWindowsMergeJob(launcher);
  await waitFor(marker);
  t.after(async () => {
    try { spawnSync('taskkill', ['/PID', String(lease.hostPid), '/F'], { windowsHide: true, stdio: 'ignore' }); } catch {}
    try { launcher.kill(); } catch {}
    lock.dispose(); contender.dispose(); await fs.promises.rm(root, { recursive: true, force: true, maxRetries: 10, retryDelay: 100 });
  });
  const childPid = Number(fs.readFileSync(marker, 'utf8'));
  const stopped = spawnSync('taskkill', ['/PID', String(lease.hostPid), '/F'], { windowsHide: true, encoding: 'utf8' });
  assert.equal(stopped.status, 0, stopped.stderr || stopped.stdout);
  await waitForProcessExit(lease.hostPid); await waitForExit(launcher);
  assert.equal(await waitForProcessState(childPid, 'exited'), true, 'host Job close terminates the protected cleaner tree');
  assert.equal(fs.existsSync(asset), true, 'host loss does not delete task Git assets');
  const state = JSON.parse(fs.readFileSync(`${lockPath}.native-host.json`, 'utf8'));
  assert.equal(state.state, 'active', 'host loss cannot manufacture a released cleanup receipt');
  await assert.rejects(contender.acquire(undefined, undefined, 1_000, true, true, {
    threadId, runId: 'cleanup-host-loss-merge', operationId: 'cleanup-host-loss-op', generation: 1,
    deliveryTarget: { branch: 'mesh-cleanup-host-loss', ref: 'refs/heads/mesh-cleanup-host-loss', repositoryPath: root, checkoutPath: root, baseCommit: 'e'.repeat(40) },
  }), (error: any) => error instanceof MeshLockAcquisitionError && error.certainty === 'unconfirmed', 'merge remains blocked after host loss');
  const cleanupRetry = await contender.acquireWindowsCleanupLock(identity).catch(error => error);
  assert.ok(cleanupRetry === undefined || (cleanupRetry instanceof MeshLockAcquisitionError && cleanupRetry.certainty === 'unconfirmed'),
    'a second cleanup remains blocked until the original receipt is resolved');
});

test('Windows host death before a late start gate kills the registered launcher and blocks the lease', { skip: process.platform !== 'win32' }, async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-host-loss-gate-'));
  const lock = new MeshFileLock(path.join(root, 'merge.lock'));
  const contender = new MeshFileLock(path.join(root, 'merge.lock'));
  const hostStartsBefore = windowsMergeHostStartupCount();
  const identity = { threadId: 'host-loss-gate', runId: 'host-loss-gate-run', operationId: 'host-loss-gate-op', generation: 1,
    deliveryTarget: { branch: 'mesh-host-loss-test', ref: 'refs/heads/mesh-host-loss-test', repositoryPath: root, checkoutPath: root, baseCommit: 'a'.repeat(40) } };
  const release = await lock.acquire(undefined, undefined, 5_000, true, true, identity);
  assert.ok(release);
  const lease = lock.getNativeJobLease();
  assert.ok(lease);
  const workerMarker = path.join(root, 'worker-ran');
  const launcher = await spawnWindowsMergeJob(process.execPath, ['-e', `require('fs').writeFileSync(${JSON.stringify(workerMarker)}, 'ran')`],
    { stdio: 'ignore' }, path.join(root, 'launchers'), getProcessBirthId(process.pid!) || '', lease);
  t.after(async () => {
    try { launcher.kill(); } catch { /* already stopped by the kernel Job */ }
    try { spawnSync('taskkill', ['/PID', String(lease.hostPid), '/F'], { windowsHide: true, stdio: 'ignore' }); } catch { /* host may already be gone */ }
    lock.dispose(); contender.dispose();
    fs.rmSync(root, { recursive: true, force: true, maxRetries: 10, retryDelay: 100 });
  });
  const binding = await bindWindowsMergeJob(launcher, lease);
  assert.equal(binding.pid, launcher.pid, 'launcher registration is complete while the business start gate remains closed');
  assert.equal(fs.existsSync(path.join(root, 'launchers', `bridge-job-${(require('../bridge/windows-job') as any).windowsJobOf(launcher).id}.child-bound`)), false);
  const killed = spawnSync('taskkill', ['/PID', String(lease.hostPid), '/F'], { windowsHide: true, encoding: 'utf8' });
  assert.equal(killed.status, 0, `native host termination succeeded: ${killed.stderr || killed.stdout}`);
  await waitForProcessExit(lease.hostPid);
  // This is the delayed controller message from the reported race. It may
  // publish a marker, but the dead host's Job must already have killed the
  // launcher, so no child creation or Resume can occur.
  openWindowsMergeJob(launcher);
  await waitForExit(launcher);
  await new Promise((resolve) => setTimeout(resolve, 100));
  const launcherId = (require('../bridge/windows-job') as any).windowsJobOf(launcher).id;
  assert.equal(fs.existsSync(path.join(root, 'launchers', `bridge-job-${launcherId}.child-bound`)), false,
    'a late start gate after host death cannot create the business child');
  assert.equal(fs.existsSync(workerMarker), false, 'late gate after host death cannot create or resume a business worker');
  await assert.rejects(spawnWindowsMergeJob(process.execPath, ['-e', `require('fs').writeFileSync(${JSON.stringify(workerMarker)}, 'ran')`],
    { stdio: 'ignore' }, path.join(root, 'launchers'), getProcessBirthId(process.pid!) || '', lease), /host|channel|replacement/i,
    'a dead lease cannot reserve another launcher through a replacement host');
  await assert.rejects(contender.acquire(undefined, undefined, 2_000, true, true, identity), (error: any) => {
    assert.ok(error instanceof MeshLockAcquisitionError);
    assert.equal(error.certainty, 'unconfirmed');
    return true;
  }, 'host loss leaves the prior lease unresolved and blocks a successor lock/cleanup attempt');
  lock.dispose();
  await new Promise(resolve => setTimeout(resolve, 100));
  assert.equal(windowsMergeHostStartupCount(), hostStartsBefore + 1,
    'disposing a lease from the dead host does not launch a replacement to replay its stale release');
});

test('Windows confirmed stop closes empty-Job admission against a delayed same-lease reserve', { skip: process.platform !== 'win32' }, async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-stopped-job-admission-'));
  const lock = new MeshFileLock(path.join(root, 'merge.lock'));
  const contender = new MeshFileLock(path.join(root, 'merge.lock'));
  const identity = { threadId: 'stopped-admission', runId: 'stopped-admission-run', operationId: 'stopped-admission-op', generation: 1,
    deliveryTarget: { branch: 'mesh-stopped-admission', ref: 'refs/heads/mesh-stopped-admission', repositoryPath: root, checkoutPath: root, baseCommit: 'b'.repeat(40) } };
  const release = await lock.acquire(undefined, undefined, 5_000, true, true, identity);
  assert.ok(release);
  const lease = lock.getNativeJobLease();
  assert.ok(lease);
  t.after(async () => {
    lock.dispose(); contender.dispose();
    fs.rmSync(root, { recursive: true, force: true, maxRetries: 10, retryDelay: 100 });
  });
  assert.equal(await lock.stopNativeJobSubtree(5_000), true, 'stop confirms the empty native Job and closes its admission');
  const workerMarker = path.join(root, 'late-worker-ran');
  await assert.rejects(spawnWindowsMergeJob(process.execPath, ['-e', `require('fs').writeFileSync(${JSON.stringify(workerMarker)}, 'ran')`],
    { stdio: 'ignore' }, path.join(root, 'launchers'), getProcessBirthId(process.pid!) || '', lease), /admission_closed/,
    'same-lease reserve arriving after stop is rejected before launcher creation');
  assert.equal(fs.existsSync(workerMarker), false);
  assert.equal(await lock.releaseAndConfirm(release), true, 'the original stopped lease can still be released using its matching stop proof');
  const next = await contender.acquire(undefined, undefined, 5_000, true, true, identity);
  assert.ok(next, 'a new lease can start after exact release of the stopped lease');
  assert.equal(await contender.releaseAndConfirm(next), true);
});

test('Windows stop waits for the exact registered launcher handle after Job active count reaches zero', { skip: process.platform !== 'win32' }, async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-active-job-stop-'));
  const lock = new MeshFileLock(path.join(root, 'merge.lock'));
  const identity = { threadId: 'active-stop', runId: 'active-stop-run', operationId: 'active-stop-op', generation: 1,
    deliveryTarget: { branch: 'mesh-active-stop', ref: 'refs/heads/mesh-active-stop', repositoryPath: root, checkoutPath: root, baseCommit: 'c'.repeat(40) } };
  const release = await lock.acquire(undefined, undefined, 5_000, true, true, identity);
  assert.ok(release);
  const lease = lock.getNativeJobLease(); assert.ok(lease);
  const ready = path.join(root, 'worker-ready');
  const launcher = await spawnWindowsMergeJob(process.execPath, ['-e', `require('fs').writeFileSync(${JSON.stringify(ready)}, 'ready'); setInterval(()=>{},1000)`],
    { stdio: 'ignore' }, path.join(root, 'launchers'), getProcessBirthId(process.pid!) || '', lease);
  t.after(async () => {
    try { launcher.kill(); } catch { /* already stopped */ }
    lock.dispose(); fs.rmSync(root, { recursive: true, force: true, maxRetries: 10, retryDelay: 100 });
  });
  await bindWindowsMergeJob(launcher, lease);
  openWindowsMergeJob(launcher);
  const readyDeadline = Date.now() + 10_000;
  while (!fs.existsSync(ready) && Date.now() < readyDeadline) await new Promise(resolve => setTimeout(resolve, 10));
  assert.ok(fs.existsSync(ready), 'the registered worker reached its in-Job synchronization barrier');
  const started = Date.now();
  assert.equal(await lock.stopNativeJobSubtree(10_000), true,
    'first stop waits for the registered process handle to signal after Job active count drops');
  assert.ok(Date.now() - started >= 0);
  const receipt = JSON.parse(fs.readFileSync(lease.statePath, 'utf8'));
  assert.equal(receipt.admissionClosed, true);
  assert.equal(receipt.stopExitConfirmed, true);
  assert.equal(receipt.launchers[0].state, 'finished');
  assert.equal(await lock.releaseAndConfirm(release), true);
});

test('Windows acquire timeout reconciles late response without retaining host handles or replaying in a replacement', { skip: process.platform !== 'win32' }, async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-acquire-timeout-reconcile-'));
  const modulePath = path.resolve(__dirname, '../bridge/mesh-file-lock.js');
  const hostModulePath = path.resolve(__dirname, '../bridge/windows-merge-host.js');
  const progressPath = path.join(root, 'progress.json');
  const script = `const {MeshFileLock}=require(${JSON.stringify(modulePath)});\n` +
    `const {requestWindowsMergeHost,waitForWindowsMergeHostExit}=require(${JSON.stringify(hostModulePath)});\n` +
    `const fs=require('fs'); const path=require('path'); const lockPath=path.join(${JSON.stringify(root)},'merge.lock'); const progressPath=${JSON.stringify(progressPath)};\n` +
    `const report=(stage,details={})=>{const item={stage,at:Date.now(),...details};fs.writeFileSync(progressPath,JSON.stringify(item));process.stdout.write('STAGE '+JSON.stringify(item)+'\\n')};\n` +
    `const id={threadId:'timeout-thread',runId:'timeout-run',operationId:'timeout-op',generation:1,deliveryTarget:{branch:'mesh-timeout-target',ref:'refs/heads/mesh-timeout-target',repositoryPath:${JSON.stringify(root)},checkoutPath:${JSON.stringify(root)},baseCommit:'${'d'.repeat(40)}'}};\n` +
    `(async()=>{const a=new MeshFileLock(lockPath);const b=new MeshFileLock(lockPath);report('controller-started');\n` +
    `const ping=await requestWindowsMergeHost('ping','timeout-handshake','ping',5000);if(ping.status!=='ready')throw Error('host-ready handshake failed: '+JSON.stringify(ping));report('host-ready');\n` +
    `const pending=a.acquire(undefined,undefined,1,true,true,id);report('acquire-request-written');Atomics.wait(new Int32Array(new SharedArrayBuffer(4)),0,0,250);report('event-loop-unblocked');\n` +
    `let certainty='',timeoutMessage='';try{await pending}catch(e){certainty=e.certainty;timeoutMessage=String(e.message)}if(certainty!=='unconfirmed')throw Error('request did not take the timeout path: '+JSON.stringify({certainty,timeoutMessage}));report('caller-timeout-observed',{certainty,timeoutMessage});\n` +
    `const deadline=Date.now()+8000;let lateReceipt;while(Date.now()<deadline&&!lateReceipt){try{for(const n of fs.readdirSync(lockPath+'.native-receipts')){const r=JSON.parse(fs.readFileSync(path.join(lockPath+'.native-receipts',n),'utf8'));if(r.run?.runId==='timeout-run'&&r.run?.operationId==='timeout-op'&&r.mutexName){lateReceipt=r;break}}}catch{}if(!lateReceipt)await new Promise(r=>setTimeout(r,10))}if(!lateReceipt)throw Error('no receipt observed after timeout');\n` +
    `const receiptPath = path.join(lockPath + '.native-receipts', lateReceipt.token + '.json');
const releaseDeadline = Date.now() + 8000;
while (lateReceipt.state !== 'released' && Date.now() < releaseDeadline) {
  await new Promise(resolve => setTimeout(resolve, 10));
  try {
    lateReceipt = JSON.parse(fs.readFileSync(receiptPath, 'utf8'));
  } catch (error) {
    // The native host can hold the destination while replacing the receipt.
    if (error.code !== 'EBUSY') throw error;
  }
}
if (lateReceipt.state !== 'released' || lateReceipt.releaseProof?.reason !== 'matched-release' ||
    lateReceipt.releaseProof?.token !== lateReceipt.token) {
  throw Error('late acquire response was not reconciled by exact release: ' + JSON.stringify(lateReceipt));
}
report('late-reply-release-confirmed', {
  token: lateReceipt.token, hostPid: lateReceipt.hostPid, hostBirthId: lateReceipt.hostBirthId, jobName: lateReceipt.jobName,
});\n` +
    `const next=await b.acquire(undefined,undefined,5000,true,true,id);if(!next)throw Error('successor did not acquire after exact late-response release');const nextLease=b.getNativeJobLease();if(!nextLease)throw Error('successor lease identity missing');report('successor-acquired',{token:nextLease.token,hostPid:nextLease.hostPid,hostBirthId:nextLease.hostBirthId});if(!await b.releaseAndConfirm(next))throw Error('successor release was not confirmed');await waitForWindowsMergeHostExit(nextLease.hostPid,nextLease.hostBirthId,8000);report('host-exit-confirmed',{hostPid:nextLease.hostPid,hostBirthId:nextLease.hostBirthId});a.dispose();b.dispose();report('finished');})().catch(e=>{report('failed',{message:String(e.stack||e)});console.error(e);process.exitCode=5});`;
  const child = spawn(process.execPath, ['-e', script], { stdio: ['ignore', 'pipe', 'pipe'], windowsHide: true });
  let stdout = ''; let stderr = '';
  child.stdout?.on('data', (chunk) => stdout += chunk.toString());
  child.stderr?.on('data', (chunk) => stderr += chunk.toString());
  let timedOut = false;
  t.after(async () => {
    if (child.exitCode === null && child.signalCode === null && child.pid) {
      spawnSync('taskkill', ['/PID', String(child.pid), '/T', '/F'], { windowsHide: true, stdio: 'ignore' });
      await new Promise<void>((resolve) => { if (child.exitCode !== null || child.signalCode !== null) resolve(); else child.once('close', () => resolve()); });
    }
    fs.rmSync(root, { recursive: true, force: true, maxRetries: 10, retryDelay: 100 });
  });
  const exitCode = await new Promise<number>((resolve, reject) => {
    const timer = setTimeout(() => { timedOut = true; reject(new Error(`Timed-out acquire controller did not exit naturally; progress=${fs.existsSync(progressPath) ? fs.readFileSync(progressPath, 'utf8') : 'no-stage-event'}; stdout=${stdout}; stderr=${stderr}`)); }, 15_000);
    child.once('error', (error) => { clearTimeout(timer); reject(error); });
    child.once('close', (code) => { clearTimeout(timer); resolve(code ?? -1); });
  });
  assert.equal(timedOut, false);
  assert.equal(exitCode, 0, `isolated timeout controller exited naturally: ${stdout} ${stderr}`);
  assert.match(stdout, /"stage":"caller-timeout-observed"/);
  assert.match(stdout, /"stage":"late-reply-release-confirmed"/);
  assert.match(stdout, /"stage":"host-exit-confirmed"/);
});

test('Windows successor quarantine has no releasable local lease and controller exits with exact prior receipt preserved', { skip: process.platform !== 'win32' }, async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-quarantined-successor-exit-'));
  const modulePath = path.resolve(__dirname, '../bridge/mesh-file-lock.js');
  const summaryPath = path.join(root, 'summary.json');
  const hostModule = path.resolve(__dirname, '../bridge/windows-merge-host.js');
  const script = `const fs=require('fs'),path=require('path'),cp=require('child_process');const {MeshFileLock}=require(${JSON.stringify(modulePath)});const {waitForWindowsMergeHostExit}=require(${JSON.stringify(hostModule)});\n` +
    `const root=${JSON.stringify(root)},lockPath=path.join(root,'merge.lock');const ident=(run)=>({threadId:'quarantine-thread',runId:run,operationId:'op-'+run,generation:1,deliveryTarget:{branch:'mesh-quarantine-target',ref:'refs/heads/mesh-quarantine-target',repositoryPath:root,checkoutPath:root,baseCommit:'${'e'.repeat(40)}'}});\n` +
    `(async()=>{const a=new MeshFileLock(lockPath);const release=await a.acquire(undefined,undefined,5000,true,true,ident('old-run'));const lease=a.getNativeJobLease();if(!release||!lease)throw Error('prior lease acquisition failed');\n` +
    `const killed=cp.spawnSync('taskkill',['/PID',String(lease.hostPid),'/F'],{windowsHide:true});if(killed.status!==0)throw Error('old host kill failed '+killed.stderr);await waitForWindowsMergeHostExit(lease.hostPid,lease.hostBirthId,5000);\n` +
    `const b=new MeshFileLock(lockPath);let certainty='',reason='';try{await b.acquire(undefined,undefined,5000,true,true,ident('new-run'))}catch(e){certainty=e.certainty;reason=String(e.message);if(!/prior_merge_host_receipt_unresolved|abandoned_mutex_requires_recovery/.test(reason))throw e}\n` +
    `if(certainty!=='unconfirmed'||b.getNativeJobLease())throw Error('quarantined response created a local lease');a.dispose();b.dispose();await new Promise(r=>setTimeout(r,100));\n` +
    `const receipt=JSON.parse(fs.readFileSync(lease.statePath,'utf8'));if(receipt.state!=='active'||receipt.run.runId!=='old-run')throw Error('prior active receipt changed');fs.writeFileSync(${JSON.stringify(summaryPath)},JSON.stringify({certainty,reason,state:receipt.state,runId:receipt.run.runId,hostPid:lease.hostPid}));})().catch(e=>{console.error(e);process.exitCode=5});`;
  const child = spawn(process.execPath, ['-e', script], { stdio: ['ignore', 'pipe', 'pipe'], windowsHide: true });
  t.after(async () => {
    if (child.exitCode === null && child.signalCode === null && child.pid) {
      spawnSync('taskkill', ['/PID', String(child.pid), '/T', '/F'], { windowsHide: true, stdio: 'ignore' });
      await new Promise<void>(resolve => { if (child.exitCode !== null || child.signalCode !== null) resolve(); else child.once('close', () => resolve()); });
    }
    fs.rmSync(root, { recursive: true, force: true, maxRetries: 10, retryDelay: 100 });
  });
  let stderr = ''; child.stderr?.on('data', chunk => stderr += chunk.toString());
  const code = await new Promise<number>((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(`quarantined successor controller did not exit naturally: ${stderr}`)), 8_000);
    child.once('error', error => { clearTimeout(timer); reject(error); });
    child.once('close', exitCode => { clearTimeout(timer); resolve(exitCode ?? -1); });
  });
  assert.equal(code, 0, `controller exited naturally without replaying stale release: ${stderr}`);
  const evidence = JSON.parse(fs.readFileSync(summaryPath, 'utf8'));
  assert.deepEqual({ certainty: evidence.certainty, state: evidence.state, runId: evidence.runId },
    { certainty: 'unconfirmed', state: 'active', runId: 'old-run' }, 'the exact previous run remains quarantined after controller exit');
  assert.match(evidence.reason, /prior_merge_host_receipt_unresolved|abandoned_mutex_requires_recovery/,
    'successor received the native host quarantine result after the old process exit event');
});

test('Windows native Git lock checks persisted lease evidence only after mutex admission and requires a matching release proof', { skip: process.platform !== 'win32' }, async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-native-receipt-guard-'));
  const lockPath = path.join(root, 'merge.lock');
  const lock = new MeshFileLock(lockPath);
  const contender = new MeshFileLock(lockPath);
  const successor = new MeshFileLock(lockPath);
  const identity = {
    threadId: 'native-receipt-guard', runId: 'run-native-receipt', operationId: 'merge-op-native-receipt', generation: 3,
    deliveryTarget: { branch: 'main', ref: 'refs/heads/main', repositoryPath: root, checkoutPath: root, baseCommit: 'a'.repeat(40) },
  };
  t.after(async () => {
    lock.dispose(); contender.dispose(); successor.dispose();
    fs.rmSync(root, { recursive: true, force: true, maxRetries: 10, retryDelay: 100 });
  });

  const nativeRelease = await lock.acquire(undefined, undefined, 2_000, true, true, identity);
  assert.ok(nativeRelease, 'the native host acquires the global mutex for the evidence fixture');
  const nativeLease = lock.getNativeJobLease();
  assert.ok(nativeLease);
  const whileActive = await contender.acquire(undefined, undefined, 2_000, true, true, identity);
  assert.equal(whileActive, undefined, 'a live native lease reports ordinary busy before stale-evidence inspection');
  assert.equal(await lock.releaseAndConfirm(nativeRelease), true, 'the native host writes a complete release proof');

  let receiptPath = nativeLease.statePath;
  const validReceipt = JSON.parse(fs.readFileSync(receiptPath, 'utf8'));
  assert.equal(validReceipt.run.runId, identity.runId);
  const nativeEvidence = { pid: nativeLease.hostPid, birthId: nativeLease.hostBirthId, channelPath: nativeLease.statePath,
    native: { mutexName: nativeLease.mutexName, token: nativeLease.token, statePath: nativeLease.statePath,
      jobName: nativeLease.jobName, hostPid: nativeLease.hostPid, hostBirthId: nativeLease.hostBirthId, identity } };
  assert.equal(lock.confirmHelperExit(nativeEvidence), true, 'a matching native Job receipt confirms child subtree exit');
  assert.equal(lock.confirmHelperExit({ ...nativeEvidence, native: { ...nativeEvidence.native,
    identity: { ...identity, runId: 'stale-run' } } }), false, 'a prior run receipt cannot authorize this run cleanup');
  const releasedAcquire = await contender.acquire(undefined, undefined, 2_000, true, true, { ...identity, runId: 'run-release-probe', operationId: 'op-release-probe' });
  assert.ok(releasedAcquire, 'a matching native release proof permits a later Git lock owner');
  assert.equal(await contender.releaseAndConfirm(releasedAcquire), true);

  const identityB = { ...identity, runId: 'run-native-receipt-B', operationId: 'merge-op-native-receipt-B' };
  const nativeSuccessorRelease = await successor.acquire(undefined, undefined, 2_000, true, true, identityB);
  assert.ok(nativeSuccessorRelease, 'a second native run can acquire after A released');
  assert.equal(lock.confirmHelperExit(nativeEvidence), true, 'B publishing its active receipt cannot overwrite A historical release proof');
  assert.equal(await successor.releaseAndConfirm(nativeSuccessorRelease), true);
  assert.equal(lock.confirmHelperExit(nativeEvidence), true, 'B release publication cannot replace A exact historical receipt');

  const afterRestore = await contender.acquire(undefined, undefined, 2_000, true, true, identityB);
  assert.ok(afterRestore, 'the exact latest native release proof permits a later operation');
  assert.equal(await contender.releaseAndConfirm(afterRestore), true);
  assert.equal(validReceipt.mutexName, windowsMeshMutexName(lockPath));
});

test('Windows independent merge controls retain A release proof across B mutex handoff', { skip: process.platform !== 'win32' }, async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-native-receipt-handoff-'));
  const lockPath = path.join(root, 'merge.lock');
  const modulePath = path.resolve(__dirname, '../bridge/merge-coordinator.js');
  const childScript = path.join(root, 'control.js');
  const aIdentity = { threadId: 'receipt-handoff-A', runId: 'run-A', operationId: 'op-A', generation: 1,
    deliveryTarget: { branch: 'main', ref: 'refs/heads/main', repositoryPath: root, checkoutPath: root, baseCommit: 'a'.repeat(40) } };
  const bIdentity = { ...aIdentity, threadId: 'receipt-handoff-B', runId: 'run-B', operationId: 'op-B' };
  fs.writeFileSync(childScript, `const fs=require('fs'),path=require('path');const {MeshFileLock}=require(process.argv[2]);
const mode=process.argv[3],root=process.argv[4],lockPath=process.argv[5],identity=JSON.parse(process.argv[6]);
const wait=async name=>{const file=path.join(root,name);const end=Date.now()+30000;while(!fs.existsSync(file)){if(Date.now()>end)throw Error('timed out waiting '+name);await new Promise(r=>setTimeout(r,10));}};
(async()=>{const lock=new MeshFileLock(lockPath);const release=await lock.acquire(undefined,undefined,5000,true,true,identity);if(!release)throw Error('busy');
const evidence=lock.getActiveHelperEvidence();fs.writeFileSync(path.join(root,mode+'.acquired.json'),JSON.stringify(evidence));
if(mode==='A'){await wait('release-A');const ok=await lock.releaseAndConfirm(release);fs.writeFileSync(path.join(root,'A.released'),String(ok));await wait('check-A-while-B');fs.writeFileSync(path.join(root,'A.whileB'),String(lock.confirmHelperExit(evidence)));await wait('check-A-after-B');fs.writeFileSync(path.join(root,'A.afterB'),String(lock.confirmHelperExit(evidence)));}
else{await wait('release-B');const ok=await lock.releaseAndConfirm(release);fs.writeFileSync(path.join(root,'B.released'),String(ok));}
})().catch(e=>{fs.writeFileSync(path.join(root,process.argv[3]+'.error'),String(e.stack||e));process.exitCode=1;});`);
  const spawnControl = (mode: 'A' | 'B', identity: typeof aIdentity) => spawn(process.execPath, [childScript, modulePath, mode, root, lockPath, JSON.stringify(identity)], { stdio: 'ignore', windowsHide: true });
  const waitFor = async (name: string) => {
    const file = path.join(root, name); const deadline = Date.now() + 30_000;
    while (!fs.existsSync(file)) {
      const error = ['A.error', 'B.error'].find((candidate) => fs.existsSync(path.join(root, candidate)));
      if (error) throw new Error(fs.readFileSync(path.join(root, error), 'utf8'));
      if (Date.now() > deadline) throw new Error(`Timed out waiting for ${name}`);
      await new Promise((resolve) => setTimeout(resolve, 10));
    }
    return fs.readFileSync(file, 'utf8');
  };
  const a = spawnControl('A', aIdentity);
  let b: ReturnType<typeof spawn> | undefined;
  t.after(async () => {
    for (const child of [a, b]) if (child && child.exitCode === null) child.kill('SIGKILL');
    await Promise.all([a, b].filter(Boolean).map((child) => waitForExit(child!)));
    fs.rmSync(root, { recursive: true, force: true, maxRetries: 10, retryDelay: 100 });
  });
  const evidenceA = JSON.parse(await waitFor('A.acquired.json')) as MeshLockHelperEvidence;
  fs.writeFileSync(path.join(root, 'release-A'), '');
  assert.equal(await waitFor('A.released'), 'true');
  b = spawnControl('B', bIdentity);
  await waitFor('B.acquired.json');
  fs.writeFileSync(path.join(root, 'check-A-while-B'), '');
  assert.equal(await waitFor('A.whileB'), 'true', 'A historical receipt remains verifiable while B owns the mutex');
  fs.writeFileSync(path.join(root, 'release-B'), '');
  assert.equal(await waitFor('B.released'), 'true');
  fs.writeFileSync(path.join(root, 'check-A-after-B'), '');
  assert.equal(await waitFor('A.afterB'), 'true', 'B release cannot overwrite A exact run receipt');
  assert.ok(evidenceA.native?.statePath.includes('.native-receipts'), 'run evidence points at immutable per-lease receipt storage');
  await Promise.all([a, b].map((child) => waitForExit(child!)));
  assert.equal(a.exitCode, 0);
  assert.equal(b.exitCode, 0);
});

test('POSIX helper command passes its channel path and acknowledges child registration', async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-perl-lock-smoke-'));
  const lockPath = path.join(root, 'merge.lock');
  const channelPath = path.join(root, 'merge.channel');
  const { command, args } = buildPosixLockHelperCommand(lockPath, channelPath);
  assert.equal(command, 'perl');
  assert.deepEqual(args.slice(2), [lockPath, channelPath]);
  assert.match(args[1], /\$channel = \$ARGV\[1\]/);
  const configuredPerl = process.env.MESH_PERL_PATH || (process.platform === 'win32' && fs.existsSync('D:/Git/usr/bin/perl.exe') ? 'D:/Git/usr/bin/perl.exe' : command);
  const helper = spawn(configuredPerl, args, { stdio: ['pipe', 'ignore', 'pipe'], windowsHide: true });
  t.after(async () => {
    if (helper.exitCode === null && helper.signalCode === null) helper.kill('SIGKILL');
    await waitForExit(helper);
    fs.rmSync(root, { recursive: true, force: true, maxRetries: 10, retryDelay: 100 });
  });
  await waitFor(`${channelPath}.ready`);
  helper.stdin!.write(`CHILD ${process.pid}\n`);
  await waitFor(`${channelPath}.child.${process.pid}`);
  helper.stdin!.write(`EXIT ${process.pid}\nRELEASE\n`);
  helper.stdin!.end();
  await waitForExit(helper);
  assert.equal(helper.exitCode, 0);
});

test('the mesh lock serializes processes, preserves a live owner, and recovers after a process crash', { skip: process.platform === 'win32' }, async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-file-lock-'));
  const lockPath = path.join(root, 'merge.lock');
  const acquired = path.join(root, 'child-acquired');
  const lock = new MeshFileLock(lockPath);
  const recovery = new MeshFileLock(lockPath);
  let owner: ReturnType<typeof spawn> | undefined;
  t.after(async () => {
    if (owner && owner.exitCode === null && owner.signalCode === null) owner.kill();
    if (owner) await waitForExit(owner);
    lock.dispose();
    recovery.dispose();
    fs.rmSync(root, { recursive: true, force: true, maxRetries: 10, retryDelay: 100 });
  });
  const release = await lock.acquire();
  assert.ok(release);
  const script = `const fs=require('node:fs');const {MeshFileLock}=require(process.argv[1]);new MeshFileLock(process.argv[2]).acquire().then(()=>{fs.writeFileSync(process.argv[3],'yes');setInterval(()=>{},1000)})`;
  const child = owner = spawn(process.execPath, ['-e', script, path.resolve(__dirname, '../bridge/merge-coordinator.js'), lockPath, acquired], { stdio: 'ignore' });
  await new Promise((resolve) => setTimeout(resolve, 250));
  assert.strictEqual(fs.existsSync(acquired), false, 'the second process waits while the first owns the lock');
  release();
  await waitFor(acquired, 1_500);
  assert.strictEqual(JSON.parse(fs.readFileSync(`${lockPath}.owner.json`, 'utf8')).pid, child.pid);
  child.kill();
  await waitForExit(child);
  const recoveredRelease = await recovery.acquire();
  assert.ok(recoveredRelease, 'a dead owner is safely reclaimed');
  assert.equal(await recovery.releaseAndConfirm(recoveredRelease), true);
});

test('three processes contend after an owner crash without overlapping lock ownership', { skip: process.platform === 'win32' }, async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-lock-contenders-'));
  const lockPath = path.join(root, 'merge.lock');
  const ownerReady = path.join(root, 'owner-ready');
  const childPidFile = path.join(root, 'protected-child.pid');
  const active = path.join(root, 'critical-section');
  const violation = path.join(root, 'overlap');
  const doneA = path.join(root, 'done-a');
  const doneB = path.join(root, 'done-b');
  let ownerProcess: ReturnType<typeof spawn> | undefined;
  const contenders: ReturnType<typeof spawn>[] = [];
  t.after(async () => {
    for (const child of [ownerProcess, ...contenders]) if (child && child.exitCode === null && child.signalCode === null) child.kill('SIGKILL');
    await Promise.all([ownerProcess, ...contenders].filter((child): child is ReturnType<typeof spawn> => !!child).map(waitForExit));
    fs.rmSync(root, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
  });
  const ownerCode = `const fs=require('fs'),cp=require('child_process'),{MeshFileLock}=require(process.argv[1]);const lock=new MeshFileLock(process.argv[2]);lock.acquire().then(async()=>{const child=cp.spawn(process.execPath,['-e','setInterval(()=>{},1000)'],{stdio:'ignore'});await lock.attachChildPid(child.pid);fs.writeFileSync(process.argv[3],'1');fs.writeFileSync(process.argv[4],String(child.pid));setInterval(()=>{},1000)})`;
  const contenderCode = `const fs=require('fs'),{MeshFileLock}=require(process.argv[1]);(async()=>{for(let i=0;i<3;i++){const release=await new MeshFileLock(process.argv[2]).acquire();try{try{fs.writeFileSync(process.argv[3],'1',{flag:'wx'})}catch{fs.writeFileSync(process.argv[4],'overlap')}await new Promise(r=>setTimeout(r,50));try{fs.unlinkSync(process.argv[3])}catch{}}finally{release()}}fs.writeFileSync(process.argv[5],'done')})().catch(e=>{console.error(e);process.exit(1)})`;
  const helper = path.resolve(__dirname, '../bridge/merge-coordinator.js');
  const owner = ownerProcess = spawn(process.execPath, ['-e', ownerCode, helper, lockPath, ownerReady, childPidFile], { stdio: 'ignore' });
  // Owner startup includes launching the Windows helper and registering its protected child.
  await waitFor(ownerReady, 1500);
  const a = spawn(process.execPath, ['-e', contenderCode, helper, lockPath, active, violation, doneA], { stdio: 'ignore' });
  const b = spawn(process.execPath, ['-e', contenderCode, helper, lockPath, active, violation, doneB], { stdio: 'ignore' });
  contenders.push(a, b);
  await new Promise((resolve) => setTimeout(resolve, 100));
  owner.kill();
  await new Promise<void>((resolve) => owner.once('exit', () => resolve()));
  await new Promise((resolve) => setTimeout(resolve, 200));
  assert.equal(fs.existsSync(doneA) || fs.existsSync(doneB), false, 'the surviving child keeps the OS lock after its parent crashes');
  try { process.kill(Number(fs.readFileSync(childPidFile, 'utf8')), 'SIGKILL'); } catch {}
  await Promise.all([waitFor(doneA, 2_000), waitFor(doneB, 2_000)]);
  a.kill('SIGKILL'); b.kill('SIGKILL');
  await Promise.all([waitForExit(a), waitForExit(b)]);
  assert.equal(fs.existsSync(violation), false, 'the OS mutex admits only one successor at a time');
});

test('one lock instance keeps child tracking bound to each acquired lease across overlapping waits', { skip: process.platform === 'win32' }, async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-lock-reused-instance-'));
  const lockPath = path.join(root, 'merge.lock');
  const aReady = path.join(root, 'a-ready');
  const releaseA = path.join(root, 'release-a');
  const bAcquired = path.join(root, 'b-acquired');
  const cAcquired = path.join(root, 'c-acquired');
  const helper = path.resolve(__dirname, '../bridge/merge-coordinator.js');
  const keepAlive = () => spawn(process.execPath, ['-e', 'setInterval(()=>{},1000)'], { stdio: 'ignore' });
  const protectedForA = keepAlive();
  const protectedForB = keepAlive();
  const ownerCode = `const fs=require('fs'),{MeshFileLock}=require(process.argv[1]);(async()=>{const lock=new MeshFileLock(process.argv[2]);const release=await lock.acquire();await lock.attachChildPid(Number(process.argv[3]));const waiting=lock.acquire();fs.writeFileSync(process.argv[4],'ready');const poll=setInterval(()=>{if(fs.existsSync(process.argv[5])){clearInterval(poll);release();waiting.then(async()=>{await lock.attachChildPid(Number(process.argv[6]));const owner=JSON.parse(fs.readFileSync(process.argv[2]+'.owner.json','utf8'));fs.writeFileSync(process.argv[7],String(owner.helperPid));process.exit(0)})}},10)})().catch(e=>{console.error(e);process.exit(1)})`;
  const owner = spawn(process.execPath, ['-e', ownerCode, helper, lockPath, String(protectedForA.pid), aReady, releaseA, String(protectedForB.pid), bAcquired], { stdio: ['ignore', 'ignore', 'pipe'] });
  let ownerError = '';
  owner.stderr?.on('data', (chunk: Buffer) => { ownerError += chunk.toString(); });
  const contender: { process?: ReturnType<typeof spawn> } = {};
  t.after(async () => {
    for (const child of [protectedForA, protectedForB, owner, contender.process]) {
      if (child && child.exitCode === null) child.kill('SIGKILL');
    }
    await Promise.all([protectedForA, protectedForB, owner, ...(contender.process ? [contender.process] : [])].map(waitForExit));
    fs.rmSync(root, { recursive: true, force: true, maxRetries: 10, retryDelay: 100 });
  });

  try { await waitFor(aReady, 800); } catch (error) { throw new Error(`${String(error)} ${ownerError}`, { cause: error }); }
  assert.equal(fs.existsSync(bAcquired), false, 'the second acquisition must wait while lease A is held');
  fs.writeFileSync(releaseA, 'release');
  await new Promise((resolve) => setTimeout(resolve, 250));
  assert.equal(fs.existsSync(bAcquired), false, 'A registered its child on A and its helper retains the mutex');
  protectedForA.kill('SIGKILL');
  await waitForExit(protectedForA);
  await waitFor(bAcquired);
  await waitForExit(owner);
  const helperPid = Number(fs.readFileSync(bAcquired, 'utf8'));
  const pidAlive = (pid: number) => { try { process.kill(pid, 0); return true; } catch { return false; } };
  assert.equal(owner.exitCode, 0, 'B controller exited after the helper acknowledged CHILD registration');
  assert.equal(pidAlive(protectedForB.pid!), true, 'the protected process must still be alive after B exits');
  assert.equal(pidAlive(helperPid), true, 'the detached lock helper must survive its controller process');

  const contenderStarted = path.join(root, 'c-started');
  const contenderWaiting = path.join(root, 'c-waiting');
  const contenderCode = `const fs=require('fs'),{MeshFileLock}=require(process.argv[1]);let marked=false;new MeshFileLock(process.argv[2]).acquire(()=>{if(!marked){marked=true;fs.writeFileSync(process.argv[3],'started')}fs.writeFileSync(process.argv[4],'waiting')}).then(release=>{fs.writeFileSync(process.argv[5],'acquired');release()}).catch(e=>{console.error(e);process.exit(1)})`;
  contender.process = spawn(process.execPath, ['-e', contenderCode, helper, lockPath, contenderStarted, contenderWaiting, cAcquired], { stdio: 'ignore' });
  await waitFor(contenderWaiting);
  assert.equal(pidAlive(helperPid), true, 'B helper remains alive while the successor is actively waiting');
  assert.equal(pidAlive(protectedForB.pid!), true);
  await new Promise((resolve) => setTimeout(resolve, 250));
  assert.equal(fs.existsSync(cAcquired), false, 'the waiting successor cannot acquire while B protected child lives');
  protectedForB.kill('SIGKILL');
  await waitForExit(protectedForB);
  await waitFor(cAcquired, 1200);
  await waitForExit(contender.process);
});

test('immediate and post-spawn lock cancellation settle in an independent Node process', { skip: process.platform === 'win32' }, () => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-lock-immediate-cancel-'));
  try {
    const helper = path.resolve(__dirname, '../bridge/merge-coordinator.js');
    const script = `
      const fs = require('node:fs');
      const path = require('node:path');
      const { MeshFileLock } = require(process.argv[1]);
      (async () => {
        const firstPath = process.argv[2];
        const first = await new MeshFileLock(firstPath).acquire(undefined, () => true);
        if (first !== undefined) throw new Error('Immediate cancellation acquired the lock');
        if (fs.readdirSync(path.dirname(firstPath)).length) throw new Error('Immediate cancellation started a helper');
        console.log('CANCEL RESULT:undefined');
        const lock = new MeshFileLock(process.argv[3]);
        const startLockHelper = lock.startLockHelper.bind(lock);
        let channel;
        lock.startLockHelper = (token, value, tryOnly) => {
          const helper = startLockHelper(token, value, tryOnly);
          channel = value;
          return helper;
        };
        // Check for cancellation inside acquire so the test cannot miss the ready transition.
        const cancelAfterStart = () => Boolean(channel && (process.platform !== 'win32' || fs.existsSync(channel + '.helper-birth')));
        const second = await lock.acquire(undefined, cancelAfterStart);
        if (second !== undefined) throw new Error('Post-spawn cancellation acquired the lock');
        console.log('RACE CANCEL RESULT:undefined');
        console.log('PROCESS SURVIVED');
      })().catch(error => { console.error(error); process.exitCode = 1; });
    `;
    const firstPath = path.join(root, 'immediate.lock');
    const secondPath = path.join(root, 'race.lock');
    const result = spawnSync(process.execPath, ['-e', script, helper, firstPath, secondPath], { encoding: 'utf8', timeout: 25_000, windowsHide: true });
    assert.equal(result.status, 0, [result.error?.message, result.stdout, result.stderr].filter(Boolean).join('\n'));
    assert.match(result.stdout, /CANCEL RESULT:undefined/);
    assert.match(result.stdout, /RACE CANCEL RESULT:undefined/);
    assert.match(result.stdout, /PROCESS SURVIVED/);
  } finally {
    fs.rmSync(root, { recursive: true, force: true });
  }
});

test('POSIX waiter may wait longer than the helper startup budget for the global lock', () => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-posix-lock-long-wait-'));
  try {
    const helper = path.resolve(__dirname, '../bridge/merge-coordinator.js');
    const perl = process.env.MESH_PERL_PATH || (fs.existsSync('D:/Git/usr/bin/perl.exe') ? 'D:/Git/usr/bin/perl.exe' : 'perl');
    const script = `
      const path = require('path'), { mock } = require('node:test'), { MeshFileLock } = require(process.argv[1]);
      Object.defineProperty(process, 'platform', { value: 'linux' });
      const pathKey = Object.keys(process.env).find(k => k.toLowerCase() === 'path') || 'PATH';
      process.env[pathKey] = path.dirname(process.argv[3]) + path.delimiter + process.env[pathKey];
      (async () => {
        const lockPath = process.argv[2], first = await new MeshFileLock(lockPath).acquire();
        mock.timers.enable({ apis: ['setTimeout', 'Date'], now: 0 });
        const started = Date.now();
        let acquired = false;
        const waiting = new MeshFileLock(lockPath).acquire().then(release => { acquired = !!release; return release; });
        mock.timers.tick(15500);
        await new Promise(resolve => setImmediate(resolve));
        if (acquired) throw new Error('waiter bypassed the held OS lock');
        first();
        const second = await waiting;
        if (!second) throw new Error('waiter cancelled');
        console.log('POSIX WAIT ACQUIRED AFTER ' + (Date.now() - started) + 'ms');
        second();
        mock.timers.reset();
      })().catch(e => { console.error(e); process.exitCode = 1; });
    `;
    const result = spawnSync(process.execPath, ['-e', script, helper, path.join(root, 'merge.lock'), perl], { encoding: 'utf8', timeout: 30_000, windowsHide: true, env: { ...process.env, MESH_PERL_PATH: perl } });
    assert.equal(result.status, 0, result.error?.message || result.stderr);
    assert.match(result.stdout, /POSIX WAIT ACQUIRED AFTER 15\d{3}ms/);
  } finally { fs.rmSync(root, { recursive: true, force: true }); }
});

test('child registration times out, rejects, and removes its pending waiter', { skip: process.platform === 'win32' }, async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-lock-ack-timeout-'));
  const lock = new MeshFileLock(path.join(root, 'merge.lock'));
  const release = await lock.acquire();
  assert.ok(release);
  const lease = (lock as unknown as { activeLease: { channelPath: string; childAcks: Map<number, unknown> } }).activeLease;
  const channelPath = lease.channelPath;
  const ackPath = `${channelPath}.child.${process.pid}`;
  const mutableFs = createRequire(__filename)('fs') as { existsSync: typeof fs.existsSync };
  const realExistsSync = mutableFs.existsSync;
  mutableFs.existsSync = ((file: fs.PathLike) => String(file) === ackPath ? false : realExistsSync(file)) as typeof fs.existsSync;
  t.after(async () => { mutableFs.existsSync = realExistsSync; lock.detachChildPid(process.pid); release(); fs.rmSync(root, { recursive: true, force: true }); });
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const rejected = assert.rejects(lock.attachChildPid(process.pid), /Timed out waiting 10000ms/);
  t.mock.timers.tick(9_999);
  assert.equal(lease.childAcks.size, 1, 'the registration remains pending before its deadline');
  t.mock.timers.tick(1);
  await rejected;
  assert.equal(lease.childAcks.size, 0);
});

test('cancelling a same-instance lock waiter leaves the current owner lease intact', { skip: process.platform === 'win32' }, async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-lock-cancel-same-instance-'));
  const lockPath = path.join(root, 'merge.lock');
  const acquiredFile = path.join(root, 'successor-acquired');
  const lock = new MeshFileLock(lockPath);
  const release = await lock.acquire();
  assert.ok(release);
  const protectedChild = spawn(process.execPath, ['-e', 'setInterval(()=>{},1000)'], { stdio: 'ignore' });
  const successorCode = `const fs=require('fs'),{MeshFileLock}=require(process.argv[1]);new MeshFileLock(process.argv[2]).acquire().then(release=>{fs.writeFileSync(process.argv[3],'yes');release()})`;
  const helper = path.resolve(__dirname, '../bridge/merge-coordinator.js');
  const successor = spawn(process.execPath, ['-e', successorCode, helper, lockPath, acquiredFile], { stdio: 'ignore' });
  let cancelled = false;
  const waitingLock = lock as any;
  const originalStartLockHelper = waitingLock.startLockHelper.bind(lock);
  let waitingChannel: string | undefined;
  waitingLock.startLockHelper = (token: string, channel: string, tryOnly: boolean) => {
    waitingChannel = channel;
    return originalStartLockHelper(token, channel, tryOnly);
  };
  const waiting = lock.acquire(undefined, () => cancelled);
  t.after(async () => {
    waitingLock.startLockHelper = originalStartLockHelper;
    if (protectedChild.exitCode === null) protectedChild.kill('SIGKILL');
    if (successor.exitCode === null) successor.kill('SIGKILL');
    await Promise.all([protectedChild, successor].map(waitForExit));
    fs.rmSync(root, { recursive: true, force: true, maxRetries: 10, retryDelay: 100 });
  });

  assert.ok(waitingChannel);
  await waitFor(`${waitingChannel}.helper-birth`, 1500);
  cancelled = true;
  assert.equal(await waiting, undefined, 'the waiting helper is cancelled without acquiring the mutex');
  await lock.attachChildPid(protectedChild.pid);
  release();
  await new Promise((resolve) => setTimeout(resolve, 250));
  assert.equal(fs.existsSync(acquiredFile), false, 'cancelling the waiter did not clear the active lease child tracking');
  protectedChild.kill('SIGKILL');
  await waitForExit(protectedChild);
  await waitFor(acquiredFile);
  await waitForExit(successor);
});

test('pause cancels an approved merge while it is waiting for the global lock', { skip: process.platform === 'win32' }, async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-cancel-lock-wait-'));
  const repository = path.join(root, 'repo'); const storage = path.join(root, 'ledger'); initRepo(repository);
  const target = resolveGitRepository(repository, storage); const worktree = createTaskWorktree(target, 'thread_cancel_lock_wait', storage);
  fs.writeFileSync(path.join(worktree.path, 'shared.txt'), 'A waiting\nmiddle\nbeta\n'); worktree.headCommit = commitTaskChanges(worktree, 'approved');
  const store = new TaskStore(storage);
  store.upsertTask(thread('thread_cancel_lock_wait', worktree));
  const lockPath = path.join(root, 'merge.lock'); const lockOwner = new MeshFileLock(lockPath); const release = await lockOwner.acquire(); assert.ok(release);
  const helperPid = (lockOwner as unknown as { activeLease: { helperPid: number } }).activeLease.helperPid;
  t.after(async () => { store.dispose(); release(); await waitForProcessExit(helperPid); fs.rmSync(root, { recursive: true, force: true, maxRetries: 10, retryDelay: 100 }); });
  const waiterLock = new MeshFileLock(lockPath);
  const originalStartLockHelper = (waiterLock as any).startLockHelper.bind(waiterLock);
  let waiterChannel: string | undefined;
  let publishWaiterChannel!: (channel: string) => void;
  const waiterStarted = new Promise<string>((resolve) => { publishWaiterChannel = resolve; });
  (waiterLock as any).startLockHelper = (token: string, channel: string, tryOnly: boolean) => {
    waiterChannel = channel;
    publishWaiterChannel(channel);
    return originalStartLockHelper(token, channel, tryOnly);
  };
  const coordinator = new MergeCoordinator(store, storage, waiterLock);
  const pending = coordinator.mergeApproved('thread_cancel_lock_wait');
  waiterChannel = await waiterStarted;
  assert.ok(waiterChannel);
  await waitFor(`${waiterChannel}.helper-birth`, 1500);
  new TaskControlService(store, undefined, undefined, storage, undefined, new MeshFileLock(lockPath)).pauseTask('thread_cancel_lock_wait', 'cancel lock wait', 'test');
  assert.equal((await pending).status, 'stale');
  assert.equal(fs.existsSync(path.join(storage, 'merge-transactions', 'thread_cancel_lock_wait.json')), false);
  assert.equal(gitOutput(repository, ['rev-parse', target.targetRef]), target.baseCommit);
  release();
});

test('forced deletion cancels a queued merge before the global lock is released', { skip: process.platform === 'win32' }, async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-delete-lock-wait-'));
  const repository = path.join(root, 'repo'); const storage = path.join(root, 'ledger'); initRepo(repository);
  const target = resolveGitRepository(repository, storage); const worktree = createTaskWorktree(target, 'thread_delete_lock_wait', storage);
  fs.writeFileSync(path.join(worktree.path, 'shared.txt'), 'A waiting\nmiddle\nbeta\n');
  worktree.headCommit = commitTaskChanges(worktree, 'approved');
  const store = new TaskStore(storage); store.upsertTask(thread('thread_delete_lock_wait', worktree));
  const lockPath = path.join(root, 'merge.lock'); const owner = new MeshFileLock(lockPath); const release = await owner.acquire(); assert.ok(release);
  t.after(() => { release(); store.dispose(); fs.rmSync(root, { recursive: true, force: true, maxRetries: 10, retryDelay: 100 }); });
  const waiterLock = new MeshFileLock(lockPath);
  const originalStartLockHelper = (waiterLock as any).startLockHelper.bind(waiterLock);
  let waiterChannel: string | undefined;
  let publishWaiterChannel!: (channel: string) => void;
  const waiterStarted = new Promise<string>((resolve) => { publishWaiterChannel = resolve; });
  (waiterLock as any).startLockHelper = (token: string, channel: string, tryOnly: boolean) => {
    waiterChannel = channel;
    publishWaiterChannel(channel);
    return originalStartLockHelper(token, channel, tryOnly);
  };
  const pending = new MergeCoordinator(store, storage, waiterLock).mergeApproved('thread_delete_lock_wait');
  waiterChannel = await waiterStarted;
  assert.ok(waiterChannel);
  await waitFor(`${waiterChannel}.helper-birth`, 1500);
  assert.equal(store.getTask('thread_delete_lock_wait')?.status, 'queued');
  const deleting = new TaskControlService(store, undefined, undefined, storage, undefined, new MeshFileLock(lockPath))
    .deleteTask('thread_delete_lock_wait', 'discard', 'test', true);
  assert.equal((await pending).status, 'stale');
  release(); await deleting;
  assert.equal(store.getTask('thread_delete_lock_wait'), undefined);
  assert.equal(gitOutput(repository, ['rev-parse', target.targetRef]), target.baseCommit);
});

test('an approved task cannot integrate until its reviewer process releases the task role', { skip: process.platform === 'win32' }, async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-reviewer-exit-'));
  const repository = path.join(root, 'repo');
  const storage = path.join(root, 'ledger');
  initRepo(repository);
  const target = resolveGitRepository(repository, storage);
  const worktree = createTaskWorktree(target, 'thread_reviewer_exit', storage);
  fs.writeFileSync(path.join(worktree.path, 'shared.txt'), 'A reviewed\nmiddle\nbeta\n', 'utf8');
  worktree.headCommit = commitTaskChanges(worktree, 'approved');
  const store = new TaskStore(storage);
  let helperPid: number | undefined;
  t.after(async () => { store.dispose(); if (helperPid) await waitForProcessExit(helperPid); fs.rmSync(root, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 }); });
  store.upsertTask(thread('thread_reviewer_exit', worktree));
  const roles = new TaskRoleLock(storage);
  const lease = roles.tryAcquire('thread_reviewer_exit', 'reviewer');
  assert.ok(lease);
  const lock = new MeshFileLock(path.join(root, 'merge.lock'));
  const attachChildPid = lock.attachChildPid.bind(lock);
  lock.attachChildPid = async (pid, cancelled) => {
    helperPid = (lock as unknown as { activeLease: { helperPid: number } }).activeLease.helperPid;
    return attachChildPid(pid, cancelled);
  };
  const coordinator = new MergeCoordinator(store, storage, lock);
  const pending = coordinator.mergeApproved('thread_reviewer_exit');
  await new Promise((resolve) => setTimeout(resolve, 300));
  assert.strictEqual(fs.existsSync(path.join(storage, 'merge-transactions', 'thread_reviewer_exit.json')), false);
  assert.strictEqual(gitOutput(repository, ['rev-parse', target.targetRef]), target.baseCommit);
  roles.release(lease!);
  assert.strictEqual((await pending).status, 'merged');
});

test('a dead reviewer launcher does not permit merge while its native child lives', { skip: process.platform === 'win32' }, async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-reviewer-child-live-'));
  const repository = path.join(root, 'repo'); const storage = path.join(root, 'ledger');
  initRepo(repository);
  const target = resolveGitRepository(repository, storage);
  const worktree = createTaskWorktree(target, 'thread_reviewer_child_live', storage);
  fs.writeFileSync(path.join(worktree.path, 'shared.txt'), 'A approved\nmiddle\nbeta\n');
  worktree.headCommit = commitTaskChanges(worktree, 'approved');
  const store = new TaskStore(storage); t.after(() => { store.dispose(); fs.rmSync(root, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 }); });
  store.upsertTask(thread('thread_reviewer_child_live', worktree));
  const roles = new TaskRoleLock(storage); const lease = roles.tryAcquire('thread_reviewer_child_live', 'reviewer'); assert.ok(lease);
  const liveReviewer = spawn(process.execPath, ['-e', 'setInterval(()=>{},1000)'], { stdio: 'ignore' });
  roles.attachChild(lease, liveReviewer.pid);
  const roleFile = roles.getLockFilePath('thread_reviewer_child_live');
  const owner = JSON.parse(fs.readFileSync(roleFile, 'utf8')); owner.pid = 2147483000; owner.updatedAt = 1; fs.writeFileSync(roleFile, JSON.stringify(owner));
  const coordinator = new MergeCoordinator(store, storage, new MeshFileLock(path.join(root, 'merge.lock')));
  const pending = coordinator.mergeApproved('thread_reviewer_child_live');
  await new Promise((resolve) => setTimeout(resolve, 300));
  assert.equal(fs.existsSync(path.join(storage, 'merge-transactions', 'thread_reviewer_child_live.json')), false);
  liveReviewer.kill(); await new Promise<void>((resolve) => liveReviewer.once('exit', () => resolve()));
  const merged = await pending;
  assert.equal(merged.status, 'merged', store.getTask('thread_reviewer_child_live')?.worktree?.integration?.error || merged.message);
});

test('a dead lock worker rejects child registration, stops validation, and leaves the target unchanged', { skip: process.platform === 'win32' }, async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-dead-lock-worker-'));
  const repository = path.join(root, 'repo'); const storage = path.join(root, 'ledger'); const signals = path.join(root, 'signals');
  fs.mkdirSync(signals); initRepo(repository);
  const target = resolveGitRepository(repository, storage);
  const worktree = createTaskWorktree(target, 'thread_merge_A', storage);
  fs.writeFileSync(path.join(worktree.path, 'shared.txt'), 'A worker failed\nmiddle\nbeta\n');
  worktree.headCommit = commitTaskChanges(worktree, 'approved with dead helper');
  const store = new TaskStore(storage);
  store.upsertTask(thread('thread_merge_A', worktree));
  process.env.MESH_VALIDATION_SIGNAL_DIR = signals;
  process.env.MESH_VALIDATION_HOLD_THREAD = 'thread_merge_A';
  const lock = new MeshFileLock(path.join(root, 'merge.lock'));
  const control = new TaskControlService(store, undefined, undefined, storage, undefined, lock);
  const track = trackValidationMerges(t, root, signals, store, control);
  const originalAttach = lock.attachChildPid.bind(lock);
  let validationPid: number | undefined;
  let started: Promise<void>;
  lock.attachChildPid = async (pid, cancelled) => {
    if (new TaskExecutionRegistry(storage).getOwner('thread_merge_A')?.agent !== 'merge-validation') return originalAttach(pid, cancelled);
    validationPid = pid;
    await started;
    const helperPid = JSON.parse(fs.readFileSync(`${lock.lockPath}.owner.json`, 'utf8')).helperPid as number;
    process.kill(helperPid, 'SIGKILL');
    await originalAttach(pid, cancelled);
  };
  const coordinator = new MergeCoordinator(store, storage, lock);
  const resultPromise = track('thread_merge_A', coordinator.mergeApproved('thread_merge_A'));
  started = waitForValidationStart(path.join(signals, 'thread_merge_A.entered'), resultPromise);
  await started;
  const result = await resultPromise;
  assert.equal(result.status, 'validation_failed');
  assert.match(result.message, /helper exited|acknowledge|timed out/i);
  assert.ok(validationPid);
  try { process.kill(validationPid!, 0); assert.fail('validation process must be terminated after child tracking fails'); }
  catch (error) { assert.equal((error as NodeJS.ErrnoException)?.code, 'ESRCH'); }
  assert.equal(gitOutput(repository, ['rev-parse', target.targetRef]), target.baseCommit);
  assert.equal(store.getTask('thread_merge_A')?.status, 'reviewing');
  assert.equal(new TaskExecutionRegistry(storage).getOwner('thread_merge_A'), undefined);
});

test('pausing while child registration is pending ends validation without integrating', { skip: process.platform === 'win32' }, async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-cancel-lock-child-'));
  const repository = path.join(root, 'repo'); const storage = path.join(root, 'ledger'); const signals = path.join(root, 'signals');
  fs.mkdirSync(signals); initRepo(repository);
  const target = resolveGitRepository(repository, storage);
  const worktree = createTaskWorktree(target, 'thread_merge_A', storage);
  fs.writeFileSync(path.join(worktree.path, 'shared.txt'), 'A paused during registration\nmiddle\nbeta\n');
  worktree.headCommit = commitTaskChanges(worktree, 'approved before registration pause');
  const store = new TaskStore(storage);
  let helperPid: number | undefined;
  t.after(async () => {
    store.dispose(); delete process.env.MESH_VALIDATION_SIGNAL_DIR; delete process.env.MESH_VALIDATION_HOLD_THREAD;
    if (helperPid) {
      for (let n = 0; n < 200; n++) {
        try { process.kill(helperPid, 0); } catch { break; }
        await new Promise((resolve) => setTimeout(resolve, 25));
      }
    }
    fs.rmSync(root, { recursive: true, force: true });
  });
  store.upsertTask(thread('thread_merge_A', worktree));
  process.env.MESH_VALIDATION_SIGNAL_DIR = signals;
  process.env.MESH_VALIDATION_HOLD_THREAD = 'thread_merge_A';
  const lock = new MeshFileLock(path.join(root, 'merge.lock'));
  const originalAttach = lock.attachChildPid.bind(lock);
  let validationPid: number | undefined;
  lock.attachChildPid = async (pid, cancelled) => {
    validationPid = pid;
    helperPid = (lock as unknown as { activeLease: { helperPid: number } }).activeLease.helperPid;
    const current = store.getTask('thread_merge_A')!;
    store.upsertTask({ ...current, status: 'paused' });
    await originalAttach(pid, cancelled);
  };
  const result = await new MergeCoordinator(store, storage, lock).mergeApproved('thread_merge_A');
  assert.equal(result.status, 'stale');
  assert.ok(validationPid);
  try { process.kill(validationPid!, 0); assert.fail('validation process must stop after pause'); }
  catch (error) { assert.equal((error as NodeJS.ErrnoException)?.code, 'ESRCH'); }
  assert.equal(gitOutput(repository, ['rev-parse', target.targetRef]), target.baseCommit);
  const saved = store.getTask('thread_merge_A')!;
  assert.ok(saved.mergeHistory?.some((entry) => entry.result === 'cancelled'));
  assert.match(fs.readFileSync(saved.mergeHistory!.find((entry) => entry.phase === 'attempt')!.logPath!, 'utf8'), /\[cancelled\]/);
});

test('pause stops combined validation and forced delete waits for it before cleaning the worktree', { skip: process.platform === 'win32' }, async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-cancel-merge-validation-'));
  const repository = path.join(root, 'repo'); const storage = path.join(root, 'ledger'); const signals = path.join(root, 'signals');
  fs.mkdirSync(signals); initRepo(repository);
  const target = resolveGitRepository(repository, storage); const store = new TaskStore(storage);
  process.env.MESH_VALIDATION_SIGNAL_DIR = signals;
  const lock = new MeshFileLock(path.join(root, 'merge.lock')); const coordinator = new MergeCoordinator(store, storage, lock);
  const control = new TaskControlService(store, undefined, undefined, storage, undefined, lock);
  const track = trackValidationMerges(t, root, signals, store, control);
  const a = createTaskWorktree(target, 'thread_merge_A', storage); fs.writeFileSync(path.join(a.path, 'shared.txt'), 'A paused\nmiddle\nbeta\n'); a.headCommit = commitTaskChanges(a, 'A');
  store.upsertTask(thread('thread_merge_A', a)); process.env.MESH_VALIDATION_HOLD_THREAD = 'thread_merge_A';
  const mergeA = track('thread_merge_A', coordinator.mergeApproved('thread_merge_A'));
  await waitForValidationStart(path.join(signals, 'thread_merge_A.entered'), mergeA);
  control.pauseTask('thread_merge_A', 'stop validation', 'test');
  assert.equal((await mergeA).status, 'stale');
  const cancelledValidation = store.getTask('thread_merge_A')!.worktree!.validation!;
  assert.equal(cancelledValidation.result, 'cancelled');
  assert.equal(cancelledValidation.commit, undefined, 'cancelled validation must not claim the old HEAD');
  assert.equal(cancelledValidation.status === 'cleaned', !fs.existsSync(cancelledValidation.path));
  assert.equal(gitOutput(repository, ['rev-parse', target.targetRef]), target.baseCommit);
  assert.ok(fs.existsSync(a.path), 'pause retains the task worktree');

  const b = createTaskWorktree(target, 'thread_merge_B', storage); fs.writeFileSync(path.join(b.path, 'shared.txt'), 'alpha\nmiddle\nB cancelled\n'); b.headCommit = commitTaskChanges(b, 'B');
  store.upsertTask(thread('thread_merge_B', b)); process.env.MESH_VALIDATION_HOLD_THREAD = 'thread_merge_B';
  const mergeB = track('thread_merge_B', coordinator.mergeApproved('thread_merge_B'));
  await waitForValidationStart(path.join(signals, 'thread_merge_B.entered'), mergeB);
  const deleting = control.deleteTask('thread_merge_B', 'discard failed validation', 'test', true);
  assert.equal((await mergeB).status, 'stale');
  assert.equal((await deleting).status, 'DELETED');
  assert.equal(fs.existsSync(b.path), false, 'force delete waits for validation exit before removing the worktree');
  assert.equal(gitOutput(repository, ['rev-parse', target.targetRef]), target.baseCommit);
});

test('pause and delete terminate a running Git process tree and record cancelled merge attempts', { skip: process.platform === 'win32' }, async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-cancel-long-git-'));
  const repository = path.join(root, 'repo'); const storage = path.join(root, 'ledger');
  initRepo(repository); const target = resolveGitRepository(repository, storage); const store = new TaskStore(storage);
  const lock = new MeshFileLock(path.join(root, 'merge.lock')); let wakes = 0;
  const coordinator = new MergeCoordinator(store, storage, lock, () => { wakes++; });
  const control = new TaskControlService(store, undefined, undefined, storage, undefined, lock);
  const childProcess = require('child_process') as typeof import('child_process');
  const originalSpawn = childProcess.spawn; const pids: number[] = [];
  const helper = path.join(root, 'hold-git.js'); const signal = path.join(root, 'git-running.json');
  fs.writeFileSync(helper, `const cp=require('child_process'),fs=require('fs'); const child=cp.spawn(process.execPath,['-e','setInterval(()=>{},1000)'],{stdio:'ignore'}); fs.writeFileSync(process.env.MESH_GIT_HOLD_SIGNAL,JSON.stringify({pid:process.pid,child:child.pid})); setInterval(()=>{},1000);`);
  t.after(() => { (childProcess as any).spawn = originalSpawn; delete process.env.MESH_GIT_HOLD_SIGNAL; store.dispose();
    for (const pid of pids) try { process.kill(pid, 'SIGKILL'); } catch {}
    fs.rmSync(root, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 }); });
  for (const action of ['pause', 'delete'] as const) {
    const id = `thread_git_${action}`; const source = createTaskWorktree(target, id, storage);
    fs.writeFileSync(path.join(source.path, 'shared.txt'), `A ${action}\nmiddle\nbeta\n`);
    source.headCommit = commitTaskChanges(source, action); store.upsertTask(thread(id, source));
    let cancelled = false; store.on('changed', (tasks: DelegationThread[]) => {
      if (tasks.find((item) => item.threadId === id)?.mergeHistory?.some((entry) => entry.result === 'cancelled')) cancelled = true;
    });
    process.env.MESH_GIT_HOLD_SIGNAL = signal; try { fs.unlinkSync(signal); } catch {}
    let intercepted = false;
    (childProcess as any).spawn = (command: string, args: string[], options: any) => {
      if (!intercepted && command === gitExe) {
        intercepted = true;
        const node = process.execPath.replace(/\\/g, '/');
        return originalSpawn(command, ['-c', `alias.meshhold=!"${node}" "${helper.replace(/\\/g, '/')}"`, 'meshhold'], options);
      }
      return originalSpawn(command, args, options);
    };
    const merge = coordinator.mergeApproved(id); await waitFor(signal, 600);
    const held = JSON.parse(fs.readFileSync(signal, 'utf8')) as { pid: number; child: number };
    const gitPid = new TaskExecutionRegistry(storage).getOwner(id)!.childPid!; pids.push(gitPid, held.pid, held.child);
    const deletion = action === 'delete' ? control.deleteTask(id, 'discard', 'test', true) : undefined;
    if (action === 'pause') control.pauseTask(id, 'pause', 'test');
    assert.equal((await merge).status, 'stale');
    if (deletion) await deletion;
    for (const pid of [gitPid, held.pid, held.child]) await waitForProcessExit(pid);
    assert.equal(cancelled, true); assert.equal(wakes, 0);
    if (action === 'pause') {
      const saved = store.getTask(id)!; assert.equal(saved.status, 'paused');
      assert.equal(saved.mergeControl?.consecutiveRetries, undefined);
      assert.match(fs.readFileSync(saved.mergeHistory!.find((entry) => entry.phase === 'attempt')!.logPath!, 'utf8'), /\[cancelled\]/);
    } else assert.equal(store.getTask(id), undefined);
    assert.equal(git(repository, 'rev-parse', target.targetRef), target.baseCommit);
    (childProcess as any).spawn = originalSpawn;
  }
});

test('historical merge waiters cannot resume through a retired controller path', async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-pause-merge-waiter-'));
  const repository = path.join(root, 'repo'); const storage = path.join(root, 'ledger'); initRepo(repository);
  const target = resolveGitRepository(repository, storage); const source = createTaskWorktree(target, 'thread_waiter_pause', storage);
  fs.writeFileSync(path.join(source.path, 'shared.txt'), 'A waiter\nmiddle\nbeta\n'); source.headCommit = commitTaskChanges(source, 'candidate');
  const store = new TaskStore(storage); const detector = new AgentDetector(); const runner = new AutonomousRunner(detector);
  const controller = new ReworkController(store, new CallbackManager(detector, storage));
  const roles = new TaskRoleLock(storage); const role = roles.tryAcquire('thread_waiter_pause', 'reviewer')!;
  const coordinator = new MergeCoordinator(store, storage, new MeshFileLock(path.join(root, 'merge.lock')));
  const control = new TaskControlService(store, runner, undefined, storage);
  t.after(() => { roles.release(role); controller.dispose(); store.dispose(); fs.rmSync(root, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 }); });
  store.upsertTask(thread('thread_waiter_pause', source));
  const oldMerge = coordinator.mergeApproved('thread_waiter_pause');
  control.pauseTask('thread_waiter_pause', 'pause', 'test'); roles.release(role);
  await assert.rejects(controller.resumePausedTask('thread_waiter_pause'), /HISTORICAL_TASK_READ_ONLY/);
  assert.equal((await oldMerge).status, 'stale');
  assert.equal(git(repository, 'rev-parse', target.targetRef), target.baseCommit);
  assert.equal(store.getTask('thread_waiter_pause')!.status, 'paused');
  assert.equal(store.getTask('thread_waiter_pause')!.mergeHistory, undefined);
});
