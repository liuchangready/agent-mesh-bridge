import { test, type TestContext } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { spawn, spawnSync } from 'child_process';
import { createRequire } from 'module';
import { resolveGitRepository, createTaskWorktree, commitTaskChanges, gitOutput } from '../bridge/git-worktree';
import { buildPosixLockHelperCommand, MergeCoordinator, MeshFileLock, type MergeResult } from '../bridge/merge-coordinator';
import { TaskStore } from '../bridge/task-store';
import { DelegationThread } from '../bridge/types';
import { TaskControlService } from '../bridge/task-control';
import { MeshLockAcquisitionError, meshRepositoryMergeLockPath, meshTargetMergeLockPath, resolveGitMergeLockIdentity, verifyScopedRepositoryOwnerExitReceipt, type MeshLockHelperEvidence } from '../bridge/mesh-file-lock';
import { windowsMeshMutexName } from '../bridge/windows-process-helper';
import { TaskExecutionRegistry } from '../bridge/task-execution-registry';
import { collectDescendantsAsync, getProcessBirthId, probeProcessIdentity, sampleWindowsDescendantIdentities, setProcessProbeProvider, setWindowsDescendantSnapshotProvider, stopWindowsProcessIdentity, type ProcessProbeProvider } from '../bridge/platform';
import { killPidTree } from '../bridge/platform';
import { bindWindowsMergeJob, openWindowsMergeJob, spawnWindowsMergeJob } from '../bridge/windows-job';
import { requestWindowsMergeHost, windowsMergeHostStartupCount } from '../bridge/windows-merge-host';
import { enableTestMergeLockProtocol } from './merge-lock-fixture';
import { gitExe, git, initRepo, thread, waitFor, waitForExit, waitForProcessExit, waitForValidationStart } from './git-worktree-fixture';

test('Git lock domains canonicalize linked worktrees and aliases and key targets by full local ref', (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-lock-domain-'));
  const repo = path.join(root, 'repo');
  const linked = path.join(root, 'linked');
  const storage = path.join(root, 'bridge');
  fs.mkdirSync(repo);
  initRepo(repo);
  t.after(() => fs.rmSync(root, { recursive: true, force: true }));
  git(repo, 'worktree', 'add', '-b', 'linked-lock-test', linked, 'HEAD');
  const first = resolveGitMergeLockIdentity(repo);
  const second = resolveGitMergeLockIdentity(linked, first.commonDir);
  const alias = resolveGitMergeLockIdentity(path.join(repo, '.', '..', 'repo'), first.commonDir);
  assert.equal(first.commonDir, second.commonDir);
  assert.equal(first.commonDir, alias.commonDir);
  assert.equal(meshRepositoryMergeLockPath(storage, first.commonDir), meshRepositoryMergeLockPath(storage, second.commonDir));
  assert.equal(meshTargetMergeLockPath(storage, first.commonDir, 'refs/heads/release'), meshTargetMergeLockPath(storage, second.commonDir, 'refs/heads/release'));
  assert.notEqual(meshTargetMergeLockPath(storage, first.commonDir, 'refs/heads/release'), meshTargetMergeLockPath(storage, first.commonDir, 'refs/heads/main'));
  assert.throws(() => meshTargetMergeLockPath(storage, first.commonDir, 'release'), /full local branch ref/);
});

test('a held target lock blocks only the canonical same repo/ref domain', async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-lock-domain-acquire-'));
  const repo = path.join(root, 'repo');
  const linked = path.join(root, 'linked');
  fs.mkdirSync(repo);
  initRepo(repo);
  git(repo, 'worktree', 'add', '-b', 'linked-domain-test', linked, 'HEAD');
  t.after(() => fs.rmSync(root, { recursive: true, force: true, maxRetries: 10, retryDelay: 100 }));
  const common = resolveGitMergeLockIdentity(repo).commonDir;
  const linkedCommon = resolveGitMergeLockIdentity(linked).commonDir;
  const first = new MeshFileLock(meshTargetMergeLockPath(root, common, 'refs/heads/release'));
  const same = new MeshFileLock(meshTargetMergeLockPath(root, linkedCommon, 'refs/heads/release'));
  const otherRef = new MeshFileLock(meshTargetMergeLockPath(root, common, 'refs/heads/stable'));
  const otherRepo = path.join(root, 'second-repo');
  fs.mkdirSync(otherRepo);
  initRepo(otherRepo);
  const independent = new MeshFileLock(meshTargetMergeLockPath(root, resolveGitMergeLockIdentity(otherRepo).commonDir, 'refs/heads/release'));
  const release = await first.acquire();
  assert.ok(release);
  const blocked = await same.acquire(undefined, undefined, 2_000, true);
  assert.equal(blocked, undefined, 'linked worktree same-ref lock must contend');
  const refRelease = await otherRef.acquire(undefined, undefined, 2_000, true);
  const repoRelease = await independent.acquire(undefined, undefined, 2_000, true);
  assert.ok(refRelease, 'different ref in same repository must acquire independently');
  assert.ok(repoRelease, 'different repository must acquire independently');
  await independent.releaseAndConfirm(repoRelease);
  await otherRef.releaseAndConfirm(refRelease);
  await first.releaseAndConfirm(release);
});

test('repository owner evidence quarantines takeover until owner helper and protected subtree are confirmed exited', async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-repository-owner-quarantine-'));
  const commonDir = path.join(root, 'git-common');
  const otherCommonDir = path.join(root, 'other-git-common');
  fs.mkdirSync(commonDir); fs.mkdirSync(otherCommonDir);
  const storage = path.join(root, 'bridge');
  const domain = { kind: 'repository' as const, commonDir };
  const lockPath = meshRepositoryMergeLockPath(storage, commonDir);
  const deliveryTarget = { branch: 'release', ref: 'refs/heads/release', repositoryPath: commonDir };
  const ownerIdentity = { threadId: 'thread_repository_quarantine', runId: 'run_repository_quarantine',
    operationId: 'operation_repository_quarantine', generation: 1, deliveryTarget, lockDomain: domain };
  const ownerContext = { threadId: ownerIdentity.threadId, runId: ownerIdentity.runId,
    operationId: ownerIdentity.operationId, generation: 1, deliveryTarget, purpose: 'merge' as const };
  const child = spawn(process.execPath, ['-e', 'setInterval(()=>{},1000)'], { stdio: 'ignore', windowsHide: true, detached: process.platform !== 'win32' });
  const childBirthId = child.pid ? getProcessBirthId(child.pid) : undefined;
  const first = new MeshFileLock(lockPath, domain);
  const successor = new MeshFileLock(lockPath, domain);
  const independentDomain = { kind: 'repository' as const, commonDir: otherCommonDir };
  const independent = new MeshFileLock(meshRepositoryMergeLockPath(storage, otherCommonDir), independentDomain);
  let releaseFirst: (() => void) | undefined;
  let releaseIndependent: (() => void) | undefined;
  t.after(async () => {
    if (child.exitCode === null && child.signalCode === null) child.kill();
    if (releaseFirst) await first.releaseAndConfirm(releaseFirst, 1_000).catch(() => false);
    if (releaseIndependent) await independent.releaseAndConfirm(releaseIndependent).catch(() => false);
    fs.rmSync(root, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
  });
  releaseFirst = await first.acquire(undefined, undefined, undefined, true, false, ownerIdentity, ownerContext);
  assert.ok(releaseFirst); assert.ok(child.pid && childBirthId);
  if (process.platform === 'win32') {
    const channel = first.getActiveHelperEvidence()!.channelPath;
    const staleMarker = channel + '.tree.' + child.pid + '.bound';
    fs.writeFileSync(staleMarker, 'binding for a previous process with this PID');
    assert.equal(await first.attachChildPid(child.pid, undefined, childBirthId), childBirthId);
    assert.equal(fs.readFileSync(staleMarker, 'utf8'), 'binding for a previous process with this PID');
  } else {
    assert.equal(await first.attachChildPid(child.pid, undefined, childBirthId), childBirthId);
  }
  const ownerFile = `${lockPath}.owner.json`;
  const owner = JSON.parse(fs.readFileSync(ownerFile, 'utf8'));
  const helperEvidence = first.getActiveHelperEvidence();
  assert.ok(helperEvidence);
  assert.equal(owner.protectedTrees[0].pid, child.pid);
  assert.equal(owner.protectedTrees[0].birthId, childBirthId);
  assert.equal(owner.protectedTrees[0].state, 'bound');
  assert.equal(owner.protectedChildren.length, 2, 'the owner retains the root identity and the helper tracks its Job guardian');
  process.kill(owner.helperPid, process.platform === 'win32' ? 'SIGTERM' : 'SIGKILL');
  const helperDeadline = Date.now() + 15_000;
  while (probeProcessIdentity(owner.helperPid, owner.helperBirthId) !== 'exited' && Date.now() < helperDeadline) await new Promise((resolve) => setTimeout(resolve, 25));
  assert.equal(probeProcessIdentity(owner.helperPid, owner.helperBirthId), 'exited');
  assert.equal(probeProcessIdentity(child.pid, childBirthId), 'alive');

  await assert.rejects(successor.acquire(undefined, undefined, 5_000, true, false,
    { ...ownerIdentity, runId: 'successor-run', operationId: 'successor-operation', generation: 2 },
    { ...ownerContext, runId: 'successor-run', operationId: 'successor-operation', generation: 2 }),
  /repository lock domain is quarantined/i);
  assert.equal(await first.releaseAndConfirm(releaseFirst, 1_000), false, 'helper exit is insufficient while the protected child remains alive');
  assert.equal(first.confirmHelperExit(helperEvidence), false, 'repository cleanup recovery requires the same full tree proof');
  assert.equal(fs.existsSync(ownerFile), true);

  releaseIndependent = await independent.acquire(undefined, undefined, undefined, true, false,
    { ...ownerIdentity, threadId: 'thread_other_repo', runId: 'run_other_repo', operationId: 'operation_other_repo', lockDomain: independentDomain,
      deliveryTarget: { ...deliveryTarget, repositoryPath: otherCommonDir } },
    { threadId: 'thread_other_repo', runId: 'run_other_repo', operationId: 'operation_other_repo', generation: 1,
      deliveryTarget: { ...deliveryTarget, repositoryPath: otherCommonDir }, purpose: 'merge' });
  assert.ok(releaseIndependent, 'a quarantined repository does not block an independent repository');
  assert.equal(await independent.releaseAndConfirm(releaseIndependent), true);

  child.kill();
  const childDeadline = Date.now() + 15_000;
  while (probeProcessIdentity(child.pid, childBirthId) !== 'exited' && Date.now() < childDeadline) await new Promise((resolve) => setTimeout(resolve, 25));
  assert.equal(probeProcessIdentity(child.pid, childBirthId), 'exited');
  const recovered = await successor.acquire(undefined, undefined, 5_000, true, false,
    { ...ownerIdentity, runId: 'recovery-run', operationId: 'recovery-operation', generation: 3 },
    { ...ownerContext, runId: 'recovery-run', operationId: 'recovery-operation', generation: 3, purpose: 'recovery' });
  assert.ok(recovered, 'same-domain takeover requires exact predecessor helper and subtree exit proof');
  assert.equal(await successor.releaseAndConfirm(recovered), true);
  assert.equal(JSON.parse(fs.readFileSync(ownerFile, 'utf8')).releaseRequested, true,
    'the final confirmed repository owner remains as durable domain/recovery evidence');
});

for (const unknownRole of ['descendant', 'guardian', 'helper'] as const) test(`Windows repository takeover retains witnessed ${unknownRole} exit after its PID becomes unknown`, { skip: process.platform !== 'win32' }, async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-repository-witness-takeover-'));
  const commonDir = path.join(root, 'common'); fs.mkdirSync(commonDir);
  const storage = path.join(root, 'bridge');
  const domain = { kind: 'repository' as const, commonDir };
  const lockPath = meshRepositoryMergeLockPath(storage, commonDir);
  const deliveryTarget = { branch: 'main', ref: 'refs/heads/main', repositoryPath: commonDir };
  const identity = { threadId: 'thread_witness', runId: 'run_witness', operationId: 'op_witness', generation: 1, deliveryTarget, lockDomain: domain };
  const context = { threadId: identity.threadId, runId: identity.runId, operationId: identity.operationId, generation: 1, deliveryTarget, purpose: 'merge' as const };
  const gate = path.join(root, 'gate'); const descendantFile = path.join(root, 'descendant.pid');
  const script = `const fs=require('fs'),{spawn}=require('child_process');const t=setInterval(()=>{if(!fs.existsSync(${JSON.stringify(gate)}))return;clearInterval(t);const c=spawn(process.execPath,['-e','setInterval(()=>{},1000)'],{stdio:'ignore',windowsHide:true});fs.writeFileSync(${JSON.stringify(descendantFile)},String(c.pid));},10);`;
  const child = spawn(process.execPath, ['-e', script], { windowsHide: true, stdio: 'ignore' });
  const owner = new MeshFileLock(lockPath, domain); const successor = new MeshFileLock(lockPath, domain);
  let release: (() => void) | undefined; let next: (() => void) | undefined;
  let descendantPid = 0; let descendantBirth: string | undefined;
  t.after(async () => {
    setProcessProbeProvider(undefined);
    if (descendantPid && descendantBirth) stopWindowsProcessIdentity(descendantPid, descendantBirth);
    if (child.exitCode === null) child.kill();
    if (release) await owner.releaseAndConfirm(release, 1_000).catch(() => false);
    if (next) await successor.releaseAndConfirm(next, 1_000).catch(() => false);
    fs.rmSync(root, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
  });
  assert.ok(child.pid); const rootBirth = getProcessBirthId(child.pid); assert.ok(rootBirth);
  release = await owner.acquire(undefined, undefined, 10_000, true, false, identity, context); assert.ok(release);
  await owner.attachChildPid(child.pid, undefined, rootBirth);
  fs.writeFileSync(gate, 'start'); await waitFor(descendantFile, 300);
  descendantPid = Number(fs.readFileSync(descendantFile, 'utf8')); descendantBirth = getProcessBirthId(descendantPid); assert.ok(descendantBirth);
  const ownerFile = `${lockPath}.owner.json`; const deadline = Date.now() + 15_000;
  while (Date.now() < deadline && !JSON.parse(fs.readFileSync(ownerFile, 'utf8')).protectedChildren.some((item: any) => item.pid === descendantPid && item.birthId === descendantBirth)) await new Promise(resolve => setTimeout(resolve, 25));
  assert.ok(JSON.parse(fs.readFileSync(ownerFile, 'utf8')).protectedChildren.some((item: any) => item.pid === descendantPid && item.birthId === descendantBirth));
  const registeredOwner = JSON.parse(fs.readFileSync(ownerFile, 'utf8'));
  const registeredChild = registeredOwner.protectedChildren.find((item: any) => item.pid === descendantPid && item.birthId === descendantBirth);
  assert.equal(registeredChild?.witnessedBy?.guardianPid, registeredOwner.protectedTrees[0].guardianPid);
  assert.equal(registeredChild?.witnessedBy?.guardianBirthId, registeredOwner.protectedTrees[0].guardianBirthId);
  assert.equal(registeredChild?.witnessedBy?.jobName, registeredOwner.protectedTrees[0].jobName);
  const originalHelper = owner.getActiveHelperEvidence(); assert.ok(originalHelper);
  const releasing = owner.releaseAndConfirm(release, 20_000);
  await new Promise(resolve => setTimeout(resolve, 200));
  assert.equal(stopWindowsProcessIdentity(descendantPid, descendantBirth), true);
  child.kill(); await waitForExit(child);
  assert.equal(await releasing, true, fs.readFileSync(ownerFile, 'utf8')); release = undefined;
  const proofNames = fs.readdirSync(path.dirname(lockPath)).filter(name => name.startsWith('guardian-') && name.endsWith('.proof'));
  assert.ok(proofNames.length > 0, 'the production guardian must publish a durable exit proof');
  const releasedOwner = JSON.parse(fs.readFileSync(ownerFile, 'utf8'));
  const targetPid = unknownRole === 'guardian' ? registeredOwner.protectedTrees[0].guardianPid : unknownRole === 'helper' ? originalHelper.pid : descendantPid;
  const targetBirth = unknownRole === 'guardian' ? registeredOwner.protectedTrees[0].guardianBirthId : unknownRole === 'helper' ? originalHelper.birthId : descendantBirth;
  const provider: ProcessProbeProvider = (pid, birthId) => {
    if (pid === targetPid && birthId === targetBirth) return 'unknown';
    setProcessProbeProvider(undefined);
    try { return probeProcessIdentity(pid, birthId); } finally { setProcessProbeProvider(provider); }
  };
  setProcessProbeProvider(provider);
  assert.equal(verifyScopedRepositoryOwnerExitReceipt(releasedOwner, lockPath, domain).confirmed, true,
    `confirmed ${unknownRole} exit remains valid when its PID later becomes unknown`);
  if (unknownRole !== 'descendant') {
    const witnessName = fs.readdirSync(path.dirname(lockPath)).find(name => name.startsWith('exit-witness-') && name.endsWith('.exited') &&
      fs.readFileSync(path.join(path.dirname(lockPath), name), 'utf8').startsWith(`${targetPid}:${targetBirth}|`));
    assert.ok(witnessName, 'the independently observed exact exit is durable');
    const witnessPath = path.join(path.dirname(lockPath), witnessName);
    const witnessText = fs.readFileSync(witnessPath, 'utf8');
    fs.unlinkSync(witnessPath);
    assert.equal(verifyScopedRepositoryOwnerExitReceipt(releasedOwner, lockPath, domain).confirmed, false, 'missing process exit evidence is rejected');
    fs.writeFileSync(witnessPath, witnessText + 'mismatched');
    assert.equal(verifyScopedRepositoryOwnerExitReceipt(releasedOwner, lockPath, domain).confirmed, false, 'mismatched process exit evidence is rejected');
    fs.writeFileSync(witnessPath, witnessText);
  }
  const proofPath = path.join(path.dirname(lockPath), proofNames[0]);
  const proofText = fs.readFileSync(proofPath, 'utf8');
  fs.unlinkSync(proofPath);
  await assert.rejects(successor.acquire(undefined, undefined, 5_000, true, false,
    { ...identity, runId: 'missing_proof', operationId: 'missing_proof_op', generation: 2 },
    { ...context, runId: 'missing_proof', operationId: 'missing_proof_op', generation: 2 }), /proof|receipt|quarantined/i);
  fs.writeFileSync(proofPath, proofText);
  const wrongProof = JSON.parse(proofText); wrongProof.seal = '{}'; fs.writeFileSync(proofPath, JSON.stringify(wrongProof));
  await assert.rejects(successor.acquire(undefined, undefined, 5_000, true, false,
    { ...identity, runId: 'mismatched_proof', operationId: 'mismatched_proof_op', generation: 2 },
    { ...context, runId: 'mismatched_proof', operationId: 'mismatched_proof_op', generation: 2 }), /proof|receipt|quarantined/i);
  fs.writeFileSync(proofPath, proofText);
  const originalOwnerText = fs.readFileSync(ownerFile, 'utf8');
  const missingChild = JSON.parse(originalOwnerText);
  missingChild.protectedChildren = missingChild.protectedChildren.filter((item: any) => item.pid !== descendantPid);
  fs.writeFileSync(ownerFile, JSON.stringify(missingChild));
  await assert.rejects(successor.acquire(undefined, undefined, 5_000, true, false,
    { ...identity, runId: 'missing_child', operationId: 'missing_child_op', generation: 2 },
    { ...context, runId: 'missing_child', operationId: 'missing_child_op', generation: 2 }), /proof|receipt|quarantined/i);
  fs.writeFileSync(ownerFile, originalOwnerText);
  next = await successor.acquire(undefined, undefined, 5_000, true, false,
    { ...identity, runId: 'successor_run', operationId: 'successor_op', generation: 2 },
    { ...context, runId: 'successor_run', operationId: 'successor_op', generation: 2 });
  assert.ok(next, 'a durable exact-process exit witness must survive later PID reuse');
  assert.equal(owner.confirmHelperExit(originalHelper), true, 'the predecessor proof remains usable after the successor acquires');
  const successorRecord = JSON.parse(fs.readFileSync(ownerFile, 'utf8'));
  assert.ok(successorRecord.predecessorReceipt);
  assert.equal(verifyScopedRepositoryOwnerExitReceipt({ ...successorRecord.predecessorReceipt, version: 1, lockPath }, lockPath, domain).confirmed, true,
    'the read-only shared verifier accepts the same predecessor proof');
  for (const name of proofNames) assert.ok(fs.existsSync(path.join(path.dirname(lockPath), name)), 'helper cleanup and successor acquisition retain the proof');
});

test('Windows repository registers a late Job descendant while release drains', { skip: process.platform !== 'win32' }, async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-repository-late-descendant-'));
  const commonDir = path.join(root, 'common'); fs.mkdirSync(commonDir);
  const domain = { kind: 'repository' as const, commonDir };
  const target = { branch: 'main', ref: 'refs/heads/main', repositoryPath: commonDir };
  const identity = { threadId: 'thread_late_child', runId: 'run_late_child', operationId: 'op_late_child', generation: 1, deliveryTarget: target, lockDomain: domain };
  const context = { threadId: identity.threadId, runId: identity.runId, operationId: identity.operationId, generation: 1, deliveryTarget: target, purpose: 'merge' as const };
  const lockPath = meshRepositoryMergeLockPath(path.join(root, 'bridge'), commonDir);
  const gate = path.join(root, 'spawn'); const childFile = path.join(root, 'child.pid');
  const script = `const fs=require('fs'),{spawn}=require('child_process');const timer=setInterval(()=>{if(!fs.existsSync(${JSON.stringify(gate)}))return;clearInterval(timer);const c=spawn(process.execPath,['-e','setInterval(()=>{},1000)'],{stdio:'ignore',windowsHide:true});fs.writeFileSync(${JSON.stringify(childFile)},String(c.pid));},10);`;
  const parent = spawn(process.execPath, ['-e', script], { windowsHide: true, stdio: 'ignore' });
  const owner = new MeshFileLock(lockPath, domain); const successor = new MeshFileLock(lockPath, domain);
  let release: (() => void) | undefined; let childPid = 0; let childBirth: string | undefined;
  t.after(async () => {
    if (childPid && childBirth) stopWindowsProcessIdentity(childPid, childBirth);
    if (parent.exitCode === null) parent.kill();
    if (release) await owner.releaseAndConfirm(release, 1_000).catch(() => false);
    fs.rmSync(root, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
  });
  assert.ok(parent.pid); const birth = getProcessBirthId(parent.pid); assert.ok(birth);
  release = await owner.acquire(undefined, undefined, 10_000, true, false, identity, context); assert.ok(release);
  await owner.attachChildPid(parent.pid, undefined, birth);
  const helper = owner.getActiveHelperEvidence(); assert.ok(helper);
  const releasing = owner.releaseAndConfirm(release, 20_000);
  await new Promise(resolve => setTimeout(resolve, 200));
  fs.writeFileSync(gate, 'spawn during drain'); await waitFor(childFile, 300);
  childPid = Number(fs.readFileSync(childFile, 'utf8')); childBirth = getProcessBirthId(childPid); assert.ok(childBirth);
  const deadline = Date.now() + 10_000;
  let record = JSON.parse(fs.readFileSync(lockPath + '.owner.json', 'utf8'));
  while (!record.protectedChildren.some((child: any) => child.pid === childPid && child.birthId === childBirth && child.witnessedBy) && Date.now() < deadline) {
    await new Promise(resolve => setTimeout(resolve, 25));
    record = JSON.parse(fs.readFileSync(lockPath + '.owner.json', 'utf8'));
  }
  assert.equal(record.runIdentity.runId, identity.runId);
  assert.equal(record.runIdentity.operationId, identity.operationId);
  const jobName = record.protectedTrees[0].jobName;
  const host = path.resolve(__dirname, '../../bin/agent-bridge-windows-job.exe');
  assert.equal(spawnSync(host, ['--query-tree-member', jobName, String(childPid), childBirth], { windowsHide: true }).status, 0,
    'the late child is a member of this exact repository Job');
  assert.ok(record.protectedChildren.some((child: any) => child.pid === childPid && child.birthId === childBirth && child.witnessedBy),
    'the guardian acknowledged the late child before the final scan');
  await new Promise(resolve => setTimeout(resolve, 200));
  assert.equal(probeProcessIdentity(childPid, childBirth), 'alive', 'the late child remains alive during the sealed release');
  assert.equal(spawnSync(host, ['--query-tree', jobName], { windowsHide: true }).status, 3, 'the Job remains nonempty while the late child lives');
  assert.equal(fs.readdirSync(path.dirname(lockPath)).some(name => name.startsWith('guardian-') && name.endsWith('.proof')), false,
    'the late Job member must exit before the guardian publishes its handle receipt');
  assert.equal(stopWindowsProcessIdentity(childPid, childBirth), true);
  parent.kill(); await waitForExit(parent);
  assert.equal(await releasing, true, `release completes only after the late child exits and is sealed: ${fs.readFileSync(lockPath + '.owner.json', 'utf8')}`); release = undefined;
  const next = await successor.acquire(undefined, undefined, 5_000, true, false,
    { ...identity, runId: 'successor', operationId: 'successor_op', generation: 2 },
    { ...context, runId: 'successor', operationId: 'successor_op', generation: 2 });
  assert.ok(next);
  assert.equal(await successor.releaseAndConfirm(next), true);
});

test('Windows repository guardian remains available after root exit until owner release', { skip: process.platform !== 'win32' }, async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-late-repository-release-'));
  const commonDir = path.join(root, 'common'); fs.mkdirSync(commonDir);
  const domain = { kind: 'repository' as const, commonDir };
  const deliveryTarget = { branch: 'main', ref: 'refs/heads/main', repositoryPath: commonDir };
  const identity = { threadId: 'thread_late_release', runId: 'run_late_release', operationId: 'op_late_release', generation: 1, deliveryTarget, lockDomain: domain };
  const context = { threadId: identity.threadId, runId: identity.runId, operationId: identity.operationId, generation: 1, deliveryTarget, purpose: 'merge' as const };
  const lockPath = meshRepositoryMergeLockPath(path.join(root, 'bridge'), commonDir);
  const lock = new MeshFileLock(lockPath, domain);
  const ready = path.join(root, 'root-ready');
  const child = spawn(process.execPath, ['-e', `require('fs').writeFileSync(${JSON.stringify(ready)},'ready');setInterval(()=>{},1000)`], { windowsHide: true, stdio: 'ignore' });
  assert.ok(child.pid); const birth = getProcessBirthId(child.pid); assert.ok(birth);
  let release: (() => void) | undefined;
  t.after(async () => {
    if (child.exitCode === null) child.kill();
    if (release) await lock.releaseAndConfirm(release, 2_000).catch(() => false);
    fs.rmSync(root, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
  });
  await waitFor(ready, 300);
  release = await lock.acquire(undefined, undefined, 10_000, true, false, identity, context); assert.ok(release);
  await lock.attachChildPid(child.pid, undefined, birth);
  const helper = lock.getActiveHelperEvidence(); assert.ok(helper);
  const ownerFile = lockPath + '.owner.json';
  const initial = JSON.parse(fs.readFileSync(ownerFile, 'utf8'));
  const tree = initial.protectedTrees[0]; assert.ok(tree?.guardianPid && tree?.guardianBirthId);
  const lease = (lock as any).activeLease;
  (lock as any).stopProtectedTreeWatcher(lease);
  while (lease.protectedTreeScanActive) await new Promise(resolve => setTimeout(resolve, 25));
  assert.equal(JSON.parse(fs.readFileSync(ownerFile, 'utf8')).pendingProtectedChildren.length, 0);
  child.kill(); await waitForExit(child);
  await new Promise(resolve => setTimeout(resolve, 500));
  const beforeRelease = JSON.parse(fs.readFileSync(ownerFile, 'utf8'));
  assert.equal(beforeRelease.releaseRequested, false);
  assert.equal(fs.existsSync(helper.channelPath + '.release'), false);
  assert.equal(probeProcessIdentity(tree.guardianPid, tree.guardianBirthId), 'alive', 'the exact guardian must retain its process handles until the owner seals the tree');
  assert.equal(await lock.releaseAndConfirm(release, 20_000), true, fs.readFileSync(ownerFile, 'utf8')); release = undefined;
});

test('Windows repository owner exit before seal drains its guardian without creating proof', { skip: process.platform !== 'win32' }, async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-owner-gone-before-seal-'));
  const commonDir = path.join(root, 'common'); fs.mkdirSync(commonDir);
  const storage = path.join(root, 'bridge'); const domain = { kind: 'repository' as const, commonDir };
  const lockPath = meshRepositoryMergeLockPath(storage, commonDir); const ready = path.join(root, 'owner.ready');
  const deliveryTarget = { branch: 'main', ref: 'refs/heads/main', repositoryPath: commonDir };
  const identity = { threadId: 'thread_owner_gone', runId: 'run_owner_gone', operationId: 'op_owner_gone', generation: 1, deliveryTarget, lockDomain: domain };
  const context = { threadId: identity.threadId, runId: identity.runId, operationId: identity.operationId, generation: 1, deliveryTarget, purpose: 'merge' as const };
  const child = spawn(process.execPath, ['-e', 'setInterval(()=>{},1000)'], { windowsHide: true, stdio: 'ignore' });
  assert.ok(child.pid); const birth = getProcessBirthId(child.pid); assert.ok(birth);
  const source = `const fs=require('fs');const {MeshFileLock}=require(process.argv[1]);const a=JSON.parse(process.argv[2]);const lock=new MeshFileLock(a.lockPath,a.domain);(async()=>{const release=await lock.acquire(undefined,undefined,10000,true,false,a.identity,a.context);if(!release)throw Error('no lock');await lock.attachChildPid(a.pid,undefined,a.birth);fs.writeFileSync(a.ready,JSON.stringify({helper:lock.getActiveHelperEvidence()}));setInterval(()=>{},1000)})().catch(e=>{fs.writeFileSync(a.ready,JSON.stringify({error:String(e)}));process.exitCode=1})`;
  const owner = spawn(process.execPath, ['-e', source, require.resolve('../bridge/mesh-file-lock'), JSON.stringify({ lockPath, domain, identity, context, pid: child.pid, birth, ready })], { windowsHide: true, stdio: 'ignore' });
  assert.ok(owner.pid); const ownerBirth = getProcessBirthId(owner.pid); assert.ok(ownerBirth);
  let tree: any; let helper: MeshLockHelperEvidence | undefined;
  t.after(async () => {
    if (owner.exitCode === null) stopWindowsProcessIdentity(owner.pid!, ownerBirth!);
    if (child.exitCode === null) child.kill();
    if (tree?.guardianPid && tree?.guardianBirthId && probeProcessIdentity(tree.guardianPid, tree.guardianBirthId) === 'alive') stopWindowsProcessIdentity(tree.guardianPid, tree.guardianBirthId);
    if (helper?.pid && helper.birthId && probeProcessIdentity(helper.pid, helper.birthId) === 'alive') stopWindowsProcessIdentity(helper.pid, helper.birthId);
    fs.rmSync(root, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
  });
  await waitFor(ready, 1000);
  const info = JSON.parse(fs.readFileSync(ready, 'utf8')); assert.equal(info.error, undefined); helper = info.helper; assert.ok(helper?.pid && helper.birthId);
  const record = JSON.parse(fs.readFileSync(lockPath + '.owner.json', 'utf8')); tree = record.protectedTrees[0];
  assert.ok(tree?.guardianPid && tree.guardianBirthId);
  assert.equal(stopWindowsProcessIdentity(owner.pid, ownerBirth), true);
  assert.equal(probeProcessIdentity(tree.guardianPid, tree.guardianBirthId), 'alive', 'guardian retains the live root after owner exit');
  child.kill(); await waitForExit(child);
  const deadline = Date.now() + 15_000;
  while (Date.now() < deadline && (probeProcessIdentity(tree.guardianPid, tree.guardianBirthId) !== 'exited' || probeProcessIdentity(helper.pid!, helper.birthId!) !== 'exited')) await new Promise(resolve => setTimeout(resolve, 25));
  assert.equal(probeProcessIdentity(tree.guardianPid, tree.guardianBirthId), 'exited');
  assert.equal(probeProcessIdentity(helper.pid, helper.birthId), 'exited', 'helper must not wait permanently for an unsealed guardian');
  assert.equal(fs.readdirSync(path.dirname(lockPath)).some(name => name.startsWith('guardian-') && name.endsWith('.proof')), false);
  const successor = new MeshFileLock(lockPath, domain);
  await assert.rejects(successor.acquire(undefined, undefined, 5_000, true, false,
    { ...identity, runId: 'next_run', operationId: 'next_op', generation: 2 },
    { ...context, runId: 'next_run', operationId: 'next_op', generation: 2 }), /proof|receipt|quarantined/i);
});

test('Windows repository guardian crash cannot authorize takeover without its exit proof', { skip: process.platform !== 'win32' }, async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-required-guardian-proof-'));
  const commonDir = path.join(root, 'common'); fs.mkdirSync(commonDir);
  const domain = { kind: 'repository' as const, commonDir };
  const deliveryTarget = { branch: 'main', ref: 'refs/heads/main', repositoryPath: commonDir };
  const identity = { threadId: 'thread_required_proof', runId: 'run_required_proof', operationId: 'op_required_proof', generation: 1, deliveryTarget, lockDomain: domain };
  const context = { threadId: identity.threadId, runId: identity.runId, operationId: identity.operationId, generation: 1, deliveryTarget, purpose: 'merge' as const };
  const lockPath = meshRepositoryMergeLockPath(path.join(root, 'bridge'), commonDir);
  const lock = new MeshFileLock(lockPath, domain);
  const child = spawn(process.execPath, ['-e', 'setInterval(()=>{},1000)'], { windowsHide: true, stdio: 'ignore' });
  assert.ok(child.pid); const birth = getProcessBirthId(child.pid); assert.ok(birth);
  let release: (() => void) | undefined;
  t.after(async () => {
    setProcessProbeProvider(undefined);
    if (child.exitCode === null) child.kill();
    if (release) await lock.releaseAndConfirm(release, 1_000).catch(() => false);
    fs.rmSync(root, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
  });
  release = await lock.acquire(undefined, undefined, 10_000, true, false, identity, context); assert.ok(release);
  await lock.attachChildPid(child.pid, undefined, birth);
  const ownerFile = lockPath + '.owner.json';
  const admitted = JSON.parse(fs.readFileSync(ownerFile, 'utf8'));
  assert.equal(admitted.guardianExitProofProtocol, 'guardian-exit-v1', 'the requirement is durable before the start gate can be opened');
  const tree = admitted.protectedTrees[0];
  const lease = (lock as any).activeLease; (lock as any).stopProtectedTreeWatcher(lease);
  while (lease.protectedTreeScanActive) await new Promise(resolve => setTimeout(resolve, 25));
  assert.equal(stopWindowsProcessIdentity(tree.guardianPid, tree.guardianBirthId), true, 'the exact guardian is stopped before sealing');
  assert.equal(probeProcessIdentity(child.pid, birth), 'alive', 'the root is still live when the guardian is stopped');
  child.kill(); await waitForExit(child);
  const deadline = Date.now() + 15_000;
  while (Date.now() < deadline && probeProcessIdentity(tree.guardianPid, tree.guardianBirthId) !== 'exited') await new Promise(resolve => setTimeout(resolve, 25));
  assert.equal(probeProcessIdentity(tree.guardianPid, tree.guardianBirthId), 'exited');
  const query = spawnSync(path.resolve(__dirname, '../../bin/agent-bridge-windows-job.exe'), ['--query-tree', tree.jobName], { windowsHide: true });
  assert.ok(query.status === 0 || query.status === 2, 'the real Job is empty or absent');
  const captured = JSON.parse(fs.readFileSync(ownerFile, 'utf8'));
  captured.releaseRequested = true;
  delete captured.protectedTreeScanError;
  delete captured.protectedTreeScanFailureScope;
  delete captured.protectedTreeScanGaps;
  delete captured.protectedTreeUnscopedScanError;
  delete captured.protectedTreeProbeFailure;
  captured.pendingProtectedChildren = [];
  setProcessProbeProvider(() => 'exited');
  const historical = { ...captured }; delete historical.guardianExitProofProtocol; delete historical.processExitWitnessProtocol;
  assert.equal(verifyScopedRepositoryOwnerExitReceipt(historical, lockPath, domain).confirmed, true, 'the old rule would accept these exited probes');
  const result = verifyScopedRepositoryOwnerExitReceipt(captured, lockPath, domain);
  assert.equal(result.confirmed, false);
  assert.match(result.reason || '', /guardian exit proof/i);
  setProcessProbeProvider(undefined);
  assert.equal(await lock.releaseAndConfirm(release, 15_000), false, 'the exact lease cannot report a confirmed release without the proof');
  const successor = new MeshFileLock(lockPath, domain);
  try {
    const next = await successor.acquire(undefined, undefined, 5_000, true, false,
      { ...identity, runId: 'next_run', operationId: 'next_op', generation: 2 },
      { ...context, runId: 'next_run', operationId: 'next_op', generation: 2 });
    assert.equal(next, undefined, 'the still-held lock must not admit a successor');
  } catch (error) { assert.match(String((error as Error)?.message || error), /guardian exit proof|quarantined/i); }
});

test('Windows repository release waits for an admitted registration and rejects late attachment', { skip: process.platform !== 'win32' }, async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-repository-registration-close-'));
  const commonDir = path.join(root, 'common'); fs.mkdirSync(commonDir);
  const domain = { kind: 'repository' as const, commonDir };
  const deliveryTarget = { branch: 'main', ref: 'refs/heads/main', repositoryPath: commonDir };
  const identity = { threadId: 'thread_registration_close', runId: 'run_registration_close', operationId: 'op_registration_close', generation: 1, deliveryTarget, lockDomain: domain };
  const context = { threadId: identity.threadId, runId: identity.runId, operationId: identity.operationId, generation: 1, deliveryTarget, purpose: 'merge' as const };
  const lock = new MeshFileLock(meshRepositoryMergeLockPath(path.join(root, 'bridge'), commonDir), domain);
  const ready = path.join(root, 'root-ready');
  const child = spawn(process.execPath, ['-e', `require('fs').writeFileSync(${JSON.stringify(ready)},'ready');setInterval(()=>{},1000)`], { windowsHide: true, stdio: 'ignore' });
  assert.ok(child.pid); const birth = getProcessBirthId(child.pid); assert.ok(birth);
  let release: (() => void) | undefined;
  t.after(async () => {
    if (child.exitCode === null) child.kill();
    if (release) await lock.releaseAndConfirm(release, 1_000).catch(() => false);
    fs.rmSync(root, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
  });
  await waitFor(ready, 300);
  release = await lock.acquire(undefined, undefined, 10_000, true, false, identity, context); assert.ok(release);
  const evidence = lock.getActiveHelperEvidence(); assert.ok(evidence);
  let resume!: () => void;
  const barrier = new Promise<void>(resolve => { resume = resolve; });
  const internal = lock as any;
  const original = internal.attachChildPidInLease.bind(lock);
  internal.attachChildPidInLease = async (...args: any[]) => { await barrier; return original(...args); };
  const registering = lock.attachChildPid(child.pid, undefined, birth);
  const releasing = lock.releaseAndConfirm(release, 20_000); release = undefined;
  await assert.rejects(lock.attachChildPid(child.pid, undefined, birth), /closing.*not admitted/i);
  assert.equal(fs.existsSync(evidence.channelPath + '.release'), false, 'helper release is not signalled while an admitted registration is pending');
  resume();
  assert.equal(await registering, birth);
  const lease = (lock as any).closingRepositoryLease;
  (lock as any).stopProtectedTreeWatcher(lease);
  while (lease.protectedTreeScanActive) await new Promise(resolve => setTimeout(resolve, 25));
  assert.equal(JSON.parse(fs.readFileSync(lease.ownerFile, 'utf8')).pendingProtectedChildren.length, 0);
  child.kill(); await waitForExit(child);
  assert.equal(await releasing, true, fs.readFileSync(meshRepositoryMergeLockPath(path.join(root, 'bridge'), commonDir) + '.owner.json', 'utf8'));
});

test('Windows repository release waits for a scan already committing its owner record', { skip: process.platform !== 'win32' }, async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-repository-scan-close-'));
  const commonDir = path.join(root, 'common'); fs.mkdirSync(commonDir);
  const domain = { kind: 'repository' as const, commonDir };
  const deliveryTarget = { branch: 'main', ref: 'refs/heads/main', repositoryPath: commonDir };
  const identity = { threadId: 'thread_scan_close', runId: 'run_scan_close', operationId: 'op_scan_close', generation: 1, deliveryTarget, lockDomain: domain };
  const context = { threadId: identity.threadId, runId: identity.runId, operationId: identity.operationId, generation: 1, deliveryTarget, purpose: 'merge' as const };
  const lockPath = meshRepositoryMergeLockPath(path.join(root, 'bridge'), commonDir);
  const lock = new MeshFileLock(lockPath, domain);
  let release = await lock.acquire(undefined, undefined, 10_000, true, false, identity, context); assert.ok(release);
  t.after(async () => {
    if (release) await lock.releaseAndConfirm(release, 1_000).catch(() => false);
    fs.rmSync(root, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
  });
  const internal = lock as any; const lease = internal.activeLease;
  internal.stopProtectedTreeWatcher(lease);
  lease.protectedTreeScanActive = true;
  const helper = lock.getActiveHelperEvidence(); assert.ok(helper);
  const releasing = lock.releaseAndConfirm(release, 15_000); release = undefined;
  assert.equal(fs.existsSync(helper.channelPath + '.release'), false, 'helper stays locked while the current scan is unfinished');
  const ownerFile = lockPath + '.owner.json';
  const pending = JSON.parse(fs.readFileSync(ownerFile, 'utf8')); pending.testScanCommitted = true;
  fs.writeFileSync(ownerFile, JSON.stringify(pending));
  lease.protectedTreeScanActive = false;
  assert.equal(await releasing, true);
  const settled = JSON.parse(fs.readFileSync(ownerFile, 'utf8'));
  assert.equal(settled.testScanCommitted, true);
  assert.equal(settled.releaseRequested, true);
});

test('Windows repository release retries the exact closing lease after a transient scan error', { skip: process.platform !== 'win32' }, async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-repository-release-retry-'));
  const commonDir = path.join(root, 'common'); fs.mkdirSync(commonDir);
  const domain = { kind: 'repository' as const, commonDir };
  const deliveryTarget = { branch: 'main', ref: 'refs/heads/main', repositoryPath: commonDir };
  const identity = { threadId: 'thread_release_retry', runId: 'run_release_retry', operationId: 'op_release_retry', generation: 1, deliveryTarget, lockDomain: domain };
  const context = { threadId: identity.threadId, runId: identity.runId, operationId: identity.operationId, generation: 1, deliveryTarget, purpose: 'merge' as const };
  const lockPath = meshRepositoryMergeLockPath(path.join(root, 'bridge'), commonDir);
  const lock = new MeshFileLock(lockPath, domain);
  const child = spawn(process.execPath, ['-e', 'setInterval(()=>{},1000)'], { windowsHide: true, stdio: 'ignore' });
  assert.ok(child.pid); const childBirth = getProcessBirthId(child.pid); assert.ok(childBirth);
  const release = await lock.acquire(undefined, undefined, 10_000, true, false, identity, context); assert.ok(release);
  let successorRelease: (() => void) | undefined;
  t.after(async () => {
    setProcessProbeProvider(undefined);
    if (child.exitCode === null) child.kill();
    if (successorRelease) await lock.releaseAndConfirm(successorRelease, 5_000).catch(() => false);
    await lock.releaseAndConfirm(release, 1_000).catch(() => false);
    fs.rmSync(root, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
  });
  await lock.attachChildPid(child.pid, undefined, childBirth);
  const retryLease = (lock as any).activeLease;
  (lock as any).stopProtectedTreeWatcher(retryLease);
  while (retryLease.protectedTreeScanActive) await new Promise(resolve => setTimeout(resolve, 25));
  const helper = lock.getActiveHelperEvidence(); assert.ok(helper);
  const ownerFile = lockPath + '.owner.json';
  const owner = JSON.parse(fs.readFileSync(ownerFile, 'utf8')); owner.protectedTreeScanError = 'injected transient scan error';
  fs.writeFileSync(ownerFile, JSON.stringify(owner));
  const provider: ProcessProbeProvider = (pid, birthId) => {
    if (pid === child.pid && birthId === childBirth) return 'unknown';
    setProcessProbeProvider(undefined);
    try { return probeProcessIdentity(pid, birthId); } finally { setProcessProbeProvider(provider); }
  };
  setProcessProbeProvider(provider);
  assert.equal(await lock.releaseAndConfirm(release, 10_000), false);
  assert.equal(fs.existsSync(helper.channelPath + '.release'), false);
  assert.equal(await lock.releaseAndConfirm(release, 10_000), false, 'a repeated unconfirmed scan remains isolated');
  assert.equal(fs.existsSync(helper.channelPath + '.release'), false);
  const blocked = JSON.parse(fs.readFileSync(ownerFile, 'utf8')); assert.equal(blocked.releaseRequested, true);
  assert.ok(blocked.protectedTreeScanError);
  setProcessProbeProvider(undefined);
  const retry = lock.releaseAndConfirm(release, 20_000);
  const rescanDeadline = Date.now() + 12_000;
  while (JSON.parse(fs.readFileSync(ownerFile, 'utf8')).protectedTreeScanError && Date.now() < rescanDeadline) await new Promise(resolve => setTimeout(resolve, 25));
  assert.equal(JSON.parse(fs.readFileSync(ownerFile, 'utf8')).protectedTreeScanError, undefined, 'the successful scan clears the error');
  child.kill(); await waitForExit(child);
  assert.equal(await retry, true, `the original release handle retries the same lease: ${fs.readFileSync(ownerFile, 'utf8')}`);
  assert.ok(fs.readdirSync(path.dirname(lockPath)).some(name => name.startsWith('guardian-') && name.endsWith('.proof')));
  successorRelease = await lock.acquire(undefined, undefined, 10_000, true, false,
    { ...identity, runId: 'run_successor', operationId: 'op_successor', generation: 2 },
    { ...context, runId: 'run_successor', operationId: 'op_successor', generation: 2 });
  assert.ok(successorRelease);
  const successor = lock.getActiveHelperEvidence(); assert.ok(successor);
  await lock.releaseAndConfirm(release, 1_000);
  assert.equal(fs.existsSync(successor.channelPath + '.release'), false, 'retrying the predecessor cannot release its successor');
  assert.equal(await lock.releaseAndConfirm(successorRelease, 10_000), true); successorRelease = undefined;
});

test('Windows repository rescan cannot erase a failed root enumeration after another root exits', { skip: process.platform !== 'win32' }, async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-two-roots-scan-retry-'));
  const commonDir = path.join(root, 'common'); fs.mkdirSync(commonDir);
  const domain = { kind: 'repository' as const, commonDir };
  const deliveryTarget = { branch: 'main', ref: 'refs/heads/main', repositoryPath: commonDir };
  const identity = { threadId: 'thread_two_roots', runId: 'run_two_roots', operationId: 'op_two_roots', generation: 1, deliveryTarget, lockDomain: domain };
  const context = { threadId: identity.threadId, runId: identity.runId, operationId: identity.operationId, generation: 1, deliveryTarget, purpose: 'merge' as const };
  const lock = new MeshFileLock(meshRepositoryMergeLockPath(path.join(root, 'bridge'), commonDir), domain);
  const first = spawn(process.execPath, ['-e', 'setInterval(()=>{},1000)'], { windowsHide: true, stdio: 'ignore' });
  const second = spawn(process.execPath, ['-e', 'setInterval(()=>{},1000)'], { windowsHide: true, stdio: 'ignore' });
  assert.ok(first.pid && second.pid); const firstBirth = getProcessBirthId(first.pid); const secondBirth = getProcessBirthId(second.pid);
  assert.ok(firstBirth && secondBirth);
  let release: (() => void) | undefined; let helper: MeshLockHelperEvidence | undefined;
  t.after(async () => {
    setWindowsDescendantSnapshotProvider(undefined);
    if (first.exitCode === null) first.kill();
    if (second.exitCode === null) second.kill();
    if (release) await lock.releaseAndConfirm(release, 1_000).catch(() => false);
    if (helper) {
      try { fs.writeFileSync(helper.channelPath + '.cancel', 'cancel'); } catch {}
      if (helper.pid && helper.birthId) {
        const deadline = Date.now() + 10_000;
        while (Date.now() < deadline && probeProcessIdentity(helper.pid, helper.birthId) !== 'exited') await new Promise(resolve => setTimeout(resolve, 25));
      }
    }
    fs.rmSync(root, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
  });
  release = await lock.acquire(undefined, undefined, 10_000, true, false, identity, context); assert.ok(release);
  await lock.attachChildPid(first.pid, undefined, firstBirth);
  await lock.attachChildPid(second.pid, undefined, secondBirth);
  helper = lock.getActiveHelperEvidence(); assert.ok(helper);
  const lease = (lock as any).activeLease; (lock as any).stopProtectedTreeWatcher(lease);
  while (lease.protectedTreeScanActive) await new Promise(resolve => setTimeout(resolve, 25));
  let injected = false;
  setWindowsDescendantSnapshotProvider(async pid => {
    if (pid === second.pid) { injected = true; throw new Error('injected second-root enumeration failure'); }
    return [];
  });
  assert.equal(await lock.releaseAndConfirm(release, 15_000), false);
  assert.equal(injected, true);
  assert.equal(fs.existsSync(helper.channelPath + '.release'), false);
  const failedOwner = JSON.parse(fs.readFileSync(lease.ownerFile, 'utf8'));
  assert.deepEqual(failedOwner.protectedTreeScanFailureScope, { pid: second.pid, birthId: secondBirth });
  first.kill(); await waitForExit(first);
  let rescannedSecond = false;
  const provider = async (pid: number, birthId: string) => {
    if (pid !== second.pid) return [];
    setWindowsDescendantSnapshotProvider(undefined);
    try { const descendants = await sampleWindowsDescendantIdentities(pid, birthId); rescannedSecond = true; return descendants; }
    finally { setWindowsDescendantSnapshotProvider(provider); }
  };
  setWindowsDescendantSnapshotProvider(provider);
  let result: boolean | undefined;
  const retry = lock.releaseAndConfirm(release, 20_000).then(value => { result = value; return value; });
  const deadline = Date.now() + 18_000;
  while (result === undefined && !rescannedSecond && Date.now() < deadline) await new Promise(resolve => setTimeout(resolve, 25));
  if (rescannedSecond) { second.kill(); await waitForExit(second); }
  const confirmed = await retry;
  assert.equal(rescannedSecond, true, 'the failed live root must actually be rescanned');
  if (!confirmed) {
    const unresolved = JSON.parse(fs.readFileSync(lease.ownerFile, 'utf8'));
    assert.deepEqual(unresolved.protectedTreeScanFailureScope, { pid: second.pid, birthId: secondBirth });
    assert.equal(fs.existsSync(helper.channelPath + '.release'), false, 'an unresolved scan gap does not release the helper');
  }
  assert.equal(confirmed, false, 'a successful later scan cannot erase a genuine earlier enumeration gap');
});

test('Windows repository retains the exact failed scan scope after its root exits', { skip: process.platform !== 'win32' }, async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-exited-scan-gap-'));
  const commonDir = path.join(root, 'common'); fs.mkdirSync(commonDir);
  const domain = { kind: 'repository' as const, commonDir };
  const deliveryTarget = { branch: 'main', ref: 'refs/heads/main', repositoryPath: commonDir };
  const identity = { threadId: 'thread_exited_scan_gap', runId: 'run_exited_scan_gap', operationId: 'op_exited_scan_gap', generation: 1, deliveryTarget, lockDomain: domain };
  const context = { threadId: identity.threadId, runId: identity.runId, operationId: identity.operationId, generation: 1, deliveryTarget, purpose: 'merge' as const };
  const lockPath = meshRepositoryMergeLockPath(path.join(root, 'bridge'), commonDir);
  const lock = new MeshFileLock(lockPath, domain);
  const child = spawn(process.execPath, ['-e', 'setInterval(()=>{},1000)'], { windowsHide: true, stdio: 'ignore' });
  assert.ok(child.pid); const birth = getProcessBirthId(child.pid); assert.ok(birth);
  let helper: MeshLockHelperEvidence | undefined;
  t.after(async () => {
    setWindowsDescendantSnapshotProvider(undefined);
    if (child.exitCode === null) child.kill();
    if (helper) {
      try { fs.writeFileSync(helper.channelPath + '.cancel', 'cancel'); } catch {}
      if (helper.pid && helper.birthId) {
        const deadline = Date.now() + 10_000;
        while (Date.now() < deadline && probeProcessIdentity(helper.pid, helper.birthId) !== 'exited') await new Promise(resolve => setTimeout(resolve, 25));
      }
    }
    fs.rmSync(root, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
  });
  const release = await lock.acquire(undefined, undefined, 10_000, true, false, identity, context); assert.ok(release);
  await lock.attachChildPid(child.pid, undefined, birth);
  helper = lock.getActiveHelperEvidence(); assert.ok(helper);
  const lease = (lock as any).activeLease; (lock as any).stopProtectedTreeWatcher(lease);
  while (lease.protectedTreeScanActive) await new Promise(resolve => setTimeout(resolve, 25));
  setWindowsDescendantSnapshotProvider(async pid => {
    if (pid === child.pid) throw new Error('injected root enumeration failure');
    return [];
  });
  assert.equal(await lock.releaseAndConfirm(release, 15_000), false);
  const before = JSON.parse(fs.readFileSync(lockPath + '.owner.json', 'utf8'));
  assert.deepEqual(before.protectedTreeScanFailureScope, { pid: child.pid, birthId: birth });
  child.kill(); await waitForExit(child);
  setWindowsDescendantSnapshotProvider(async () => []);
  assert.equal(await lock.releaseAndConfirm(release, 15_000), false);
  const after = JSON.parse(fs.readFileSync(lockPath + '.owner.json', 'utf8'));
  assert.deepEqual(after.protectedTreeScanFailureScope, { pid: child.pid, birthId: birth });
  assert.ok(after.protectedTreeScanError);
  assert.equal(fs.existsSync(helper.channelPath + '.release'), false);
});

test('Windows repository retains independently bound probe failures across roots', { skip: process.platform !== 'win32' }, async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-probe-roots-'));
  const commonDir = path.join(root, 'common'); fs.mkdirSync(commonDir);
  const domain = { kind: 'repository' as const, commonDir };
  const target = { branch: 'main', ref: 'refs/heads/main', repositoryPath: commonDir };
  const identity = { threadId: 'probe_roots', runId: 'probe_run', operationId: 'probe_op', generation: 1, deliveryTarget: target, lockDomain: domain };
  const context = { threadId: identity.threadId, runId: identity.runId, operationId: identity.operationId, generation: 1, deliveryTarget: target, purpose: 'merge' as const };
  const lockPath = meshRepositoryMergeLockPath(path.join(root, 'bridge'), commonDir);
  const lock = new MeshFileLock(lockPath, domain);
  const children = [0, 1].map(() => spawn(process.execPath, ['-e', 'setInterval(()=>{},1000)'], { windowsHide: true, stdio: 'ignore' }));
  const births = children.map(child => child.pid ? getProcessBirthId(child.pid) : undefined);
  assert.ok(children[0].pid && children[1].pid && births[0] && births[1]);
  let release: (() => void) | undefined;
  t.after(async () => {
    setProcessProbeProvider(undefined);
    for (const child of children) if (child.exitCode === null) child.kill();
    if (release) await lock.releaseAndConfirm(release, 2_000).catch(() => false);
    fs.rmSync(root, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
  });
  release = await lock.acquire(undefined, undefined, 10_000, true, false, identity, context); assert.ok(release);
  for (let i = 0; i < 2; i++) await lock.attachChildPid(children[i].pid!, undefined, births[i]!);
  const lease = (lock as any).activeLease; (lock as any).stopProtectedTreeWatcher(lease);
  while (lease.protectedTreeScanActive) await new Promise(resolve => setTimeout(resolve, 25));
  for (let i = 0; i < 2; i++) {
    const provider: ProcessProbeProvider = (pid, birth) => {
      if (pid === children[i].pid && birth === births[i]) return 'unknown';
      setProcessProbeProvider(undefined);
      try { return probeProcessIdentity(pid, birth); } finally { setProcessProbeProvider(provider); }
    };
    setProcessProbeProvider(provider);
    assert.equal(await (lock as any).scanProtectedTrees(lease, true), false);
  }
  setProcessProbeProvider(undefined);
  const owner = JSON.parse(fs.readFileSync(lockPath + '.owner.json', 'utf8'));
  assert.equal(owner.protectedTreeUnscopedScanError, undefined);
  const failures = [owner.protectedTreeProbeFailure, ...(owner.protectedTreeProbeFailures || [])].filter(Boolean);
  assert.ok(failures.some((entry: any) => entry.pid === children[0].pid && entry.birthId === births[0]));
  assert.ok(failures.some((entry: any) => entry.pid === children[1].pid && entry.birthId === births[1]));
  for (const failure of owner.protectedTreeProbeFailures) assert.ok(owner.protectedTrees.some((tree: any) => tree.pid === failure.rootPid && tree.birthId === failure.rootBirthId && tree.guardianPid === failure.guardianPid && tree.guardianBirthId === failure.guardianBirthId && tree.jobName === failure.jobName));
  assert.equal(verifyScopedRepositoryOwnerExitReceipt(owner, lockPath, domain).confirmed, false);
  for (const child of children) { child.kill(); await waitForExit(child); }
  assert.equal(await lock.releaseAndConfirm(release, 25_000), true, 'the same lease closes after both exact roots are witnessed');
  release = undefined;
  const successor = new MeshFileLock(lockPath, domain);
  const next = await successor.acquire(undefined, undefined, 10_000, true, false,
    { ...identity, runId: 'next', operationId: 'next', generation: 2 }, { ...context, runId: 'next', operationId: 'next', generation: 2 });
  assert.ok(next); assert.equal(await successor.releaseAndConfirm(next), true);
});

test('Windows repository preserves successive scan gaps across roots and blocks restart takeover', { skip: process.platform !== 'win32' }, async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-multiple-scan-gaps-'));
  const commonDir = path.join(root, 'common'); fs.mkdirSync(commonDir);
  const domain = { kind: 'repository' as const, commonDir };
  const deliveryTarget = { branch: 'main', ref: 'refs/heads/main', repositoryPath: commonDir };
  const identity = { threadId: 'thread_scan_gaps', runId: 'run_scan_gaps', operationId: 'op_scan_gaps', generation: 1, deliveryTarget, lockDomain: domain };
  const context = { threadId: identity.threadId, runId: identity.runId, operationId: identity.operationId, generation: 1, deliveryTarget, purpose: 'merge' as const };
  const lockPath = meshRepositoryMergeLockPath(path.join(root, 'bridge'), commonDir);
  const first = spawn(process.execPath, ['-e', 'setInterval(()=>{},1000)'], { windowsHide: true, stdio: 'ignore' });
  const second = spawn(process.execPath, ['-e', 'setInterval(()=>{},1000)'], { windowsHide: true, stdio: 'ignore' });
  assert.ok(first.pid && second.pid); const firstBirth = getProcessBirthId(first.pid); const secondBirth = getProcessBirthId(second.pid);
  assert.ok(firstBirth && secondBirth);
  const ready = path.join(root, 'owner-ready.json');
  const ownerScript = `const fs=require('fs');const {MeshFileLock}=require(process.argv[1]);const {setWindowsDescendantSnapshotProvider}=require(process.argv[2]);const a=JSON.parse(process.argv[3]);(async()=>{setWindowsDescendantSnapshotProvider(async()=>[]);const lock=new MeshFileLock(a.lockPath,a.domain);const release=await lock.acquire(undefined,undefined,10000,true,false,a.identity,a.context);if(!release)throw Error('owner lock unavailable');await lock.attachChildPid(a.first.pid,undefined,a.first.birth);await lock.attachChildPid(a.second.pid,undefined,a.second.birth);const lease=lock.activeLease;lock.stopProtectedTreeWatcher(lease);while(lease.protectedTreeScanActive)await new Promise(r=>setTimeout(r,25));const captures=[];for(const phase of [1,2,3]){setWindowsDescendantSnapshotProvider(async pid=>{if(phase===1&&pid===a.first.pid)throw Error('injected first-root scan failure');if(phase===2&&pid===a.second.pid)throw Error('injected second-root scan failure');if(phase===3&&pid===a.second.pid)return [{pid:a.second.pid,birthId:''}];return []});if(await lock.scanProtectedTrees(lease,false))throw Error('injected scan unexpectedly succeeded');captures.push(JSON.parse(fs.readFileSync(a.ownerFile,'utf8')))}setWindowsDescendantSnapshotProvider(undefined);fs.writeFileSync(a.ready,JSON.stringify({captures,helper:lock.getActiveHelperEvidence()}));setInterval(()=>{},1000)})().catch(e=>{fs.writeFileSync(a.ready,JSON.stringify({error:String(e&&e.stack||e)}));process.exitCode=1});`;
  const owner = spawn(process.execPath, ['-e', ownerScript, require.resolve('../bridge/mesh-file-lock'), require.resolve('../bridge/platform'), JSON.stringify({
    lockPath, domain, identity, context, ownerFile: lockPath + '.owner.json', ready,
    first: { pid: first.pid, birth: firstBirth }, second: { pid: second.pid, birth: secondBirth },
  })], { windowsHide: true, stdio: 'ignore' });
  assert.ok(owner.pid); const ownerBirth = getProcessBirthId(owner.pid); assert.ok(ownerBirth);
  let helper: MeshLockHelperEvidence | undefined; let trees: Array<{ guardianPid: number; guardianBirthId: string }> = [];
  const waitExact = async (pid: number, birth: string, timeoutMs: number): Promise<void> => {
    const deadline = Date.now() + timeoutMs;
    while (Date.now() < deadline) {
      if (probeProcessIdentity(pid, birth) === 'exited') return;
      await new Promise(resolve => setTimeout(resolve, 25));
    }
    throw new Error(`Exact test process ${pid}/${birth} did not exit; fixture retained at ${root}`);
  };
  t.after(async () => {
    if (!trees.length || !helper) {
      try {
        const current = JSON.parse(fs.readFileSync(lockPath + '.owner.json', 'utf8'));
        trees = (current.protectedTrees || []).filter((tree: any) => tree.guardianPid && tree.guardianBirthId)
          .map((tree: any) => ({ guardianPid: tree.guardianPid, guardianBirthId: tree.guardianBirthId }));
        if (current.helperPid && current.helperBirthId) helper = { pid: current.helperPid, birthId: current.helperBirthId, channelPath: current.channelPath };
      } catch {}
    }
    if (probeProcessIdentity(owner.pid!, ownerBirth) === 'alive') stopWindowsProcessIdentity(owner.pid!, ownerBirth);
    if (probeProcessIdentity(first.pid!, firstBirth) === 'alive') stopWindowsProcessIdentity(first.pid!, firstBirth);
    if (probeProcessIdentity(second.pid!, secondBirth) === 'alive') stopWindowsProcessIdentity(second.pid!, secondBirth);
    await Promise.all([waitExact(owner.pid!, ownerBirth, 10_000), waitExact(first.pid!, firstBirth, 10_000), waitExact(second.pid!, secondBirth, 10_000)]);
    await Promise.all(trees.map(tree => waitExact(tree.guardianPid, tree.guardianBirthId, 15_000)));
    if (helper?.pid && helper.birthId) await waitExact(helper.pid, helper.birthId, 15_000);
    fs.rmSync(root, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
  });
  await waitFor(ready, 1500);
  const ownerResult = JSON.parse(fs.readFileSync(ready, 'utf8'));
  assert.equal(ownerResult.error, undefined);
  const [firstRecord, secondRecord, unscoped] = ownerResult.captures;
  helper = ownerResult.helper; assert.ok(helper?.pid && helper.birthId);
  trees = unscoped.protectedTrees.map((tree: any) => ({ guardianPid: tree.guardianPid, guardianBirthId: tree.guardianBirthId }));
  assert.equal(trees.length, 2);
  for (const tree of trees) assert.ok(tree.guardianPid && tree.guardianBirthId);
  assert.deepEqual(firstRecord.protectedTreeScanGaps.map((gap: any) => [gap.pid, gap.birthId]), [[first.pid, firstBirth]]);
  assert.deepEqual(secondRecord.protectedTreeScanGaps.map((gap: any) => [gap.pid, gap.birthId]), [[first.pid, firstBirth], [second.pid, secondBirth]]);
  for (const gap of secondRecord.protectedTreeScanGaps) {
    const tree = secondRecord.protectedTrees.find((item: any) => item.pid === gap.rootPid && item.birthId === gap.rootBirthId);
    assert.ok(tree); assert.equal(gap.jobName, tree.jobName); assert.equal(gap.guardianPid, tree.guardianPid); assert.equal(gap.guardianBirthId, tree.guardianBirthId);
  }
  assert.deepEqual(unscoped.protectedTreeScanGaps, secondRecord.protectedTreeScanGaps);
  assert.ok(unscoped.protectedTreeUnscopedScanError);
  assert.equal(stopWindowsProcessIdentity(owner.pid, ownerBirth), true);
  assert.equal(stopWindowsProcessIdentity(first.pid, firstBirth), true);
  assert.equal(stopWindowsProcessIdentity(second.pid, secondBirth), true);
  await Promise.all([waitExact(owner.pid, ownerBirth, 10_000), waitExact(first.pid, firstBirth, 10_000), waitExact(second.pid, secondBirth, 10_000)]);
  await Promise.all(trees.map(tree => waitExact(tree.guardianPid, tree.guardianBirthId, 15_000)));
  await waitExact(helper.pid, helper.birthId, 15_000);
  const restartScript = `const {MeshFileLock}=require(process.argv[1]);const a=JSON.parse(process.argv[2]);const l=new MeshFileLock(a.path,a.domain);const keep=setInterval(()=>{},1000);(async()=>{try{const r=await l.acquire(undefined,undefined,10000,true,false,a.identity,a.context);if(r)await l.releaseAndConfirm(r,5000);process.stdout.write('unexpected admission');process.exitCode=2}catch(e){process.stdout.write(String(e.message||e));process.exitCode=/repository (scoped scan gap|scan gaps) remains? unresolved/i.test(String(e.message||e))?0:3}finally{clearInterval(keep)}})()`;
  const restartedProcess = spawnSync(process.execPath, ['-e', restartScript, require.resolve('../bridge/mesh-file-lock'), JSON.stringify({
    path: lockPath, domain, identity: { ...identity, runId: 'restart_process', operationId: 'restart_process_op', generation: 3 },
    context: { ...context, runId: 'restart_process', operationId: 'restart_process_op', generation: 3 },
  })], { encoding: 'utf8', timeout: 30_000, windowsHide: true });
  assert.equal(restartedProcess.status, 0, String(restartedProcess.stderr || restartedProcess.stdout || restartedProcess.error));
  assert.match(restartedProcess.stdout, /repository (scoped scan gap|scan gaps) remains? unresolved/i);
  const retained = JSON.parse(fs.readFileSync(lockPath + '.owner.json', 'utf8'));
  assert.equal(retained.token, unscoped.token);
  assert.equal(retained.protectedTreeScanFailureScope.pid, first.pid);
  assert.equal(retained.protectedTreeScanFailureScope.birthId, firstBirth);
  assert.deepEqual(retained.protectedTreeScanGaps, secondRecord.protectedTreeScanGaps);
  assert.equal(retained.protectedTreeUnscopedScanError, unscoped.protectedTreeUnscopedScanError);
});

test('Windows repository owner replacement during close publication does not overwrite successor', { skip: process.platform !== 'win32' }, async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-owner-replace-race-'));
  const commonDir = path.join(root, 'common'); fs.mkdirSync(commonDir);
  const domain = { kind: 'repository' as const, commonDir };
  const target = { branch: 'main', ref: 'refs/heads/main', repositoryPath: commonDir };
  const identity = { threadId: 'close_race', runId: 'close_race', operationId: 'close_race', generation: 1, deliveryTarget: target, lockDomain: domain };
  const context = { threadId: identity.threadId, runId: identity.runId, operationId: identity.operationId, generation: 1, deliveryTarget: target, purpose: 'merge' as const };
  const lockPath = meshRepositoryMergeLockPath(path.join(root, 'bridge'), commonDir); const lock = new MeshFileLock(lockPath, domain);
  const nativeFs = require('fs') as typeof import('fs'); const rename = nativeFs.renameSync;
  let helper: MeshLockHelperEvidence | undefined;
  t.after(async () => {
    (nativeFs as any).renameSync = rename;
    if (helper) { try { fs.writeFileSync(helper.channelPath + '.cancel', 'cancel'); } catch {} }
    if (helper?.pid && helper.birthId) { const deadline = Date.now() + 10_000; while (Date.now() < deadline && probeProcessIdentity(helper.pid, helper.birthId) !== 'exited') await new Promise(resolve => setTimeout(resolve, 25)); }
    fs.rmSync(root, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
  });
  const release = await lock.acquire(undefined, undefined, 10_000, true, false, identity, context); assert.ok(release);
  helper = lock.getActiveHelperEvidence(); assert.ok(helper);
  const ownerFile = lockPath + '.owner.json'; const prior = JSON.parse(fs.readFileSync(ownerFile, 'utf8'));
  const replacement = { ...prior, token: 'replacement-token', channelPath: lockPath + '.replacement-token' };
  let injected = false;
  (nativeFs as any).renameSync = (from: fs.PathLike, to: fs.PathLike) => {
    if (!injected && String(to) === ownerFile) {
      injected = true; const alternate = ownerFile + '.replacement-test'; fs.writeFileSync(alternate, JSON.stringify(replacement)); rename(alternate, ownerFile);
      const error = new Error('owner changed during retry') as NodeJS.ErrnoException; error.code = 'EPERM'; throw error;
    }
    return rename(from, to);
  };
  assert.equal(await lock.releaseAndConfirm(release, 2_000), false); assert.equal(injected, true);
  (nativeFs as any).renameSync = rename;
  assert.equal(JSON.parse(fs.readFileSync(ownerFile, 'utf8')).token, replacement.token);
  assert.equal(fs.existsSync(replacement.channelPath + '.release'), false);
  assert.equal(await lock.releaseAndConfirm(release, 2_000), false);
  assert.equal(JSON.parse(fs.readFileSync(ownerFile, 'utf8')).token, replacement.token);
});

test('Windows repository retries a partially published multi-tree seal without losing its first proof', { skip: process.platform !== 'win32' }, async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-repository-seal-retry-'));
  const commonDir = path.join(root, 'common'); fs.mkdirSync(commonDir);
  const domain = { kind: 'repository' as const, commonDir };
  const deliveryTarget = { branch: 'main', ref: 'refs/heads/main', repositoryPath: commonDir };
  const identity = { threadId: 'thread_seal_retry', runId: 'run_seal_retry', operationId: 'op_seal_retry', generation: 1, deliveryTarget, lockDomain: domain };
  const context = { threadId: identity.threadId, runId: identity.runId, operationId: identity.operationId, generation: 1, deliveryTarget, purpose: 'merge' as const };
  const lockPath = meshRepositoryMergeLockPath(path.join(root, 'bridge'), commonDir);
  const lock = new MeshFileLock(lockPath, domain); const successor = new MeshFileLock(lockPath, domain);
  const children = [0, 1].map(i => spawn(process.execPath, ['-e', `require('fs').writeFileSync(${JSON.stringify(path.join(root, 'ready' + i))},'ready');setInterval(()=>{},1000)`], { windowsHide: true, stdio: 'ignore' }));
  const births = children.map(child => child.pid ? getProcessBirthId(child.pid) : undefined);
  assert.ok(children[0].pid && children[1].pid && births[0] && births[1]);
  let release: (() => void) | undefined; let next: (() => void) | undefined;
  const nativeFs = require('fs') as typeof import('fs'); const rename = nativeFs.renameSync;
  t.after(async () => {
    (nativeFs as any).renameSync = rename;
    for (const child of children) if (child.exitCode === null) child.kill();
    if (release) await lock.releaseAndConfirm(release, 2_000).catch(() => false);
    if (next) await successor.releaseAndConfirm(next, 2_000).catch(() => false);
    fs.rmSync(root, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
  });
  await Promise.all([0, 1].map(i => waitFor(path.join(root, 'ready' + i), 300)));
  release = await lock.acquire(undefined, undefined, 10_000, true, false, identity, context); assert.ok(release);
  for (let i = 0; i < 2; i++) await lock.attachChildPid(children[i].pid, undefined, births[i]);
  const lease = (lock as any).activeLease; (lock as any).stopProtectedTreeWatcher(lease);
  while (lease.protectedTreeScanActive) await new Promise(resolve => setTimeout(resolve, 25));
  const before = JSON.parse(fs.readFileSync(lockPath + '.owner.json', 'utf8'));
  assert.equal(before.pendingProtectedChildren.length, 0);
  const originalOwner = fs.readFileSync(lockPath + '.owner.json', 'utf8');
  (nativeFs as any).renameSync = (from: fs.PathLike, to: fs.PathLike) => {
    if (String(to) === lockPath + '.owner.json') { const error = new Error('persistent owner publish failure') as NodeJS.ErrnoException; error.code = 'EPERM'; throw error; }
    return rename(from, to);
  };
  assert.throws(() => (lock as any).writeOwnerRecord(lockPath + '.owner.json', before), /persistent owner publish failure/);
  assert.equal(fs.readFileSync(lockPath + '.owner.json', 'utf8'), originalOwner, 'persistent failure preserves the previous owner');
  (nativeFs as any).renameSync = rename;
  for (const child of children) { child.kill(); await waitForExit(child); }
  const oldHelper = lock.getActiveHelperEvidence(); assert.ok(oldHelper);
  (nativeFs as any).renameSync = (from: fs.PathLike, to: fs.PathLike) => {
    if (String(to) === lockPath + '.owner.json') { const error = new Error('persistent close decision failure') as NodeJS.ErrnoException; error.code = 'EPERM'; throw error; }
    return rename(from, to);
  };
  assert.equal(await lock.releaseAndConfirm(release, 20_000), false);
  assert.equal(JSON.parse(fs.readFileSync(lockPath + '.owner.json', 'utf8')).releaseRequested, false);
  assert.equal(fs.existsSync(oldHelper.channelPath + '.release'), false);
  (nativeFs as any).renameSync = rename;
  let seals = 0; let injected = false; let ownerPublishFailed = false;
  (nativeFs as any).renameSync = (from: fs.PathLike, to: fs.PathLike) => {
    if (!ownerPublishFailed && String(to) === lockPath + '.owner.json' && lease.repositoryReleaseStage === 'final scan and registration') {
      ownerPublishFailed = true; const error = new Error('injected transient owner publish failure') as NodeJS.ErrnoException; error.code = 'EPERM'; throw error;
    }
    if (String(to).endsWith('.seal') && ++seals === 2) { injected = true; const error = new Error('injected second seal failure') as NodeJS.ErrnoException; error.code = 'EPERM'; throw error; }
    return rename(from, to);
  };
  assert.equal(await lock.releaseAndConfirm(release, 20_000), false); assert.equal(injected, true); assert.equal(ownerPublishFailed, true, 'the final scan retried the original atomic owner publication');
  (nativeFs as any).renameSync = rename;
  const owner = JSON.parse(fs.readFileSync(lockPath + '.owner.json', 'utf8'));
  assert.equal(owner.guardianSealDecision?.seals.length, 2);
  const deadline = Date.now() + 10_000;
  let proofNames: string[] = [];
  while (Date.now() < deadline) {
    proofNames = fs.readdirSync(path.dirname(lockPath)).filter(name => name.startsWith('guardian-') && name.endsWith('.proof'));
    if (proofNames.length === 1) break;
    await new Promise(resolve => setTimeout(resolve, 25));
  }
  assert.equal(proofNames.length, 1);
  const firstProof = fs.readFileSync(path.join(path.dirname(lockPath), proofNames[0]), 'utf8');
  try {
    const denied = await successor.acquire(undefined, undefined, 1_000, true, false,
      { ...identity, runId: 'blocked', operationId: 'blocked_op', generation: 2 }, { ...context, runId: 'blocked', operationId: 'blocked_op', generation: 2 });
    assert.equal(denied, undefined);
  } catch (error) { assert.match(String((error as Error)?.message || error), /proof|receipt|quarantined/i); }
  const ownerText = fs.readFileSync(lockPath + '.owner.json', 'utf8');
  const mismatch = JSON.parse(ownerText); mismatch.guardianSealDecision.seals.pop();
  fs.writeFileSync(lockPath + '.owner.json', JSON.stringify(mismatch));
  assert.equal(await lock.releaseAndConfirm(release, 2_000), false, 'a changed frozen tree set cannot be resumed');
  assert.equal(fs.readFileSync(path.join(path.dirname(lockPath), proofNames[0]), 'utf8'), firstProof);
  fs.writeFileSync(lockPath + '.owner.json', ownerText);
  const brokenProof = JSON.parse(firstProof); brokenProof.seal = '{}';
  fs.writeFileSync(path.join(path.dirname(lockPath), proofNames[0]), JSON.stringify(brokenProof));
  assert.equal(await lock.releaseAndConfirm(release, 2_000), false, 'a mismatched completed tree proof cannot be resumed');
  fs.writeFileSync(path.join(path.dirname(lockPath), proofNames[0]), firstProof);
  assert.equal(await lock.releaseAndConfirm(release, 20_000), true);
  assert.equal(fs.readFileSync(path.join(path.dirname(lockPath), proofNames[0]), 'utf8'), firstProof);
  const completedProofs = fs.readdirSync(path.dirname(lockPath)).filter(name => name.startsWith('guardian-') && name.endsWith('.proof'));
  assert.equal(completedProofs.length, 2);
  const sealHashes = completedProofs.map(name => JSON.parse(JSON.parse(fs.readFileSync(path.join(path.dirname(lockPath), name), 'utf8')).seal).decisionHash);
  assert.match(sealHashes[0], /^[0-9a-f]{64}$/); assert.equal(sealHashes[0], sealHashes[1]);
  next = await successor.acquire(undefined, undefined, 10_000, true, false,
    { ...identity, runId: 'next', operationId: 'next_op', generation: 2 }, { ...context, runId: 'next', operationId: 'next_op', generation: 2 });
  assert.ok(next);
  assert.deepEqual(JSON.parse(fs.readFileSync(lockPath + '.owner.json', 'utf8')).predecessorReceipt.guardianSealDecision, owner.guardianSealDecision);
  const nextHelper = successor.getActiveHelperEvidence(); assert.ok(nextHelper);
  await lock.releaseAndConfirm(release, 1_000);
  assert.equal(fs.existsSync(nextHelper.channelPath + '.release'), false);
  release = undefined;
  assert.equal(await successor.releaseAndConfirm(next), true); next = undefined;
});

for (const sealCount of [1, 2]) test(`Windows repository owner crash after ${sealCount} of two seals ${sealCount === 2 ? 'retains recoverable proof' : 'remains quarantined'}`, { skip: process.platform !== 'win32' }, async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-owner-seal-crash-'));
  const commonDir = path.join(root, 'common'); fs.mkdirSync(commonDir);
  const domain = { kind: 'repository' as const, commonDir };
  const deliveryTarget = { branch: 'main', ref: 'refs/heads/main', repositoryPath: commonDir };
  const identity = { threadId: 'thread_seal_crash', runId: 'run_seal_crash', operationId: 'op_seal_crash', generation: 1, deliveryTarget, lockDomain: domain };
  const context = { threadId: identity.threadId, runId: identity.runId, operationId: identity.operationId, generation: 1, deliveryTarget, purpose: 'merge' as const };
  const lockPath = meshRepositoryMergeLockPath(path.join(root, 'bridge'), commonDir);
  const ready = path.join(root, 'owner-ready'), go = path.join(root, 'release-go'), sealed = path.join(root, 'seal-barrier');
  const children = [0, 1].map(i => spawn(process.execPath, ['-e', `require('fs').writeFileSync(${JSON.stringify(path.join(root, 'ready' + i))},'ready');setInterval(()=>{},1000)`], { windowsHide: true, stdio: 'ignore' }));
  const births = children.map(child => child.pid ? getProcessBirthId(child.pid) : undefined);
  assert.ok(children[0].pid && children[1].pid && births[0] && births[1]);
  await Promise.all([0, 1].map(i => waitFor(path.join(root, 'ready' + i), 300)));
  const script = `const fs=require('fs');const {MeshFileLock}=require(process.argv[1]);const a=JSON.parse(process.argv[2]);(async()=>{const l=new MeshFileLock(a.lockPath,a.domain);const r=await l.acquire(undefined,undefined,10000,true,false,a.identity,a.context);for(const c of a.children)await l.attachChildPid(c.pid,undefined,c.birth);fs.writeFileSync(a.ready,JSON.stringify({pid:process.pid,helper:l.getActiveHelperEvidence()}));const timer=setInterval(()=>{if(!fs.existsSync(a.go))return;clearInterval(timer);const original=fs.renameSync;let n=0;fs.renameSync=(from,to)=>{original(from,to);if(String(to).endsWith('.seal')&&++n===a.count){fs.writeFileSync(a.sealed,'sealed');const cell=new Int32Array(new SharedArrayBuffer(4));for(;;)Atomics.wait(cell,0,0,1000)}};void l.releaseAndConfirm(r,30000)},10)})().catch(e=>{fs.writeFileSync(a.ready,JSON.stringify({error:String(e)}));process.exit(1)});`;
  const owner = spawn(process.execPath, ['-e', script, require.resolve('../bridge/mesh-file-lock'), JSON.stringify({ lockPath, domain, identity, context, ready, go, sealed, count: sealCount, children: children.map((child, i) => ({ pid: child.pid, birth: births[i] })) })], { windowsHide: true, stdio: 'ignore' });
  assert.ok(owner.pid); const ownerBirth = getProcessBirthId(owner.pid); assert.ok(ownerBirth);
  let successorRelease: (() => void) | undefined;
  const successor = new MeshFileLock(lockPath, domain);
  t.after(async () => {
    for (const child of children) if (child.exitCode === null) child.kill();
    if (owner.exitCode === null) stopWindowsProcessIdentity(owner.pid!, ownerBirth);
    if (successorRelease) await successor.releaseAndConfirm(successorRelease, 2_000).catch(() => false);
    fs.rmSync(root, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
  });
  await waitFor(ready, 600); const info = JSON.parse(fs.readFileSync(ready, 'utf8')); assert.equal(info.error, undefined);
  for (const child of children) { child.kill(); await waitForExit(child); }
  fs.writeFileSync(go, 'release'); await waitFor(sealed, 1200);
  const before = JSON.parse(fs.readFileSync(lockPath + '.owner.json', 'utf8'));
  assert.equal(before.guardianSealDecision?.seals.length, 2);
  assert.equal(stopWindowsProcessIdentity(owner.pid, ownerBirth), true);
  const helperDeadline = Date.now() + 20_000;
  while (probeProcessIdentity(info.helper.pid, info.helper.birthId) !== 'exited' && Date.now() < helperDeadline) await new Promise(resolve => setTimeout(resolve, 25));
  assert.equal(probeProcessIdentity(info.helper.pid, info.helper.birthId), 'exited');
  const nextIdentity = { ...identity, runId: 'successor', operationId: 'successor_op', generation: 2 };
  const nextContext = { ...context, runId: 'successor', operationId: 'successor_op', generation: 2 };
  if (sealCount === 1) {
    await assert.rejects(successor.acquire(undefined, undefined, 10_000, true, false, nextIdentity, nextContext), /proof|receipt|quarantined/i);
  } else {
    successorRelease = await successor.acquire(undefined, undefined, 10_000, true, false, nextIdentity, nextContext);
    assert.ok(successorRelease);
    assert.deepEqual(JSON.parse(fs.readFileSync(lockPath + '.owner.json', 'utf8')).predecessorReceipt.guardianSealDecision, before.guardianSealDecision);
    assert.equal(await successor.releaseAndConfirm(successorRelease), true); successorRelease = undefined;
  }
});

test('Windows repository replays guardian commit after owner write and a transient rename failure', { skip: process.platform !== 'win32' }, async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-guardian-commit-retry-'));
  const commonDir = path.join(root, 'common'); fs.mkdirSync(commonDir);
  const domain = { kind: 'repository' as const, commonDir };
  const deliveryTarget = { branch: 'main', ref: 'refs/heads/main', repositoryPath: commonDir };
  const identity = { threadId: 'thread_commit_retry', runId: 'run_commit_retry', operationId: 'op_commit_retry', generation: 1, deliveryTarget, lockDomain: domain };
  const context = { threadId: identity.threadId, runId: identity.runId, operationId: identity.operationId, generation: 1, deliveryTarget, purpose: 'merge' as const };
  const lockPath = meshRepositoryMergeLockPath(path.join(root, 'bridge'), commonDir);
  const gate = path.join(root, 'gate'); const childFile = path.join(root, 'child.pid');
  const script = `const fs=require('fs'),{spawn}=require('child_process');const t=setInterval(()=>{if(!fs.existsSync(${JSON.stringify(gate)}))return;clearInterval(t);const c=spawn(process.execPath,['-e','setInterval(()=>{},1000)'],{stdio:'ignore',windowsHide:true});fs.writeFileSync(${JSON.stringify(childFile)},String(c.pid));},10);`;
  const parent = spawn(process.execPath, ['-e', script], { windowsHide: true, stdio: 'ignore' });
  assert.ok(parent.pid); const parentBirth = getProcessBirthId(parent.pid); assert.ok(parentBirth);
  const lock = new MeshFileLock(lockPath, domain); let release: (() => void) | undefined;
  let childPid = 0; let childBirth: string | undefined;
  const nativeFs = require('fs') as typeof import('fs'); const originalRename = nativeFs.renameSync;
  t.after(async () => {
    (nativeFs as any).renameSync = originalRename;
    if (childPid && childBirth) stopWindowsProcessIdentity(childPid, childBirth);
    if (parent.exitCode === null) parent.kill();
    if (release) await lock.releaseAndConfirm(release, 2_000).catch(() => false);
    fs.rmSync(root, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
  });
  release = await lock.acquire(undefined, undefined, 10_000, true, false, identity, context); assert.ok(release);
  await lock.attachChildPid(parent.pid, undefined, parentBirth);
  const lease = (lock as any).activeLease; (lock as any).stopProtectedTreeWatcher(lease);
  while (lease.protectedTreeScanActive) await new Promise(resolve => setTimeout(resolve, 25));
  fs.writeFileSync(gate, 'start'); await waitFor(childFile, 300);
  childPid = Number(fs.readFileSync(childFile, 'utf8')); childBirth = getProcessBirthId(childPid); assert.ok(childBirth);
  let injected = false;
  (nativeFs as any).renameSync = (from: fs.PathLike, to: fs.PathLike) => {
    if (!injected && String(to).endsWith(`.committed.${childPid}.${childBirth}`)) {
      injected = true; const error = new Error('injected commit rename failure') as NodeJS.ErrnoException; error.code = 'EPERM'; throw error;
    }
    return originalRename(from, to);
  };
  assert.equal(await (lock as any).scanProtectedTrees(lease, false), false);
  assert.equal(injected, true);
  const interrupted = JSON.parse(fs.readFileSync(lockPath + '.owner.json', 'utf8'));
  assert.ok(interrupted.protectedChildren.some((entry: any) => entry.pid === childPid && entry.birthId === childBirth && entry.witnessedBy));
  assert.equal(interrupted.pendingProtectedChildren.some((entry: any) => entry.pid === childPid && entry.birthId === childBirth), false);
  assert.ok(interrupted.guardianCommitError);
  (nativeFs as any).renameSync = originalRename;
  const ackName = fs.readdirSync(path.dirname(lockPath)).find(name => name.endsWith(`.accepted.${childPid}.${childBirth}`));
  assert.ok(ackName);
  const ackPath = path.join(path.dirname(lockPath), ackName); const ack = fs.readFileSync(ackPath, 'utf8');
  fs.writeFileSync(ackPath, 'mismatched-ack');
  assert.equal(await (lock as any).scanProtectedTrees(lease, false), false, 'a mismatched ACK cannot authorize replay');
  assert.equal(fs.readdirSync(path.dirname(lockPath)).some(name => name.endsWith(`.committed.${childPid}.${childBirth}`)), false);
  fs.unlinkSync(ackPath);
  assert.equal(await (lock as any).scanProtectedTrees(lease, false), false, 'a missing ACK cannot authorize replay');
  fs.writeFileSync(ackPath, ack);
  assert.equal(await (lock as any).scanProtectedTrees(lease, false), true, 'the same guardian acknowledgement is replayed');
  const recovered = JSON.parse(fs.readFileSync(lockPath + '.owner.json', 'utf8'));
  assert.equal(recovered.guardianCommitError, undefined);
  assert.ok(fs.readdirSync(path.dirname(lockPath)).some(name => name.endsWith(`.committed.${childPid}.${childBirth}`)));
  assert.equal(stopWindowsProcessIdentity(childPid, childBirth), true);
  parent.kill(); await waitForExit(parent);
  assert.equal(await lock.releaseAndConfirm(release, 20_000), true); release = undefined;
});

test('Windows repository registers a live candidate behind an unconfirmed candidate', { skip: process.platform !== 'win32' }, async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-repository-fair-register-'));
  const commonDir = path.join(root, 'common'); fs.mkdirSync(commonDir);
  const domain = { kind: 'repository' as const, commonDir };
  const deliveryTarget = { branch: 'main', ref: 'refs/heads/main', repositoryPath: commonDir };
  const identity = { threadId: 'thread_fair', runId: 'run_fair', operationId: 'op_fair', generation: 1, deliveryTarget, lockDomain: domain };
  const context = { threadId: identity.threadId, runId: identity.runId, operationId: identity.operationId, generation: 1, deliveryTarget, purpose: 'merge' as const };
  const lockPath = meshRepositoryMergeLockPath(path.join(root, 'bridge'), commonDir);
  const lock = new MeshFileLock(lockPath, domain);
  const parent = spawn(process.execPath, ['-e', 'setInterval(()=>{},1000)'], { windowsHide: true, stdio: 'ignore' });
  const live = spawn(process.execPath, ['-e', 'setInterval(()=>{},1000)'], { windowsHide: true, stdio: 'ignore' });
  assert.ok(parent.pid && live.pid); const parentBirth = getProcessBirthId(parent.pid), liveBirth = getProcessBirthId(live.pid);
  assert.ok(parentBirth && liveBirth);
  let release: (() => void) | undefined;
  t.after(async () => {
    setWindowsDescendantSnapshotProvider(undefined);
    if (parent.exitCode === null) parent.kill();
    if (live.exitCode === null) live.kill();
    try {
      const owner = JSON.parse(fs.readFileSync(lockPath + '.owner.json', 'utf8'));
      for (const tree of owner.protectedTrees || []) if (tree.guardianPid && tree.guardianBirthId) stopWindowsProcessIdentity(tree.guardianPid, tree.guardianBirthId);
    } catch {}
    if (release) await lock.releaseAndConfirm(release, 1_000).catch(() => false);
    fs.rmSync(root, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
  });
  release = await lock.acquire(undefined, undefined, 10_000, true, false, identity, context); assert.ok(release);
  setWindowsDescendantSnapshotProvider(async () => []);
  await lock.attachChildPid(parent.pid, undefined, parentBirth);
  const lease = (lock as any).activeLease; (lock as any).stopProtectedTreeWatcher(lease);
  while (lease.protectedTreeScanActive) await new Promise(resolve => setTimeout(resolve, 25));
  const missing = { pid: 2147483000, birthId: '134400000000000001' };
  setWindowsDescendantSnapshotProvider(async pid => pid === parent.pid ? [missing, { pid: live.pid!, birthId: liveBirth }] : []);
  assert.equal(await (lock as any).scanProtectedTrees(lease, false), false);
  const owner = JSON.parse(fs.readFileSync(lockPath + '.owner.json', 'utf8'));
  assert.ok(owner.pendingProtectedChildren.some((item: any) => item.pid === missing.pid && item.birthId === missing.birthId));
  const registered = owner.protectedChildren.find((item: any) => item.pid === live.pid && item.birthId === liveBirth);
  assert.equal(registered?.witnessedBy?.guardianPid, owner.protectedTrees[0].guardianPid);
  assert.equal(registered?.witnessedBy?.jobName, owner.protectedTrees[0].jobName);
  const host = path.resolve(__dirname, '../../bin/agent-bridge-windows-job.exe');
  assert.equal(spawnSync(host, ['--query-tree-member', owner.protectedTrees[0].jobName, String(live.pid), liveBirth], { windowsHide: true }).status, 3);
  assert.equal(await lock.releaseAndConfirm(release, 1_000), false, 'the unconfirmed first identity blocks release');
});

for (const finalScan of [false, true]) test(`Windows repository retains an unacknowledged ${finalScan ? 'final' : 'ordinary'} scan identity after it disappears from later scans`, { skip: process.platform !== 'win32' }, async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-repository-pending-child-'));
  const commonDir = path.join(root, 'common'); fs.mkdirSync(commonDir);
  const domain = { kind: 'repository' as const, commonDir };
  const deliveryTarget = { branch: 'main', ref: 'refs/heads/main', repositoryPath: commonDir };
  const identity = { threadId: 'thread_pending_child', runId: 'run_pending_child', operationId: 'op_pending_child', generation: 1, deliveryTarget, lockDomain: domain };
  const context = { threadId: identity.threadId, runId: identity.runId, operationId: identity.operationId, generation: 1, deliveryTarget, purpose: 'merge' as const };
  const lockPath = meshRepositoryMergeLockPath(path.join(root, 'bridge'), commonDir);
  const lock = new MeshFileLock(lockPath, domain);
  const child = spawn(process.execPath, ['-e', 'setInterval(()=>{},1000)'], { windowsHide: true, stdio: 'ignore' });
  assert.ok(child.pid); const birth = getProcessBirthId(child.pid); assert.ok(birth);
  let helper: MeshLockHelperEvidence | undefined;
  t.after(async () => {
    setWindowsDescendantSnapshotProvider(undefined);
    if (child.exitCode === null) child.kill();
    try {
      const record = JSON.parse(fs.readFileSync(lockPath + '.owner.json', 'utf8'));
      for (const tree of record.protectedTrees || []) if (tree.guardianPid && tree.guardianBirthId) stopWindowsProcessIdentity(tree.guardianPid, tree.guardianBirthId);
    } catch {}
    if (helper) {
      try { fs.writeFileSync(helper.channelPath + '.cancel', 'cancel'); } catch {}
      if (helper.pid && helper.birthId) {
        const deadline = Date.now() + 10_000;
        while (Date.now() < deadline && probeProcessIdentity(helper.pid, helper.birthId) !== 'exited') await new Promise(resolve => setTimeout(resolve, 25));
      }
    }
    fs.rmSync(root, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
  });
  const release = await lock.acquire(undefined, undefined, 10_000, true, false, identity, context); assert.ok(release);
  setWindowsDescendantSnapshotProvider(async () => []);
  await lock.attachChildPid(child.pid, undefined, birth);
  helper = lock.getActiveHelperEvidence(); assert.ok(helper);
  const lease = (lock as any).activeLease;
  (lock as any).stopProtectedTreeWatcher(lease);
  while (lease.protectedTreeScanActive) await new Promise(resolve => setTimeout(resolve, 25));
  const candidate = { pid: 2147483000, birthId: '134400000000000001' };
  let emitted = false;
  setWindowsDescendantSnapshotProvider(async pid => {
    if (pid === child.pid && !emitted) { emitted = true; return [candidate]; }
    return [];
  });
  if (finalScan) assert.equal(await lock.releaseAndConfirm(release, 10_000), false);
  else assert.equal(await (lock as any).scanProtectedTrees(lease, false), false);
  const first = JSON.parse(fs.readFileSync(lockPath + '.owner.json', 'utf8'));
  assert.deepEqual(first.pendingProtectedChildren.map((entry: any) => [entry.pid, entry.birthId]), [[candidate.pid, candidate.birthId]]);
  assert.equal(first.pendingProtectedChildren[0].sourcePid, child.pid);
  assert.equal(first.pendingProtectedChildren[0].jobName, first.protectedTrees[0].jobName);
  assert.equal(await lock.releaseAndConfirm(release, 10_000), false);
  const second = JSON.parse(fs.readFileSync(lockPath + '.owner.json', 'utf8'));
  assert.deepEqual(second.pendingProtectedChildren, first.pendingProtectedChildren);
  assert.equal(fs.existsSync(helper.channelPath + '.release'), false);
  setWindowsDescendantSnapshotProvider(undefined);
  child.kill(); await waitForExit(child);
  const pendingReceipt = JSON.parse(fs.readFileSync(lockPath + '.owner.json', 'utf8'));
  assert.match(verifyScopedRepositoryOwnerExitReceipt(pendingReceipt, lockPath, domain).reason || '', /unconfirmed protected process identities/i);
  const successor = new MeshFileLock(lockPath, domain);
  try {
    const next = await successor.acquire(undefined, undefined, 2_000, true, false,
      { ...identity, runId: 'next_run', operationId: 'next_operation', generation: 2 },
      { ...context, runId: 'next_run', operationId: 'next_operation', generation: 2 });
    assert.equal(next, undefined, 'the still-held OS lock cannot admit a successor');
  } catch (error) { assert.match(String((error as Error)?.message || error), /unconfirmed protected process identities|quarantined/i); }
});

test('repository tree boundary survives root exit and helper crash, blocks another ref and public cleanup, and recovers only after the full tree exits', async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-repository-tree-boundary-'));
  const repo = path.join(root, 'repo'); const otherRepo = path.join(root, 'other-repo');
  const storage = path.join(root, 'bridge'); const gate = path.join(root, 'root-go'); const exitGate = path.join(root, 'root-exit'); const descendantFile = path.join(root, 'descendant.pid');
  fs.mkdirSync(repo); fs.mkdirSync(otherRepo); initRepo(repo); initRepo(otherRepo);
  const target = resolveGitRepository(repo, storage); const otherIdentity = resolveGitMergeLockIdentity(otherRepo);
  const previousProtocol = process.env.MESH_MERGE_LOCK_PROTOCOL;
  enableTestMergeLockProtocol({ storageDir: storage, explicitEnable: true, expectedVersion: 'test',
    components: [{ component: 'extension-host', version: 'test' }, { component: 'standalone-mcp', version: 'test' }],
    shutdownPreflight: { ready: true, checkedAt: new Date().toISOString(), expectedVersion: 'test',
      components: [{ component: 'extension-host', version: 'test' }, { component: 'standalone-mcp', version: 'test' }], blockers: [] },
    runtimeActivation: { ready: true, checkedAt: new Date().toISOString(), inventoryPath: path.join(storage, 'v2-runtime-components.json'),
      components: [{ component: 'extension-host', version: 'test' }, { component: 'standalone-mcp', version: 'test' }], blockers: [] } });
  process.env.MESH_MERGE_LOCK_PROTOCOL = 'repo-ref-v1';
  const domain = { kind: 'repository' as const, commonDir: target.commonDir! };
  const lockPath = meshRepositoryMergeLockPath(storage, domain.commonDir);
  const identity = { threadId: 'thread_tree_boundary', runId: 'run_tree_boundary', operationId: 'op_tree_boundary', generation: 1,
    deliveryTarget: target.deliveryTarget!, lockDomain: domain };
  const ownerContext = { threadId: identity.threadId, runId: identity.runId, operationId: identity.operationId, generation: 1,
    deliveryTarget: target.deliveryTarget!, purpose: 'merge' as const };
  const script = `const fs=require('fs'),{spawn}=require('child_process'); const gate=${JSON.stringify(gate)}, exitGate=${JSON.stringify(exitGate)}, out=${JSON.stringify(descendantFile)}; const poll=setInterval(()=>{if(!fs.existsSync(gate))return;clearInterval(poll);const child=spawn(process.execPath,['-e',\"process.stdout.write('ready');setInterval(()=>{},1000)\"],{stdio:['ignore','pipe','ignore'],windowsHide:true,detached:true});child.stdout.once('data',()=>{fs.writeFileSync(out,String(child.pid));const wait=setInterval(()=>{if(fs.existsSync(exitGate)){clearInterval(wait);process.exit(0);}},10);});},10);`;
  const rootProcess = spawn(process.execPath, ['-e', script], { stdio: 'ignore', windowsHide: true, detached: process.platform !== 'win32' });
  const childBirthId = rootProcess.pid ? getProcessBirthId(rootProcess.pid) : undefined;
  const owner = new MeshFileLock(lockPath, domain); const successor = new MeshFileLock(lockPath, domain);
  const independentRepo = new MeshFileLock(meshRepositoryMergeLockPath(storage, otherIdentity.commonDir), { kind: 'repository', commonDir: otherIdentity.commonDir });
  const store = new TaskStore(storage);
  const taskId = 'thread_public_cleanup_tree_guard';
  const taskWorktree = createTaskWorktree(target, taskId, storage);
  store.upsertTask(thread(taskId, taskWorktree));
  const control = new TaskControlService(store, undefined, undefined, storage);
  let release: (() => void) | undefined; let independentRelease: (() => void) | undefined;
  let descendantPid: number | undefined;
  t.after(async () => {
    store.dispose();
    if (descendantPid) { try { process.kill(descendantPid, 'SIGKILL'); } catch {} await waitForProcessExit(descendantPid).catch(() => undefined); }
    if (rootProcess.exitCode === null && rootProcess.signalCode === null) rootProcess.kill();
    if (release) await owner.releaseAndConfirm(release, 1_000).catch(() => false);
    if (independentRelease) await independentRepo.releaseAndConfirm(independentRelease).catch(() => false);
    if (previousProtocol === undefined) delete process.env.MESH_MERGE_LOCK_PROTOCOL; else process.env.MESH_MERGE_LOCK_PROTOCOL = previousProtocol;
    fs.rmSync(root, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
  });
  release = await owner.acquire(undefined, undefined, undefined, true, false, identity, ownerContext);
  assert.ok(release); assert.ok(rootProcess.pid && childBirthId);
  await owner.attachChildPid(rootProcess.pid, undefined, childBirthId);
  const helperEvidence = owner.getActiveHelperEvidence();
  assert.ok(helperEvidence);
  fs.writeFileSync(gate, 'go');
  await waitFor(descendantFile, 250);
  descendantPid = Number(fs.readFileSync(descendantFile, 'utf8').trim());
  assert.ok(Number.isSafeInteger(descendantPid) && descendantPid > 0);
  assert.notEqual(probeProcessIdentity(descendantPid), 'exited', 'controlled descendant is alive before the root exits');
  const scanDeadline = Date.now() + 5_000;
  while (Date.now() < scanDeadline && !JSON.parse(fs.readFileSync(`${lockPath}.owner.json`, 'utf8')).protectedChildren.some((item: any) => item.pid === descendantPid)) {
    await new Promise(resolve => setTimeout(resolve, 25));
  }
  assert.ok(JSON.parse(fs.readFileSync(`${lockPath}.owner.json`, 'utf8')).protectedChildren.some((item: any) => item.pid === descendantPid),
    `the owner persists the descendant before its registered root may exit; receipt=${fs.readFileSync(`${lockPath}.owner.json`, 'utf8')}`);
  const treeJob = JSON.parse(fs.readFileSync(`${lockPath}.owner.json`, 'utf8')).protectedTrees[0].jobName as string;
  if (process.platform === 'win32') {
    assert.equal(spawnSync(path.resolve(__dirname, '../../bin/agent-bridge-windows-job.exe'), ['--query-tree', treeJob], { windowsHide: true }).status, 3,
      'the durable Windows Job contains both the controlled root tree before root exit');
  } else {
    assert.equal(JSON.parse(fs.readFileSync(`${lockPath}.owner.json`, 'utf8')).protectedTrees[0].processGroupId, rootProcess.pid,
      'the POSIX process group is registered before the root is released');
  }
  fs.writeFileSync(exitGate, 'exit');
  await waitForExit(rootProcess);
  assert.equal(probeProcessIdentity(rootProcess.pid, childBirthId), 'exited', 'registered root has exited');
  assert.notEqual(probeProcessIdentity(descendantPid), 'exited', `descendant remains alive after root exit${process.platform === 'win32' ? `; tasklist=${spawnSync('tasklist', ['/FI', `PID eq ${descendantPid}`], { encoding: 'utf8' }).stdout}` : ''}`);
  assert.equal(owner.confirmHelperExit(helperEvidence), false, 'helper exit and root exit are insufficient while the descendant is alive');

  const ownerRecord = JSON.parse(fs.readFileSync(`${lockPath}.owner.json`, 'utf8'));
  assert.equal(ownerRecord.protectedTrees[0].state, 'bound');
  if (process.platform === 'win32') {
    assert.equal(ownerRecord.protectedTrees[0].kind, 'windows-job');
    assert.ok(ownerRecord.protectedTrees[0].guardianPid && ownerRecord.protectedTrees[0].jobName);
  } else assert.equal(ownerRecord.protectedTrees[0].processGroupId, rootProcess.pid);
  process.kill(ownerRecord.helperPid, process.platform === 'win32' ? 'SIGTERM' : 'SIGKILL');
  await waitForProcessExit(ownerRecord.helperPid);
  assert.equal(await owner.releaseAndConfirm(release, 1_000), false, 'helper exit cannot confirm a still-live protected tree');
  assert.equal(JSON.parse(fs.readFileSync(`${lockPath}.owner.json`, 'utf8')).releaseRequested, true, 'release request is durable even when helper exit is unconfirmed');
  await assert.rejects(successor.acquire(undefined, undefined, 5_000, true, false,
    { ...identity, runId: 'run_tree_successor', operationId: 'op_tree_successor', generation: 2 },
    { ...ownerContext, runId: 'run_tree_successor', operationId: 'op_tree_successor', generation: 2 }), /quarantined|process-tree boundary/i);

  independentRelease = await independentRepo.acquire(undefined, undefined, 2_000, true, false,
    { ...identity, threadId: 'thread_independent_tree', runId: 'run_independent_tree', operationId: 'op_independent_tree', generation: 1,
      deliveryTarget: { ...identity.deliveryTarget, repositoryPath: otherRepo }, lockDomain: { kind: 'repository', commonDir: otherIdentity.commonDir } },
    { ...ownerContext, threadId: 'thread_independent_tree', runId: 'run_independent_tree', operationId: 'op_independent_tree',
      deliveryTarget: { ...identity.deliveryTarget, repositoryPath: otherRepo } });
  assert.ok(independentRelease, 'a different repository can proceed while this tree remains alive');
  assert.equal(await independentRepo.releaseAndConfirm(independentRelease), true); independentRelease = undefined;

  const deletion = await control.deleteTask(taskId, 'hold cleanup until repository tree exits', 'test', true);
  assert.equal(deletion.status, 'DELETED');
  assert.equal(fs.existsSync(taskWorktree.path), true, 'public delete retains the worktree while the repository tree is unresolved');
  assert.ok(gitOutput(taskWorktree.mainPath, ['rev-parse', `refs/heads/${taskWorktree.taskBranch}`]),
    'public delete retains the task branch while the repository tree is unresolved');

  process.kill(descendantPid, 'SIGKILL');
  await waitForProcessExit(descendantPid);
  if (process.platform === 'win32') assert.equal(await owner.releaseAndConfirm(release, 20_000), true,
    'the original owner seals and verifies its guardian proof even when the helper has crashed');
  const recovered = await successor.acquire(undefined, undefined, 15_000, true, false,
    { ...identity, runId: 'run_tree_recovery', operationId: 'op_tree_recovery', generation: 3 },
    { ...ownerContext, runId: 'run_tree_recovery', operationId: 'op_tree_recovery', generation: 3, purpose: 'recovery' });
  assert.ok(recovered, 'same-domain takeover becomes admissible only after the full protected tree exits');
  assert.equal(await successor.releaseAndConfirm(recovered), true);
  const retry = await control.deleteTask(taskId, 'retry after verified tree exit', 'test', true);
  assert.equal(retry.status, 'DELETED');
  assert.equal(fs.existsSync(taskWorktree.path), false, 'public cleanup succeeds after exact tree exit proof');
});

test('repository owner crash before seal retains quarantine for a registered live descendant', async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-repository-owner-crash-tree-'));
  const repo = path.join(root, 'repo'); const otherRepo = path.join(root, 'other-repo'); const storage = path.join(root, 'bridge');
  const startRoot = path.join(root, 'start-root'); const exitRoot = path.join(root, 'exit-root');
  const descendantFile = path.join(root, 'descendant.pid'); const ownerReady = path.join(root, 'owner.ready');
  fs.mkdirSync(repo); fs.mkdirSync(otherRepo); initRepo(repo); initRepo(otherRepo);
  const commonDir = resolveGitMergeLockIdentity(repo).commonDir; const otherCommonDir = resolveGitMergeLockIdentity(otherRepo).commonDir;
  const domain = { kind: 'repository' as const, commonDir }; const lockPath = meshRepositoryMergeLockPath(storage, commonDir);
  const deliveryTarget = { branch: 'master', ref: 'refs/heads/master', repositoryPath: repo };
  const identity = { threadId: 'thread_owner_crash_tree', runId: 'run_owner_crash_tree', operationId: 'op_owner_crash_tree', generation: 1, deliveryTarget, lockDomain: domain };
  const ownerContext = { threadId: identity.threadId, runId: identity.runId, operationId: identity.operationId, generation: 1, deliveryTarget, purpose: 'merge' as const };
  const rootScript = `const fs=require('fs'),{spawn}=require('child_process');const start=${JSON.stringify(startRoot)},end=${JSON.stringify(exitRoot)},out=${JSON.stringify(descendantFile)};const poll=setInterval(()=>{if(!fs.existsSync(start))return;clearInterval(poll);const c=spawn(process.execPath,['-e',\"setInterval(()=>{},1000)\"],{stdio:'ignore',windowsHide:true,detached:true});fs.writeFileSync(out,String(c.pid));const wait=setInterval(()=>{if(fs.existsSync(end)){clearInterval(wait);process.exit(0);}},10);},10);`;
  const protectedRoot = spawn(process.execPath, ['-e', rootScript], { stdio: 'ignore', windowsHide: true, detached: process.platform !== 'win32' });
  const rootBirthId = protectedRoot.pid ? getProcessBirthId(protectedRoot.pid) : undefined;
  const ownerScript = `const fs=require('fs');const {MeshFileLock}=require(${JSON.stringify(path.resolve(__dirname, '../bridge/merge-coordinator.js'))});const a=JSON.parse(process.argv[1]);const lock=new MeshFileLock(a.lockPath,a.domain);lock.acquire(undefined,undefined,5000,true,false,a.identity,a.context).then(async release=>{if(!release)process.exit(11);await lock.attachChildPid(a.pid,undefined,a.birthId);fs.writeFileSync(a.ready,JSON.stringify({pid:process.pid,helper:lock.getActiveHelperEvidence()}));setInterval(()=>{},1000);}).catch(e=>{fs.writeFileSync(a.ready,JSON.stringify({error:String(e)}));process.exit(12)});`;
  const ownerProcess = spawn(process.execPath, ['-e', ownerScript, JSON.stringify({ lockPath, domain, identity, context: ownerContext, pid: protectedRoot.pid, birthId: rootBirthId, ready: ownerReady })],
    { stdio: 'ignore', windowsHide: true });
  const successor = new MeshFileLock(lockPath, domain); const independent = new MeshFileLock(meshRepositoryMergeLockPath(storage, otherCommonDir), { kind: 'repository', commonDir: otherCommonDir });
  let descendantPid: number | undefined; let independentRelease: (() => void) | undefined;
  t.after(async () => {
    if (descendantPid) { try { process.kill(descendantPid, 'SIGKILL'); } catch {} await waitForProcessExit(descendantPid).catch(() => undefined); }
    if (ownerProcess.exitCode === null && ownerProcess.signalCode === null) ownerProcess.kill('SIGKILL');
    if (protectedRoot.exitCode === null && protectedRoot.signalCode === null) protectedRoot.kill('SIGKILL');
    if (independentRelease) await independent.releaseAndConfirm(independentRelease).catch(() => false);
    fs.rmSync(root, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
  });
  assert.ok(protectedRoot.pid && rootBirthId && ownerProcess.pid);
  await waitFor(ownerReady, 1500);
  const ownerInfo = JSON.parse(fs.readFileSync(ownerReady, 'utf8'));
  assert.equal(ownerInfo.error, undefined);
  const ownerBirthId = getProcessBirthId(ownerInfo.pid);
  assert.ok(ownerBirthId);
  fs.writeFileSync(startRoot, 'go'); await waitFor(descendantFile, 250);
  descendantPid = Number(fs.readFileSync(descendantFile, 'utf8').trim());
  if (process.platform === 'win32') assert.ok((await collectDescendantsAsync(protectedRoot.pid!, rootBirthId)).includes(descendantPid),
    `process-table recovery scan must find descendant ${descendantPid} under root ${protectedRoot.pid} (${rootBirthId}/${getProcessBirthId(descendantPid)})`);
  const ownerFile = `${lockPath}.owner.json`;
  const scanDeadline = Date.now() + 5_000;
  while (Date.now() < scanDeadline) {
    const record = JSON.parse(fs.readFileSync(ownerFile, 'utf8'));
    if (record.protectedChildren.some((child: any) => child.pid === descendantPid)) break;
    await new Promise(resolve => setTimeout(resolve, 50));
  }
  assert.ok(JSON.parse(fs.readFileSync(ownerFile, 'utf8')).protectedChildren.some((child: any) => child.pid === descendantPid),
    `the durable owner journal captures the post-registration descendant while its root is still alive; receipt=${fs.readFileSync(ownerFile, 'utf8')}`);
  fs.writeFileSync(exitRoot, 'exit');
  await waitForExit(protectedRoot);
  if (process.platform === 'win32') spawnSync('taskkill', ['/PID', String(ownerInfo.pid), '/F'], { encoding: 'utf8', windowsHide: true });
  else process.kill(ownerInfo.pid, 'SIGKILL');
  const ownerExitDeadline = Date.now() + 10_000;
  while (probeProcessIdentity(ownerInfo.pid, ownerBirthId) !== 'exited' && Date.now() < ownerExitDeadline) await new Promise(resolve => setTimeout(resolve, 25));
  assert.equal(probeProcessIdentity(ownerInfo.pid, ownerBirthId), 'exited', 'the exact lock owner process is confirmed crashed');
  assert.notEqual(probeProcessIdentity(descendantPid), 'exited');
  if (process.platform === 'win32') spawnSync('taskkill', ['/PID', String(ownerInfo.helper.pid), '/F'], { encoding: 'utf8', windowsHide: true });
  else process.kill(ownerInfo.helper.pid, 'SIGKILL');
  const helperExitDeadline = Date.now() + 10_000;
  while (probeProcessIdentity(ownerInfo.helper.pid, ownerInfo.helper.birthId) !== 'exited' && Date.now() < helperExitDeadline) await new Promise(resolve => setTimeout(resolve, 25));
  assert.equal(probeProcessIdentity(ownerInfo.helper.pid, ownerInfo.helper.birthId), 'exited', 'the exact registered helper is confirmed crashed');
  await assert.rejects(successor.acquire(undefined, undefined, 500, true, false,
    { ...identity, runId: 'run_owner_crash_successor', operationId: 'op_owner_crash_successor', generation: 2 },
    { ...ownerContext, runId: 'run_owner_crash_successor', operationId: 'op_owner_crash_successor', generation: 2 }), /quarantined|protected child|process-tree/i);
  independentRelease = await independent.acquire(undefined, undefined, 2_000, true, false,
    { ...identity, threadId: 'thread_owner_crash_other_repo', runId: 'run_owner_crash_other_repo', operationId: 'op_owner_crash_other_repo',
      deliveryTarget: { ...deliveryTarget, repositoryPath: otherRepo }, lockDomain: { kind: 'repository', commonDir: otherCommonDir } },
    { ...ownerContext, threadId: 'thread_owner_crash_other_repo', runId: 'run_owner_crash_other_repo', operationId: 'op_owner_crash_other_repo',
      deliveryTarget: { ...deliveryTarget, repositoryPath: otherRepo } });
  assert.ok(independentRelease, 'owner crash quarantine is scoped to the original repository');
  assert.equal(await independent.releaseAndConfirm(independentRelease), true); independentRelease = undefined;
  process.kill(descendantPid, 'SIGKILL'); await waitForProcessExit(descendantPid);
  if (process.platform === 'win32') {
    await assert.rejects(successor.acquire(undefined, undefined, 5_000, true, false,
      { ...identity, runId: 'run_owner_crash_recovery', operationId: 'op_owner_crash_recovery', generation: 3 },
      { ...ownerContext, runId: 'run_owner_crash_recovery', operationId: 'op_owner_crash_recovery', generation: 3, purpose: 'recovery' }), /proof|receipt|quarantined/i,
    'an owner crash before sealing cannot synthesize a guardian proof');
    return;
  }
  const recovery = await successor.acquire(undefined, undefined, 5_000, true, false,
    { ...identity, runId: 'run_owner_crash_recovery', operationId: 'op_owner_crash_recovery', generation: 3 },
    { ...ownerContext, runId: 'run_owner_crash_recovery', operationId: 'op_owner_crash_recovery', generation: 3, purpose: 'recovery' });
  assert.ok(recovery); assert.equal(await successor.releaseAndConfirm(recovery), true);
});

test('public deletion gates its real Git ref transaction behind the repository tree receipt across helper crash', async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-public-delete-git-gate-'));
  const repo = path.join(root, 'repo'); const storage = path.join(root, 'bridge');
  fs.mkdirSync(repo); initRepo(repo);
  const target = resolveGitRepository(repo, storage);
  const taskId = 'thread_public_delete_tree_gate';
  const worktree = createTaskWorktree(target, taskId, storage);
  const candidate = gitOutput(repo, ['rev-parse', 'HEAD']);
  git(repo, 'update-ref', `refs/mesh/candidates/${taskId}`, candidate);
  const store = new TaskStore(storage);
  const historical = thread(taskId, worktree);
  delete historical.worktree!.deliveryTarget;
  store.upsertTask(historical);
  const commonDir = resolveGitMergeLockIdentity(repo).commonDir;
  const repoLockPath = meshRepositoryMergeLockPath(storage, commonDir);
  const ownerSnapshot = path.join(root, 'hook-owner.json'); const hookEntered = path.join(root, 'hook-entered');
  const hookRelease = path.join(root, 'hook-release'); const childReady = path.join(root, 'delete-owner-ready');
  const childResult = path.join(root, 'delete-result');
  const hookDir = path.join(commonDir, 'hooks'); fs.mkdirSync(hookDir, { recursive: true });
  const hook = path.join(hookDir, 'reference-transaction');
  fs.writeFileSync(hook, `#!/bin/sh\nif [ "$1" = prepared ]; then\n  cp "$MESH_TEST_REPO_OWNER" "$MESH_TEST_OWNER_SNAPSHOT"\n  touch "$MESH_TEST_HOOK_ENTERED"\n  while [ ! -f "$MESH_TEST_HOOK_RELEASE" ]; do sleep 0.05; done\nfi\nexit 0\n`);
  try { fs.chmodSync(hook, 0o755); } catch {}
  const previousProtocol = process.env.MESH_MERGE_LOCK_PROTOCOL;
  const previousHookEnv = {
    owner: process.env.MESH_TEST_REPO_OWNER, snapshot: process.env.MESH_TEST_OWNER_SNAPSHOT,
    entered: process.env.MESH_TEST_HOOK_ENTERED, release: process.env.MESH_TEST_HOOK_RELEASE,
  };
  const gate = enableTestMergeLockProtocol({ storageDir: storage, explicitEnable: true, expectedVersion: 'test',
    components: [{ component: 'extension-host', version: 'test' }, { component: 'standalone-mcp', version: 'test' }],
    shutdownPreflight: { ready: true, checkedAt: new Date().toISOString(), expectedVersion: 'test',
      components: [{ component: 'extension-host', version: 'test' }, { component: 'standalone-mcp', version: 'test' }], blockers: [] },
    runtimeActivation: { ready: true, checkedAt: new Date().toISOString(), inventoryPath: path.join(storage, 'components.json'),
      components: [{ component: 'extension-host', version: 'test' }, { component: 'standalone-mcp', version: 'test' }], blockers: [] } });
  process.env.MESH_MERGE_LOCK_PROTOCOL = 'repo-ref-v1';
  const childScript = `const fs=require('fs');const platform=require(${JSON.stringify(path.resolve(__dirname,'../bridge/platform.js'))});const mesh=require(${JSON.stringify(path.resolve(__dirname,'../bridge/mesh-file-lock.js'))});const {TaskStore}=require(${JSON.stringify(path.resolve(__dirname,'../bridge/task-store.js'))});const {TaskControlService}=require(${JSON.stringify(path.resolve(__dirname,'../bridge/task-control.js'))});const a=JSON.parse(process.argv[1]);let receiptTimer;const timer=setInterval(()=>{if(!fs.existsSync(a.inject))return;clearInterval(timer);const o=JSON.parse(fs.readFileSync(a.snapshot,'utf8'));const provider=(pid,birth)=>{if(pid===o.helperPid&&birth===o.helperBirthId)return 'unknown';platform.setProcessProbeProvider(undefined);try{return platform.probeProcessIdentity(pid,birth)}finally{platform.setProcessProbeProvider(provider)}};platform.setProcessProbeProvider(provider);receiptTimer=setInterval(()=>{try{const current=JSON.parse(fs.readFileSync(o.lockPath+'.owner.json','utf8'));const p=current.predecessorReceipt;if(p&&p.token===o.token){const result=mesh.verifyScopedRepositoryOwnerExitReceipt({...p,version:1,lockPath:o.lockPath},o.lockPath,o.lockDomain);if(result.confirmed){fs.writeFileSync(a.inject+'.receipt',JSON.stringify(p));clearInterval(receiptTimer)}}}catch{}},5);fs.writeFileSync(a.inject+'.ack','ok')},20);const s=new TaskStore(a.storage);const c=new TaskControlService(s,undefined,undefined,a.storage);fs.writeFileSync(a.ready,JSON.stringify({pid:process.pid}));c.deleteTask(a.taskId,'public deletion tree gate','test',true).then(r=>{clearInterval(timer);clearInterval(receiptTimer);fs.writeFileSync(a.result,JSON.stringify(r));s.dispose();}).catch(e=>{clearInterval(timer);clearInterval(receiptTimer);fs.writeFileSync(a.result,JSON.stringify({error:String(e)}));process.exitCode=1;s.dispose()});`;
  process.env.MESH_TEST_REPO_OWNER = `${repoLockPath}.owner.json`;
  process.env.MESH_TEST_OWNER_SNAPSHOT = ownerSnapshot;
  process.env.MESH_TEST_HOOK_ENTERED = hookEntered;
  process.env.MESH_TEST_HOOK_RELEASE = hookRelease;
  const inject = path.join(root, 'inject-unknown');
  const deletingHost = spawn(process.execPath, ['-e', childScript, JSON.stringify({ storage, taskId, ready: childReady, result: childResult, inject, snapshot: ownerSnapshot })], {
    env: { ...process.env, MESH_MERGE_LOCK_PROTOCOL: 'repo-ref-v1', MESH_TEST_REPO_OWNER: `${repoLockPath}.owner.json`,
      MESH_TEST_OWNER_SNAPSHOT: ownerSnapshot, MESH_TEST_HOOK_ENTERED: hookEntered, MESH_TEST_HOOK_RELEASE: hookRelease },
    stdio: 'ignore', windowsHide: true,
  });
  const deletingHostBirth = deletingHost.pid ? getProcessBirthId(deletingHost.pid) : undefined;
  const successor = new MeshFileLock(meshRepositoryMergeLockPath(storage, commonDir), { kind: 'repository', commonDir });
  t.after(async () => {
    if (!fs.existsSync(hookRelease)) fs.writeFileSync(hookRelease, 'release');
    if (deletingHost.exitCode === null && deletingHost.signalCode === null) {
      await Promise.race([waitForExit(deletingHost), new Promise<void>(resolve => setTimeout(resolve, 5_000))]);
      if (deletingHost.exitCode === null && deletingHost.signalCode === null && deletingHost.pid && deletingHostBirth) {
        if (process.platform === 'win32') stopWindowsProcessIdentity(deletingHost.pid, deletingHostBirth);
        else killPidTree(deletingHost.pid);
        await Promise.race([waitForExit(deletingHost), new Promise<void>(resolve => setTimeout(resolve, 5_000))]);
      }
    }
    if (previousProtocol === undefined) delete process.env.MESH_MERGE_LOCK_PROTOCOL; else process.env.MESH_MERGE_LOCK_PROTOCOL = previousProtocol;
    if (previousHookEnv.owner === undefined) delete process.env.MESH_TEST_REPO_OWNER; else process.env.MESH_TEST_REPO_OWNER = previousHookEnv.owner;
    if (previousHookEnv.snapshot === undefined) delete process.env.MESH_TEST_OWNER_SNAPSHOT; else process.env.MESH_TEST_OWNER_SNAPSHOT = previousHookEnv.snapshot;
    if (previousHookEnv.entered === undefined) delete process.env.MESH_TEST_HOOK_ENTERED; else process.env.MESH_TEST_HOOK_ENTERED = previousHookEnv.entered;
    if (previousHookEnv.release === undefined) delete process.env.MESH_TEST_HOOK_RELEASE; else process.env.MESH_TEST_HOOK_RELEASE = previousHookEnv.release;
    store.dispose(); fs.rmSync(root, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
  });
  const hookDeadline = Date.now() + 30_000;
  while (!fs.existsSync(hookEntered) && !fs.existsSync(childResult) && Date.now() < hookDeadline) await new Promise(resolve => setTimeout(resolve, 25));
  assert.ok(fs.existsSync(hookEntered), `public delete reaches the prepared Git reference hook; host=${deletingHost.exitCode}/${deletingHost.signalCode}; result=${fs.existsSync(childResult) ? fs.readFileSync(childResult, 'utf8') : '(none)'}`);
  const captured = JSON.parse(fs.readFileSync(ownerSnapshot, 'utf8'));
  assert.equal(captured.ownerContext.purpose, 'cleanup');
  assert.equal(captured.lockDomain.kind, 'repository');
  assert.ok(captured.protectedTrees.length > 0, 'the root gate is durably registered before Git reaches reference-transaction prepared');
  assert.ok(captured.protectedChildren.some((child: any) => child.pid !== captured.ownerPid), 'the gated Git launcher identity is durable before the write');
  const rootTree = captured.protectedTrees[0];
  assert.equal(probeProcessIdentity(rootTree.pid, rootTree.birthId), 'alive', 'the Git launch gate remains alive inside the registered tree while the hook is held');
  if (process.platform === 'win32') assert.equal(stopWindowsProcessIdentity(captured.helperPid, captured.helperBirthId), true);
  else process.kill(captured.helperPid, 'SIGKILL');
  const helperExitDeadline = Date.now() + 10_000;
  while (probeProcessIdentity(captured.helperPid, captured.helperBirthId) !== 'exited' && Date.now() < helperExitDeadline) await new Promise(resolve => setTimeout(resolve, 25));
  assert.equal(probeProcessIdentity(captured.helperPid, captured.helperBirthId), 'exited', 'the exact old helper is confirmed crashed');
  if (process.platform === 'win32') {
    const witnessDir = path.dirname(repoLockPath);
    const witnessDeadline = Date.now() + 10_000;
    let found = false;
    while (!found && Date.now() < witnessDeadline) {
      found = fs.readdirSync(witnessDir).some(name => name.startsWith('exit-witness-') && name.endsWith('.exited') && fs.readFileSync(path.join(witnessDir, name), 'utf8').startsWith(`${captured.helperPid}:${captured.helperBirthId}|`));
      if (!found) await new Promise(resolve => setTimeout(resolve, 25));
    }
    assert.ok(found, 'the original helper exact exit witness was published');
    fs.writeFileSync(inject, 'unknown');
    await waitFor(inject + '.ack', 300);
  }
  let prematureSuccessor: (() => void) | undefined;
  try { prematureSuccessor = await successor.acquire(undefined, undefined, 1_000, true, false,
    { threadId: taskId, runId: 'cleanup-successor-run', operationId: 'cleanup-successor-op', generation: 2,
      deliveryTarget: { branch: worktree.taskBranch || worktree.branch || '', ref: 'refs/heads/master', repositoryPath: repo }, lockDomain: { kind: 'repository', commonDir } },
    { threadId: taskId, runId: 'cleanup-successor-run', operationId: 'cleanup-successor-op', generation: 2, purpose: 'cleanup' }); }
  catch { /* The durable predecessor receipt may reject after the OS mutex is abandoned. */ }
  if (prematureSuccessor) await successor.releaseAndConfirm(prematureSuccessor).catch(() => false);
  assert.equal(prematureSuccessor, undefined, 'another ref cannot acquire the repo domain while the prepared Git hook subtree is alive');
  fs.writeFileSync(hookRelease, 'release');
  const resultDeadline = Date.now() + 45_000;
  while (!fs.existsSync(childResult) && Date.now() < resultDeadline) await new Promise(resolve => setTimeout(resolve, 25));
  assert.ok(fs.existsSync(childResult), 'the public deletion host persisted its result within 45 seconds');
  const deletionResult = JSON.parse(fs.readFileSync(childResult, 'utf8'));
  assert.equal(deletionResult.status, 'DELETED', JSON.stringify(deletionResult));
  assert.doesNotMatch(deletionResult.message || '', /cleanup remains pending|could not be confirmed/i, JSON.stringify(deletionResult));
  if (process.platform === 'win32') {
    assert.ok(fs.existsSync(inject + '.receipt'), 'the original predecessor receipt was verified while its helper probe remained unknown');
    assert.equal(JSON.parse(fs.readFileSync(inject + '.receipt', 'utf8')).token, captured.token);
  }
  let hostTimer: NodeJS.Timeout | undefined;
  try {
    await Promise.race([waitForExit(deletingHost), new Promise<never>((_, reject) => { hostTimer = setTimeout(() => reject(new Error('Public deletion host did not exit within 60 seconds.')), 60_000); })]);
  } finally { if (hostTimer) clearTimeout(hostTimer); }
  assert.equal(fs.existsSync(worktree.path), false, JSON.stringify(deletionResult));
  assert.notEqual(spawnSync('git', ['-C', repo, 'show-ref', '--verify', '--quiet', `refs/mesh/candidates/${taskId}`], { windowsHide: true }).status, 0,
    'the original public deletion transaction removed the candidate ref');
  const rootExitDeadline = Date.now() + 10_000;
  while (probeProcessIdentity(rootTree.pid, rootTree.birthId) !== 'exited' && Date.now() < rootExitDeadline) await new Promise(resolve => setTimeout(resolve, 25));
  assert.equal(probeProcessIdentity(rootTree.pid, rootTree.birthId), 'exited');
  const recovered = await successor.acquire(undefined, undefined, 15_000, true, false,
    { threadId: taskId, runId: 'cleanup-recovery-run', operationId: 'cleanup-recovery-op', generation: 3,
      deliveryTarget: { branch: worktree.taskBranch || worktree.branch || '', ref: 'refs/heads/master', repositoryPath: repo }, lockDomain: { kind: 'repository', commonDir } },
    { threadId: taskId, runId: 'cleanup-recovery-run', operationId: 'cleanup-recovery-op', generation: 3, purpose: 'recovery' });
  assert.ok(recovered, 'recovery is admitted after the gated Git process tree has exited');
  assert.equal(await successor.releaseAndConfirm(recovered), true);
  const control = new TaskControlService(store, undefined, undefined, storage);
  let retried = await control.deleteTask(taskId, 'retry public deletion', 'test', true);
  assert.equal(retried.status, 'DELETED');
  // The confirmed predecessor is gone. A busy launcher may still leave cleanup
  // retryable under load, so exercise the same public retry until it settles.
  const retryDeadline = performance.now() + 60_000;
  while (fs.existsSync(worktree.path) && performance.now() < retryDeadline &&
      /retryable|remains pending/.test(retried.message)) {
    await new Promise(resolve => setTimeout(resolve, 100));
    retried = await control.deleteTask(taskId, 'retry public deletion', 'test', true);
  }
  assert.equal(fs.existsSync(worktree.path), false, retried.message);
});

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
  const identity = { threadId: 'host-loss-gate', runId: 'host-loss-gate-run', operationId: 'host-loss-gate-op', generation: 1,
    deliveryTarget: { branch: 'mesh-host-loss-test', ref: 'refs/heads/mesh-host-loss-test', repositoryPath: root, checkoutPath: root, baseCommit: 'a'.repeat(40) } };
  const release = await lock.acquire(undefined, undefined, 5_000, true, true, identity);
  assert.ok(release);
  const lease = lock.getNativeJobLease();
  assert.ok(lease);
  const hostStartsWithLease = windowsMergeHostStartupCount();
  const workerMarker = path.join(root, 'worker-ran');
  const launcher = await spawnWindowsMergeJob(process.execPath, ['-e', `require('fs').writeFileSync(${JSON.stringify(workerMarker)}, 'ran')`],
    { stdio: 'ignore' }, path.join(root, 'launchers'), getProcessBirthId(process.pid!) || '', lease);
  t.after(async () => {
    try { launcher.kill(); } catch { /* already stopped by the kernel Job */ }
    try { stopWindowsProcessIdentity(lease.hostPid, lease.hostBirthId); } catch { /* host may already be gone */ }
    lock.dispose(); contender.dispose();
    fs.rmSync(root, { recursive: true, force: true, maxRetries: 10, retryDelay: 100 });
  });
  const binding = await bindWindowsMergeJob(launcher, lease);
  assert.equal(binding.pid, launcher.pid, 'launcher registration is complete while the business start gate remains closed');
  assert.equal(fs.existsSync(path.join(root, 'launchers', `bridge-job-${(require('../bridge/windows-job') as any).windowsJobOf(launcher).id}.child-bound`)), false);
  assert.equal(stopWindowsProcessIdentity(lease.hostPid, lease.hostBirthId), true, 'the exact original native host is terminated');
  const hostExitDeadline = Date.now() + 10_000;
  while (probeProcessIdentity(lease.hostPid, lease.hostBirthId) !== 'exited' && Date.now() < hostExitDeadline) await new Promise(resolve => setTimeout(resolve, 25));
  assert.equal(probeProcessIdentity(lease.hostPid, lease.hostBirthId), 'exited');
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
  // Check the stale lease in isolation. A fresh contender can start a host
  // to check the durable predecessor receipt, even when it cannot acquire.
  lock.dispose();
  await new Promise(resolve => setTimeout(resolve, 100));
  assert.equal(windowsMergeHostStartupCount(), hostStartsWithLease,
    'a stale reserve or disposal cannot launch a replacement host for the dead lease');
  await assert.rejects(contender.acquire(undefined, undefined, 2_000, true, true, identity), (error: any) => {
    assert.ok(error instanceof MeshLockAcquisitionError);
    assert.ok(['not_acquired', 'unconfirmed'].includes(error.certainty), 'host loss must never be reported as an acquired/released lease');
    return true;
  }, 'host loss leaves the prior lease unresolved and blocks a successor lock/cleanup attempt');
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
    // Windows can briefly report the old destination as busy or absent while
    // the native host atomically replaces this exact receipt.
    if (error.code !== 'EBUSY' && error.code !== 'ENOENT') throw error;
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
  const lockPath = meshTargetMergeLockPath(storage, target.commonDir!, target.deliveryTarget!.ref); const lockOwner = new MeshFileLock(lockPath); const release = await lockOwner.acquire(); assert.ok(release);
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
  const lockPath = meshTargetMergeLockPath(storage, target.commonDir!, target.deliveryTarget!.ref); const owner = new MeshFileLock(lockPath); const release = await owner.acquire(); assert.ok(release);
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
  const lock = new MeshFileLock(meshTargetMergeLockPath(storage, target.commonDir!, target.deliveryTarget!.ref));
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
  const lock = new MeshFileLock(meshTargetMergeLockPath(storage, target.commonDir!, target.deliveryTarget!.ref));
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
  const lock = new MeshFileLock(meshTargetMergeLockPath(storage, target.commonDir!, target.deliveryTarget!.ref)); const coordinator = new MergeCoordinator(store, storage, lock);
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
