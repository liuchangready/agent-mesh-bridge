import { test, describe } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { spawn, execFileSync } from 'node:child_process';

import { MeshFileLock, MeshLockAcquisitionError, meshRepositoryMergeLockPath, meshTargetMergeLockPath, resolveGitMergeLockIdentity } from '../bridge/mesh-file-lock';
import { windowsMergeHostStartupCount } from '../bridge/windows-merge-host';
import { ReworkController } from '../bridge/rework-controller';
import { DEFAULT_EXECUTION_BUDGET_MS, MAX_AUTO_RETRIES, ExecutionController } from '../bridge/execution-controller';
import { TaskControlService } from '../bridge/task-control';
import { TaskRoleLock } from '../bridge/task-role-lock';
import { NativeSessionLock } from '../bridge/native-session-lock';
import {
  bindSpawnedChildIdentity,
  getProcessBirthId,
  probeProcessIdentity,
  setProcessBirthIdProvider,
  setKillPidTreeProvider,
  setProcessProbeProvider,
} from '../bridge/platform';
import { testWorkspace } from './workspace-fixture';
import { AutonomousRunner } from '../bridge/autonomous-runner';
import { readRecentTaskLogs, roundExecutionLogPath } from '../bridge/round-log';
import { SessionOwnershipStore, nativeSessionNamespace } from '../bridge/session-ownership';
import { commitTaskChanges, createTaskWorktree, resolveGitRepository } from '../bridge/git-worktree';
import { git, initMultiStashRepo, initRepo, storeApprovedGitSnapshot, thread as createGitThread, waitFor, waitForExit } from './git-worktree-fixture';
import { MergeCoordinator } from '../bridge/merge-coordinator';
import { renderStashRecoveryAction } from '../ui/detail-actions';
import {
  createThread,
  setupFixture,
} from './unified-execution-fixture';

async function waitForTask(
  fixture: Awaited<ReturnType<typeof setupFixture>>,
  threadId: string,
  predicate: (task: ReturnType<typeof fixture.store.reloadTask> & {}) => boolean,
  timeoutMs = 60_000,
  diagnostics?: () => object,
) {
  const deadline = Date.now() + timeoutMs;
  let task = fixture.store.reloadTask(threadId);
  while (task && task.status !== 'failed' && !predicate(task) && Date.now() < deadline) {
    await new Promise((resolve) => setTimeout(resolve, 25));
    task = fixture.store.reloadTask(threadId);
  }
  if (!task || !predicate(task)) {
    const snapshot = `latest=${JSON.stringify(task)}`;
    const progress = diagnostics ? `; progress=${JSON.stringify(diagnostics())}` : '';
    assert.fail(`Task ${threadId} did not reach the expected state; ${snapshot}${progress}`);
  }
  return task;
}

describe('Unified Execution Integration Tests', { concurrency: false }, () => {
  test('unconfirmed repository helper release preserves the V2 run, repository domain and landing transaction', { timeout: 180_000 }, async () => {
    const fixture = await setupFixture();
    fixture.enableSplitMergeProtocol();
    let rework: ReworkController | undefined;
    try {
      const threadId = 'thread_v2_repo_helper_release_unconfirmed';
      const repository = path.join(fixture.dir, 'repo');
      initRepo(repository);
      const target = resolveGitRepository(repository, fixture.dir);
      const worktree = createTaskWorktree(target, threadId, fixture.dir);
      fs.writeFileSync(path.join(worktree.path, 'shared.txt'), 'A task landing\n');
      worktree.headCommit = commitTaskChanges(worktree, 'approved change');
      const thread = createGitThread(threadId, worktree);
      thread.execution = createThread(threadId, 'merge').execution;
      thread.status = 'queued'; thread.queuePhase = 'merge';
      thread.artifactDir = path.join(fixture.dir, 'task-artifacts', threadId);
      fixture.store.upsertTask(thread);

      const hooksFile = path.join(fixture.dir, 'repository-release-hooks.json');
      fs.writeFileSync(hooksFile, JSON.stringify({ repositoryReleaseUnconfirmedOnce: true }));
      const coordinator: MergeCoordinator = (fixture.controller as any).mergeCoordinator;
      (coordinator as any).__nativeWorkerTestHooksFile = hooksFile;
      rework = new ReworkController(fixture.store, fixture.callbackManager);
      let first: any;
      try { first = await rework.mergeApproved(threadId); }
      catch (error) {
        const snapshot = fixture.store.reloadTask(threadId);
        throw new Error(`${(error as Error).message}; persisted=${JSON.stringify(snapshot?.execution?.run)}`);
      }
      assert.equal(first.status, 'blocked');

      const deadline = Date.now() + 120_000;
      let saved = fixture.store.reloadTask(threadId)!;
      while (saved.execution?.run?.step !== 'repository_lock_release_unconfirmed' && Date.now() < deadline) {
        await new Promise((resolve) => setTimeout(resolve, 50));
        saved = fixture.store.reloadTask(threadId)!;
      }
      assert.equal(fs.existsSync(hooksFile), true);
      const hooks = JSON.parse(fs.readFileSync(hooksFile, 'utf8'));
      assert.equal(hooks.repositoryReleaseUnconfirmedInjected, true,
        `the real native worker injected an unconfirmed repository helper release: hooks=${JSON.stringify(hooks)} run=${JSON.stringify(saved.execution?.run)}`);
      assert.equal(saved.execution?.run?.state, 'stopping');
      assert.equal(saved.execution?.run?.unconfirmed, true);
      assert.equal(saved.execution?.run?.mergeLockHelper?.lockDomain?.kind, 'repository');
      assert.equal(saved.execution?.run?.mergeLockHelper?.lockDomain?.commonDir?.toLowerCase(), worktree.commonDir!.toLowerCase());
      assert.equal(path.resolve(saved.execution?.run?.mergeLockHelper?.lockPath || '').toLowerCase(),
        path.resolve(meshRepositoryMergeLockPath(fixture.dir, worktree.commonDir!)).toLowerCase());
      assert.match(saved.execution?.run?.mergeLockHelper?.channelPath || '', /repository/i);
      assert.equal(saved.execution?.run?.step, 'repository_lock_release_unconfirmed');
      const transactionFile = path.join(fixture.dir, 'merge-transactions', `${threadId}.json`);
      assert.equal(fs.existsSync(transactionFile), true, 'durable landing transaction evidence remains available for recovery');
      const transaction = JSON.parse(fs.readFileSync(transactionFile, 'utf8'));
      assert.ok(['ledger_written', 'complete', 'committed'].includes(transaction.phase), `unexpected durable transaction phase ${transaction.phase}`);
      assert.notEqual(git(repository, 'rev-parse', worktree.deliveryTarget!.ref), worktree.deliveryTarget!.baseCommit,
        'the target ref contains the landed approved change while helper release remains quarantined');
      assert.equal(git(repository, 'rev-parse', worktree.deliveryTarget!.ref), transaction.candidateCommit,
        'the target ref equals the exact candidate recorded in the preserved transaction');
    } finally {
      await fixture.controller.waitForActiveExecutions(20_000);
      await fixture.cleanup();
    }
  });

  test('an exited repository helper with a live registered subtree blocks same-repo merge and cleanup while another repo lands', { timeout: 300_000 }, async () => {
    const fixture = await setupFixture();
    fixture.enableSplitMergeProtocol();
    const repository = path.join(fixture.dir, 'repo-quarantined');
    const independentRepository = path.join(fixture.dir, 'repo-independent');
    initRepo(repository); initRepo(independentRepository);
    const makeTask = (threadId: string, repo: string, branch?: string) => {
      if (branch) git(repo, 'branch', branch);
      const target = resolveGitRepository(repo, fixture.dir, branch);
      const worktree = createTaskWorktree(target, threadId, fixture.dir);
      fs.writeFileSync(path.join(worktree.path, 'shared.txt'), `A approved ${threadId}\nmiddle\nbeta\n`);
      worktree.headCommit = commitTaskChanges(worktree, `approved ${threadId}`);
      const item = createGitThread(threadId, worktree);
      item.execution = undefined;
      item.status = 'queued'; item.queuePhase = 'merge';
      item.artifactDir = path.join(fixture.dir, 'task-artifacts', threadId);
      fixture.store.upsertTask(item);
      return { item, worktree, target };
    };
    const secondRefTask = makeTask('thread_repo_quarantine_second_ref', repository, 'release/second');
    const cleanupTask = makeTask('thread_repo_quarantine_cleanup', repository, 'release/cleanup');
    const independentTask = makeTask('thread_repo_quarantine_independent', independentRepository);
    const commonDir = secondRefTask.worktree.commonDir!;
    const domain = { kind: 'repository' as const, commonDir };
    const deliveryTarget = secondRefTask.worktree.deliveryTarget!;
    const runIdentity = { threadId: 'thread_repo_quarantine_owner', runId: 'run_repo_quarantine_owner',
      operationId: 'operation_repo_quarantine_owner', generation: 1, deliveryTarget, lockDomain: domain };
    const ownerContext = { threadId: runIdentity.threadId, runId: runIdentity.runId,
      operationId: runIdentity.operationId, generation: 1, deliveryTarget, purpose: 'merge' as const };
    const blocker = new MeshFileLock(meshRepositoryMergeLockPath(fixture.dir, commonDir), domain);
    const child = spawn(process.execPath, ['-e', 'setInterval(()=>{},1000)'], { stdio: 'ignore', windowsHide: true });
    const childBirthId = child.pid ? getProcessBirthId(child.pid) : undefined;
    let blockerRelease: (() => void) | undefined;
    try {
      blockerRelease = await blocker.acquire(undefined, undefined, undefined, true, false, runIdentity, ownerContext);
      assert.ok(blockerRelease); assert.ok(child.pid && childBirthId);
      assert.equal(await blocker.attachChildPid(child.pid, undefined, childBirthId), childBirthId);
      const persistedOwner = JSON.parse(fs.readFileSync(`${blocker.lockPath}.owner.json`, 'utf8'));
      process.kill(persistedOwner.helperPid, process.platform === 'win32' ? 'SIGTERM' : 'SIGKILL');
      const helperDeadline = Date.now() + 15_000;
      while (probeProcessIdentity(persistedOwner.helperPid, persistedOwner.helperBirthId) !== 'exited' && Date.now() < helperDeadline) await new Promise((resolve) => setTimeout(resolve, 25));
      assert.equal(probeProcessIdentity(persistedOwner.helperPid, persistedOwner.helperBirthId), 'exited');
      assert.equal(probeProcessIdentity(child.pid, childBirthId), 'alive');

      const refBefore = git(repository, 'rev-parse', deliveryTarget.ref);
      const cleanupRefBefore = git(repository, 'rev-parse', cleanupTask.worktree.deliveryTarget!.ref);
      const repoHeadBefore = git(repository, 'rev-parse', 'HEAD');
      const stashBefore = (() => { try { return git(repository, 'rev-parse', 'refs/stash'); } catch { return undefined; } })();
      const coordinator = new MergeCoordinator(fixture.store, fixture.dir);
      const blockedMerge = await coordinator.mergeApproved(secondRefTask.item.threadId);
      assert.ok(['blocked', 'stale', 'validation_failed'].includes(blockedMerge.status), JSON.stringify(blockedMerge));
      assert.equal(git(repository, 'rev-parse', deliveryTarget.ref), refBefore, 'the second ref CAS must not run');
      assert.equal(git(repository, 'rev-parse', cleanupTask.worktree.deliveryTarget!.ref), cleanupRefBefore);
      assert.equal(git(repository, 'rev-parse', 'HEAD'), repoHeadBefore, 'checkout synchronization must not run');
      assert.equal((() => { try { return git(repository, 'rev-parse', 'refs/stash'); } catch { return undefined; } })(), stashBefore,
        'the shared stash ref and reflog must not change');

      const control = new TaskControlService(fixture.store, undefined, undefined, fixture.dir, () => ({ removed: [], warnings: [] } as any));
      const deletion = await control.deleteTask(cleanupTask.item.threadId, 'quarantine regression', 'test', true);
      assert.equal(deletion.status, 'DELETED');
      assert.equal(fs.existsSync(cleanupTask.worktree.path), true, 'same-repository deletion retains its worktree while the domain is quarantined');
      assert.equal(git(repository, 'show-ref', '--verify', '--quiet', `refs/heads/${cleanupTask.worktree.branch!}`) === '', true,
        'cleanup must retain the task branch while blocked');

      const independentBase = independentTask.worktree.deliveryTarget!.baseCommit;
      const independentResult = await coordinator.mergeApproved(independentTask.item.threadId);
      assert.equal(independentResult.status, 'merged', independentResult.message);
      assert.notEqual(git(independentRepository, 'rev-parse', independentTask.worktree.deliveryTarget!.ref), independentBase,
        'an independent repository can complete its own CAS while the first repo is quarantined');

      assert.equal(await blocker.releaseAndConfirm(blockerRelease, 1_000), false, 'helper exit cannot confirm the still-live protected child');
      child.kill();
      const childDeadline = Date.now() + 15_000;
      while (probeProcessIdentity(child.pid, childBirthId) !== 'exited' && Date.now() < childDeadline) await new Promise((resolve) => setTimeout(resolve, 25));
      assert.equal(probeProcessIdentity(child.pid, childBirthId), 'exited');
      const recoveryLock = new MeshFileLock(meshRepositoryMergeLockPath(fixture.dir, commonDir), domain);
      const recovered = await recoveryLock.acquire(undefined, undefined, 5_000, true, false,
        { ...runIdentity, runId: 'run_repo_quarantine_recovery', operationId: 'operation_repo_quarantine_recovery', generation: 2 },
        { ...ownerContext, runId: 'run_repo_quarantine_recovery', operationId: 'operation_repo_quarantine_recovery', generation: 2, purpose: 'recovery' });
      assert.ok(recovered, 'same-repository recovery is admitted only after the exact child exit proof');
      assert.equal(await recoveryLock.releaseAndConfirm(recovered), true);
      assert.equal(fs.existsSync(cleanupTask.worktree.path), true, 'the refused public deletion remains conservatively retained for its normal retry path');
    } finally {
      if (child.exitCode === null && child.signalCode === null) child.kill();
      if (blockerRelease) await blocker.releaseAndConfirm(blockerRelease, 1_000).catch(() => false);
      await fixture.controller.waitForActiveExecutions(20_000);
      await fixture.cleanup();
    }
  });

  test('landed V2 native worker recovers stash metadata after publication failure without moving the target twice', async () => {
    const fixture = await setupFixture();
    fixture.enableSplitMergeProtocol();
    const threadId = 'thread_v2_landed_stash_recovery';
    let rework: ReworkController | undefined;
    try {
      const repository = path.join(fixture.dir, 'repo');
      const { old: originalStash } = initMultiStashRepo(repository);
      const target = resolveGitRepository(repository, fixture.dir);
      const worktree = createTaskWorktree(target, threadId, fixture.dir);
      fs.writeFileSync(path.join(worktree.path, 'shared.txt'), 'A task change\nmiddle\nbeta\n');
      worktree.headCommit = commitTaskChanges(worktree, 'approved task change');
      const thread = createGitThread(threadId, worktree);
      thread.execution = createThread(threadId, 'merge').execution;
      thread.status = 'queued';
      thread.queuePhase = 'merge';
      thread.artifactDir = path.join(fixture.dir, 'task-artifacts', threadId);
      fs.writeFileSync(path.join(repository, 'later-stash.txt'), 'temporary stash entry\n');
      git(repository, 'stash', 'push', '-u', '-m', 'later');
      const laterStash = git(repository, 'rev-parse', 'refs/stash');
      git(repository, 'stash', 'drop');
      fs.writeFileSync(path.join(repository, 'staged.txt'), 'staged\n');
      git(repository, 'add', 'staged.txt');
      fs.appendFileSync(path.join(repository, 'staged.txt'), 'unstaged\n');
      fs.writeFileSync(path.join(repository, 'mine.txt'), 'caller edit preserved across stash recovery\n');
      fixture.store.upsertTask(thread);

      // Instrument the coordinator that shares the controller's active merge lock.
      const coordinator: MergeCoordinator = (fixture.controller as any).mergeCoordinator;
      const workerHooksFile = path.join(fixture.dir, 'native-merge-worker-hooks.json');
      fs.writeFileSync(workerHooksFile, JSON.stringify({ failPendingEvidenceCasRemaining: 3, failStashMetadataOnce: true,
        failedPendingEvidenceCas: 0, targetRefUpdates: 0, stashMetadataFailureInjected: false }));
      (coordinator as any).__nativeWorkerTestHooksFile = workerHooksFile;
      rework = new ReworkController(fixture.store, fixture.callbackManager);

      let first: any;
      try { first = await rework.mergeApproved(threadId); }
      catch (error) {
        const snapshot = fixture.store.reloadTask(threadId);
        throw new Error(`${(error as Error).message}; persisted=${JSON.stringify(snapshot?.execution?.run)}`);
      }
      assert.equal(first.status, 'blocked', 'the initial UI action starts the real V2 merge run');
      const firstRunId = fixture.store.reloadTask(threadId)?.execution?.run?.id;
      assert.ok(firstRunId, 'the first Git landing is owned by a durable V2 run');
      // Real Git children on Windows need time for Job and lock registration before the injected failure.
      const stashRecoveryTimeoutMs = 150_000;
      const diagnostics = () => { try { return JSON.parse(fs.readFileSync(workerHooksFile, 'utf8')); } catch { return {}; } };
      const recovered = await waitForTask(fixture, threadId, task =>
        task.status === 'completed' && task.worktree?.integration?.stashRecoveryPending === false && !task.execution?.run,
        stashRecoveryTimeoutMs, diagnostics);
      await fixture.controller.waitForActiveExecutions(60_000);
      const receiptRoot = `${meshTargetMergeLockPath(fixture.dir, worktree.commonDir!, worktree.deliveryTarget!.ref)}.native-receipts`;
      const mergeReceipt = fs.readdirSync(receiptRoot).map((name) => JSON.parse(fs.readFileSync(path.join(receiptRoot, name), 'utf8')))
        .find((receipt) => receipt.run?.runId === firstRunId);
      assert.ok(mergeReceipt, 'the successful V2 run keeps its own immutable native release receipt');
      const workerLauncher = mergeReceipt.launchers?.find((launcher: any) => launcher.state === 'finished' && launcher.jobName === mergeReceipt.jobName);
      assert.ok(workerLauncher, 'the native host durably records the launcher containing the merge worker');
      const workerBinding = fs.readFileSync(`${workerLauncher.prefix}.child-bound`, 'utf8').trim().split(':');
      assert.ok(Number.isSafeInteger(Number(workerBinding[0])) && /^\d+$/.test(workerBinding[1] || ''), 'the real merge worker PID and birthId were captured before it started');
      assert.equal(workerBinding.slice(2).join(':'), mergeReceipt.jobName, 'the real merge executor was verified inside the same native Job');
      assert.equal(mergeReceipt.releaseProof?.subtreeExitConfirmed, true);
      assert.equal(mergeReceipt.releaseProof?.activeProcesses, 0);
      const runHooks = diagnostics();
      assert.equal(runHooks.failedPendingEvidenceCas, 3, 'the native worker exercised all three revision checked recovery writes');
      assert.equal(runHooks.stashMetadataFailureInjected, true, 'the worker reached the real stash metadata publication failure point');
      const landedCommit = recovered.worktree!.integration!.mergedCommit!;
      const targetRef = recovered.worktree!.deliveryTarget!.ref;
      assert.equal(recovered.status, 'completed', 'the V2 controller settles after in Job stash recovery completes');
      assert.equal(recovered.execution?.version, 2);
      assert.equal(recovered.execution?.run, undefined, 'the controller settles only after the native Job subtree exits');
      assert.equal(runHooks.targetRefUpdates, 1, 'the approved commit is published once before stash recovery');
      assert.equal(git(repository, 'rev-parse', '--verify', targetRef), landedCommit);
      assert.equal(recovered.worktree?.integration?.stashRecoveryPending, false);
      assert.equal(recovered.worktree?.deliveryTarget?.ref, targetRef);
      assert.equal(git(repository, 'rev-parse', '--verify', targetRef), landedCommit, 'stash recovery does not move the delivery ref a second time');
      assert.equal(diagnostics().targetRefUpdates, 1, 'V2 recovery reuses the landed commit without a duplicate target ref update');
      assert.deepEqual(git(repository, 'stash', 'list', '--format=%H').split(/\r?\n/), [originalStash], 'recovery preserves the original caller stash entry');
      assert.notEqual(laterStash, originalStash);
      assert.equal(fs.existsSync(worktree.path), true, 'the task worktree remains registered and present after recovery');
      assert.equal(recovered.worktree?.path, worktree.path);
      assert.equal(recovered.receiverSessionId, thread.receiverSessionId);
      assert.equal(recovered.reviewerSessionId, thread.reviewerSessionId);
      assert.equal(recovered.execution?.run, undefined, 'the V2 run is cleared only after the recovered merge completes');
    } finally {
      rework?.dispose();
      await fixture.cleanup();
    }
  });

  test('v2 rework runs through AutonomousRunner with its durable run instead of Bridge role/session locks', async () => {
    const fixture = await setupFixture();
    const legacyLock = new NativeSessionLock(fixture.dir);
    let legacyLease: ReturnType<NativeSessionLock['acquire']> | undefined;
    let businessCalls = 0;
    const runnerEvents: string[] = [];
    const childIdentities: Array<{ pid: number; birthId: string }> = [];
    try {
      const thread = createThread('thread_v2_actual_runner_rework', 'develop');
      thread.status = 'queued';
      thread.currentRound = 2;
      thread.artifactDir = path.join(fixture.dir, 'task-artifacts', thread.threadId);
      thread.receiverSessionId = 'captured-receiver-session-v2-rework';
      thread.receiverSessionCaptured = true;
      thread.nativeSessionAssignments = {
        developer: { namespace: nativeSessionNamespace(thread.targetAgent), sessionEpoch: 4 },
      };
      const pinnedNamespace = thread.nativeSessionAssignments.developer!.namespace;
      thread.execution = {
        version: 2, revision: 1, operationId: 'op_v2_actual_runner_rework', phase: 'develop', round: 2,
        generation: 3, attempt: 0, autoRetriesUsed: 0,
        budget: { limitMs: DEFAULT_EXECUTION_BUDGET_MS, spentActiveMs: 0, maxAutoRetries: MAX_AUTO_RETRIES },
      } as any;
      thread.rounds = [{ round: 2, type: 'rework', prompt: 'continue this same session', status: 'running', durationMs: 0, timestamp: new Date().toISOString() }];
      fixture.store.upsertTask(thread);
      const binding = new SessionOwnershipStore(fixture.dir).claim({
        agent: thread.targetAgent, namespace: pinnedNamespace,
        sessionId: thread.receiverSessionId, threadId: thread.threadId, role: 'developer', sessionEpoch: 4,
      });
      assert.equal(binding.ok, true);

      // Simulate a stale pre-v2 Bridge lease. The v2 run must not wait on it or
      // rewrite/release it; the static binding and run CAS are authoritative.
      legacyLease = legacyLock.acquire(thread.targetAgent, thread.receiverSessionId);
      assert.ok(legacyLease);
      const legacyLeaseBytes = fs.readFileSync(legacyLease.path, 'utf8');

      const actualRunner = new AutonomousRunner(fixture.detector, undefined, undefined, fixture.store);
      const realExecute = actualRunner.execute.bind(actualRunner);
      (actualRunner as any).execute = async (options: any) => {
        runnerEvents.push('runner.execute:start');
        try { const result = await realExecute(options); runnerEvents.push(`runner.execute:done:${result.exitCode}`); return result; }
        catch (error: any) { runnerEvents.push(`runner.execute:error:${error?.message || error}`); throw error; }
      };
      (actualRunner as any).executeOnce = async (options: any) => {
        businessCalls++;
        runnerEvents.push('executeOnce:start');
        const guard = options.preSpawnGuard?.();
        assert.equal(guard?.ok, true);
        const child = spawn(process.execPath, ['-e', "process.stdin.once('data',()=>{process.stdout.write('controlled rework output');process.exit(0)})"], {
          stdio: ['pipe', 'ignore', 'ignore'], windowsHide: true,
        });
        await new Promise<void>((resolve, reject) => { child.once('error', reject); child.once('spawn', resolve); });
        const childExit = new Promise<number>((resolve, reject) => {
          child.once('error', reject);
          child.once('close', (code) => resolve(code ?? -1));
        });
        const pid = child.pid!;
        const birthId = getProcessBirthId(pid);
        assert.ok(birthId);
        childIdentities.push({ pid, birthId });
        bindSpawnedChildIdentity(child, birthId);
        await options.onChildPid(pid, child, birthId);
        runnerEvents.push('child:bound');
        await options.onNativeSessionId?.(thread.receiverSessionId, pid);
        options.onStdoutChunk?.('controlled rework output\n');
        options.onStderrChunk?.('controlled rework stderr\n');
        const liveLogs = readRecentTaskLogs(fixture.store, thread.threadId);
        child.stdin!.end('finish');
        const exitCode = await childExit;
        await options.onChildPid(undefined, child, birthId);
        runnerEvents.push('child:closed');
        assert.equal(liveLogs.logFilePath, roundExecutionLogPath(thread.threadId, 2, fixture.dir, thread.artifactDir));
        assert.equal(liveLogs.isRunning, true);
        assert.equal(liveLogs.logs, 'controlled rework output\ncontrolled rework stderr');
        return {
          exitCode, stdout: 'controlled rework output', stderr: '', extractedOutput: 'controlled rework output',
          actualSessionId: thread.receiverSessionId, durationMs: 1,
          assessment: { success: exitCode === 0, errorCode: exitCode === 0 ? 'OK' : 'NONZERO_EXIT', exitCode,
            stream: { chunkCount: 1, stdoutBytes: 24, stderrBytes: 0, hasActualOutput: true, continuous: true, gapExceeded: false, maxGapMs: 0, gapThresholdMs: 60_000 } },
        };
      };
      (fixture.controller as any).runner = actualRunner;

      const started = await fixture.controller.startExecution(thread.threadId, 'develop');
      assert.equal(started.started, true, JSON.stringify(started));
      const originalRunId = started.run?.id || fixture.store.reloadTask(thread.threadId)?.execution?.run?.id;
      const deadline = Date.now() + 10_000;
      let fresh = fixture.store.getTask(thread.threadId);
      while (fresh?.rounds.find((round) => round.round === 2)?.status !== 'completed' && Date.now() < deadline) {
        await new Promise((resolve) => setTimeout(resolve, 20));
        fixture.store.loadFromDisk();
        fresh = fixture.store.getTask(thread.threadId);
      }
      assert.equal(businessCalls, 1, 'the real AutonomousRunner.execute path reached the controlled CLI');
      assert.ok(childIdentities.length > 0, JSON.stringify({ runnerEvents, status: fresh?.status, execution: fresh?.execution, round: fresh?.rounds.find((round) => round.round === 2) }));
      assert.ok(childIdentities.every(({ pid, birthId }) => probeProcessIdentity(pid, birthId) === 'exited'), 'the controlled CLI process identity is confirmed exited');
      assert.equal(fresh?.rounds.find((round) => round.round === 2)?.status, 'completed', JSON.stringify({ runnerEvents, status: fresh?.status, execution: fresh?.execution, round: fresh?.rounds.find((round) => round.round === 2) }));
      assert.equal(fresh?.receiverSessionId, thread.receiverSessionId);
      assert.equal(fresh?.execution?.generation, 3);
      if (fresh?.execution?.run?.id === originalRunId) {
        const retainedRun = fresh.execution.run;
        assert.equal(retainedRun?.child?.pid, childIdentities[0].pid,
          'if subtree exit acknowledgement is pending, the original run still retains the exact child identity');
      }
      assert.equal(new TaskRoleLock(fixture.dir).getOwner(thread.threadId), undefined, 'v2 did not create a Bridge role lock');
      const nativeSessionDir = path.join(fixture.dir, 'native-sessions');
      if (fs.existsSync(nativeSessionDir)) assert.deepEqual(fs.readdirSync(nativeSessionDir), [path.basename(legacyLease!.path)], 'v2 did not create another Bridge native-session lease');
      assert.equal(fs.readFileSync(legacyLease.path, 'utf8'), legacyLeaseBytes, 'v2 left the pre-existing legacy lease untouched');
    } finally {
      if (legacyLease) legacyLock.release(legacyLease);
      await fixture.cleanup();
    }
  });

  test('v2 runner rejects a successful CLI result when its actual session cannot be durably claimed', async () => {
    const fixture = await setupFixture();
    let childPid: number | undefined;
    let childBirthId: string | undefined;
    try {
      const thread = createThread('thread_v2_runner_session_claim_failure', 'develop');
      thread.status = 'queued';
      thread.receiverSessionId = 'captured-session-owner';
      // A known preassigned ID may be claimed before first capture. The CLI's
      // actual ID below conflicts with another task and must not be accepted.
      thread.receiverSessionCaptured = false;
      thread.nativeSessionAssignments = {
        developer: { namespace: nativeSessionNamespace(thread.targetAgent), sessionEpoch: 2 },
      };
      thread.execution = {
        version: 2, revision: 1, operationId: 'session-claim-failure-op', phase: 'develop', round: 1,
        generation: 1, attempt: 0, autoRetriesUsed: 0,
        budget: { limitMs: DEFAULT_EXECUTION_BUDGET_MS, spentActiveMs: 0, maxAutoRetries: MAX_AUTO_RETRIES },
      } as any;
      thread.rounds = [{ round: 1, type: 'initial', prompt: 'run', status: 'running', durationMs: 0, timestamp: new Date().toISOString() }];
      fixture.store.upsertTask(thread);
      const ownership = new SessionOwnershipStore(fixture.dir);
      assert.equal(ownership.claim({ agent: thread.targetAgent, namespace: thread.nativeSessionAssignments!.developer!.namespace,
        sessionId: thread.receiverSessionId, threadId: thread.threadId, role: 'developer', sessionEpoch: 2 }).ok, true);
      assert.equal(ownership.claim({ agent: thread.targetAgent, namespace: thread.nativeSessionAssignments!.developer!.namespace,
        sessionId: 'session-owned-by-another-thread', threadId: 'thread_existing_session_owner', role: 'developer', sessionEpoch: 1 }).ok, true);

      const actualRunner = new AutonomousRunner(fixture.detector, undefined, undefined, fixture.store);
      (actualRunner as any).executeOnce = async (options: any) => {
        const guard = options.preSpawnGuard?.();
        assert.equal(guard?.ok, true);
        const child = spawn(process.execPath, ['-e', "process.stdin.once('data',()=>{process.stdout.write('valid output');process.exit(0)})"], {
          stdio: ['pipe', 'ignore', 'ignore'], windowsHide: true,
        });
        await new Promise<void>((resolve, reject) => { child.once('error', reject); child.once('spawn', resolve); });
        childPid = child.pid;
        childBirthId = getProcessBirthId(childPid!);
        assert.ok(childBirthId);
        bindSpawnedChildIdentity(child, childBirthId!);
        await options.onChildPid(childPid, child, childBirthId);
        await options.onNativeSessionId?.('session-owned-by-another-thread', childPid);
        child.stdin!.end('finish');
        const exitCode = await new Promise<number>((resolve, reject) => {
          child.once('error', reject);
          child.once('close', (code) => resolve(code ?? -1));
        });
        await options.onChildPid(undefined, child, childBirthId);
        return {
          exitCode, stdout: 'valid output', stderr: '', extractedOutput: 'valid output',
          actualSessionId: 'session-owned-by-another-thread', durationMs: 1,
          assessment: { success: true, errorCode: 'OK', exitCode,
            stream: { chunkCount: 1, stdoutBytes: 12, stderrBytes: 0, hasActualOutput: true, continuous: true, gapExceeded: false, maxGapMs: 0, gapThresholdMs: 60_000 } },
        };
      };
      (fixture.controller as any).runner = actualRunner;

      const started = await fixture.controller.startExecution(thread.threadId, 'develop');
      assert.equal(started.started, true, JSON.stringify(started));
      const deadline = Date.now() + 10_000;
      let fresh = fixture.store.reloadTask(thread.threadId)!;
      while (fresh.rounds[0].status !== 'failed' && Date.now() < deadline) {
        await new Promise((resolve) => setTimeout(resolve, 20));
        fresh = fixture.store.reloadTask(thread.threadId)!;
      }
      assert.equal(fresh.rounds[0].status, 'failed', JSON.stringify({ status: fresh.status, execution: fresh.execution, round: fresh.rounds[0] }));
      assert.equal(fresh.rounds[0].assessment?.success, false);
      assert.equal(fresh.rounds[0].assessment?.errorCode, 'SESSION_OWNERSHIP_CONFLICT');
      assert.equal(fresh.receiverSessionId, thread.receiverSessionId, 'a conflicting real CLI session never replaces the pinned session');
      assert.ok(childPid && childBirthId && probeProcessIdentity(childPid, childBirthId) === 'exited', 'rejected child is confirmed exited');
    } finally {
      if (childPid && childBirthId && probeProcessIdentity(childPid, childBirthId) !== 'exited') {
        try { process.kill(childPid); } catch {}
      }
      await fixture.cleanup();
    }
  });

  test('v2 reviewer wake uses AutonomousRunner run identity and ignores stale Bridge session leases', async () => {
    const fixture = await setupFixture();
    const legacyLock = new NativeSessionLock(fixture.dir);
    let legacyLease: ReturnType<NativeSessionLock['acquire']> | undefined;
    let childIdentity: { pid: number; birthId: string } | undefined;
    const events: string[] = [];
    let resolveReviewerChildClose!: () => void;
    const reviewerChildClose = new Promise<void>((resolve) => { resolveReviewerChildClose = resolve; });
    try {
      const thread = createThread('thread_v2_actual_runner_reviewer_wake', 'review');
      thread.status = 'reviewing';
      thread.reviewerSessionId = thread.callerSessionId = 'captured-reviewer-session';
      thread.reviewerSessionCaptured = true;
      thread.nativeSessionAssignments = {
        reviewer: { namespace: nativeSessionNamespace(thread.initiatorAgent), sessionEpoch: 7 },
      };
      thread.rounds[0].status = 'completed';
      thread.execution = {
        version: 2, revision: 1, operationId: 'actual-reviewer-run-op', phase: 'review', round: 1,
        generation: 4, attempt: 0, autoRetriesUsed: 0,
        budget: { limitMs: DEFAULT_EXECUTION_BUDGET_MS, spentActiveMs: 0, maxAutoRetries: MAX_AUTO_RETRIES },
      } as any;
      fixture.store.upsertTask(thread);
      assert.equal(new SessionOwnershipStore(fixture.dir).claim({
        agent: thread.initiatorAgent,
        namespace: thread.nativeSessionAssignments.reviewer!.namespace,
        sessionId: thread.reviewerSessionId,
        threadId: thread.threadId,
        role: 'reviewer',
        sessionEpoch: 7,
      }).ok, true);
      legacyLease = legacyLock.acquire(thread.initiatorAgent, thread.reviewerSessionId);
      assert.ok(legacyLease);
      const legacyLeaseBytes = fs.readFileSync(legacyLease.path, 'utf8');

      // Remove the fixture's legacy direct-spawn mock. V2 review must use the
      // real CallbackManager -> AutonomousRunner path and only replace the
      // lowest-level CLI adapter with a controlled OS child.
      delete (fixture.callbackManager as any).launchReviewer;
      const actualRunner = new AutonomousRunner(fixture.detector, undefined, undefined, fixture.store);
      fixture.callbackManager.setAutonomousRunner(actualRunner);
      (fixture.controller as any).runner = actualRunner;
      (actualRunner as any).executeOnce = async (options: any) => {
        events.push(`executeOnce:${options.nativeSessionRole}:${options.role}`);
        assert.equal(options.nativeSessionRole, 'reviewer');
        assert.equal(options.receiverSessionId, thread.reviewerSessionId);
        assert.equal(options.executionIdentity?.role, 'reviewer');
        assert.equal(options.executionIdentity?.phase, 'review');
        assert.ok(options.executionIdentity?.runId);
        assert.equal(options.preSpawnGuard?.().ok, true);
        const child = spawn(process.execPath, ['-e', "process.stdin.once('data',()=>{process.stdout.write('controlled reviewer output');process.exit(0)})"], {
          stdio: ['pipe', 'ignore', 'ignore'], windowsHide: true,
        });
        await new Promise<void>((resolve, reject) => { child.once('error', reject); child.once('spawn', resolve); });
        const pid = child.pid!;
        const birthId = getProcessBirthId(pid);
        assert.ok(birthId);
        childIdentity = { pid, birthId };
        bindSpawnedChildIdentity(child, birthId);
        const childExit = new Promise<number>((resolve, reject) => {
          child.once('error', reject);
          child.once('close', (code) => resolve(code ?? -1));
        });
        await options.onChildPid(pid, child, birthId);
        events.push('reviewer-child-bound');
        child.stdin!.end('finish');
        const exitCode = await childExit;
        await options.onChildPid(undefined, child, birthId);
        events.push('reviewer-child-close-confirmed');
        resolveReviewerChildClose();
        return { exitCode, stdout: 'controlled reviewer output', stderr: '', extractedOutput: 'controlled reviewer output',
          durationMs: 1, assessment: { success: exitCode === 0, errorCode: exitCode === 0 ? 'OK' : 'NONZERO_EXIT', exitCode,
            stream: { chunkCount: 1, stdoutBytes: 27, stderrBytes: 0, hasActualOutput: true, continuous: true, gapExceeded: false, maxGapMs: 0, gapThresholdMs: 60_000 } } };
      };

      const started = await fixture.controller.startExecution(thread.threadId, 'review');
      assert.equal(started.started, true, JSON.stringify(started));
      let closeTimer: NodeJS.Timeout | undefined;
      await Promise.race([reviewerChildClose, new Promise<void>((_, reject) => {
        closeTimer = setTimeout(() => reject(new Error('Timed out waiting for the controlled reviewer child close event.')), 10_000);
      })]);
      if (closeTimer) clearTimeout(closeTimer);
      const fresh = fixture.store.reloadTask(thread.threadId)!;
      assert.deepEqual(events, ['executeOnce:reviewer:reviewer', 'reviewer-child-bound', 'reviewer-child-close-confirmed'], JSON.stringify({ status: fresh.status, execution: fresh.execution }));
      if (fresh.execution?.run) {
        assert.equal(fresh.execution.run.child?.pid, childIdentity!.pid,
          'a run retained for exit uncertainty still points at its exact reviewer child');
      } else {
        assert.equal(probeProcessIdentity(childIdentity!.pid, childIdentity!.birthId), 'exited',
          'the reviewer run was released only after the exact child exited');
      }
      assert.equal(fresh.execution?.generation, 4);
      assert.equal(new TaskRoleLock(fixture.dir).getOwner(thread.threadId), undefined, 'v2 reviewer wake did not create a Bridge role lease');
      const nativeSessionDir = path.join(fixture.dir, 'native-sessions');
      if (fs.existsSync(nativeSessionDir)) assert.deepEqual(fs.readdirSync(nativeSessionDir), [path.basename(legacyLease!.path)]);
      assert.equal(fs.readFileSync(legacyLease.path, 'utf8'), legacyLeaseBytes, 'v2 reviewer wake did not rewrite the stale native-session lease');
      assert.equal(probeProcessIdentity(childIdentity!.pid, childIdentity!.birthId), 'exited');
    } finally {
      if (legacyLease) legacyLock.release(legacyLease);
      if (childIdentity && probeProcessIdentity(childIdentity.pid, childIdentity.birthId) !== 'exited') {
        try { process.kill(childIdentity.pid); } catch {}
      }
      await fixture.cleanup();
    }
  });
  // Scenario 1: Unified start/stop/outcome classification for develop, review, merge
  test('Scenario 1: develop, review, and merge share execution control record and transition through controller', async () => {
    const fixture = await setupFixture();
    try {
      const thread = createThread('thread_s1', 'develop');
      fixture.addRunnableThread(thread);

      let finishDevelop: () => void;
      const barrier = new Promise<void>((r) => { finishDevelop = r; });
      fixture.runner.setOnExecute(async () => {
        await barrier;
        return { exitCode: 0, stdout: 'ok', extractedOutput: 'ok' };
      });

      let finishReview: () => void;
      const reviewBarrier = new Promise<void>((r) => { finishReview = r; });
      fixture.callbackManager.launchReviewer = (async () => {
        await reviewBarrier;
        return { success: true, exitCode: 0 };
      }) as any;

      const res = await fixture.controller.startExecution('thread_s1', 'develop');
      assert.strictEqual(res.started, true);

      // Verify thread transitions to running
      const updated = fixture.store.getTask('thread_s1');
      assert.strictEqual(updated?.status, 'running');
      assert.strictEqual(updated?.execution?.phase, 'develop');
      assert.strictEqual(updated?.execution?.attempt, 1);
      assert.strictEqual(updated?.execution?.version, 2);
      assert.ok(updated?.execution?.run?.id);
      assert.strictEqual(updated?.execution?.run?.owner.pid, process.pid);

      // Finish develop -> advances to review seamlessly
      finishDevelop!();
      const deadline1 = Date.now() + 60_000;
      let postDevelop = fixture.store.getTask('thread_s1');
      while (postDevelop?.status !== 'reviewing' && Date.now() < deadline1) {
        await fixture.controller.scanAndDrain();
        await new Promise((r) => setTimeout(r, 50));
        postDevelop = fixture.store.getTask('thread_s1');
      }
      assert.strictEqual(postDevelop?.status, 'reviewing');
      assert.strictEqual(postDevelop?.execution?.phase, 'review');

      finishReview!();
      await fixture.controller.waitForActiveExecutions(3000);
    } finally {
      await fixture.cleanup();
    }
  });

  test('V2 merge admission without the explicit split protocol gate fails closed', async () => {
    const fixture = await setupFixture();
    try {
      const task = createThread('thread_v2_merge_requires_gate', 'merge');
      fixture.addRunnableThread(task);
      const result = await fixture.controller.startExecution(task.threadId, 'merge');
      assert.equal(result.started, false);
      assert.equal(result.reason, 'MERGE_LOCK_PROTOCOL_NOT_ENABLED');
      assert.equal(fixture.store.getTask(task.threadId)?.execution?.run, undefined);
    } finally {
      await fixture.cleanup();
    }
  });

  test('normal queue scan continues to independent merge candidates after a busy lock domain', async () => {
    const fixture = await setupFixture();
    try {
      fixture.addRunnableThread(createThread('thread_queue_busy_repo_a', 'merge'));
      fixture.addRunnableThread(createThread('thread_queue_unconfirmed_repo_b', 'merge'));
      fixture.addRunnableThread(createThread('thread_queue_independent_repo_c', 'merge'));
      const attempted: string[] = [];
      (fixture.controller as any).startExecution = async (threadId: string, _phase: string) => {
        attempted.push(threadId);
        if (threadId === 'thread_queue_busy_repo_a') return { started: false, reason: 'merge_lock_busy' };
        if (threadId === 'thread_queue_unconfirmed_repo_b') return { started: false, reason: 'merge_lock_unconfirmed' };
        return { started: true };
      };
      await fixture.controller.scanAndDrain();
      assert.deepEqual(attempted, ['thread_queue_busy_repo_a', 'thread_queue_unconfirmed_repo_b', 'thread_queue_independent_repo_c'],
        'busy and unverifiable candidates do not stop the scheduler from considering an independent candidate');
    } finally { await fixture.cleanup(); }
  });

  test('real V2 controller serializes same ref, parallelizes independent refs and repos, then serializes shared landing', { timeout: 300_000 }, async (t) => {
    const fixture = await setupFixture();
    fixture.enableSplitMergeProtocol();
    const previousSignalDir = process.env.MESH_VALIDATION_SIGNAL_DIR;
    const previousIds = process.env.MESH_TEST_VALIDATION_IDS;
    const signals = path.join(fixture.dir, 'controller-validation-signals'); fs.mkdirSync(signals);
    const ids = ['ctrl_same_a', 'ctrl_same_b', 'ctrl_other_repo', 'ctrl_other_repo_peer', 'ctrl_ref_a', 'ctrl_ref_b'];
    process.env.MESH_VALIDATION_SIGNAL_DIR = signals;
    process.env.MESH_TEST_VALIDATION_IDS = JSON.stringify(ids);
    let landingLock: MeshFileLock | undefined;
    let landingRelease: (() => void) | undefined;
    const releaseValidation = (...threadIds: string[]) => {
      for (const id of threadIds) fs.writeFileSync(path.join(signals, `${id}.release`), 'go');
    };
    const waitForMarker = async (id: string, phase = 'compile') => {
      const marker = path.join(signals, `${id}.${phase}.entered`); const deadline = Date.now() + 90_000;
      while (!fs.existsSync(marker) && Date.now() < deadline) {
        const current = fixture.store.reloadTask(id);
        if (current?.status === 'failed' || current?.status === 'reviewing') assert.fail(`${id} failed before validation: ${JSON.stringify(current)}`);
        await new Promise((resolve) => setTimeout(resolve, 25));
      }
      assert.equal(fs.existsSync(marker), true, `real controller did not start ${phase} validation for ${id}`);
    };
    const waitCompleted = async (id: string) => waitForTask(fixture, id, task => task.status === 'completed' && !task.execution?.run, 120_000,
      () => ({ status: fixture.store.reloadTask(id)?.status, execution: fixture.store.reloadTask(id)?.execution, integration: fixture.store.reloadTask(id)?.worktree?.integration }));

    const configureRepo = (repository: string) => {
      initRepo(repository);
      fs.writeFileSync(path.join(repository, 'shared.txt'), 'A shared baseline\n');
      fs.writeFileSync(path.join(repository, 'package.json'), JSON.stringify({ scripts: { compile: 'node validate.js compile', test: 'node validate.js test' } }));
      fs.writeFileSync(path.join(repository, 'validate.js'), [
        'const fs=require("node:fs"),path=require("node:path");',
        'const ids=JSON.parse(process.env.MESH_TEST_VALIDATION_IDS||"[]");',
        'const id=ids.sort((a,b)=>b.length-a.length).find(value=>process.cwd().includes(value));',
        'if(!id)process.exit(9);',
        'const signal=path.join(process.env.MESH_VALIDATION_SIGNAL_DIR,id+"."+process.argv[2]+".entered");',
        'fs.writeFileSync(signal,"yes");',
        'const release=path.join(process.env.MESH_VALIDATION_SIGNAL_DIR,id+".release");',
        'while(!fs.existsSync(release))Atomics.wait(new Int32Array(new SharedArrayBuffer(4)),0,0,20);',
      ].join('\n'));
      git(repository, 'add', '-A'); git(repository, 'commit', '-m', 'controlled V2 validation baseline');
      return resolveGitRepository(repository, fixture.dir);
    };
    const repositoryA = path.join(fixture.dir, 'controller-repo-a');
    const repositoryB = path.join(fixture.dir, 'controller-repo-b');
    const targetA = configureRepo(repositoryA); const targetB = configureRepo(repositoryB);
    git(repositoryA, 'branch', 'target-a'); git(repositoryA, 'branch', 'target-b');
    git(repositoryA, 'branch', 'target-c');
    const makeTask = (id: string, target: ReturnType<typeof resolveGitRepository>, deliveryBranch: string, repositoryPath: string) => {
      const worktree = createTaskWorktree(target, id, fixture.dir);
      fs.writeFileSync(path.join(worktree.path, `${id}.txt`), `${id}\n`);
      worktree.headCommit = commitTaskChanges(worktree, `approved ${id}`);
      worktree.targetRef = `refs/heads/${deliveryBranch}`;
      worktree.deliveryTarget = { branch: deliveryBranch, ref: worktree.targetRef, repositoryPath, checkoutPath: repositoryPath, baseCommit: git(repositoryPath, 'rev-parse', `refs/heads/${deliveryBranch}`) };
      const task = createGitThread(id, worktree);
      task.status = 'queued'; task.queuePhase = 'merge';
      task.execution = { ...createThread(id, 'merge').execution!, operationId: `approved-${id}`, phase: 'merge', generation: 1,
        next: { phase: 'merge', round: 1, sourceRunId: `approval-${id}` } };
      fixture.addRunnableThread(task);
      storeApprovedGitSnapshot(fixture.store, task);
      return task;
    };
    const a = makeTask(ids[0], targetA, 'target-a', repositoryA);
    const b = makeTask(ids[1], targetA, 'target-a', repositoryA);
    const c = makeTask(ids[2], targetA, 'target-a', repositoryA);
    const d = makeTask(ids[3], targetB, 'feature/caller', repositoryB);
    const e = makeTask(ids[4], targetA, 'target-b', repositoryA);
    const f = makeTask(ids[5], targetA, 'target-c', repositoryA);
    const baseA = git(repositoryA, 'rev-parse', 'refs/heads/target-a');
    const baseB = git(repositoryA, 'rev-parse', 'refs/heads/target-b');
    const baseC = git(repositoryA, 'rev-parse', 'refs/heads/target-c');
    const baseOther = git(repositoryB, 'rev-parse', 'refs/heads/feature/caller');
    t.after(async () => {
      releaseValidation(...ids);
      if (landingLock && landingRelease) await landingLock.releaseAndConfirm(landingRelease).catch(() => false);
      await fixture.controller.waitForActiveExecutions(120_000).catch(() => {});
      await fixture.cleanup();
      if (previousSignalDir === undefined) delete process.env.MESH_VALIDATION_SIGNAL_DIR; else process.env.MESH_VALIDATION_SIGNAL_DIR = previousSignalDir;
      if (previousIds === undefined) delete process.env.MESH_TEST_VALIDATION_IDS; else process.env.MESH_TEST_VALIDATION_IDS = previousIds;
    });

    const aStarted = await fixture.controller.startExecution(a.threadId, 'merge'); assert.equal(aStarted.started, true, JSON.stringify(aStarted));
    await waitForMarker(a.threadId);
    const sameRefBusy = await fixture.controller.startExecution(b.threadId, 'merge');
    assert.equal(sameRefBusy.started, false); assert.equal(sameRefBusy.reason, 'merge_lock_busy');
    assert.equal(fixture.store.reloadTask(b.threadId)?.status, 'queued');
    releaseValidation(a.threadId); await waitCompleted(a.threadId);
    const bStarted = await fixture.controller.startExecution(b.threadId, 'merge'); assert.equal(bStarted.started, true, JSON.stringify(bStarted));
    await waitForMarker(b.threadId); releaseValidation(b.threadId); await waitCompleted(b.threadId);
    assert.notEqual(git(repositoryA, 'rev-parse', 'refs/heads/target-a'), baseA);

    const cStarted = await fixture.controller.startExecution(c.threadId, 'merge');
    const dStarted = await fixture.controller.startExecution(d.threadId, 'merge');
    assert.equal(cStarted.started, true, JSON.stringify(cStarted)); assert.equal(dStarted.started, true, JSON.stringify(dStarted));
    await Promise.all([waitForMarker(c.threadId), waitForMarker(d.threadId)]);
    assert.equal(fixture.store.reloadTask(c.threadId)?.status, 'merging');
    assert.equal(fixture.store.reloadTask(d.threadId)?.status, 'merging');
    releaseValidation(c.threadId, d.threadId); await Promise.all([waitCompleted(c.threadId), waitCompleted(d.threadId)]);
    assert.notEqual(git(repositoryA, 'rev-parse', 'refs/heads/target-a'), baseA);
    assert.notEqual(git(repositoryB, 'rev-parse', 'refs/heads/feature/caller'), baseOther);

    const common = resolveGitMergeLockIdentity(repositoryA, targetA.commonDir, fixture.dir).commonDir;
    landingLock = new MeshFileLock(meshRepositoryMergeLockPath(fixture.dir, common));
    landingRelease = await landingLock.acquire(); assert.ok(landingRelease);
    const eStarted = await fixture.controller.startExecution(e.threadId, 'merge');
    const fStarted = await fixture.controller.startExecution(f.threadId, 'merge');
    assert.equal(eStarted.started, true, JSON.stringify(eStarted)); assert.equal(fStarted.started, true, JSON.stringify(fStarted));
    await Promise.all([waitForMarker(e.threadId), waitForMarker(f.threadId)]);
    releaseValidation(e.threadId, f.threadId);
    const waitValidated = async (id: string) => {
      const file = path.join(fixture.dir, 'merge-transactions', `${id}.json`); const deadline = Date.now() + 90_000;
      while (Date.now() < deadline) {
        try { if (JSON.parse(fs.readFileSync(file, 'utf8')).phase === 'validated') return; } catch {}
        await new Promise((resolve) => setTimeout(resolve, 25));
      }
      assert.fail(`${id} did not complete validation while shared repo landing was held`);
    };
    await Promise.all([waitValidated(e.threadId), waitValidated(f.threadId)]);
    assert.equal(git(repositoryA, 'rev-parse', 'refs/heads/target-b'), baseB, 'different-ref validation does not land while the shared repo lock is held');
    assert.equal(git(repositoryA, 'rev-parse', 'refs/heads/target-c'), baseC, 'different-ref validation does not land while the shared repo lock is held');
    assert.equal(await landingLock.releaseAndConfirm(landingRelease), true); landingRelease = undefined;
    await Promise.all([waitCompleted(e.threadId), waitCompleted(f.threadId)]);
    assert.notEqual(git(repositoryA, 'rev-parse', 'refs/heads/target-b'), baseB);
    assert.notEqual(git(repositoryA, 'rev-parse', 'refs/heads/target-c'), baseC);
  });

  test('v2 merge retry validates the latest target and hands a failed validation back to the original reviewer', { timeout: 120_000 }, async () => {
    const fixture = await setupFixture();
    fixture.enableSplitMergeProtocol();
    const rework = new ReworkController(fixture.store, fixture.callbackManager);
    try {
      const repo = path.join(fixture.dir, 'repository');
      const evidence = path.join(fixture.dir, 'validation.jsonl');
      initRepo(repo);
      fs.writeFileSync(path.join(repo, 'validate.js'), [
        'const fs = require("node:fs");',
        'const latest = fs.readFileSync("latest.txt", "utf8");',
        `fs.appendFileSync(${JSON.stringify(evidence)}, JSON.stringify([process.argv[2], latest]) + "\\n");`,
        'if (process.argv[2] === "test" && fs.readFileSync("shared.txt", "utf8").includes("broken")) process.exitCode = 1;',
      ].join('\n'));
      git(repo, 'add', 'validate.js');
      git(repo, 'commit', '-m', 'Record each validation step');
      const target = resolveGitRepository(repo, fixture.dir);
      const thread = createThread('thread_v2_merge_validation_review', 'merge');
      const worktree = createTaskWorktree(target, thread.threadId, fixture.dir);
      fs.writeFileSync(path.join(worktree.path, 'shared.txt'), 'broken\n');
      const approved = commitTaskChanges(worktree, 'Approved candidate');
      thread.worktree = { ...worktree, headCommit: approved, approvedCommit: approved, mergePending: true };
      thread.artifactDir = path.dirname(worktree.path);
      thread.workspace = testWorkspace(worktree.path);
      thread.rounds[0].status = 'completed';
      thread.status = 'failed';
      thread.failure = { stage: 'merge', code: 'VALIDATION_FAILED', reason: 'Previous validation failed',
        at: new Date().toISOString(), round: 1 };
      fixture.addRunnableThread(thread);

      fs.writeFileSync(path.join(repo, 'latest.txt'), 'first advance');
      git(repo, 'add', 'latest.txt');
      git(repo, 'commit', '-m', 'Advance the target before retry');
      const retryBase = git(repo, 'rev-parse', 'HEAD');
      let reviewerError: unknown;
      let reviewerCalls = 0;
      let secondBase = '';
      fixture.callbackManager.launchReviewer = (async (reviewed: typeof thread) => {
        reviewerCalls++;
        try {
          const disk = fixture.store.reloadTask(thread.threadId)!;
          assert.equal(reviewed.reviewerSessionId, thread.reviewerSessionId);
          assert.equal(disk.execution?.purpose, 'merge_resolution');
          assert.equal(disk.execution?.run?.role, 'reviewer');
          assert.equal(disk.worktree?.integration?.phase, 'validation_failed');
          assert.equal(disk.worktree?.integration?.targetOldCommit, retryBase);
          assert.equal(disk.worktree?.approvedCommit, approved);
          const failure = disk.mergeHistory?.at(-1);
          assert.equal(failure?.result, 'failed');
          assert.ok(failure?.logPath);
          assert.match(fs.readFileSync(failure.logPath, 'utf8'), /npm run compile passed/);
          const resolution = disk.worktree?.mergeResolutionPath;
          assert.ok(resolution && fs.existsSync(resolution));
          assert.equal(git(repo, 'rev-parse', 'HEAD'), retryBase);
          const release = await fixture.mergeLock.acquire(undefined, undefined, 10_000, true);
          assert.ok(release, 'review starts after the merge run releases the global lock');
          assert.equal(await fixture.mergeLock.releaseAndConfirm(release, 10_000), true);
          fs.writeFileSync(path.join(resolution, 'shared.txt'), 'fixed\n');
          git(resolution, 'add', 'shared.txt');
          fs.writeFileSync(path.join(repo, 'latest.txt'), 'second advance');
          git(repo, 'add', 'latest.txt');
          git(repo, 'commit', '-m', 'Advance the target during review');
          secondBase = git(repo, 'rev-parse', 'HEAD');
          assert.equal((await rework.submitMergeResolution(thread.threadId)).status, 'QUEUED');
          const queued = fixture.store.reloadTask(thread.threadId)!;
          assert.equal(queued.execution?.next?.phase, 'merge');
          assert.equal(queued.execution?.next?.sourceRunId, disk.execution?.run?.id);
          assert.equal(queued.execution?.run?.id, disk.execution?.run?.id, 'reviewer still owns its run at submission');
        } catch (error) { reviewerError = error; }
        return { success: true, exitCode: 0 };
      }) as any;

      await fixture.controller.retryOperation(thread.threadId);
      const deadline = Date.now() + 100_000;
      let final = fixture.store.reloadTask(thread.threadId)!;
      while (!['completed', 'failed'].includes(final.status) && Date.now() < deadline && !reviewerError) {
        await new Promise(resolve => setTimeout(resolve, 50));
        final = fixture.store.reloadTask(thread.threadId)!;
      }
      if (reviewerError) throw reviewerError;
      assert.equal(final.status, 'completed', JSON.stringify({
        status: final.status, failure: final.failure, execution: final.execution,
      }));
      assert.equal(reviewerCalls, 1);
      assert.equal(git(repo, 'rev-parse', 'HEAD^1'), secondBase);
      assert.equal(fs.readFileSync(path.join(repo, 'shared.txt'), 'utf8').trim(), 'fixed');
      assert.deepEqual(fs.readFileSync(evidence, 'utf8').trim().split('\n').map(line => JSON.parse(line)), [
        ['compile', 'first advance'], ['test', 'first advance'],
        ['compile', 'second advance'], ['test', 'second advance'],
      ]);
    } finally {
      rework.dispose();
      await fixture.cleanup();
    }
  });

  test('v2 merge lock contention stays queued, bounded, and preserves the durable handoff', async (t) => {
    const fixture = await setupFixture();
    fixture.enableSplitMergeProtocol();
    let owner: ReturnType<typeof spawn> | undefined;
    try {
      const thread = createThread('thread_v2_merge_lock_busy', 'merge');
      const targetRepo = path.join(fixture.dir, 'native-lock-target');
      initRepo(targetRepo);
      const targetIdentity = resolveGitMergeLockIdentity(targetRepo, undefined, fixture.dir);
      const targetBranch = git(targetRepo, 'branch', '--show-current');
      thread.worktree = {
        ...(thread.worktree || {} as any),
        path: thread.workspace.executionPath,
        repositoryPath: targetRepo,
        commonDir: targetIdentity.commonDir,
        deliveryTarget: {
          branch: targetBranch,
          ref: `refs/heads/${targetBranch}`,
          repositoryPath: targetRepo,
          checkoutPath: targetRepo,
          baseCommit: git(targetRepo, 'rev-parse', 'HEAD'),
        },
      } as any;
      const targetLockPath = meshTargetMergeLockPath(fixture.dir, targetIdentity.commonDir, `refs/heads/${targetBranch}`);
      thread.status = 'queued';
      thread.execution = {
        ...thread.execution!, version: 2, revision: 3, operationId: 'approved-merge-op', phase: 'merge', round: 1,
        generation: 2, attempt: 0,
        next: { phase: 'merge', round: 1, sourceRunId: 'approval-source-run' },
      };
      fixture.store.upsertTask(thread);
      let lockOwner: ReturnType<typeof spawn>;
      if (process.platform === 'win32') {
        const ownerIdentity = { threadId: 'thread_v2_merge_lock_owner', runId: 'merge-lock-owner-run', operationId: 'merge-lock-owner-op', generation: 1,
          deliveryTarget: thread.worktree!.deliveryTarget!,
          lockDomain: { kind: 'target', commonDir: targetIdentity.commonDir, ref: thread.worktree!.deliveryTarget!.ref } };
        const ownerScript = `const {MeshFileLock}=require(${JSON.stringify(require.resolve('../bridge/mesh-file-lock'))});
          const lock=new MeshFileLock(${JSON.stringify(targetLockPath)});
          const identity=JSON.parse(process.argv[1]);
          lock.acquire(undefined,undefined,5000,true,true,identity).then(async release=>{if(!release){process.exitCode=2;return;}process.stdout.write('held\\n');process.stdin.once('data',async()=>{process.stdin.pause();await lock.releaseAndConfirm(release);process.stdout.write('released\\n');setImmediate(()=>process.exit(0));});});`;
        lockOwner = spawn(process.execPath, ['-e', ownerScript, JSON.stringify(ownerIdentity)], { stdio: ['pipe', 'pipe', 'pipe'], windowsHide: true });
      } else {
        const ownerScript = `const fs=require('node:fs');const {MeshFileLock}=require(${JSON.stringify(require.resolve('../bridge/mesh-file-lock'))});
          const lock=new MeshFileLock(${JSON.stringify(targetLockPath)});
          lock.acquire().then(release=>{if(!release){process.exitCode=2;return;}fs.unlinkSync(${JSON.stringify(`${targetLockPath}.owner.json`)});process.stdout.write('held\\n');process.stdin.once('data',()=>{process.stdin.pause();release();process.stdout.write('released\\n');setImmediate(()=>process.exit(0));});});`;
        lockOwner = spawn(process.execPath, ['-e', ownerScript], { stdio: ['pipe', 'pipe', 'pipe'], windowsHide: true });
      }
      owner = lockOwner;
      let ownerOutput = '';
      lockOwner.stdout!.on('data', (chunk) => { ownerOutput += chunk.toString(); });
      await new Promise<void>((resolve, reject) => {
        const timer = setTimeout(() => reject(new Error(`Lock owner did not acquire OS lock: ${ownerOutput}`)), 15_000);
        const check = () => { if (ownerOutput.includes('held' + String.fromCharCode(10))) { clearTimeout(timer); resolve(); } };
        lockOwner.stdout!.on('data', check);
        lockOwner.once('error', (error) => { clearTimeout(timer); reject(error); });
        lockOwner.once('close', (code) => { if (!ownerOutput.includes('held' + String.fromCharCode(10))) { clearTimeout(timer); reject(new Error(`Lock owner exited ${code}: ${ownerOutput}`)); } });
        check();
      });
      const mergeLock = new MeshFileLock(targetLockPath);
      const meshLockPrototype = MeshFileLock.prototype as any;
      const originalStartLockHelper = meshLockPrototype.startLockHelper;
      const waiterChannels: string[] = [];
      const nativeHostStartsBefore = windowsMergeHostStartupCount();
      const contentionStartedAt = performance.now();
      meshLockPrototype.startLockHelper = function(token: string, channel: string, tryOnly: boolean) {
        if (this.lockPath === targetLockPath) waiterChannels.push(channel);
        return originalStartLockHelper.call(this, token, channel, tryOnly);
      };
      const result = await fixture.controller.startExecution(thread.threadId, 'merge');
      meshLockPrototype.startLockHelper = originalStartLockHelper;
      assert.equal(result.started, false);
      assert.equal(result.reason, 'merge_lock_busy', JSON.stringify(fixture.store.reloadTask(thread.threadId)?.execution?.lastOutcome));
      if (process.platform === 'win32') assert.equal(waiterChannels.length, 0, 'native host contention avoids a PowerShell worker launch');
      assert.ok(performance.now() - contentionStartedAt < 5_000, 'native host busy response is bounded');
      assert.ok(windowsMergeHostStartupCount() - nativeHostStartsBefore <= 1, 'concurrent Bridge requests share at most one native host');
      const hotStartsBefore = windowsMergeHostStartupCount();
      const hotStartedAt = performance.now();
      const hotIdentity = {
        threadId: thread.threadId,
        runId: 'hot-contention-probe',
        operationId: thread.execution!.operationId,
        generation: thread.execution!.generation,
        deliveryTarget: thread.worktree!.deliveryTarget!,
        lockDomain: { kind: 'target' as const, commonDir: targetIdentity.commonDir, ref: thread.worktree!.deliveryTarget!.ref },
      };
      const hotRetries = await Promise.all([
        mergeLock.acquire(undefined, undefined, 2_000, true, true, hotIdentity),
        mergeLock.acquire(undefined, undefined, 2_000, true, true, { ...hotIdentity, runId: 'hot-contention-probe-2' }),
      ]);
      const hotRetryMs = performance.now() - hotStartedAt;
      assert.deepEqual(hotRetries, [undefined, undefined], 'the same resident host reports zero-wait busy results to concurrent requests');
      if (process.platform === 'win32') {
        assert.ok(hotRetryMs < 250, `warm native host retry must stay local and bounded (observed ${hotRetryMs.toFixed(1)}ms)`);
        assert.equal(windowsMergeHostStartupCount(), hotStartsBefore, 'the hot retry reuses the already-running native host');
      }
      t.diagnostic(`native merge contention: initial=${(performance.now() - contentionStartedAt).toFixed(1)}ms, warm concurrent=${hotRetryMs.toFixed(1)}ms, host starts=${windowsMergeHostStartupCount() - nativeHostStartsBefore}, legacy helper launches=${waiterChannels.length}`);
      const queued = fixture.store.reloadTask(thread.threadId)!;
      assert.equal(queued.status, 'queued', 'a merge is never published before OS lock acquisition');
      assert.equal(queued.execution?.run, undefined);
      assert.equal(queued.execution?.queue?.reason, 'merge_lock');
      assert.equal(queued.execution?.next?.sourceRunId, 'approval-source-run', 'failed admission preserves the durable handoff');
      owner.stdin!.end('release\n');
      await new Promise<void>((resolve) => owner!.once('close', () => resolve()));

      const originalAcquire = meshLockPrototype.acquire;
      let helperAttempts = 0;
      meshLockPrototype.acquire = async function(...args: any[]) {
        if (this.lockPath === targetLockPath) { helperAttempts++; throw new Error('controlled helper launch failure'); }
        return originalAcquire.apply(this, args);
      };
      try {
        const helperFailure = await fixture.controller.startExecution(thread.threadId, 'merge');
        assert.equal(helperFailure.started, false);
        assert.equal(helperFailure.reason, 'merge_lock_error');
        const retained = fixture.store.reloadTask(thread.threadId)!;
        assert.equal(retained.status, 'queued');
        assert.equal(retained.execution?.queue?.reason, 'merge_lock_error');
        assert.equal(retained.execution?.lastOutcome?.code, 'MERGE_LOCK_HELPER_ERROR');
        assert.equal(retained.execution?.next?.sourceRunId, 'approval-source-run');
        await fixture.controller.scanAndDrain();
        const blocked = await fixture.controller.startExecution(thread.threadId, 'merge');
        assert.equal(blocked.started, false);
        assert.equal(blocked.reason, 'merge_lock_error_requires_intervention');
        assert.equal(helperAttempts, 1, 'helper error remains blocked rather than replaying on scan or direct start');
      } finally {
        meshLockPrototype.acquire = originalAcquire;
      }
    } finally {
      if (owner && owner.exitCode === null && owner.signalCode === null) {
        const closed = new Promise<void>((resolve) => owner!.once('close', () => resolve()));
        try { owner.stdin!.write('release\n'); owner.stdin!.end(); } catch {}
        await closed;
      }
      await fixture.cleanup();
    }
  });

  test('v2 merge helper with unconfirmed exit retains run and durable next until exact helper exit is proven', async () => {
    const fixture = await setupFixture();
    fixture.enableSplitMergeProtocol();
    let helper: ReturnType<typeof spawn> | undefined;
    try {
      const repository = path.join(fixture.dir, 'repo'); initRepo(repository);
      const target = resolveGitRepository(repository, fixture.dir);
      const worktree = createTaskWorktree(target, 'thread_v2_merge_helper_unconfirmed', fixture.dir);
      const thread = createGitThread('thread_v2_merge_helper_unconfirmed', worktree);
      thread.execution = createThread(thread.threadId, 'merge').execution;
      thread.worktree!.approvedCommit = worktree.headCommit;
      thread.status = 'queued';
      thread.execution = {
        ...thread.execution!, version: 2, revision: 3, operationId: 'approved-merge-unconfirmed', phase: 'merge', round: 1,
        generation: 5, attempt: 0,
        next: { phase: 'merge', round: 1, sourceRunId: 'approval-source-unconfirmed' },
      };
      fixture.store.upsertTask(thread);
      helper = spawn(process.execPath, ['-e', 'setInterval(()=>{},1000)'], { windowsHide: true, stdio: 'ignore' });
      await new Promise<void>((resolve, reject) => { helper!.once('error', reject); helper!.once('spawn', resolve); });
      const birthId = getProcessBirthId(helper.pid!);
      assert.ok(birthId);
      const originalAcquire = MeshFileLock.prototype.acquire;
      const lockPath = meshTargetMergeLockPath(fixture.dir, worktree.commonDir!, worktree.deliveryTarget!.ref);
      let attempts = 0;
      MeshFileLock.prototype.acquire = async function(...args) {
        if (path.resolve(this.lockPath) !== path.resolve(lockPath)) return originalAcquire.apply(this, args);
        attempts++;
        throw new MeshLockAcquisitionError('Busy merge lock helper exit/release acknowledgement is unverified.', 'unconfirmed', {
          pid: helper!.pid!, birthId, lockPath, lockDomain: { kind: 'target', commonDir: worktree.commonDir!, ref: worktree.deliveryTarget!.ref },
          channelPath: `${lockPath}.uncertain-helper-channel`,
        });
      };
      try {
        fixture.store.upsertTask(thread);
        const first = await fixture.controller.startExecution(thread.threadId, 'merge');
        assert.equal(first.started, false);
        assert.equal(first.reason, 'merge_lock_unconfirmed');
        let saved = fixture.store.reloadTask(thread.threadId)!;
        assert.equal(saved.execution?.run?.state, 'stopping');
        assert.equal(saved.execution?.run?.unconfirmed, true);
        assert.equal(saved.execution?.run?.mergeLockHelper?.pid, helper.pid);
        assert.equal(saved.execution?.run?.mergeLockHelper?.birthId, birthId);
        assert.equal(saved.execution?.next?.sourceRunId, 'approval-source-unconfirmed');
        await fixture.controller.scanAndDrain();
        const blocked = await fixture.controller.startExecution(thread.threadId, 'merge');
        assert.equal(blocked.started, false);
        assert.equal(blocked.reason, 'merge_lock_unconfirmed');
        assert.equal(attempts, 1, 'unconfirmed helper is protected from scan replay');

        const closed = new Promise<void>((resolve) => helper!.once('close', () => resolve()));
        helper.kill();
        await closed;
        await fixture.controller.scanAndDrain();
        saved = fixture.store.reloadTask(thread.threadId)!;
        assert.equal(saved.execution?.run, undefined, 'only exact helper exit proof settles the protected run');
        assert.equal(saved.execution?.next?.sourceRunId, 'approval-source-unconfirmed');
        assert.equal(saved.execution?.queue?.reason, 'merge_lock_error');
        const settled = await fixture.controller.startExecution(thread.threadId, 'merge');
        assert.equal(settled.started, false);
        assert.equal(settled.reason, 'merge_lock_error_requires_intervention');
        assert.equal(attempts, 1);
      } finally {
        MeshFileLock.prototype.acquire = originalAcquire;
      }
    } finally {
      if (helper && helper.exitCode === null && helper.signalCode === null) {
        const closed = new Promise<void>((resolve) => helper!.once('close', () => resolve()));
        helper.kill(); await closed;
      }
      await fixture.cleanup();
    }
  });

  test('confirmed merge helper cannot settle a business run until its persisted root and descendants exit', { skip: process.platform === 'win32' }, async () => {
    const fixture = await setupFixture();
    let owner: ReturnType<typeof spawn> | undefined;
    let root: ReturnType<typeof spawn> | undefined;
    let descendantIdentity: { pid: number; birthId: string } | undefined;
    try {
      const thread = createThread('thread_merge_helper_child_tree', 'merge');
      thread.status = 'merging';
      thread.execution = {
        ...thread.execution!, version: 2, revision: 3, operationId: 'merge-child-tree-op', phase: 'merge', round: 1,
        generation: 7, attempt: 1,
        next: { phase: 'merge', round: 1, sourceRunId: 'merge-child-tree-source' },
      };
      fixture.store.upsertTask(thread);

      owner = spawn(process.execPath, ['-e', 'setInterval(()=>{},1000)'], { stdio: 'ignore', windowsHide: true });
      root = spawn(process.execPath, ['-e', `const{spawn}=require('node:child_process');const child=spawn(process.execPath,['-e','setInterval(()=>{},1000)'],{stdio:'ignore',windowsHide:true,detached:true});child.unref();process.stdout.write('DESC:'+child.pid+'\\n');setInterval(()=>{},1000)`], { stdio: ['ignore', 'pipe', 'ignore'], windowsHide: true });
      const descendantPid = await new Promise<number>((resolve, reject) => {
        let output = '';
        const timer = setTimeout(() => reject(new Error(`controlled business root did not publish descendant PID: ${output}`)), 5_000);
        root!.stdout!.on('data', (chunk) => {
          output += chunk.toString();
          const match = output.match(/DESC:(\d+)/);
          if (match) { clearTimeout(timer); resolve(Number(match[1])); }
        });
        root!.once('error', (error) => { clearTimeout(timer); reject(error); });
      });
      const descendant = { pid: descendantPid, birthId: getProcessBirthId(descendantPid)! };
      descendantIdentity = descendant;
      await new Promise<void>((resolve) => setTimeout(resolve, 30));
      const rootIdentity = { pid: root.pid!, birthId: getProcessBirthId(root.pid!)! };
      const ownerIdentity = { pid: owner.pid!, birthId: getProcessBirthId(owner.pid!)! };
      assert.ok(rootIdentity.birthId && ownerIdentity.birthId && descendant.birthId);
      const release = await fixture.mergeLock.acquire();
      assert.ok(release);
      const helper = fixture.mergeLock.getActiveHelperEvidence();
      assert.ok(helper?.pid && helper.birthId);
      assert.equal(await fixture.mergeLock.releaseAndConfirm(release), true, 'helper OS release is acknowledged before recovery scans');

      await fixture.store.transitionExecution(thread.threadId, fixture.store.getTask(thread.threadId)!.execution!.revision, (task) => {
        const control = task.execution!;
        control.run = {
          id: 'merge-child-tree-run', owner: ownerIdentity, child: rootIdentity,
          subtrees: [{ root: rootIdentity, descendants: [descendant] }],
          step: 'executing', state: 'stopping', startedAt: new Date().toISOString(), role: 'reviewer',
          spawnIntentAt: new Date().toISOString(), registeredAt: new Date().toISOString(), unconfirmed: true,
          mergeLockHelper: { ...helper!, reason: 'release ack delayed', observedAt: new Date().toISOString() },
        };
        control.lastOutcome = { code: 'PROCESS_STOP_UNCONFIRMED', reason: 'controlled helper release interruption', at: new Date().toISOString() };
        control.queue = { reason: 'merge_lock_error', enteredAt: new Date().toISOString() };
        task.status = 'queued';
      });

      const scanInSecondControl = async () => {
        const scanner = spawn(process.execPath, [
          path.resolve(__dirname, 'fixtures/two-process-runner.js'),
          `--storage-dir=${fixture.dir}`, `--thread-id=${thread.threadId}`, '--worker-id=merge-recovery', '--scan-only',
        ], { stdio: ['ignore', 'pipe', 'pipe'], windowsHide: true });
        let stdout = '';
        let stderr = '';
        scanner.stdout!.on('data', (chunk) => { stdout += chunk.toString(); });
        scanner.stderr!.on('data', (chunk) => { stderr += chunk.toString(); });
        const code = await new Promise<number | null>((resolve, reject) => {
          scanner.once('error', reject);
          scanner.once('close', resolve);
        });
        assert.equal(code, 0, stderr);
        const line = stdout.split(/\r?\n/).find((candidate) => candidate.startsWith('RESULT:'));
        assert.ok(line, `scan controller did not publish its result: ${stdout} ${stderr}`);
        return JSON.parse(line!.slice('RESULT:'.length)) as { runId?: string; revision?: number };
      };

      assert.equal((await scanInSecondControl()).runId, 'merge-child-tree-run', 'second control process retains a live business root');
      assert.equal(probeProcessIdentity(rootIdentity.pid, rootIdentity.birthId), 'alive');
      assert.equal(probeProcessIdentity(descendant.pid, descendant.birthId), 'alive');

      const rootClosed = new Promise<void>((resolve) => root!.once('close', () => resolve()));
      const ownerClosed = new Promise<void>((resolve) => owner!.once('close', () => resolve()));
      root.kill(); owner.kill();
      await Promise.all([rootClosed, ownerClosed]);
      root = undefined; owner = undefined;
      assert.equal(probeProcessIdentity(descendant.pid, descendant.birthId), 'alive', 'captured descendant survives root and owner exit');
      assert.equal((await scanInSecondControl()).runId, 'merge-child-tree-run', 'second control process retains the run while a captured descendant lives');

      {
        process.kill(descendant.pid, 'SIGKILL');
        const deadline = Date.now() + 5_000;
        while (probeProcessIdentity(descendant.pid, descendant.birthId) !== 'exited' && Date.now() < deadline) {
          await new Promise((resolve) => setTimeout(resolve, 25));
        }
      }
      assert.equal(probeProcessIdentity(descendant.pid, descendant.birthId), 'exited');
      await scanInSecondControl();
      const settled = fixture.store.reloadTask(thread.threadId)!;
      assert.equal(settled.execution?.run, undefined, 'all durable identities plus helper ACK permit one settlement');
      assert.equal(settled.execution?.next?.sourceRunId, 'merge-child-tree-source');
      const revision = settled.execution!.revision;
      await scanInSecondControl();
      assert.equal(fixture.store.reloadTask(thread.threadId)?.execution?.revision, revision, 'repeat scan cannot settle the same run twice');
    } finally {
      for (const child of [root, owner]) {
        if (child && child.exitCode === null && child.signalCode === null) {
          const closed = new Promise<void>((resolve) => child.once('close', () => resolve()));
          try { child.kill(); } catch {}
          await closed;
        }
      }
      if (descendantIdentity && probeProcessIdentity(descendantIdentity.pid, descendantIdentity.birthId) !== 'exited') {
        try { process.kill(descendantIdentity.pid, 'SIGKILL'); } catch {}
      }
      await fixture.cleanup();
    }
  });

  // Scenario 15: Seamless phase handoff without mandatory queued state; concurrent independent reviews
  test('Scenario 15: Phase handoff advances directly when resources free; independent reviews are concurrent', async () => {
    const fixture = await setupFixture();
    try {
      const task1 = createThread('thread_s15_1', 'review');
      task1.reviewBootstrap = { phase: 'confirmed', attempts: 1 };
      const task2 = createThread('thread_s15_2', 'review');
      task2.reviewBootstrap = { phase: 'confirmed', attempts: 1 };
      fixture.addRunnableThread(task1);
      fixture.addRunnableThread(task2);

      let finishReview: () => void;
      const reviewBarrier = new Promise<void>((r) => { finishReview = r; });
      fixture.callbackManager.launchReviewer = (async () => {
        await reviewBarrier;
        return { success: true, exitCode: 0 };
      }) as any;

      // Start review on Task 1
      const res1 = await fixture.controller.startExecution('thread_s15_1', 'review');
      assert.strictEqual(res1.started, true);
      const fresh1 = fixture.store.getTask('thread_s15_1');
      assert.strictEqual(fresh1?.status, 'reviewing');

      // Start review on Task 2: reviews do NOT globally serialize on each other!
      const res2 = await fixture.controller.startExecution('thread_s15_2', 'review');
      assert.strictEqual(res2.started, true);
      const fresh2 = fixture.store.getTask('thread_s15_2');
      assert.strictEqual(fresh2?.status, 'reviewing');

      finishReview!();
      await fixture.controller.waitForActiveExecutions(3000);
      await fixture.controller.waitForActiveExecutions(3000);
    } finally {
      await fixture.cleanup();
    }
  });

  // Scenario 19: MeshFileLock child lifetime: helper holds OS mutex until attached child exits
  test('Scenario 19: MeshFileLock helper holds OS lock until attached child terminates', { skip: process.platform === 'win32' }, async () => {
    const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-lock-test-'));
    const lockPath = path.join(tmpDir, 'test-merge.lock');
    const lockA = new MeshFileLock(lockPath);
    const lockB = new MeshFileLock(lockPath);

    let childProc: ReturnType<typeof spawn> | undefined;
    let childClosed: Promise<void> | undefined;
    try {
      const releaseA = await lockA.acquire();
      assert.ok(releaseA, 'lockA should acquire');

      const child = childProc = spawn(process.execPath, ['-e', 'setInterval(() => {}, 1000)'], { stdio: 'ignore', windowsHide: true });
      childClosed = new Promise<void>((resolve) => child.once('close', () => resolve()));
      const birthId = await lockA.attachChildPid(child.pid);
      if (process.platform === 'win32') assert.ok(birthId, 'the helper acknowledges the protected child');

      releaseA();
      const releaseB = await lockB.acquire(undefined, undefined, 10_000, true);
      assert.equal(child.exitCode, null, 'the protected child is still alive during the contention check');
      assert.equal(child.signalCode, null);
      assert.equal(releaseB, undefined, 'lockB must not acquire while the child is still alive');

      child.kill();
      await childClosed;
      const releaseBAfter = await lockB.acquire(undefined, undefined, 12_000);
      assert.ok(releaseBAfter, 'lockB should acquire after the child terminates');
      assert.equal(await lockB.releaseAndConfirm(releaseBAfter), true);
    } finally {
      if (childProc?.exitCode === null && childProc.signalCode === null) childProc.kill();
      await childClosed;
      lockA.dispose();
      lockB.dispose();
      try { fs.rmSync(tmpDir, { recursive: true, force: true }); } catch {}
    }
  });

  // Scenario 23: A passive scan leaves historical ownership and files untouched
  test('Scenario 23: V1 orphan is left untouched by the V2 scheduler', async () => {
    const fixture = await setupFixture();
    let child: ReturnType<typeof spawn> | undefined;
    try {
      child = spawn(process.execPath, ['-e', 'setInterval(()=>{}, 1000)'], {
        stdio: 'ignore',
      });
      assert.ok(child.pid);
      const childBirthId = getProcessBirthId(child.pid);

      const thread = createThread('thread_s23', 'develop');
      thread.status = 'running';
      thread.execution = {
        version: 1,
        revision: 1,
        operationId: 'op_s23',
        phase: 'develop',
        round: 1,
        generation: 1,
        attempt: 1,
        autoRetriesUsed: 0,
        budget: { limitMs: 120 * 60 * 1000, spentActiveMs: 1000, maxAutoRetries: 2 },
        run: {
          id: 'crashed-run-1',
          owner: { pid: 99999999, birthId: 'dead-birth' },
          child: { pid: child.pid, birthId: childBirthId },
          state: 'active',
          step: 'executing',
          startedAt: new Date().toISOString(),
        },
      };
      fixture.store.upsertTask(thread);

      // Verify inspectRunProcesses sees dead owner and alive child
      const inspect = fixture.controller.inspectRunProcesses(thread.execution!.run);
      assert.strictEqual(inspect.ownerStatus, 'exited');
      assert.strictEqual(inspect.childStatus, 'alive');

      const snapshot = fixture.store.reloadTask(thread.threadId);
      await fixture.controller.scanAndDrain();
      assert.deepEqual(fixture.store.reloadTask(thread.threadId), snapshot);
      assert.strictEqual(probeProcessIdentity(child.pid, childBirthId), 'alive');
      assert.equal(fixture.runner.executions.length, 0);
    } finally {
      child?.kill();
      await fixture.cleanup();
    }
  });

  test('pausing a historical run cannot stop a child without its recorded birth identity', async () => {
    const fixture = await setupFixture();
    const childPid = 99_999_996;
    const owner = { pid: process.pid, birthId: getProcessBirthId(process.pid) };
    setProcessProbeProvider(pid => pid === childPid || pid === owner.pid ? 'alive' : 'unknown');
    setProcessBirthIdProvider(pid => pid === childPid ? 'current-process-birth' : undefined);
    setKillPidTreeProvider(pid => assert.fail(`Must not signal unverified PID ${pid}`));
    try {
      const thread = createThread('thread_historical_pause');
      thread.status = 'running';
      thread.execution!.version = 1;
      thread.execution!.run = {
        id: 'historical-run',
        owner,
        child: { pid: childPid },
        state: 'active',
        step: 'executing',
        startedAt: thread.createdAt,
      };
      fixture.store.upsertTask(thread);

      const runWithoutOwnerBirth = { ...thread.execution!.run, owner: { pid: owner.pid } };
      assert.equal(fixture.controller.inspectRunProcesses(runWithoutOwnerBirth).ownerStatus, 'unknown');

      await fixture.controller.pauseExecution(thread.threadId);
      const paused = fixture.store.reloadTask(thread.threadId);
      assert.equal(paused?.status, 'running');
      assert.equal(paused?.execution?.run?.id, 'historical-run');
      assert.equal(paused?.execution?.run?.state, 'stopping');
      assert.deepEqual(paused?.execution?.run?.child, { pid: childPid });
      assert.equal(paused?.interruption?.reason, 'PROCESS_STOP_UNCONFIRMED');
    } finally {
      setKillPidTreeProvider(undefined);
      setProcessProbeProvider(undefined);
      setProcessBirthIdProvider(undefined);
      await fixture.cleanup();
    }
  });

  test('v2 approval recovers merge only after the reviewer and its recorded descendant exit', { timeout: 90_000 }, async (t) => {
    const fixture = await setupFixture();
    fixture.enableSplitMergeProtocol();
    const rework = new ReworkController(fixture.store, fixture.callbackManager);
    const descendantFile = path.join(fixture.dir, 'reviewer-descendant.pid');
    const hold = 'setTimeout(() => {}, 90000)';
    const owner = spawn(process.execPath, ['-e', hold], { stdio: 'ignore', windowsHide: true });
    const reviewer = spawn(process.execPath, ['-e', [
      "const { spawn } = require('node:child_process');",
      "const fs = require('node:fs');",
      "const child = spawn(process.execPath, ['-e', process.argv[2]], { detached: true, stdio: 'ignore', windowsHide: true });",
      'child.unref();',
      'fs.writeFileSync(process.argv[1], String(child.pid));',
      hold,
    ].join('\n'), descendantFile, hold], { stdio: 'ignore', windowsHide: true });
    let descendant: { pid: number; birthId: string } | undefined;
    const stop = async (child: ReturnType<typeof spawn>) => {
      child.kill();
      await waitForExit(child);
    };
    try {
      const repo = path.join(fixture.dir, 'repository');
      initRepo(repo);
      const target = resolveGitRepository(repo, fixture.dir);
      const thread = createThread('thread_review_merge_tree', 'review');
      const worktree = createTaskWorktree(target, thread.threadId, fixture.dir);
      fs.writeFileSync(path.join(worktree.path, 'shared.txt'), 'Approved change\n');
      worktree.headCommit = commitTaskChanges(worktree, 'Candidate for review');
      thread.worktree = worktree;
      thread.artifactDir = path.dirname(worktree.path);
      thread.workspace = testWorkspace(worktree.path);
      thread.rounds[0].status = 'completed';

      await waitFor(descendantFile, 500);
      const descendantPid = Number(fs.readFileSync(descendantFile, 'utf8'));
      const descendantBirthId = getProcessBirthId(descendantPid);
      assert.ok(descendantBirthId);
      descendant = { pid: descendantPid, birthId: descendantBirthId };
      const ownerIdentity = { pid: owner.pid!, birthId: getProcessBirthId(owner.pid!)! };
      const reviewerIdentity = { pid: reviewer.pid!, birthId: getProcessBirthId(reviewer.pid!)! };
      assert.ok(ownerIdentity.birthId && reviewerIdentity.birthId);
      const reviewRunId = 'review-before-merge';
      const now = new Date().toISOString();
      thread.execution!.run = {
        id: reviewRunId, role: 'reviewer', owner: ownerIdentity, child: reviewerIdentity,
        subtrees: [{ root: reviewerIdentity, descendants: [descendant] }],
        state: 'active', step: 'executing', startedAt: now, spawnIntentAt: now, registeredAt: now,
      };
      fixture.addRunnableThread(thread);

      assert.equal((await rework.approveTask({ threadId: thread.threadId })).status, 'QUEUED');
      const assertMergeBlocked = async () => {
        const result = await fixture.controller.startExecution(thread.threadId, 'merge');
        assert.equal(result.started, false);
        assert.equal(result.reason, 'run_busy');
        const task = fixture.store.reloadTask(thread.threadId)!;
        assert.equal(task.execution?.run?.id, reviewRunId);
        assert.equal(task.execution?.phase, 'review');
        assert.equal(task.execution?.next?.phase, 'merge');
        assert.equal(task.execution?.next?.sourceRunId, reviewRunId);
        assert.equal(task.mergeHistory?.length ?? 0, 0, 'the merge worker was never admitted');
        assert.equal(git(repo, 'rev-parse', target.targetRef), target.baseCommit);
      };

      await stop(owner);
      assert.equal(probeProcessIdentity(reviewerIdentity.pid, reviewerIdentity.birthId), 'alive');
      await assertMergeBlocked();

      await stop(reviewer);
      assert.equal(probeProcessIdentity(reviewerIdentity.pid, reviewerIdentity.birthId), 'exited');
      assert.equal(probeProcessIdentity(descendant.pid, descendant.birthId), 'alive');
      await assertMergeBlocked();

      process.kill(descendant.pid);
      const deadline = Date.now() + 10_000;
      while (probeProcessIdentity(descendant.pid, descendant.birthId) !== 'exited' && Date.now() < deadline) {
        await new Promise((resolve) => setTimeout(resolve, 20));
      }
      assert.equal(probeProcessIdentity(descendant.pid, descendant.birthId), 'exited');
      const coordinator: MergeCoordinator = (fixture.controller as any).mergeCoordinator;
      const { commonDir } = resolveGitMergeLockIdentity(repo, worktree.commonDir, fixture.dir);
      const targetLockPath = meshTargetMergeLockPath(fixture.dir, commonDir, target.targetRef);
      const acquire = t.mock.method(MeshFileLock.prototype, 'acquire');
      const merge = t.mock.method(coordinator, 'mergeApprovedAttempt');
      const started = await fixture.controller.startExecution(thread.threadId, 'merge');
      assert.equal(started.started, true, started.reason);
      const final = await waitForTask(fixture, thread.threadId, (task) => task.status === 'completed' && !task.execution?.run);
      const targetAcquisitions = acquire.mock.calls.filter(call => (call.this as MeshFileLock).lockPath === targetLockPath);
      assert.equal(targetAcquisitions.length, 1, 'the controller acquires the real target lock once');
      assert.ok(acquire.mock.calls.every(call => (call.this as MeshFileLock).lockPath !== coordinator.getLock().lockPath));
      assert.equal(merge.mock.callCount(), 1);
      const lease = await targetAcquisitions[0].result;
      assert.ok(lease, 'the target lock lease is real');
      assert.equal(merge.mock.calls[0].arguments[2], lease, 'the coordinator received the controller lease');
      assert.equal(final.execution?.next, undefined);
      assert.equal(final.mergeHistory?.filter((entry) => entry.result === 'merged').length, 1);
      assert.equal(fs.readFileSync(path.join(repo, 'shared.txt'), 'utf8').replace(/\r\n/g, '\n'), 'Approved change\n');
    } finally {
      if (descendant && probeProcessIdentity(descendant.pid, descendant.birthId) === 'alive') process.kill(descendant.pid);
      await Promise.all([reviewer, owner].filter((child) => child.exitCode === null && child.signalCode === null).map(stop));
      rework.dispose();
      await fixture.cleanup();
    }
  });

  // Scenario 29: Separate logical verdict from physical execution exit: approve/rework retains Reviewer run until CLI exits
  test('Scenario 29: approveTask retains Reviewer run until CLI exits and non-zero tail exit does not revoke verdict', async () => {
    const fixture = await setupFixture();
    const reworkController = new ReworkController(fixture.store, fixture.callbackManager);
    const gitDir = fs.mkdtempSync(path.join(os.tmpdir(), 'git-s29-test-'));

    try {
      execFileSync('git', ['init', '-b', 'master'], { cwd: gitDir, stdio: 'ignore' });
      execFileSync('git', ['config', 'user.name', 'test'], { cwd: gitDir, stdio: 'ignore' });
      execFileSync('git', ['config', 'user.email', 'test@test.com'], { cwd: gitDir, stdio: 'ignore' });
      fs.writeFileSync(path.join(gitDir, 'file.txt'), 'base');
      execFileSync('git', ['add', '.'], { cwd: gitDir, stdio: 'ignore' });
      execFileSync('git', ['commit', '-m', 'base commit'], { cwd: gitDir, stdio: 'ignore' });
      const baseSha = execFileSync('git', ['rev-parse', 'HEAD'], { cwd: gitDir, encoding: 'utf8' }).trim();

      fs.writeFileSync(path.join(gitDir, 'file.txt'), 'modified by developer');
      execFileSync('git', ['add', '.'], { cwd: gitDir, stdio: 'ignore' });
      execFileSync('git', ['commit', '-m', 'dev commit'], { cwd: gitDir, stdio: 'ignore' });
      const headSha = execFileSync('git', ['rev-parse', 'HEAD'], { cwd: gitDir, encoding: 'utf8' }).trim();

      const thread = createThread('thread_s29', 'review');
      thread.workspace = testWorkspace(gitDir);
      thread.worktree = {
        path: gitDir,
        mainPath: gitDir,
        repositoryPath: gitDir,
        commonDir: path.join(gitDir, '.git'),
        targetRef: 'refs/heads/master',
        taskBranch: 'mesh/task/thread_s29',
        baseCommit: baseSha,
        headCommit: headSha,
      };
      thread.rounds[0].status = 'completed'; // developer round completed
      fixture.addRunnableThread(thread);

      let releaseCliBarrier: (res: { success: boolean; exitCode: number }) => void;
      const cliBarrier = new Promise<{ success: boolean; exitCode: number }>((resolve) => {
        releaseCliBarrier = resolve;
      });

      // Mock launchReviewer representing a live Reviewer CLI
      fixture.callbackManager.launchReviewer = (async () => await cliBarrier) as any;

      // Start review phase
      const startRes = await fixture.controller.startExecution('thread_s29', 'review');
      assert.strictEqual(startRes.started, true);

      // Verify task is reviewing with an active run
      const reviewingTask = fixture.store.getTask('thread_s29');
      assert.strictEqual(reviewingTask?.status, 'reviewing');
      assert.strictEqual(reviewingTask?.execution?.phase, 'review');
      const activeRunId = reviewingTask?.execution?.run?.id;
      assert.ok(activeRunId);

      // Now inside the Reviewer CLI turn, call approveTask (simulating MCP tool call)
      const approveRes = await reworkController.approveTask({
        threadId: 'thread_s29',
        remarks: 'Code looks good',
      });
      assert.strictEqual(approveRes.status, 'QUEUED');

      // CRITICAL ASSERTION: While CLI is still held at barrier:
      // 1. The Reviewer run is STILL active in execution!
      // 2. The phase is STILL 'review'!
      // 3. The next phase ('merge') has NOT started yet!
      const midTask = fixture.store.getTask('thread_s29');
      assert.strictEqual(midTask?.execution?.run?.id, activeRunId);
      assert.strictEqual(midTask?.execution?.phase, 'review');

      // Now release the CLI barrier with NON-ZERO exit code (simulating tail exit error)
      releaseCliBarrier!({ success: false, exitCode: 1 });

      // Wait for ExecutionController to consume the verdict
      const deadline = Date.now() + 60_000;
      let finalTask = fixture.store.getTask('thread_s29');
      while (finalTask?.execution?.phase !== 'merge' && Date.now() < deadline) {
        await fixture.controller.scanAndDrain();
        await new Promise((r) => setTimeout(r, 100));
        fixture.store.loadFromDisk();
        finalTask = fixture.store.getTask('thread_s29');
      }

      // Assert: The non-zero tail exit did NOT revoke the persistent approval!
      // Phase transitioned to 'merge' and old reviewer run was cleanly released!
      assert.strictEqual(finalTask?.execution?.phase, 'merge');
      assert.ok(finalTask?.worktree?.approvedCommit);
    } finally {
      await fixture.cleanup();
      try { fs.rmSync(gitDir, { recursive: true, force: true }); } catch {}
    }
  });
});
