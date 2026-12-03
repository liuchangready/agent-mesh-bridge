import { test } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as path from 'node:path';
import { createTaskWorktree, resolveGitRepository } from '../bridge/git-worktree';
import { MeshFileLock } from '../bridge/mesh-file-lock';
import { getProcessBirthId } from '../bridge/platform';
import { createThread, setupFixture } from './unified-execution-fixture';
import { git, initRepo } from './git-worktree-fixture';
import { testWorkspace } from './workspace-fixture';

type Mode = 'normal' | 'exception';
type Outcome = 'confirmed' | 'unconfirmed' | 'subtree' | 'pause' | 'identity';

for (const mode of ['normal', 'exception'] as Mode[]) {
  for (const outcome of ['confirmed', 'unconfirmed', 'subtree', 'pause', 'identity'] as Outcome[]) {
    test(`merge ${mode}: ${outcome} release preserves the settlement boundary`, async (t) => {
      const f = await setupFixture();
      let unblock!: (value: boolean) => void;
      let entered!: () => void;
      const releaseEntered = new Promise<void>(resolve => { entered = resolve; });
      const releaseGate = new Promise<boolean>(resolve => { unblock = resolve; });
      try {
        f.enableSplitMergeProtocol();
        const threadId = `thread_settle_${mode}_${outcome}`;
        const repo = path.join(f.dir, 'repo'); initRepo(repo);
        const worktree = createTaskWorktree(resolveGitRepository(repo, f.dir), threadId, f.dir);
        const commit = git(repo, 'rev-parse', 'HEAD');
        worktree.approvedCommit = commit;
        const task = createThread(threadId, 'merge');
        task.queuePhase = 'merge'; task.worktree = worktree; task.workspace = testWorkspace(worktree.path);
        f.addRunnableThread(task);
        t.mock.method(MeshFileLock.prototype, 'acquire', async () => () => {});
        t.mock.method(MeshFileLock.prototype, 'getActiveHelperEvidence', () => ({ pid: process.pid, birthId: getProcessBirthId(process.pid), channelPath: path.join(f.dir, 'helper') }));
        t.mock.method(MeshFileLock.prototype, 'releaseAndConfirm', async () => { entered(); return releaseGate; });
        const coordinator = (f.controller as any).mergeCoordinator;
        coordinator.mergeApprovedAttempt = async () => {
          const current = f.store.reloadTask(threadId)!;
          const execution = current.execution!;
          const txDir = path.join(f.dir, 'merge-transactions'); fs.mkdirSync(txDir, { recursive: true });
          fs.writeFileSync(path.join(txDir, `${threadId}.json`), JSON.stringify({ threadId, sourceCommit: commit,
            candidateCommit: commit, targetOldCommit: commit, phase: 'ledger_written',
            targetRef: worktree.deliveryTarget!.ref, repositoryPath: repo,
            executionIdentity: { runId: execution.run!.id, operationId: execution.operationId, generation: execution.generation, round: execution.round } }));
          if (mode === 'normal') {
            await coordinator.finishMerged(threadId, commit, commit, undefined, undefined, commit,
              { runId: execution.run!.id, operationId: execution.operationId, generation: execution.generation, round: execution.round });
            return { status: 'merged', message: 'landed' };
          }
          throw new Error('injected error after landing');
        };
        let finishOutcome!: () => void;
        const outcomeFinished = new Promise<void>(resolve => { finishOutcome = resolve; });
        const handleOutcome = (f.controller as any).handlePhaseOutcome.bind(f.controller);
        (f.controller as any).handlePhaseOutcome = async (...args: any[]) => {
          try { return await handleOutcome(...args); } finally { finishOutcome(); }
        };
        let completedWrites = 0;
        const transition = f.store.transitionExecution.bind(f.store);
        f.store.transitionExecution = async (...args: Parameters<typeof transition>) => {
          const result = await transition(...args);
          if (result.status === 'completed') completedWrites++;
          return result;
        };
        const started = await f.controller.startExecution(threadId, 'merge');
        assert.equal(started.started, true);
        await Promise.race([releaseEntered, new Promise<never>((_, reject) => { const timer = setTimeout(() => reject(new Error('release barrier not reached')), 10000); timer.unref(); })]);
        let current = f.store.reloadTask(threadId)!;
        const runId = current.execution!.run!.id;
        assert.equal(current.status, 'merging');
        assert.equal(current.execution!.run!.id, runId);
        assert.notEqual(current.worktree?.integration?.phase, 'merged');
        if (outcome === 'pause' || outcome === 'identity' || outcome === 'subtree') {
          await f.store.transitionExecution(threadId, current.execution!.revision, item => {
            if (outcome === 'pause') item.status = 'paused';
            else if (outcome === 'identity') item.execution!.generation++;
            else item.execution!.run!.processScopes = [{ backend: 'windows-job', id: 'missing-receipt', scopeId: 'missing-receipt',
              prefix: path.join(f.dir, 'missing-receipt'), threadId, runId, operationId: item.execution!.operationId,
              generation: item.execution!.generation, launchId: 'launch' }];
          });
        }
        unblock(outcome !== 'unconfirmed');
        await f.controller.waitForActiveExecutions(10000);
        if (outcome !== 'unconfirmed' && outcome !== 'subtree') await outcomeFinished;
        current = f.store.reloadTask(threadId)!;
        if (outcome === 'confirmed') {
          assert.equal(current.status, 'completed');
          assert.equal(current.worktree?.integration?.phase, 'merged');
          assert.equal(current.execution?.run, undefined);
          assert.equal(completedWrites, 1);
        } else {
          assert.notEqual(current.status, 'completed');
          assert.notEqual(current.worktree?.integration?.phase, 'merged');
          assert.equal(current.execution?.run?.id, runId);
          assert.equal(completedWrites, 0);
          if (outcome === 'unconfirmed' || outcome === 'subtree') assert.equal(current.execution?.run?.unconfirmed, true);
        }
      } finally { unblock?.(false); await f.cleanup(); }
    });
  }
}

test('legacy merge finalization retains its existing immediate completion behavior', async () => {
  const f = await setupFixture();
  try {
    const threadId = 'thread_legacy_merge_settlement';
    const repo = path.join(f.dir, 'repo'); initRepo(repo);
    const worktree = createTaskWorktree(resolveGitRepository(repo, f.dir), threadId, f.dir);
    const commit = git(repo, 'rev-parse', 'HEAD'); worktree.approvedCommit = commit;
    const task = createThread(threadId, 'merge'); task.execution = undefined; task.status = 'merging'; task.worktree = worktree; task.workspace = testWorkspace(worktree.path);
    f.store.upsertTask(task);
    await (f.controller as any).mergeCoordinator.finishMerged(threadId, commit, commit, undefined, undefined, commit);
    const result = f.store.reloadTask(threadId)!;
    assert.equal(result.status, 'completed');
    assert.equal(result.worktree?.integration?.phase, 'merged');
  } finally { await f.cleanup(); }
});

test('landed transaction from a previous run can be recovered without replacing its origin', async () => {
  const f = await setupFixture();
  try {
    const threadId = 'thread_recover_prior_merge';
    const repo = path.join(f.dir, 'repo'); initRepo(repo);
    const worktree = createTaskWorktree(resolveGitRepository(repo, f.dir), threadId, f.dir);
    const commit = git(repo, 'rev-parse', 'HEAD'); worktree.approvedCommit = commit;
    const task = createThread(threadId, 'merge'); task.status = 'merging'; task.worktree = worktree; task.workspace = testWorkspace(worktree.path);
    const execution = task.execution!;
    execution.run = { id: 'new-run', state: 'active', step: 'executing', role: 'reviewer', owner: { pid: process.pid }, startedAt: new Date().toISOString() };
    f.store.upsertTask(task);
    const identity = { runId: 'new-run', operationId: execution.operationId, generation: execution.generation, round: execution.round };
    const original = { ...identity, runId: 'old-run' };
    const tx = { threadId, phase: 'ledger_written', sourceCommit: commit, candidateCommit: commit,
      targetOldCommit: commit, targetRef: worktree.deliveryTarget!.ref, repositoryPath: repo, executionIdentity: original };
    const coordinator = (f.controller as any).mergeCoordinator;
    coordinator.repositoryMutationLock = {};
    const result = await coordinator.recoverLandedTransaction(threadId, repo, worktree.deliveryTarget!.ref, commit, tx,
      { alreadySyncedCommit: commit, executionIdentity: identity, message: 'recovered' });
    assert.equal(result.status, 'merged');
    const current = f.store.reloadTask(threadId)!;
    assert.equal(current.status, 'merging');
    assert.equal(current.execution?.run?.id, 'new-run');
    assert.equal(current.worktree?.integration?.phase, 'merging');
    assert.equal(current.worktree?.integration?.mergedCommit, commit);
    const saved = JSON.parse(fs.readFileSync(path.join(f.dir, 'merge-transactions', `${threadId}.json`), 'utf8'));
    assert.deepEqual(saved.executionIdentity, original);
    assert.deepEqual(saved.recoveryExecutionIdentity, identity);
  } finally { await f.cleanup(); }
});

for (const releaseMode of ['false', 'missing', 'throws', 'persistent', 'once', 'paused', 'changed'] as const) {
  test(`repository release ${releaseMode} and expired evidence CAS cannot settle a landed merge`, async (t) => {
    const f = await setupFixture();
    try {
      f.enableSplitMergeProtocol();
      const threadId = `thread_repo_exit_${releaseMode}`;
      const repo = path.join(f.dir, 'repo'); initRepo(repo);
      const worktree = createTaskWorktree(resolveGitRepository(repo, f.dir), threadId, f.dir);
      const commit = git(repo, 'rev-parse', 'HEAD'); worktree.approvedCommit = commit;
      const task = createThread(threadId, 'merge');
      task.queuePhase = 'merge'; task.worktree = worktree; task.workspace = testWorkspace(worktree.path);
      f.addRunnableThread(task);
      const txDir = path.join(f.dir, 'merge-transactions'); fs.mkdirSync(txDir, { recursive: true });
      fs.writeFileSync(path.join(txDir, `${threadId}.json`), JSON.stringify({ threadId, sourceCommit: commit,
        candidateCommit: commit, targetOldCommit: commit, phase: 'ledger_written',
        targetRef: worktree.deliveryTarget!.ref, repositoryPath: repo,
        executionIdentity: { runId: 'prior-run', operationId: task.execution!.operationId,
          generation: task.execution!.generation, round: task.execution!.round } }));
      let repoRelease = 0, targetRelease = 0, casFailures = 0, fallbackCalls = 0;
      t.mock.method(MeshFileLock.prototype, 'acquire', async function (this: MeshFileLock) { return () => {}; });
      t.mock.method(MeshFileLock.prototype, 'getActiveHelperEvidence', function (this: MeshFileLock) {
        if (this.lockPath.includes(`${path.sep}repository${path.sep}`) && releaseMode === 'missing') return undefined;
        return { pid: process.pid, birthId: getProcessBirthId(process.pid), channelPath: this.lockPath + '.test-channel',
          lockPath: this.lockPath, ownerToken: 'test-owner' };
      });
      t.mock.method(MeshFileLock.prototype, 'releaseAndConfirm', async function (this: MeshFileLock) {
        if (this.lockPath.includes(`${path.sep}repository${path.sep}`)) {
          repoRelease++;
          if (releaseMode === 'paused' || releaseMode === 'changed') {
            const latest = f.store.reloadTask(threadId)!;
            await f.store.transitionExecution(threadId, latest.execution!.revision, item => {
              if (releaseMode === 'paused') item.status = 'paused';
              else item.execution!.generation++;
            });
          }
          if (releaseMode === 'throws') throw new Error('injected release error');
          return false;
        }
        targetRelease++; return true;
      });
      const coordinator = (f.controller as any).mergeCoordinator;
      coordinator.loggedGit = async (_id: string, cwd: string, args: string[]) => git(cwd, ...args);
      coordinator.getLandedRunEvidence = async () => { fallbackCalls++; throw new Error('must not run landed fallback'); };
      const transition = f.store.transitionExecution.bind(f.store);
      f.store.transitionExecution = async (...args: Parameters<typeof transition>) => {
        if ((casFailures < (releaseMode === 'once' ? 1 : 3) || releaseMode === 'persistent') && String(args[2]).includes('repository_lock_release_unconfirmed')) {
          casFailures++;
          throw new Error('Execution revision mismatch: injected evidence CAS');
        }
        return transition(...args);
      };
      let reached!: () => void;
      const recorded = new Promise<void>(resolve => { reached = resolve; });
      const afterTransition = f.store.transitionExecution.bind(f.store);
      f.store.transitionExecution = async (...args: Parameters<typeof transition>) => {
        const updated = await afterTransition(...args);
        if (updated.execution?.run?.step === 'repository_lock_release_unconfirmed') reached();
        return updated;
      };
      const started = await f.controller.startExecution(threadId, 'merge');
      assert.equal(started.started, true);
      const runId = started.run!.id;
      if (releaseMode !== 'persistent' && releaseMode !== 'changed') await Promise.race([recorded, new Promise<never>((_, reject) => { const timer = setTimeout(() => reject(new Error('repository evidence not recorded')), 15000); timer.unref(); })]);
      await f.controller.waitForActiveExecutions(10000);
      const current = f.store.reloadTask(threadId)!;
      assert.equal(repoRelease, 1); assert.equal(targetRelease, 1);
      if (releaseMode === 'persistent') assert.ok(casFailures >= 4);
      else if (releaseMode === 'changed') assert.equal(casFailures, 0);
      else assert.equal(casFailures, releaseMode === 'once' ? 1 : 3);
      assert.equal(fallbackCalls, 0);
      assert.notEqual(current.status, 'completed');
      assert.equal(current.execution?.run?.id, runId);
      if (releaseMode !== 'persistent' && releaseMode !== 'changed') {
        assert.equal(current.execution?.run?.unconfirmed, true);
        assert.equal(current.execution?.run?.mergeLockHelper?.lockDomain?.kind, 'repository');
        assert.equal(current.execution?.run?.mergeLockHelper?.lockPath?.includes(`${path.sep}repository${path.sep}`), true);
      }
      assert.notEqual(current.worktree?.integration?.phase, 'merged');
      if (releaseMode === 'persistent') {
        const journal = JSON.parse(fs.readFileSync(path.join(txDir, `${threadId}.json`), 'utf8'));
        assert.equal(journal.repositoryReleaseUnconfirmed.identity.runId, runId);
        assert.equal(journal.repositoryReleaseUnconfirmed.helper.lockDomain.kind, 'repository');
        const retry = await f.controller.startExecution(threadId, 'merge');
        assert.equal(retry.started, false);
        assert.equal(retry.reason, 'merge_lock_unconfirmed');
      }
      if (releaseMode === 'paused') assert.equal(current.status, 'paused');
      if (releaseMode === 'changed') assert.equal(current.execution?.generation, task.execution!.generation + 1);
      if (releaseMode === 'missing') assert.equal(current.execution?.run?.mergeLockHelper?.pid, undefined);
    } finally { await f.cleanup(); }
  });
}

test('lost merge result cannot settle a landed transaction with a matching quarantine journal', async (t) => {
  const f = await setupFixture();
  try {
    f.enableSplitMergeProtocol();
    const threadId = 'thread_repo_journal_lost_result';
    const repo = path.join(f.dir, 'repo'); initRepo(repo);
    const worktree = createTaskWorktree(resolveGitRepository(repo, f.dir), threadId, f.dir);
    const commit = git(repo, 'rev-parse', 'HEAD'); worktree.approvedCommit = commit;
    const task = createThread(threadId, 'merge'); task.queuePhase = 'merge'; task.worktree = worktree; task.workspace = testWorkspace(worktree.path);
    f.addRunnableThread(task);
    t.mock.method(MeshFileLock.prototype, 'acquire', async () => () => {});
    t.mock.method(MeshFileLock.prototype, 'getActiveHelperEvidence', function (this: MeshFileLock) {
      return { pid: process.pid, birthId: getProcessBirthId(process.pid), channelPath: this.lockPath + '.target', lockPath: this.lockPath };
    });
    t.mock.method(MeshFileLock.prototype, 'releaseAndConfirm', async () => true);
    const coordinator = (f.controller as any).mergeCoordinator;
    coordinator.mergeApprovedAttempt = async () => {
      const execution = f.store.reloadTask(threadId)!.execution!;
      const identity = { runId: execution.run!.id, operationId: execution.operationId, generation: execution.generation, round: execution.round };
      const helper = { pid: 111, birthId: '111', lockPath: path.join(f.dir, 'repository.lock'), channelPath: path.join(f.dir, 'repository.lock.channel'),
        lockDomain: { kind: 'repository', commonDir: worktree.commonDir } };
      const txDir = path.join(f.dir, 'merge-transactions'); fs.mkdirSync(txDir, { recursive: true });
      fs.writeFileSync(path.join(txDir, `${threadId}.json`), JSON.stringify({ threadId, sourceCommit: commit, candidateCommit: commit,
        targetOldCommit: commit, phase: 'ledger_written', executionIdentity: identity,
        repositoryReleaseUnconfirmed: { identity, helper, reason: 'injected lost result' } }));
      throw new Error('native worker result lost');
    };
    let observed!: () => void;
    const done = new Promise<void>(resolve => { observed = resolve; });
    const transition = f.store.transitionExecution.bind(f.store);
    f.store.transitionExecution = async (...args: Parameters<typeof transition>) => {
      const result = await transition(...args);
      if (result.execution?.run?.unconfirmed) observed();
      return result;
    };
    const started = await f.controller.startExecution(threadId, 'merge');
    assert.equal(started.started, true);
    await Promise.race([done, new Promise<never>((_, reject) => { const timer = setTimeout(() => reject(new Error('missing quarantine')), 10000); timer.unref(); })]);
    await f.controller.waitForActiveExecutions(10000);
    const current = f.store.reloadTask(threadId)!;
    assert.notEqual(current.status, 'completed');
    assert.equal(current.execution?.run?.id, started.run!.id);
    assert.equal(current.execution?.run?.unconfirmed, true);
    assert.equal(current.execution?.run?.mergeLockHelper?.lockDomain?.kind, 'repository');
    assert.notEqual(current.worktree?.integration?.phase, 'merged');
  } finally { await f.cleanup(); }
});

for (const mode of ['journal', 'dual', 'retry', 'paused'] as const) {
  test(`${mode} recovery waits for every exact lock receipt and then releases the original run`, async (t) => {
    const f = await setupFixture();
    try {
      f.enableSplitMergeProtocol();
      const threadId = `thread_release_recovery_${mode}`;
      const repo = path.join(f.dir, 'repo'); initRepo(repo);
      const worktree = createTaskWorktree(resolveGitRepository(repo, f.dir), threadId, f.dir);
      const commit = git(repo, 'rev-parse', 'HEAD'); worktree.approvedCommit = commit;
      const task = createThread(threadId, 'merge'); task.status = mode === 'paused' ? 'paused' : 'merging'; task.worktree = worktree; task.workspace = testWorkspace(worktree.path);
      const execution = task.execution!;
      const targetHelper: any = { pid: 101, birthId: '101', lockPath: 'target-lock', channelPath: 'target-lock.channel',
        lockDomain: { kind: 'target', commonDir: worktree.commonDir, ref: worktree.deliveryTarget!.ref }, reason: 'target', observedAt: new Date().toISOString() };
      const repoHelper: any = { pid: 102, birthId: '102', lockPath: 'repo-lock', channelPath: 'repo-lock.channel',
        lockDomain: { kind: 'repository', commonDir: worktree.commonDir }, reason: 'repo', observedAt: new Date().toISOString() };
      execution.run = { id: 'original-run', state: mode === 'dual' ? 'stopping' : 'active', unconfirmed: mode === 'dual' || undefined,
        step: 'repository_lock_release_unconfirmed', role: 'reviewer', owner: { pid: 100, birthId: '100' },
        spawnIntentAt: new Date().toISOString(), registeredAt: new Date().toISOString(), child: { pid: 103, birthId: '103' },
        subtrees: [{ root: { pid: 103, birthId: '103' }, descendants: [] }], mergeLockHelper: targetHelper,
        repositoryLockHelper: mode === 'dual' ? repoHelper : undefined, settlementPending: mode === 'dual' || undefined,
        startedAt: new Date().toISOString() };
      f.addRunnableThread(task);
      const identity = { runId: 'original-run', operationId: execution.operationId, generation: execution.generation, round: execution.round };
      const txDir = path.join(f.dir, 'merge-transactions'); fs.mkdirSync(txDir, { recursive: true });
      if (mode !== 'dual') fs.writeFileSync(path.join(txDir, `${threadId}.json`), JSON.stringify({ threadId, phase: 'ledger_written',
        repositoryReleaseUnconfirmed: { identity, helper: repoHelper, reason: 'repository unknown' } }));
      (f.controller as any).inspectRunProcesses = () => ({ ownerStatus: 'exited', childStatus: 'exited', subtreeStatus: 'exited' });
      let repositoryExited = false; const calls: string[] = [];
      t.mock.method(MeshFileLock.prototype, 'confirmHelperExit', (helper: any) => {
        calls.push(helper.lockPath); return helper.lockPath === 'target-lock' || repositoryExited;
      });
      const recoveryOptions = mode === 'paused' ? { allowStates: ['paused' as const] } : undefined;
      const first = await f.controller.startExecution(threadId, 'merge', recoveryOptions);
      assert.equal(first.reason, 'merge_lock_unconfirmed');
      assert.ok(calls.includes('target-lock')); assert.ok(calls.includes('repo-lock'));
      assert.equal(f.store.reloadTask(threadId)?.execution?.run?.id, 'original-run');
      repositoryExited = true;
      if (mode === 'retry') {
        let failed = 0; const transition = f.store.transitionExecution.bind(f.store);
        f.store.transitionExecution = async (...args: Parameters<typeof transition>) => {
          if (failed++ < 3) throw new Error('Execution revision mismatch: injected recovery write failure');
          return transition(...args);
        };
        const blocked = await f.controller.startExecution(threadId, 'merge');
        assert.equal(blocked.reason, 'merge_lock_unconfirmed');
        assert.equal(f.store.reloadTask(threadId)?.execution?.run?.id, 'original-run');
      }
      const recovered = await f.controller.startExecution(threadId, 'merge', recoveryOptions);
      assert.equal(recovered.reason, 'merge_lock_error_requires_intervention');
      const current = f.store.reloadTask(threadId)!;
      assert.equal(current.execution?.run, undefined);
      assert.equal(current.status, mode === 'paused' ? 'paused' : 'queued');
      assert.equal(current.execution?.lastOutcome?.code, 'MERGE_LOCK_HELPER_EXIT_CONFIRMED');
      if (mode === 'journal') {
        let finish!: () => void;
        const hold = new Promise<void>(resolve => { finish = resolve; });
        t.mock.method(MeshFileLock.prototype, 'acquire', async () => () => {});
        t.mock.method(MeshFileLock.prototype, 'getActiveHelperEvidence', function (this: MeshFileLock) {
          return { pid: process.pid, birthId: getProcessBirthId(process.pid), lockPath: this.lockPath, channelPath: this.lockPath + '.next' };
        });
        t.mock.method(MeshFileLock.prototype, 'releaseAndConfirm', async () => true);
        (f.controller as any).executeMergeAdapter = async () => { await hold; return { ok: false, code: 'TEST_STOP', reason: 'test' }; };
        try {
          const resumed = await f.controller.resumeOperation(threadId);
          assert.ok(resumed.execution?.run?.id);
          assert.notEqual(resumed.execution!.run!.id, 'original-run');
          assert.equal(resumed.worktree?.path, worktree.path);
        } finally { finish(); await f.controller.waitForActiveExecutions(10000); }
      }
    } finally { await f.cleanup(); }
  });
}

test('merge outcome rejects a success when a same-run quarantine journal appears before settlement', async () => {
  const f = await setupFixture();
  try {
    const threadId = 'thread_journal_outcome_guard';
    const task = createThread(threadId, 'merge'); task.status = 'merging';
    const execution = task.execution!;
    execution.run = { id: 'outcome-run', state: 'active', step: 'executing', role: 'reviewer', owner: { pid: process.pid }, startedAt: new Date().toISOString() };
    f.store.upsertTask(task);
    const identity = { runId: 'outcome-run', operationId: execution.operationId, generation: execution.generation, round: execution.round };
    const txDir = path.join(f.dir, 'merge-transactions'); fs.mkdirSync(txDir, { recursive: true });
    fs.writeFileSync(path.join(txDir, `${threadId}.json`), JSON.stringify({ threadId,
      repositoryReleaseUnconfirmed: { identity, helper: { channelPath: 'repository.channel', lockDomain: { kind: 'repository', commonDir: 'repo' } }, reason: 'unknown' } }));
    await (f.controller as any).handlePhaseOutcome(threadId, 'merge', identity.runId, { ok: true }, identity);
    const current = f.store.reloadTask(threadId)!;
    assert.equal(current.status, 'merging');
    assert.equal(current.execution?.run?.id, identity.runId);
  } finally { await f.cleanup(); }
});

test('repository evidence CAS preserves target evidence before controller release and across restart', async (t) => {
  const f = await setupFixture();
  let releaseTarget!: () => void;
  let restart: import('../bridge/execution-controller').ExecutionController | undefined;
  try {
    f.enableSplitMergeProtocol();
    const threadId = 'thread_repo_first_cas_crash';
    const repo = path.join(f.dir, 'repo'); initRepo(repo);
    const worktree = createTaskWorktree(resolveGitRepository(repo, f.dir), threadId, f.dir);
    const commit = git(repo, 'rev-parse', 'HEAD'); worktree.approvedCommit = commit;
    const task = createThread(threadId, 'merge'); task.queuePhase = 'merge'; task.worktree = worktree; task.workspace = testWorkspace(worktree.path);
    f.addRunnableThread(task);
    const txDir = path.join(f.dir, 'merge-transactions'); fs.mkdirSync(txDir, { recursive: true });
    fs.writeFileSync(path.join(txDir, `${threadId}.json`), JSON.stringify({ threadId, sourceCommit: commit,
      candidateCommit: commit, targetOldCommit: commit, phase: 'ledger_written', targetRef: worktree.deliveryTarget!.ref,
      repositoryPath: repo, executionIdentity: { runId: 'prior', operationId: task.execution!.operationId,
        generation: task.execution!.generation, round: task.execution!.round } }));
    let entered!: () => void;
    const targetEntered = new Promise<void>(resolve => { entered = resolve; });
    const targetGate = new Promise<void>(resolve => { releaseTarget = resolve; });
    t.mock.method(MeshFileLock.prototype, 'acquire', async () => () => {});
    t.mock.method(MeshFileLock.prototype, 'getActiveHelperEvidence', function (this: MeshFileLock) {
      const repository = this.lockPath.includes(`${path.sep}repository${path.sep}`);
      return { pid: process.pid, birthId: getProcessBirthId(process.pid), channelPath: this.lockPath + '.channel', lockPath: this.lockPath,
        lockDomain: repository ? { kind: 'repository' as const, commonDir: worktree.commonDir! }
          : { kind: 'target' as const, commonDir: worktree.commonDir!, ref: worktree.deliveryTarget!.ref } };
    });
    t.mock.method(MeshFileLock.prototype, 'releaseAndConfirm', async function (this: MeshFileLock) {
      if (this.lockPath.includes(`${path.sep}repository${path.sep}`)) return false;
      entered(); await targetGate; return true;
    });
    const coordinator = (f.controller as any).mergeCoordinator;
    coordinator.loggedGit = async (_id: string, cwd: string, args: string[]) => git(cwd, ...args);
    const started = await f.controller.startExecution(threadId, 'merge'); assert.equal(started.started, true);
    await Promise.race([targetEntered, new Promise<never>((_, reject) => { const timer = setTimeout(() => reject(new Error('target release not entered')), 10000); timer.unref(); })]);
    let saved = f.store.reloadTask(threadId)!;
    assert.equal(saved.execution?.run?.mergeLockHelper?.lockDomain?.kind, 'target');
    assert.equal(saved.execution?.run?.repositoryLockHelper?.lockDomain?.kind, 'repository');
    assert.equal(saved.execution?.run?.settlementPending, true);
    await f.store.transitionExecution(threadId, saved.execution!.revision, item => {
      const run = item.execution!.run!;
      run.owner = { pid: 100, birthId: '100' }; run.spawnIntentAt = new Date().toISOString(); run.registeredAt = new Date().toISOString();
      run.child = { pid: 103, birthId: '103' }; run.subtrees = [{ root: { pid: 103, birthId: '103' }, descendants: [] }];
    });
    const { ExecutionController } = await import('../bridge/execution-controller');
    restart = new ExecutionController(f.store, f.runner as any, f.callbackManager, undefined, undefined, { storageDir: f.dir, standingScanIntervalMs: 0 });
    (restart as any).inspectRunProcesses = () => ({ ownerStatus: 'exited', childStatus: 'exited', subtreeStatus: 'exited' });
    const checked: string[] = [];
    t.mock.method(MeshFileLock.prototype, 'confirmHelperExit', (helper: any) => {
      checked.push(helper.lockDomain?.kind); return helper.lockDomain?.kind === 'repository';
    });
    const result = await restart.startExecution(threadId, 'merge');
    assert.equal(result.reason, 'merge_lock_unconfirmed');
    assert.ok(checked.includes('target'));
    saved = f.store.reloadTask(threadId)!;
    assert.equal(saved.execution?.run?.id, started.run!.id);
    assert.equal(saved.execution?.run?.repositoryLockHelper?.lockDomain?.kind, 'repository');
  } finally { releaseTarget?.(); restart?.dispose(); await f.cleanup(); }
});

test('non-owner resume confirms both lock domains before enqueue without starting a process', async (t) => {
  const f = await setupFixture();
  let control: import('../bridge/execution-controller').ExecutionController | undefined;
  try {
    f.enableSplitMergeProtocol();
    const threadId = 'thread_non_owner_resume_merge';
    const repo = path.join(f.dir, 'repo'); initRepo(repo);
    const worktree = createTaskWorktree(resolveGitRepository(repo, f.dir), threadId, f.dir);
    worktree.approvedCommit = git(repo, 'rev-parse', 'HEAD');
    const task = createThread(threadId, 'merge'); task.status = 'paused'; task.worktree = worktree; task.workspace = testWorkspace(worktree.path);
    const helper = (kind: 'target' | 'repository'): any => ({ pid: kind === 'target' ? 101 : 102, birthId: '100',
      lockPath: `${kind}-lock`, channelPath: `${kind}-lock.channel`, lockDomain: kind === 'target'
        ? { kind, commonDir: worktree.commonDir, ref: worktree.deliveryTarget!.ref } : { kind, commonDir: worktree.commonDir },
      reason: kind, observedAt: new Date().toISOString() });
    task.execution!.run = { id: 'paused-run', state: 'stopping', unconfirmed: true, settlementPending: true,
      step: 'repository_lock_release_unconfirmed', role: 'reviewer', owner: { pid: 100, birthId: '100' },
      spawnIntentAt: new Date().toISOString(), registeredAt: new Date().toISOString(), child: { pid: 103, birthId: '103' },
      subtrees: [{ root: { pid: 103, birthId: '103' }, descendants: [] }], mergeLockHelper: helper('target'),
      repositoryLockHelper: helper('repository'), startedAt: new Date().toISOString() };
    f.addRunnableThread(task);
    const { ExecutionController } = await import('../bridge/execution-controller');
    control = new ExecutionController(f.store, f.runner as any, f.callbackManager, undefined, undefined,
      { storageDir: f.dir, ownsRuns: false, standingScanIntervalMs: 0 });
    (control as any).inspectRunProcesses = () => ({ ownerStatus: 'exited', childStatus: 'exited', subtreeStatus: 'exited' });
    let repoExited = false, calls = 0, launches = 0;
    t.mock.method(MeshFileLock.prototype, 'confirmHelperExit', (evidence: any) => { calls++; return evidence.lockDomain.kind === 'target' || repoExited; });
    (control as any).startExecution = async () => { launches++; throw new Error('non-owner cannot launch'); };
    await assert.rejects(() => control!.resumeOperation(threadId), /exit is unconfirmed/);
    assert.ok(calls >= 2); assert.equal(f.store.reloadTask(threadId)?.execution?.run?.id, 'paused-run');
    repoExited = true;
    const resumed = await control.resumeOperation(threadId);
    assert.equal(resumed.status, 'queued'); assert.equal(resumed.execution?.run, undefined);
    assert.equal(resumed.worktree?.path, worktree.path); assert.equal(launches, 0);
  } finally { control?.dispose(); await f.cleanup(); }
});
