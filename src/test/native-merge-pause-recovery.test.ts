import { test, describe } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as path from 'node:path';
import { ReworkController } from '../bridge/rework-controller';
import { TaskControlService } from '../bridge/task-control';
import { MergeCoordinator } from '../bridge/merge-coordinator';
import { commitTaskChanges, createTaskWorktree, resolveGitRepository } from '../bridge/git-worktree';
import { git, initRepo, initMultiStashRepo, thread as createGitThread } from './git-worktree-fixture';
import { createThread, setupFixture } from './unified-execution-fixture';
import { meshTargetMergeLockPath } from '../bridge/mesh-file-lock';
import { getProcessBirthId, probeProcessIdentity } from '../bridge/platform';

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
  if (!task || !predicate(task)) assert.fail(`Task ${threadId} did not reach the expected state; latest=${JSON.stringify(task)}${diagnostics ? `; progress=${JSON.stringify(diagnostics())}` : ''}`);
  return task;
}

describe('Native merge pause recovery', () => {
  test('native validation timeout closes the shell and its pipe-holding descendants before reporting failure',
    { skip: process.platform !== 'win32', timeout: 65_000 }, async () => {
      const fixture = await setupFixture();
      fixture.enableSplitMergeProtocol();
      const threadId = 'thread_native_validation_timeout';
      const rework = new ReworkController(fixture.store, fixture.callbackManager);
      try {
        const repository = path.join(fixture.dir, 'repo');
        initRepo(repository);
        const ready = path.join(fixture.dir, 'validation-processes.json');
        fs.writeFileSync(path.join(repository, 'package.json'), JSON.stringify({
          scripts: { compile: 'node -e "process.exit(0)"', test: 'node hold-validation.cjs' },
        }));
        fs.writeFileSync(path.join(repository, 'hold-validation.cjs'), [
          'const { spawn } = require("node:child_process");',
          'const child = spawn(process.execPath, ["-e","setInterval(()=>{},1000)"], { stdio: "inherit" });',
          'const observation = { pids: [process.pid, child.pid], workerMarker: process.env.MESH_NATIVE_MERGE_WORKER ?? null };',
          'require("node:fs").writeFileSync(' + JSON.stringify(ready) + ', JSON.stringify(observation));',
          'setInterval(()=>{},1000);',
        ].join('\n'));
        git(repository, 'add', 'package.json', 'hold-validation.cjs');
        git(repository, 'commit', '-m', 'add validation fixtures');
        const target = resolveGitRepository(repository, fixture.dir);
        const before = git(repository, 'rev-parse', target.targetRef);
        const worktree = createTaskWorktree(target, threadId, fixture.dir);
        fs.writeFileSync(path.join(worktree.path, 'approved.txt'), 'approved candidate\n');
        worktree.headCommit = commitTaskChanges(worktree, 'approved task change');
        const thread = createGitThread(threadId, worktree);
        thread.execution = createThread(threadId, 'merge').execution;
        thread.status = 'queued';
        thread.queuePhase = 'merge';
        thread.artifactDir = path.join(fixture.dir, 'task-artifacts', threadId);
        fixture.store.upsertTask(thread);

        const hookFile = path.join(fixture.dir, 'native-merge-worker-hooks.json');
        fs.writeFileSync(hookFile, JSON.stringify({ validationTestTimeoutMs: 5_000 }));
        (fixture.controller as any).mergeCoordinator.__nativeWorkerTestHooksFile = hookFile;
        assert.equal((await rework.mergeApproved(threadId)).status, 'blocked');
        await waitForTask(fixture, threadId, () => fs.existsSync(ready), 30_000);
        const { pids, workerMarker }: { pids: number[]; workerMarker: string | null } =
          JSON.parse(fs.readFileSync(ready, 'utf8'));
        assert.equal(workerMarker, null);
        assert.equal(pids.length, 2);
        const processes = pids.map(pid => {
          const birthId = getProcessBirthId(pid);
          assert.ok(birthId, 'capture the live validation process before it times out');
          return { pid, birthId };
        });
        const failed = await waitForTask(fixture, threadId,
          task => task.worktree?.integration?.phase === 'validation_failed', 30_000);
        assert.match(failed.worktree?.integration?.error || '', /npm test timed out/);
        for (const { pid, birthId } of processes) assert.equal(probeProcessIdentity(pid, birthId), 'exited');
        assert.equal(git(repository, 'rev-parse', target.targetRef), before);
      } finally {
        const current = fixture.store.reloadTask(threadId);
        if (current?.status === 'merging') await fixture.controller.pauseExecution(threadId, 'validation timeout fixture cleanup');
        rework.dispose();
        await fixture.cleanup();
      }
    });

  test('V2 stash metadata barrier preserves pause intent and resumes the same worktree', { skip: process.platform !== 'win32' }, async () => {
      const fixture = await setupFixture();
      fixture.enableSplitMergeProtocol();
      const threadId = 'thread_v2_stash_barrier_pause';
      let rework: ReworkController | undefined;
      try {
        const repository = path.join(fixture.dir, 'repo');
        const { old: originalStash } = initMultiStashRepo(repository);
        const target = resolveGitRepository(repository, fixture.dir);
        const worktree = createTaskWorktree(target, threadId, fixture.dir);
        fs.writeFileSync(path.join(worktree.path, 'shared.txt'), 'A task change\nmiddle\nbeta\n');
        worktree.headCommit = commitTaskChanges(worktree, 'approved task change');
        fs.writeFileSync(path.join(repository, 'staged.txt'), 'staged\n');
        git(repository, 'add', 'staged.txt');
        fs.appendFileSync(path.join(repository, 'staged.txt'), 'unstaged\n');
        fs.writeFileSync(path.join(repository, 'mine.txt'), 'preserve caller edit\n');
        const preMergeTarget = git(repository, 'rev-parse', target.targetRef);
        const thread = createGitThread(threadId, worktree);
        thread.execution = createThread(threadId, 'merge').execution;
        thread.status = 'queued'; thread.queuePhase = 'merge';
        thread.artifactDir = path.join(fixture.dir, 'task-artifacts', threadId);
        fixture.store.upsertTask(thread);

        const coordinator: MergeCoordinator = (fixture.controller as any).mergeCoordinator;
        const hookFile = path.join(fixture.dir, 'native-merge-worker-hooks.json');
        const barrier = path.join(fixture.dir, 'stash-metadata-barrier');
        const gate = path.join(fixture.dir, 'release-stash-metadata-barrier');
        fs.writeFileSync(hookFile, JSON.stringify({ pauseAtStashMetadataWrite: true, stallMarkerFile: barrier,
          releaseStashMetadataWrite: gate, targetRefUpdates: 0 }));
        (coordinator as any).__nativeWorkerTestHooksFile = hookFile;
        rework = new ReworkController(fixture.store, fixture.callbackManager);
        assert.equal((await rework.mergeApproved(threadId)).status, 'blocked');
        await waitForTask(fixture, threadId, () => fs.existsSync(barrier), 150_000,
          () => { try { return JSON.parse(fs.readFileSync(hookFile, 'utf8')); } catch { return {}; } });

        const targetLockPath = meshTargetMergeLockPath(fixture.dir, worktree.commonDir!, worktree.deliveryTarget!.ref);
        const nativeState = JSON.parse(fs.readFileSync(`${targetLockPath}.native-host.json`, 'utf8'));
        const receipt = JSON.parse(fs.readFileSync(nativeState.receiptPath, 'utf8'));
        const workerLine = receipt.launchers?.map((item: any) => {
          try { return { item, binding: fs.readFileSync(`${item.prefix}.child-bound`, 'utf8').trim().split(':') }; } catch { return undefined; }
        }).find((item: any) => item?.binding[2] === receipt.jobName && Number.isSafeInteger(Number(item.binding[0])));
        assert.ok(workerLine, 'the metadata barrier is reached by the real worker bound to the native Job');
        const oldRun = receipt.run.runId;
        const control = new TaskControlService(fixture.store, undefined, undefined, fixture.dir, () => ({ entries: [], removedCount: 0 }), fixture.mergeLock);
        await control.pauseTask(threadId, 'pause at native stash metadata barrier');
          await fixture.controller.waitForActiveExecutions(60_000);
          const paused = fixture.store.reloadTask(threadId)!;
          assert.equal(paused.status, 'paused', 'the exception path cannot overwrite a durable pause intent');
          assert.equal(paused.execution?.run, undefined, 'pause settles only after the native Job exit proof');
          assert.equal(paused.worktree?.path, worktree.path);
          assert.equal(paused.worktree?.integration?.stashRecoveryPending, true);
          const transaction = JSON.parse(fs.readFileSync(path.join(fixture.dir, 'merge-transactions', `${threadId}.json`), 'utf8'));
          assert.equal(transaction.phase, 'stash_reflog_published', 'the Job barrier follows reflog publication and precedes the stash ref write');
          assert.equal(transaction.stashCleanupPending, true, 'recovery intent precedes the protected metadata write');
          assert.equal(transaction.executionIdentity.runId, oldRun);
          assert.notEqual(transaction.candidateCommit, preMergeTarget);
          assert.equal(git(repository, 'rev-parse', target.targetRef), transaction.candidateCommit,
            'pause preserves the already-landed candidate ref');
          const settledReceipt = JSON.parse(fs.readFileSync(nativeState.receiptPath, 'utf8'));
          assert.equal(settledReceipt.state, 'released');
          assert.equal(settledReceipt.releaseProof?.subtreeExitConfirmed, true);
          assert.equal(settledReceipt.releaseProof?.activeProcesses, 0);
          const targetRefUpdates = JSON.parse(fs.readFileSync(hookFile, 'utf8')).targetRefUpdates;
          assert.equal(targetRefUpdates, 1);
          fs.writeFileSync(hookFile, JSON.stringify({ targetRefUpdates }));
          await fixture.controller.resumeOperation(threadId);
          const resumed = await waitForTask(fixture, threadId, task =>
            task.status === 'completed' && task.worktree?.integration?.stashRecoveryPending === false && !task.execution?.run,
            150_000, () => { try { return JSON.parse(fs.readFileSync(hookFile, 'utf8')); } catch { return {}; } });
          assert.equal(resumed.worktree?.path, worktree.path, 'resume recovers the original isolated worktree');
          assert.equal(git(repository, 'rev-parse', target.targetRef), transaction.candidateCommit, 'resume does not apply the target ref twice');
          assert.equal(JSON.parse(fs.readFileSync(hookFile, 'utf8')).targetRefUpdates, 1,
            'recovery completes the existing transaction without another target update');
          assert.deepEqual(git(repository, 'stash', 'list', '--format=%H'), originalStash);
          assert.equal(fs.readFileSync(path.join(repository, 'mine.txt'), 'utf8'), 'preserve caller edit\n');
          assert.equal(fs.readFileSync(path.join(repository, 'staged.txt'), 'utf8'), 'staged\nunstaged\n');
      } finally {
        fs.writeFileSync(path.join(fixture.dir, 'release-stash-metadata-barrier'), 'fixture cleanup');
        rework?.dispose();
        await fixture.cleanup();
      }
  });


});
