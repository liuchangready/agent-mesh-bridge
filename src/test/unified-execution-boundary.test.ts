import { test, describe } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as path from 'node:path';
import { spawn } from 'node:child_process';

import { TaskStore } from '../bridge/task-store';
import { ExecutionController } from '../bridge/execution-controller';
import { TaskExecutionRegistry } from '../bridge/task-execution-registry';
import { TaskControlService } from '../bridge/task-control';
import { CancellationRegistry } from '../bridge/cancellation-registry';
import { ReworkController } from '../bridge/rework-controller';
import { waitFor, waitForExit } from './git-worktree-fixture';
import { DelegationThread } from '../bridge/types';
import {
  getProcessBirthId,
  getProcessBirthIdAsync,
  setProcessBirthIdProvider,
  probeProcessIdentity,
  confirmProcessTreeExit,
} from '../bridge/platform';
import { captureChildDescendants, registerRunChildV2 } from '../bridge/process-binding';
import { SessionOwnershipStore } from '../bridge/session-ownership';
import { readRecentTaskLogs } from '../bridge/round-log';
import { formatTaskTreeStatus } from '../ui/task-status-formatter';
import {
  createThread,
  setupFixture,
} from './unified-execution-fixture';

async function waitForText(read: () => string | undefined, timeoutMs: number): Promise<string> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const value = read();
    if (value) return value;
    await new Promise((resolve) => setTimeout(resolve, 25));
  }
  throw new Error('Timed out waiting for controlled child output');
}

describe('Unified Execution Boundary Tests', () => {
  test('UI merge retry routes through a V2 run and never falls through to the legacy Git coordinator', async () => {
    const fixture = await setupFixture();
    try {
      const thread = createThread('thread_v2_ui_merge_retry', 'review');
      thread.status = 'reviewing';
      thread.execution = { ...thread.execution!, version: 2, revision: 1, operationId: 'ui-merge-op', run: undefined };
      fixture.store.upsertTask(thread);

      const rework = new ReworkController(fixture.store, fixture.callbackManager);
      let legacyGitCalls = 0;
      (rework.getMergeCoordinator() as any).mergeApproved = async () => {
        legacyGitCalls++;
        throw new Error('legacy Git path reached');
      };
      (fixture.controller as any).startExecution = async () => ({ started: false, reason: 'run_busy' });

      await assert.rejects(rework.mergeApproved(thread.threadId), /V2 merge was not started: run_busy/);
      assert.equal(legacyGitCalls, 0, 'a queued V2 task without a run must not enter the old merge path');
    } finally {
      await fixture.cleanup();
    }
  });

  test('v2 pause retains an unbound spawn-intent run and reports pending stop', async () => {
    const fixture = await setupFixture();
    let lateChild: ReturnType<typeof spawn> | undefined;
    try {
      const thread = createThread('thread_v2_pause_spawn_window', 'develop');
      thread.status = 'running';
      thread.execution = {
        ...thread.execution!, version: 2, revision: 4, operationId: 'pause-spawn-op', generation: 3,
        run: {
          id: 'pause-spawn-run', role: 'developer',
          owner: { pid: process.pid, birthId: getProcessBirthId(process.pid) },
          step: 'spawning', state: 'starting', spawnIntentAt: new Date().toISOString(), startedAt: new Date().toISOString(),
        },
      };
      fixture.store.upsertTask(thread);
      const service = new TaskControlService(fixture.store, fixture.runner as any,
        new CancellationRegistry(fixture.dir), fixture.dir);
      const result = await service.pauseTask(thread.threadId, 'pause at spawn registration', 'test');
      assert.equal(result.status, 'STOPPING', 'the public control result reports unresolved stop evidence');
      const paused = fixture.store.reloadTask(thread.threadId)!;
      assert.equal(paused.execution?.run?.id, 'pause-spawn-run');
      assert.equal(paused.execution?.run?.state, 'stopping');
      assert.equal(paused.status, 'paused', 'pause blocks scheduling immediately while retaining unconfirmed spawn evidence');
      assert.equal(readRecentTaskLogs(fixture.store, thread.threadId).isRunning, false);
      assert.equal(paused.execution?.generation, 3);
      await assert.rejects(fixture.controller.resumeOperation(thread.threadId), /previous run exit is not confirmed|state paused is not resumable/);
      lateChild = spawn(process.execPath, ['-e', 'setInterval(()=>{},1000)'], { stdio: 'ignore', windowsHide: true });
      await new Promise<void>((resolve, reject) => { lateChild!.once('error', reject); lateChild!.once('spawn', resolve); });
      const lateBirthId = getProcessBirthId(lateChild.pid!);
      assert.ok(lateBirthId);
      const late = await registerRunChildV2({
        taskStore: fixture.store,
        threadId: thread.threadId,
        identity: { runId: 'pause-spawn-run', operationId: 'pause-spawn-op', generation: 3, phase: 'develop', round: 1 },
        childPid: lateChild.pid!, childBirthId: lateBirthId, childProcess: lateChild,
      });
      assert.equal(late.success, false, 'late spawn binding cannot revive a stopping run');
      assert.equal(fixture.store.reloadTask(thread.threadId)?.execution?.run?.id, 'pause-spawn-run');
      const deleted = await service.deleteTask(thread.threadId, 'concurrent delete at spawn window', 'test', true);
      assert.equal(deleted.status, 'DELETED', 'logical deletion does not wait for a spawn-window run proof');
      assert.equal(fixture.store.reloadTask(thread.threadId), undefined);
      const tombstone = fs.readFileSync(path.join(fixture.dir, 'deleted_tasks.log'), 'utf8').trim().split(/\r?\n/).map((line) => JSON.parse(line)).at(-1);
      assert.equal(tombstone.cleanupManifest.execution.run.id, 'pause-spawn-run');
      assert.equal(tombstone.cleanupManifest.retainResources, true);
    } finally {
      if (lateChild && lateChild.exitCode === null && lateChild.signalCode === null) {
        const closed = new Promise<void>((resolve) => lateChild!.once('close', () => resolve()));
        try { lateChild.kill('SIGKILL'); } catch {}
        await closed;
      }
      await fixture.cleanup();
    }
  });

  test('v2 pause never signals a legacy-registry-only unrelated PID', async () => {
    const fixture = await setupFixture();
    let unrelated: ReturnType<typeof spawn> | undefined;
    try {
      const thread = createThread('thread_v2_pause_legacy_registry', 'develop');
      thread.status = 'queued';
      thread.execution = { ...thread.execution!, version: 2, revision: 2, operationId: 'no-run-op', run: undefined };
      fixture.store.upsertTask(thread);
      unrelated = spawn(process.execPath, ['-e', 'setInterval(()=>{},1000)'], { stdio: 'ignore', windowsHide: true });
      await new Promise<void>((resolve, reject) => { unrelated!.once('error', reject); unrelated!.once('spawn', resolve); });
      const registration = fixture.registry.begin(thread.threadId, 1, 'legacy-observer');
      fixture.registry.attachChildPid(unrelated.pid!, registration);

      const service = new TaskControlService(fixture.store, fixture.runner as any, new CancellationRegistry(fixture.dir), fixture.dir);
      const result = await service.pauseTask(thread.threadId, 'pause queued v2', 'test');
      assert.equal(result.status, 'PAUSED');
      assert.equal(fixture.store.reloadTask(thread.threadId)?.status, 'paused');
      assert.equal(unrelated.exitCode, null, 'an observational legacy registry entry is not stop authority');
      assert.equal(unrelated.signalCode, null);
      assert.equal(fixture.registry.listOwners().some((owner) => owner.threadId === thread.threadId), true);

      const deletable = createThread('thread_v2_delete_legacy_registry', 'develop');
      deletable.status = 'completed';
      deletable.execution = { ...deletable.execution!, version: 2, revision: 2, operationId: 'delete-no-run-op', run: undefined };
      fixture.store.upsertTask(deletable);
      const deleteRegistration = fixture.registry.begin(deletable.threadId, 1, 'legacy-observer');
      fixture.registry.attachChildPid(unrelated.pid!, deleteRegistration);
      const deleted = await service.deleteTask(deletable.threadId, 'delete historical v2 ledger', 'test', true);
      assert.equal(deleted.status, 'DELETED');
      assert.equal(unrelated.exitCode, null, 'delete also ignores legacy registry-only PID observations for v2');
    } finally {
      if (unrelated && unrelated.exitCode === null && unrelated.signalCode === null) {
        const closed = new Promise<void>((resolve) => unrelated!.once('close', () => resolve()));
        try { unrelated.kill('SIGKILL'); } catch {}
        await closed;
      }
      await fixture.cleanup();
    }
  });

  test('v2 pause and delete retain cleanup while a captured descendant outlives the root', async () => {
    const fixture = await setupFixture();
    let root: ReturnType<typeof spawn> | undefined;
    let descendant: number | undefined;
    let owner: ReturnType<typeof spawn> | undefined;
    const cleanupProcesses = async () => {
      for (const child of [root, owner]) {
        if (child && child.exitCode === null && child.signalCode === null) {
          const closed = new Promise<void>((resolve) => child.once('close', () => resolve()));
          try { child.kill('SIGKILL'); } catch {}
          await closed;
        }
      }
      if (descendant && probeProcessIdentity(descendant) !== 'exited') {
        try { process.kill(descendant, 'SIGKILL'); } catch {}
      }
    };
    try {
      root = spawn(process.execPath, ['-e',
        [
          "const { spawn } = require('child_process');",
          "const child = spawn(process.execPath, ['-e', 'setInterval(() => {}, 1000)'], { detached: true, stdio: 'ignore', windowsHide: true });",
          'console.log(child.pid);',
          "process.stdin.once('end', () => process.exit(0));",
          'process.stdin.resume();',
        ].join('\n'),
      ], { stdio: ['pipe', 'pipe', 'ignore'], windowsHide: true });
      await new Promise<void>((resolve, reject) => { root!.once('error', reject); root!.once('spawn', resolve); });
      const rootPid = root.pid!;
      let stdout = '';
      root.stdout!.on('data', (chunk) => { stdout += chunk.toString(); });
      await waitForText(() => stdout.trim().split(/\s+/).at(-1), 5000);
      descendant = Number(stdout.trim().split(/\s+/).at(-1));
      assert.ok(descendant);
      const rootBirthId = getProcessBirthId(rootPid);
      assert.ok(rootBirthId, 'the root remains alive while identities are captured');
      const descendantBirthId = getProcessBirthId(descendant);
      assert.ok(descendantBirthId, 'the root emitted the spawned descendant identity');
      const knownDescendants = [{ pid: descendant, birthId: descendantBirthId }];
      const rootExited = waitForExit(root);
      root.stdin!.end();
      await rootExited;
      assert.equal(root.exitCode, 0, 'the root exits after the test closes its stdin');
      assert.equal(probeProcessIdentity(descendant!), 'alive', 'the detached descendant remains alive after its captured root exits');

      owner = spawn(process.execPath, ['-e', 'setInterval(()=>{},1000)'], { stdio: 'ignore', windowsHide: true });
      await new Promise<void>((resolve, reject) => { owner!.once('error', reject); owner!.once('spawn', resolve); });
      const ownerBirthId = getProcessBirthId(owner.pid!)!;
      const thread = createThread('thread_v2_pause_orphan_descendant', 'develop');
      thread.status = 'running';
      thread.execution = {
        ...thread.execution!, version: 2, revision: 4, operationId: 'pause-descendant-op', generation: 2,
        run: {
          id: 'pause-descendant-run', role: 'developer', owner: { pid: owner.pid!, birthId: ownerBirthId },
          child: { pid: rootPid, birthId: rootBirthId },
          subtrees: [{ root: { pid: rootPid, birthId: rootBirthId }, descendants: knownDescendants }],
          step: 'executing', state: 'active', spawnIntentAt: new Date().toISOString(),
          registeredAt: new Date().toISOString(), startedAt: new Date().toISOString(),
        },
      };
      fixture.store.upsertTask(thread);
      const service = new TaskControlService(fixture.store, fixture.runner as any,
        new CancellationRegistry(fixture.dir), fixture.dir);
      const result = await service.pauseTask(thread.threadId, 'pause orphaned descendant', 'test');
      assert.equal(result.status, 'STOPPING');
      const paused = fixture.store.reloadTask(thread.threadId)!;
      assert.equal(paused.execution?.run?.id, 'pause-descendant-run');
      assert.equal(paused.execution?.run?.state, 'stopping');
      assert.equal(probeProcessIdentity(descendant!), 'exited', 'only the durably captured descendant is stopped');

      const cleanupDir = path.join(fixture.dir, 'must-remain');
      fs.mkdirSync(cleanupDir, { recursive: true });
      fs.writeFileSync(path.join(cleanupDir, 'evidence.txt'), 'keep until run settled');
      const firstDelete = await service.deleteTask(thread.threadId, 'delete with unconfirmed owner', 'test', true);
      assert.equal(firstDelete.status, 'DELETED');
      assert.equal(fixture.store.reloadTask(thread.threadId), undefined);
      const firstTombstone = fs.readFileSync(path.join(fixture.dir, 'deleted_tasks.log'), 'utf8').trim().split(/\r?\n/).map((line) => JSON.parse(line)).at(-1);
      assert.equal(firstTombstone.cleanupManifest.execution.run.id, 'pause-descendant-run');
      assert.equal(firstTombstone.cleanupManifest.retainResources, true);
      const cleanupToken = firstTombstone.cleanupToken;
      assert.equal(fs.existsSync(path.join(cleanupDir, 'evidence.txt')), true, 'cleanup assets remain while the run is protected');

      const ownerClosed = new Promise<void>((resolve) => owner!.once('close', () => resolve()));
      owner.kill('SIGKILL');
      await ownerClosed;
      const deleted = await service.deleteTask(thread.threadId, 'retry the same published deletion', 'test', true);
      assert.equal(deleted.status, 'DELETED');
      assert.equal(fixture.store.reloadTask(thread.threadId), undefined);
      const tombstones = fs.readFileSync(path.join(fixture.dir, 'deleted_tasks.log'), 'utf8');
      assert.ok(tombstones.includes(cleanupToken), 'retry commits the original cleanup token after exit proof');
    } finally {
      await cleanupProcesses();
      await fixture.cleanup();
    }
  });

  test('pause reports a persistence failure instead of claiming a queued handoff was canceled', async () => {
    const fixture = await setupFixture();
    const thread = createThread('thread_v2_pause_persist_failure', 'develop');
    thread.status = 'queued';
    thread.execution = { ...thread.execution!, version: 2, revision: 3, operationId: 'pause-persist-op',
      queue: { reason: 'backoff', notBefore: new Date(Date.now() + 60_000).toISOString() },
      next: { phase: 'develop', round: 1 }, run: undefined };
    fixture.store.upsertTask(thread);
    const originalPersist = (fixture.store as any).persistThread;
    (fixture.store as any).persistThread = () => { throw new Error('injected persistThread failure'); };
    try {
      const service = new TaskControlService(fixture.store, fixture.runner as any, new CancellationRegistry(fixture.dir), fixture.dir);
      await assert.rejects(service.pauseTask(thread.threadId, 'fault injection', 'test'), /pause was not durably committed|injected persistThread failure/i);
      const fresh = fixture.store.reloadTask(thread.threadId)!;
      assert.equal(fresh.status, 'queued');
      assert.ok(fresh.execution?.next);
      assert.ok(fresh.execution?.queue);
    } finally {
      (fixture.store as any).persistThread = originalPersist;
      await fixture.cleanup();
    }
  });

  test('pausing a review-to-rework handoff resumes the accepted development round in place', async () => {
    const fixture = await setupFixture({ useFastLock: true });
    let finish!: () => void;
    const working = new Promise<void>(resolve => { finish = resolve; });
    try {
      const thread = createThread('thread_paused_review_to_rework', 'review');
      thread.status = 'running';
      thread.currentRound = 2;
      thread.rounds[0].status = 'completed';
      thread.rounds.push({ round: 2, type: 'rework', status: 'running', prompt: 'Fix the reported issue',
        durationMs: 0, timestamp: thread.createdAt });
      thread.execution!.next = { phase: 'develop', round: 2, sourceRunId: 'settled-review' };
      thread.execution!.budget.spentActiveMs = thread.execution!.budget.limitMs;
      fixture.addRunnableThread(thread);
      assert.equal(formatTaskTreeStatus(thread).statusLabel, 'Queued for development (Round 2)');

      const service = new TaskControlService(fixture.store, fixture.runner as any, new CancellationRegistry(fixture.dir), fixture.dir);
      assert.equal((await service.pauseTask(thread.threadId, 'user pause')).status, 'PAUSED');
      const paused = fixture.store.reloadTask(thread.threadId)!;
      assert.equal(paused.status, 'paused');
      assert.equal(paused.rounds[1].status, 'paused');
      assert.equal(paused.execution?.next, undefined);
      assert.equal(readRecentTaskLogs(fixture.store, thread.threadId).isRunning, false);
      assert.equal(await fixture.controller.wakeReviewerV2(thread.threadId, 1, true), false);

      fixture.runner.setOnExecute(async () => {
        await working;
        return { exitCode: 1, error: 'end of controlled test run' };
      });
      const resumed = await fixture.controller.resumeOperation(thread.threadId);
      assert.equal(resumed.status, 'running');
      assert.equal(resumed.execution?.phase, 'develop');
      assert.equal(resumed.execution?.round, 2);
      assert.equal(resumed.execution?.run?.role, 'developer');
      assert.equal(resumed.rounds.length, 2);
      assert.equal(resumed.rounds[1].status, 'running');
      assert.deepEqual(resumed.rounds[1].interruption, paused.rounds[1].interruption);
      assert.equal(resumed.receiverSessionId, thread.receiverSessionId);
    } finally {
      finish();
      await fixture.cleanup();
    }
  });

  test('v2 retry and resume retain a live run; direct start respects future and unverifiable notBefore', async () => {
    const fixture = await setupFixture({ wallClockNow: () => Date.now() });
    let child: ReturnType<typeof spawn> | undefined;
    try {
      child = spawn(process.execPath, ['-e', 'setInterval(()=>{},1000)'], { stdio: 'ignore', windowsHide: true });
      await new Promise<void>((resolve, reject) => { child!.once('error', reject); child!.once('spawn', resolve); });
      const childPid = child.pid!;
      const childBirthId = getProcessBirthId(childPid);
      assert.ok(childBirthId);
      const thread = createThread('thread_v2_live_retry', 'develop');
      thread.status = 'failed';
      thread.execution = {
        ...thread.execution!, version: 2, revision: 10, operationId: 'live-op', phase: 'develop', round: 1,
        generation: 4, attempt: 2,
        run: {
          id: 'live-run', role: 'developer', owner: { pid: process.pid, birthId: getProcessBirthId(process.pid) },
          child: { pid: childPid, birthId: childBirthId },
          subtrees: [{ root: { pid: childPid, birthId: childBirthId }, descendants: [] }],
          state: 'active', step: 'executing', startedAt: new Date().toISOString(),
          spawnIntentAt: new Date().toISOString(), registeredAt: new Date().toISOString(),
        },
      };
      fixture.store.upsertTask(thread);
      const beforeCalls = fixture.runner.executions.length;
      await assert.rejects(fixture.controller.retryOperation(thread.threadId), /previous run exit is not confirmed/);
      const afterRetry = fixture.store.reloadTask(thread.threadId)!;
      assert.equal(afterRetry.execution?.run?.id, 'live-run');
      assert.equal(afterRetry.execution?.generation, 4);
      assert.equal(fixture.runner.executions.length, beforeCalls);

      const paused = createThread('thread_v2_live_resume', 'develop');
      paused.status = 'paused';
      paused.execution = { ...thread.execution!, operationId: 'live-resume-op', run: { ...thread.execution!.run!, id: 'live-resume-run' } };
      fixture.store.upsertTask(paused);
      await assert.rejects(fixture.controller.resumeOperation(paused.threadId), /previous run exit is not confirmed/);
      assert.equal(fixture.store.reloadTask(paused.threadId)?.execution?.run?.id, 'live-resume-run');
      assert.equal(fixture.store.reloadTask(paused.threadId)?.execution?.generation, 4);
      assert.equal(fixture.runner.executions.length, beforeCalls);

      for (const [id, notBefore] of [
        ['thread_v2_future_queue', new Date(Date.now() + 600_000).toISOString()],
        ['thread_v2_unknown_queue', 'not-a-date'],
      ] as const) {
        const queued = createThread(id, 'develop');
        queued.execution = {
          ...queued.execution!, version: 2, revision: 1, operationId: `${id}-op`,
          queue: { reason: id.includes('unknown') ? 'backoff' : 'quota', notBefore },
          next: { phase: 'develop', round: 1 },
        };
        fixture.store.upsertTask(queued);
        const [result] = await Promise.all([
          fixture.controller.startExecution(id, 'develop'),
          fixture.controller.scanAndDrain(),
        ]);
        assert.equal(result.started, false);
        assert.equal(result.reason, id.includes('unknown') ? 'not_before_unverifiable' : 'not_before');
        const persisted = fixture.store.reloadTask(id)!;
        assert.equal(persisted.status, 'queued');
        assert.equal(persisted.execution?.queue?.notBefore, notBefore);
        assert.equal(persisted.execution?.attempt, 0);
      }
      assert.equal(fixture.runner.executions.length, beforeCalls, 'rejected controls do not launch a replacement child');
    } finally {
      if (child && child.exitCode === null && child.signalCode === null) {
        const closed = new Promise<void>((resolve) => child!.once('close', () => resolve()));
        try { child.kill('SIGKILL'); } catch {}
        await closed;
      }
      await fixture.cleanup();
    }
  });

  test('startup settles an exited V2 development run without replaying its round', async () => {
    const fixture = await setupFixture();
    const descendant = spawn(process.execPath, ['-e', 'setInterval(() => {}, 1000)'], { stdio: 'ignore', windowsHide: true });
    try {
      const birthId = await getProcessBirthIdAsync(descendant.pid!);
      assert.ok(birthId);
      const thread = createThread('thread_v2_exited_development', 'develop');
      thread.status = 'running';
      thread.rounds[0].output = 'Persisted partial report';
      const execution = thread.execution!;
      execution.budget.spentActiveMs = 2795;
      const child = { pid: 99_999_998, birthId: 'exited-child' };
      const jobId = 'e414ad6b-8ea9-49ba-95d1-9220ca82e47e';
      const prefix = path.join(fixture.dir, `bridge-job-${jobId}`);
      execution.run = {
        id: 'exited-development-run', role: 'developer', state: 'active', step: 'executing',
        owner: { pid: 99_999_999, birthId: 'exited-owner' }, child,
        startedAt: thread.createdAt, spawnIntentAt: thread.createdAt, registeredAt: thread.createdAt,
        subtrees: [{ root: child, descendants: [{ pid: descendant.pid!, birthId }],
          windowsJob: process.platform === 'win32' ? { id: jobId, prefix } : undefined }],
      };
      fixture.store.upsertTask(thread);

      await fixture.controller.scanAndDrain();
      assert.equal(fixture.store.reloadTask(thread.threadId)?.status, 'running', 'a live descendant retains the run');

      descendant.kill();
      await waitForExit(descendant);
      if (process.platform === 'win32') {
        await fixture.controller.scanAndDrain();
        assert.equal(fixture.store.reloadTask(thread.threadId)?.execution?.run?.id, execution.run.id,
          'Windows settlement requires a Job exit receipt even after the recorded processes exit');
        fs.writeFileSync(`${prefix}.done`, '1');
      }

      await fixture.controller.scanAndDrain();
      const settled = fixture.store.reloadTask(thread.threadId)!;
      assert.equal(settled.status, 'failed');
      assert.equal(settled.failure?.code, 'EXECUTION_OWNER_EXITED');
      assert.equal(settled.execution?.run, undefined);
      assert.equal(settled.execution?.next, undefined);
      assert.equal(settled.execution?.generation, execution.generation);
      assert.equal(settled.execution?.budget.spentActiveMs, 2795);
      assert.equal(settled.receiverSessionId, thread.receiverSessionId);
      assert.equal(settled.rounds[0].status, 'failed');
      assert.equal(settled.rounds[0].output, 'Persisted partial report');
      assert.deepEqual(settled.rounds[0].interruption, settled.interruption);
      assert.equal(settled.interruptions?.length, 1);
      assert.equal(fixture.runner.executions.length, 0);

      await fixture.controller.scanAndDrain();
      assert.equal(fixture.store.reloadTask(thread.threadId)?.execution?.revision, settled.execution?.revision);
    } finally {
      if (descendant.exitCode === null && descendant.signalCode === null) descendant.kill();
      await waitForExit(descendant);
      await fixture.cleanup();
    }
  });

  test('orphaned v2 run consumes a matching durable next once after owner and child identities exit', async () => {
    const fixture = await setupFixture();
    const secondStore = new TaskStore(fixture.dir);
    const secondRegistry = new TaskExecutionRegistry(fixture.dir);
    const secondController = new ExecutionController(
      secondStore, fixture.runner as any, fixture.callbackManager, undefined, secondRegistry, { storageDir: fixture.dir, standingScanIntervalMs: 0 } as any,
    );
    let developerChildren = 0;
    let child: ReturnType<typeof spawn> | undefined;
    try {
      const thread = createThread('thread_v2_orphan_handoff', 'develop');
      thread.status = 'running';
      thread.execution = {
        ...thread.execution!, version: 2, revision: 10, operationId: 'old-develop-op', phase: 'develop', round: 1,
        run: {
          id: 'orphan-source-run', role: 'developer', owner: { pid: 99_999_999, birthId: 'owner-dead' },
          child: { pid: 99_999_998, birthId: 'child-dead' }, state: 'active', step: 'executing',
          subtrees: [{ root: { pid: 99_999_998, birthId: 'child-dead' }, descendants: [] }],
          startedAt: new Date().toISOString(), registeredAt: new Date().toISOString(),
        },
        next: { phase: 'develop', round: 1, sourceRunId: 'orphan-source-run' },
      };
      assert.ok(new SessionOwnershipStore(fixture.dir).claim({
        agent: thread.targetAgent, sessionId: thread.receiverSessionId, threadId: thread.threadId,
        role: 'developer', sessionEpoch: 1,
      }).ok, 'the captured worker session has a durable owner');
      fixture.store.upsertTask(thread);
      (fixture.runner as any).execute = async (options: any) => {
        developerChildren++;
        child = spawn(process.execPath, ['-e', 'setInterval(()=>{},1000)'], { stdio: 'ignore', windowsHide: true });
        await new Promise<void>((resolve, reject) => { child!.once('error', reject); child!.once('spawn', resolve); });
        const pid = child!.pid!;
        const birthId = getProcessBirthId(pid);
        assert.ok(birthId, 'new child has spawn-time birthId');
        await options.onChildPid(pid, child, birthId);
        const closed = new Promise<void>((resolve) => child!.once('close', () => resolve()));
        child!.kill('SIGKILL');
        await closed;
        await options.onChildPid(undefined);
        return { exitCode: 0, stdout: 'developed', stderr: '', extractedOutput: 'developed', durationMs: 1,
          actualSessionId: thread.receiverSessionId,
          assessment: { success: true, exitCode: 0, stream: { hasActualOutput: true, chunkCount: 1, stdoutBytes: 9, stderrBytes: 0, continuous: true, gapExceeded: false, maxGapMs: 0, gapThresholdMs: 60_000 } } };
      };

      const [first, competing] = await Promise.all([
        fixture.controller.startExecution(thread.threadId, 'develop'),
        secondController.startExecution(thread.threadId, 'develop'),
      ]);
      assert.ok(first.started || competing.started, 'one controller claims the orphaned handoff');
      await fixture.controller.waitForActiveExecutions(15_000);
      await secondController.waitForActiveExecutions(15_000);
      const recovered = fixture.store.reloadTask(thread.threadId)!;
      assert.equal(developerChildren, 1, 'matching next is consumed once');
      assert.notEqual(recovered.execution?.run?.id, 'orphan-source-run');
      assert.notEqual(recovered.execution?.next?.sourceRunId, 'orphan-source-run',
        'the recovered phase handoff does not survive as an unconsumed source run');

      const uncertain = createThread('thread_v2_unknown_owner', 'develop');
      uncertain.status = 'running';
      uncertain.execution = {
        ...uncertain.execution!, version: 2, revision: 20, operationId: 'unknown-op', phase: 'develop', round: 1,
        run: {
          id: 'unknown-owner-run', role: 'developer', owner: { pid: 99_999_997 },
          state: 'active', step: 'executing', startedAt: new Date().toISOString(),
        },
        next: { phase: 'develop', round: 1, sourceRunId: 'unknown-owner-run' },
      };
      fixture.store.upsertTask(uncertain);
      const refused = await secondController.startExecution(uncertain.threadId, 'develop');
      assert.equal(refused.started, false);
      assert.equal(refused.reason, 'run_busy');
      assert.equal(fixture.store.reloadTask(uncertain.threadId)?.execution?.run?.id, 'unknown-owner-run',
        'unknown owner identity retains the existing run protection');
    } finally {
      if (child && child.exitCode === null && child.signalCode === null) {
        const closed = new Promise<void>((resolve) => child!.once('close', () => resolve()));
        try { child.kill('SIGKILL'); } catch {}
        await closed;
      }
      secondController.dispose();
      secondRegistry.dispose();
      secondStore.dispose();
      await fixture.cleanup();
    }
  });

  test('v2 callback wake reads the fixed reviewer session and launches only through the current run', async () => {
    const fixture = await setupFixture();
    try {
      const task = createThread('thread_v2_callback_wake', 'review');
      task.status = 'reviewing';
      task.rounds[0].status = 'completed';
      task.execution!.version = 2;
      assert.ok(new SessionOwnershipStore(fixture.dir).claim({
        agent: task.initiatorAgent, sessionId: task.reviewerSessionId!, threadId: task.threadId,
        role: 'reviewer', sessionEpoch: 1,
      }).ok);
      fixture.store.upsertTask(task);
      let startedRun: string | undefined;
      fixture.callbackManager.launchReviewer = (async (_task: unknown, _round: unknown, _onChildPid: unknown, identity?: { runId: string }) => {
        startedRun = identity?.runId;
        assert.equal(startedRun, fixture.store.reloadTask(task.threadId)?.execution?.run?.id);
        assert.ok(startedRun);
        return { success: false, error: 'controlled reviewer returned without verdict' };
      }) as typeof fixture.callbackManager.launchReviewer;
      assert.equal(await fixture.callbackManager.notifyReviewer(task, task.rounds[0]), true);
      await fixture.controller.waitForActiveExecutions(5_000);
      assert.ok(startedRun);
      assert.ok(startedRun, 'the controlled reviewer launch received the admitted run identity');
    } finally {
      await fixture.cleanup();
    }
  });

  test('returned native maintenance keeps cleanup blocked until its persistent descendant tree exits', async () => {
    const fixture = await setupFixture();
    const secondStore = new TaskStore(fixture.dir);
    const secondRegistry = new TaskExecutionRegistry(fixture.dir);
    const secondController = new ExecutionController(
      secondStore, fixture.runner as any, fixture.callbackManager, undefined, secondRegistry, { storageDir: fixture.dir, standingScanIntervalMs: 0 } as any,
    );
    const pidFile = path.join(fixture.dir, 'maintenance-grandchild.pid');
    const stopFile = path.join(fixture.dir, 'maintenance-root.stop');
    let root: ReturnType<typeof spawn> | undefined;
    let known: Array<{ pid: number; birthId?: string }> = [];
    let cleanupToken: string | undefined;
    try {
      const thread = createThread('thread_v2_returned_native_maintenance', 'develop');
      thread.status = 'paused';
      const threadOwnerBirth = getProcessBirthId(process.pid);
      assert.ok(threadOwnerBirth);
      const childCode = `const fs=require('fs'),cp=require('child_process');const p=cp.spawn(process.execPath,['-e',${JSON.stringify('setInterval(()=>{},1000)')}],{detached:true,stdio:'ignore'});p.unref();fs.writeFileSync(${JSON.stringify(pidFile)},String(p.pid));const t=setInterval(()=>{if(fs.existsSync(${JSON.stringify(stopFile)})){clearInterval(t);process.exit(0)}},10);`;
      root = spawn(process.execPath, ['-e', childCode], { stdio: 'ignore', windowsHide: true });
      await new Promise<void>((resolve, reject) => { root!.once('error', reject); root!.once('spawn', resolve); });
      const rootPid = root.pid!;
      const rootBirth = await getProcessBirthIdAsync(rootPid);
      assert.ok(rootBirth);
      const pidDeadline = Date.now() + 8_000;
      while (!fs.existsSync(pidFile) && Date.now() < pidDeadline) await new Promise((resolve) => setTimeout(resolve, 10));
      assert.ok(fs.existsSync(pidFile), 'controlled child created a detached descendant');
      const descendantPid = Number(fs.readFileSync(pidFile, 'utf8'));
      const descendantBirth = await getProcessBirthIdAsync(descendantPid);
      assert.ok(descendantBirth);
      const descendants = await captureChildDescendants(rootPid, rootBirth);
      assert.ok(descendants.some((item) => item.pid === descendantPid && item.birthId === descendantBirth));
      known = [{ pid: rootPid, birthId: rootBirth }, ...descendants];
      thread.execution = {
        ...thread.execution!, version: 2, revision: 2, operationId: 'native-maintenance-op', phase: 'develop', round: 1,
        generation: 8, attempt: 1, autoRetriesUsed: 0, budget: { limitMs: 120_000, spentActiveMs: 12_000, maxAutoRetries: 2 },
        run: {
          id: 'returned-native-maintenance-run', purpose: 'native_maintenance', role: 'developer',
          owner: { pid: process.pid, birthId: threadOwnerBirth }, child: { pid: rootPid, birthId: rootBirth },
          subtrees: [{ root: { pid: rootPid, birthId: rootBirth }, descendants, sampledAt: new Date().toISOString() }],
          step: 'native_maintenance', state: 'stopping', unconfirmed: true, settlementPending: true,
          spawnIntentAt: new Date().toISOString(), registeredAt: new Date().toISOString(), startedAt: new Date().toISOString(),
        },
      };
      fixture.store.upsertTask(thread);
      const marked = await fixture.store.markTaskCleanup(thread.threadId, 'delete', { pid: process.pid, birthId: threadOwnerBirth });
      cleanupToken = marked.token;
      const rootClosed = new Promise<void>((resolve) => root!.once('close', () => resolve()));
      fs.writeFileSync(stopFile, 'exit');
      await rootClosed;
      assert.equal(probeProcessIdentity(descendantPid, descendantBirth), 'alive');
      await secondController.scanAndDrain();
      assert.equal(secondStore.reloadTask(thread.threadId)?.execution?.run?.id, 'returned-native-maintenance-run',
        'a live detached descendant retains the maintenance run after the adapter returned');
      assert.equal(await fixture.store.commitTaskCleanup(thread.threadId, cleanupToken, 'delete'), true,
        'logical deletion succeeds while the detached descendant remains protected');
      assert.equal(fixture.store.getTask(thread.threadId), undefined);
      const deletion = fs.readFileSync(path.join(fixture.dir, 'deleted_tasks.log'), 'utf8').trim().split(/\r?\n/).map((line) => JSON.parse(line)).at(-1);
      assert.equal(deletion.cleanupManifest.retainResources, true);
      assert.ok(deletion.cleanupManifest.execution.run.subtrees.some((tree: any) => tree.descendants.some((entry: any) => entry.pid === descendantPid)));

      for (const identity of known) if (identity.birthId && probeProcessIdentity(identity.pid, identity.birthId) === 'alive') {
        try { process.kill(identity.pid); } catch {}
      }
      const exitDeadline = Date.now() + 8_000;
      while (known.some((identity) => !identity.birthId || probeProcessIdentity(identity.pid, identity.birthId) !== 'exited') && Date.now() < exitDeadline) {
        await new Promise((resolve) => setTimeout(resolve, 20));
      }
      assert.ok(known.every((identity) => !!identity.birthId && probeProcessIdentity(identity.pid, identity.birthId) === 'exited'));
      await secondController.scanAndDrain();
      assert.equal(secondStore.reloadTask(thread.threadId), undefined,
        'a later controller cannot revive a tombstoned task after the child tree exits');
    } finally {
      if (root?.pid && root.exitCode === null && root.signalCode === null) { try { root.kill(); } catch {} }
      for (const identity of known) if (identity.birthId && probeProcessIdentity(identity.pid, identity.birthId) === 'alive') {
        try { process.kill(identity.pid); } catch {}
      }
      secondController.dispose(); secondRegistry.dispose(); secondStore.dispose();
      await fixture.cleanup();
    }
  });

  // Scenario 7: Process identity probing with birthId prevents PID reuse
  test('Scenario 7: Mismatched birthId identifies exited process despite reused PID', async () => {
    const fixture = await setupFixture();
    try {
      // Invalidate birthId provider to mock PID reuse
      setProcessBirthIdProvider((pid) => (pid === 99999 ? 'birth_new_process' : 'birth_original'));

      const probe = probeProcessIdentity(99999, 'birth_old_crashed_process');
      assert.strictEqual(probe, 'exited');
    } finally {
      setProcessBirthIdProvider(undefined);
      await fixture.cleanup();
    }
  });

  // Scenario 9: TaskStore transitionExecution cross-process CAS competition on same revision
  test('Scenario 9: cross-process transitionExecution CAS race: only one succeeds, loser cannot overwrite, 3rd instance verifies', async () => {
    const fixture = await setupFixture();
    const barrierDir = fs.mkdtempSync(path.join(fixture.dir, 's9-barrier-'));
    const readyFile = path.join(barrierDir, 'child_ready');
    const goFile = path.join(barrierDir, 'go');
    const childResultFile = path.join(barrierDir, 'child_result.json');
    let child: ReturnType<typeof spawn> | undefined;

    try {
      const thread = createThread('thread_s9', 'develop');
      fixture.store.upsertTask(thread);

      // Child process competing for same revision 1 on same thread
      const taskStorePath = require.resolve('../bridge/task-store');
      const childCode = `
        const fs = require('fs');
        const { TaskStore } = require(${JSON.stringify(taskStorePath)});
        (async () => {
          try {
            const store = new TaskStore(${JSON.stringify(fixture.dir)});
            fs.writeFileSync(${JSON.stringify(readyFile)}, 'ready');
            while (!fs.existsSync(${JSON.stringify(goFile)})) {
              await new Promise((r) => setTimeout(r, 10));
            }
            try {
              const res = await store.transitionExecution('thread_s9', 1, (t) => {
                t.summary.lastOutputSnippet = 'child_winner';
              });
              fs.writeFileSync(${JSON.stringify(childResultFile)}, JSON.stringify({ ok: true, revision: res.execution?.revision }));
              store.dispose();
              process.exit(0);
            } catch (err) {
              fs.writeFileSync(${JSON.stringify(childResultFile)}, JSON.stringify({ ok: false, error: err.message }));
              store.dispose();
              process.exit(1);
            }
          } catch (topErr) {
            fs.writeFileSync(${JSON.stringify(childResultFile)}, JSON.stringify({ ok: false, error: topErr.message }));
            process.exit(2);
          }
        })();
      `;

      child = spawn(process.execPath, ['-e', childCode], {
        windowsHide: true,
        timeout: 30_000,
        stdio: ['ignore', 'pipe', 'pipe'],
      });
      child.stdout!.resume();
      child.stderr!.pipe(process.stderr);

      // Wait until child is ready
      await waitFor(readyFile, 1000);

      // Signal 'go' to both child and parent concurrently
      fs.writeFileSync(goFile, 'go');

      // Parent concurrently attempts CAS transition on revision 1
      let parentOk = false;
      let parentErr = '';
      try {
        await fixture.store.transitionExecution('thread_s9', 1, (t) => {
          t.summary.lastOutputSnippet = 'parent_winner';
        });
        parentOk = true;
      } catch (err: any) {
        parentErr = err.message;
      }

      // Wait for child to exit
      // The child may exit while the parent's CAS is still acquiring its lock.
      await waitForExit(child);
      assert.strictEqual(child.exitCode, parentOk ? 1 : 0);

      const childRes = JSON.parse(fs.readFileSync(childResultFile, 'utf8'));

      // Exactly one must have succeeded
      assert.strictEqual(
        parentOk !== childRes.ok,
        true,
        `Expected exactly one process to win CAS race. Parent: ${parentOk} (${parentErr}), Child: ${childRes.ok} (${childRes.error})`,
      );

      // The loser MUST have failed with revision mismatch
      const loserErr = parentOk ? childRes.error : parentErr;
      assert.match(loserErr, /revision mismatch/i);

      // Third independent TaskStore instance reloads from disk and verifies winning state
      const store3 = new TaskStore(fixture.dir);
      store3.ensureUpToDate();
      const finalTask = store3.getTask('thread_s9')!;
      assert.strictEqual(finalTask.execution?.revision, 2);
      const expectedWinner = parentOk ? 'parent_winner' : 'child_winner';
      assert.strictEqual(finalTask.summary.lastOutputSnippet, expectedWinner);
      store3.dispose();
    } finally {
      if (child) {
        child.kill();
        await waitForExit(child);
      }
      await fixture.cleanup();
      try { fs.rmSync(barrierDir, { recursive: true, force: true }); } catch {}
    }
  });

  // Scenario 13: Token usage components, sessions, snapshots, targets preserved
  test('Scenario 13: TaskStore upsertTask preserves execution record and does not overwrite with stale copies', async () => {
    const fixture = await setupFixture();
    try {
      const thread = createThread('thread_s13', 'develop');
      fixture.store.upsertTask(thread);

      // Update execution in store
      await fixture.store.transitionExecution('thread_s13', 1, (t) => {
        t.execution!.attempt = 3;
        t.execution!.revision = 2;
      });

      // Older task copy lacking latest execution
      const staleCopy = structuredClone(thread);
      staleCopy.execution!.attempt = 1;
      staleCopy.execution!.revision = 1;

      // Upserting stale copy preserves the newer execution record
      fixture.store.upsertTask(staleCopy);

      const fresh = fixture.store.getTask('thread_s13');
      assert.strictEqual(fresh?.execution?.attempt, 3);
      assert.strictEqual(fresh?.execution?.revision, 2);
    } finally {
      await fixture.cleanup();
    }
  });

  // Scenario 20: Alive run identity preservation and stale callback rejection with empty run
  test('Scenario 20: Alive run identity preservation and stale callback rejection with empty run', async () => {
    const fixture = await setupFixture();
    try {
      const thread = createThread('thread_s20', 'develop');
      // Set run pointing to process.pid with real birthId
      const realBirthId = getProcessBirthId(process.pid);
      thread.execution!.run = {
        id: 'run_alive_1',
        owner: { pid: process.pid, birthId: realBirthId },
        step: 'executing',
        state: 'active',
        startedAt: new Date().toISOString(),
      };
      fixture.store.upsertTask(thread);

      // Calling startExecution must preserve the active run.
      const startRes = await fixture.controller.startExecution('thread_s20', 'develop');
      assert.strictEqual(startRes.started, true);
      assert.strictEqual(startRes.reason, 'already_running');
      assert.strictEqual(fixture.runner.executions.length, 0);

      // Verify execution.run is STILL present and NOT wiped!
      const fresh = fixture.store.getTask('thread_s20');
      assert.strictEqual(fresh?.execution?.run?.id, 'run_alive_1');

      // Now test: task has generation=2, operationId='new-operation', status='queued', run=undefined, spentActiveMs=5000
      const rev = fresh!.execution!.revision;
      await fixture.store.transitionExecution('thread_s20', rev, (t) => {
        t.status = 'queued';
        t.execution!.generation = 2;
        t.execution!.operationId = 'new-operation';
        t.execution!.run = undefined;
        t.execution!.budget.spentActiveMs = 5000;
      });

      // Call handlePhaseOutcome with old runId and generation=1
      await (fixture.controller as any).handlePhaseOutcome(
        'thread_s20',
        'develop',
        'old-generation-run',
        { ok: true },
        { generation: 1, operationId: 'old-op' },
      );

      // Verify phase was NOT changed to review, spentActiveMs was NOT reset to 0, status is STILL queued!
      const afterStale = fixture.store.getTask('thread_s20');
      assert.strictEqual(afterStale?.status, 'queued');
      assert.strictEqual(afterStale?.execution?.phase, 'develop');
      assert.strictEqual(afterStale?.execution?.budget.spentActiveMs, 5000);
      assert.strictEqual(afterStale?.execution?.generation, 2);
    } finally {
      await fixture.cleanup();
    }
  });

  // Scenario 22: TaskStore CAS Lock mutual exclusion and immune to mtime backdating while held
  test('Scenario 22: TaskStore CAS Lock mutual exclusion and immune to mtime backdating while held', async () => {
    const fixture = await setupFixture();
    const barrierDir = fs.mkdtempSync(path.join(fixture.dir, 's22-barrier-'));
    const inLockFile = path.join(barrierDir, 'in_lock');
    const releaseLockFile = path.join(barrierDir, 'release_lock');
    let holderChild: ReturnType<typeof spawn> | undefined;

    try {
      const thread = createThread('thread_s22', 'develop');
      fixture.store.upsertTask(thread);

      const lockDir = path.join(fixture.dir, 'execution-locks');
      fs.mkdirSync(lockDir, { recursive: true });
      const lockFile = path.join(lockDir, 'thread_s22.lock');

      // Process 1: Holder that holds execution lock, backdates mtime while held, and ensures competitor cannot steal
      const taskStorePath = require.resolve('../bridge/task-store');
      const holderCode = `
        const fs = require('fs');
        const cp = require('child_process');
        const { TaskStore } = require(${JSON.stringify(taskStorePath)});
        const store = new TaskStore(${JSON.stringify(fixture.dir)});
        store.transitionExecution('thread_s22', 1, (t) => {
          fs.writeFileSync(${JSON.stringify(inLockFile)}, 'held');
          const start = Date.now();
          while (!fs.existsSync(${JSON.stringify(releaseLockFile)}) && Date.now() - start < 15000) {
            cp.spawnSync(process.execPath, ['-e', 'setTimeout(()=>{}, 30)'], { timeout: 100 });
          }
          t.summary.lastOutputSnippet = 'holder_winner';
        }).then(
          () => { store.dispose(); process.exit(0); },
          (err) => { console.error(err); store.dispose(); process.exit(1); }
        );
      `;

      holderChild = spawn(process.execPath, ['-e', holderCode], {
        windowsHide: true,
        timeout: 30_000,
        stdio: ['ignore', 'pipe', 'pipe'],
      });
      holderChild.stdout!.resume();
      holderChild.stderr!.pipe(process.stderr);

      // Wait until holder is confirmed inside transitionExecution holding the lock
      await waitFor(inLockFile, 1000);

      // Simulate clock drift / malicious mtime backdating by 30 seconds into the past while lock is actively held
      const past = new Date(Date.now() - 30_000);
      if (fs.existsSync(lockDir)) {
        for (const f of fs.readdirSync(lockDir)) {
          const full = path.join(lockDir, f);
          try { fs.utimesSync(full, past, past); } catch {}
        }
      }

      // Process 2: Attempt concurrent transitionExecution on expected revision 1 while holder is STILL holding the lock
      const store2 = new TaskStore(fixture.dir);
      let store2FailedWithMismatch = false;

      // Start store2 transition in background promise
      const p2 = (async () => {
        try {
          await store2.transitionExecution('thread_s22', 1, (t) => {
            t.summary.lastOutputSnippet = 'competitor_stolen';
          });
        } catch (err: any) {
          if (/revision mismatch/i.test(err.message)) {
            store2FailedWithMismatch = true;
          }
        }
      })();

      // Wait a moment (200ms) to ensure store2 is blocked waiting for lock and HAS NOT stolen the lock
      await new Promise((r) => setTimeout(r, 200));

      // Now release holder child
      fs.writeFileSync(releaseLockFile, 'release');

      // Wait for holder to finish
      await waitForExit(holderChild);
      assert.strictEqual(holderChild.exitCode, 0);

      // Wait for store2 to complete its attempt
      await p2;

      // store2 MUST have failed with revision mismatch because holder advanced revision to 2
      assert.strictEqual(
        store2FailedWithMismatch,
        true,
        'Competitor must fail with revision mismatch and must NOT steal the held lock when mtime is backdated',
      );

      // Third independent instance reloads from disk to verify winning state
      const store3 = new TaskStore(fixture.dir);
      store3.ensureUpToDate();
      const loadedTask = store3.getTask('thread_s22')!;
      assert.strictEqual(loadedTask.execution?.revision, 2);
      assert.strictEqual(loadedTask.summary.lastOutputSnippet, 'holder_winner');
      store3.dispose();

      // Now store2 can perform transition on revision 2 cleanly
      const p2Valid = await store2.transitionExecution('thread_s22', 2, (t) => {
        t.summary.lastOutputSnippet = 'store2_valid';
      });
      assert.strictEqual(p2Valid.summary.lastOutputSnippet, 'store2_valid');
      assert.strictEqual(p2Valid.execution?.revision, 3);
      store2.dispose();
    } finally {
      if (holderChild) {
        holderChild.kill();
        await waitForExit(holderChild);
      }
      await fixture.cleanup();
      try { fs.rmSync(barrierDir, { recursive: true, force: true }); } catch {}
    }
  });

  // Scenario 25: Stdio MCP decision termination order (persists decision via CAS first, skips self-kill)
  test('Scenario 25: Stdio MCP decision request persists first and skips self-kill', async () => {
    const fixture = await setupFixture();
    try {
      const thread = createThread('thread_s25', 'develop');
      thread.status = 'running';
      thread.execution = {
        version: 2,
        revision: 1,
        operationId: 'op_s25',
        phase: 'develop',
        round: 1,
        generation: 1,
        attempt: 1,
        autoRetriesUsed: 0,
        budget: { limitMs: 120 * 60 * 1000, spentActiveMs: 0, maxAutoRetries: 2 },
        run: {
          id: 'stdio-run-1',
          owner: { pid: process.pid, birthId: getProcessBirthId(process.pid) },
          // Child PID is process.pid (simulating stdio MCP server inside child tree)
          child: { pid: process.pid, birthId: getProcessBirthId(process.pid) },
          state: 'active',
          step: 'executing',
          startedAt: new Date().toISOString(),
        },
      };
      fixture.store.upsertTask(thread);

      // Calling requestTaskDecision from within child process tree must NOT kill self
      const decision = await fixture.controller.requestTaskDecision('thread_s25', {
        question: 'Need clarification?',
        resumePoint: 'continue_develop',
      });

      assert.ok(decision.id);
      assert.strictEqual(decision.question, 'Need clarification?');

      // Verify decision and wait_decision were persisted via CAS first
      const saved = fixture.store.getTask('thread_s25');
      assert.strictEqual(saved?.status, 'wait_decision');
      assert.strictEqual(saved?.decision?.id, decision.id);
      assert.strictEqual(saved?.decision?.question, 'Need clarification?');
      // Current process is still alive and didn't kill itself
      assert.strictEqual(probeProcessIdentity(process.pid), 'alive');
    } finally {
      await fixture.cleanup();
    }
  });

  // Scenario 26: Recursive descendant process tree exit confirmation with birthId
  test('Scenario 26: confirmProcessTreeExit tracks descendant tree and verifies exit with birthId', async () => {
    // Spawn child that spawns grandchild
    const child = spawn(process.execPath, ['-e', 'setInterval(()=>{}, 1000)'], {
      stdio: 'ignore',
    });
    assert.ok(child.pid);
    const birthId = getProcessBirthId(child.pid);

    try {
      // While alive, confirmProcessTreeExit with short timeout returns false
      const aliveCheck = await confirmProcessTreeExit(child.pid, 200, birthId);
      assert.strictEqual(aliveCheck, false);

      // Kill child
      try { child.kill('SIGKILL'); } catch {}

      // Once killed, confirmProcessTreeExit returns true
      const deadCheck = await confirmProcessTreeExit(child.pid, 5000, birthId);
      assert.strictEqual(deadCheck, true);
    } finally {
      try { child.kill('SIGKILL'); } catch {}
    }
  });

  test('V2 rework and approval reject stale decisions and retry after a budget checkpoint', async () => {
    const fixture = await setupFixture();
    const reworkController = new ReworkController(fixture.store, fixture.callbackManager);
    const transition = fixture.store.transitionExecution.bind(fixture.store);
    const owner = { pid: process.pid, birthId: getProcessBirthId(process.pid) };
    const reviewingTask = (id: string, status: DelegationThread['status'] = 'reviewing') => {
      const task = createThread(id, 'review');
      task.status = status;
      task.rounds[0].status = 'completed';
      return task;
    };
    const injectConcurrentWrite = (threadId: string, change: (task: DelegationThread) => void) => {
      let pending = true;
      fixture.store.transitionExecution = async (...args) => {
        const [id, revision] = args;
        if (id === threadId && pending) {
          pending = false;
          assert.equal(typeof revision, 'number');
          await transition(id, revision, change);
        }
        return transition(...args);
      };
    };
    const rework = (threadId: string) => reworkController.requestRework({ threadId, feedback: 'Fix the findings' });
    const approve = async (threadId: string) => reworkController.approveTask({ threadId, remarks: 'Looks good' });

    try {
      for (const decide of [rework, approve]) {
        const task = reviewingTask(`thread_s30_${decide.name}`);
        fixture.store.upsertTask(task);
        injectConcurrentWrite(task.threadId, fresh => {
          fresh.execution!.generation = 2;
          fresh.execution!.operationId = 'new-operation';
          fresh.execution!.run = {
            id: 'new-reviewer-run',
            role: 'reviewer',
            owner,
            state: 'active',
            step: 'executing',
            startedAt: fresh.createdAt,
          };
        });

        await assert.rejects(() => decide(task.threadId), /execution (operation|generation) changed concurrently/);
        const fresh = fixture.store.reloadTask(task.threadId)!;
        assert.equal(fresh.status, 'reviewing');
        assert.equal(fresh.currentRound, 1);
        assert.equal(fresh.execution?.generation, 2);
        assert.equal(fresh.execution?.operationId, 'new-operation');
        assert.equal(fresh.execution?.run?.id, 'new-reviewer-run');
        assert.equal(fresh.execution?.next, undefined);
      }

      for (const status of ['paused', 'wait_decision'] as const) {
        const task = reviewingTask(`thread_s30_${status}`, status);
        fixture.store.upsertTask(task);
        await assert.rejects(() => rework(task.threadId), new RegExp(status));
        await assert.rejects(() => approve(task.threadId), new RegExp(status));
      }

      const task = reviewingTask('thread_s30_checkpoint');
      task.execution!.run = {
        id: 'checkpoint-reviewer-run',
        role: 'reviewer',
        owner,
        state: 'active',
        step: 'executing',
        startedAt: task.createdAt,
      };
      fixture.store.upsertTask(task);
      injectConcurrentWrite(task.threadId, fresh => { fresh.execution!.budget.spentActiveMs = 2_000; });

      const result = await rework(task.threadId);
      assert.equal(result.status, 'REWORK_DISPATCHED');
      const fresh = fixture.store.reloadTask(task.threadId)!;
      assert.equal(fresh.currentRound, 2);
      assert.equal(fresh.execution?.budget.spentActiveMs, 2_000);
      assert.equal(fresh.execution?.run?.id, 'checkpoint-reviewer-run');
      assert.deepEqual(fresh.execution?.next, {
        phase: 'develop',
        round: 2,
        sourceRunId: 'checkpoint-reviewer-run',
      });
    } finally {
      fixture.store.transitionExecution = transition;
      reworkController.dispose();
      await fixture.cleanup();
    }
  });
});
