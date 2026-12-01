import { test, describe } from 'node:test';
import * as assert from 'node:assert/strict';
import { ExecutionController } from '../bridge/execution-controller';
import { AutonomousRunner } from '../bridge/autonomous-runner';
import { ReworkController } from '../bridge/rework-controller';
import { setProcessProbeProvider } from '../bridge/platform';
import { createThread, setupFixture } from './unified-execution-fixture';

function reviewTask(id: string) {
  const task = createThread(id, 'review');
  task.status = 'reviewing';
  task.rounds[0].status = 'completed';
  return task;
}

async function waitFor(fixture: Awaited<ReturnType<typeof setupFixture>>, id: string, predicate: (task: any) => boolean) {
  const until = Date.now() + 5_000;
  let task = fixture.store.reloadTask(id);
  while (task && !predicate(task) && Date.now() < until) {
    await new Promise(resolve => setTimeout(resolve, 10));
    task = fixture.store.reloadTask(id);
  }
  assert.ok(task && predicate(task), `task did not reach expected state: ${JSON.stringify(task)}`);
  return task!;
}

describe('v2 review scheduling through ExecutionController', () => {
  test('known reviewer quota waits until notBefore without consuming retry budget or starting early', async () => {
    const fixture = await setupFixture();
    try {
      const task = reviewTask('thread_v2_review_quota_wait');
      await fixture.addRunnableThread(task);
      const reset = Date.now() + 120_000;
      let starts = 0;
      fixture.runner.setOnExecute(async () => {
        starts++;
        const stderr = `Provider error: HTTP 429 quota exhausted. Retry after ${Math.round((reset - Date.now()) / 1000)} seconds.`;
        fixture.detector.getRateLimitTracker().recordExhaustion('codex', stderr);
        return { exitCode: 1, stderr, error: stderr, assessment: { success: false, errorCode: 'RATE_LIMITED', reason: stderr } } as any;
      });

      assert.equal((await fixture.controller.startExecution(task.threadId, 'review')).started, true);
      const queued = await waitFor(fixture, task.threadId, current => current.execution?.queue?.reason === 'quota');
      assert.equal(queued.status, 'queued');
      assert.ok(queued.execution?.queue?.notBefore);
      assert.equal(queued.execution!.autoRetriesUsed, 0);
      assert.ok(Date.parse(queued.execution!.queue!.notBefore!) >= reset + 19_000);
      assert.equal((await fixture.controller.startExecution(task.threadId, 'review')).reason, 'not_before');
      await fixture.controller.scanAndDrain();
      assert.equal(starts, 1);
    } finally { await fixture.cleanup(); }
  });

  test('reviewer transcript mentions of quota do not create a quota wait or contaminate the tracker', async () => {
    const fixture = await setupFixture();
    try {
      const task = reviewTask('thread_v2_review_transcript_429');
      await fixture.addRunnableThread(task);
      fixture.runner.setOnExecute(async () => ({
        exitCode: 0,
        stdout: '{"type":"assistant","message":"The unit test asserts HTTP 429 and retry after 90 seconds"}',
        extractedOutput: 'The unit test asserts HTTP 429 and retry after 90 seconds',
        assessment: { success: true, errorCode: 'OK' },
      } as any));
      await fixture.controller.startExecution(task.threadId, 'review');
      const failed = await waitFor(fixture, task.threadId, current => current.status === 'failed');
      assert.equal(failed.failure?.stage, 'review');
      assert.equal(failed.execution?.lastOutcome?.code, 'NO_VERDICT');
      assert.equal(fixture.detector.getRateLimitTracker().getRateLimitInfo('codex'), undefined);
    } finally { await fixture.cleanup(); }
  });

  test('RATE_LIMITED without a verifiable reset fails explicitly even when tracker has a fallback reset', async () => {
    const fixture = await setupFixture();
    try {
      const task = reviewTask('thread_v2_review_unknown_quota_reset');
      await fixture.addRunnableThread(task);
      const stderr = 'Provider error: HTTP 429 quota exhausted.';
      fixture.runner.setOnExecute(async () => {
        // The production runner records diagnostics with its one-hour fallback;
        // that fallback must not be mistaken for a provider supplied reset time.
        fixture.detector.getRateLimitTracker().recordExhaustion('codex', stderr);
        return { exitCode: 1, stderr, error: stderr,
          assessment: { success: false, errorCode: 'RATE_LIMITED', reason: stderr } } as any;
      });
      await fixture.controller.startExecution(task.threadId, 'review');
      const failed = await waitFor(fixture, task.threadId, current => current.status === 'failed');
      assert.equal(failed.failure?.stage, 'review');
      assert.equal(failed.execution?.lastOutcome?.code, 'RATE_LIMITED');
      assert.match(failed.failure?.reason || '', /HTTP 429/);
      assert.equal(failed.execution?.autoRetriesUsed, 0);
    } finally { await fixture.cleanup(); }
  });

  test('explicit RATE_LIMITED classification overrides a co-occurring connection reset', async () => {
    const fixture = await setupFixture();
    try {
      const task = reviewTask('thread_v2_review_quota_with_connection_reset');
      await fixture.addRunnableThread(task);
      const actualClassifier = new AutonomousRunner(fixture.detector);
      fixture.runner.isTransientError = actualClassifier.isTransientError.bind(actualClassifier);
      const stderr = 'Provider HTTP 429 quota exhausted. Connection reset by peer.';
      fixture.runner.setOnExecute(async () => ({ exitCode: 1, stderr, error: stderr,
        assessment: { success: false, errorCode: 'RATE_LIMITED', reason: stderr } } as any));

      await fixture.controller.startExecution(task.threadId, 'review');
      const failed = await waitFor(fixture, task.threadId, current => current.status === 'failed');
      assert.equal(fixture.runner.executions.length, 1);
      assert.equal(failed.failure?.stage, 'review');
      assert.equal(failed.execution?.lastOutcome?.code, 'RATE_LIMITED');
      assert.equal(failed.execution?.autoRetriesUsed, 0);
    } finally { await fixture.cleanup(); }
  });

  test('known quota reset fails instead of queueing after retry or active-time budget is exhausted', async () => {
    const fixture = await setupFixture({ retryBackoffsMs: [10, 10] });
    try {
      const task = reviewTask('thread_v2_review_quota_after_retry_budget');
      await fixture.addRunnableThread(task);
      let starts = 0;
      fixture.runner.setOnExecute(async () => {
        starts++;
        if (starts < 3) return { exitCode: 1, error: 'network connection error', stderr: 'network connection error',
          assessment: { success: false, errorCode: 'NETWORK_ERROR', reason: 'network connection error' } } as any;
        const stderr = 'HTTP 429 quota exhausted. Retry after 90 seconds.';
        return { exitCode: 1, stderr, error: stderr,
          assessment: { success: false, errorCode: 'RATE_LIMITED', reason: stderr } } as any;
      });

      await fixture.controller.startExecution(task.threadId, 'review');
      const failed = await waitFor(fixture, task.threadId, current => current.status === 'failed');
      assert.equal(starts, 3);
      assert.equal(failed.failure?.stage, 'review');
      assert.equal(failed.execution?.lastOutcome?.code, 'RATE_LIMITED');
      assert.equal(failed.execution?.autoRetriesUsed, 2);
      assert.equal(failed.execution?.queue?.reason, undefined);
      assert.match(failed.failure?.reason || '', /Retry after 90 seconds/);
    } finally { await fixture.cleanup(); }
  });

  test('empty-output and timeout assessments are not replaced by quota text in stderr', async () => {
    const fixture = await setupFixture();
    try {
      for (const errorCode of ['EMPTY_OUTPUT', 'TIMEOUT']) {
        const task = reviewTask(`thread_v2_review_${errorCode.toLowerCase()}_with_429`);
        await fixture.addRunnableThread(task);
        const stderr = 'HTTP 429; retry after 90 seconds';
        fixture.runner.setOnExecute(async () => ({ exitCode: 1, stderr, error: 'synthetic reviewer failure',
          assessment: { success: false, errorCode, reason: errorCode } } as any));
        await fixture.controller.startExecution(task.threadId, 'review');
        const failed = await waitFor(fixture, task.threadId, current => current.status === 'failed');
        assert.equal(failed.execution?.lastOutcome?.code, errorCode);
        assert.notEqual(failed.execution?.queue?.reason, 'quota');
      }
    } finally { await fixture.cleanup(); }
  });

  test('transient reviewer failures use the finite controller retry budget; a clean no-verdict review fails', async () => {
    const fixture = await setupFixture({ retryBackoffsMs: [10, 10] });
    try {
      const task = reviewTask('thread_v2_review_transient_retries');
      await fixture.addRunnableThread(task);
      let starts = 0;
      fixture.callbackManager.launchReviewer = (async () => {
        starts++;
        return { success: false, exitCode: 1, error: 'network connection error', transient: true,
          assessment: { success: false, errorCode: 'NETWORK_ERROR', reason: 'network error' } };
      }) as any;
      await fixture.controller.startExecution(task.threadId, 'review');
      const failed = await waitFor(fixture, task.threadId, current => current.status === 'failed');
      assert.equal(failed.failure?.stage, 'review');
      assert.equal(failed.execution?.autoRetriesUsed, 2);
      assert.equal(starts, 3);

      const noVerdict = reviewTask('thread_v2_review_no_verdict');
      await fixture.addRunnableThread(noVerdict);
      fixture.callbackManager.launchReviewer = (async () => ({ success: true, exitCode: 0,
        assessment: { success: true, errorCode: 'OK' } })) as any;
      await fixture.controller.startExecution(noVerdict.threadId, 'review');
      const noVerdictFailed = await waitFor(fixture, noVerdict.threadId, current => current.status === 'failed');
      assert.equal(noVerdictFailed.failure?.stage, 'review');
      assert.match(noVerdictFailed.failure?.reason || '', /without recording a review verdict/i);
    } finally { await fixture.cleanup(); }
  });

  test('dependency completion unblocks review; an unobservable dependency becomes an explicit failure', async () => {
    const fixture = await setupFixture();
    try {
      const dependent = reviewTask('thread_v2_review_dependency_done');
      dependent.reviewBlocked = { waitingForThreadId: 'thread_v2_dependency', reason: 'wait for delivery', at: new Date().toISOString(), by: 'reviewer' };
      const dependency = createThread('thread_v2_dependency');
      dependency.status = 'completed';
      dependency.execution = undefined;
      await fixture.addRunnableThread(dependent);
      fixture.store.upsertTask(dependency);
      let starts = 0;
      fixture.callbackManager.launchReviewer = (async () => { starts++; return { success: true, exitCode: 0,
        assessment: { success: true, errorCode: 'OK' } }; }) as any;
      await fixture.controller.scanAndDrain();
      const done = await waitFor(fixture, dependent.threadId, current => current.status === 'failed');
      assert.equal(done.reviewBlocked, undefined);
      assert.equal(starts, 1);

      const invalid = reviewTask('thread_v2_review_dependency_missing');
      invalid.reviewBlocked = { waitingForThreadId: 'deleted-dependency', reason: 'wait for delivery', at: new Date().toISOString(), by: 'reviewer' };
      await fixture.addRunnableThread(invalid);
      await fixture.controller.scanAndDrain();
      const invalidFailed = await waitFor(fixture, invalid.threadId, current => current.status === 'failed');
      assert.equal(invalidFailed.failure?.stage, 'review');
      assert.match(invalidFailed.failure?.reason || '', /deleted-dependency|dependency/i);
      assert.equal(starts, 1);
    } finally { await fixture.cleanup(); }
  });

  test('a persisted review handoff is recovered by a fresh controller exactly once', async () => {
    const fixture = await setupFixture();
    let controller: ExecutionController | undefined;
    try {
      const task = reviewTask('thread_v2_review_restart_handoff');
      task.status = 'queued';
      task.execution!.next = { phase: 'review', round: 1, sourceRunId: 'completed-develop-run' };
      task.execution!.queue = { reason: 'backoff', notBefore: new Date(Date.now() - 1_000).toISOString(), enteredAt: new Date().toISOString() };
      await fixture.addRunnableThread(task);
      fixture.controller.dispose();
      controller = new ExecutionController(fixture.store, fixture.runner as any, fixture.callbackManager, undefined, fixture.registry,
        { storageDir: fixture.dir, standingScanIntervalMs: 0 });
      let starts = 0;
      fixture.callbackManager.launchReviewer = (async () => { starts++; return { success: true, exitCode: 0,
        assessment: { success: true, errorCode: 'OK' } }; }) as any;
      await controller.scanAndDrain();
      await waitFor(fixture, task.threadId, current => current.status === 'failed');
      await controller.scanAndDrain();
      await controller.scanAndDrain();
      assert.equal(starts, 1);
      assert.equal(fixture.store.getTask(task.threadId)?.execution?.run, undefined);
    } finally { controller?.dispose(); await fixture.cleanup(); }
  });

  test('a reviewer host crash with confirmed process exit becomes a visible review failure', async () => {
    const fixture = await setupFixture();
    try {
      const task = reviewTask('thread_v2_review_owner_crash');
      task.execution!.purpose = 'merge_resolution';
      task.execution!.run = {
        id: 'reviewer-owner-crashed', role: 'reviewer', state: 'active', step: 'executing',
        owner: { pid: 91_001, birthId: 'dead-reviewer-owner' },
        spawnIntentAt: new Date().toISOString(), registeredAt: new Date().toISOString(),
        child: { pid: 91_002, birthId: 'dead-reviewer-child' },
        subtrees: [{ root: { pid: 91_002, birthId: 'dead-reviewer-child' }, descendants: [] }],
        startedAt: new Date().toISOString(),
      };
      await fixture.addRunnableThread(task);
      let starts = 0;
      fixture.callbackManager.launchReviewer = (async () => { starts++; return { success: true, exitCode: 0 }; }) as any;
      setProcessProbeProvider(() => 'exited');
      await fixture.controller.scanAndDrain();
      const failed = fixture.store.getTask(task.threadId)!;
      assert.equal(failed.status, 'failed');
      assert.equal(failed.failure?.stage, 'review');
      assert.equal(failed.execution?.lastOutcome?.code, 'REVIEW_OWNER_EXITED');
      assert.equal(failed.execution?.run, undefined);
      assert.equal(failed.interruption?.reason, failed.failure?.reason);
      assert.equal(starts, 0);
    } finally { setProcessProbeProvider(undefined); await fixture.cleanup(); }
  });

  test('pause, deletion, and an unconfirmed merge handoff cannot replay a stale reviewer wake', async () => {
    const fixture = await setupFixture();
    try {
      const paused = reviewTask('thread_v2_review_paused_handoff');
      paused.status = 'paused';
      paused.execution!.next = { phase: 'review', round: 1, sourceRunId: 'stale-review' };
      await fixture.addRunnableThread(paused);
      const deleted = reviewTask('thread_v2_review_deleted_handoff');
      deleted.status = 'queued';
      deleted.execution!.next = { phase: 'review', round: 1, sourceRunId: 'stale-delete' };
      await fixture.addRunnableThread(deleted);
      await (fixture.store.deleteTask as any)(deleted.threadId, undefined, { preserveAssets: true });
      const merge = reviewTask('thread_v2_review_unconfirmed_merge');
      merge.execution!.phase = 'merge';
      merge.execution!.next = { phase: 'review', round: 1, sourceRunId: 'unconfirmed-merge' };
      merge.execution!.run = { id: 'unconfirmed-merge', role: 'reviewer', state: 'stopping', step: 'executing',
        owner: { pid: process.pid, birthId: 'same-owner' }, startedAt: new Date().toISOString(), unconfirmed: true };
      await fixture.addRunnableThread(merge);
      let starts = 0;
      fixture.callbackManager.launchReviewer = (async () => { starts++; return { success: true, exitCode: 0 }; }) as any;

      await fixture.controller.scanAndDrain();
      assert.equal(fixture.store.getTask(paused.threadId)?.status, 'paused');
      assert.equal(fixture.store.getTask(deleted.threadId), undefined);
      assert.equal(fixture.store.getTask(merge.threadId)?.execution?.run?.unconfirmed, true);
      assert.equal(starts, 0);
    } finally { await fixture.cleanup(); }
  });

  test('a real pause between quota outcome validation and commit prevents a stale quota queue write', async () => {
    const fixture = await setupFixture();
    try {
      const task = reviewTask('thread_v2_review_pause_quota_cas');
      task.status = 'reviewing';
      task.execution!.run = {
        id: 'quota-race-run', role: 'reviewer', state: 'active', step: 'starting',
        owner: { pid: 91_011, birthId: 'quota-race-owner' }, startedAt: new Date().toISOString(),
      };
      await fixture.addRunnableThread(task);
      setProcessProbeProvider(() => 'exited');
      const originalSetQueuedState = (fixture.controller as any).setQueuedState.bind(fixture.controller);
      let pauseCalled = false;
      (fixture.controller as any).setQueuedState = async (...args: any[]) => {
        if (!pauseCalled) {
          pauseCalled = true;
          await fixture.controller.pauseExecution(task.threadId, 'pause raced quota callback');
        }
        return originalSetQueuedState(...args);
      };

      await assert.rejects((fixture.controller as any).handlePhaseOutcome(task.threadId, 'review', 'quota-race-run', {
        ok: false, code: 'RATE_LIMITED', reason: 'Provider reset in 90 seconds', stage: 'review',
        quotaResetsAt: new Date(Date.now() + 90_000).toISOString(),
      }, { operationId: task.execution!.operationId, generation: task.execution!.generation, round: task.execution!.round }), /Stale quota queue write rejected/);
      const paused = fixture.store.reloadTask(task.threadId)!;
      assert.equal(pauseCalled, true);
      assert.equal(paused.status, 'paused');
      assert.equal(paused.execution?.queue, undefined);
      assert.equal(paused.execution?.next, undefined);
      assert.equal(paused.execution?.run, undefined);
      assert.equal(paused.interruption?.reason, 'pause raced quota callback');
    } finally { setProcessProbeProvider(undefined); await fixture.cleanup(); }
  });

  test('a real dependency park racing a quota CAS settles that run and resumes the same reviewer exactly once', async () => {
    const fixture = await setupFixture();
    try {
      const task = reviewTask('thread_v2_review_dependency_quota_cas');
      const dependency = createThread('thread_v2_review_dependency_quota_target');
      dependency.status = 'paused';
      await fixture.addRunnableThread(task);
      await fixture.addRunnableThread(dependency);
      const rework = new ReworkController(fixture.store, fixture.callbackManager);
      const originalSetQueuedState = (fixture.controller as any).setQueuedState.bind(fixture.controller);
      let parked = false;
      (fixture.controller as any).setQueuedState = async (...args: any[]) => {
        if (!parked) {
          parked = true;
          await rework.blockReview({ threadId: task.threadId, waitingForThreadId: dependency.threadId,
            reason: 'wait for the dependent task', by: 'reviewer' });
        }
        return originalSetQueuedState(...args);
      };
      let starts = 0;
      const reviewerSession = task.reviewerSessionId;
      fixture.runner.setOnExecute(async () => {
        starts++;
        if (starts === 1) {
          const stderr = 'HTTP 429 quota exhausted. Retry after 90 seconds.';
          return { exitCode: 1, stderr, error: stderr,
            assessment: { success: false, errorCode: 'RATE_LIMITED', reason: stderr } } as any;
        }
        return { exitCode: 0, stdout: '{"type":"assistant","message":"reviewed"}', extractedOutput: 'reviewed',
          assessment: { success: true, errorCode: 'OK' } } as any;
      });

      await fixture.controller.startExecution(task.threadId, 'review');
      const waiting = await waitFor(fixture, task.threadId, current => current.reviewBlocked?.waitingForThreadId === dependency.threadId && !current.execution?.run);
      assert.equal(parked, true);
      assert.equal(waiting.status, 'reviewing');
      assert.equal(waiting.execution?.queue?.reason, 'dependency');
      assert.equal(waiting.execution?.lastOutcome?.code, 'RATE_LIMITED');
      assert.equal(starts, 1);

      const landedDependency = fixture.store.getTask(dependency.threadId)!;
      await fixture.store.transitionExecution(dependency.threadId, landedDependency.execution!.revision, current => {
        current.status = 'completed';
        current.execution!.run = undefined;
      });
      assert.equal(fixture.store.getTask(dependency.threadId)?.status, 'completed');
      await fixture.controller.scanAndDrain();
      await fixture.controller.scanAndDrain();
      const failed = await waitFor(fixture, task.threadId, current => current.status === 'failed');
      assert.equal(failed.reviewBlocked, undefined);
      assert.equal(failed.execution?.run, undefined);
      assert.equal(starts, 2);
      assert.deepEqual(fixture.runner.executions.map((execution) => execution.receiverSessionId), [reviewerSession, reviewerSession]);
    } finally { await fixture.cleanup(); }
  });

  test('a dependency deleted after a real reviewer park is failed after the quota callback settles its exited run', async () => {
    const fixture = await setupFixture();
    try {
      const task = reviewTask('thread_v2_review_deleted_dependency_quota');
      const dependency = createThread('thread_v2_review_deleted_dependency_quota_target');
      dependency.status = 'paused';
      await fixture.addRunnableThread(task);
      await fixture.addRunnableThread(dependency);
      const rework = new ReworkController(fixture.store, fixture.callbackManager);
      const originalSetQueuedState = (fixture.controller as any).setQueuedState.bind(fixture.controller);
      let parkedAndDeleted = false;
      (fixture.controller as any).setQueuedState = async (...args: any[]) => {
        if (!parkedAndDeleted) {
          await rework.blockReview({ threadId: task.threadId, waitingForThreadId: dependency.threadId,
            reason: 'wait for a dependency that will be deleted', by: 'reviewer' });
          await fixture.store.deleteTask(dependency.threadId, undefined, { preserveAssets: true });
          parkedAndDeleted = true;
        }
        return originalSetQueuedState(...args);
      };
      let starts = 0;
      fixture.runner.setOnExecute(async () => {
        starts++;
        const stderr = 'HTTP 429 quota exhausted. Retry after 90 seconds.';
        return { exitCode: 1, stderr, error: stderr,
          assessment: { success: false, errorCode: 'RATE_LIMITED', reason: stderr } } as any;
      });

      await fixture.controller.startExecution(task.threadId, 'review');
      const parked = await waitFor(fixture, task.threadId, current => current.reviewBlocked?.waitingForThreadId === dependency.threadId && !current.execution?.run);
      assert.equal(parked.execution?.queue?.reason, 'dependency');
      await fixture.controller.scanAndDrain();
      await fixture.controller.scanAndDrain();
      await fixture.controller.scanAndDrain();
      const settled = await waitFor(fixture, task.threadId, current => current.status === 'failed');
      assert.equal(parkedAndDeleted, true);
      assert.equal(fixture.store.getTask(dependency.threadId), undefined);
      assert.equal(settled.failure?.stage, 'review');
      assert.equal(settled.reviewFailure?.kind, 'unresolvable_park');
      assert.match(settled.reviewFailure?.reason || '', /dependenc|thread/i);
      assert.equal(settled.execution?.run, undefined);
      assert.equal(settled.execution?.queue, undefined);
      assert.equal(starts, 1);
    } finally { await fixture.cleanup(); }
  });

  test('a dependency deleted after a real reviewer park takes priority over transient backoff', async () => {
    const fixture = await setupFixture({ retryBackoffsMs: [10, 10] });
    try {
      const task = reviewTask('thread_v2_review_deleted_dependency_backoff');
      const dependency = createThread('thread_v2_review_deleted_dependency_backoff_target');
      dependency.status = 'paused';
      await fixture.addRunnableThread(task);
      await fixture.addRunnableThread(dependency);
      const rework = new ReworkController(fixture.store, fixture.callbackManager);
      const originalTransitionTask = (fixture.controller as any).transitionTask.bind(fixture.controller);
      let attemptCommit = false;
      let parkedAndDeleted = false;
      (fixture.controller as any).transitionTask = async (...args: any[]) => {
        if (attemptCommit && !parkedAndDeleted) {
          await rework.blockReview({ threadId: task.threadId, waitingForThreadId: dependency.threadId,
            reason: 'wait for a dependency that will be deleted', by: 'reviewer' });
          await fixture.store.deleteTask(dependency.threadId, undefined, { preserveAssets: true });
          parkedAndDeleted = true;
        }
        return originalTransitionTask(...args);
      };
      fixture.runner.setOnExecute(async () => {
        attemptCommit = true;
        return { exitCode: 1, error: 'network connection error', stderr: 'network connection error',
          assessment: { success: false, errorCode: 'NETWORK_ERROR', reason: 'network connection error' } } as any;
      });

      await fixture.controller.startExecution(task.threadId, 'review');
      const parked = await waitFor(fixture, task.threadId, current => current.reviewBlocked?.waitingForThreadId === dependency.threadId && !current.execution?.run);
      assert.equal(parked.execution?.queue?.reason, 'dependency');
      await fixture.controller.scanAndDrain();
      await fixture.controller.scanAndDrain();
      await fixture.controller.scanAndDrain();
      const settled = await waitFor(fixture, task.threadId, current => current.status === 'failed');
      assert.equal(parkedAndDeleted, true);
      assert.equal(settled.failure?.stage, 'review');
      assert.equal(settled.reviewFailure?.kind, 'unresolvable_park');
      assert.equal(settled.execution?.run, undefined);
      assert.equal(settled.execution?.next, undefined);
      assert.equal(settled.execution?.queue, undefined);
      assert.equal(settled.execution?.autoRetriesUsed, 0);
      assert.equal(fixture.runner.executions.length, 1);
    } finally { await fixture.cleanup(); }
  });
});
