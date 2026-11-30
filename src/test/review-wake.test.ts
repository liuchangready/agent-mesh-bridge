import { test, describe } from 'node:test';
import * as assert from 'node:assert/strict';
import * as os from 'node:os';
import { testWorkspace } from './workspace-fixture';
import { DelegationThread } from '../bridge/types';
import { applyReviewFailure, reopenFailedReview } from '../bridge/review-wake';

describe('review failure lifecycle', () => {
  const baseThread = (): DelegationThread => ({
    reviewFlow: 'dedicated',
    reviewBootstrap: { phase: 'confirmed', attempts: 1 },
    reviewerSessionCaptured: true,
    reviewerSessionId: 'caller-session-1',
    threadId: 'thread_review_failed_1',
    title: 'Review failed task',
    initiatorAgent: 'codex',
    targetAgent: 'deepseek_harness',
    status: 'reviewing',
    currentRound: 3,
    createdAt: '2026-10-23T10:00:00.000Z',
    updatedAt: '2026-10-23T11:00:00.000Z',
    receiverSessionId: 'session-receiver-1',
    callerSessionId: 'caller-session-1',
    workspace: testWorkspace(os.tmpdir()),
    summary: { lastPromptSnippet: '', lastOutputSnippet: '', totalDurationMs: 1_000 },
    rounds: [],
  });

  test('records a non-empty cause and marks the task as failed', () => {
    const thread = baseThread();

    const changed = applyReviewFailure(thread, {
      kind: 'unresolvable_park',
      reason: '等待外部 Client 控制投影修复\n（没有可等待的 thread）',
      by: 'watchdog',
    });

    assert.strictEqual(changed, true);
    assert.strictEqual(thread.status, 'failed'); assert.strictEqual(thread.failure?.stage, 'review'); assert.ok(thread.failure?.reason); assert.ok((thread.failureRevision || 0) > 0);
    assert.strictEqual(thread.reviewFailure?.kind, 'unresolvable_park');
    // The reason is normalized (newlines folded), never dropped.
    assert.match(thread.reviewFailure?.reason || '', /外部 Client 控制投影修复/);
    assert.doesNotMatch(thread.reviewFailure?.reason || '', /\n/);
    assert.strictEqual(thread.reviewFailure?.round, 3);
    assert.match(thread.summary.lastOutputSnippet, /Review failed/);
  });

  test('never downgrades a task that is no longer waiting for review', () => {
    for (const status of ['completed', 'running', 'paused', 'queued'] as const) {
      const thread = baseThread();
      thread.status = status;
      assert.strictEqual(
        applyReviewFailure(thread, { kind: 'retries_exhausted', reason: 'late failure' }),
        false,
        `a stale wake failure must not overwrite ${status}`,
      );
      assert.strictEqual(thread.status, status);
      assert.strictEqual(thread.reviewFailure, undefined);
    }
  });

  test('re-opening returns to reviewing and keeps the failure as history', () => {
    const thread = baseThread();
    applyReviewFailure(thread, { kind: 'retries_exhausted', reason: '唤醒重试耗尽' });

    assert.strictEqual(reopenFailedReview(thread), true);
    assert.strictEqual(thread.status, 'reviewing');
    assert.strictEqual(thread.reviewWake, undefined);
    assert.strictEqual(thread.reviewFailure?.reason, '唤醒重试耗尽', 'audit history is kept');
    assert.strictEqual(reopenFailedReview(thread), false, 'idempotent for non-failed tasks');
  });
});
