import { test } from 'node:test';
import * as assert from 'node:assert/strict';
import { TaskOperations, TaskOperationContext } from '../bridge/application/task-operations';
import { ReworkController } from '../bridge/rework-controller';
import { createThread, setupFixture } from './unified-execution-fixture';

function fixture() {
  const calls: unknown[][] = [];
  const record = (...args: unknown[]) => { calls.push(args); return Promise.resolve('ok'); };
  const thread = { threadId: 't', reviewFlow: 'dedicated', initiatorAgent: 'codex', status: 'reviewing',
    reviewerSessionId: 'session', callerSessionId: 'session', reviewerSessionCaptured: true,
    reviewBootstrap: { phase: 'confirmed' }, execution: { version: 2, revision: 1, operationId: 'op', phase: 'review',
      run: { id: 'run', role: 'reviewer', state: 'active' } } };
  const operations = new TaskOperations({ store: { getTask: () => thread }, dispatcher: { dispatchTask: record },
    rework: { requestRework: record, approveTask: record, blockReview: record, requestMergeDecision: record,
      submitMergeDecision: record, submitMergeResolution: record, retryMerge: record, resumeTask: record,
      retryTask: record, retargetTask: record }, control: { pauseTask: record },
    execution: { requestTaskDecision: record, submitTaskDecision: record } } as any);
  return { operations, calls, thread };
}
const reviewer: TaskOperationContext = { actor: { kind: 'reviewer', by: 'caller', sessionId: 'session', runId: 'run' }, admission: 'ready' };

test('review actions require the fixed session and current run, including during blocked startup', async () => {
  const { operations, calls, thread } = fixture();
  await operations.approve(reviewer, { threadId: 't' });
  assert.deepEqual(calls[0][1], { id: 'run', sessionId: 'session' });
  assert.throws(() => operations.approve({ ...reviewer, actor: { kind: 'reviewer', by: 'caller', sessionId: 'wrong', runId: 'run' } }, { threadId: 't' }), /session/);
  await operations.approve({ ...reviewer, admission: 'settle-review' }, { threadId: 't' });
  assert.deepEqual(calls[1][1], { id: 'run', sessionId: 'session', strict: true });
  thread.execution.run.id = 'new';
  assert.throws(() => operations.approve(reviewer, { threadId: 't' }), /reviewer run/);
});

test('receiver restrictions, startup admission, and override forwarding are enforced at the boundary', async () => {
  const { operations, calls } = fixture();
  const receiver: TaskOperationContext = { actor: { kind: 'receiver', by: 'agent', threadId: 't' }, admission: 'ready' };
  assert.throws(() => operations.dispatch(receiver, { title: 'x', prompt: 'y' }), /receiver/);
  assert.throws(() => operations.pause(receiver, 't', 'stop'), /receiver/);
  assert.throws(() => operations.requestDecision(receiver, 'other', { question: 'q', resumePoint: 'continue_develop' }), /own task/);
  const user: TaskOperationContext = { actor: { kind: 'user', by: 'user' }, admission: 'blocked' };
  assert.throws(() => operations.retry(user, 't'), /V2_STARTUP_BLOCKED/);
  await operations.pause(user, 't', 'stop');
  assert.deepEqual(calls[0], ['t', 'stop', 'user']);
  await operations.resume({ ...user, admission: 'ready' }, 't', { model: 'chosen', modelRequestedByUser: true });
  assert.deepEqual(calls[1], ['t', { model: 'chosen', modelRequestedByUser: true }]);
  assert.throws(() => operations.rework({ ...reviewer, admission: 'settle-review' }, { threadId: 't', feedback: 'x', model: 'chosen' }), /V2_STARTUP_BLOCKED/);
});

test('failed merge rejects ordinary retry before the real retry controller can change the ledger', async () => {
  const f = await setupFixture({ useFastLock: true });
  const rework = new ReworkController(f.store, f.callbackManager);
  try {
    const task = createThread('thread_failed_merge_gate', 'merge');
    task.status = 'failed';
    task.failure = { stage: 'merge', reason: 'merge failed', at: task.createdAt, round: 1 };
    f.addRunnableThread(task);
    let retryCalls = 0;
    const originalRetry = rework.retryTask.bind(rework);
    rework.retryTask = (...args) => { retryCalls++; return originalRetry(...args); };
    const operations = new TaskOperations({ store: f.store, rework, execution: f.controller,
      dispatcher: {} as any, control: {} as any });
    const ctx: TaskOperationContext = { actor: { kind: 'caller', by: 'caller' }, admission: 'ready' };
    const before = f.store.getTask(task.threadId)!;
    const generation = before.execution!.generation;
    assert.throws(() => operations.retry(ctx, task.threadId), /A failed merge only permits retry_merge, pause_task, or delete_task\./);
    const after = f.store.getTask(task.threadId)!;
    assert.equal(retryCalls, 0);
    assert.equal(after.status, 'failed');
    assert.equal(after.failure?.stage, 'merge');
    assert.equal(after.execution!.generation, generation);
    let mergeRetryCalls = 0;
    rework.retryMerge = async () => { mergeRetryCalls++; return { threadId: task.threadId, status: 'queued' as const, retryGeneration: generation + 1 }; };
    await operations.retryMerge(ctx, task.threadId);
    assert.equal(mergeRetryCalls, 1);
  } finally {
    rework.dispose();
    await f.cleanup();
  }
});

test('decision requests require bound reviewer or receiver; a user can answer', async () => {
  const { operations, calls } = fixture();
  const user: TaskOperationContext = { actor: { kind: 'user', by: 'user' }, admission: 'ready' };
  const caller: TaskOperationContext = { actor: { kind: 'caller', by: 'agent' }, admission: 'ready' };
  const unbound: TaskOperationContext = { actor: { kind: 'receiver', by: 'agent' }, admission: 'ready' };
  const receiver: TaskOperationContext = { actor: { kind: 'receiver', by: 'agent', threadId: 't' }, admission: 'ready' };
  const input = { question: 'Which?', resumePoint: 'continue_review' as const };
  for (const ctx of [user, caller, unbound]) {
    assert.throws(() => operations.requestDecision(ctx, 't', input), /decision request requires|only for its own task/);
  }
  assert.throws(() => operations.requestDecision({ ...reviewer, actor: { kind: 'reviewer', by: 'caller', sessionId: 'wrong', runId: 'run' } }, 't', input), /session/);
  assert.equal(calls.length, 0);
  await operations.requestDecision(reviewer, 't', input);
  await operations.requestDecision(receiver, 't', { ...input, resumePoint: 'continue_develop' });
  await operations.submitDecision(user, 't', 'decision', 'answer');
  assert.deepEqual(calls, [
    ['t', input, { id: 'run', sessionId: 'session' }],
    ['t', { ...input, resumePoint: 'continue_develop' }, undefined],
    ['t', 'decision', 'answer', 'user'],
  ]);
});
