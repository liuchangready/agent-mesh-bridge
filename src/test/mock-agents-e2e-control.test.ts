import { test } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as path from 'node:path';
import { listPendingModelApprovals, submitModelApprovalDecision, type ModelApprovalRequest } from '../bridge/model-approval';
import { fixture, git, trace, waitForEvent, waitForTask } from './fixtures/mock-agent-e2e-fixture';

async function waitForModelApprovalRequest(storage: string): Promise<ModelApprovalRequest> {
  const deadline = Date.now() + 15_000;
  while (Date.now() < deadline) {
    const pending = listPendingModelApprovals(storage);
    if (pending.length) {
      assert.equal(pending.length, 1, 'Only the explicit model switch should require approval');
      return pending[0];
    }
    await new Promise(resolve => setTimeout(resolve, 20));
  }
  throw new Error(`Timed out waiting for a model approval request; storage=${storage}`);
}

for (const switchTool of ['retarget_task', 'resume_task'] as const) {
  test(`mock v2 ${switchTool}: approved model switch resumes the original developer session`, { timeout: 180_000 }, async t => {
    const f = await fixture(t, { rounds: 2, pauseAt: { develop: 2 } });
    const gate = await waitForEvent(f.root, 'agent.pause-ready', entry =>
      entry.threadId === f.threadId && entry.role === 'worker' && entry.round === 2);
    const model = 'mock-worker-alternate';
    const override = { threadId: f.threadId, model, modelRequestedByUser: true };

    await assert.rejects(f.client.tool('retarget_task', override), /Pause the task first/i);
    assert.deepEqual(listPendingModelApprovals(f.storage), []);
    await f.client.tool('pause_task', { threadId: f.threadId, reason: 'Switch the developer model' });
    const paused = await waitForTask(f.root, f.threadId, task => task.status === 'paused' && !task.execution?.run, 60_000);
    assert.ok(paused.receiverSessionCaptured && paused.receiverSessionId);
    await waitForEvent(f.root, 'process.close', entry => entry.launchId === gate.launchId);

    const switchRequest = f.client.tool(switchTool, override);
    const [result, approval] = await Promise.all([
      switchRequest,
      (async () => {
        const request = await waitForModelApprovalRequest(f.storage);
        // Stand in for the dialog using the real cross-process approval channel.
        assert.equal(request.targetAgent, 'codex');
        assert.equal(request.defaultModel, 'mock-worker');
        assert.equal(request.requestedModel, model);
        const beforeApproval = await waitForTask(f.root, f.threadId, () => true);
        assert.equal(beforeApproval.status, 'paused');
        assert.equal(beforeApproval.targetModel, 'mock-worker');
        assert.equal(beforeApproval.execution?.run, undefined);
        assert.ok(submitModelApprovalDecision({ id: request.id, status: 'approved', by: 'user', at: new Date().toISOString() }, f.storage));
        return request;
      })(),
    ]);
    assert.equal(result.threadId, f.threadId);
    if (switchTool === 'retarget_task') {
      assert.equal(result.status, 'RETARGETED');
      assert.equal(result.sessionReset, false);
      const switched = await waitForTask(f.root, f.threadId, task => task.targetModel === model, 30_000);
      assert.equal(switched.status, 'paused');
      assert.equal(switched.execution?.run, undefined);
      await f.client.tool('resume_task', { threadId: f.threadId });
    }

    const completed = await waitForTask(f.root, f.threadId, task =>
      task.status === 'completed' && task.worktree?.integration?.phase === 'merged' && !task.execution?.run, 90_000);
    assert.equal(completed.receiverSessionId, paused.receiverSessionId);
    assert.equal(completed.reviewerSessionId, paused.reviewerSessionId);
    assert.equal(completed.worktree?.path, paused.worktree?.path);
    assert.equal(completed.targetAgent, 'codex');
    assert.equal(completed.targetModel, model);
    assert.equal(completed.modelApproval?.id, approval.id);
    assert.equal(completed.modelApproval?.status, 'approved');
    assert.deepEqual(completed.retargets?.map(({ fromModel, toModel, sessionReset }) => ({ fromModel, toModel, sessionReset })), [
      { fromModel: 'mock-worker', toModel: model, sessionReset: false },
    ]);
    const rounds = completed.rounds.filter(round => round.type !== 'approval');
    assert.deepEqual(rounds.map(round => [round.round, round.executorModel]), [[1, 'mock-worker'], [2, model]]);

    const agents = trace(f.root).filter(entry => entry.kind === 'agent.start' && entry.threadId === f.threadId);
    const workers = agents.filter(entry => entry.role === 'worker');
    assert.deepEqual(workers.map(entry => [entry.round, entry.resume, entry.model]), [
      [1, false, 'model="mock-worker"'],
      [2, true, 'model="mock-worker"'],
      [2, true, `model="${model}"`],
    ]);
    assert.ok(workers.every(entry => entry.sessionId === paused.receiverSessionId));
    assert.equal(workers[1].runId, gate.runId);
    assert.notEqual(workers[2].runId, gate.runId);
    const reviewers = agents.filter(entry => entry.role === 'reviewer');
    assert.equal(reviewers.length, 2);
    assert.ok(reviewers.every(entry => entry.model === 'model="mock-reviewer"'));
    assert.equal(completed.worktree?.validation?.result, 'passed');
    assert.equal(fs.readFileSync(path.join(f.repo, 'result.txt'), 'utf8'), 'round 2\n');
    f.finish();
  });
}

test('mock v2 retry_task: approved model switch retries the failed round in its original developer session', { timeout: 180_000 }, async t => {
  const f = await fixture(t, { rounds: 1, fault: 'nonzero-worker' });
  const failed = await waitForTask(f.root, f.threadId, task => task.status === 'failed' && !task.execution?.run);
  assert.equal(failed.failure?.stage, 'execution');
  assert.equal(failed.rounds[0].assessment?.errorCode, 'NONZERO_EXIT');
  assert.ok(failed.receiverSessionCaptured && failed.receiverSessionId);
  const model = 'mock-worker-alternate';
  fs.writeFileSync(path.join(f.root, 'mock-only.json'), JSON.stringify({ rounds: 1 }));

  const [result, approval] = await Promise.all([
    f.client.tool('retry_task', { threadId: f.threadId, model, modelRequestedByUser: true }),
    (async () => {
      const request = await waitForModelApprovalRequest(f.storage);
      assert.equal(request.requestedModel, model);
      const beforeApproval = await waitForTask(f.root, f.threadId, () => true);
      assert.equal(beforeApproval.status, 'failed');
      assert.equal(beforeApproval.targetModel, 'mock-worker');
      assert.equal(beforeApproval.execution?.generation, failed.execution?.generation);
      assert.ok(submitModelApprovalDecision({ id: request.id, status: 'approved', by: 'user', at: new Date().toISOString() }, f.storage));
      return request;
    })(),
  ]);
  assert.equal(result.status, 'RETRYING');
  const completed = await waitForTask(f.root, f.threadId, task =>
    task.status === 'completed' && task.worktree?.integration?.phase === 'merged' && !task.execution?.run, 90_000);
  assert.equal(completed.receiverSessionId, failed.receiverSessionId);
  assert.equal(completed.targetModel, model);
  assert.equal(completed.modelApproval?.id, approval.id);
  assert.equal(completed.modelApproval?.status, 'approved');
  assert.deepEqual(completed.rounds.filter(round => round.type !== 'approval').map(round => [round.round, round.executorModel]), [[1, model]]);
  const workers = trace(f.root).filter(entry => entry.kind === 'agent.start' && entry.threadId === f.threadId && entry.role === 'worker');
  assert.deepEqual(workers.map(entry => [entry.round, entry.resume, entry.model]), [
    [1, false, 'model="mock-worker"'],
    [1, true, `model="${model}"`],
  ]);
  assert.ok(workers.every(entry => entry.sessionId === failed.receiverSessionId));
  assert.notEqual(workers[0].runId, workers[1].runId);
  f.finish();
});

for (const fault of ['empty-worker', 'nonzero-worker', 'no-verdict', 'bad-bootstrap-token'] as const) {
  test(`mock agents fail closed: ${fault}`, { timeout: 180_000 }, async t => {
    const f = await fixture(t, { rounds: 1, fault });
    const task = await waitForTask(f.root, f.threadId, task => task.status === 'failed' && !task.execution?.run, 120_000);
    const events = trace(f.root);
    assert.equal(git(f.repo, 'rev-parse', 'HEAD'), f.base, 'Failed task must never advance the delivery target');
    assert.equal(fs.existsSync(path.join(f.root, 'validation.jsonl')), false);
    assert.equal(events.filter(entry => entry.kind === 'reviewer.verdict').length, 0);
    if (fault === 'bad-bootstrap-token') {
      assert.equal(task.reviewBootstrap?.phase, 'failed');
      assert.equal(events.filter(entry => entry.kind === 'agent.start' && entry.role === 'worker').length, 0);
    } else if (fault === 'no-verdict') {
      assert.equal(task.failure?.stage, 'review');
    } else {
      const round = task.rounds.find(round => round.type !== 'approval')!;
      assert.equal(round.assessment?.success, false);
      assert.equal(round.assessment?.errorCode, fault === 'empty-worker' ? 'EMPTY_OUTPUT' : 'NONZERO_EXIT');
      assert.equal(events.filter(entry => entry.kind === 'agent.start' && entry.role === 'reviewer').length, 0);
    }
    f.finish();
  });
}
