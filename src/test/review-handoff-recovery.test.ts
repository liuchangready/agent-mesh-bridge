import * as assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { test } from 'node:test';
import { CancellationRegistry } from '../bridge/cancellation-registry';
import { setProcessProbeProvider } from '../bridge/platform';
import { recoverTimedOutReviewHandoff, resumeParkedPausedRework } from '../bridge/review-handoff-recovery';
import { TaskStore } from '../bridge/task-store';
import { createThread } from './unified-execution-fixture';

test('requeues only the unstarted round backed by its original reviewer exit receipt', async (t) => {
  const storage = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-review-handoff-'));
  const store = new TaskStore(storage);
  t.after(() => {
    setProcessProbeProvider(undefined);
    store.dispose();
    fs.rmSync(storage, { force: true, recursive: true });
  });

  const task = createThread('thread_timed_out_review', 'review');
  const control = task.execution!;
  const at = new Date().toISOString();
  const sourceRunId = 'original-review-run';
  const timeout = { code: 'TIMEOUT', reason: 'Review exceeded its active budget', at };
  task.artifactDir = path.join(storage, 'artifacts');
  task.status = 'failed';
  task.failure = { ...timeout, stage: 'review', round: 2 };
  task.currentRound = 2;
  task.rounds[0].status = 'completed';
  task.rounds.push({ round: 2, type: 'rework', status: 'running', prompt: 'Original reviewer feedback', durationMs: 0, timestamp: at });
  control.attempt = 1;
  control.budget.spentActiveMs = control.budget.limitMs;
  control.lastOutcome = timeout;
  control.next = { phase: 'develop', round: 2, sourceRunId };
  store.upsertTask(task);
  const old = store.reloadTask(task.threadId)!;

  const scopeId = 'e6300bd0-ebcb-4d95-b070-5fb0810fccba';
  const workerLog = path.join(task.artifactDir, 'worker_log');
  fs.mkdirSync(workerLog, { recursive: true });
  const prefix = path.join(workerLog, 'bridge-job-' + scopeId);
  const bound = { backend: 'windows-job', id: scopeId, scopeId, prefix, threadId: task.threadId, runId: sourceRunId,
    operationId: control.operationId, generation: control.generation, launchId: 'original-launch', pid: 12345, birthId: '789012' };
  const done = { ...bound, gate: 'closed', receiptSource: 'windows-job-helper-v1', activeProcesses: 0, result: 'exited',
    completedAt: at, launcherPid: bound.pid, launcherBirthId: bound.birthId };
  fs.writeFileSync(prefix + '.bound', JSON.stringify(bound));
  fs.writeFileSync(prefix + '.gate', 'allow');
  const writeDone = (record = done) => fs.writeFileSync(prefix + '.done', JSON.stringify(record));
  const recover = (round = 2) => recoverTimedOutReviewHandoff(store, task.threadId, round, scopeId);

  writeDone();
  await assert.rejects(recover(3), /no unstarted rework handoff/);
  for (const different of [{ runId: 'other-run' }, { operationId: 'other-operation' }, { generation: 2 },
    { launchId: 'other-launch' }, { launcherBirthId: 'other-birth' }, { activeProcesses: 1 }]) {
    writeDone({ ...done, ...different });
    await assert.rejects(recover(), /does not prove/);
  }
  writeDone();
  setProcessProbeProvider(() => 'unknown');
  await assert.rejects(recover(), /launcher has not been confirmed exited/);
  setProcessProbeProvider(() => 'alive');
  await assert.rejects(recover(), /launcher has not been confirmed exited/);
  setProcessProbeProvider(() => {
    writeDone({ ...done, activeProcesses: 1 });
    return 'exited';
  });
  await assert.rejects(recover(), /does not prove/);
  assert.deepEqual(store.reloadTask(task.threadId), old, 'a changed or unknown receipt cannot update the ledger');

  writeDone();
  setProcessProbeProvider((pid, birthId) => pid === bound.pid && birthId === bound.birthId ? 'exited' : 'unknown');
  const recovered = await recover();
  assert.equal(recovered.status, 'queued');
  assert.equal(recovered.queuePhase, 'development');
  assert.equal(recovered.execution!.phase, 'develop');
  assert.equal(recovered.execution!.round, 2);
  assert.equal(recovered.execution!.attempt, 0);
  assert.equal(recovered.execution!.budget.spentActiveMs, 0);
  assert.equal(recovered.execution!.revision, old.execution!.revision + 1);
  assert.equal(recovered.execution!.lastOutcome?.code, 'REVIEW_HANDOFF_RECOVERED');
  assert.deepEqual(recovered.execution!.next, old.execution!.next);
  assert.deepEqual(recovered.rounds, old.rounds);
  assert.deepEqual(recovered.workspace, old.workspace);
  assert.equal(recovered.receiverSessionId, old.receiverSessionId);
  assert.equal(recovered.reviewerSessionId, old.reviewerSessionId);
  assert.equal(recovered.failure, undefined);
  assert.equal(recovered.finalSummary, undefined);
  assert.equal(recovered.interruptions?.at(-1)?.kind, 'timeout');
  const persisted = store.reloadTask(task.threadId);
  await assert.rejects(recover(), /no unstarted rework handoff/);
  assert.deepEqual(store.reloadTask(task.threadId), persisted);
});

test('resumes the user-paused original rework only after both parked-review processes exited', async t => {
  const storage = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-parked-rework-'));
  const store = new TaskStore(storage);
  t.after(() => {
    setProcessProbeProvider(undefined);
    store.dispose();
    fs.rmSync(storage, { force: true, recursive: true });
  });
  const task = createThread('thread_parked_rework', 'review');
  const control = task.execution!;
  const [requestedAt, pausedAt, sourceExit, parkedAt, parkedExit] = [0, 1000, 1010, 2000, 2100]
    .map(offset => new Date(Date.UTC(2026, 11, 2) + offset).toISOString());
  const interruption = { kind: 'paused' as const, reason: 'Manual pause', at: pausedAt, by: 'user' };
  task.artifactDir = path.join(storage, 'artifacts');
  task.status = 'reviewing';
  task.currentRound = 2;
  task.rounds[0].status = 'completed';
  task.rounds.push({ round: 2, type: 'rework', prompt: 'Continue original work', status: 'paused',
    timestamp: requestedAt, durationMs: 0, interruption });
  task.interruptions = [interruption];
  task.reviewBlocked = { at: parkedAt, by: 'caller', reason: 'Waiting for the original rework' };
  control.attempt = 2;
  control.budget.spentActiveMs = 50;
  control.queue = { reason: 'dependency', enteredAt: parkedAt };
  store.upsertTask(task);
  const old = store.reloadTask(task.threadId)!;

  const [sourceScope, parkedScope] = ['0f32ad53-2197-488b-bdb3-f3f0a936d91a', '7b8f3212-7620-4640-bba8-120df5feb26b'];
  const log = path.join(task.artifactDir, 'worker_log');
  fs.mkdirSync(log, { recursive: true });
  for (const [i, scopeId] of [sourceScope, parkedScope].entries()) {
    const prefix = path.join(log, 'bridge-job-' + scopeId);
    const bound = { backend: 'windows-job', id: scopeId, scopeId, prefix, launchId: `launch-${i}`, runId: `review-${i}`,
      threadId: task.threadId, operationId: control.operationId, generation: control.generation, pid: 3456 + i, birthId: String(789 + i) };
    fs.writeFileSync(prefix + '.bound', JSON.stringify(bound));
    fs.writeFileSync(prefix + '.gate', 'allow');
    fs.writeFileSync(prefix + '.done', JSON.stringify({ ...bound, receiptSource: 'windows-job-helper-v1', gate: 'closed',
      activeProcesses: 0, result: 'exited', completedAt: i ? parkedExit : sourceExit, launcherPid: bound.pid, launcherBirthId: bound.birthId }));
  }
  const resume = () => resumeParkedPausedRework(store, task.threadId, 2, sourceScope, parkedScope);
  await assert.rejects(resumeParkedPausedRework(store, task.threadId, 2, parkedScope, sourceScope), /handoff order/);
  setProcessProbeProvider(pid => pid === 3456 ? 'exited' : 'alive');
  await assert.rejects(resume(), /launcher has not been confirmed exited/);
  setProcessProbeProvider((pid, birthId) => (pid === 3456 && birthId === '789') || (pid === 3457 && birthId === '790') ? 'exited' : 'unknown');
  const cancellations = new CancellationRegistry(storage);
  cancellations.request(task.threadId, 'pause', 'A new pause raced the recovery');
  await assert.rejects(resume(), /cancellation or reviewer exit/);
  assert.deepEqual(store.reloadTask(task.threadId), old);
  cancellations.clear(task.threadId);

  const recovered = await resume();
  assert.equal(recovered.status, 'queued');
  assert.equal(recovered.reviewBlocked, undefined);
  assert.equal(recovered.execution!.queue, undefined);
  assert.deepEqual(recovered.execution!.next, { phase: 'develop', round: 2, sourceRunId: 'review-0' });
  assert.equal(recovered.execution!.budget.spentActiveMs, 0);
  assert.equal(recovered.execution!.attempt, 0);
  assert.equal(recovered.rounds.length, old.rounds.length);
  assert.equal(recovered.rounds[1].status, 'running');
  assert.equal(recovered.rounds[1].prompt, old.rounds[1].prompt);
  assert.equal(recovered.rounds[1].interruption, undefined);
  assert.deepEqual(recovered.interruptions, old.interruptions);
  assert.equal(recovered.receiverSessionId, old.receiverSessionId);
  assert.equal(recovered.reviewerSessionId, old.reviewerSessionId);
  assert.deepEqual(recovered.workspace, old.workspace);
  await assert.rejects(resume(), /no unstarted user-paused rework/);
});
