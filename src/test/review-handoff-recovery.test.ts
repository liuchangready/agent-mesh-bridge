import * as assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { test } from 'node:test';
import { CancellationRegistry } from '../bridge/cancellation-registry';
import { ExecutionController } from '../bridge/execution-controller';
import { setProcessProbeProvider } from '../bridge/platform';
import { recoverConfirmedBootstrapHandoff, recoverRebootedReview, recoverTimedOutReviewHandoff, resumeParkedPausedRework } from '../bridge/review-handoff-recovery';
import { nativeSessionNamespace, SessionOwnershipStore } from '../bridge/session-ownership';
import { TaskStore } from '../bridge/task-store';
import { createThread, setupFixture } from './unified-execution-fixture';

test('recovers a receiptless reviewer only after the matched Windows run predates the boot', async t => {
  const fixture = await setupFixture({ useFastLock: true });
  const { store, controller } = fixture;
  t.after(async () => {
    setProcessProbeProvider(undefined);
    await fixture.cleanup();
  });

  const task = createThread('thread_rebooted_review', 'review');
  task.status = 'reviewing';
  task.rounds[0].status = 'completed';
  task.artifactDir = path.join(fixture.dir, 'artifacts');
  const workerLog = path.join(task.artifactDir, 'worker_log');
  fs.mkdirSync(workerLog, { recursive: true });
  const scopeId = '113a56e4-0000-4000-b000-b44e39a0c000';
  const control = task.execution!;
  const owner = { pid: 12344, birthId: '134409278776437945' };
  const child = { pid: 12345, birthId: '134409278776437947' };
  const descendant = { pid: 12346, birthId: '134409278776437948' };
  const scope = {
    backend: 'windows-job' as const, id: scopeId, scopeId,
    prefix: path.join(fs.realpathSync(workerLog), 'bridge-job-' + scopeId),
    threadId: task.threadId, runId: 'abandoned-review-run', operationId: control.operationId,
    generation: control.generation, launchId: 'abandoned-review-launch',
  };
  const run = control.run = {
    id: scope.runId, threadId: task.threadId, operationId: control.operationId, generation: control.generation,
    role: 'reviewer', state: 'active', step: 'executing', startedAt: task.createdAt,
    owner, child, processScopes: [scope], subtrees: [{ root: child, windowsJob: scope, descendants: [descendant] }],
  };
  fs.writeFileSync(scope.prefix + '.bound', JSON.stringify({ ...scope, ...child }));
  fs.writeFileSync(scope.prefix + '.gate', 'allow');
  fs.writeFileSync(scope.prefix + '.stop', '');
  fixture.addRunnableThread(task);
  const original = store.reloadTask(task.threadId)!;

  const boot = { bootRecordId: 94013, bootFileTime: '134409297895000000', earliestFileTime: '134409297895000000' };
  const recover = (checkOnly = false) => recoverRebootedReview(store, task.threadId, scopeId, checkOnly, async () => boot);

  setProcessProbeProvider(pid => pid === child.pid ? 'alive' : 'exited');
  assert.deepEqual(controller.inspectRunProcesses(run), { ownerStatus: 'exited', childStatus: 'alive', subtreeStatus: 'alive' });
  await assert.rejects(recover(), /identities have not all been confirmed exited/);
  setProcessProbeProvider(pid => pid === descendant.pid ? 'unknown' : 'exited');
  assert.deepEqual(controller.inspectRunProcesses(run), { ownerStatus: 'exited', childStatus: 'unknown', subtreeStatus: 'unknown' });
  await assert.rejects(recover(), /identities have not all been confirmed exited/);

  setProcessProbeProvider(() => 'exited');
  await assert.rejects(recoverRebootedReview(store, task.threadId, scopeId, false, async () => ({
    ...boot, earliestFileTime: descendant.birthId,
  })), /does not postdate every recorded reviewer process/);
  const cancellations = new CancellationRegistry(fixture.dir);
  await assert.rejects(recoverRebootedReview(store, task.threadId, scopeId, false, async () => {
    cancellations.request(task.threadId, 'pause', 'Pause raced reboot recovery');
    return boot;
  }), /pending cancellation/);
  cancellations.clear(task.threadId);

  const originalBound = fs.readFileSync(scope.prefix + '.bound', 'utf8');
  fs.writeFileSync(scope.prefix + '.bound', JSON.stringify({ ...scope, ...child, launchId: 'different-launch' }));
  await assert.rejects(recover(), /one matching standalone reviewer Job/);
  fs.writeFileSync(scope.prefix + '.bound', originalBound);
  assert.deepEqual(await recover(true), original);
  assert.deepEqual(store.reloadTask(task.threadId), original);

  const recovered = await recover();
  assert.equal(recovered.status, 'failed');
  assert.equal(recovered.failure?.stage, 'review');
  assert.equal(recovered.failure?.round, 1);
  assert.equal(recovered.execution?.run, undefined);
  assert.equal(recovered.execution?.lastOutcome?.code, 'REVIEW_OWNER_EXITED');
  assert.match(recovered.interruptions?.at(-1)?.reason || '', /Windows startup event 94013/);
  assert.equal(recovered.reviewerSessionId, original.reviewerSessionId);
  assert.deepEqual(recovered.rounds, original.rounds);
  assert.equal(fs.existsSync(scope.prefix + '.done'), false);
  assert.equal(fs.readFileSync(scope.prefix + '.bound', 'utf8'), originalBound);
  assert.equal(fixture.runner.executions.length, 0);

  const retryController = new ExecutionController(store, fixture.runner as any, fixture.callbackManager,
    undefined, undefined, { ownsRuns: false });
  try {
    const queued = await retryController.retryOperation(task.threadId);
    assert.equal(queued.status, 'queued');
    assert.equal(queued.execution?.phase, 'review');
    assert.equal(queued.execution?.round, 1);
    assert.equal(queued.reviewerSessionId, original.reviewerSessionId);
    assert.deepEqual(queued.rounds, original.rounds);
  } finally {
    retryController.dispose();
  }
});

test('retries a confirmed bootstrap by queuing the original developer round after proving reviewer exit', async t => {
  const fixture = await setupFixture({ useFastLock: true });
  const { dir: storage, store, runner, callbackManager } = fixture;
  const controller = new ExecutionController(store, runner as any, callbackManager, undefined, undefined, { ownsRuns: false });
  t.after(async () => {
    setProcessProbeProvider(undefined);
    controller.dispose();
    await fixture.cleanup();
  });

  const task = createThread('thread_confirmed_bootstrap', 'review');
  const control = task.execution!;
  const reviewerSession = '11111111-2222-4333-8444-555555555555';
  const namespace = nativeSessionNamespace('codex');
  const sourceRunId = 'original-bootstrap-run';
  const scopeId = 'e9c5afad-2fc4-4510-a381-172472a0bc89';
  task.artifactDir = path.join(storage, 'artifacts');
  task.worktree = { path: task.workspace!.executionPath, mainPath: storage,
    deliveryTarget: { branch: 'master', ref: 'refs/heads/master', repositoryPath: storage } };
  task.workspace!.dispatchAccepted = true;
  task.receiverSessionCaptured = false;
  task.reviewerSessionId = task.callerSessionId = reviewerSession;
  task.nativeSessionAssignments = { reviewer: { namespace, sessionEpoch: 1 } };
  const binding = new SessionOwnershipStore(storage).claim({
    agent: 'codex', namespace, sessionId: reviewerSession, threadId: task.threadId, role: 'reviewer', sessionEpoch: 1,
  });
  if (!binding.ok) throw new Error(binding.reason);

  const exitedAt = new Date(Date.parse(binding.record.createdAt) + 1).toISOString();
  const outcome = {
    code: 'EXECUTION_ERROR',
    reason: 'V2 native preparation run/operation/generation/role/phase/round/status identity is stale or invalid.',
    at: new Date(Date.parse(exitedAt) + 1).toISOString(),
  };
  task.status = 'failed';
  task.failure = { ...outcome, stage: 'review', round: 1 };
  task.failureRevision = 1; task.planRef = { planId: 'plan_test', nodeId: 'node', attemptNo: 1, intentId: 'dispatch' };
  task.targetModel = 'first-default'; task.planRetargetReceipts = [{ intentId: 'plan-retry', planRef: task.planRef, failureRevision: 1, stage: 'review', targetAgent: task.targetAgent, targetModel: task.targetModel, receiverSessionId: task.receiverSessionId!, reason: 'reason', acceptedAt: 'receipt-time' }];
  control.lastOutcome = outcome;
  control.purpose = 'bootstrap';
  control.generation = 3;
  store.upsertTask(task);
  const old = store.reloadTask(task.threadId)!;

  const workerLog = path.join(task.artifactDir, 'worker_log');
  fs.mkdirSync(workerLog, { recursive: true });
  await assert.rejects(controller.retryOperation(task.threadId), /no matching original reviewer Windows Job binding/);
  const prefix = path.join(workerLog, 'bridge-job-' + scopeId);
  const bound = { backend: 'windows-job', id: scopeId, scopeId, prefix, threadId: task.threadId, runId: sourceRunId,
    operationId: control.operationId, generation: 1, launchId: 'bootstrap-launch', pid: 12345, birthId: '789012' };
  fs.writeFileSync(prefix + '.bound', JSON.stringify(bound));
  fs.writeFileSync(prefix + '.gate', 'allow');
  fs.writeFileSync(prefix + '.done', JSON.stringify({ ...bound, gate: 'closed', receiptSource: 'windows-job-helper-v1',
    activeProcesses: 0, result: 'exited', completedAt: exitedAt, launcherPid: bound.pid, launcherBirthId: bound.birthId }));
  const recover = (checkOnly = false) => recoverConfirmedBootstrapHandoff(store, task.threadId, scopeId, checkOnly);

  setProcessProbeProvider(() => 'unknown');
  await assert.rejects(controller.retryOperation(task.threadId), /has not been confirmed exited/);
  setProcessProbeProvider((pid, birthId) => pid === bound.pid && birthId === bound.birthId ? 'exited' : 'unknown');
  const secondScope = path.join(workerLog, 'bridge-job-another.done');
  fs.writeFileSync(secondScope, '{}');
  await assert.rejects(controller.retryOperation(task.threadId), /more than one process scope/);
  fs.unlinkSync(secondScope);
  const cancellation = new CancellationRegistry(storage);
  cancellation.request(task.threadId, 'pause', 'Pause while the handoff is inspected');
  await assert.rejects(recover(), /pending cancellation/);
  cancellation.clear(task.threadId);
  assert.deepEqual(await recover(true), old);
  assert.deepEqual(store.reloadTask(task.threadId), old);

  const guard = { intentId: 'plan-retry', planRef: task.planRef, failureRevision: 1, stage: 'review' as const, retarget: { targetAgent: task.targetAgent, targetModel: 'first-default', receiverSessionId: task.receiverSessionId!, reason: 'reason', acceptedAt: 'receipt-time' } };
  const changed = store.reloadTask(task.threadId)!; await store.transitionExecution(task.threadId, changed.execution!.revision, fresh => { fresh.targetModel = 'user-change'; });
  await assert.rejects(controller.retryOperation(task.threadId, undefined, guard), /PLAN_RETARGET_SUPERSEDED/); assert.equal(store.reloadTask(task.threadId)!.targetModel, 'user-change');
  const restore = store.reloadTask(task.threadId)!; await store.transitionExecution(task.threadId, restore.execution!.revision, fresh => { fresh.targetModel = 'first-default'; }); const beforeRetry = store.reloadTask(task.threadId)!;
  const recovered = await controller.retryOperation(task.threadId, undefined, guard);
  assert.equal(recovered.status, 'queued');
  assert.equal(recovered.queuePhase, 'development');
  assert.equal(recovered.execution!.phase, 'develop');
  assert.equal(recovered.execution!.purpose, undefined);
  assert.equal(recovered.execution!.generation, 3);
  assert.deepEqual(recovered.execution!.next, { phase: 'develop', round: 1, sourceRunId });
  assert.equal(recovered.execution!.lastOutcome?.code, 'BOOTSTRAP_HANDOFF_RECOVERED');
  assert.equal(recovered.execution!.revision, beforeRetry.execution!.revision + 1);
  assert.deepEqual(recovered.rounds, old.rounds);
  assert.deepEqual(recovered.worktree, old.worktree);
  assert.equal(recovered.reviewerSessionId, old.reviewerSessionId);
  assert.equal(recovered.receiverSessionId, old.receiverSessionId);
  assert.equal(recovered.failure, undefined);
  assert.equal(recovered.planRetryReceipts?.[0].intentId, 'plan-retry'); assert.equal(recovered.planRetryReceipts?.[0].generation, 3);
  assert.equal(runner.executions.length, 0);
  await assert.rejects(recover(), /no unstarted initial round/);
});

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
