import { test } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { testWorkspace } from './workspace-fixture';
import { DelegationThread } from '../bridge/types';
import { failureFingerprint, noteMergeFailure, resetMergeBudget } from '../bridge/merge-recovery';
import { TaskStore } from '../bridge/task-store';
import { MergeCoordinator } from '../bridge/merge-coordinator';
import { ReworkController } from '../bridge/rework-controller';
import { ExecutionController } from '../bridge/execution-controller';
import { AgentDetector } from '../bridge/agent-detector';
import { AutonomousRunner } from '../bridge/autonomous-runner';
import { CallbackManager } from '../bridge/callback-manager';
import { archiveCompletedTaskLogs, isTerminalThreadStatus, removeTaskArtifacts, selectTasksToArchive } from '../bridge/task-summary';
import * as zlib from 'node:zlib';
import { TaskExecutionRegistry } from '../bridge/task-execution-registry';
import { TaskControlService } from '../bridge/task-control';

function task(root: string): DelegationThread {
  const now = new Date().toISOString();
  return {
    reviewFlow: 'dedicated',
    reviewBootstrap: { phase: 'confirmed', attempts: 1 },
    reviewerSessionCaptured: true,
    reviewerSessionId: 'reviewer-session', threadId: 'thread_merge_decision', title: 'merge', initiatorAgent: 'codex', targetAgent: 'claude_code',
    status: 'reviewing', currentRound: 1, createdAt: now, updatedAt: now,
    receiverSessionId: 'receiver-session', callerSessionId: 'reviewer-session', workspace: testWorkspace(root),
    summary: { lastPromptSnippet: '', lastOutputSnippet: '', totalDurationMs: 0 },
    rounds: [{ round: 1, type: 'initial', prompt: 'work', output: 'done', status: 'completed', durationMs: 0, timestamp: now }],
    worktree: { path: root, mainPath: root, approvedCommit: 'candidate', approvedSnapshot: { commit: 'candidate', tree: 'tree', sourceCommit: 'source' },
      integration: { phase: 'blocked', error: 'conflict', updatedAt: now } } };
}

test('merge failures count the sixth retry, reset on a different fingerprint and on a new generation', () => {
  const thread = task(os.tmpdir());
  for (let i = 0; i <= 5; i++) {
    const result = noteMergeFailure(thread, 'conflict', 'CONFLICT', 'same failure', ['a.txt']);
    assert.equal(result.consecutiveRetries, i); assert.equal(thread.status, 'reviewing');
  }
  assert.equal(noteMergeFailure(thread, 'conflict', 'CONFLICT', 'same failure', ['a.txt']).consecutiveRetries, 6);
  assert.equal(thread.status, 'failed'); assert.equal(thread.failure?.stage, 'merge'); assert.equal(thread.failure?.reason, 'same failure'); assert.equal(thread.failureRevision, 1); assert.equal(isTerminalThreadStatus(thread.status), true);
  resetMergeBudget(thread); thread.status = 'reviewing';
  assert.equal(noteMergeFailure(thread, 'conflict', 'CONFLICT', 'same failure', ['a.txt']).consecutiveRetries, 0);
  assert.equal(noteMergeFailure(thread, 'conflict', 'CONFLICT', 'same failure', ['b.txt']).consecutiveRetries, 0);
  assert.equal(thread.mergeControl!.retryGeneration, 1);
});

test('failure fingerprints ignore temporary paths and object ids but retain the failing paths', () => {
  const first = failureFingerprint('conflict', 'CONFLICT', `failed /tmp/one/file at ${'a'.repeat(40)}`, ['shared.txt']);
  const second = failureFingerprint('conflict', 'CONFLICT', `failed /tmp/two/file at ${'b'.repeat(40)}`, ['shared.txt']);
  assert.equal(first, second);
  assert.notEqual(first, failureFingerprint('conflict', 'CONFLICT', `failed /tmp/two/file at ${'b'.repeat(40)}`, ['other.txt']));
});

function setupDecisionFixture(t: import('node:test').TestContext) {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-merge-decision-'));
  const store = new TaskStore(root); const detector = new AgentDetector(); const callback = new CallbackManager(detector, root);
  const runner = new AutonomousRunner(detector);
  const rework = new ReworkController(store, callback);
  const controller = new ExecutionController(store, runner, callback, rework.getMergeCoordinator(), undefined, { ownsRuns: false });
  t.after(() => { controller.dispose(); store.dispose(); fs.rmSync(root, { recursive: true, force: true }); });
  const item = task(root);
  item.execution = { version: 2, revision: 1, operationId: 'review-decision', phase: 'review', round: 1,
    generation: 1, attempt: 0, autoRetriesUsed: 0, budget: { limitMs: 120_000, spentActiveMs: 0, maxAutoRetries: 2 } };
  return { store, rework, item };
}

test('merge decisions retain the question and queue merge for the same task', async (t) => {
  const { store, rework, item } = setupDecisionFixture(t);
  store.upsertTask(item);
  const stale = structuredClone(store.getTask(item.threadId)!);
  const first = await rework.requestMergeDecision(item.threadId, 'Which fix?', 'context', 'choose A', ['a.txt']);
  assert.equal(store.getTask(item.threadId)!.status, 'wait_decision');
  stale.updatedAt = new Date(Date.now() + 60_000).toISOString();
  store.upsertTask(stale);
  assert.equal(store.getTask(item.threadId)!.status, 'wait_decision');
  await rework.submitMergeDecision(item.threadId, 'Use A\nand retain B');
  const saved = store.reloadTask(item.threadId)!;
  assert.equal(saved.status, 'queued');
  assert.equal(saved.execution?.next?.phase, 'merge');
  assert.equal(saved.reviewerSessionId, item.reviewerSessionId);
  assert.equal(saved.decisions?.length, 1);
  assert.equal(saved.decisions[0].id, first.decisionId);
  assert.equal(saved.decisions[0].question, 'Which fix?');
  assert.equal(saved.decisions[0].answer, 'Use A\nand retain B');
  assert.deepEqual(saved.decisions[0].conflictFiles, ['a.txt']);
  assert.equal(saved.rounds.length, 1);
});

test('a review decision queues the same reviewer without creating a development round', async (t) => {
  const { store, rework, item } = setupDecisionFixture(t);
  item.worktree = undefined;
  store.upsertTask(item);
  await rework.requestMergeDecision(item.threadId, 'Which approach?', 'review context', 'A');
  await rework.submitMergeDecision(item.threadId, 'A');
  const saved = store.reloadTask(item.threadId)!;
  assert.equal(saved.status, 'queued');
  assert.equal(saved.execution?.next?.phase, 'review');
  assert.equal(saved.reviewerSessionId, item.reviewerSessionId);
  assert.equal(saved.rounds.length, 1);
});

test('retry_merge preserves the task identities and history while starting a new generation', async (t) => {
  const { store, rework, item } = setupDecisionFixture(t);
  item.status = 'failed';
  item.failure = { stage: 'merge', reason: 'conflict', at: item.updatedAt };
  item.failureRevision = 1;
  item.execution!.phase = 'merge';
  item.execution!.generation = 2;
  item.execution!.budget.spentActiveMs = 150;
  item.mergeHistory = [{ id: 'old', number: 1, at: item.updatedAt, phase: 'conflict', result: 'failed' }];
  store.upsertTask(item);
  const result = await rework.retryMerge(item.threadId);
  const saved = store.reloadTask(item.threadId)!;
  assert.equal(result.retryGeneration, 3);
  assert.equal(saved.status, 'queued');
  assert.equal(saved.execution?.budget.spentActiveMs, 0);
  assert.equal(saved.receiverSessionId, item.receiverSessionId);
  assert.equal(saved.reviewerSessionId, item.reviewerSessionId);
  assert.equal(saved.worktree!.approvedCommit, 'candidate');
  assert.deepEqual(saved.mergeHistory, item.mergeHistory);
});

test('pending stash metadata recovery survives stale writes and pause/resume without waking a reviewer', async () => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-stash-recovery-retry-'));
  const store = new TaskStore(root); const detector = new AgentDetector(); const callback = new CallbackManager(detector, root);
  let wakes = 0; callback.notifyReviewer = async () => { wakes++; return true; };
  const controller = new ReworkController(store, callback);
  const thread = task(root);
  thread.execution = { version: 2, revision: 1, operationId: 'landing-recovery-op', phase: 'review', round: 1,
    generation: 1, attempt: 0, autoRetriesUsed: 0, budget: { limitMs: 120_000, spentActiveMs: 0, maxAutoRetries: 2 } };
  thread.execution = { version: 2, revision: 1, operationId: 'stash-recovery-op', phase: 'review', round: 1,
    generation: 1, attempt: 0, autoRetriesUsed: 0,
    budget: { limitMs: 120_000, spentActiveMs: 0, maxAutoRetries: 2 } };
  thread.worktree!.integration!.stashRecoveryPending = true; thread.worktree!.integration!.stashRecoveryLockHeld = true;
  store.upsertTask(thread); const stale = structuredClone(thread);
  stale.updatedAt = new Date(Date.now() + 60_000).toISOString(); stale.worktree!.integration!.updatedAt = stale.updatedAt;
  stale.worktree!.approvedCommit = 'stale-candidate'; store.upsertTask(stale);
  assert.equal(store.getTask(thread.threadId)!.worktree!.integration!.stashRecoveryLockHeld, true);
  assert.equal(store.getTask(thread.threadId)!.worktree!.approvedCommit, 'candidate');
  await assert.rejects(() => controller.requestRework({ threadId: thread.threadId, feedback: 'change it' }), /pending recovery/i);
  await assert.rejects(() => controller.approveTask({ threadId: thread.threadId }), /pending recovery/i);
  await assert.rejects(() => controller.requestMergeDecision(thread.threadId, 'Choose?', '', ''), /pending recovery/i);
  const control = new TaskControlService(store, undefined, undefined, root);
  assert.equal((await control.pauseTask(thread.threadId, 'pause', 'test')).status, 'PAUSED');
  await assert.rejects(controller.resumePausedTask(thread.threadId), /V2 execution controller is unavailable/);
  assert.equal(store.getTask(thread.threadId)!.status, 'paused');
  assert.equal(store.getTask(thread.threadId)!.worktree!.integration!.stashRecoveryLockHeld, true);
  const saved = store.getTask(thread.threadId)!;
  assert.equal(wakes, 0);
  assert.equal(saved.worktree!.integration!.phase, 'blocked'); assert.equal(saved.worktree!.integration!.stashRecoveryPending, true);
  assert.equal(saved.callerSessionId, thread.callerSessionId); assert.equal(saved.receiverSessionId, thread.receiverSessionId);
  controller.dispose(); store.dispose(); fs.rmSync(root, { recursive: true, force: true });
});

test('pending checkout landing recovery rejects approval and rework without replacing the candidate', async () => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-landing-recovery-controls-'));
  const store = new TaskStore(root); const detector = new AgentDetector(); const callback = new CallbackManager(detector, root);
  const controller = new ReworkController(store, callback);
  const thread = task(root);
  thread.execution = { version: 2, revision: 1, operationId: 'landing-recovery-control-op', phase: 'review', round: 1,
    generation: 1, attempt: 0, autoRetriesUsed: 0, budget: { limitMs: 120_000, spentActiveMs: 0, maxAutoRetries: 2 } };
  thread.worktree!.integration!.landingRecoveryPending = true;
  const approved = thread.worktree!.approvedCommit;
  store.upsertTask(thread);
  const taskFile = path.join(thread.worktree!.path, 'later-user-file.txt');
  fs.writeFileSync(taskFile, 'preserve while recovery is pending\n');
  await assert.rejects(() => controller.approveTask({ threadId: thread.threadId }), /landed merge transaction.*pending recovery/i);
  await assert.rejects(() => controller.requestRework({ threadId: thread.threadId, feedback: 'replace candidate' }), /landed merge transaction.*pending recovery/i);
  const current = store.reloadTask(thread.threadId)!;
  assert.equal(current.worktree!.approvedCommit, approved);
  assert.equal(current.status, thread.status);
  assert.equal(current.worktree!.integration!.landingRecoveryPending, true);
  assert.equal(fs.readFileSync(taskFile, 'utf8'), 'preserve while recovery is pending\n');
  controller.dispose(); store.dispose(); fs.rmSync(root, { recursive: true, force: true });
});

test('Windows merge transaction publication retries transient EPERM atomically and preserves the old journal on persistent failure', { skip: process.platform !== 'win32' }, () => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-transaction-rename-'));
  const store = new TaskStore(root);
  const coordinator = new MergeCoordinator(store, root);
  const file = path.join(root, 'merge-transactions', 'thread_atomic_tx.json');
  fs.mkdirSync(path.dirname(file), { recursive: true });
  fs.writeFileSync(file, '{"phase":"old"}');
  let attempts = 0;
  (coordinator as any).__transactionRename = (source: string, destination: string) => {
    attempts++;
    if (attempts === 1) { const error: any = new Error('injected transient replacement conflict'); error.code = 'EPERM'; throw error; }
    fs.renameSync(source, destination);
  };
  (coordinator as any).writeTransaction(file, { phase: 'new' });
  assert.equal(attempts, 2);
  assert.deepEqual(JSON.parse(fs.readFileSync(file, 'utf8')), { phase: 'new' });

  const durableBeforeFailure = fs.readFileSync(file, 'utf8');
  let persistentAttempts = 0;
  (coordinator as any).__transactionRename = () => {
    persistentAttempts++;
    const error: any = new Error('injected persistent replacement conflict'); error.code = 'EPERM'; throw error;
  };
  assert.throws(() => (coordinator as any).writeTransaction(file, { phase: 'must-not-publish' }), /persistent replacement conflict/);
  assert.equal(persistentAttempts, 20, 'replacement retries are bounded');
  assert.equal(fs.readFileSync(file, 'utf8'), durableBeforeFailure, 'the prior recovery journal remains intact');
  store.dispose(); fs.rmSync(root, { recursive: true, force: true });
});

test('a historical merge decision cannot start a reviewer', async () => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-decision-restart-'));
  const store = new TaskStore(root); const detector = new AgentDetector(); const callback = new CallbackManager(detector, root);
  const controller = new ReworkController(store, callback);
  const thread = task(root); thread.reviewFlow = 'dedicated'; thread.reviewerSessionId = 'reviewer-session'; thread.reviewerSessionCaptured = true;
  thread.execution = undefined;
  thread.status = 'wait_decision';
  thread.mergeControl = { revision: 1, retryGeneration: 0, consecutiveRetries: 0, pendingDecisionId: 'old-decision' };
  store.upsertTask(thread);
  await assert.rejects(() => controller.submitMergeDecision(thread.threadId, 'Choose A'), /HISTORICAL_TASK_READ_ONLY/i);
  assert.equal(store.getTask(thread.threadId)?.status, 'wait_decision');
  assert.equal(store.getTask(thread.threadId)?.mergeControl?.pendingDecisionId, 'old-decision');
  controller.dispose(); store.dispose();
  fs.rmSync(root, { recursive: true, force: true });
});

test('nonterminal merge states remain unfinished and are not selected for archive', () => {
  const root = os.tmpdir();
  for (const status of ['merging', 'wait_decision', 'failed'] as const) {
    const thread = task(root); thread.status = status;
    if (status === 'failed') thread.failure = { stage: 'merge', reason: 'conflict', at: thread.updatedAt };
    assert.equal(isTerminalThreadStatus(status), status === 'failed');
    assert.deepEqual(selectTasksToArchive([thread], 0), []);
  }
});

test('a ledger full of merge waiting states has no capacity eviction candidate', () => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-merge-capacity-')); const store = new TaskStore(root);
  try {
    const states = ['merging', 'wait_decision', 'failed'] as const;
    const rows = new Map<string, DelegationThread>();
    for (let n = 0; n < 1000; n++) { const item = task(root); item.threadId = `thread_capacity_${n}`; item.status = states[n % states.length]; if (item.status === 'failed') item.failure = {stage: 'merge', reason: 'conflict', at: item.updatedAt}; rows.set(item.threadId, item); }
    (store as any).tasks = rows; (store as any).lastDirMtimeMs = Number.POSITIVE_INFINITY;
    assert.equal(store.canAcceptTask(), false);
  } finally { store.dispose(); fs.rmSync(root, { recursive: true, force: true }); }
});

test('merge Git and validation registrations do not consume agent concurrency slots', () => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-merge-slots-')); const registry = new TaskExecutionRegistry(root);
  try {
    const git = registry.begin('git-task', 1, 'merge-git');
    const validation = registry.begin('validation-task', 1, 'merge-validation');
    const reviewer = registry.begin('reviewer-task', 1, 'merge-reviewer');
    const developer = registry.begin('developer-task', 1, 'codex');
    assert.equal(registry.listOwners().length, 4);
    assert.deepEqual(registry.listAgentOwners().map((owner) => owner.threadId), ['developer-task']);
    registry.end(git); registry.end(validation); registry.end(reviewer); registry.end(developer);
  } finally { registry.dispose(); fs.rmSync(root, { recursive: true, force: true }); }
});

test('task archival includes merge history and complete merge log before cleanup', () => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-merge-archive-'));
  try {
    const thread = task(root); thread.status = 'completed'; thread.worktree = undefined; thread.artifactDir = path.join(root, 'task');
    const logPath = path.join(thread.artifactDir, 'merge_log', `${thread.threadId}_merge_1.log`);
    fs.mkdirSync(path.dirname(logPath), { recursive: true }); fs.writeFileSync(logPath, 'full merge output');
    thread.mergeHistory = [{ id: 'attempt', number: 1, at: thread.updatedAt, phase: 'attempt', result: 'started', logPath }];
    const archive = archiveCompletedTaskLogs(thread, root);
    const content = zlib.gunzipSync(fs.readFileSync(archive.tarGzPaths[0])).toString('utf8');
    assert.match(content, /full merge output/); assert.match(content, /mergeHistory/);
    removeTaskArtifacts(thread.threadId, root, { artifactDir: thread.artifactDir, keepArchive: true });
    assert.equal(fs.existsSync(logPath), false); assert.equal(fs.existsSync(archive.tarGzPaths[0]), true);
  } finally { fs.rmSync(root, { recursive: true, force: true }); }
});
