import { test } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { spawn, spawnSync } from 'child_process';
import { PlanNode, PlanRecord, PlanScheduler, PlanStore, verifyPlanDelivery } from '../bridge/planning';
import { TaskStore } from '../bridge/task-store';
import { AsyncDispatcher } from '../bridge/async-dispatcher';
import { ActiveAgentResolver } from '../bridge/active-agent-resolver';
import { AgentDetector } from '../bridge/agent-detector';
import { WorkspaceRegistry } from '../bridge/workspace';
import { DelegationThread } from '../bridge/types';
import { TaskOperations } from '../bridge/application/task-operations';
import { verifiedPlanTaskStatuses } from '../bridge/planning/scheduler';
import { pmSnapshot } from '../bridge/planning/mcp';

const home = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-plan-scheduler-home-'));
process.env.HOME = home; process.env.USERPROFILE = home;
function git(dir: string, ...args: string[]): string { const result = spawnSync('git', args, { cwd: dir, encoding: 'utf8', windowsHide: true }); if (result.status !== 0) throw new Error(result.stderr || String(result.error)); return result.stdout.trim(); }
function node(id: string, dependsOn: string[] = []): PlanNode { return { id, title: id, prompt: 'do work', dependsOn, agent: 'claude_code', reviewer: 'codex', origin: 'file', state: dependsOn.length ? 'pending' : 'ready', attempts: [], retriesUsed: 0 }; }
function record(workspaceId: string): PlanRecord { return { schema: 'mesh-plan/v1', planId: 'plan_20261203_120000_12345678', revision: 0, title: 'test', workspaceId, deliveryTarget: 'refs/heads/master', source: { path: '', sha256: '', importedAt: '', id: 'test' }, status: 'running', policy: { maxActiveTasks: 1, maxRetriesPerNode: 0, countWaitingAsActive: true }, pm: { agent: 'codex', sessionCaptured: false, consecutiveFailures: 0 }, nodes: [node('first'), node('next', ['first'])], eventCursor: 0, nextEventSeq: 1, createdAt: '', updatedAt: '' }; }
function dispatchOperations(tasks: TaskStore, dispatcher: AsyncDispatcher) {
  const ops = new TaskOperations({ store: tasks, dispatcher, rework: {} as never, control: {} as never, execution: {} as never });
  const ctx = { actor: { kind: 'user' as const, by: 'user' }, admission: 'ready' as const };
  return { dispatch: (params: import('../bridge/types').DispatchTaskParams, ref: import('../bridge/types').PlanRef, source?: import('../bridge/types').PlanReplacementGuard) => ops.dispatchPlan(ctx, params, ref, source), settleReplacement: (source: import('../bridge/types').PlanReplacementGuard, expected: 'created' | 'no_side_effects', proof?: import('../bridge/types').PlanReplacementCreatedProof) => ops.settlePlanReplacement(source, expected, proof), hasDispatchReservation: (ref: import('../bridge/types').PlanRef) => ops.hasPlanDispatchReservation(ref) };
}

test('plan pause keeps stopping distinct from confirmed task exit', async t => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-plan-pause-stopping-')); const store = new PlanStore(root); const p = record('workspace'); p.status = 'paused'; p.nodes = [p.nodes[0]]; const ref = { planId: p.planId, nodeId: 'first', attemptNo: 1, intentId: 'dispatch' }; const guard = { intentId: 'pause_first', planRef: ref, operationId: 'op', generation: 1, runId: 'run' };
  p.nodes[0].state = 'active'; p.nodes[0].threadId = 'thread'; p.nodes[0].attempts.push({ attemptNo: 1, action: 'dispatch', threadId: 'thread', intentId: 'dispatch', by: 'user', at: '', result: 'executed' });
  p.controlIntents = [{ intentId: 'pause', type: 'pause', by: 'user', state: 'executed', acceptedAt: '', pauseInFlight: true, pauseTargets: [{ threadId: 'thread', guard, state: 'executing' }] }]; await store.create(p);
  const task = { threadId: 'thread', planRef: ref, status: 'paused', execution: { operationId: 'op', generation: 1, run: { id: 'run', state: 'stopping' } }, planPauseReceipts: [{ ...guard, acceptedAt: '' }], workspace: { id: 'workspace', rootPath: root, executionPath: root }, worktree: { path: root, commonDir: root, deliveryTarget: { ref: 'refs/heads/master', repositoryPath: root } } } as unknown as DelegationThread;
  const scheduler = new PlanScheduler({ store, dispatch: async () => ({ state: 'no_side_effects' }), reconcile: () => ({ state: 'created', threadId: task.threadId, task }), getTask: () => task, delivered: () => false, maxActiveTasksCap: () => 1 });
  t.after(() => { scheduler.dispose(); fs.rmSync(root, { recursive: true, force: true, maxRetries: 20, retryDelay: 50 }); }); await scheduler.reconcile(p.planId); assert.equal(store.get(p.planId)!.controlIntents![0].pauseTargets![0].state, 'stopping');
  task.execution!.run = undefined; await scheduler.reconcile(p.planId); assert.equal(store.get(p.planId)!.controlIntents![0].pauseTargets![0].state, 'paused');
});

test('tombstoned bound task detaches once and can be explicitly replaced', async t => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-plan-detached-')); const repo = path.join(root, 'repo'); fs.mkdirSync(repo);
  git(repo, 'init', '-b', 'master'); git(repo, 'config', 'user.name', 'Test'); git(repo, 'config', 'user.email', 'test@example.test'); fs.writeFileSync(path.join(repo, 'file'), 'base'); git(repo, 'add', '.'); git(repo, 'commit', '-m', 'base');
  const storage = path.join(root, 'storage'); const tasks = new TaskStore(storage); const workspace = new WorkspaceRegistry(storage).register(repo); const store = new PlanStore(path.join(storage, 'plans')); const p = record(workspace.id); p.policy.maxRetriesPerNode = 1; await store.create(p);
  const dispatcher = new AsyncDispatcher(tasks, new ActiveAgentResolver(new AgentDetector())); let calls = 0;
  const deps = { store, dispatch: async (params: import('../bridge/types').DispatchTaskParams, ref: import('../bridge/types').PlanRef, source?: import('../bridge/types').PlanReplacementGuard) => { calls++; return dispatchOperations(tasks, dispatcher).dispatch(params, ref, source); }, settleReplacement: (source: import('../bridge/types').PlanReplacementGuard, expected: 'created' | 'no_side_effects', proof?: import('../bridge/types').PlanReplacementCreatedProof) => dispatchOperations(tasks, dispatcher).settleReplacement(source, expected, proof), hasDispatchReservation: (ref: import('../bridge/types').PlanRef) => dispatcher.hasPlanDispatchReservation(ref), reconcile: (ref: Parameters<typeof dispatcher.reconcilePlanDispatch>[0]) => dispatcher.reconcilePlanDispatch(ref), getTask: tasks.reloadTask.bind(tasks), isTaskDeleted: tasks.isTaskTombstoned.bind(tasks), delivered: verifyPlanDelivery, maxActiveTasksCap: () => 2 };
  const scheduler = new PlanScheduler(deps); scheduler.dispose(); t.after(() => { tasks.dispose(); fs.rmSync(root, { recursive: true, force: true, maxRetries: 20, retryDelay: 50 }); });
  await scheduler.acceptDispatch(p.planId, 'first', 'user', undefined, 'original'); await scheduler.reconcile(p.planId);
  const old = store.get(p.planId)!.nodes[0]; const oldId = old.threadId!; const oldPath = tasks.reloadTask(oldId)!.worktree!.path;
  await assert.rejects(scheduler.acceptReplace(p.planId, 'first', 'user', 'deleted', 'redo', 'replace', { threadId: oldId, attemptNo: 1, intentId: 'original' }), /not eligible/);
  const missing = new PlanScheduler({ ...deps, getTask: () => undefined, reconcile: () => ({ state: 'unknown', reason: 'unreadable ledger' }) }); missing.dispose(); await missing.reconcile(p.planId);
  const before = store.get(p.planId)!; assert.equal(before.nodes[0].state, 'active'); assert.equal(before.events?.filter(e => e.type === 'node_detached').length || 0, 0);
  await assert.rejects(missing.control(p.planId, 'resume', 'too-early'), /unresolved/);
  tasks.appendTombstone({ threadId: oldId, at: new Date().toISOString(), reason: 'test' }); assert.equal(tasks.isTaskTombstoned(oldId), true);
  await scheduler.reconcile(p.planId); const restarted = new PlanScheduler({ ...deps, store: new PlanStore(path.join(storage, 'plans')) }); restarted.dispose(); await restarted.reconcile(p.planId);
  let current = store.get(p.planId)!; assert.equal(current.nodes[0].state, 'detached'); assert.equal(current.nodes[0].threadId, oldId); assert.equal(current.nodes[1].state, 'blocked'); assert.equal(current.events!.filter(e => e.type === 'node_detached').length, 1); assert.equal(calls, 1);
  assert.equal(current.status, 'needs_attention'); await restarted.control(p.planId, 'resume', 'resume-after-proof');
  await assert.rejects(restarted.acceptReplace(p.planId, 'first', 'user', 'deleted', 'redo', 'wrong', { threadId: oldId, attemptNo: 2, intentId: 'original' }), /not confirmed/);
  const expected = { threadId: oldId, attemptNo: 1, intentId: 'original' }; await restarted.acceptReplace(p.planId, 'first', 'user', 'deleted', 'redo', 'replace', expected); await restarted.acceptReplace(p.planId, 'first', 'user', 'deleted', 'redo', 'replace', expected); await restarted.reconcile(p.planId);
  current = store.get(p.planId)!; assert.notEqual(current.nodes[0].threadId, oldId); assert.equal(current.nodes[0].attempts[0].threadId, oldId); assert.equal(current.nodes[0].retriesUsed, 1); assert.equal(calls, 2); assert.ok(fs.existsSync(oldPath));
});

test('an exclusive-group blocked replacement does not block another candidate', async t => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-replace-group-')); const store = new PlanStore(root); const p = record('workspace'); p.policy.maxActiveTasks = 2;
  p.nodes = [node('first'), node('next'), node('busy')]; p.nodes[0].exclusiveGroup = 'g'; p.nodes[2].exclusiveGroup = 'g'; const tasks = new Map<string, DelegationThread>();
  for (const n of p.nodes) { const threadId = `thread_${n.id}`; const ref = { planId: p.planId, nodeId: n.id, attemptNo: 1, intentId: `original-${n.id}` }; n.threadId = threadId; n.state = n.id === 'busy' ? 'active' : 'failed'; n.attempts = [{ attemptNo: 1, action: 'dispatch', intentId: ref.intentId, by: 'user', at: '', threadId }];
    tasks.set(threadId, { threadId, planRef: ref, status: n.id === 'busy' ? 'running' : 'failed', failureRevision: 1, failure: { stage: 'execution', reason: 'failed', at: '' }, workspace: { id: 'workspace', rootPath: root, executionPath: root }, worktree: { path: root, commonDir: root, deliveryTarget: { ref: 'refs/heads/master', repositoryPath: root } } } as DelegationThread);
    if (n.id !== 'busy') { n.pendingIntentId = `replacement-${n.id}`; n.retriesUsed = 1; n.attempts.push({ attemptNo: 2, action: 'replace', intentId: n.pendingIntentId, by: 'user', at: '' }); (p.replaceIntents ??= []).push({ intentId: n.pendingIntentId, nodeId: n.id, by: 'user', reason: 'redo', briefAddendum: 'redo', oldThreadId: threadId, failureRevision: 1, attemptNo: 2, acceptedAt: '', state: 'accepted' }); }
  }
  await store.create(p); const called: string[] = [];
  const scheduler = new PlanScheduler({ store, dispatch: async (_params, ref) => { called.push(ref.nodeId); return { state: 'unknown', reason: 'pending' }; }, settleReplacement: async () => {}, reconcile: ref => { const task = tasks.get(`thread_${ref.nodeId}`); return task && ref.attemptNo === 1 ? { state: 'created', threadId: task.threadId, task } : { state: 'unknown', reason: 'pending' }; }, getTask: id => tasks.get(id), delivered: () => false, maxActiveTasksCap: () => 2 });
  t.after(() => { scheduler.dispose(); fs.rmSync(root, { recursive: true, force: true, maxRetries: 20, retryDelay: 50 }); }); await scheduler.reconcile(p.planId); assert.deepEqual(called, ['next']);
});

test('two replacement reservations share one slot without deadlocking', async t => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-replace-fair-')); const repo = path.join(root, 'repo'); fs.mkdirSync(repo);
  git(repo, 'init', '-b', 'master'); git(repo, 'config', 'user.name', 'Test'); git(repo, 'config', 'user.email', 'test@example.test'); fs.writeFileSync(path.join(repo, 'file'), 'base'); git(repo, 'add', '.'); git(repo, 'commit', '-m', 'base');
  const storage = path.join(root, 'storage'); const tasks = new TaskStore(storage); const workspace = new WorkspaceRegistry(storage).register(repo); const store = new PlanStore(path.join(storage, 'plans')); const p = record(workspace.id);
  p.policy.maxRetriesPerNode = 1; p.policy.maxActiveTasks = 2; p.nodes[1].dependsOn = []; p.nodes[1].state = 'ready'; await store.create(p);
  const dispatcher = new AsyncDispatcher(tasks, new ActiveAgentResolver(new AgentDetector())); let calls = 0;
  const scheduler = new PlanScheduler({ store, dispatch: async (params: import('../bridge/types').DispatchTaskParams, ref: import('../bridge/types').PlanRef, source?: import('../bridge/types').PlanReplacementGuard) => { calls++; return dispatchOperations(tasks, dispatcher).dispatch(params, ref, source); }, settleReplacement: (source: import('../bridge/types').PlanReplacementGuard, expected: 'created' | 'no_side_effects', proof?: import('../bridge/types').PlanReplacementCreatedProof) => dispatchOperations(tasks, dispatcher).settleReplacement(source, expected, proof), hasDispatchReservation: (ref: import('../bridge/types').PlanRef) => dispatcher.hasPlanDispatchReservation(ref), reconcile: (ref: Parameters<typeof dispatcher.reconcilePlanDispatch>[0]) => dispatcher.reconcilePlanDispatch(ref), getTask: tasks.reloadTask.bind(tasks), delivered: verifyPlanDelivery, maxActiveTasksCap: () => 2 });
  scheduler.dispose(); t.after(() => { tasks.dispose(); fs.rmSync(root, { recursive: true, force: true, maxRetries: 20, retryDelay: 50 }); });
  for (const id of ['first', 'next']) { await scheduler.acceptDispatch(p.planId, id, 'user', undefined, `dispatch-${id}`); await scheduler.reconcile(p.planId); }
  for (const n of store.get(p.planId)!.nodes) { const task = tasks.reloadTask(n.threadId!)!; await tasks.transitionExecution(task.threadId, task.execution!.revision, row => { row.status = 'failed'; row.failureRevision = 1; row.failure = { stage: 'execution', reason: 'failed', at: '' }; row.execution!.run = undefined; row.execution!.next = undefined; row.execution!.queue = undefined; }); }
  await scheduler.reconcile(p.planId); let plan = store.get(p.planId)!; await store.update(p.planId, plan.revision, row => { row.policy.maxActiveTasks = 1; });
  for (const id of ['first', 'next']) await scheduler.acceptReplace(p.planId, id, 'user', 'redo', 'redo', `replace-${id}`, 1);
  assert.equal(scheduler.schedulingView(store.get(p.planId)!).slots, 1); await scheduler.reconcile(p.planId); plan = store.get(p.planId)!;
  assert.equal(calls, 3); assert.equal(plan.replaceIntents!.filter(i => i.state === 'executed').length, 1); assert.equal(plan.replaceIntents!.filter(i => i.state === 'accepted').length, 1);
  const active = plan.nodes.find(n => n.state === 'active')!; const task = tasks.reloadTask(active.threadId!)!;
  await tasks.transitionExecution(task.threadId, task.execution!.revision, row => { row.status = 'completed'; row.worktree!.integration = { phase: 'no_changes', sourceCommit: row.worktree!.baseCommit!, updatedAt: '' }; });
  await scheduler.reconcile(p.planId); assert.equal(calls, 4); assert.equal(store.get(p.planId)!.replaceIntents!.filter(i => i.state === 'executed').length, 2);
});

test('replacement recovery releases a reservation only on no-side-effects evidence', async t => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-replace-recovery-')); const store = new PlanStore(root); const p = record('workspace');
  p.nodes[0].state = 'failed'; p.nodes[0].threadId = 'old'; p.nodes[0].pendingIntentId = 'replacement'; p.nodes[0].retriesUsed = 1;
  p.nodes[0].attempts = [{ attemptNo: 1, action: 'dispatch', threadId: 'old', by: 'user', intentId: 'original', at: '' }, { attemptNo: 2, action: 'replace', by: 'user', intentId: 'replacement', at: '' }];
  p.replaceIntents = [{ intentId: 'replacement', nodeId: 'first', by: 'user', reason: 'redo', briefAddendum: 'redo', oldThreadId: 'old', failureRevision: 1, attemptNo: 2, acceptedAt: '', state: 'executing' }]; await store.create(p);
  let known = false; const scheduler = new PlanScheduler({ store, dispatch: async () => { throw new Error('unexpected'); }, settleReplacement: async () => {}, reconcile: () => known ? { state: 'no_side_effects' } : { state: 'unknown', reason: 'unknown' }, getTask: () => undefined, delivered: () => false, maxActiveTasksCap: () => 1 });
  t.after(() => { scheduler.dispose(); fs.rmSync(root, { recursive: true, force: true, maxRetries: 20, retryDelay: 50 }); });
  await scheduler.reconcile(p.planId); let current = store.get(p.planId)!; assert.equal(current.nodes[0].threadId, 'old'); assert.equal(current.nodes[0].retriesUsed, 1); assert.equal(current.replaceIntents![0].state, 'executing');
  known = true; await scheduler.reconcile(p.planId); current = store.get(p.planId)!; assert.equal(current.nodes[0].threadId, 'old'); assert.equal(current.nodes[0].retriesUsed, 0); assert.equal(current.replaceIntents![0].state, 'execution_failed');
});

test('terminal no-side-effects journal settles a reserved replacement without redispatch', async t => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-replace-no-effects-')); const store = new PlanStore(root); const p = record('workspace');
  p.nodes[0].state = 'failed'; p.nodes[0].threadId = 'old'; p.nodes[0].pendingIntentId = 'replacement'; p.nodes[0].retriesUsed = 1;
  p.nodes[0].attempts = [{ attemptNo: 1, action: 'dispatch', threadId: 'old', by: 'user', intentId: 'original', at: '' }, { attemptNo: 2, action: 'replace', by: 'user', intentId: 'replacement', at: '' }];
  p.replaceIntents = [{ intentId: 'replacement', nodeId: 'first', by: 'user', reason: 'redo', briefAddendum: 'redo', oldThreadId: 'old', failureRevision: 1, attemptNo: 2, acceptedAt: '', state: 'executing' }]; await store.create(p);
  const sourceRef = { planId: p.planId, nodeId: 'first', attemptNo: 1, intentId: 'original' }; const replacementRef = { planId: p.planId, nodeId: 'first', attemptNo: 2, intentId: 'replacement' };
  const task = { threadId: 'old', planReplacementReceipts: [{ sourceThreadId: 'old', sourceRef, replacementRef, failureRevision: 1, state: 'reserved', at: '' }] } as DelegationThread; let dispatches = 0; let settles = 0;
  const scheduler = new PlanScheduler({ store, dispatch: async () => { dispatches++; return { state: 'no_side_effects' }; }, hasDispatchReservation: () => true, settleReplacement: async (_guard, expected) => { assert.equal(expected, 'no_side_effects'); assert.equal(store.get(p.planId)!.replaceIntents![0].state, 'execution_failed'); assert.equal(store.get(p.planId)!.replaceIntents![0].sourceReleasePending, true); settles++; }, reconcile: () => ({ state: 'no_side_effects' }), getTask: () => task, delivered: () => false, maxActiveTasksCap: () => 1 });
  t.after(() => { scheduler.dispose(); fs.rmSync(root, { recursive: true, force: true, maxRetries: 20, retryDelay: 50 }); }); await scheduler.reconcile(p.planId); assert.equal(dispatches, 0); assert.equal(settles, 1); assert.equal(store.get(p.planId)!.nodes[0].retriesUsed, 0);
});

test('replacement waiting for a slot reconciles another completed task before dispatch', async t => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-replace-slot-')); const repo = path.join(root, 'repo'); fs.mkdirSync(repo);
  git(repo, 'init', '-b', 'master'); git(repo, 'config', 'user.name', 'Test'); git(repo, 'config', 'user.email', 'test@example.test'); fs.writeFileSync(path.join(repo, 'file'), 'base'); git(repo, 'add', '.'); git(repo, 'commit', '-m', 'base');
  const storage = path.join(root, 'storage'); const tasks = new TaskStore(storage); const workspace = new WorkspaceRegistry(storage).register(repo); const store = new PlanStore(path.join(storage, 'plans'));
  const p = record(workspace.id); p.policy.maxRetriesPerNode = 1; p.policy.maxActiveTasks = 2; p.nodes[1].dependsOn = []; p.nodes[1].state = 'ready'; await store.create(p);
  const dispatcher = new AsyncDispatcher(tasks, new ActiveAgentResolver(new AgentDetector())); let calls = 0;
  const scheduler = new PlanScheduler({ store, dispatch: async (params: import('../bridge/types').DispatchTaskParams, ref: import('../bridge/types').PlanRef, source?: import('../bridge/types').PlanReplacementGuard) => { calls++; return dispatchOperations(tasks, dispatcher).dispatch(params, ref, source); }, settleReplacement: (source: import('../bridge/types').PlanReplacementGuard, expected: 'created' | 'no_side_effects', proof?: import('../bridge/types').PlanReplacementCreatedProof) => dispatchOperations(tasks, dispatcher).settleReplacement(source, expected, proof), hasDispatchReservation: (ref: import('../bridge/types').PlanRef) => dispatcher.hasPlanDispatchReservation(ref), reconcile: (ref: Parameters<typeof dispatcher.reconcilePlanDispatch>[0]) => dispatcher.reconcilePlanDispatch(ref), getTask: tasks.reloadTask.bind(tasks), delivered: verifyPlanDelivery, maxActiveTasksCap: () => 2 });
  scheduler.dispose(); t.after(() => { tasks.dispose(); fs.rmSync(root, { recursive: true, force: true, maxRetries: 20, retryDelay: 50 }); });
  await scheduler.acceptDispatch(p.planId, 'first', 'user', undefined, 'first'); await scheduler.reconcile(p.planId);
  await scheduler.acceptDispatch(p.planId, 'next', 'user', undefined, 'next'); await scheduler.reconcile(p.planId);
  let plan = store.get(p.planId)!; const first = tasks.reloadTask(plan.nodes[0].threadId!)!; const second = tasks.reloadTask(plan.nodes[1].threadId!)!;
  await tasks.transitionExecution(first.threadId, first.execution!.revision, row => { row.status = 'failed'; row.failureRevision = 1; row.failure = { stage: 'execution', reason: 'failed', at: '' }; row.execution!.run = undefined; row.execution!.next = undefined; row.execution!.queue = undefined; });
  await scheduler.reconcile(p.planId); plan = store.get(p.planId)!; await store.update(p.planId, plan.revision, row => { row.policy.maxActiveTasks = 1; });
  await assert.rejects(scheduler.acceptReplace(p.planId, 'first', 'user', 'redo', 'redo work', 'stale', 2), /not confirmed/);
  await scheduler.acceptReplace(p.planId, 'first', 'user', 'redo', 'redo work', 'revoked', 1);
  await scheduler.localAction(p.planId, 'revoke-replacement', 'user', { type: 'revoke', targetIntentId: 'revoked' });
  assert.equal(store.get(p.planId)!.nodes[0].retriesUsed, 0); assert.equal(store.get(p.planId)!.nodes[0].pendingIntentId, undefined);
  await scheduler.acceptReplace(p.planId, 'first', 'user', 'redo', 'redo work', 'replacement', 1); await scheduler.reconcile(p.planId);
  assert.equal(calls, 2); assert.equal(store.get(p.planId)!.replaceIntents!.find(i => i.intentId === 'replacement')!.state, 'accepted'); assert.equal(scheduler.schedulingView(store.get(p.planId)!).slots, 0);
  await tasks.transitionExecution(second.threadId, second.execution!.revision, row => { row.status = 'completed'; row.worktree!.integration = { phase: 'no_changes', sourceCommit: row.worktree!.baseCommit!, updatedAt: '' }; });
  await scheduler.reconcile(p.planId); plan = store.get(p.planId)!;
  assert.equal(plan.nodes[1].state, 'completed'); assert.equal(plan.replaceIntents!.find(i => i.intentId === 'replacement')!.state, 'executed'); assert.equal(calls, 3);
});

test('replacement creates a new task on the latest target while preserving the failed task', async t => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-plan-replace-')); const repo = path.join(root, 'repo'); fs.mkdirSync(repo);
  git(repo, 'init', '-b', 'master'); git(repo, 'config', 'user.name', 'Test'); git(repo, 'config', 'user.email', 'test@example.test'); fs.writeFileSync(path.join(repo, 'file'), 'base'); git(repo, 'add', '.'); git(repo, 'commit', '-m', 'base');
  const storage = path.join(root, 'storage'); const tasks = new TaskStore(storage); const workspace = new WorkspaceRegistry(storage).register(repo); const store = new PlanStore(path.join(storage, 'plans'));
  const p = record(workspace.id); p.policy.maxRetriesPerNode = 1; await store.create(p);
  const dispatcher = new AsyncDispatcher(tasks, new ActiveAgentResolver(new AgentDetector())); let calls = 0;
  const deps = { store, dispatch: async (params: import('../bridge/types').DispatchTaskParams, ref: import('../bridge/types').PlanRef, source?: import('../bridge/types').PlanReplacementGuard) => { calls++; return dispatchOperations(tasks, dispatcher).dispatch(params, ref, source); }, settleReplacement: (source: import('../bridge/types').PlanReplacementGuard, expected: 'created' | 'no_side_effects', proof?: import('../bridge/types').PlanReplacementCreatedProof) => dispatchOperations(tasks, dispatcher).settleReplacement(source, expected, proof), hasDispatchReservation: (ref: import('../bridge/types').PlanRef) => dispatcher.hasPlanDispatchReservation(ref), reconcile: (ref: Parameters<typeof dispatcher.reconcilePlanDispatch>[0]) => dispatcher.reconcilePlanDispatch(ref), getTask: tasks.reloadTask.bind(tasks), delivered: verifyPlanDelivery, maxActiveTasksCap: () => 2 };
  const scheduler = new PlanScheduler(deps); scheduler.dispose(); t.after(() => { tasks.dispose(); fs.rmSync(root, { recursive: true, force: true, maxRetries: 20, retryDelay: 50 }); });
  await scheduler.acceptDispatch(p.planId, 'first', 'user', undefined, 'original'); await scheduler.reconcile(p.planId);
  const oldId = store.get(p.planId)!.nodes[0].threadId!; const old = tasks.reloadTask(oldId)!; const oldPath = old.worktree!.path;
  await tasks.transitionExecution(oldId, old.execution!.revision, task => { task.status = 'failed'; task.failureRevision = 1; task.failure = { stage: 'execution', reason: 'failed', at: new Date().toISOString() }; task.execution!.run = undefined; task.execution!.queue = undefined; task.execution!.next = undefined; });
  await scheduler.reconcile(p.planId); assert.equal(store.get(p.planId)!.nodes[0].state, 'failed');
  await scheduler.acceptReplace(p.planId, 'first', 'user', 'stale', 'redo', 'stale-replacement', 1);
  const uncertain = new PlanScheduler({ ...deps, reconcile: () => ({ state: 'unknown', reason: 'unreadable' }) }); uncertain.dispose(); await uncertain.reconcile(p.planId);
  assert.equal(store.get(p.planId)!.status, 'needs_attention');
  const oldFresh = tasks.reloadTask(oldId)!; await tasks.transitionExecution(oldId, oldFresh.execution!.revision, task => { task.failureRevision = 2; task.failure!.reason = 'new failure'; });
  await scheduler.reconcile(p.planId); let stalePlan = store.get(p.planId)!;
  assert.equal(stalePlan.replaceIntents!.find(i => i.intentId === 'stale-replacement')!.state, 'execution_failed'); assert.equal(stalePlan.nodes[0].retriesUsed, 0); assert.equal(stalePlan.nodes[0].threadId, oldId);
  await scheduler.control(p.planId, 'resume', 'resume-stale');
  fs.writeFileSync(path.join(repo, 'file'), 'new baseline'); git(repo, 'add', '.'); git(repo, 'commit', '-m', 'new baseline'); const head = git(repo, 'rev-parse', 'HEAD');
  const intent = await scheduler.acceptReplace(p.planId, 'first', 'user', 'redo', 'new approach', 'replace', 2);
  assert.equal((await scheduler.acceptReplace(p.planId, 'first', 'user', 'redo', 'new approach', 'replace', 2)).attemptNo, intent.attemptNo);
  assert.equal(store.get(p.planId)!.nodes[0].threadId, oldId); await scheduler.reconcile(p.planId);
  const node = store.get(p.planId)!.nodes[0]; assert.equal(node.retriesUsed, 1); assert.equal(node.attempts.length, 3); assert.equal(node.attempts[2].attemptNo, 3); assert.notEqual(node.threadId, oldId); assert.equal(calls, 2);
  const fresh = tasks.reloadTask(node.threadId!)!; assert.notEqual(fresh.worktree!.path, oldPath); assert.equal(git(fresh.worktree!.path, 'rev-parse', 'HEAD'), head); assert.ok(tasks.reloadTask(oldId)); assert.ok(fs.existsSync(oldPath));
  await scheduler.reconcile(p.planId); assert.equal(calls, 2);
  // Reconstruct the durable window after task creation but before plan binding.
  const saved = store.get(p.planId)!; await store.update(p.planId, saved.revision, current => { const n = current.nodes[0]; n.threadId = oldId; n.state = 'failed'; n.pendingIntentId = 'replace'; delete n.attempts[2].threadId; n.attempts[2].result = 'accepted'; current.replaceIntents!.find(i => i.intentId === 'replace')!.state = 'executing'; });
  const unknown = new PlanScheduler({ ...deps, reconcile: () => ({ state: 'unknown', reason: 'unreadable' }) }); await unknown.reconcile(p.planId); unknown.dispose();
  assert.equal(store.get(p.planId)!.nodes[0].threadId, oldId); assert.equal(store.get(p.planId)!.nodes[0].attempts.length, 3);
  const recovered = new PlanScheduler({ ...deps, store: new PlanStore(path.join(storage, 'plans')) }); await recovered.reconcile(p.planId); recovered.dispose();
  assert.equal(store.get(p.planId)!.nodes[0].threadId, fresh.threadId); assert.equal(calls, 2); assert.equal(store.get(p.planId)!.nodes[0].retriesUsed, 1);
  const after = store.get(p.planId)!; await store.update(p.planId, after.revision, current => { current.status = 'running'; current.nodes[0].state = 'failed'; });
  await assert.rejects(scheduler.acceptReplace(p.planId, 'first', 'user', 'again', 'again', 'too-many', 1), /budget exhausted/);
});

test('local actions are durable, replay-safe and revoke only an unstarted intent', async t => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-plan-local-')); const store = new PlanStore(root); const p = record('workspace');
  p.nodes[0].state = 'failed'; p.nodes[0].threadId = 'old'; p.nodes[0].observedFailures = [{ threadId: 'old', failureRevision: 1 }];
  p.nodes[0].attempts.push({ attemptNo: 1, action: 'dispatch', intentId: 'original', by: 'user', at: '', threadId: 'old' });
  p.dispatchIntents = [{ intentId: 'pending', nodeId: 'next', by: 'user', acceptedAt: '', state: 'accepted' }, { intentId: 'other', nodeId: 'next', by: 'user', acceptedAt: '', state: 'accepted' }]; await store.create(p);
  const task = { threadId: 'old', status: 'failed', failureRevision: 1, failure: { stage: 'execution', reason: 'failed', at: '' }, planRef: { planId: p.planId, nodeId: 'first', attemptNo: 1, intentId: 'original' }, workspace: { id: 'workspace', rootPath: root, executionPath: root }, worktree: { path: root, commonDir: root, deliveryTarget: { ref: 'refs/heads/master', repositoryPath: root } } } as DelegationThread;
  let unknown = true;
  const deps = { store, dispatch: async () => { throw new Error('unexpected'); }, reconcile: () => unknown ? ({ state: 'unknown' as const, reason: 'unknown' }) : ({ state: 'created' as const, threadId: task.threadId, task }), getTask: () => task, delivered: () => false, maxActiveTasksCap: () => 1 };
  const scheduler = new PlanScheduler(deps); scheduler.dispose(); t.after(() => fs.rmSync(root, { recursive: true, force: true, maxRetries: 20, retryDelay: 50 }));
  task.planRef!.attemptNo = 2; task.planRef!.intentId = 'mismatched';
  await assert.rejects(scheduler.localAction(p.planId, 'skip', 'user', { type: 'skip', nodeId: 'first', reason: 'obsolete' }), /not confirmed/);
  unknown = false;
  await assert.rejects(scheduler.localAction(p.planId, 'skip', 'user', { type: 'skip', nodeId: 'first', reason: 'obsolete' }), /not confirmed/);
  assert.equal(store.get(p.planId)!.nodes[0].state, 'failed');
  task.planRef!.attemptNo = 1; task.planRef!.intentId = 'original'; unknown = false;
  task.status = 'wait_decision'; await assert.rejects(scheduler.localAction(p.planId, 'skip', 'user', { type: 'skip', nodeId: 'first', reason: 'obsolete' }), /not confirmed/); task.status = 'failed';
  const skip = await scheduler.localAction(p.planId, 'skip', 'user', { type: 'skip', nodeId: 'first', reason: 'obsolete' });
  const reopened = new PlanScheduler({ ...deps, store: new PlanStore(root) }); reopened.dispose();
  assert.deepEqual(await reopened.localAction(p.planId, 'skip', 'user', { reason: 'obsolete', nodeId: 'first', type: 'skip' }), skip);
  await assert.rejects(scheduler.localAction(p.planId, 'skip', 'user', { type: 'skip', nodeId: 'first', reason: 'different' }), /identity conflict/);
  let current = store.get(p.planId)!; assert.equal(current.nodes[0].threadId, 'old'); assert.equal(current.nodes[0].attempts.length, 1); assert.equal(current.nodes[0].skippedReason, 'obsolete'); assert.equal(current.nodes[0].retriesUsed, 0); assert.equal(current.nodes[1].state, 'ready');
  await scheduler.localAction(p.planId, 'revoke', 'user', { type: 'revoke', targetIntentId: 'pending' });
  await assert.rejects(scheduler.localAction(p.planId, 'revoke-again', 'user', { type: 'revoke', targetIntentId: 'pending' }), /not pending/);
  await assert.rejects(scheduler.localAction(p.planId, 'skip-next', 'user', { type: 'skip', nodeId: 'next', reason: 'no' }), /cannot be skipped/);
  await assert.rejects(scheduler.localAction(p.planId, 'revoke-pm', 'pm', { type: 'revoke', targetIntentId: 'other' }), /Only users/);
  await scheduler.localAction(p.planId, 'escalate', 'pm', { type: 'escalate', message: 'need guidance' });
  await assert.rejects(scheduler.control(p.planId, 'resume', 'manual-resume'), /unresolved/);
  const restarted = new PlanStore(root); current = await restarted.sync(p.planId); assert.equal(current.status, 'needs_attention'); assert.equal(current.statusReason, 'need guidance'); assert.equal(current.dispatchIntents![0].state, 'rejected_at_execution'); assert.equal(current.dispatchIntents![1].state, 'accepted');
  const recovered = new PlanScheduler({ ...deps, store: restarted }); await recovered.reconcile(p.planId); recovered.dispose();
  assert.equal((await restarted.sync(p.planId)).dispatchIntents![0].state, 'rejected_at_execution');
});

test('resuming a paused plan closes it when its last bound task completed during pause', async t => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-plan-paused-completion-')); const store = new PlanStore(root); const p = record('workspace'); p.nodes = [p.nodes[0]];
  p.nodes[0].state = 'active'; p.nodes[0].threadId = 'existing'; p.nodes[0].attempts.push({ attemptNo: 1, action: 'dispatch', intentId: 'dispatch', by: 'user', at: '', threadId: 'existing', result: 'executed' });
  await store.create(p);
  const ref = { planId: p.planId, nodeId: 'first', attemptNo: 1, intentId: 'dispatch' };
  const task = { threadId: 'existing', planRef: ref, status: 'completed', workspace: { id: 'workspace', rootPath: root, executionPath: root }, worktree: { path: root, commonDir: root, deliveryTarget: { ref: 'refs/heads/master', repositoryPath: root } } } as DelegationThread;
  const scheduler = new PlanScheduler({ store, dispatch: async () => { throw new Error('unexpected dispatch'); }, reconcile: () => ({ state: 'created', threadId: task.threadId, task }), getTask: () => task, delivered: () => true, maxActiveTasksCap: () => 1 });
  scheduler.dispose(); t.after(() => fs.rmSync(root, { recursive: true, force: true, maxRetries: 20, retryDelay: 50 }));
  await scheduler.control(p.planId, 'pause', 'pause-completion'); await scheduler.reconcile(p.planId);
  assert.equal(store.get(p.planId)!.status, 'paused'); assert.equal(store.get(p.planId)!.nodes[0].state, 'completed');
  await scheduler.control(p.planId, 'resume', 'resume-completion'); await scheduler.reconcile(p.planId);
  assert.equal(store.get(p.planId)!.status, 'completed');
});

test('plan controls replay safely and cancellation preserves bound work', async t => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-plan-controls-')); const store = new PlanStore(root); const p = record('workspace');
  p.nodes[0].state = 'active'; p.nodes[0].threadId = 'existing'; p.nodes[0].attempts.push({ attemptNo: 1, action: 'dispatch', intentId: 'old', by: 'user', at: '', threadId: 'existing' });
  p.dispatchIntents = [{ intentId: 'pending', nodeId: 'next', by: 'user', acceptedAt: '', state: 'accepted' }]; await store.create(p);
  const scheduler = new PlanScheduler({ store, dispatch: async () => { throw new Error('unexpected dispatch'); }, reconcile: () => ({ state: 'unknown', reason: 'test' }), getTask: () => undefined, delivered: () => false, maxActiveTasksCap: () => 1 });
  // Prevent background triggers from racing these explicit control calls.
  scheduler.dispose(); t.after(() => fs.rmSync(root, { recursive: true, force: true, maxRetries: 20, retryDelay: 50 }));
  const pause = await scheduler.control(p.planId, 'pause', 'pause'); assert.deepEqual(await scheduler.control(p.planId, 'pause', 'pause'), pause);
  const restarted = new PlanScheduler({ store: new PlanStore(root), dispatch: async () => { throw new Error('unexpected dispatch'); }, reconcile: () => ({ state: 'unknown', reason: 'test' }), getTask: () => undefined, delivered: () => false, maxActiveTasksCap: () => 1 });
  await restarted.reconcile(p.planId); assert.equal(store.get(p.planId)!.status, 'paused');
  await scheduler.control(p.planId, 'resume', 'resume'); await scheduler.control(p.planId, 'cancel', 'cancel');
  await restarted.reconcile(p.planId); restarted.dispose();
  const current = await new PlanStore(root).sync(p.planId); assert.equal(current.status, 'cancelled'); assert.equal(current.nodes[0].threadId, 'existing');
  assert.equal(current.dispatchIntents![0].state, 'rejected_at_execution'); assert.equal(current.events?.filter(e => e.type === 'plan_started').length, 1);
  await assert.rejects(scheduler.control(p.planId, 'pause', 'cancel'), /identity conflict/);
});

test('failure observation waits for settled execution and survives scheduler restart', async t => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-plan-failure-')); const store = new PlanStore(root); const p = record('workspace');
  p.nodes[0].state = 'active'; p.nodes[0].threadId = 'thread_existing'; p.nodes[0].attempts.push({ attemptNo: 1, action: 'dispatch', intentId: 'i', by: 'user', at: '', threadId: 'thread_existing', result: 'executed' }); await store.create(p);
  const ref = { planId: p.planId, nodeId: 'first', attemptNo: 1, intentId: 'i' };
  const task = { threadId: 'thread_existing', planRef: ref, status: 'failed', failureRevision: 1, failure: { stage: 'execution', reason: 'failed', at: '' }, workspace: { id: 'workspace', rootPath: root, executionPath: root }, worktree: { path: root, commonDir: root, deliveryTarget: { ref: 'refs/heads/master', repositoryPath: root } }, execution: { run: { unconfirmed: true } } } as unknown as DelegationThread;
  const deps = { store, dispatch: async () => ({ state: 'no_side_effects' as const }), reconcile: () => ({ state: 'created' as const, threadId: task.threadId, task }), getTask: () => task, delivered: () => false, maxActiveTasksCap: () => 1 };
  const scheduler = new PlanScheduler(deps); t.after(() => { scheduler.dispose(); fs.rmSync(root, { recursive: true, force: true, maxRetries: 20, retryDelay: 50 }); });
  task.status = 'paused'; await scheduler.reconcile(p.planId);
  assert.equal(store.get(p.planId)!.events?.filter(e => e.type === 'node_failed').length || 0, 0);
  task.status = 'wait_decision'; await scheduler.reconcile(p.planId); await scheduler.reconcile(p.planId);
  assert.equal(store.get(p.planId)!.events?.filter(e => e.type === 'node_waiting_decision').length, 1);
  task.status = 'failed';
  await scheduler.reconcile(p.planId); assert.equal(store.get(p.planId)!.events?.filter(e => e.type === 'node_failed').length || 0, 0);
  task.execution!.run = undefined; task.execution!.queue = { reason: 'backoff' };
  await scheduler.reconcile(p.planId); assert.equal(store.get(p.planId)!.events?.filter(e => e.type === 'node_failed').length || 0, 0);
  task.execution!.queue = undefined;
  await scheduler.reconcile(p.planId); await new PlanScheduler(deps).reconcile(p.planId);
  const current = store.get(p.planId)!; assert.equal(current.nodes[0].state, 'failed'); assert.equal(current.nodes[1].state, 'blocked'); assert.equal(current.events?.filter(e => e.type === 'node_failed').length, 1);
  // The host may have been down throughout the queued/running intermediate states.
  task.failureRevision = 2; const restarted = new PlanScheduler({ ...deps, store: new PlanStore(root) });
  await restarted.reconcile(p.planId); await restarted.reconcile(p.planId); restarted.dispose();
  assert.equal(store.get(p.planId)!.events?.filter(e => e.type === 'node_failed').length, 2);
  assert.deepEqual(store.get(p.planId)!.nodes[0].observedFailures?.map(f => f.failureRevision), [1, 2]);
});

test('host scheduler executes one durable intent, binds task and follows verified Git delivery', async t => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-plan-scheduler-')); const repo = path.join(root, 'repo'); fs.mkdirSync(repo);
  git(repo, 'init', '-b', 'master'); git(repo, 'config', 'user.name', 'Test'); git(repo, 'config', 'user.email', 'test@example.test'); fs.writeFileSync(path.join(repo, 'file'), 'one'); git(repo, 'add', '.'); git(repo, 'commit', '-m', 'base');
  const storage = path.join(root, 'storage'); const tasks = new TaskStore(storage); const workspace = new WorkspaceRegistry(storage).register(repo);
  const store = new PlanStore(path.join(storage, 'plans')); const initial = record(workspace.id); await store.create(initial);
  const dispatcher = new AsyncDispatcher(tasks, new ActiveAgentResolver(new AgentDetector())); let calls = 0; let earlierEvidence = false;
  const deps = { store, dispatch: async (params: import('../bridge/types').DispatchTaskParams, ref: import('../bridge/types').PlanRef, source?: import('../bridge/types').PlanReplacementGuard) => { calls++; return dispatchOperations(tasks, dispatcher).dispatch(params, ref, source); }, settleReplacement: (source: import('../bridge/types').PlanReplacementGuard, expected: 'created' | 'no_side_effects', proof?: import('../bridge/types').PlanReplacementCreatedProof) => dispatchOperations(tasks, dispatcher).settleReplacement(source, expected, proof), hasDispatchReservation: (ref: import('../bridge/types').PlanRef) => dispatcher.hasPlanDispatchReservation(ref), reconcile: (ref: Parameters<typeof dispatcher.reconcilePlanDispatch>[0]) => { const evidence = dispatcher.reconcilePlanDispatch(ref); return earlierEvidence && evidence.state === 'created' ? { ...evidence, task: { ...evidence.task, status: 'queued' as const, updatedAt: '2020-01-01T00:00:00.000Z' } } : evidence; }, getTask: tasks.reloadTask.bind(tasks), delivered: verifyPlanDelivery, maxActiveTasksCap: () => 2 };
  const scheduler = new PlanScheduler(deps); const other = new PlanScheduler(deps);
  t.after(() => { scheduler.dispose(); other.dispose(); tasks.dispose(); fs.rmSync(root, { recursive: true, force: true, maxRetries: 20, retryDelay: 50 }); });
  const intent = await scheduler.acceptDispatch(initial.planId, 'first', 'user', undefined, 'one');
  assert.equal((await scheduler.acceptDispatch(initial.planId, 'first', 'user', undefined, 'one')).intentId, intent.intentId);
  await Promise.all([scheduler.reconcile(initial.planId), other.reconcile(initial.planId)]);
  let current = store.get(initial.planId)!; assert.equal(calls, 1); assert.equal(current.nodes[0].state, 'active'); assert.equal(current.nodes[0].attempts.length, 1);
  // Simulate loss of the host after task-side creation and before the plan binding.
  await store.update(initial.planId, current.revision, p => { const n = p.nodes[0]; n.state = 'dispatching'; n.pendingIntentId = 'one'; delete n.threadId; delete n.attempts[0].threadId; n.attempts[0].result = 'accepted'; p.dispatchIntents![0].state = 'executing'; });
  const beforeRunning = tasks.getTask(current.nodes[0].threadId!)!;
  await tasks.transitionExecution(beforeRunning.threadId, beforeRunning.execution!.revision, row => { row.status = 'running'; }); earlierEvidence = true;
  await other.reconcile(initial.planId); current = store.get(initial.planId)!;
  assert.equal(current.status, 'running'); assert.equal(current.nodes[0].state, 'active'); assert.equal(calls, 1); assert.equal(current.nodes[0].threadId, beforeRunning.threadId); assert.equal(current.nodes[0].attempts.length, 1);
  await other.reconcile(initial.planId); current = store.get(initial.planId)!;
  assert.equal(current.status, 'running'); assert.equal(current.nodes[0].threadId, beforeRunning.threadId); assert.equal(current.nodes[0].attempts.length, 1);
  const task = tasks.getTask(current.nodes[0].threadId!)!;
  fs.writeFileSync(path.join(task.worktree!.path, 'file'), 'delivered'); git(task.worktree!.path, 'add', 'file'); git(task.worktree!.path, 'commit', '-m', 'task');
  const approved = git(task.worktree!.path, 'rev-parse', 'HEAD'); git(repo, 'merge', '--no-ff', '-m', 'delivery', approved); const merged = git(repo, 'rev-parse', 'HEAD');
  await tasks.transitionExecution(task.threadId, task.execution!.revision, row => { row.status = 'completed'; row.worktree!.approvedCommit = approved; row.worktree!.integration = { phase: 'merged', mergedCommit: merged, updatedAt: new Date().toISOString() }; });
  await other.reconcile(initial.planId); current = store.get(initial.planId)!;
  assert.equal(current.status, 'running'); assert.equal(current.nodes[0].state, 'completed'); assert.equal(current.nodes[1].state, 'ready'); assert.equal(current.events?.filter(e => e.type === 'node_completed').length, 1);
  await other.reconcile(initial.planId); assert.equal(store.get(initial.planId)!.events?.length, 1);
});

test('restart after recording an attempt settles only a proven side-effect-free failure', async t => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-plan-before-dispatch-')); const store = new PlanStore(root); const p = record('workspace');
  p.nodes[0].state = 'dispatching'; p.nodes[0].pendingIntentId = 'i'; p.nodes[0].attempts.push({ attemptNo: 1, action: 'dispatch', intentId: 'i', by: 'user', at: '', result: 'accepted' }); p.dispatchIntents = [{ intentId: 'i', nodeId: 'first', by: 'user', acceptedAt: '', state: 'executing' }]; await store.create(p);
  let calls = 0; const scheduler = new PlanScheduler({ store, dispatch: async () => { calls++; return { state: 'no_side_effects' }; }, reconcile: () => ({ state: 'no_side_effects' }), getTask: () => undefined, delivered: () => false, maxActiveTasksCap: () => 1 });
  t.after(() => { scheduler.dispose(); fs.rmSync(root, { recursive: true, force: true, maxRetries: 20, retryDelay: 50 }); });
  await scheduler.reconcile(p.planId); const current = store.get(p.planId)!; assert.equal(current.nodes[0].state, 'ready'); assert.equal(current.nodes[0].attempts[0].result, 'execution_failed'); assert.equal(current.dispatchIntents![0].state, 'execution_failed'); assert.equal(current.events![0].type, 'intent_failed'); assert.equal(calls, 0);
});

test('recovery preserves unknown evidence and existing binding', async t => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-plan-recovery-')); const store = new PlanStore(root); const p = record('workspace');
  p.nodes[0].state = 'active'; p.nodes[0].threadId = 'thread_existing'; p.nodes[0].attempts.push({ attemptNo: 1, action: 'dispatch', intentId: 'i', by: 'user', at: '', threadId: 'thread_existing', result: 'executed' }); await store.create(p);
  let calls = 0; const scheduler = new PlanScheduler({ store, dispatch: async () => { calls++; return { state: 'no_side_effects' }; }, reconcile: () => ({ state: 'unknown', threadId: 'thread_existing', reason: 'unreadable evidence' }), getTask: () => undefined, delivered: () => false, maxActiveTasksCap: () => 1 });
  t.after(() => { scheduler.dispose(); fs.rmSync(root, { recursive: true, force: true, maxRetries: 20, retryDelay: 50 }); });
  await scheduler.reconcile(p.planId); const current = store.get(p.planId)!; assert.equal(current.status, 'needs_attention'); assert.equal(current.nodes[0].threadId, 'thread_existing'); assert.equal(current.nodes[0].attempts.length, 1); assert.equal(calls, 0);
});

for (const mismatch of ['missing', 'planRef', 'target'] as const) test(`task reconciliation preserves binding when fresh ${mismatch} evidence conflicts`, async t => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-plan-binding-')); const store = new PlanStore(root); const p = record('workspace');
  p.nodes[0].state = 'active'; p.nodes[0].threadId = 'thread_existing'; p.nodes[0].attempts.push({ attemptNo: 1, action: 'dispatch', intentId: 'i', by: 'user', at: '', threadId: 'thread_existing', result: 'executed' }); await store.create(p);
  const ref = { planId: p.planId, nodeId: 'first', attemptNo: 1, intentId: 'i' };
  const saved = { threadId: 'thread_existing', planRef: ref, status: 'queued', updatedAt: 'old', workspace: { id: 'workspace', rootPath: root, executionPath: root }, worktree: { path: root, commonDir: root, deliveryTarget: { ref: 'refs/heads/master', repositoryPath: root } } } as DelegationThread;
  const fresh = structuredClone(saved); fresh.status = 'running'; fresh.updatedAt = 'new';
  if (mismatch === 'planRef') fresh.planRef!.intentId = 'other';
  if (mismatch === 'target') fresh.worktree!.deliveryTarget!.ref = 'refs/heads/other';
  let calls = 0; const scheduler = new PlanScheduler({ store, dispatch: async () => { calls++; return { state: 'no_side_effects' }; }, reconcile: () => ({ state: 'created', threadId: 'thread_existing', task: saved }), getTask: () => mismatch === 'missing' ? undefined : fresh, delivered: () => false, maxActiveTasksCap: () => 1 });
  t.after(() => { scheduler.dispose(); fs.rmSync(root, { recursive: true, force: true, maxRetries: 20, retryDelay: 50 }); });
  await scheduler.reconcile(p.planId); const current = store.get(p.planId)!;
  assert.equal(current.status, 'needs_attention'); assert.equal(current.nodes[0].threadId, 'thread_existing'); assert.equal(current.nodes[0].attempts.length, 1); assert.equal(calls, 0);
});

test('watermark uses the fresh task state when an earlier paused snapshot is stale', async t => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-plan-slot-state-')); const store = new PlanStore(root); const p = record('workspace');
  p.policy.countWaitingAsActive = false; p.nodes[0].state = 'active'; p.nodes[0].threadId = 'thread_existing'; p.nodes[0].attempts.push({ attemptNo: 1, action: 'dispatch', intentId: 'i', by: 'user', at: '', threadId: 'thread_existing', result: 'executed' }); p.nodes[1].dependsOn = []; p.nodes[1].state = 'ready'; await store.create(p);
  const ref = { planId: p.planId, nodeId: 'first', attemptNo: 1, intentId: 'i' };
  const saved = { threadId: 'thread_existing', planRef: ref, status: 'paused', updatedAt: 'old', workspace: { id: 'workspace', rootPath: root, executionPath: root }, worktree: { path: root, commonDir: root, deliveryTarget: { ref: 'refs/heads/master', repositoryPath: root } } } as DelegationThread;
  const fresh = structuredClone(saved); fresh.status = 'running'; fresh.updatedAt = 'new';
  const scheduler = new PlanScheduler({ store, dispatch: async () => { throw new Error('unexpected dispatch'); }, reconcile: () => ({ state: 'created', threadId: saved.threadId, task: saved }), getTask: () => fresh, delivered: () => false, maxActiveTasksCap: () => 1 });
  t.after(() => { scheduler.dispose(); fs.rmSync(root, { recursive: true, force: true, maxRetries: 20, retryDelay: 50 }); });
  assert.equal(scheduler.schedulingView(store.get(p.planId)!).slots, 0);
  await assert.rejects(scheduler.acceptDispatch(p.planId, 'next', 'user'), /NO_SLOT/);
  const reader = () => ({ taskStatus: verifiedPlanTaskStatuses(p, { reconcile: () => ({ state: 'created', threadId: saved.threadId, task: saved }), getTask: () => fresh }), maxActiveTasksCap: 1 });
  assert.equal(pmSnapshot(p, reader).slots, 0);
  fresh.status = 'paused'; assert.equal(pmSnapshot(p, reader).slots, 1);
  fresh.status = 'wait_decision'; assert.equal(pmSnapshot(p, reader).slots, 1);
  const wrong = structuredClone(fresh); wrong.planRef!.intentId = 'other';
  assert.equal(pmSnapshot(p, () => ({ taskStatus: verifiedPlanTaskStatuses(p, { reconcile: () => ({ state: 'created', threadId: saved.threadId, task: saved }), getTask: () => wrong }), maxActiveTasksCap: 1 })).slots, 0);
});

test('independent durable intent is consumed once and unpublished outbox files are repaired', async t => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-plan-files-')); const store = new PlanStore(root); const p = record('workspace'); await store.create(p);
  const dir = path.join(root, p.planId, 'intents'); fs.mkdirSync(dir, { recursive: true });
  fs.writeFileSync(path.join(dir, 'disk.json'), JSON.stringify({ intentId: 'disk', nodeId: 'first', by: 'user', acceptedAt: 'now', state: 'accepted' }));
  let calls = 0; const deps = { store, dispatch: async () => { calls++; return { state: 'no_side_effects' as const }; }, reconcile: () => ({ state: 'no_side_effects' as const }), getTask: () => undefined, delivered: () => false, maxActiveTasksCap: () => 1 };
  const a = new PlanScheduler(deps); const b = new PlanScheduler(deps);
  t.after(() => { a.dispose(); b.dispose(); fs.rmSync(root, { recursive: true, force: true, maxRetries: 20, retryDelay: 50 }); });
  await Promise.all([a.reconcile(p.planId), b.reconcile(p.planId)]); let current = store.get(p.planId)!;
  assert.equal(calls, 1); assert.equal(current.nodes[0].attempts.length, 1); assert.equal(JSON.parse(fs.readFileSync(path.join(dir, 'disk.json'), 'utf8')).state, 'execution_failed');
  const log = path.join(root, p.planId, 'events.jsonl'); assert.equal(JSON.parse(fs.readFileSync(log, 'utf8').trim()).seq, 1);
  const eventLine = fs.readFileSync(log); fs.writeFileSync(log, eventLine.subarray(0, 10)); fs.unlinkSync(path.join(dir, 'disk.json')); const restartedStore = new PlanStore(root); await restartedStore.sync(p.planId); await b.reconcile(p.planId); current = restartedStore.get(p.planId)!;
  assert.equal(calls, 1); assert.equal(current.nodes[0].attempts.length, 1); assert.equal(JSON.parse(fs.readFileSync(log, 'utf8').trim()).seq, 1); assert.equal(JSON.parse(fs.readFileSync(path.join(dir, 'disk.json'), 'utf8')).state, 'execution_failed');
});

test('a paused plan retains its dispatch attempt while execution is suspended', async t => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-plan-paused-')); const store = new PlanStore(root); const p = record('workspace'); p.status = 'paused';
  p.nodes[0].state = 'dispatching'; p.nodes[0].pendingIntentId = 'i'; p.nodes[0].attempts.push({ attemptNo: 1, action: 'dispatch', intentId: 'i', by: 'user', at: '', result: 'accepted' }); p.dispatchIntents = [{ intentId: 'i', nodeId: 'first', by: 'user', acceptedAt: '', state: 'executing' }]; await store.create(p);
  const scheduler = new PlanScheduler({ store, dispatch: async () => { throw new Error('unexpected dispatch'); }, reconcile: () => ({ state: 'no_side_effects' }), getTask: () => undefined, delivered: () => false, maxActiveTasksCap: () => 1 });
  t.after(() => { scheduler.dispose(); fs.rmSync(root, { recursive: true, force: true, maxRetries: 20, retryDelay: 50 }); });
  await scheduler.reconcile(p.planId); const current = store.get(p.planId)!; assert.equal(current.nodes[0].state, 'dispatching'); assert.equal(current.dispatchIntents![0].state, 'executing'); assert.equal(current.events, undefined);
});

for (const relevant of [false, true]) test(`dispatch revalidates after ${relevant ? 'relevant' : 'unrelated'} revision change`, async t => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-plan-revision-')); const store = new PlanStore(root); const p = record('workspace');
  p.dispatchIntents = [{ intentId: 'i', nodeId: 'first', by: 'user', acceptedAt: '', state: 'accepted' }]; await store.create(p);
  const update = store.update.bind(store); let injected = false;
  store.update = async (id, revision, change) => { const result = await update(id, revision, change); if (!injected && result.nodes[0].state === 'dispatching') { injected = true; await update(id, result.revision, current => { if (relevant) current.nodes[0].dependsOn = ['next']; else current.pm.nextTurn = 123; }); } return result; };
  let calls = 0; const scheduler = new PlanScheduler({ store, dispatch: async () => { calls++; return { state: 'no_side_effects' }; }, reconcile: () => ({ state: 'no_side_effects' }), getTask: () => undefined, delivered: () => false, maxActiveTasksCap: () => 1 });
  t.after(() => { scheduler.dispose(); fs.rmSync(root, { recursive: true, force: true, maxRetries: 20, retryDelay: 50 }); });
  await scheduler.reconcile(p.planId); const current = store.get(p.planId)!;
  assert.equal(calls, relevant ? 0 : 1); assert.equal(current.nodes[0].attempts.length, 1);
  if (relevant) { assert.equal(current.dispatchIntents![0].state, 'rejected_at_execution'); assert.equal(current.dispatchIntents![0].error, 'NOT_READY'); }
});

test('a killed scheduler is recovered after attempt persistence and before task reservation', async t => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-plan-host-crash-')); const ledger = path.join(root, 'plans'); const store = new PlanStore(ledger); const p = record('workspace');
  p.dispatchIntents = [{ intentId: 'i', nodeId: 'first', by: 'user', acceptedAt: '', state: 'accepted' }]; await store.create(p);
  const marker = path.join(root, 'dispatch-entered'); const modulePath = require.resolve('../bridge/planning');
  const script = `const fs=require('fs');const {PlanStore,PlanScheduler}=require(process.argv[1]);const [root,id,marker]=process.argv.slice(2);const s=new PlanScheduler({store:new PlanStore(root),dispatch:async()=>{fs.writeFileSync(marker,'1');await new Promise(()=>{});},reconcile:()=>({state:'no_side_effects'}),getTask:()=>undefined,delivered:()=>false,maxActiveTasksCap:()=>1});s.reconcile(id).catch(e=>{console.error(e);process.exit(2)});setInterval(()=>{},1000);`;
  const child = spawn(process.execPath, ['-e', script, modulePath, ledger, p.planId, marker], { stdio: 'ignore', windowsHide: true });
  t.after(() => { if (child.exitCode === null) child.kill(); fs.rmSync(root, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 }); });
  const deadline = Date.now() + 15000; while (!fs.existsSync(marker) && Date.now() < deadline && child.exitCode === null) await new Promise(resolve => setTimeout(resolve, 25));
  assert.equal(fs.existsSync(marker), true, 'child reached dispatch after persisting the plan attempt');
  const closed = new Promise<void>(resolve => child.once('exit', () => resolve())); child.kill(); await closed;
  let calls = 0; const scheduler = new PlanScheduler({ store, dispatch: async () => { calls++; return { state: 'no_side_effects' }; }, reconcile: () => ({ state: 'no_side_effects' }), getTask: () => undefined, delivered: () => false, maxActiveTasksCap: () => 1 });
  await scheduler.reconcile(p.planId); scheduler.dispose(); const current = store.get(p.planId)!;
  assert.equal(current.nodes[0].state, 'ready'); assert.equal(current.nodes[0].attempts.length, 1); assert.equal(current.nodes[0].attempts[0].result, 'execution_failed'); assert.equal(calls, 0);
});

test('restart binds the task created by a killed host and preserves it on uncertain evidence', async t => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-plan-host-created-')); const repo = path.join(root, 'repo'); fs.mkdirSync(repo);
  git(repo, 'init', '-b', 'master'); git(repo, 'config', 'user.name', 'Test'); git(repo, 'config', 'user.email', 'test@example.test'); fs.writeFileSync(path.join(repo, 'file'), 'one'); git(repo, 'add', '.'); git(repo, 'commit', '-m', 'base');
  const storage = path.join(root, 'storage'); const workspace = new WorkspaceRegistry(storage).register(repo); const ledger = path.join(storage, 'plans'); const store = new PlanStore(ledger); const p = record(workspace.id);
  p.dispatchIntents = [{ intentId: 'i', nodeId: 'first', by: 'user', acceptedAt: '', state: 'accepted' }]; await store.create(p);
  const marker = path.join(root, 'created'); const planning = require.resolve('../bridge/planning'); const taskModule = require.resolve('../bridge/task-store'); const dispatchModule = require.resolve('../bridge/async-dispatcher'); const resolverModule = require.resolve('../bridge/active-agent-resolver'); const detectorModule = require.resolve('../bridge/agent-detector');
  const script = `const fs=require('fs');const {PlanStore,PlanScheduler}=require(process.argv[1]);const {TaskStore}=require(process.argv[2]);const {AsyncDispatcher}=require(process.argv[3]);const {ActiveAgentResolver}=require(process.argv[4]);const {AgentDetector}=require(process.argv[5]);const [ledger,storage,id,marker]=process.argv.slice(6);const tasks=new TaskStore(storage);const d=new AsyncDispatcher(tasks,new ActiveAgentResolver(new AgentDetector()));const s=new PlanScheduler({store:new PlanStore(ledger),dispatch:async(p,r)=>{const result=await d.dispatchPlanTask(p,r);fs.writeFileSync(marker,JSON.stringify(result));await new Promise(()=>{});return result},reconcile:r=>d.reconcilePlanDispatch(r),getTask:id=>tasks.reloadTask(id),delivered:()=>false,maxActiveTasksCap:()=>2});s.reconcile(id).catch(e=>{console.error(e);process.exit(2)});setInterval(()=>{},1000);`;
  const child = spawn(process.execPath, ['-e', script, planning, taskModule, dispatchModule, resolverModule, detectorModule, ledger, storage, p.planId, marker], { stdio: 'ignore', windowsHide: true });
  t.after(() => { if (child.exitCode === null) child.kill(); fs.rmSync(root, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 }); });
  const deadline = Date.now() + 30000; while (!fs.existsSync(marker) && Date.now() < deadline && child.exitCode === null) await new Promise(resolve => setTimeout(resolve, 25));
  assert.equal(fs.existsSync(marker), true, 'task was durably created before host termination'); const created = JSON.parse(fs.readFileSync(marker, 'utf8')); assert.equal(created.state, 'created');
  const closed = new Promise<void>(resolve => child.once('exit', () => resolve())); child.kill(); await closed;
  const tasks = new TaskStore(storage); const dispatcher = new AsyncDispatcher(tasks, new ActiveAgentResolver(new AgentDetector())); let calls = 0;
  const scheduler = new PlanScheduler({ store, dispatch: async () => { calls++; return { state: 'no_side_effects' }; }, reconcile: ref => dispatcher.reconcilePlanDispatch(ref), getTask: id => tasks.reloadTask(id), delivered: verifyPlanDelivery, maxActiveTasksCap: () => 2 });
  try {
    await scheduler.reconcile(p.planId); let current = store.get(p.planId)!; assert.equal(current.nodes[0].threadId, created.threadId); assert.equal(current.nodes[0].attempts.length, 1); assert.equal(calls, 0);
    const journal = path.join(storage, 'plan-dispatches'); const reservation = fs.readdirSync(journal).find(name => name.endsWith('.json'))!; fs.writeFileSync(path.join(journal, reservation), '{broken');
    await scheduler.reconcile(p.planId); current = store.get(p.planId)!; assert.equal(current.status, 'needs_attention'); assert.equal(current.nodes[0].threadId, created.threadId); assert.equal(current.nodes[0].attempts[0].threadId, created.threadId); assert.equal(calls, 0);
  } finally { scheduler.dispose(); tasks.dispose(); }
});
