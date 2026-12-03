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

const home = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-plan-scheduler-home-'));
process.env.HOME = home; process.env.USERPROFILE = home;
function git(dir: string, ...args: string[]): string { const result = spawnSync('git', args, { cwd: dir, encoding: 'utf8', windowsHide: true }); if (result.status !== 0) throw new Error(result.stderr || String(result.error)); return result.stdout.trim(); }
function node(id: string, dependsOn: string[] = []): PlanNode { return { id, title: id, prompt: 'do work', dependsOn, agent: 'claude_code', reviewer: 'codex', origin: 'file', state: dependsOn.length ? 'pending' : 'ready', attempts: [], retriesUsed: 0 }; }
function record(workspaceId: string): PlanRecord { return { schema: 'mesh-plan/v1', planId: 'plan_20261203_120000_12345678', revision: 0, title: 'test', workspaceId, deliveryTarget: 'refs/heads/master', source: { path: '', sha256: '', importedAt: '', id: 'test' }, status: 'running', policy: { maxActiveTasks: 1, maxRetriesPerNode: 0, countWaitingAsActive: true }, pm: { agent: 'codex', sessionCaptured: false, consecutiveFailures: 0 }, nodes: [node('first'), node('next', ['first'])], eventCursor: 0, nextEventSeq: 1, createdAt: '', updatedAt: '' }; }

test('host scheduler executes one durable intent, binds task and follows verified Git delivery', async t => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-plan-scheduler-')); const repo = path.join(root, 'repo'); fs.mkdirSync(repo);
  git(repo, 'init', '-b', 'master'); git(repo, 'config', 'user.name', 'Test'); git(repo, 'config', 'user.email', 'test@example.test'); fs.writeFileSync(path.join(repo, 'file'), 'one'); git(repo, 'add', '.'); git(repo, 'commit', '-m', 'base');
  const storage = path.join(root, 'storage'); const tasks = new TaskStore(storage); const workspace = new WorkspaceRegistry(storage).register(repo);
  const store = new PlanStore(path.join(storage, 'plans')); const initial = record(workspace.id); await store.create(initial);
  const dispatcher = new AsyncDispatcher(tasks, new ActiveAgentResolver(new AgentDetector())); let calls = 0; let earlierEvidence = false;
  const deps = { store, dispatch: async (...args: Parameters<typeof dispatcher.dispatchPlanTask>) => { calls++; return dispatcher.dispatchPlanTask(...args); }, reconcile: (ref: Parameters<typeof dispatcher.reconcilePlanDispatch>[0]) => { const evidence = dispatcher.reconcilePlanDispatch(ref); return earlierEvidence && evidence.state === 'created' ? { ...evidence, task: { ...evidence.task, status: 'queued' as const, updatedAt: '2020-01-01T00:00:00.000Z' } } : evidence; }, getTask: tasks.reloadTask.bind(tasks), delivered: verifyPlanDelivery, maxActiveTasksCap: () => 2 };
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
