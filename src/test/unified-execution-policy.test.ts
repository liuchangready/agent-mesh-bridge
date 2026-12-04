import { test, describe } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { spawn } from 'node:child_process';
import * as readline from 'node:readline';
import { createHash } from 'node:crypto';

async function submitPmStdio(storage: string, planId: string, name: string, args: object): Promise<any> {
  const home = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-pm-launch-'));
  const link = path.join(home, '.agent-mesh-bridge'); fs.symlinkSync(storage, link, process.platform === 'win32' ? 'junction' : 'dir');
  const env: NodeJS.ProcessEnv = { ...process.env, HOME: home, USERPROFILE: home }; delete env.MESH_PLAN_PM; delete env.MESH_PLAN_ID;
  const child = spawn(process.execPath, [path.resolve(__dirname, '../../bin/agent-bridge-mcp.cjs'), '--plan-pm', planId], { env, stdio: ['pipe', 'pipe', 'pipe'], windowsHide: true });
  child.stderr.resume(); const lines = readline.createInterface({ input: child.stdout });
  try {
    return await new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error('PM stdio timeout')), 30000);
      lines.on('line', line => { const reply = JSON.parse(line); if (reply.id !== 1) return; clearTimeout(timer); if (reply.error) reject(new Error(reply.error.message)); else resolve(JSON.parse(reply.result.content[0].text)); });
      child.once('error', reject);
      child.stdin.write(JSON.stringify({ jsonrpc: '2.0', id: 1, method: 'tools/call', params: { name, arguments: { planId, turnToken: 'test-turn-secret', ...args } } }) + '\n');
    });
  } finally {
    const exited = child.exitCode !== null ? Promise.resolve() : new Promise<void>(resolve => child.once('exit', () => resolve()));
    child.stdin.end(); child.kill(); lines.close(); await exited; fs.unlinkSync(link);
    const resolvedHome = fs.realpathSync.native(home); const resolvedTemp = fs.realpathSync.native(os.tmpdir());
    if (path.dirname(resolvedHome).toLowerCase() !== resolvedTemp.toLowerCase() || !path.basename(resolvedHome).startsWith('mesh-pm-launch-')) throw new Error('Unsafe temporary directory');
    fs.rmSync(resolvedHome, { recursive: true, force: true, maxRetries: 20, retryDelay: 50 });
  }
}

import {
  DEFAULT_EXECUTION_BUDGET_MS,
  AUTO_RETRY_BACKOFFS_MS,
  MAX_AUTO_RETRIES,
} from '../bridge/execution-controller';
import { DelegationThread, ExecutionControl } from '../bridge/types';
import { getProcessBirthId } from '../bridge/platform';
import { saveBridgePolicy } from '../bridge/bridge-policy';
import { MeshFileLock, meshTargetMergeLockPath, resolveGitMergeLockIdentity } from '../bridge/mesh-file-lock';
import { createTaskWorktree, resolveGitRepository } from '../bridge/git-worktree';
import { git, initRepo } from './git-worktree-fixture';
import { ReworkController } from '../bridge/rework-controller';
import { TaskOperations } from '../bridge/application/task-operations';
import { TaskControlService } from '../bridge/task-control';
import { TaskStore } from '../bridge/task-store';
import { PlanDispatchJournal } from '../bridge/plan-dispatch-journal';
import { AsyncDispatcher } from '../bridge/async-dispatcher';
import { ActiveAgentResolver } from '../bridge/active-agent-resolver';
import { AgentDetector } from '../bridge/agent-detector';
import { WorkspaceRegistry } from '../bridge/workspace';
import { PlanRecord, PlanScheduler, PlanStore, verifyPlanDelivery } from '../bridge/planning';
import { saveModelDefaults, invalidateConfiguredModelCache } from '../bridge/model-catalog';
import {
  confirmReviewerBootstrapTask,
  readReviewerBootstrapToken,
  reviewerBootstrapTokenPath,
  writeReviewerBootstrapToken,
} from '../bridge/reviewer-bootstrap';
import { testWorkspace } from './workspace-fixture';
import {
  FastInMemoryLock,
  createMockRunner,
  createThread,
  setupFixture,
} from './unified-execution-fixture';

describe('Unified Execution Policy Tests', () => {
  for (const deletion of ['direct', 'cleanup'] as const) test(`replacement deleted via ${deletion} before binding is recovered from exact tombstone evidence`, async () => {
    const fixture = await setupFixture({ useFastLock: true });
    try {
      const repo = path.join(fixture.dir, 'deleted-before-binding'); initRepo(repo); git(repo, 'branch', 'master'); const workspace = new WorkspaceRegistry(fixture.dir).register(repo);
      const planId = 'plan_20261203_120000_12345678'; const store = new PlanStore(path.join(fixture.dir, 'plans')); const plan: PlanRecord = { schema: 'mesh-plan/v1', planId, revision: 0, title: 'plan', workspaceId: workspace.id, deliveryTarget: 'refs/heads/master', source: { path: '', sha256: '', importedAt: '', id: 'test' }, status: 'running', policy: { maxActiveTasks: 1, maxRetriesPerNode: 1, countWaitingAsActive: true }, pm: { agent: 'codex', sessionCaptured: false, consecutiveFailures: 0 }, nodes: [{ id: 'node', title: 'node', prompt: 'work', dependsOn: [], agent: 'claude_code', reviewer: 'codex', origin: 'file', state: 'ready', attempts: [], retriesUsed: 0 }], eventCursor: 0, nextEventSeq: 1, createdAt: '', updatedAt: '' }; await store.create(plan);
      const dispatcher = new AsyncDispatcher(fixture.store, new ActiveAgentResolver(new AgentDetector())); const ops = new TaskOperations({ store: fixture.store, dispatcher, rework: new ReworkController(fixture.store, fixture.callbackManager), control: new TaskControlService(fixture.store), execution: fixture.controller }); const ctx = { actor: { kind: 'user' as const, by: 'user' }, admission: 'ready' as const }; fixture.controller.startExecution = async () => ({ started: false, reason: 'test' }); let calls = 0; let newId = '';
      const deps = { store, dispatch: async (params: import('../bridge/types').DispatchTaskParams, ref: import('../bridge/types').PlanRef, source?: import('../bridge/types').PlanReplacementGuard) => { calls++; const result = await ops.dispatchPlan(ctx, params, ref, source); if (ref.attemptNo === 2 && result.state === 'created') { newId = result.threadId; if (deletion === 'direct') assert.equal(await fixture.store.deleteTask(newId), true); else { const cleanup = await fixture.store.markTaskCleanup(newId, 'delete', { pid: process.pid, birthId: getProcessBirthId(process.pid) }); assert.equal(await fixture.store.commitTaskCleanup(newId, cleanup.token, 'delete'), true); } throw new Error('simulate host interruption'); } return result; }, settleReplacement: (source: import('../bridge/types').PlanReplacementGuard, expected: 'created' | 'no_side_effects', proof?: import('../bridge/types').PlanReplacementCreatedProof) => ops.settlePlanReplacement(source, expected, proof), hasDispatchReservation: (ref: import('../bridge/types').PlanRef) => ops.hasPlanDispatchReservation(ref), reconcile: (ref: import('../bridge/types').PlanRef) => ops.reconcilePlanDispatch(ref), getTask: fixture.store.reloadTask.bind(fixture.store), isTaskDeleted: fixture.store.isTaskTombstoned.bind(fixture.store), delivered: verifyPlanDelivery, maxActiveTasksCap: () => 1 };
      const scheduler = new PlanScheduler(deps); scheduler.dispose(); await scheduler.acceptDispatch(planId, 'node', 'user', undefined, 'first'); await scheduler.reconcile(planId); const oldId = store.get(planId)!.nodes[0].threadId!; const old = fixture.store.reloadTask(oldId)!;
      await fixture.store.transitionExecution(oldId, old.execution!.revision, row => { row.status = 'failed'; row.failureRevision = 1; row.failure = { stage: 'execution', reason: 'failed', at: '' }; row.execution!.phase = 'develop'; row.execution!.purpose = undefined; row.execution!.run = undefined; row.execution!.next = undefined; row.execution!.queue = undefined; row.rounds[0].status = 'failed'; }); await scheduler.reconcile(planId); await scheduler.acceptReplace(planId, 'node', 'user', 'redo', 'redo', 'replace', 1); await scheduler.reconcile(planId);
      assert.ok(newId); assert.equal(store.get(planId)!.nodes[0].threadId, oldId); assert.equal(fixture.store.reloadTask(oldId)!.planReplacementReceipts![0].state, 'reserved'); assert.equal(calls, 2);
      const log = path.join(fixture.dir, 'deleted_tasks.log'); const originalLog = fs.readFileSync(log, 'utf8'); const records = originalLog.trimEnd().split('\n').map(line => JSON.parse(line)); const deleted = records.find(r => r.threadId === newId && r.planDispatchEvidence); assert.ok(deleted); deleted.planDispatchEvidence.planRef.intentId = 'wrong-intent'; fs.writeFileSync(log, records.map(r => JSON.stringify(r)).join('\n') + '\n');
      const reopened = new TaskStore(fixture.dir); try {
        const d = new AsyncDispatcher(reopened, new ActiveAgentResolver(new AgentDetector())); const o = new TaskOperations({ store: reopened, dispatcher: d, rework: {} as never, control: {} as never, execution: {} as never }); const restarted = new PlanScheduler({ store: new PlanStore(path.join(fixture.dir, 'plans')), dispatch: (params, ref, source) => { calls++; return o.dispatchPlan(ctx, params, ref, source); }, settleReplacement: (source, expected, proof) => o.settlePlanReplacement(source, expected, proof), hasDispatchReservation: ref => o.hasPlanDispatchReservation(ref), reconcile: ref => o.reconcilePlanDispatch(ref), getTask: reopened.reloadTask.bind(reopened), isTaskDeleted: reopened.isTaskTombstoned.bind(reopened), delivered: verifyPlanDelivery, maxActiveTasksCap: () => 1 }); restarted.dispose();
        await restarted.reconcile(planId); assert.equal(store.get(planId)!.nodes[0].threadId, oldId); assert.equal(store.get(planId)!.replaceIntents![0].state, 'executing'); assert.equal(reopened.reloadTask(oldId)!.planReplacementReceipts![0].state, 'reserved');
        fs.writeFileSync(log, originalLog); await restarted.reconcile(planId); await restarted.reconcile(planId); const result = store.get(planId)!; assert.equal(result.nodes[0].threadId, newId); assert.equal(result.nodes[0].state, 'detached'); assert.equal(result.nodes[0].retriesUsed, 1); assert.equal(result.replaceIntents![0].state, 'executed'); assert.equal(result.replaceIntents![0].sourceReleasePending, false); assert.equal(result.events!.filter(e => e.type === 'node_detached').length, 1); assert.equal(reopened.reloadTask(oldId)!.planReplacementReceipts![0].state, 'created'); assert.equal(calls, 2);
      } finally { reopened.dispose(); }
      await ops.retry(ctx, oldId);
    } finally { await fixture.cleanup(); }
  });
  test('deleted replacement still releases a source protected after committed plan binding', async () => {
    const fixture = await setupFixture({ useFastLock: true });
    try {
      const repo = path.join(fixture.dir, 'replacement-deleted-repo'); initRepo(repo); git(repo, 'branch', 'master'); const workspace = new WorkspaceRegistry(fixture.dir).register(repo);
      const planId = 'plan_20261203_120000_12345678'; const store = new PlanStore(path.join(fixture.dir, 'plans')); const plan: PlanRecord = { schema: 'mesh-plan/v1', planId, revision: 0, title: 'plan', workspaceId: workspace.id, deliveryTarget: 'refs/heads/master', source: { path: '', sha256: '', importedAt: '', id: 'test' }, status: 'running', policy: { maxActiveTasks: 1, maxRetriesPerNode: 1, countWaitingAsActive: true }, pm: { agent: 'codex', sessionCaptured: false, consecutiveFailures: 0 }, nodes: [{ id: 'node', title: 'node', prompt: 'work', dependsOn: [], agent: 'claude_code', reviewer: 'codex', origin: 'file', state: 'ready', attempts: [], retriesUsed: 0 }], eventCursor: 0, nextEventSeq: 1, createdAt: '', updatedAt: '' }; await store.create(plan);
      const dispatcher = new AsyncDispatcher(fixture.store, new ActiveAgentResolver(new AgentDetector())); const ops = new TaskOperations({ store: fixture.store, dispatcher, rework: new ReworkController(fixture.store, fixture.callbackManager), control: new TaskControlService(fixture.store), execution: fixture.controller }); const ctx = { actor: { kind: 'user' as const, by: 'user' }, admission: 'ready' as const }; fixture.controller.startExecution = async () => ({ started: false, reason: 'test' }); let calls = 0;
      const deps = { store, dispatch: (params: import('../bridge/types').DispatchTaskParams, ref: import('../bridge/types').PlanRef, source?: import('../bridge/types').PlanReplacementGuard) => { calls++; return ops.dispatchPlan(ctx, params, ref, source); }, hasDispatchReservation: (ref: import('../bridge/types').PlanRef) => ops.hasPlanDispatchReservation(ref), settleReplacement: async () => { throw new Error('simulate interruption after plan binding'); }, reconcile: (ref: import('../bridge/types').PlanRef) => ops.reconcilePlanDispatch(ref), getTask: fixture.store.reloadTask.bind(fixture.store), isTaskDeleted: fixture.store.isTaskTombstoned.bind(fixture.store), delivered: verifyPlanDelivery, maxActiveTasksCap: () => 1 };
      const scheduler = new PlanScheduler(deps); scheduler.dispose(); await scheduler.acceptDispatch(planId, 'node', 'user', undefined, 'first'); await scheduler.reconcile(planId); const oldId = store.get(planId)!.nodes[0].threadId!;
      const old = fixture.store.reloadTask(oldId)!; await fixture.store.transitionExecution(oldId, old.execution!.revision, row => { row.status = 'failed'; row.failureRevision = 1; row.failure = { stage: 'execution', reason: 'failed', at: '' }; row.execution!.phase = 'develop'; row.execution!.purpose = undefined; row.execution!.run = undefined; row.execution!.next = undefined; row.execution!.queue = undefined; row.rounds[0].status = 'failed'; });
      await scheduler.reconcile(planId); await scheduler.acceptReplace(planId, 'node', 'user', 'redo', 'redo', 'replace', 1); await scheduler.reconcile(planId);
      const committed = store.get(planId)!; const replacement = committed.replaceIntents![0]; const newId = committed.nodes[0].threadId!; assert.equal(replacement.state, 'executed'); assert.equal(replacement.sourceReleasePending, true); assert.ok(replacement.createdProof); assert.notEqual(newId, oldId);
      const targetFile = path.join(fixture.dir, 'threads', `${newId}.json`); const hiddenFile = targetFile + '.hidden'; fs.renameSync(targetFile, hiddenFile);
      try { await assert.rejects(ops.settlePlanReplacement(replacement.createdProof!.source, 'created', replacement.createdProof), /OUTCOME_UNKNOWN/); assert.equal(fixture.store.reloadTask(oldId)!.planReplacementReceipts![0].state, 'reserved'); } finally { fs.renameSync(hiddenFile, targetFile); }
      assert.equal(await fixture.store.deleteTask(newId), true); assert.equal(fixture.store.isTaskTombstoned(newId), true);
      const reopened = new TaskStore(fixture.dir); try {
        const d = new AsyncDispatcher(reopened, new ActiveAgentResolver(new AgentDetector())); const o = new TaskOperations({ store: reopened, dispatcher: d, rework: {} as never, control: {} as never, execution: {} as never });
        const restarted = new PlanScheduler({ store: new PlanStore(path.join(fixture.dir, 'plans')), dispatch: (params, ref, source) => { calls++; return o.dispatchPlan(ctx, params, ref, source); }, hasDispatchReservation: ref => o.hasPlanDispatchReservation(ref), settleReplacement: (source, expected, proof) => o.settlePlanReplacement(source, expected, proof), reconcile: ref => o.reconcilePlanDispatch(ref), getTask: reopened.reloadTask.bind(reopened), isTaskDeleted: reopened.isTaskTombstoned.bind(reopened), delivered: verifyPlanDelivery, maxActiveTasksCap: () => 1 }); restarted.dispose(); await restarted.reconcile(planId); await restarted.reconcile(planId);
        const result = store.get(planId)!; assert.equal(result.nodes[0].state, 'detached'); assert.equal(result.nodes[0].threadId, newId); assert.equal(result.nodes[0].retriesUsed, 1); assert.equal(result.replaceIntents![0].sourceReleasePending, false); assert.equal(reopened.reloadTask(oldId)!.planReplacementReceipts![0].state, 'created'); assert.equal(calls, 2);
        await restarted.control(planId, 'resume', 'resume-after-target-deletion'); assert.equal(store.get(planId)!.status, 'running');
      } finally { reopened.dispose(); }
      await ops.retry(ctx, oldId);
    } finally { await fixture.cleanup(); }
  });
  test('ordinary retry winning the source CAS prevents an obsolete replacement worktree', async () => {
    const fixture = await setupFixture({ useFastLock: true });
    try {
      const repo = path.join(fixture.dir, 'replace-race-repo'); initRepo(repo); git(repo, 'branch', 'master');
      const workspace = new WorkspaceRegistry(fixture.dir).register(repo); const planId = 'plan_20261203_120000_12345678'; const store = new PlanStore(path.join(fixture.dir, 'plans'));
      const plan: PlanRecord = { schema: 'mesh-plan/v1', planId, revision: 0, title: 'plan', workspaceId: workspace.id, deliveryTarget: 'refs/heads/master', source: { path: '', sha256: '', importedAt: '', id: 'test' }, status: 'running', policy: { maxActiveTasks: 1, maxRetriesPerNode: 1, countWaitingAsActive: true }, pm: { agent: 'codex', sessionCaptured: false, consecutiveFailures: 0 }, nodes: [{ id: 'node', title: 'node', prompt: 'work', dependsOn: [], agent: 'claude_code', reviewer: 'codex', origin: 'file', state: 'ready', attempts: [], retriesUsed: 0 }], eventCursor: 0, nextEventSeq: 1, createdAt: '', updatedAt: '' }; await store.create(plan);
      const dispatcher = new AsyncDispatcher(fixture.store, new ActiveAgentResolver(new AgentDetector())); const ops = new TaskOperations({ store: fixture.store, dispatcher, rework: new ReworkController(fixture.store, fixture.callbackManager), control: new TaskControlService(fixture.store), execution: fixture.controller }); const ctx = { actor: { kind: 'user' as const, by: 'user' }, admission: 'ready' as const };
      fixture.controller.startExecution = async () => ({ started: false, reason: 'test suppresses CLI' }); let original = '';
      const scheduler = new PlanScheduler({ store, dispatch: async (params, ref, source) => { if (ref.attemptNo === 2) await ops.retry(ctx, original); return ops.dispatchPlan(ctx, params, ref, source); }, settleReplacement: (source, expected, proof) => ops.settlePlanReplacement(source, expected, proof), hasDispatchReservation: ref => ops.hasPlanDispatchReservation(ref), reconcile: ref => ops.reconcilePlanDispatch(ref), getTask: fixture.store.reloadTask.bind(fixture.store), delivered: verifyPlanDelivery, maxActiveTasksCap: () => 1 }); scheduler.dispose();
      await scheduler.acceptDispatch(planId, 'node', 'user', undefined, 'first'); await scheduler.reconcile(planId); original = store.get(planId)!.nodes[0].threadId!;
      const task = fixture.store.reloadTask(original)!; await fixture.store.transitionExecution(original, task.execution!.revision, row => { row.status = 'failed'; row.failureRevision = 1; row.failure = { stage: 'execution', reason: 'failed', at: '' }; row.execution!.phase = 'develop'; row.execution!.purpose = undefined; row.execution!.run = undefined; row.execution!.next = undefined; row.execution!.queue = undefined; row.rounds[0].status = 'failed'; });
      await scheduler.reconcile(planId); await scheduler.acceptReplace(planId, 'node', 'user', 'redo', 'redo', 'replace', 1); const before = git(repo, 'worktree', 'list', '--porcelain').split('\n').filter(s => s.startsWith('worktree ')).length;
      await scheduler.reconcile(planId); const current = store.get(planId)!; const after = git(repo, 'worktree', 'list', '--porcelain').split('\n').filter(s => s.startsWith('worktree ')).length;
      assert.equal(current.nodes[0].threadId, original); assert.equal(after, before); assert.equal(current.replaceIntents![0].state, 'execution_failed'); assert.equal(current.nodes[0].retriesUsed, 0); assert.equal(fixture.store.reloadTask(original)!.execution!.generation, 2);
      const advanced = fixture.store.reloadTask(original)!; await fixture.store.transitionExecution(original, advanced.execution!.revision, row => { row.status = 'failed'; row.failureRevision = 3; row.failure = { stage: 'execution', reason: 'failed again', at: '' }; row.rounds[0].status = 'failed'; });
      await scheduler.reconcile(planId); const accepted = await scheduler.acceptReplace(planId, 'node', 'user', 'redo again', 'redo', 'replace-two', 3);
      const source = { sourceThreadId: original, sourceRef: { planId, nodeId: 'node', attemptNo: 1, intentId: 'first' }, failureRevision: 3, replacementRef: { planId, nodeId: 'node', attemptNo: accepted.attemptNo, intentId: accepted.intentId } };
      await fixture.store.claimPlanReplacement(source); await assert.rejects(ops.retry(ctx, original), /PLAN_REPLACEMENT_PENDING/);
      const guarded = fixture.store.reloadTask(original)!; await assert.rejects(fixture.store.transitionExecution(original, guarded.execution!.revision, row => { row.status = 'completed'; }), /PLAN_REPLACEMENT_PENDING/);
      const journalDir = path.join(fixture.dir, 'plan-dispatches'); fs.mkdirSync(journalDir, { recursive: true }); const journalFile = path.join(journalDir, createHash('sha256').update(JSON.stringify([planId, 'node', accepted.attemptNo])).digest('hex') + '.json'); fs.writeFileSync(journalFile, '{broken');
      await assert.rejects(ops.settlePlanReplacement(source, 'no_side_effects'), /PLAN_REPLACEMENT_OUTCOME_UNKNOWN/); await assert.rejects(ops.retry(ctx, original), /PLAN_REPLACEMENT_PENDING/); fs.unlinkSync(journalFile);
      const pending = store.get(planId)!; await store.update(planId, pending.revision, p => { p.replaceIntents!.find(i => i.intentId === accepted.intentId)!.state = 'executing'; });
      const reopenedTasks = new TaskStore(fixture.dir);
      try {
        const reopenedDispatcher = new AsyncDispatcher(reopenedTasks, new ActiveAgentResolver(new AgentDetector())); const reopenedOps = new TaskOperations({ store: reopenedTasks, dispatcher: reopenedDispatcher, rework: {} as never, control: {} as never, execution: {} as never });
        let injected = 0; const deps = { store: new PlanStore(path.join(fixture.dir, 'plans')), dispatch: async (params: import('../bridge/types').DispatchTaskParams, ref: import('../bridge/types').PlanRef, guard?: import('../bridge/types').PlanReplacementGuard) => { const result = await reopenedOps.dispatchPlan(ctx, params, ref, guard); if (ref.intentId === accepted.intentId && result.state === 'created') await assert.rejects(async () => { await reopenedTasks.deleteTask(original); }, /PLAN_REPLACEMENT_PENDING/); return result; }, settleReplacement: async (guard: import('../bridge/types').PlanReplacementGuard, expected: 'created' | 'no_side_effects', proof?: import('../bridge/types').PlanReplacementCreatedProof) => { if (expected === 'created' && injected++ === 0) throw new Error('simulated crash after plan binding'); await reopenedOps.settlePlanReplacement(guard, expected, proof); if (expected === 'created') { assert.equal(reopenedTasks.reloadTask(original)!.planReplacementReceipts?.find(r => r.replacementRef.intentId === accepted.intentId)?.state, 'created'); await ops.retry(ctx, original); assert.equal(await reopenedTasks.deleteTask(original), true); throw new Error('simulated crash after source release'); } }, hasDispatchReservation: (ref: import('../bridge/types').PlanRef) => reopenedOps.hasPlanDispatchReservation(ref), reconcile: (ref: import('../bridge/types').PlanRef) => reopenedOps.reconcilePlanDispatch(ref), getTask: reopenedTasks.reloadTask.bind(reopenedTasks), isTaskDeleted: reopenedTasks.isTaskTombstoned.bind(reopenedTasks), delivered: verifyPlanDelivery, maxActiveTasksCap: () => 1 };
        const restarted = new PlanScheduler(deps); restarted.dispose(); await restarted.reconcile(planId);
        const interrupted = store.get(planId)!; assert.equal(interrupted.replaceIntents!.find(i => i.intentId === accepted.intentId)!.state, 'executed'); assert.equal(interrupted.replaceIntents!.find(i => i.intentId === accepted.intentId)!.sourceReleasePending, true); await assert.rejects(async () => { await reopenedTasks.deleteTask(original); }, /PLAN_REPLACEMENT_PENDING/);
        const again = new PlanScheduler({ ...deps, store: new PlanStore(path.join(fixture.dir, 'plans')) }); again.dispose(); await again.reconcile(planId); assert.equal(reopenedTasks.isTaskTombstoned(original), true); assert.equal(store.get(planId)!.replaceIntents!.find(i => i.intentId === accepted.intentId)!.sourceReleasePending, true);
        const finalRestart = new PlanScheduler({ ...deps, store: new PlanStore(path.join(fixture.dir, 'plans')) }); finalRestart.dispose(); await finalRestart.reconcile(planId); const settled = store.get(planId)!;
        assert.equal(settled.replaceIntents!.find(i => i.intentId === accepted.intentId)!.sourceReleasePending, false);
        assert.notEqual(settled.nodes[0].threadId, original); assert.equal(settled.replaceIntents!.find(i => i.intentId === accepted.intentId)!.state, 'executed'); assert.equal(git(repo, 'worktree', 'list', '--porcelain').split('\n').filter(s => s.startsWith('worktree ')).length, before + 1);
      } finally { reopenedTasks.dispose(); }
    } finally { await fixture.cleanup(); }
  });
  for (const race of ['before-call', 'before-cas', 'model-before-cas'] as const) test(`plan retarget retry rejects a later user retarget ${race}`, async () => {
    const fixture = await setupFixture({ useFastLock: true }); const oldHome = process.env.HOME; const oldProfile = process.env.USERPROFILE;
    try {
      process.env.HOME = fixture.dir; process.env.USERPROFILE = fixture.dir; saveModelDefaults({ deepseek_harness: 'test-default-model', antigravity: 'other-default-model' }, path.join(fixture.dir, '.agent-mesh-bridge')); invalidateConfiguredModelCache();
      const planId = 'plan_20261203_120000_12345678'; const store = new PlanStore(path.join(fixture.dir, 'plans')); const task = createThread(`thread_retarget_race_${race}`);
      task.planRef = { planId, nodeId: 'node', attemptNo: 1, intentId: 'dispatch' }; task.status = 'failed'; task.failureRevision = 1; task.failure = { stage: 'execution', reason: 'failed', at: '' }; task.rounds[0].status = 'failed';
      task.workspace.id = 'workspace'; task.workspace.rootPath = fixture.dir; task.workspace.executionPath = fixture.dir; task.worktree = { path: fixture.dir, commonDir: fixture.dir, deliveryTarget: { ref: 'refs/heads/master', repositoryPath: fixture.dir } } as DelegationThread['worktree']; fixture.addRunnableThread(task);
      const plan: PlanRecord = { schema: 'mesh-plan/v1', planId, revision: 0, title: 'plan', workspaceId: 'workspace', deliveryTarget: 'refs/heads/master', source: { path: '', sha256: '', importedAt: '', id: 'test' }, status: 'running', policy: { maxActiveTasks: 1, maxRetriesPerNode: 1, countWaitingAsActive: true }, pm: { agent: 'codex', sessionCaptured: false, consecutiveFailures: 0 }, nodes: [{ id: 'node', title: 'node', prompt: 'work', dependsOn: [], agent: 'claude_code', reviewer: 'codex', origin: 'file', state: 'failed', threadId: task.threadId, attempts: [{ attemptNo: 1, action: 'dispatch', threadId: task.threadId, intentId: 'dispatch', by: 'user', at: '', result: 'executed' }], observedFailures: [{ threadId: task.threadId, failureRevision: 1 }], retriesUsed: 0 }], eventCursor: 0, nextEventSeq: 1, createdAt: '', updatedAt: '' }; await store.create(plan);
      const ops = new TaskOperations({ store: fixture.store, dispatcher: {} as never, rework: new ReworkController(fixture.store, fixture.callbackManager), control: new TaskControlService(fixture.store), execution: fixture.controller }); const ctx = { actor: { kind: 'user' as const, by: 'user' }, admission: 'ready' as const }; fixture.controller.startExecution = async () => ({ started: false, reason: 'unexpected' });
      const scheduler = new PlanScheduler({ store, dispatch: async () => ({ state: 'no_side_effects' }), reconcile: () => { const current = fixture.store.reloadTask(task.threadId)!; return { state: 'created', threadId: task.threadId, task: current }; }, getTask: fixture.store.reloadTask.bind(fixture.store), delivered: () => false, maxActiveTasksCap: () => 1,
        retargetTask: (id, guard, reason) => ops.retarget(ctx, id, { targetAgent: guard.targetAgent }, reason, undefined, guard),
        retryTask: async (id, guard) => {
          if (race === 'before-call') await ops.retarget(ctx, id, { targetAgent: 'antigravity' }, 'user change');
          else { const original = fixture.store.transitionExecution.bind(fixture.store); let injected = false; fixture.store.transitionExecution = async (tid, rev, change, cleanup, proof) => { if (!injected) { injected = true; fixture.store.transitionExecution = original; if (race === 'model-before-cas') { const fresh = fixture.store.reloadTask(tid)!; await original(tid, fresh.execution!.revision, row => { row.targetModel = 'user-model'; }); } else await ops.retarget(ctx, tid, { targetAgent: 'antigravity' }, 'user change'); } return original(tid, rev, change, cleanup, proof); }; }
          return ops.retry(ctx, id, {}, guard);
        } }); scheduler.dispose();
      await scheduler.acceptRetarget(planId, 'node', task.threadId, 1, 'deepseek_harness', 'reason', 'user', 'switch'); await scheduler.reconcile(planId);
      const current = fixture.store.reloadTask(task.threadId)!; const result = store.get(planId)!;
      assert.equal(current.targetAgent, race === 'model-before-cas' ? 'deepseek_harness' : 'antigravity'); assert.equal(current.targetModel, race === 'model-before-cas' ? 'user-model' : 'other-default-model'); assert.equal(current.execution!.generation, 1); assert.equal(current.planRetryReceipts?.length || 0, 0); assert.equal(current.planRetargetReceipts?.length, 1);
      assert.equal(result.retryIntents![0].state, 'execution_failed'); assert.match(result.retryIntents![0].error!, /superseded/); assert.equal(result.nodes[0].retriesUsed, 1); assert.equal(result.nodes[0].agent, current.targetAgent);
    } finally { if (oldHome === undefined) delete process.env.HOME; else process.env.HOME = oldHome; if (oldProfile === undefined) delete process.env.USERPROFILE; else process.env.USERPROFILE = oldProfile; invalidateConfiguredModelCache(); await fixture.cleanup(); }
  });
  test('plan retarget resumes after task retarget receipt and retries once using configured default', async () => {
    const fixture = await setupFixture({ useFastLock: true }); const oldHome = process.env.HOME; const oldProfile = process.env.USERPROFILE;
    try {
      process.env.HOME = fixture.dir; process.env.USERPROFILE = fixture.dir; saveModelDefaults({ deepseek_harness: 'test-default-model' }, path.join(fixture.dir, '.agent-mesh-bridge')); invalidateConfiguredModelCache();
      const planId = 'plan_20261203_120000_12345678'; const store = new PlanStore(path.join(fixture.dir, 'plans')); const task = createThread('thread_plan_retarget');
      task.planRef = { planId, nodeId: 'node', attemptNo: 1, intentId: 'dispatch' }; task.status = 'failed'; task.failureRevision = 1; task.failure = { stage: 'execution', reason: 'failed', at: '' }; task.rounds[0].status = 'failed';
      task.workspace.id = 'workspace'; task.workspace.rootPath = fixture.dir; task.workspace.executionPath = fixture.dir; task.worktree = { path: fixture.dir, commonDir: fixture.dir, deliveryTarget: { ref: 'refs/heads/master', repositoryPath: fixture.dir } } as DelegationThread['worktree']; fixture.addRunnableThread(task);
      const plan: PlanRecord = { schema: 'mesh-plan/v1', planId, revision: 0, title: 'plan', workspaceId: 'workspace', deliveryTarget: 'refs/heads/master', source: { path: '', sha256: '', importedAt: '', id: 'test' }, status: 'running', policy: { maxActiveTasks: 1, maxRetriesPerNode: 1, countWaitingAsActive: true }, pm: { agent: 'codex', sessionCaptured: false, consecutiveFailures: 0 }, nodes: [{ id: 'node', title: 'node', prompt: 'work', dependsOn: [], agent: 'claude_code', reviewer: 'codex', origin: 'file', state: 'failed', threadId: task.threadId, attempts: [{ attemptNo: 1, action: 'dispatch', threadId: task.threadId, intentId: 'dispatch', by: 'user', at: '', result: 'executed' }], observedFailures: [{ threadId: task.threadId, failureRevision: 1 }], retriesUsed: 0 }], eventCursor: 0, nextEventSeq: 1, createdAt: '', updatedAt: '' }; await store.create(plan);
      const ops = new TaskOperations({ store: fixture.store, dispatcher: {} as never, rework: new ReworkController(fixture.store, fixture.callbackManager), control: new TaskControlService(fixture.store), execution: fixture.controller }); const ctx = { actor: { kind: 'user' as const, by: 'user' }, admission: 'ready' as const }; fixture.controller.startExecution = async () => ({ started: false, reason: 'test' }); let retargetCalls = 0; let retryCalls = 0;
      const deps = { store, dispatch: async () => ({ state: 'no_side_effects' as const }), reconcile: () => { const current = fixture.store.reloadTask(task.threadId)!; return { state: 'created' as const, threadId: task.threadId, task: current }; }, getTask: fixture.store.reloadTask.bind(fixture.store), delivered: () => false, maxActiveTasksCap: () => 1, retargetTask: (id: string, guard: import('../bridge/types').PlanRetargetGuard) => { retargetCalls++; return ops.retarget(ctx, id, { targetAgent: guard.targetAgent }, guard.reason, undefined, guard); }, retryTask: (id: string, guard: import('../bridge/types').PlanRetryGuard) => { retryCalls++; return ops.retry(ctx, id, {}, guard); } };
      const scheduler = new PlanScheduler(deps); scheduler.dispose(); await assert.rejects(scheduler.acceptRetarget(planId, 'node', task.threadId, 2, 'deepseek_harness', 'reason', 'user', 'stale'), /not confirmed/);
      const intent = await scheduler.acceptRetarget(planId, 'node', task.threadId, 1, 'deepseek_harness', 'reason', 'user', 'switch'); assert.deepEqual(await scheduler.acceptRetarget(planId, 'node', task.threadId, 1, 'deepseek_harness', 'reason', 'user', 'switch'), intent);
      await assert.rejects(scheduler.acceptRetarget(planId, 'node', task.threadId, 1, 'antigravity', 'reason', 'user', 'switch'), /identity conflict/);
      const before = store.get(planId)!; await store.update(planId, before.revision, p => { p.retryIntents![0].state = 'executing'; });
      const marker = path.join(fixture.dir, 'retarget-committed');
      const script = `const fs=require('fs');const {TaskStore}=require(process.argv[1]);const {ReworkController}=require(process.argv[2]);const {TaskOperations}=require(process.argv[3]);const {CallbackManager}=require(process.argv[4]);const {AgentDetector}=require(process.argv[5]);const [dir,id,guardText,marker]=process.argv.slice(6);const store=new TaskStore(dir);const cb=new CallbackManager(new AgentDetector(),dir);const ops=new TaskOperations({store,rework:new ReworkController(store,cb),dispatcher:{},control:{},execution:{}});ops.retarget({actor:{kind:'user',by:'user'},admission:'ready'},id,{targetAgent:'deepseek_harness'},'reason',undefined,JSON.parse(guardText)).then(()=>{fs.writeFileSync(marker,'committed');setInterval(()=>{},1000)}).catch(e=>{console.error(e);process.exit(2)});`;
      const child = spawn(process.execPath, ['-e', script, require.resolve('../bridge/task-store'), require.resolve('../bridge/rework-controller'), require.resolve('../bridge/application/task-operations'), require.resolve('../bridge/callback-manager'), require.resolve('../bridge/agent-detector'), fixture.dir, task.threadId, JSON.stringify({ ...intent.guard, targetAgent: 'deepseek_harness', reason: 'reason' }), marker], { stdio: 'ignore', windowsHide: true });
      try { const deadline = Date.now() + 30000; while (!fs.existsSync(marker) && Date.now() < deadline && child.exitCode === null) await new Promise(resolve => setTimeout(resolve, 25)); assert.equal(fs.existsSync(marker), true, 'child committed retarget before termination'); const closed = new Promise<void>(resolve => child.once('exit', () => resolve())); child.kill(); await closed; } finally { if (child.exitCode === null && !child.killed) child.kill(); }
      const retargeted = fixture.store.reloadTask(task.threadId)!; assert.equal(retargeted.targetModel, 'test-default-model'); assert.notEqual(retargeted.receiverSessionId, task.receiverSessionId); assert.equal(retargeted.receiverSessionCaptured, false); assert.equal(retargeted.execution!.generation, 1);
      const restarted = new PlanScheduler({ ...deps, store: new PlanStore(path.join(fixture.dir, 'plans')) }); restarted.dispose(); await restarted.reconcile(planId); await restarted.reconcile(planId);
      const result = fixture.store.reloadTask(task.threadId)!; assert.equal(retargetCalls, 0); assert.equal(retryCalls, 1); assert.equal(result.execution!.generation, 2); assert.equal(result.planRetargetReceipts?.length, 1); assert.equal(result.planRetryReceipts?.length, 1); assert.equal(store.get(planId)!.nodes[0].retriesUsed, 1);
      await fixture.store.transitionExecution(task.threadId, result.execution!.revision, row => { delete row.planRetryReceipts![0].retarget; });
      const prior = store.get(planId)!; await store.update(planId, prior.revision, p => { p.retryIntents![0].state = 'executing'; p.nodes[0].state = 'failed'; p.nodes[0].pendingIntentId = 'switch'; });
      await restarted.reconcile(planId); assert.equal(store.get(planId)!.retryIntents![0].state, 'executing'); assert.equal(store.get(planId)!.status, 'needs_attention'); assert.equal(retryCalls, 1);
    } finally { if (oldHome === undefined) delete process.env.HOME; else process.env.HOME = oldHome; if (oldProfile === undefined) delete process.env.USERPROFILE; else process.env.USERPROFILE = oldProfile; invalidateConfiguredModelCache(); await fixture.cleanup(); }
  });
  for (const action of ['retry', 'retarget'] as const) test(`real PM stdio ${action} retains one task receipt across host restart`, { timeout: 90000 }, async () => {
    const fixture = await setupFixture({ useFastLock: true }); const oldHome = process.env.HOME; const oldProfile = process.env.USERPROFILE;
    try {
      process.env.HOME = fixture.dir; process.env.USERPROFILE = fixture.dir;
      saveModelDefaults({ deepseek_harness: 'test-default-model' }, path.join(fixture.dir, '.agent-mesh-bridge')); invalidateConfiguredModelCache();
      const planId = 'plan_20261203_120000_12345678'; const store = new PlanStore(path.join(fixture.dir, 'plans')); const task = createThread(`thread_pm_${action}`);
      task.planRef = { planId, nodeId: 'node', attemptNo: 1, intentId: 'dispatch' }; task.status = 'failed'; task.failureRevision = 1; task.failure = { stage: 'execution', reason: 'failed', at: '' }; task.rounds[0].status = 'failed';
      task.workspace.id = 'workspace'; task.workspace.rootPath = fixture.dir; task.workspace.executionPath = fixture.dir; task.worktree = { path: fixture.dir, commonDir: fixture.dir, deliveryTarget: { ref: 'refs/heads/master', repositoryPath: fixture.dir } } as DelegationThread['worktree']; fixture.addRunnableThread(task);
      const journal = new PlanDispatchJournal(fixture.dir, fixture.store); assert.equal(journal.reserve({ version: 1, planRef: task.planRef!, threadId: task.threadId, workspaceRoot: fixture.dir, commonDir: fixture.dir, deliveryRef: 'refs/heads/master', deliveryRepositoryPath: fixture.dir }), true); journal.end(task.planRef!);
      const now = Date.now(); const plan: PlanRecord = { schema: 'mesh-plan/v1', planId, revision: 0, title: 'plan', workspaceId: 'workspace', deliveryTarget: 'refs/heads/master', source: { path: '', sha256: '', importedAt: '', id: 'test' }, status: 'running', policy: { maxActiveTasks: 1, maxRetriesPerNode: 1, countWaitingAsActive: true }, pm: { agent: 'codex', sessionCaptured: false, consecutiveFailures: 0, turn: { id: 'turn', n: 1, kind: 'event', token: 'test-turn-secret', tokenValid: true, startedAt: new Date(now).toISOString(), expiresAt: new Date(now + 60000).toISOString(), eventThrough: 0 } }, nodes: [{ id: 'node', title: 'node', prompt: 'work', dependsOn: [], agent: 'claude_code', reviewer: 'codex', origin: 'file', state: 'failed', threadId: task.threadId, attempts: [{ attemptNo: 1, action: 'dispatch', threadId: task.threadId, intentId: 'dispatch', by: 'user', at: '', result: 'executed' }], observedFailures: [{ threadId: task.threadId, failureRevision: 1 }], retriesUsed: 0 }], eventCursor: 0, nextEventSeq: 1, createdAt: '', updatedAt: '' }; await store.create(plan);
      const ops = new TaskOperations({ store: fixture.store, dispatcher: {} as never, rework: new ReworkController(fixture.store, fixture.callbackManager), control: new TaskControlService(fixture.store), execution: fixture.controller }); const ctx = { actor: { kind: 'user' as const, by: 'user' }, admission: 'ready' as const }; fixture.controller.startExecution = async () => ({ started: false, reason: 'test' }); let retries = 0; let retargets = 0;
      const deps = { store, dispatch: async () => ({ state: 'no_side_effects' as const }), reconcile: (ref: import('../bridge/types').PlanRef) => journal.reconcile(ref), getTask: fixture.store.reloadTask.bind(fixture.store), delivered: () => false, maxActiveTasksCap: () => 1, retargetTask: (id: string, guard: import('../bridge/types').PlanRetargetGuard) => { retargets++; return ops.retarget(ctx, id, { targetAgent: guard.targetAgent }, guard.reason, undefined, guard); }, retryTask: (id: string, guard: import('../bridge/types').PlanRetryGuard) => { retries++; return ops.retry(ctx, id, {}, guard); } };
      const submitted = await submitPmStdio(fixture.dir, planId, `plan_${action}`, action === 'retry' ? { nodeId: 'node' } : { nodeId: 'node', targetAgent: 'deepseek_harness', reason: 'reason' }); assert.equal(submitted.status, 'ACCEPTED');
      const host = new PlanScheduler(deps); host.dispose(); await host.reconcile(planId);
      const reopened = new PlanScheduler({ ...deps, store: new PlanStore(path.join(fixture.dir, 'plans')) }); reopened.dispose(); await reopened.reconcile(planId); await reopened.reconcile(planId);
      const result = fixture.store.reloadTask(task.threadId)!; const current = store.get(planId)!;
      assert.equal(result.threadId, task.threadId); assert.equal(result.currentRound, task.currentRound); assert.equal(result.execution!.generation, 2);
      assert.equal(result.planRetryReceipts?.filter(r => r.intentId === submitted.intentId).length, 1); assert.equal(retries, 1); assert.equal(current.nodes[0].retriesUsed, 1);
      assert.equal(current.retryIntents!.find(i => i.intentId === submitted.intentId)!.state, 'executed');
      if (action === 'retry') assert.equal(result.receiverSessionId, task.receiverSessionId);
      else { assert.equal(result.targetAgent, 'deepseek_harness'); assert.equal(result.targetModel, 'test-default-model'); assert.notEqual(result.receiverSessionId, task.receiverSessionId); assert.equal(result.receiverSessionCaptured, false); assert.equal(result.planRetargetReceipts?.filter(r => r.intentId === submitted.intentId).length, 1); assert.equal(retargets, 1); }
    } finally { if (oldHome === undefined) delete process.env.HOME; else process.env.HOME = oldHome; if (oldProfile === undefined) delete process.env.USERPROFILE; else process.env.USERPROFILE = oldProfile; invalidateConfiguredModelCache(); await fixture.cleanup(); }
  });
  test('real PM stdio replacement preserves the old worktree across host restart', { timeout: 90000 }, async () => {
    const fixture = await setupFixture({ useFastLock: true });
    try {
      const repo = path.join(fixture.dir, 'pm-replace-repo'); initRepo(repo); git(repo, 'branch', 'master');
      const workspace = new WorkspaceRegistry(fixture.dir).register(repo); const planId = 'plan_20261203_120000_12345678'; const store = new PlanStore(path.join(fixture.dir, 'plans'));
      const now = Date.now(); const plan: PlanRecord = { schema: 'mesh-plan/v1', planId, revision: 0, title: 'plan', workspaceId: workspace.id, deliveryTarget: 'refs/heads/master', source: { path: '', sha256: '', importedAt: '', id: 'test' }, status: 'running', policy: { maxActiveTasks: 1, maxRetriesPerNode: 1, countWaitingAsActive: true }, pm: { agent: 'codex', sessionCaptured: false, consecutiveFailures: 0, turn: { id: 'turn', n: 1, kind: 'event', token: 'test-turn-secret', tokenValid: true, startedAt: new Date(now).toISOString(), expiresAt: new Date(now + 60000).toISOString(), eventThrough: 0 } }, nodes: [{ id: 'node', title: 'node', prompt: 'work', dependsOn: [], agent: 'claude_code', reviewer: 'codex', origin: 'file', state: 'ready', attempts: [], retriesUsed: 0 }], eventCursor: 0, nextEventSeq: 1, createdAt: '', updatedAt: '' }; await store.create(plan);
      const dispatcher = new AsyncDispatcher(fixture.store, new ActiveAgentResolver(new AgentDetector())); const ops = new TaskOperations({ store: fixture.store, dispatcher, rework: new ReworkController(fixture.store, fixture.callbackManager), control: new TaskControlService(fixture.store), execution: fixture.controller }); const ctx = { actor: { kind: 'user' as const, by: 'user' }, admission: 'ready' as const }; fixture.controller.startExecution = async () => ({ started: false, reason: 'test' }); let calls = 0;
      const deps = { store, dispatch: (params: import('../bridge/types').DispatchTaskParams, ref: import('../bridge/types').PlanRef, source?: import('../bridge/types').PlanReplacementGuard) => { calls++; return ops.dispatchPlan(ctx, params, ref, source); }, settleReplacement: (source: import('../bridge/types').PlanReplacementGuard, expected: 'created' | 'no_side_effects', proof?: import('../bridge/types').PlanReplacementCreatedProof) => ops.settlePlanReplacement(source, expected, proof), hasDispatchReservation: (ref: import('../bridge/types').PlanRef) => ops.hasPlanDispatchReservation(ref), reconcile: (ref: import('../bridge/types').PlanRef) => ops.reconcilePlanDispatch(ref), getTask: fixture.store.reloadTask.bind(fixture.store), isTaskDeleted: fixture.store.isTaskTombstoned.bind(fixture.store), delivered: verifyPlanDelivery, maxActiveTasksCap: () => 1 };
      const host = new PlanScheduler(deps); host.dispose(); await host.acceptDispatch(planId, 'node', 'user', undefined, 'original'); await host.reconcile(planId);
      const oldId = store.get(planId)!.nodes[0].threadId!; const old = fixture.store.reloadTask(oldId)!; const oldPath = old.worktree!.path;
      await fixture.store.transitionExecution(oldId, old.execution!.revision, row => { row.status = 'failed'; row.failureRevision = 1; row.failure = { stage: 'execution', reason: 'failed', at: '' }; row.execution!.phase = 'develop'; row.execution!.purpose = undefined; row.execution!.run = undefined; row.execution!.next = undefined; row.execution!.queue = undefined; row.rounds[0].status = 'failed'; }); await host.reconcile(planId);
      const accepted = await submitPmStdio(fixture.dir, planId, 'plan_replace', { nodeId: 'node', reason: 'redo', briefAddendum: 'new approach' }); assert.equal(accepted.status, 'ACCEPTED');
      await host.reconcile(planId); const reopened = new PlanScheduler({ ...deps, store: new PlanStore(path.join(fixture.dir, 'plans')) }); reopened.dispose(); await reopened.reconcile(planId); await reopened.reconcile(planId);
      const current = store.get(planId)!; const node = current.nodes[0]; assert.notEqual(node.threadId, oldId); assert.equal(node.retriesUsed, 1); assert.equal(calls, 2);
      const replacement = fixture.store.reloadTask(node.threadId!)!; assert.notEqual(replacement.worktree!.path, oldPath); assert.ok(fixture.store.reloadTask(oldId)); assert.ok(fs.existsSync(oldPath));
      assert.equal(current.replaceIntents!.filter(i => i.intentId === accepted.intentId).length, 1); assert.equal(current.replaceIntents!.find(i => i.intentId === accepted.intentId)!.state, 'executed');
      assert.equal(fixture.store.reloadTask(oldId)!.planReplacementReceipts!.filter(r => r.replacementRef.intentId === accepted.intentId).length, 1);
      assert.equal(fixture.store.reloadTask(oldId)!.planReplacementReceipts!.find(r => r.replacementRef.intentId === accepted.intentId)!.state, 'created');
    } finally { await fixture.cleanup(); }
  });
  for (const stage of ['review', 'bootstrap', 'merge'] as const) test(`plan retry maps ${stage} to the task operation and records one receipt`, async () => {
    const fixture = await setupFixture({ useFastLock: true });
    try {
      const planId = 'plan_20261203_120000_12345678'; const store = new PlanStore(path.join(fixture.dir, 'plans')); const phase = stage === 'merge' ? 'merge' : 'review'; const task = createThread(`thread_plan_${stage}`, phase);
      task.planRef = { planId, nodeId: 'node', attemptNo: 1, intentId: 'dispatch' }; task.status = 'failed'; task.failureRevision = 1; task.failure = { stage, code: stage === 'merge' ? 'VALIDATION_FAILED' : 'ERROR', reason: 'failed', at: '' }; task.rounds[0].status = 'failed';
      task.workspace.id = 'workspace'; task.workspace.rootPath = fixture.dir; task.workspace.executionPath = fixture.dir; task.worktree = { path: fixture.dir, commonDir: fixture.dir, deliveryTarget: { ref: 'refs/heads/master', repositoryPath: fixture.dir } } as DelegationThread['worktree'];
      if (stage === 'bootstrap') { task.artifactDir = path.join(fixture.dir, 'artifacts'); task.workspace.dispatchAccepted = true; task.execution!.purpose = 'bootstrap'; task.reviewBootstrap = { phase: 'failed', attempts: 1 }; }
      fixture.addRunnableThread(task); const plan: PlanRecord = { schema: 'mesh-plan/v1', planId, revision: 0, title: 'plan', workspaceId: 'workspace', deliveryTarget: 'refs/heads/master', source: { path: '', sha256: '', importedAt: '', id: 'test' }, status: 'running', policy: { maxActiveTasks: 1, maxRetriesPerNode: 1, countWaitingAsActive: true }, pm: { agent: 'codex', sessionCaptured: false, consecutiveFailures: 0 }, nodes: [{ id: 'node', title: 'node', prompt: 'work', dependsOn: [], agent: 'claude_code', reviewer: 'codex', origin: 'file', state: 'failed', threadId: task.threadId, attempts: [{ attemptNo: 1, action: 'dispatch', threadId: task.threadId, intentId: 'dispatch', by: 'user', at: '', result: 'executed' }], observedFailures: [{ threadId: task.threadId, failureRevision: 1 }], retriesUsed: 0 }], eventCursor: 0, nextEventSeq: 1, createdAt: '', updatedAt: '' }; await store.create(plan);
      const ops = new TaskOperations({ store: fixture.store, dispatcher: {} as never, rework: new ReworkController(fixture.store, fixture.callbackManager), control: new TaskControlService(fixture.store), execution: fixture.controller }); const ctx = { actor: { kind: 'user' as const, by: 'user' }, admission: 'ready' as const }; let mergeCalls = 0; let retryCalls = 0;
      fixture.controller.startExecution = async () => ({ started: false, reason: 'test before launch' });
      const scheduler = new PlanScheduler({ store, dispatch: async () => ({ state: 'no_side_effects' }), reconcile: () => { const current = fixture.store.reloadTask(task.threadId)!; return { state: 'created', threadId: task.threadId, task: current }; }, getTask: fixture.store.reloadTask.bind(fixture.store), delivered: () => false, maxActiveTasksCap: () => 1, retryTask: (id, guard) => { if (guard.stage === 'merge') { mergeCalls++; return ops.retryMerge(ctx, id, guard); } retryCalls++; return ops.retry(ctx, id, {}, guard); } }); scheduler.dispose();
      const beforeDecision = fixture.store.reloadTask(task.threadId)!; await fixture.store.transitionExecution(task.threadId, beforeDecision.execution!.revision, row => { row.status = 'wait_decision'; });
      await assert.rejects(scheduler.acceptRetry(planId, 'node', task.threadId, 1, 'user', 'decision'), /not confirmed/);
      const afterDecision = fixture.store.reloadTask(task.threadId)!; await fixture.store.transitionExecution(task.threadId, afterDecision.execution!.revision, row => { row.status = 'failed'; if (stage === 'merge') row.failure!.code = 'CONFLICT'; });
      if (stage === 'merge') { await assert.rejects(scheduler.acceptRetry(planId, 'node', task.threadId, 1, 'user', 'conflict'), /not confirmed/); const conflict = fixture.store.reloadTask(task.threadId)!; await fixture.store.transitionExecution(task.threadId, conflict.execution!.revision, row => { row.failure!.code = 'VALIDATION_FAILED'; }); }
      await scheduler.acceptRetry(planId, 'node', task.threadId, 1, 'user', 'retry'); await scheduler.reconcile(planId);
      const current = fixture.store.reloadTask(task.threadId)!; assert.equal(current.planRetryReceipts?.[0].stage, stage); assert.equal(current.execution!.generation, 2); assert.equal(current.status, 'queued'); assert.equal(current.receiverSessionId, task.receiverSessionId); assert.equal(current.reviewerSessionId, task.reviewerSessionId); assert.equal(mergeCalls, stage === 'merge' ? 1 : 0); assert.equal(retryCalls, stage === 'merge' ? 0 : 1); assert.equal(store.get(planId)!.nodes[0].retriesUsed, 1);
    } finally { await fixture.cleanup(); }
  });
  test('plan develop retry reserves once and settles a task receipt after host restart', async () => {
    const fixture = await setupFixture({ useFastLock: true });
    try {
      const repo = path.join(fixture.dir, 'retry-repo'); initRepo(repo); git(repo, 'branch', 'master'); const base = git(repo, 'rev-parse', 'HEAD');
      const planId = 'plan_20261203_120000_12345678'; const store = new PlanStore(path.join(fixture.dir, 'plans'));
      const plan: PlanRecord = { schema: 'mesh-plan/v1', planId, revision: 0, title: 'plan', workspaceId: 'workspace', deliveryTarget: 'refs/heads/master', source: { path: '', sha256: '', importedAt: '', id: 'test' }, status: 'running', policy: { maxActiveTasks: 2, maxRetriesPerNode: 1, countWaitingAsActive: true }, pm: { agent: 'codex', sessionCaptured: false, consecutiveFailures: 0 }, nodes: [], eventCursor: 0, nextEventSeq: 1, createdAt: '', updatedAt: '' };
      for (const name of ['one', 'two', 'busy']) {
        const task = createThread(`thread_plan_retry_${name}`); task.planRef = { planId, nodeId: name, attemptNo: 1, intentId: `dispatch-${name}` }; if (name !== 'busy') { task.status = 'failed'; task.failureRevision = 1; task.failure = { stage: 'execution', reason: 'failed', at: '' }; task.rounds[0].status = 'failed'; }
        task.workspace.id = 'workspace'; task.workspace.rootPath = repo; task.workspace.executionPath = repo; task.worktree = { path: repo, commonDir: path.join(repo, '.git'), baseCommit: base, deliveryTarget: { ref: 'refs/heads/master', repositoryPath: repo } } as DelegationThread['worktree'];
        fixture.addRunnableThread(task); plan.nodes.push({ id: name, title: name, prompt: name, dependsOn: [], agent: 'claude_code', reviewer: 'codex', origin: 'file', state: name === 'busy' ? 'active' : 'failed', threadId: task.threadId, attempts: [{ attemptNo: 1, action: 'dispatch', threadId: task.threadId, intentId: `dispatch-${name}`, by: 'user', at: '', result: 'executed' }], observedFailures: name === 'busy' ? [] : [{ threadId: task.threadId, failureRevision: 1 }], retriesUsed: 0 });
      }
      await store.create(plan); const rework = new ReworkController(fixture.store, fixture.callbackManager); const ops = new TaskOperations({ store: fixture.store, dispatcher: {} as never, rework, control: new TaskControlService(fixture.store), execution: fixture.controller });
      const ctx = { actor: { kind: 'user' as const, by: 'user' }, admission: 'ready' as const }; let calls = 0; fixture.controller.startExecution = async () => ({ started: false, reason: 'test before launch' });
      const deps = { store, dispatch: async () => ({ state: 'no_side_effects' as const }), reconcile: (ref: import('../bridge/types').PlanRef) => { const task = fixture.store.reloadTask(`thread_plan_retry_${ref.nodeId}`)!; return { state: 'created' as const, threadId: task.threadId, task }; }, getTask: fixture.store.reloadTask.bind(fixture.store), delivered: verifyPlanDelivery, maxActiveTasksCap: () => 2, retryTask: async (id: string, guard: import('../bridge/types').PlanRetryGuard) => { calls++; return ops.retry(ctx, id, {}, guard); } };
      const scheduler = new PlanScheduler(deps); scheduler.dispose(); await assert.rejects(scheduler.acceptRetry(planId, 'one', 'thread_plan_retry_one', 2, 'user', 'stale'), /not confirmed/);
      const intent = await scheduler.acceptRetry(planId, 'one', 'thread_plan_retry_one', 1, 'user', 'retry-one'); assert.deepEqual(await scheduler.acceptRetry(planId, 'one', 'thread_plan_retry_one', 1, 'user', 'retry-one'), intent);
      const limited = store.get(planId)!; await store.update(planId, limited.revision, p => { p.policy.maxActiveTasks = 1; }); await scheduler.reconcile(planId); assert.equal(calls, 0);
      const busy = fixture.store.reloadTask('thread_plan_retry_busy')!; await fixture.store.transitionExecution(busy.threadId, busy.execution!.revision, task => { task.status = 'completed'; task.worktree!.integration = { phase: 'no_changes', sourceCommit: base, updatedAt: '' }; });
      await scheduler.reconcile(planId); assert.equal(fixture.store.reloadTask('thread_plan_retry_one')!.execution!.generation, 2); assert.equal(store.get(planId)!.nodes[0].retriesUsed, 1); assert.equal(calls, 1);
      assert.equal(store.get(planId)!.nodes[2].state, 'completed'); const widened = store.get(planId)!; await store.update(planId, widened.revision, p => { p.policy.maxActiveTasks = 2; });
      const changed = fixture.store.reloadTask('thread_plan_retry_two')!; await fixture.store.transitionExecution(changed.threadId, changed.execution!.revision, task => { task.failureRevision = 2; task.failure!.reason = 'new failure'; });
      await assert.rejects(scheduler.acceptRetry(planId, 'two', changed.threadId, 1, 'user', 'old-version'), /not confirmed/); await scheduler.reconcile(planId);
      const second = await scheduler.acceptRetry(planId, 'two', 'thread_plan_retry_two', 2, 'user', 'retry-two'); const before = store.get(planId)!; await store.update(planId, before.revision, p => { p.retryIntents!.find(i => i.intentId === 'retry-two')!.state = 'executing'; });
      const marker = path.join(fixture.dir, 'retry-cas-committed');
      const script = `const fs=require('fs');const {TaskStore}=require(process.argv[1]);const {ReworkController}=require(process.argv[2]);const {TaskOperations}=require(process.argv[3]);const {CallbackManager}=require(process.argv[4]);const {AgentDetector}=require(process.argv[5]);const {ExecutionController}=require(process.argv[6]);const [dir,id,guard,marker]=process.argv.slice(7);const store=new TaskStore(dir);const cb=new CallbackManager(new AgentDetector(),dir);const ctrl=new ExecutionController(store,{},cb,undefined,undefined,{storageDir:dir,standingScanIntervalMs:0});ctrl.startExecution=async()=>{fs.writeFileSync(marker,'committed');await new Promise(()=>{})};const ops=new TaskOperations({store,rework:new ReworkController(store,cb),dispatcher:{},control:{},execution:ctrl});ops.retry({actor:{kind:'user',by:'user'},admission:'ready'},id,{},JSON.parse(guard)).catch(e=>{console.error(e);process.exit(2)});setInterval(()=>{},1000);`;
      const child = spawn(process.execPath, ['-e', script, require.resolve('../bridge/task-store'), require.resolve('../bridge/rework-controller'), require.resolve('../bridge/application/task-operations'), require.resolve('../bridge/callback-manager'), require.resolve('../bridge/agent-detector'), require.resolve('../bridge/execution-controller'), fixture.dir, second.threadId, JSON.stringify(second.guard), marker], { stdio: 'ignore', windowsHide: true });
      try { const deadline = Date.now() + 30000; while (!fs.existsSync(marker) && Date.now() < deadline && child.exitCode === null) await new Promise(resolve => setTimeout(resolve, 25)); assert.equal(fs.existsSync(marker), true, 'child committed retry before launch'); const closed = new Promise<void>(resolve => child.once('exit', () => resolve())); child.kill(); await closed; } finally { if (child.exitCode === null && !child.killed) child.kill(); }
      assert.equal(fixture.store.reloadTask(second.threadId)!.execution!.generation, 2);
      const restarted = new PlanScheduler({ ...deps, store: new PlanStore(path.join(fixture.dir, 'plans')) }); restarted.dispose(); await restarted.reconcile(planId); await restarted.reconcile(planId);
      assert.equal(store.get(planId)!.retryIntents!.find(i => i.intentId === 'retry-two')!.state, 'executed'); assert.equal(store.get(planId)!.nodes[1].retriesUsed, 1); assert.equal(fixture.store.reloadTask(second.threadId)!.execution!.generation, 2); assert.equal(calls, 1);
      const resumed: string[] = []; fixture.controller.startExecution = async id => { resumed.push(id); return { started: false, reason: 'test' }; }; await fixture.controller.scanAndDrain();
      assert.ok(resumed.includes(second.threadId)); assert.equal(fixture.store.reloadTask(second.threadId)!.execution!.generation, 2);
      const firstTask = fixture.store.reloadTask('thread_plan_retry_one')!; await fixture.store.transitionExecution(firstTask.threadId, firstTask.execution!.revision, t => { t.planRetryReceipts = []; });
      const paused = store.get(planId)!; await store.update(planId, paused.revision, p => { p.status = 'paused'; p.retryIntents![0].state = 'accepted'; p.retryIntents![1].state = 'executing'; p.nodes[0].state = 'failed'; p.nodes[0].pendingIntentId = 'retry-one'; p.nodes[1].state = 'failed'; p.nodes[1].pendingIntentId = 'retry-two'; });
      await restarted.reconcile(planId); const pausedResult = store.get(planId)!; assert.equal(pausedResult.retryIntents![0].state, 'accepted'); assert.equal(pausedResult.retryIntents![1].state, 'executed'); assert.equal(calls, 1);
    } finally { await fixture.cleanup(); }
  });
  test('plan pause resumes from a recorded first task and pauses the second once', async () => {
    const fixture = await setupFixture({ useFastLock: true });
    try {
      const planId = 'plan_20261203_120000_12345678'; const store = new PlanStore(path.join(fixture.dir, 'plans'));
      const plan: PlanRecord = { schema: 'mesh-plan/v1', planId, revision: 0, title: 'plan', workspaceId: 'workspace', deliveryTarget: 'refs/heads/master', source: { path: '', sha256: '', importedAt: '', id: 'test' }, status: 'running', policy: { maxActiveTasks: 2, maxRetriesPerNode: 0, countWaitingAsActive: true }, pm: { agent: 'codex', sessionCaptured: false, consecutiveFailures: 0 }, nodes: [], eventCursor: 0, nextEventSeq: 1, createdAt: '', updatedAt: '' };
      for (const name of ['one', 'two']) {
        const task = createThread(`thread_plan_pause_${name}`); task.planRef = { planId, nodeId: name, attemptNo: 1, intentId: `dispatch-${name}` };
        task.workspace.id = 'workspace'; task.workspace.rootPath = fixture.dir; task.workspace.executionPath = fixture.dir;
        task.worktree = { path: fixture.dir, commonDir: fixture.dir, deliveryTarget: { ref: 'refs/heads/master', repositoryPath: fixture.dir } } as DelegationThread['worktree'];
        fixture.addRunnableThread(task); plan.nodes.push({ id: name, title: name, prompt: name, dependsOn: [], agent: 'claude_code', reviewer: 'codex', origin: 'file', state: 'active', threadId: task.threadId, attempts: [{ attemptNo: 1, action: 'dispatch', threadId: task.threadId, intentId: `dispatch-${name}`, by: 'user', at: '', result: 'executed' }], retriesUsed: 0 });
      }
      await store.create(plan);
      const ops = new TaskOperations({ store: fixture.store, dispatcher: {} as never, rework: {} as never, control: new TaskControlService(fixture.store), execution: fixture.controller }); const ctx = { actor: { kind: 'user' as const, by: 'user' }, admission: 'ready' as const }; let calls = 0;
      const deps = { store, dispatch: async () => ({ state: 'no_side_effects' as const }), reconcile: (ref: import('../bridge/types').PlanRef) => { const task = fixture.store.reloadTask(`thread_plan_pause_${ref.nodeId}`)!; return { state: 'created' as const, threadId: task.threadId, task }; }, getTask: fixture.store.reloadTask.bind(fixture.store), delivered: () => false, maxActiveTasksCap: () => 2, pauseTask: async (id: string, guard: import('../bridge/types').PlanPauseGuard) => { calls++; return ops.pause(ctx, id, 'Paused with plan', guard); } };
      const scheduler = new PlanScheduler(deps); scheduler.dispose(); await scheduler.control(planId, 'pause', 'old-pause', { pauseInFlight: true }); await scheduler.control(planId, 'resume', 'old-resume'); await scheduler.control(planId, 'pause', 'default-pause');
      const oldRestart = new PlanScheduler({ ...deps, store: new PlanStore(path.join(fixture.dir, 'plans')) }); oldRestart.dispose(); await oldRestart.reconcile(planId);
      assert.equal(calls, 0); assert.deepEqual(store.get(planId)!.controlIntents![0].pauseTargets!.map(t => t.state), ['revoked', 'revoked']);
      await scheduler.control(planId, 'resume', 'default-resume'); await scheduler.control(planId, 'pause', 'pause', { pauseInFlight: true });
      const before = store.get(planId)!; const first = before.controlIntents!.at(-1)!.pauseTargets![0]; await store.update(planId, before.revision, p => { p.controlIntents!.at(-1)!.pauseTargets![0].state = 'executing'; });
      await ops.pause(ctx, first.threadId, 'Paused with plan', first.guard); const restarted = new PlanScheduler({ ...deps, store: new PlanStore(path.join(fixture.dir, 'plans')) }); restarted.dispose(); await restarted.reconcile(planId); await restarted.reconcile(planId);
      const current = store.get(planId)!; assert.deepEqual(current.controlIntents!.at(-1)!.pauseTargets!.map(t => t.state), ['paused', 'paused']); assert.equal(calls, 1);
      await restarted.control(planId, 'pause', 'pause', { pauseInFlight: true }); assert.equal(calls, 1);
    } finally { await fixture.cleanup(); }
  });
  test('guarded plan pause records its receipt in the same task transition and rejects decision or changed identity', async () => {
    const fixture = await setupFixture({ useFastLock: true });
    try {
      const task = createThread('thread_plan_pause_guard'); task.planRef = { planId: 'plan_test', nodeId: 'node', attemptNo: 1, intentId: 'dispatch' }; fixture.addRunnableThread(task);
      const guard = { intentId: 'pause-one', planRef: task.planRef, generation: task.execution!.generation, operationId: task.execution!.operationId };
      await assert.rejects(fixture.controller.pauseExecution(task.threadId, 'pause', 'user', undefined, undefined, { ...guard, generation: 999 }), /PLAN_PAUSE_STALE_OR_INELIGIBLE/);
      const original = fixture.store.transitionExecution.bind(fixture.store); let injected = false;
      fixture.store.transitionExecution = async (id, revision, change, cleanupToken, exitProof) => { if (!injected) { injected = true; const fresh = fixture.store.reloadTask(id)!; await original(id, fresh.execution!.revision, t => { t.status = 'wait_decision'; }); } return original(id, revision, change, cleanupToken, exitProof); };
      await assert.rejects(fixture.controller.pauseExecution(task.threadId, 'pause', 'user', undefined, undefined, guard), /PLAN_PAUSE_STALE_OR_INELIGIBLE/);
      assert.equal(fixture.store.reloadTask(task.threadId)!.planPauseReceipts, undefined);
      fixture.store.transitionExecution = original; const fresh = fixture.store.reloadTask(task.threadId)!; await original(task.threadId, fresh.execution!.revision, t => { t.status = 'queued'; });
      await fixture.controller.pauseExecution(task.threadId, 'pause', 'user', undefined, undefined, guard);
      const result = fixture.store.reloadTask(task.threadId)!; assert.equal(result.status, 'paused'); assert.equal(result.planPauseReceipts?.[0].intentId, 'pause-one');
    } finally { await fixture.cleanup(); }
  });
  function failedBootstrap(threadId: string, artifactDir: string): DelegationThread {
    const task = createThread(threadId, 'review');
    task.artifactDir = artifactDir;
    task.workspace.dispatchAccepted = true;
    task.status = 'failed';
    task.execution!.purpose = 'bootstrap';
    task.reviewBootstrap = { phase: 'failed', attempts: 1, lastError: 'Reviewer could not connect' };
    task.failure = { stage: 'bootstrap', reason: task.reviewBootstrap.lastError!, at: task.createdAt, round: 1 };
    task.rounds[0].status = 'failed';
    task.rounds[0].error = task.failure.reason;
    return task;
  }

  test('retry of a failed bootstrap confirms a fresh credential and starts the original developer round', async () => {
    const fixture = await setupFixture({ useFastLock: true });
    try {
      const task = failedBootstrap('thread_bootstrap_retry', path.join(fixture.dir, 'task-artifacts'));
      fixture.addRunnableThread(task);
      const oldToken = 'expired-bootstrap-credential';
      assert.ok(writeReviewerBootstrapToken({
        threadId: task.threadId,
        token: oldToken,
        agent: task.initiatorAgent,
        createdAt: task.createdAt,
        hostPid: 1234,
      }, fixture.dir, task.artifactDir));

      fixture.runner.setOnExecute(async (options) => {
        if (options.role !== 'bootstrap') return;
        const current = fixture.store.reloadTask(task.threadId)!;
        assert.equal(current.reviewBootstrap?.phase, 'pending');
        assert.equal(current.rounds[0].status, 'running');
        assert.equal(current.rounds[0].error, undefined);
        assert.equal(options.receiverSessionId, task.reviewerSessionId);
        const credential = readReviewerBootstrapToken(task.threadId, fixture.dir, task.artifactDir)!;
        assert.equal(credential.hostPid, undefined);
        await assert.rejects(confirmReviewerBootstrapTask(fixture.store, task.threadId, { token: oldToken }, fixture.dir), /token mismatch/);
        await confirmReviewerBootstrapTask(fixture.store, task.threadId, { token: credential.token }, fixture.dir);
        return { actualSessionId: task.reviewerSessionId };
      });

      await fixture.controller.retryOperation(task.threadId);
      await fixture.controller.waitForActiveExecutions(5000);
      const current = fixture.store.reloadTask(task.threadId)!;
      assert.equal(current.reviewBootstrap?.phase, 'confirmed');
      assert.equal(current.execution?.generation, 2);
      assert.equal(current.reviewerSessionId, task.reviewerSessionId);
      assert.equal(current.receiverSessionId, task.receiverSessionId);
      assert.equal(current.rounds[0].error, undefined);
      assert.ok(fixture.runner.executions.some(call => call.taskThreadId === task.threadId && call.taskRound === 1));
      assert.equal(readReviewerBootstrapToken(task.threadId, fixture.dir, task.artifactDir), undefined);
    } finally {
      await fixture.cleanup();
    }
  });

  test('failed bootstrap remains failed when its replacement credential cannot be written', async () => {
    const fixture = await setupFixture({ useFastLock: true });
    try {
      const task = failedBootstrap('thread_bootstrap_retry_no_token', path.join(fixture.dir, 'task-artifacts'));
      fixture.addRunnableThread(task);
      fs.mkdirSync(reviewerBootstrapTokenPath(task.threadId, fixture.dir, task.artifactDir), { recursive: true });
      const before = fixture.store.reloadTask(task.threadId);

      await assert.rejects(fixture.controller.retryOperation(task.threadId), /could not write a new credential/);
      assert.deepEqual(fixture.store.reloadTask(task.threadId), before);
      assert.equal(fixture.runner.executions.length, 0);
    } finally {
      await fixture.cleanup();
    }
  });

  test('v2 scan admits eligible merge domains in durable waiting order', async (t) => {
    let now = Date.now();
    const fixture = await setupFixture({ useFastLock: true, wallClockNow: () => now });
    try {
      fixture.enableSplitMergeProtocol();
      const repo = path.join(fixture.dir, 'repo');
      initRepo(repo);
      const waiting = (id: string, waitedMs: number) => {
        git(repo, 'branch', id);
        const task = createThread(id, 'merge');
        task.worktree = createTaskWorktree(resolveGitRepository(repo, fixture.dir, id), id, fixture.dir);
        task.workspace = testWorkspace(task.worktree.path);
        task.execution!.version = 2;
        task.execution!.queue = { reason: 'merge_lock', enteredAt: new Date(now - waitedMs).toISOString() };
        return task;
      };
      const newer = waiting('thread_merge_newer', 500);
      const first = waiting('thread_merge_first', 1_000);
      const blocked = waiting('thread_merge_dependency', 3_000);
      blocked.reviewBlocked = { waitingForThreadId: 'thread_external_dependency', at: blocked.createdAt, by: 'reviewer' };
      const exhausted = waiting('thread_merge_exhausted', 2_000);
      exhausted.execution!.budget.spentActiveMs = exhausted.execution!.budget.limitMs;
      const delayed = waiting('thread_merge_delayed', 4_000);
      delayed.execution!.queue!.notBefore = new Date(now + 120_000).toISOString();
      for (const task of [newer, first, blocked, exhausted, delayed]) fixture.store.upsertTask(task);

      const timers = (fixture.controller as unknown as { backoffTimers: Map<string, NodeJS.Timeout> }).backoffTimers;
      const timer = setTimeout(() => {}, 120_000);
      timer.unref();
      timers.set(delayed.threadId, timer);

      const attempted: string[] = [];
      const { commonDir } = resolveGitMergeLockIdentity(repo);
      t.mock.method(MeshFileLock.prototype, 'acquire', async function (this: MeshFileLock, ...args: Parameters<MeshFileLock['acquire']>) {
        const identity = args[5]!;
        const claim = fixture.store.getTask(identity.threadId)!;
        assert.equal(this.lockPath, meshTargetMergeLockPath(fixture.dir, commonDir, claim.worktree!.deliveryTarget!.ref));
        assert.equal(claim.execution?.run?.id, identity.runId);
        assert.equal(claim.status, 'queued', 'merging is published only after lock acquisition');
        attempted.push(claim.threadId);
        return undefined;
      });

      assert.equal((await fixture.controller.startExecution(blocked.threadId, 'merge')).reason, 'dependency_pending');
      assert.equal((await fixture.controller.startExecution(delayed.threadId, 'merge')).reason, 'not_before');
      assert.equal(timers.get(delayed.threadId), timer, 'an early wake keeps the deadline notification');
      await Promise.all([fixture.controller.scanAndDrain(), fixture.controller.scanAndDrain()]);
      now += 60_000;
      await fixture.controller.scanAndDrain();
      const waitingOrder = [first.threadId, newer.threadId, first.threadId, newer.threadId];
      assert.deepEqual(attempted, waitingOrder);
      const held = fixture.store.getTask(first.threadId)!;
      assert.equal(held.execution!.queue?.enteredAt, first.execution!.queue?.enteredAt);
      assert.equal(held.execution!.attempt, first.execution!.attempt);
      assert.equal(fixture.store.getTask(newer.threadId)?.execution?.queue?.enteredAt, newer.execution?.queue?.enteredAt);
      await fixture.store.transitionExecution(held.threadId, held.execution!.revision, task => {
        task.execution!.run = { id: 'merge-handshake', step: 'starting', state: 'starting',
          startedAt: new Date(now).toISOString(), owner: { pid: process.pid, birthId: getProcessBirthId(process.pid)! } };
      });
      await fixture.controller.scanAndDrain();
      assert.deepEqual(attempted, [...waitingOrder, newer.threadId], 'a live merge handshake leaves an independent ref eligible');
    } finally {
      await fixture.cleanup();
    }
  });

  test('v2 Agent capacity uses durable runs and preserves queued handoffs', async (t) => {
    const fixture = await setupFixture({ useFastLock: true });
    let finish!: () => void;
    const held = new Promise<void>((resolve) => { finish = resolve; });
    try {
      saveBridgePolicy({ concurrency: { enabled: true, maxConcurrentTasks: 2, maxConcurrentPerAgent: 1 } }, fixture.dir);
      const task = (id: string, agent: DelegationThread['targetAgent']) => {
        const thread = createThread(id);
        thread.targetAgent = agent;
        thread.execution!.version = 2;
        thread.receiverSessionCaptured = false;
        return thread;
      };
      const occupied = task('thread_slot_live', 'claude_code');
      occupied.status = 'running';
      occupied.execution!.run = { id: 'live-slot', role: 'developer', step: 'starting', state: 'starting',
        startedAt: occupied.createdAt, owner: { pid: process.pid, birthId: getProcessBirthId(process.pid)! } };
      const expired = task('thread_slot_exited', 'codex');
      expired.status = 'running';
      expired.execution!.run = { id: 'exited-slot', role: 'developer', step: 'starting', state: 'starting',
        startedAt: expired.createdAt, owner: { pid: 99_999_995, birthId: 'exited-fixture' } };
      const blocked = task('thread_slot_peer', 'claude_code');
      blocked.execution!.next = { phase: 'develop', round: 1, sourceRunId: 'previous-review' };
      blocked.execution!.budget.spentActiveMs = 12_345;
      blocked.execution!.autoRetriesUsed = 1;
      const independent = task('thread_slot_other_agent', 'codex');
      const overflow = task('thread_slot_overflow', 'deepseek_harness');
      for (const thread of [occupied, expired, blocked, independent, overflow]) fixture.store.upsertTask(thread);
      const legacy = fixture.registry.begin('historical-observation', 1, 'codex');
      t.after(() => fixture.registry.end(legacy));
      t.mock.method(fixture.runner, 'execute', async () => {
        await held;
        return { exitCode: 1, error: 'controlled stop' };
      });

      assert.equal((await fixture.controller.startExecution(blocked.threadId)).reason, 'capacity_limit_agent');
      const queued = fixture.store.getTask(blocked.threadId)!;
      assert.equal(queued.execution!.queue?.reason, 'capacity');
      assert.deepEqual(queued.execution!.next, blocked.execution!.next);
      assert.deepEqual(queued.execution!.budget, blocked.execution!.budget);
      assert.equal(queued.execution!.autoRetriesUsed, 1);
      assert.equal((await fixture.controller.startExecution(independent.threadId)).started, true);
      assert.equal((await fixture.controller.startExecution(overflow.threadId)).reason, 'capacity_limit');
      assert.equal((await fixture.controller.startExecution(blocked.threadId)).started, false);
      const stillQueued = fixture.store.getTask(blocked.threadId)?.execution;
      assert.equal(stillQueued?.revision, queued.execution!.revision, 'still blocked does not write again');
      assert.deepEqual(stillQueued?.queue, queued.execution!.queue);
    } finally {
      finish();
      await fixture.cleanup();
    }
  });

  test('v2 scheduler restores a paused dependency-blocked review and wakes it after its sibling settles', async (t) => {
    const fixture = await setupFixture({ useFastLock: true, standingScanIntervalMs: 60_000 });
    const rework = new ReworkController(fixture.store, fixture.callbackManager);
    try {
      const dependency = createThread('thread_review_dependency');
      dependency.execution!.version = 2;
      dependency.status = 'running';
      const review = createThread('thread_review_parked', 'review');
      review.execution!.version = 2;
      review.reviewerSessionCaptured = false;
      review.status = 'reviewing';
      review.rounds[0].status = 'completed';
      fixture.store.upsertTask(dependency);
      fixture.store.upsertTask(review);
      const wake = t.mock.method(fixture.callbackManager, 'launchReviewer');

      await assert.rejects(rework.blockReview({ threadId: review.threadId, waitingForThreadId: 'missing' }), /not found/);
      await assert.rejects(rework.blockReview({ threadId: review.threadId, waitingForThreadId: review.threadId }), /cycle/);
      await rework.blockReview({ threadId: review.threadId, waitingForThreadId: dependency.threadId });
      const parked = fixture.store.reloadTask(review.threadId)!;
      assert.equal(parked.reviewBlocked?.waitingForThreadId, dependency.threadId);
      assert.equal(parked.execution?.queue?.reason, 'dependency');
      assert.equal((await fixture.controller.startExecution(review.threadId)).reason, 'dependency_pending');
      await fixture.controller.scanAndDrain();
      assert.equal(wake.mock.callCount(), 0);
      const paused = await fixture.controller.pauseExecution(review.threadId);
      assert.equal(paused.status, 'paused');
      assert.equal(paused.execution?.queue, undefined);
      const resumed = await fixture.controller.resumeOperation(review.threadId);
      assert.equal(resumed.status, 'reviewing');
      assert.deepEqual(resumed.reviewBlocked, parked.reviewBlocked);
      assert.deepEqual(resumed.execution?.queue, parked.execution?.queue);
      assert.equal(resumed.execution?.run, undefined);
      assert.equal(wake.mock.callCount(), 0);
      await fixture.store.transitionExecution(dependency.threadId, dependency.execution!.revision, (task) => {
        task.status = 'failed';
      });

      const deadline = Date.now() + 5_000;
      while (!wake.mock.callCount() && Date.now() < deadline) {
        await new Promise(resolve => setTimeout(resolve, 20));
      }
      assert.equal(wake.mock.callCount(), 1);
      assert.equal(fixture.store.getTask(review.threadId)?.reviewBlocked, undefined);
    } finally {
      rework.dispose();
      await fixture.cleanup();
    }
  });

  test('v2 resume preserves an external review park until the user explicitly wakes the reviewer', async (t) => {
    const fixture = await setupFixture({ useFastLock: true });
    const rework = new ReworkController(fixture.store, fixture.callbackManager);
    try {
      const review = createThread('thread_external_review_park', 'review');
      review.status = 'reviewing';
      review.rounds[0].status = 'completed';
      review.execution!.budget.spentActiveMs = 123;
      fixture.addRunnableThread(review);
      const wake = t.mock.method(fixture.callbackManager, 'launchReviewer', async () => ({ launchSucceeded: false }));
      await rework.blockReview({ threadId: review.threadId, reason: 'Waiting for revised evidence' });
      await fixture.controller.pauseExecution(review.threadId);
      const resumed = await fixture.controller.resumeOperation(review.threadId);

      assert.equal(resumed.status, 'reviewing');
      assert.equal(resumed.reviewBlocked?.reason, 'Waiting for revised evidence');
      assert.equal(resumed.execution?.queue?.reason, 'dependency');
      assert.equal(resumed.execution?.operationId, review.execution?.operationId);
      assert.equal(resumed.execution?.budget.spentActiveMs, 123);
      assert.equal(resumed.reviewerSessionId, review.reviewerSessionId);
      assert.equal(resumed.rounds[0].status, 'completed');
      assert.equal(resumed.interruption, undefined);
      assert.equal(resumed.interruptions?.at(-1)?.kind, 'paused');
      assert.equal(wake.mock.callCount(), 0);

      assert.equal(await fixture.controller.wakeReviewerV2(review.threadId, 1, true), true);
      await fixture.controller.waitForActiveExecutions(3000);
      assert.equal(wake.mock.callCount(), 1);
      assert.equal(fixture.store.reloadTask(review.threadId)?.reviewBlocked, undefined);
    } finally {
      rework.dispose();
      await fixture.cleanup();
    }
  });

  test('v2 scheduler reports a missing persisted dependency without starting the parked review', async () => {
    const fixture = await setupFixture({ useFastLock: true });
    try {
      const review = createThread('thread_review_lost_dependency', 'review');
      review.status = 'reviewing';
      review.rounds[0].status = 'completed';
      review.execution!.version = 2;
      review.execution!.queue = { reason: 'dependency' };
      review.reviewBlocked = { waitingForThreadId: 'thread_removed', at: review.createdAt, by: 'reviewer' };
      fixture.store.upsertTask(review);

      await fixture.controller.scanAndDrain();
      const deadline = Date.now() + 5_000;
      let task = fixture.store.getTask(review.threadId);
      while (task?.status !== 'failed' && Date.now() < deadline) {
        await new Promise(resolve => setTimeout(resolve, 20));
        task = fixture.store.getTask(review.threadId);
      }
      assert.equal(task?.status, 'failed');
      assert.equal(task?.reviewFailure?.kind, 'unresolvable_park');
      assert.match(task?.reviewFailure?.reason || '', /thread_removed/);
      assert.equal(task?.execution?.run, undefined);
      assert.equal(task?.rounds[0].status, 'completed');
    } finally {
      await fixture.cleanup();
    }
  });

  // Scenario 2: Active budget with monotonic tracking; output does not extend budget
  test('Scenario 2: Active time budget is enforced and output does not extend deadline', async () => {
    const fixture = await setupFixture({ useFastLock: true });
    try {
      const thread = createThread('thread_s2', 'develop');
      // Set small budget limit: 50ms
      thread.execution!.budget.limitMs = 50;
      fixture.addRunnableThread(thread);

      // Runner hangs longer than budget
      fixture.runner.setOnExecute(async () => {
        await new Promise((r) => setTimeout(r, 100));
        return { exitCode: 0, stdout: 'stream chunk', extractedOutput: 'chunk' };
      });

      const res = await fixture.controller.startExecution('thread_s2', 'develop');
      assert.strictEqual(res.started, true);

      // Wait for execution worker to hit timeout
      const deadline2 = Date.now() + 15_000;
      let fresh = fixture.store.getTask('thread_s2');
      while (fresh?.status !== 'failed' && Date.now() < deadline2) {
        await new Promise((r) => setTimeout(r, 20));
        fresh = fixture.store.getTask('thread_s2');
      }
      assert.strictEqual(fresh?.status, 'failed');
      assert.strictEqual(fresh?.failure?.code, 'TIMEOUT');
    } finally {
      await fixture.cleanup();
    }
  });

  // Scenario 3: Max 2 auto-retries with backoffs 5s / 30s; fingerprint change does not reset count
  test('Scenario 3: Transient error auto-retries max 2 times; error message change preserves retry count', async () => {
    let virtualTime = 1_700_000_000_000;
    const fixture = await setupFixture({
      useFastLock: true,
      retryBackoffsMs: AUTO_RETRY_BACKOFFS_MS,
      wallClockNow: () => virtualTime,
    });
    try {
      const thread = createThread('thread_s3', 'develop');
      fixture.addRunnableThread(thread);

      // 1st attempt: transient failure
      fixture.runner.setNextResult({
        exitCode: 1,
        error: 'connection error: server reset',
        assessment: {
          success: false,
          errorCode: 'NONZERO_EXIT',
          exitCode: 1,
          stream: { chunkCount: 0, stdoutBytes: 0, stderrBytes: 20, hasActualOutput: false, continuous: false, gapExceeded: false, maxGapMs: 0, gapThresholdMs: 60000 },
        },
      });

      await fixture.controller.startExecution('thread_s3', 'develop');
      const deadline3_1 = Date.now() + 15_000;
      let fresh = fixture.store.getTask('thread_s3');
      while ((fresh?.status !== 'queued' || fresh?.execution?.autoRetriesUsed !== 1) && Date.now() < deadline3_1) {
        await new Promise((r) => setTimeout(r, 20));
        fresh = fixture.store.getTask('thread_s3');
      }
      assert.strictEqual(fresh?.status, 'queued');
      assert.strictEqual(fresh?.execution?.autoRetriesUsed, 1);
      assert.strictEqual(fresh?.execution?.queue?.reason, 'backoff');
      assert.ok(fresh?.execution?.queue?.notBefore);

      // Negative assertion: Before 5 seconds elapsed, scanAndDrain will not start the task
      virtualTime += 4_000;
      await fixture.controller.scanAndDrain();
      fresh = fixture.store.getTask('thread_s3');
      assert.strictEqual(fresh?.status, 'queued');
      assert.strictEqual(fresh?.execution?.autoRetriesUsed, 1);

      // 2nd attempt with DIFFERENT error fingerprint
      fixture.runner.setNextResult({
        exitCode: 1,
        error: 'network error: socket hang up',
        assessment: {
          success: false,
          errorCode: 'NONZERO_EXIT',
          exitCode: 1,
          stream: { chunkCount: 0, stdoutBytes: 0, stderrBytes: 20, hasActualOutput: false, continuous: false, gapExceeded: false, maxGapMs: 0, gapThresholdMs: 60000 },
        },
      });

      // Advance virtual time past the 5s backoff and trigger via scanAndDrain
      virtualTime += 1_000;
      await fixture.controller.scanAndDrain();

      const deadline3_2 = Date.now() + 15_000;
      fresh = fixture.store.getTask('thread_s3');
      while ((fresh?.status !== 'queued' || fresh?.execution?.autoRetriesUsed !== 2) && Date.now() < deadline3_2) {
        await new Promise((r) => setTimeout(r, 20));
        fresh = fixture.store.getTask('thread_s3');
      }
      assert.strictEqual(fresh?.status, 'queued');
      // Fingerprint change did NOT reset retry count; it incremented to 2!
      assert.strictEqual(fresh?.execution?.autoRetriesUsed, 2);
      assert.strictEqual(fresh?.execution?.queue?.reason, 'backoff');

      // Negative assertion: Before 30 seconds elapsed, scanAndDrain will not start the task
      virtualTime += 25_000;
      await fixture.controller.scanAndDrain();
      fresh = fixture.store.getTask('thread_s3');
      assert.strictEqual(fresh?.status, 'queued');
      assert.strictEqual(fresh?.execution?.autoRetriesUsed, 2);

      // 3rd attempt: retries exhausted -> enters terminal failed
      fixture.runner.setNextResult({
        exitCode: 1,
        error: 'connection error again',
        assessment: {
          success: false,
          errorCode: 'NONZERO_EXIT',
          exitCode: 1,
          stream: { chunkCount: 0, stdoutBytes: 0, stderrBytes: 20, hasActualOutput: false, continuous: false, gapExceeded: false, maxGapMs: 0, gapThresholdMs: 60000 },
        },
      });

      // Advance virtual time past the 30s backoff and trigger via scanAndDrain
      virtualTime += 5_000;
      await fixture.controller.scanAndDrain();

      const deadline3_3 = Date.now() + 15_000;
      fresh = fixture.store.getTask('thread_s3');
      while (fresh?.status !== 'failed' && Date.now() < deadline3_3) {
        await new Promise((r) => setTimeout(r, 20));
        fresh = fixture.store.getTask('thread_s3');
      }
      assert.strictEqual(fresh?.status, 'failed');
    } finally {
      await fixture.cleanup();
    }
  });

  // Scenario 4: Quota wait does not consume autoRetries; unknown quota enters failed(RATE_LIMITED)
  test('Scenario 4: Known quota wait sets queued(quota) without consuming retries; unknown reset enters failed(RATE_LIMITED)', async () => {
    const fixture = await setupFixture({ useFastLock: true });
    try {
      const thread = createThread('thread_s4', 'develop');
      thread.status = 'running';
      thread.execution!.run = {
        id: 'run_test_quota',
        owner: { pid: process.pid, birthId: String(process.pid) },
        step: 'executing',
        state: 'active',
        startedAt: new Date().toISOString(),
      };
      fixture.addRunnableThread(thread);

      // Call handlePhaseOutcome directly with quotaResetsAt
      const runId = 'run_test_quota';
      await (fixture.controller as any).handlePhaseOutcome('thread_s4', 'develop', runId, {
        ok: false,
        code: 'RATE_LIMITED',
        reason: 'Rate limit exceeded',
        quotaResetsAt: new Date(Date.now() + 60_000).toISOString(),
        transient: true,
      }, { operationId: thread.execution!.operationId, generation: thread.execution!.generation, round: thread.execution!.round });

      let fresh = fixture.store.getTask('thread_s4');
      assert.strictEqual(fresh?.status, 'queued');
      assert.strictEqual(fresh?.execution?.queue?.reason, 'quota');
      // Did NOT consume an auto retry!
      assert.strictEqual(fresh?.execution?.autoRetriesUsed, 0);

      // Reset run for 2nd test
      const rev = fresh!.execution!.revision;
      await fixture.store.transitionExecution('thread_s4', rev, (t) => {
        t.status = 'running';
        t.execution!.next = undefined;
        t.execution!.queue = undefined;
        t.execution!.run = {
          id: 'run_test_quota_2',
          owner: { pid: process.pid, birthId: String(process.pid) },
          step: 'executing',
          state: 'active',
          startedAt: new Date().toISOString(),
        };
      });

      // Rate limit without known reset time
      await (fixture.controller as any).handlePhaseOutcome('thread_s4', 'develop', 'run_test_quota_2', {
        ok: false,
        code: 'RATE_LIMITED',
        reason: 'Unknown rate limit',
        transient: false,
      }, { operationId: fresh!.execution!.operationId, generation: fresh!.execution!.generation, round: fresh!.execution!.round });

      fresh = fixture.store.getTask('thread_s4');
      assert.strictEqual(fresh?.status, 'failed');
      assert.strictEqual(fresh?.failure?.code, 'RATE_LIMITED');
    } finally {
      await fixture.cleanup();
    }
  });

  // Scenario 6: Git sub-steps with empty child don't fail as long as owner alive
  test('Scenario 6: Between Git commands child is temporarily undefined, probeRun returns alive via owner', async () => {
    const fixture = await setupFixture({ useFastLock: true });
    try {
      const thread = createThread('thread_s6', 'merge');
      fixture.addRunnableThread(thread);

      const run: ExecutionControl['run'] = {
        id: 'run_6',
        owner: { pid: process.pid, birthId: getProcessBirthId(process.pid) },
        child: undefined, // Between child steps
        step: 'git_checkout',
        state: 'active',
        startedAt: new Date().toISOString(),
      };

      const probe = fixture.controller.probeRun('thread_s6', run);
      assert.strictEqual(probe, 'alive');
    } finally {
      await fixture.cleanup();
    }
  });

  // Scenario 8: Reviewer tool verdict and trailing CLI exit: only advances once; exit without verdict enters NO_VERDICT
  test('Scenario 8: Reviewer exit without tool verdict enters NO_VERDICT failure', async () => {
    const fixture = await setupFixture({ useFastLock: true });
    try {
      const thread = createThread('thread_s8', 'review');
      thread.reviewBootstrap = { phase: 'confirmed', attempts: 1 };
      fixture.addRunnableThread(thread);

      // Reviewer exits 0 with some output but NEVER called approve_task or request_rework
      fixture.callbackManager.launchReviewer = (async () => ({
        success: true,
        exitCode: 0,
        output: 'A plain-text mention of V2_STARTUP_BLOCKED is not a tool result.',
      })) as any;

      const adapterResult = await (fixture.controller as any).executeReviewAdapter('thread_s8', 'run_s8');
      assert.strictEqual(adapterResult.ok, false);
      assert.strictEqual(adapterResult.code, 'NO_VERDICT');
      assert.match(adapterResult.reason, /without recording a review verdict/);

      fixture.callbackManager.launchReviewer = (async () => ({
        success: true, exitCode: 0,
        output: JSON.stringify({ type: 'item.completed', item: {
          type: 'mcp_tool_call', server: 'agent-mesh-bridge', tool: 'request_rework', status: 'failed',
          error: { message: 'tool call error\n\nCaused by:\n    Mcp error: -32000: V2_STARTUP_BLOCKED: release receipt unavailable' },
        } }),
      })) as any;
      const blockedResult = await (fixture.controller as any).executeReviewAdapter('thread_s8', 'run_s8');
      assert.deepStrictEqual(blockedResult, {
        ok: false, code: 'V2_STARTUP_BLOCKED', reason: 'V2_STARTUP_BLOCKED: release receipt unavailable', stage: 'review',
      });
    } finally {
      await fixture.cleanup();
    }
  });

  // Scenario 10: Task decision across develop, review, merge releases locks and preserves budget on answer
  test('Scenario 10: requestTaskDecision transitions to wait_decision and submitTaskDecision resumes with budget preserved', async () => {
    const fixture = await setupFixture({ useFastLock: true });
    try {
      const thread = createThread('thread_s10', 'merge');
      thread.execution!.budget.spentActiveMs = 1500;
      fixture.addRunnableThread(thread);

      const decision = await fixture.controller.requestTaskDecision('thread_s10', {
        question: 'Resolve merge conflict in file A?',
        resumePoint: 'retry_merge',
      });

      assert.strictEqual(decision.question, 'Resolve merge conflict in file A?');
      assert.strictEqual(decision.resumePoint, 'retry_merge');

      let fresh = fixture.store.getTask('thread_s10');
      assert.strictEqual(fresh?.status, 'wait_decision');
      assert.strictEqual(fresh?.decision?.id, decision.id);

      // Mock merge coordinator to return success when resumed
      (fixture.controller as any).mergeCoordinator.mergeApprovedAttempt = async () => {
        return { status: 'merged', message: 'OK' };
      };

      // Answering the decision resumes execution immediately and preserves budget!
      await fixture.controller.submitTaskDecision('thread_s10', decision.id, 'Accept incoming changes');

      fresh = fixture.store.getTask('thread_s10');
      assert.strictEqual(fresh?.decisions?.find((d) => d.id === decision.id)?.answer, 'Accept incoming changes');
      assert.strictEqual(fresh?.decision?.answer, 'Accept incoming changes');
      // Preserved spent active budget!
      assert.strictEqual(fresh?.execution?.budget.spentActiveMs, 1500);

      await fixture.controller.waitForActiveExecutions(3000);
    } finally {
      await fixture.cleanup();
    }
  });

  // Scenario 11: Write failure before spawn prevents spawn; recovered CAS does not re-merge
  test('Scenario 11: Write failure before spawn aborts execution without spawning child', async () => {
    const fixture = await setupFixture({ useFastLock: true });
    try {
      const thread = createThread('thread_s11', 'develop');
      fixture.addRunnableThread(thread);

      // Simulate transaction failure before spawn (e.g. disk or revision error)
      fixture.store.transitionExecution = async () => {
        throw new Error('Revision conflict or lock acquisition error');
      };

      const res = await fixture.controller.startExecution('thread_s11', 'develop');
      assert.strictEqual(res.started, false);
      assert.match(res.reason || '', /Revision conflict or lock acquisition error/);

      // No child was spawned!
      assert.strictEqual(fixture.runner.executions.length, 0);
    } finally {
      await fixture.cleanup();
    }
  });

  // Scenario 12: Manual retry starts new generation; resume preserves budget
  test('Scenario 12: Manual retry resets autoRetriesUsed and starts new generation; resume preserves budget', async () => {
    const fixture = await setupFixture({ useFastLock: true });
    let finishRunner: (() => void) | undefined;
    try {
      const thread = createThread('thread_s12', 'develop');
      thread.execution!.generation = 1;
      thread.execution!.autoRetriesUsed = 2;
      thread.execution!.budget.spentActiveMs = 5000;
      fixture.addRunnableThread(thread);

      const runnerBarrier = new Promise<void>((r) => { finishRunner = r; });
      fixture.runner.setOnExecute(async () => {
        await runnerBarrier;
        return { exitCode: 1, error: 'Invalid command arguments' };
      });

      // Resume preserves generation, retries, and spent budget
      await fixture.controller.resumeOperation('thread_s12');
      let fresh = fixture.store.getTask('thread_s12');
      assert.strictEqual(fresh?.execution?.generation, 1);
      assert.strictEqual(fresh?.execution?.budget.spentActiveMs, 5000);

      // A resume keeps its live run protected until the phase stops.
      await assert.rejects(fixture.controller.retryOperation('thread_s12'), /not retryable/);
      finishRunner!();
      const deadline = Date.now() + 5_000;
      while (fixture.store.getTask('thread_s12')?.status !== 'failed' && Date.now() < deadline) {
        await new Promise(resolve => setTimeout(resolve, 20));
      }
      assert.strictEqual(fixture.store.getTask('thread_s12')?.status, 'failed');

      // Manual retry increments generation and resets retries and spent budget.
      const retryBarrier = new Promise<void>(resolve => { finishRunner = resolve; });
      fixture.runner.setOnExecute(async () => { await retryBarrier; });
      await fixture.controller.retryOperation('thread_s12');
      fresh = fixture.store.getTask('thread_s12');
      assert.strictEqual(fresh?.execution?.generation, 2);
      assert.strictEqual(fresh?.execution?.autoRetriesUsed, 0);
      assert.strictEqual(fresh?.execution?.budget.spentActiveMs, 0);

      finishRunner!();
    } finally {
      finishRunner?.();
      await fixture.cleanup();
    }
  });

  // Scenario 14: Legacy tasks without execution record are preserved without synthetic execution
  test('Scenario 14: Legacy tasks without execution field retain legacy status semantics', async () => {
    const fixture = await setupFixture({ useFastLock: true });
    try {
      const now = new Date().toISOString();
      const legacyThread: DelegationThread = {
    reviewFlow: 'dedicated',
    reviewBootstrap: { phase: 'confirmed', attempts: 1 },
    reviewerSessionCaptured: true,
    reviewerSessionId: ('reviewer-' + ('thread_legacy_14')),
    callerSessionId: ('reviewer-' + ('thread_legacy_14')),
        threadId: 'thread_legacy_14',
        title: 'Legacy Task',
        initiatorAgent: 'codex',
        targetAgent: 'claude_code',
        status: 'reviewing',
        currentRound: 1,
        createdAt: now,
        updatedAt: now,
        receiverSessionId: 'legacy-sess',
        workspace: testWorkspace(os.tmpdir()),
        summary: { lastPromptSnippet: 'leg', lastOutputSnippet: 'leg', totalDurationMs: 0 },
        rounds: [{ round: 1, type: 'initial', prompt: 'legacy', status: 'completed', durationMs: 0, timestamp: now }],
      };

      fixture.store.upsertTask(legacyThread);

      const readBack = fixture.store.getTask('thread_legacy_14');
      assert.strictEqual(readBack?.status, 'reviewing');
      assert.strictEqual(readBack?.execution, undefined);
    } finally {
      await fixture.cleanup();
    }
  });

  // Scenario 16: retryOperation resets generation/failure and resumes; resumeOperation clears paused state
  test('Scenario 16: retryOperation and resumeOperation restore state to queued/running and clear failures', async () => {
    const fixture = await setupFixture({ useFastLock: true });
    try {
      const task = createThread('thread_s16', 'develop');
      task.status = 'failed';
      task.failure = { stage: 'execution', reason: 'syntax error', code: 'ERROR', at: new Date().toISOString(), round: 1 };
      task.execution = {
        version: 2,
        revision: 1,
        operationId: 'op_s16',
        phase: 'develop',
        round: 1,
        generation: 1,
        attempt: 3,
        autoRetriesUsed: 2,
        budget: { limitMs: 120 * 60 * 1000, spentActiveMs: 5000, maxAutoRetries: 2 },
      };
      fixture.addRunnableThread(task);

      fixture.runner.setNextResult({
        exitCode: 0,
        stdout: 'recovered',
        extractedOutput: 'recovered code',
        assessment: {
          success: true,
          errorCode: 'OK',
          exitCode: 0,
          stream: { chunkCount: 1, stdoutBytes: 14, stderrBytes: 0, hasActualOutput: true, continuous: true, gapExceeded: false, maxGapMs: 10, gapThresholdMs: 60000 },
        },
      });

      const updated = await fixture.controller.retryOperation('thread_s16');
      assert.strictEqual(updated.failure, undefined);
      assert.strictEqual(updated.execution?.generation, 2);
      assert.strictEqual(updated.execution?.autoRetriesUsed, 0);
      assert.strictEqual(updated.execution?.budget.spentActiveMs, 0);

      const fresh = fixture.store.getTask('thread_s16');
      assert.notStrictEqual(fresh?.status, 'failed');

      // Test pause and resume
      await fixture.controller.pauseExecution('thread_s16', 'user pause');
      const paused = fixture.store.getTask('thread_s16');
      assert.strictEqual(paused?.status, 'paused');
      assert.strictEqual(paused?.interruption?.kind, 'paused');

      fixture.runner.setNextResult({
        exitCode: 0,
        stdout: 'resumed',
        extractedOutput: 'resumed code',
        assessment: {
          success: true,
          errorCode: 'OK',
          exitCode: 0,
          stream: { chunkCount: 1, stdoutBytes: 12, stderrBytes: 0, hasActualOutput: true, continuous: true, gapExceeded: false, maxGapMs: 10, gapThresholdMs: 60000 },
        },
      });

      const resumed = await fixture.controller.resumeOperation('thread_s16');
      assert.notStrictEqual(resumed.status, 'paused');
      assert.strictEqual(resumed.interruption, undefined);

      await fixture.controller.waitForActiveExecutions(3000);
    } finally {
      await fixture.cleanup();
    }
  });

  // Scenario 17: User decision submission injects answer into prompt, clears decision, and advances status
  test('Scenario 17: submitTaskDecision injects user answer, clears decision, and resumes execution', async () => {
    const fixture = await setupFixture({ useFastLock: true });
    try {
      const task = createThread('thread_s17', 'develop');
      fixture.addRunnableThread(task);

      const decision = await fixture.controller.requestTaskDecision('thread_s17', {
        question: 'Should we use TypeScript or JavaScript?',
        resumePoint: 'continue_develop',
      });
      assert.ok(decision.id);
      const waiting = fixture.store.getTask('thread_s17');
      assert.strictEqual(waiting?.status, 'wait_decision');
      assert.strictEqual(waiting?.decision?.id, decision.id);

      fixture.runner.setNextResult({
        exitCode: 0,
        stdout: 'built TS',
        extractedOutput: 'TypeScript implementation',
        assessment: {
          success: true,
          errorCode: 'OK',
          exitCode: 0,
          stream: { chunkCount: 1, stdoutBytes: 10, stderrBytes: 0, hasActualOutput: true, continuous: true, gapExceeded: false, maxGapMs: 10, gapThresholdMs: 60000 },
        },
      });

      const answered = await fixture.controller.submitTaskDecision('thread_s17', decision.id, 'Use TypeScript');
      assert.notStrictEqual(answered.status, 'wait_decision');
      assert.strictEqual(answered.decision?.answer, 'Use TypeScript');
      assert.strictEqual(answered.decisions?.[0].answer, 'Use TypeScript');
      assert.ok(answered.rounds[0].prompt.includes('[User Decision Answer]:\nUse TypeScript'));

      await fixture.controller.waitForActiveExecutions(3000);
    } finally {
      await fixture.cleanup();
    }
  });

  test('v2 decision resumes the same reviewer after its source run has exited', async () => {
    const fixture = await setupFixture({ useFastLock: true });
    try {
      const thread = createThread('thread_review_decision_after_exit', 'review');
      const control = thread.execution!;
      const decision = {
        id: 'review-decision', sourceRunId: 'exited-review-run', operationId: control.operationId,
        generation: control.generation, phase: control.phase, round: control.round,
        question: 'Approve local integration?', resumePoint: 'continue_review' as const, createdAt: thread.createdAt,
      };
      thread.status = 'wait_decision';
      thread.rounds[0].status = 'completed';
      thread.decision = decision;
      thread.decisions = [decision];
      fixture.addRunnableThread(thread);

      const startExecution = fixture.controller.startExecution.bind(fixture.controller);
      fixture.controller.startExecution = (...args) => {
        const queued = fixture.store.reloadTask(thread.threadId);
        assert.equal(queued?.status, 'queued');
        assert.equal(queued?.execution?.run, undefined);
        assert.equal(queued?.execution?.next?.sourceRunId, decision.sourceRunId);
        return startExecution(...args);
      };
      const resumedSessions: Array<string | undefined> = [];
      fixture.callbackManager.launchReviewer = async (task, round) => {
        assert.match(round.prompt, /\[User Decision Answer\]:\nAuthorize local integration/);
        resumedSessions.push(task.reviewerSessionId);
        return { success: true, exitCode: 0 };
      };

      const updated = await fixture.controller.submitTaskDecision(thread.threadId, decision.id, 'Authorize local integration');
      assert.equal(updated.decision?.answer, 'Authorize local integration');
      assert.equal(updated.decisions?.[0].sourceRunId, decision.sourceRunId);
      assert.equal(updated.execution?.generation, control.generation);
      await fixture.controller.waitForActiveExecutions(3000);
      assert.deepEqual(resumedSessions, [thread.reviewerSessionId]);
    } finally {
      await fixture.cleanup();
    }
  });

  test('v2 decision rejects a pending answer from a stale generation', async () => {
    const fixture = await setupFixture({ useFastLock: true });
    try {
      const task = createThread('thread_stale_review_decision', 'review');
      fixture.addRunnableThread(task);
      const decision = await fixture.controller.requestTaskDecision(task.threadId, {
        question: 'Proceed with this generation?', resumePoint: 'continue_review',
      });
      const pending = fixture.store.reloadTask(task.threadId)!;
      await fixture.store.transitionExecution(task.threadId, pending.execution!.revision, (current) => {
        current.execution!.generation++;
      });

      await assert.rejects(
        fixture.controller.submitTaskDecision(task.threadId, decision.id, 'Proceed'),
        /changed execution identity/,
      );
      const unchanged = fixture.store.reloadTask(task.threadId)!;
      assert.equal(unchanged.status, 'wait_decision');
      assert.equal(unchanged.decision?.answer, undefined);
      assert.equal(unchanged.execution?.next, undefined);
    } finally {
      await fixture.cleanup();
    }
  });

  // Scenario 18: Anti-stale outcome ignores outdated runId / generation without corrupting task state
  test('Scenario 18: Anti-stale protection prevents older run callbacks from overwriting new run state', async () => {
    const fixture = await setupFixture({ useFastLock: true });
    try {
      const task = createThread('thread_s18', 'develop');
      fixture.addRunnableThread(task);

      await fixture.controller.startExecution('thread_s18', 'develop');
      const running = fixture.store.getTask('thread_s18');
      const currentRunId = running?.execution?.run?.id;
      assert.ok(currentRunId);

      // Attempt to report outcome for an old fake runId
      await (fixture.controller as any).handlePhaseOutcome('thread_s18', 'develop', 'stale-run-999', {
        ok: false,
        code: 'STALE_ERROR',
        reason: 'Should be ignored',
      });

      const afterStale = fixture.store.getTask('thread_s18');
      assert.strictEqual(afterStale?.execution?.run?.id, currentRunId);
      assert.notStrictEqual(afterStale?.status, 'failed');

      await fixture.controller.waitForActiveExecutions(3000);
    } finally {
      await fixture.cleanup();
    }
  });

  // Scenario 24: Decisions persist a durable handoff before execution, while direct resume can start immediately.
  test('Scenario 24: a decision queues its handoff before launch and local resume starts directly', async () => {
    const fixture = await setupFixture({ useFastLock: true });
    try {
      const thread = createThread('thread_s24', 'develop');
      fixture.addRunnableThread(thread);

      // 1. Request decision -> wait_decision
      const dec = await fixture.controller.requestTaskDecision('thread_s24', {
        question: 'Proceed?',
        resumePoint: 'continue_develop',
      });
      assert.strictEqual(fixture.store.getTask('thread_s24')?.status, 'wait_decision');

      // Track all statuses written to disk
      const recordedStatuses: string[] = [];
      const origPersist = (fixture.store as any).persistThread.bind(fixture.store);
      (fixture.store as any).persistThread = (t: DelegationThread) => {
        recordedStatuses.push(t.status);
        return origPersist(t);
      };

      // 2. Submit the decision and consume the persisted handoff in the resident controller.
      await fixture.controller.submitTaskDecision('thread_s24', dec.id, 'yes proceed');
      const afterSubmit = fixture.store.getTask('thread_s24');
      assert.strictEqual(afterSubmit?.status, 'running');
      assert.strictEqual(recordedStatuses[0], 'queued', `Missing durable handoff in: ${recordedStatuses.join(', ')}`);

      // 3. Pause task
      await fixture.controller.pauseExecution('thread_s24', 'user pause');
      assert.strictEqual(fixture.store.getTask('thread_s24')?.status, 'paused');

      recordedStatuses.length = 0;
      // 4. Resume task: must transition directly to running when free
      await fixture.controller.resumeOperation('thread_s24');
      const afterResume = fixture.store.getTask('thread_s24');
      assert.strictEqual(afterResume?.status, 'running');
      assert.ok(!recordedStatuses.includes('queued'), `Unexpected queued state in: ${recordedStatuses.join(', ')}`);

      await fixture.controller.waitForActiveExecutions(3000);
    } finally {
      await fixture.cleanup();
    }
  });
});
