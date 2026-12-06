import { test } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { PlanStore } from '../bridge/planning/store';
import { PlanRecord } from '../bridge/planning/types';
import { acknowledgePmTurn, assertPmTurn, pmSnapshot, decodePmRequest, pmToolDefinitions, validatePmAmend, acceptPmAmend } from '../bridge/planning/mcp';
import { PlanScheduler } from '../bridge/planning/scheduler';
import { MCPServer } from '../bridge/mcp-server';
import { saveBridgePolicy } from '../bridge/bridge-policy';
import { PlanDispatchJournal } from '../bridge/plan-dispatch-journal';
import { WorkspaceRegistry } from '../bridge/workspace';
import { listTaskTemplates } from '../bridge/task-templates';
import { createPlanNodeRouteValidator } from '../bridge/planning/node-route';
import { AgentDetector } from '../bridge/agent-detector';
import { saveModelDefaults } from '../bridge/model-catalog';
import { spawn } from 'child_process';
import * as readline from 'readline';

test('PM credentials bind to the durable plan turn and ACK consumes them', async () => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'plan-mcp-'));
  try {
    const id = 'plan_20261203_120000_abcdef01';
    const plan: PlanRecord = { schema: 'mesh-plan/v1', planId: id, revision: 0, title: 'test', workspaceId: 'w', deliveryTarget: 'refs/heads/main', source: { path: 'source', sha256: 'hash', importedAt: 'now', id: 'x' }, status: 'running', policy: { maxActiveTasks: 1, maxRetriesPerNode: 0, countWaitingAsActive: true }, pm: { agent: 'codex', sessionCaptured: false, consecutiveFailures: 0, turn: { id: 'turn', n: 1, kind: 'event', token: 'secret-token', tokenValid: true, startedAt: new Date().toISOString(), expiresAt: new Date(Date.now() + 60000).toISOString(), eventThrough: 1 } }, nodes: [], eventCursor: 0, nextEventSeq: 1, createdAt: 'now', updatedAt: 'now' };
    const store = new PlanStore(root); await store.create(plan);
    assertPmTurn(store.get(id), 'secret-token');
    for (const agent of ['claude_code', 'deepseek_harness'] as const) {
      assert.throws(() => assertPmTurn({ ...plan, pm: { ...plan.pm, agent } }, 'secret-token'), /PLAN_PM_AGENT_UNSUPPORTED/);
    }
    assert.throws(() => assertPmTurn(store.get(id), 'old-token'), /Invalid or expired/);
    assert.throws(() => assertPmTurn(store.get('plan_20261203_120000_abcdef02'), 'secret-token'), /Invalid or expired/);
    assert.equal(JSON.stringify(pmSnapshot(store.get(id)!)).includes('secret-token'), false);
    const fakeStore = { getStoragePath: () => path.join(root, 'tasks.json') };
    const captured: unknown[] = [];
    const server = new MCPServer({} as any, {} as any, fakeStore as any, {} as any, {} as any, {} as any, undefined, false, undefined, { submit: async (planId, token, intent) => { captured.push({ planId, token, intent }); return { status: 'ACCEPTED' }; } });
    const connectionStore = new PlanStore(path.join(root, 'plans')); await connectionStore.create(plan);
    await assert.rejects(server.handleToolCall('plan_get_status', { planId: id, turnToken: 'secret-token' }), /PLAN_PM_NOT_ADMITTED/);
    process.env.MESH_PLAN_PM = '1'; process.env.MESH_PLAN_ID = id;
    const response = await server.handleToolCall('plan_get_status', { planId: id, turnToken: 'secret-token' });
    assert.equal(response.planId, id);
    assert.equal(JSON.stringify(response).includes('secret-token'), false);
    for (const [name, input, type] of [
      ['plan_retry', { nodeId: 'a', note: 'note' }, 'retry'], ['plan_retarget', { nodeId: 'a', targetAgent: 'codex', reason: 'reason' }, 'retarget'],
      ['plan_replace', { nodeId: 'a', briefAddendum: 'brief', reason: 'reason' }, 'replace'], ['plan_skip', { nodeId: 'a', reason: 'reason' }, 'skip'], ['plan_escalate', { message: 'message' }, 'escalate'],
    ] as const) {
      assert.deepEqual(await server.handleToolCall(name, { planId: id, turnToken: 'secret-token', ...input }), { status: 'ACCEPTED' });
      assert.deepEqual(captured.at(-1), { planId: id, token: 'secret-token', intent: { type, ...input } });
    }
    await assert.rejects(server.handleToolCall('plan_escalate', { planId: id, turnToken: 'wrong', message: 'message' }), /Invalid or expired/);
    assert.equal(captured.length, 5);
    const fresh = connectionStore.get(id)!;
    await connectionStore.update(id, fresh.revision, p => { p.nodes = ['a', 'b'].map(nodeId => ({ id: nodeId, title: nodeId, prompt: 'task', dependsOn: [], agent: 'codex', reviewer: 'claude_code', origin: 'file', state: 'ready', attempts: [], retriesUsed: 0 })); });
    const planFile = path.join(root, 'plans', id, 'plan.json'); const beforeDispatch = fs.readFileSync(planFile);
    const dispatched = await server.handleToolCall('plan_dispatch', { planId: id, turnToken: 'secret-token', nodeIds: ['a', 'b'] });
    assert.equal(dispatched.results[0].status, 'ACCEPTED'); assert.equal(dispatched.results[1].status, 'NO_SLOT');
    assert.deepEqual(fs.readFileSync(planFile), beforeDispatch);
    assert.equal(fs.existsSync(path.join(root, 'plans', id, 'intents', `${dispatched.results[0].intentId}.json`)), true);
    const hostStore = new PlanStore(path.join(root, 'plans'));
    assert.equal((await hostStore.sync(id)).dispatchIntents![0].intentId, dispatched.results[0].intentId);
    const latest = connectionStore.get(id)!; await connectionStore.update(id, latest.revision, p => { p.pm.turn!.tokenValid = false; });
    await assert.rejects(server.handleToolCall('plan_dispatch', { planId: id, turnToken: 'secret-token', nodeIds: ['b'] }), /Invalid or expired/);
    assert.ok(!(await server.getToolDefinitions()).some(tool => tool.name === 'dispatch_task'));
    await assert.rejects(server.handleToolCall('dispatch_task', {}), /unavailable to Plan PM/);
    await assert.rejects(server.handleToolCall('plan_retarget', { planId: id, turnToken: 'secret-token', model: 'unapproved' }), /Unexpected PM argument/);
    await assert.rejects(server.handleToolCall('plan_get_status', { planId: 'plan_20261203_120000_abcdef02', turnToken: 'secret-token' }), /another plan/);
    await acknowledgePmTurn(store, id, 'secret-token', 'done');
    assert.equal(store.get(id)!.pm.turn!.ack, 'done');
    await assert.rejects(acknowledgePmTurn(store, id, 'secret-token', 'again'), /Invalid or expired/);
  } finally { delete process.env.MESH_PLAN_PM; delete process.env.MESH_PLAN_ID; fs.rmSync(root, { recursive: true, force: true }); }
});

test('large PM snapshot stays bounded and retains only recent terminal nodes', () => {
  const nodes = Array.from({ length: 200 }, (_, i) => ({ id: `node-${i}`, title: 'title', prompt: 'x', dependsOn: [], agent: 'codex' as const, reviewer: 'claude_code' as const, origin: 'file' as const, state: (i < 70 ? 'completed' : 'ready') as 'completed' | 'ready', attempts: [], retriesUsed: 0 }));
  const plan = { planId: 'plan', title: 'large', revision: 1, status: 'running', policy: { maxActiveTasks: 1, maxRetriesPerNode: 1, countWaitingAsActive: true }, nodes } as unknown as PlanRecord;
  const snapshot = pmSnapshot(plan);
  assert.ok(Buffer.byteLength(JSON.stringify(snapshot)) <= 24 * 1024);
  assert.equal(snapshot.nodes.length, 150); assert.equal(snapshot.counts.completed, 70); assert.equal(snapshot.slots, 1);
  assert.ok(Array.isArray(snapshot.dispatchable)); assert.ok(Array.isArray(snapshot.waiting));
});

test('each PM operation rejects undeclared parameters and validates its required arguments', () => {
  const samples: Record<string, object> = {
    plan_get_status: {}, plan_dispatch: { nodeIds: ['a'] }, plan_retry: { nodeId: 'a' },
    plan_retarget: { nodeId: 'a', targetAgent: 'codex', reason: 'reason' },
    plan_replace: { nodeId: 'a', briefAddendum: 'brief', reason: 'reason' },
    plan_skip: { nodeId: 'a', reason: 'reason' }, plan_amend: { ops: [{ type: 'add_dependency', nodeId: 'a', dependencyId: 'b' }] },
    plan_escalate: { message: 'message' }, plan_ack: { summary: 'done' },
  };
  for (const definition of pmToolDefinitions()) {
    const input = { planId: 'plan', turnToken: 'credential', ...samples[definition.name] };
    assert.deepEqual(decodePmRequest(definition.name, input), input);
    assert.throws(() => decodePmRequest(definition.name, { ...input, model: 'other' }), /Unexpected PM argument/);
    assert.throws(() => decodePmRequest(definition.name, { ...input, unknown: true }), /Unexpected PM argument/);
    assert.equal(definition.inputSchema.additionalProperties, false);
  }
  assert.throws(() => decodePmRequest('plan_dispatch', { planId: 'p', turnToken: 't', nodeIds: ['a', 'a'] }), /Invalid nodeIds/);
  assert.throws(() => decodePmRequest('plan_retarget', { planId: 'p', turnToken: 't', nodeId: 'a', targetAgent: 'default', reason: 'r' }), /Invalid targetAgent/);
  assert.throws(() => decodePmRequest('plan_amend', { planId: 'p', turnToken: 't', ops: [{ type: 'unknown' }] }), /Unsupported amendment/);
});

test('dependency amendments reject cycles and immutable nodes before any write', () => {
  const plan = { nodes: [
    { id: 'a', state: 'ready', dependsOn: [] }, { id: 'b', state: 'pending', dependsOn: ['a'] },
    { id: 'c', state: 'completed', dependsOn: [] },
  ] } as unknown as PlanRecord;
  validatePmAmend(plan, [{ type: 'add_dependency', nodeId: 'b', dependencyId: 'c' }]);
  assert.throws(() => validatePmAmend(plan, [{ type: 'add_dependency', nodeId: 'a', dependencyId: 'b' }]), /cycle/);
  assert.throws(() => validatePmAmend(plan, [{ type: 'add_dependency', nodeId: 'c', dependencyId: 'a' }]), /cannot be amended/);
  plan.nodes[1].threadId = 'thread-bound';
  assert.throws(() => validatePmAmend(plan, [{ type: 'add_dependency', nodeId: 'b', dependencyId: 'c' }]), /bound task/);
  assert.deepEqual(plan.nodes[1].dependsOn, ['a']);
});

test('split preserves incoming and outgoing edges and rejects protected successors', () => {
  const base = (id: string, dependsOn: string[]) => ({ id, title: id, prompt: 'work', dependsOn, agent: 'codex' as const, reviewer: 'claude_code' as const, origin: 'file' as const, state: 'pending' as const, attempts: [], retriesUsed: 0 });
  const plan = { nodes: [base('a', []), base('b', ['a']), base('c', ['b'])] } as unknown as PlanRecord;
  const item = (id: string) => ({ id, title: id, prompt: 'work', dependsOn: [], agent: 'codex' as const, reviewer: 'claude_code' as const });
  const ops = [{ type: 'split_node' as const, nodeId: 'b', nodes: [item('b-one'), item('b-two')] }];
  const nodes = validatePmAmend(plan, ops, undefined, () => {});
  assert.deepEqual(nodes.find(n => n.id === 'b-one')!.dependsOn, ['a']);
  assert.deepEqual(nodes.find(n => n.id === 'c')!.dependsOn, ['b-one', 'b-two']);
  plan.nodes[2].threadId = 'protected'; assert.throws(() => validatePmAmend(plan, ops), /bound task/);
});

test('accepted dependency amendment is applied exactly once by host', async () => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'pm-amend-')); const id = 'plan_20261203_120000_abcdef01';
  const store = new PlanStore(root);
  const plan = { schema: 'mesh-plan/v1', planId: id, revision: 0, title: 'amend', workspaceId: 'w', deliveryTarget: 'refs/heads/main', source: { path: '', sha256: '', importedAt: '', id: 'x' }, status: 'running', policy: { maxActiveTasks: 1, maxRetriesPerNode: 0, countWaitingAsActive: true }, pm: { agent: 'codex', sessionCaptured: false, consecutiveFailures: 0, turn: { id: 'turn', n: 1, kind: 'event', token: 'secret', tokenValid: true, startedAt: new Date().toISOString(), expiresAt: new Date(Date.now() + 60000).toISOString(), eventThrough: 0 } }, nodes: ['a', 'b'].map(nodeId => ({ id: nodeId, title: nodeId, prompt: 'task', dependsOn: [], agent: 'codex', reviewer: 'claude_code', origin: 'file', state: 'ready', attempts: [], retriesUsed: 0 })), eventCursor: 0, nextEventSeq: 1, createdAt: '', updatedAt: '' } as PlanRecord;
  const scheduler = new PlanScheduler({ store, dispatch: async () => { throw new Error('unexpected dispatch'); }, reconcile: () => ({ state: 'no_side_effects' }), getTask: () => undefined, delivered: () => false, maxActiveTasksCap: () => 1 });
  try {
    await store.create(plan); const before = fs.readFileSync(path.join(root, id, 'plan.json'));
    await assert.rejects(acceptPmAmend(store, id, 'secret', [{ type: 'add_dependency', nodeId: 'a', dependencyId: 'b' }, { type: 'add_dependency', nodeId: 'b', dependencyId: 'a' }]), /cycle/);
    assert.equal(fs.existsSync(path.join(root, id, 'intents', 'amend')), false);
    const accepted = await acceptPmAmend(store, id, 'secret', [{ type: 'add_dependency', nodeId: 'b', dependencyId: 'a' }]);
    assert.deepEqual(fs.readFileSync(path.join(root, id, 'plan.json')), before);
    await scheduler.reconcile(id); await scheduler.reconcile(id);
    const result = store.get(id)!; assert.deepEqual(result.nodes.find(n => n.id === 'b')!.dependsOn, ['a']);
    assert.equal(result.amendReceipts![accepted.intentId].state, 'executed'); assert.equal(result.events!.filter(e => e.type === 'plan_amended').length, 1);
    await assert.rejects(acceptPmAmend(store, id, 'bad', [{ type: 'remove_dependency', nodeId: 'b', dependencyId: 'a' }]), /Invalid or expired/);
    const maliciousId = '00000000-0000-4000-8000-000000000000';
    fs.writeFileSync(path.join(root, id, 'intents', 'amend', `${maliciousId}.json`), JSON.stringify({ intentId: maliciousId, revision: result.revision, state: 'accepted', ops: [{ type: ['add_dependency'], nodeId: 'b', dependencyId: 'a' }] }));
    await scheduler.reconcile(id);
    assert.deepEqual(store.get(id)!.nodes.find(n => n.id === 'b')!.dependsOn, ['a']);
    assert.equal(store.get(id)!.amendReceipts![maliciousId].state, 'rejected');
  } finally { scheduler.dispose(); fs.rmSync(root, { recursive: true, force: true }); }
});

test('cancelled plan settles accepted escalation once without blocking reconciliation', async () => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'pm-control-cancel-')); const id = 'plan_20261203_120000_abcdef01';
  const store = new PlanStore(root);
  const plan = { schema: 'mesh-plan/v1', planId: id, revision: 0, title: 'plan', workspaceId: 'w', deliveryTarget: 'refs/heads/main', source: { path: '', sha256: '', importedAt: '', id: 'x' }, status: 'running', policy: { maxActiveTasks: 1, maxRetriesPerNode: 0, countWaitingAsActive: true }, pm: { agent: 'codex', sessionCaptured: false, consecutiveFailures: 0, turn: { id: 'turn', n: 1, kind: 'event', token: 'secret', tokenValid: true, startedAt: new Date().toISOString(), expiresAt: new Date(Date.now() + 60000).toISOString(), eventThrough: 0 } }, nodes: [], eventCursor: 0, nextEventSeq: 1, createdAt: '', updatedAt: '' } as PlanRecord;
  const scheduler = new PlanScheduler({ store, dispatch: async () => { throw new Error('unexpected dispatch'); }, reconcile: () => ({ state: 'no_side_effects' }), getTask: () => undefined, delivered: () => false, maxActiveTasksCap: () => 1 });
  try {
    await store.create(plan);
    const accepted = await store.submitPmEscalation(id, p => assertPmTurn(p, 'secret'), 'attention');
    const current = store.get(id)!; await store.update(id, current.revision, p => { p.status = 'cancelled'; p.pm.turn!.tokenValid = false; });
    await scheduler.reconcile(id); await scheduler.reconcile(id);
    const final = store.get(id)!; assert.equal(final.status, 'cancelled'); assert.equal(final.pmControlReceipts![accepted.intentId].state, 'rejected');
    assert.equal(final.events!.filter(e => e.intentId === accepted.intentId && e.type === 'intent_failed').length, 1); assert.equal(final.localActions?.length || 0, 0);
  } finally { scheduler.dispose(); fs.rmSync(root, { recursive: true, force: true }); }
});

test('real PM skip binds detached attempt and rejects a changed binding independently', { timeout: 90000 }, async () => {
  const home = fs.mkdtempSync(path.join(os.tmpdir(), 'pm-skip-')); const root = path.join(home, '.agent-mesh-bridge');
  const id = 'plan_20261203_120000_abcdef01'; const store = new PlanStore(path.join(root, 'plans'));
  const plan = { schema: 'mesh-plan/v1', planId: id, revision: 0, title: 'skip', workspaceId: 'w', deliveryTarget: 'refs/heads/main', source: { path: '', sha256: '', importedAt: '', id: 'x' }, status: 'running', policy: { maxActiveTasks: 2, maxRetriesPerNode: 2, countWaitingAsActive: true }, pm: { agent: 'codex', sessionCaptured: false, consecutiveFailures: 0, turn: { id: 'turn', n: 1, kind: 'event', token: 'skip-secret', tokenValid: true, startedAt: new Date().toISOString(), expiresAt: new Date(Date.now() + 60000).toISOString(), eventThrough: 0 } }, nodes: ['a', 'b'].map(n => ({ id: n, title: n, prompt: 'work', dependsOn: [], agent: 'codex', reviewer: 'claude_code', origin: 'file', state: 'detached', threadId: `thread-${n}`, attempts: [{ attemptNo: 1, action: 'dispatch', by: 'pm', intentId: `old-${n}`, at: '', threadId: `thread-${n}`, result: 'executed' }], retriesUsed: 0 })), eventCursor: 0, nextEventSeq: 1, createdAt: '', updatedAt: '' } as PlanRecord;
  await store.create(plan);
  const env: NodeJS.ProcessEnv = { ...process.env, HOME: home, USERPROFILE: home }; delete env.MESH_PLAN_PM; delete env.MESH_PLAN_ID;
  const child = spawn(process.execPath, [path.resolve(__dirname, '../../bin/agent-bridge-mcp.cjs'), '--plan-pm', id], { env, stdio: ['pipe', 'pipe', 'pipe'], windowsHide: true }); child.stderr.resume();
  const lines = readline.createInterface({ input: child.stdout }); const pending = new Map<number, (reply: any) => void>(); let seq = 0;
  lines.on('line', line => { const reply = JSON.parse(line); pending.get(reply.id)?.(reply); pending.delete(reply.id); });
  const call = (name: string, args: object) => new Promise<any>((resolve, reject) => { const n = ++seq; const timer = setTimeout(() => reject(new Error('stdio timeout')), 30000); pending.set(n, value => { clearTimeout(timer); resolve(value); }); child.stdin.write(JSON.stringify({ jsonrpc: '2.0', id: n, method: 'tools/call', params: { name, arguments: args } }) + '\n'); });
  const scheduler = new PlanScheduler({ store, dispatch: async () => { throw new Error('unexpected dispatch'); }, reconcile: () => ({ state: 'no_side_effects' }), getTask: () => undefined, isTaskDeleted: () => true, delivered: () => false, maxActiveTasksCap: () => 2 });
  // This fixture advances the host explicitly so the PM can submit between scans.
  scheduler.dispose();
  try {
    const before = fs.readFileSync(path.join(root, 'plans', id, 'plan.json'));
    const submit = async (nodeId: string) => {
      const reply = await call('plan_skip', { planId: id, turnToken: 'skip-secret', nodeId, reason: 'skip' });
      assert.ok(!reply.error, reply.error?.message);
      return JSON.parse(reply.result.content[0].text);
    };
    const good = await submit('a'); const stale = await submit('b'); assert.equal(good.status, 'ACCEPTED'); assert.equal(stale.status, 'ACCEPTED');
    assert.deepEqual(fs.readFileSync(path.join(root, 'plans', id, 'plan.json')), before);
    const current = store.get(id)!; await store.update(id, current.revision, p => { const n = p.nodes.find(x => x.id === 'b')!; n.threadId = 'thread-new'; n.attempts.push({ attemptNo: 2, action: 'replace', by: 'user', intentId: 'new', at: '', threadId: 'thread-new', result: 'executed' }); });
    await scheduler.reconcile(id); await scheduler.reconcile(id);
    const result = store.get(id)!; assert.equal(result.nodes.find(n => n.id === 'a')!.state, 'skipped'); assert.equal(result.nodes.find(n => n.id === 'b')!.state, 'detached');
    assert.equal(result.localActions!.filter(a => a.intentId === good.intentId).length, 1); assert.equal(result.pmControlReceipts![stale.intentId].reason, 'PM_CONTROL_STALE_BINDING');
    const count = fs.readdirSync(path.join(root, 'plans', id, 'intents', 'pm-task-control')).length;
    const bad = await call('plan_skip', { planId: id, turnToken: 'wrong', nodeId: 'b', reason: 'skip' }); assert.match(bad.error.message, /Invalid or expired/);
    assert.equal(fs.readdirSync(path.join(root, 'plans', id, 'intents', 'pm-task-control')).length, count);
    const afterRejected = await submit('b'); assert.equal(afterRejected.status, 'ACCEPTED');
    const fresh = store.get(id)!; await store.update(id, fresh.revision, p => {
      p.policy.maxRetriesPerNode = 1;
      for (const nodeId of ['retry', 'retarget']) p.nodes.push({ id: nodeId, title: nodeId, prompt: 'work', dependsOn: [], agent: 'codex', reviewer: 'claude_code', origin: 'file', state: 'failed', threadId: `thread-${nodeId}`, attempts: [{ attemptNo: 1, action: 'dispatch', by: 'pm', intentId: `original-${nodeId}`, at: '', threadId: `thread-${nodeId}`, result: 'executed' }], observedFailures: [{ threadId: `thread-${nodeId}`, failureRevision: 3 }], retriesUsed: 0 });
      p.nodes.push({ id: 'replace', title: 'replace', prompt: 'work', dependsOn: [], agent: 'codex', reviewer: 'claude_code', origin: 'file', state: 'detached', threadId: 'thread-replace', attempts: [{ attemptNo: 1, action: 'dispatch', by: 'pm', intentId: 'original-replace', at: '', threadId: 'thread-replace', result: 'executed' }], retriesUsed: 0 });
      p.nodes.push({ id: 'exhausted', title: 'exhausted', prompt: 'work', dependsOn: [], agent: 'codex', reviewer: 'claude_code', origin: 'file', state: 'failed', threadId: 'thread-exhausted', attempts: [{ attemptNo: 1, action: 'dispatch', by: 'pm', intentId: 'original-exhausted', at: '', threadId: 'thread-exhausted', result: 'executed' }], observedFailures: [{ threadId: 'thread-exhausted', failureRevision: 1 }], retriesUsed: 1 });
    });
    for (const [name, args] of [['plan_retry', { nodeId: 'retry' }], ['plan_retarget', { nodeId: 'retarget', targetAgent: 'antigravity', reason: 'change' }], ['plan_replace', { nodeId: 'replace', reason: 'replace', briefAddendum: 'redo' }]] as const) {
      const result = await call(name, { planId: id, turnToken: 'skip-secret', ...args });
      assert.ok(!result.error, result.error?.message);
      assert.equal(JSON.parse(result.result.content[0].text).status, 'ACCEPTED');
    }
    const beforeRejections = fs.readdirSync(path.join(root, 'plans', id, 'intents', 'pm-task-control')).length;
    for (const [name, args] of [['plan_retry', { nodeId: 'exhausted' }], ['plan_retarget', { nodeId: 'exhausted', targetAgent: 'antigravity', reason: 'change' }], ['plan_replace', { nodeId: 'exhausted', reason: 'replace', briefAddendum: 'redo' }]] as const) {
      const result = await call(name, { planId: id, turnToken: 'skip-secret', ...args }); assert.match(result.error.message, /budget exhausted/);
    }
    const conflicting = await call('plan_retarget', { planId: id, turnToken: 'skip-secret', nodeId: 'retry', targetAgent: 'antigravity', reason: 'change' });
    assert.match(conflicting.error.message, /unsettled PM control/);
    assert.equal(fs.readdirSync(path.join(root, 'plans', id, 'intents', 'pm-task-control')).length, beforeRejections);
  } finally { scheduler.dispose(); child.stdin.end(); child.kill(); lines.close(); await new Promise<void>(resolve => child.once('exit', () => resolve())); fs.rmSync(home, { recursive: true, force: true, maxRetries: 20, retryDelay: 50 }); }
});

test('real stdio launcher keeps the fixed plan restriction with cleaned environment', { timeout: 90000 }, async () => {
  const home = fs.mkdtempSync(path.join(os.tmpdir(), 'pm-stdio-'));
  const id = 'plan_20261203_120000_abcdef01'; const root = path.join(home, '.agent-mesh-bridge');
  const store = new PlanStore(path.join(root, 'plans'));
  const plan = { schema: 'mesh-plan/v1', planId: id, revision: 0, title: 'stdio', workspaceId: 'w', deliveryTarget: 'refs/heads/main', source: { path: '', sha256: '', importedAt: '', id: 'x' }, status: 'running', policy: { maxActiveTasks: 1, maxRetriesPerNode: 0, countWaitingAsActive: true }, pm: { agent: 'codex', sessionCaptured: false, consecutiveFailures: 0, turn: { id: 'turn', n: 1, kind: 'event', token: 'stdio-secret', tokenValid: true, startedAt: new Date().toISOString(), expiresAt: new Date(Date.now() + 60000).toISOString(), eventThrough: 0 } }, nodes: ['a', 'b'].map(nodeId => ({ id: nodeId, title: nodeId, prompt: 'task', dependsOn: [], agent: 'codex', reviewer: 'claude_code', origin: 'file', state: 'ready', attempts: [], retriesUsed: 0 })), eventCursor: 0, nextEventSeq: 1, createdAt: '', updatedAt: '' } as PlanRecord;
  const workspace = path.join(home, 'workspace'); fs.mkdirSync(workspace); const ws = new WorkspaceRegistry(root).register(workspace);
  listTaskTemplates(workspace); plan.workspaceId = ws.id;
  const fakeBin = path.join(home, 'bin'); fs.mkdirSync(fakeBin);
  for (const name of ['codex', 'claude', 'agy']) { const file = path.join(fakeBin, process.platform === 'win32' ? `${name}.cmd` : name); fs.writeFileSync(file, ''); fs.chmodSync(file, 0o755); }
  const localDetector = new AgentDetector({ codex: path.join(fakeBin, process.platform === 'win32' ? 'codex.cmd' : 'codex'), claude_code: path.join(fakeBin, process.platform === 'win32' ? 'claude.cmd' : 'claude'), antigravity: path.join(fakeBin, process.platform === 'win32' ? 'agy.cmd' : 'agy') });
  const validateRoute = createPlanNodeRouteValidator(root, localDetector);
  await store.create(plan);
  const initialPlan = store.get(id)!;
  await store.update(id, initialPlan.revision, p => { p.policy.maxActiveTasks = 2; });
  saveBridgePolicy({ planMaxActiveTasksCap: 2 }, root);
  const env: NodeJS.ProcessEnv = { ...process.env, HOME: home, USERPROFILE: home, PATH: fakeBin + path.delimiter + (process.env.PATH || '') }; delete env.MESH_PLAN_PM; delete env.MESH_PLAN_ID;
  const entry = path.resolve(__dirname, '../../bin/agent-bridge-mcp.cjs');
  const child = spawn(process.execPath, [entry, '--plan-pm', id], { env, stdio: ['pipe', 'pipe', 'pipe'], windowsHide: true });
  const lines = readline.createInterface({ input: child.stdout }); let stderr = ''; child.stderr.on('data', b => { stderr += b.toString(); });
  const pending = new Map<number, (response: any) => void>(); let seq = 0;
  lines.on('line', line => { const data = JSON.parse(line); const resolve = pending.get(data.id); if (resolve) { pending.delete(data.id); resolve(data); } });
  const call = (method: string, params: object = {}) => new Promise<any>((resolve, reject) => { const n = ++seq; const timer = setTimeout(() => reject(new Error('stdio timeout')), 30000); pending.set(n, result => { clearTimeout(timer); resolve(result); }); child.stdin.write(JSON.stringify({ jsonrpc: '2.0', id: n, method, params }) + '\n'); });
  try {
    const list = await call('tools/list'); assert.ok(!list.result.tools.some((tool: any) => tool.name === 'dispatch_task'));
    const blocked = await call('tools/call', { name: 'dispatch_task', arguments: {} }); assert.match(blocked.error.message, /unavailable to Plan PM/);
    const invalid = await call('tools/call', { name: 'plan_get_status', arguments: { planId: id, turnToken: 'bad' } }); assert.match(invalid.error.message, /Invalid or expired/);
    const added = await call('tools/call', { name: 'plan_amend', arguments: { planId: id, turnToken: 'stdio-secret', ops: [{ type: 'add_node', node: { id: 'c', title: 'new task', prompt: 'work', dependsOn: ['a'], agent: 'antigravity', reviewer: 'claude_code', templateId: 'programming' } }] } });
    const addResult = JSON.parse(added.result.content[0].text); assert.equal(addResult.status, 'ACCEPTED');
    const hostScheduler = new PlanScheduler({ store: new PlanStore(path.join(root, 'plans')), dispatch: async () => { throw new Error('unexpected dispatch'); }, reconcile: () => ({ state: 'no_side_effects' }), getTask: () => undefined, delivered: () => false, maxActiveTasksCap: () => 2, validateNodeRoute: validateRoute });
    try { await hostScheduler.reconcile(id); await hostScheduler.reconcile(id); } finally { hostScheduler.dispose(); }
    const applied = store.get(id)!; assert.equal(applied.nodes.find(n => n.id === 'c')!.origin, 'pm_amend'); assert.equal(applied.nodes.find(n => n.id === 'c')!.state, 'pending');
    assert.equal(applied.events!.filter(e => e.intentId === addResult.intentId && e.type === 'plan_amended').length, 1);
    const oldRef = { planId: id, nodeId: 'c', attemptNo: 1, intentId: 'old-dispatch' };
    const journal = new PlanDispatchJournal(root, {} as any);
    assert.equal(journal.reserve({ version: 1, planRef: oldRef, threadId: 'thread-old', workspaceRoot: root, commonDir: root, deliveryRef: 'refs/heads/main', deliveryRepositoryPath: root }), true); journal.end(oldRef);
    await store.update(id, applied.revision, p => { p.nodes.find(n => n.id === 'c')!.attempts.push({ attemptNo: 1, action: 'dispatch', by: 'pm', intentId: oldRef.intentId, at: '', result: 'execution_failed' }); });
    const split = await call('tools/call', { name: 'plan_amend', arguments: { planId: id, turnToken: 'stdio-secret', ops: [{ type: 'split_node', nodeId: 'c', nodes: ['c-one', 'c-two'].map(nodeId => ({ id: nodeId, title: nodeId, prompt: 'work', dependsOn: [], agent: 'codex', reviewer: 'claude_code' })) }] } });
    const splitResult = JSON.parse(split.result.content[0].text); assert.equal(splitResult.status, 'ACCEPTED');
    const hostSplit = new PlanScheduler({ store: new PlanStore(path.join(root, 'plans')), dispatch: async () => { throw new Error('unexpected dispatch'); }, reconcile: () => ({ state: 'no_side_effects' }), getTask: () => undefined, delivered: () => false, maxActiveTasksCap: () => 2, validateNodeRoute: validateRoute });
    try { await hostSplit.reconcile(id); await hostSplit.reconcile(id); } finally { hostSplit.dispose(); }
    const splitPlan = store.get(id)!; assert.equal(splitPlan.nodes.some(n => n.id === 'c'), false);
    assert.ok(splitPlan.retiredNodeIds!.includes('c'));
    const legacyView = { ...splitPlan, retiredNodeIds: [], events: [], dispatchIntents: [] };
    assert.ok(store.historicalNodeIds(legacyView).has('c'));
    assert.throws(() => validatePmAmend(legacyView, [{ type: 'add_node', node: { id: 'c', title: 'reused', prompt: 'work', dependsOn: [], agent: 'codex', reviewer: 'claude_code' } }], store.historicalNodeIds(legacyView)), /retired node/);
    for (const nodeId of ['c-one', 'c-two']) assert.deepEqual(splitPlan.nodes.find(n => n.id === nodeId)!.dependsOn, ['a']);
    assert.equal(splitPlan.events!.filter(e => e.intentId === splitResult.intentId && e.type === 'plan_amended').length, 1);
    const rejectedTemplate = await call('tools/call', { name: 'plan_amend', arguments: { planId: id, turnToken: 'stdio-secret', ops: [{ type: 'add_node', node: { id: 'template-removed', title: 'task', prompt: 'work', dependsOn: [], agent: 'antigravity', reviewer: 'claude_code', templateId: 'art' } }] } });
    const rejectedId = JSON.parse(rejectedTemplate.result.content[0].text).intentId;
    fs.unlinkSync(path.join(workspace, '.agent_bridge', 'task-templates', 'art.md'));
    const hostRecheck = new PlanScheduler({ store: new PlanStore(path.join(root, 'plans')), dispatch: async () => { throw new Error('unexpected dispatch'); }, reconcile: () => ({ state: 'no_side_effects' }), getTask: () => undefined, delivered: () => false, maxActiveTasksCap: () => 2, validateNodeRoute: validateRoute });
    try { await hostRecheck.reconcile(id); } finally { hostRecheck.dispose(); }
    const rejectedPlan = store.get(id)!; assert.equal(rejectedPlan.amendReceipts![rejectedId].state, 'rejected'); assert.equal(rejectedPlan.nodes.some(n => n.id === 'template-removed'), false);
    assert.throws(() => validateRoute(rejectedPlan, { agent: 'codex', reviewer: 'claude_code', templateId: 'missing' }), /TEMPLATE/);
    const unavailable = createPlanNodeRouteValidator(root, { resolveExecutable: agent => agent === 'antigravity' ? null : 'available' });
    assert.throws(() => unavailable(rejectedPlan, { agent: 'antigravity', reviewer: 'claude_code' }), /unavailable/);
    assert.throws(() => validateRoute(rejectedPlan, { agent: 'codex', reviewer: 'codex' }), /same-agent/);
    saveModelDefaults({ codex: 'same' }, root, { initiatorModels: { codex: 'same' } });
    assert.throws(() => validateRoute(rejectedPlan, { agent: 'codex', reviewer: 'codex' }), /same-agent/);
    const filesBeforeInvalid = fs.readdirSync(path.join(root, 'plans', id, 'intents', 'amend'));
    const reuse = await call('tools/call', { name: 'plan_amend', arguments: { planId: id, turnToken: 'stdio-secret', ops: [{ type: 'add_node', node: { id: 'c', title: 'reused', prompt: 'work', dependsOn: [], agent: 'codex', reviewer: 'claude_code' } }] } });
    assert.match(reuse.error.message, /retired node/);
    const forgedId = '00000000-0000-4000-8000-000000000001';
    const forgedFile = path.join(root, 'plans', id, 'intents', 'amend', `${forgedId}.json`);
    fs.writeFileSync(forgedFile, JSON.stringify({ intentId: forgedId, revision: splitPlan.revision, state: 'accepted', ops: [{ type: 'add_node', node: { id: 'c', title: 'reused', prompt: 'work', dependsOn: [], agent: 'codex', reviewer: 'claude_code' } }] }));
    const retryHost = new PlanScheduler({ store: new PlanStore(path.join(root, 'plans')), dispatch: async () => { throw new Error('unexpected dispatch'); }, reconcile: () => ({ state: 'no_side_effects' }), getTask: () => undefined, delivered: () => false, maxActiveTasksCap: () => 2 });
    try { await retryHost.reconcile(id); } finally { retryHost.dispose(); }
    assert.equal(store.get(id)!.amendReceipts![forgedId].state, 'rejected');
    fs.unlinkSync(forgedFile);
    const duplicate = await call('tools/call', { name: 'plan_amend', arguments: { planId: id, turnToken: 'stdio-secret', ops: [{ type: 'add_node', node: { id: 'a', title: 'duplicate', prompt: 'work', dependsOn: [], agent: 'codex', reviewer: 'claude_code' } }] } });
    assert.match(duplicate.error.message, /Duplicate node/);
    const cycle = await call('tools/call', { name: 'plan_amend', arguments: { planId: id, turnToken: 'stdio-secret', ops: [{ type: 'add_dependency', nodeId: 'a', dependencyId: 'c-one' }] } });
    assert.match(cycle.error.message, /Dependency cycle/);
    assert.deepEqual(fs.readdirSync(path.join(root, 'plans', id, 'intents', 'amend')), filesBeforeInvalid);
    const beforeProtected = store.get(id)!; await store.update(id, beforeProtected.revision, p => { p.nodes.find(n => n.id === 'a')!.threadId = 'bound'; });
    const protectedSplit = await call('tools/call', { name: 'plan_amend', arguments: { planId: id, turnToken: 'stdio-secret', ops: [{ type: 'split_node', nodeId: 'a', nodes: ['a-one', 'a-two'].map(nodeId => ({ id: nodeId, title: nodeId, prompt: 'work', dependsOn: [], agent: 'codex', reviewer: 'claude_code' })) }] } });
    assert.match(protectedSplit.error.message, /bound task/);
    assert.deepEqual(fs.readdirSync(path.join(root, 'plans', id, 'intents', 'amend')), filesBeforeInvalid);
    const afterProtected = store.get(id)!; await store.update(id, afterProtected.revision, p => { delete p.nodes.find(n => n.id === 'a')!.threadId; });
    const status = await call('tools/call', { name: 'plan_get_status', arguments: { planId: id, turnToken: 'stdio-secret' } });
    assert.equal(JSON.parse(status.result.content[0].text).slots, 2);
    const initial = store.get(id)!; await store.update(id, initial.revision, p => { p.nodes.find(n => n.id === 'b')!.dependsOn = ['a']; });
    const intentNames = fs.readdirSync(path.join(root, 'plans', id, 'intents', 'amend'));
    const malformed = await call('tools/call', { name: 'plan_amend', arguments: { planId: id, turnToken: 'stdio-secret', ops: [{ type: ['add_dependency'], nodeId: 'b', dependencyId: 'a' }] } });
    assert.match(malformed.error.message, /Unsupported amendment operation/);
    assert.deepEqual(fs.readdirSync(path.join(root, 'plans', id, 'intents', 'amend')), intentNames);
    const afterMalformed = store.get(id)!; assert.deepEqual(afterMalformed.nodes.find(n => n.id === 'b')!.dependsOn, ['a']);
    await store.update(id, afterMalformed.revision, p => { p.nodes.find(n => n.id === 'b')!.dependsOn = []; });
    saveBridgePolicy({ planMaxActiveTasksCap: 1 }, root);
    const changed = await call('tools/call', { name: 'plan_get_status', arguments: { planId: id, turnToken: 'stdio-secret' } });
    assert.equal(JSON.parse(changed.result.content[0].text).slots, 1);
    saveBridgePolicy({ planMaxActiveTasksCap: 2 }, root);
    const before = fs.readFileSync(path.join(root, 'plans', id, 'plan.json'));
    const reply = await call('tools/call', { name: 'plan_dispatch', arguments: { planId: id, turnToken: 'stdio-secret', nodeIds: ['a', 'b'] } });
    const payload = JSON.parse(reply.result.content[0].text); assert.deepEqual(payload.results.map((item: any) => item.status), ['ACCEPTED', 'ACCEPTED']);
    assert.deepEqual(fs.readFileSync(path.join(root, 'plans', id, 'plan.json')), before);
    const reserved = await call('tools/call', { name: 'plan_get_status', arguments: { planId: id, turnToken: 'stdio-secret' } });
    assert.equal(JSON.parse(reserved.result.content[0].text).slots, 0);
    const host = new PlanStore(path.join(root, 'plans')); assert.deepEqual((await host.sync(id)).dispatchIntents!.map(i => i.intentId).sort(), payload.results.map((i: any) => i.intentId).sort());
    const controlDir = path.join(root, 'plans', id, 'intents', 'pm-control');
    const wrongEscalation = await call('tools/call', { name: 'plan_escalate', arguments: { planId: id, turnToken: 'bad', message: 'attention' } });
    assert.match(wrongEscalation.error.message, /Invalid or expired/); assert.equal(fs.existsSync(controlDir), false);
    const beforeControl = fs.readFileSync(path.join(root, 'plans', id, 'plan.json'));
    const escalation = await call('tools/call', { name: 'plan_escalate', arguments: { planId: id, turnToken: 'stdio-secret', message: 'attention' } });
    const control = JSON.parse(escalation.result.content[0].text); assert.equal(control.status, 'ACCEPTED');
    assert.deepEqual(fs.readFileSync(path.join(root, 'plans', id, 'plan.json')), beforeControl);
    const hostControl = new PlanScheduler({ store: host, dispatch: async () => { throw new Error('unexpected dispatch'); }, reconcile: () => ({ state: 'no_side_effects' }), getTask: () => undefined, delivered: () => false, maxActiveTasksCap: () => 2 });
    try { await hostControl.reconcile(id); await hostControl.reconcile(id); } finally { hostControl.dispose(); }
    const escalated = host.get(id)!; assert.equal(escalated.status, 'needs_attention'); assert.equal(escalated.localActions!.filter(a => a.intentId === control.intentId).length, 1);
    const ack = await call('tools/call', { name: 'plan_ack', arguments: { planId: id, turnToken: 'stdio-secret', summary: 'done' } }); assert.equal(JSON.parse(ack.result.content[0].text).status, 'ACKNOWLEDGED');
    const expired = await call('tools/call', { name: 'plan_escalate', arguments: { planId: id, turnToken: 'stdio-secret', message: 'late' } }); assert.match(expired.error.message, /Invalid or expired/);
    assert.equal(fs.readdirSync(controlDir).length, 1);
    assert.ok(!JSON.stringify(reply).includes('stdio-secret')); assert.ok(!stderr.includes('stdio-secret'));
  } finally { child.stdin.end(); child.kill(); lines.close(); await new Promise<void>(resolve => child.once('exit', () => resolve())); fs.rmSync(home, { recursive: true, force: true, maxRetries: 20, retryDelay: 50 }); }
});
