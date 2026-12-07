import { test } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { PlanPmEventPump, PlanPmService, PlanRecord, PlanStore } from '../bridge/planning';
import { AuxiliaryRunResult } from '../bridge/autonomous-runner';

test('resident event pump replays unacknowledged durable events after restart and advances only on ack', async t => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-pm-pump-')); const store = new PlanStore(path.join(dir, 'plans')); const id = 'plan_20261203_120000_abcdef01';
  const plan: PlanRecord = { schema: 'mesh-plan/v1', planId: id, revision: 0, title: 'test', workspaceId: 'workspace', deliveryTarget: 'refs/heads/master', source: { path: '', sha256: '', importedAt: '', id: 'x' }, status: 'running', policy: { maxActiveTasks: 1, maxRetriesPerNode: 0, countWaitingAsActive: true }, pm: { agent: 'codex', sessionCaptured: false, consecutiveFailures: 0 }, nodes: [], eventCursor: 0, nextEventSeq: 2, events: [{ seq: 1, type: 'intent_failed', nodeId: 'one', at: 'now' }], createdAt: '', updatedAt: '' }; await store.create(plan);
  let ack = false; const calls: string[] = []; let service!: PlanPmService;
  const deps = { store, planDirectory: () => path.join(dir, 'private'), confirmExit: async () => true, executeAuxiliary: async (o: Parameters<ConstructorParameters<typeof PlanPmService>[0]['executeAuxiliary']>[0]) => { calls.push(o.prompt); await o.onChildPid(123, undefined, 'birth'); o.onNativeSessionId!('session-123'); if (ack) await service.ack(id, o.prompt.match(/turnToken: (\w+)/)![1], 'done'); return { ownerKind: 'plan_pm', ownerId: id, executionId: o.executionId, logPath: o.logPath, result: { assessment: { success: true } } } as AuxiliaryRunResult; } };
  service = new PlanPmService(deps); const first = new PlanPmEventPump(store, service); t.after(() => { first.dispose(); fs.rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 50 }); });
  const denied = new PlanPmEventPump(store, service, () => undefined, () => ({ slots: 0, dispatchable: [], waiting: [] }), () => false);
  await denied.run(id); denied.dispose(); assert.equal(calls.length, 0); assert.equal(store.get(id)!.pm.turn, undefined);
  await first.run(id); assert.equal(store.get(id)!.eventCursor, 0); assert.equal(store.get(id)!.pm.lastTurn?.result, 'no_action');
  const before = store.get(id)!; await store.update(id, before.revision, p => { p.pm.retryAt = new Date(0).toISOString(); });
  ack = true; service = new PlanPmService(deps); const restarted = new PlanPmEventPump(store, service); await restarted.run(id); restarted.dispose();
  assert.equal(store.get(id)!.eventCursor, 1); assert.equal(calls.length, 2); assert.match(calls[1], /intent_failed/); assert.equal(store.get(id)!.pm.sessionId, 'session-123');
  const ready = new PlanPmEventPump(store, service, () => 'ready-fingerprint'); await ready.run(id); await ready.run(id); ready.dispose();
  assert.equal(calls.length, 3, 'an acknowledged unchanged ready snapshot wakes only once'); assert.equal(store.get(id)!.eventCursor, 1);
});

test('external event log wakes PM with a bounded summary and a contiguous delivered cursor', async t => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-pm-bounded-')); const store = new PlanStore(dir); const id = 'plan_20261203_120000_abcdef02';
  const nodes = Array.from({ length: 61 }, (_, i) => ({ id: `node-${i}`, title: `node ${i}`, prompt: 'x'.repeat(1500), dependsOn: [], agent: 'codex' as const, reviewer: 'claude_code' as const, origin: 'file' as const, state: (i === 60 ? 'ready' : 'completed') as 'ready' | 'completed', attempts: [], retriesUsed: 0 }));
  const plan: PlanRecord = { schema: 'mesh-plan/v1', planId: id, revision: 0, title: 'bounded', workspaceId: 'workspace', deliveryTarget: 'refs/heads/master', source: { path: '', sha256: '', importedAt: '', id: 'x' }, status: 'running', policy: { maxActiveTasks: 1, maxRetriesPerNode: 0, countWaitingAsActive: true }, pm: { agent: 'codex', sessionCaptured: false, consecutiveFailures: 0 }, nodes, eventCursor: 0, nextEventSeq: 1, createdAt: '', updatedAt: '' }; await store.create(plan);
  const events = Array.from({ length: 30 }, (_, i) => ({ seq: i + 1, type: 'intent_failed', nodeId: 'node-60', message: 'm'.repeat(500), at: 'now' })); fs.writeFileSync(path.join(dir, id, 'events.jsonl'), events.map(e => JSON.stringify(e)).join('\n') + '\n');
  let prompt = ''; let service!: PlanPmService;
  service = new PlanPmService({ store, planDirectory: () => path.join(dir, 'private'), confirmExit: async () => true, executeAuxiliary: async o => { prompt = o.prompt; await o.onChildPid(123, undefined, 'birth'); o.onNativeSessionId!('session-123'); await service.ack(id, o.prompt.match(/turnToken: (\w+)/)![1], 'ok'); return { ownerKind: 'plan_pm', ownerId: id, executionId: o.executionId, logPath: o.logPath, result: { assessment: { success: true } } } as AuxiliaryRunResult; } });
  const pump = new PlanPmEventPump(store, service, () => 'ready', () => ({ slots: 1, dispatchable: ['node-60'], waiting: [] }));
  t.after(() => { pump.dispose(); fs.rmSync(dir, { recursive: true, force: true, maxRetries: 20, retryDelay: 50 }); });
  await pump.run(id); const parts = prompt.split('\n计划：'); const snapshot = parts[1].split('\n\nplanId:')[0]; const value = JSON.parse(snapshot);
  assert.ok(Buffer.byteLength(snapshot, 'utf8') <= 24 * 1024); assert.equal(value.nodes.length, 21); assert.equal(value.counts.completed, 60); assert.deepEqual(value.dispatchable, ['node-60']); assert.equal(value.slots, 1); assert.ok(!snapshot.includes('x'.repeat(1500)));
  const delivered = JSON.parse(parts[0].split('\n事件：')[1]); assert.ok(delivered.length < events.length); assert.equal(store.get(id)!.eventCursor, delivered.at(-1).seq);
});
