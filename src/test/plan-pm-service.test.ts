import { test } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { PlanPmEventPump, PlanPmService, PlanRecord, PlanStore } from '../bridge/planning';
import { AutonomousRunner, AuxiliaryRunOptions, AuxiliaryRunResult } from '../bridge/autonomous-runner';
import { AgentDetector } from '../bridge/agent-detector';
import { inspectWindowsProcessScopeEvidence } from '../bridge/windows-job';
import { spawn } from 'child_process';
import { getProcessBirthId } from '../bridge/platform';
import { reservePosixPmScope, spawnPosixPm } from '../bridge/planning/posix-pm-scope';
import { windowsJobProcessScope } from '../bridge/process-scope';

const id = 'plan_20261203_120000_abcdef01';
function record(): PlanRecord {
  return { schema: 'mesh-plan/v1', planId: id, revision: 0, title: 'test', workspaceId: 'workspace', deliveryTarget: 'refs/heads/master', source: { path: 'source', sha256: 'hash', importedAt: 'now', id: 'x' }, status: 'running', policy: { maxActiveTasks: 1, maxRetriesPerNode: 0, countWaitingAsActive: true }, pm: { agent: 'codex', sessionCaptured: false, consecutiveFailures: 0 }, nodes: [], eventCursor: 0, nextEventSeq: 3, createdAt: 'now', updatedAt: 'now' };
}
const success = (o: AuxiliaryRunOptions) => ({ ownerKind: 'plan_pm', ownerId: id, executionId: o.executionId, logPath: o.logPath, result: { assessment: { success: true } } } as AuxiliaryRunResult);

test('historical PM agents stay readable and cannot start, chat, retry or issue a PM acknowledgement', async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'pm-agent-allowlist-'));
  try {
    const store = new PlanStore(dir);
    const plan = record();
    plan.pm.agent = 'claude_code';
    plan.events = [{ seq: 1, type: 'node_failed', at: 'now' }];
    plan.nextEventSeq = 2;
    await store.create(plan);
    const service = new PlanPmService({
      store, planDirectory: () => dir, confirmExit: async () => true,
      executeAuxiliary: async () => { throw new Error('Unsupported PM must not launch'); },
    });
    const event = { kind: 'event' as const, prompt: '', eventThrough: 1 };
    await assert.rejects(service.wake(id, event), /PLAN_PM_AGENT_UNSUPPORTED/);
    await assert.rejects(service.chat(id, 'hello'), /PLAN_PM_AGENT_UNSUPPORTED/);
    const pump = new PlanPmEventPump(store, service);
    await pump.run(id);
    pump.dispose();
    const idle = store.get(id)!;
    assert.equal(idle.pm.nextTurn, undefined);
    assert.equal(idle.pmMessages, undefined);
    await store.update(id, idle.revision, current => { current.pm.retryAt = new Date(0).toISOString(); });
    assert.equal(service.nextRetryAt(), undefined);
    await service.runDueRetries(() => { throw new Error('Unsupported PM must not build a retry'); });
    const prior = store.get(id)!;
    await store.update(id, prior.revision, current => {
      current.pm.agent = 'deepseek_harness';
      current.pm.turn = { id: 'old-turn', n: 1, kind: 'event', token: 'old-token', tokenValid: true, startedAt: 'now', expiresAt: '2099-01-01T00:00:00Z', eventThrough: 1 };
    });
    await assert.rejects(service.ack(id, 'old-token', 'late'), /PLAN_PM_AGENT_UNSUPPORTED/);
    assert.equal(await service.recover(id), true);
    const recovered = new PlanStore(dir).get(id)!;
    assert.equal(recovered.pm.agent, 'deepseek_harness');
    assert.equal(recovered.pm.turn, undefined);
    assert.equal(recovered.eventCursor, 0);
  } finally { fs.rmSync(dir, { recursive: true, force: true }); }
});

test('late PM recovery cannot change a cancelled plan or reuse its token', async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'pm-cancelled-'));
  try {
    const store = new PlanStore(dir); const plan = record(); plan.status = 'cancelled'; plan.pm.consecutiveFailures = 2;
    plan.pm.turn = { id: 'turn', n: 1, kind: 'event', token: 'secret', tokenValid: false, startedAt: '', expiresAt: '2099-01-01T00:00:00Z', eventThrough: 2 };
    await store.create(plan);
    const pm = new PlanPmService({ store, planDirectory: () => dir, confirmExit: async () => true, executeAuxiliary: async () => { throw new Error('unexpected'); } });
    await assert.rejects(pm.ack(id, 'secret', 'late'), /Invalid or expired/);
    assert.equal(await pm.recover(id), true); const current = store.get(id)!;
    assert.equal(current.status, 'cancelled'); assert.equal(current.pm.turn, undefined); assert.equal(current.eventCursor, 0); assert.equal(current.pm.retryAt, undefined);
  } finally { fs.rmSync(dir, { recursive: true, force: true }); }
});

test('PM turns coalesce wakeups, rotate credentials and resume the captured session', async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'pm-service-'));
  try {
    const store = new PlanStore(path.join(dir, 'ledger')); await store.create(record());
    const calls: AuxiliaryRunOptions[] = []; let release!: () => void; let started!: () => void;
    const gate = new Promise<void>(r => { release = r; }); const ready = new Promise<void>(r => { started = r; });
    let service!: PlanPmService;
    service = new PlanPmService({ store, planDirectory: () => path.join(dir, 'private'), confirmExit: async () => true,
      executeAuxiliary: async o => { calls.push(o); await o.onChildPid(123, undefined, 'birth'); o.onNativeSessionId!('session-123'); const token = o.prompt.match(/turnToken: (\w+)/)![1]; await service.ack(id, token, 'done'); if (calls.length === 1) { started(); await gate; } return success(o); } });
    const first = service.wake(id, { kind: 'event', prompt: 'one', eventThrough: 1 }); await ready;
    const token = store.get(id)!.pm.turn!.token;
    const second = service.wake(id, { kind: 'event', prompt: 'two', eventThrough: 2 });
    const duplicate = service.wake(id, { kind: 'event', prompt: 'two', eventThrough: 2 });
    release(); await Promise.all([first, second, duplicate]);
    assert.equal(calls.length, 2); assert.equal(calls[1].isRework, true); assert.equal(calls[1].receiverSessionId, 'session-123');
    assert.equal(store.get(id)!.eventCursor, 2); assert.equal(store.get(id)!.pm.turn, undefined);
    await assert.rejects(service.ack(id, token, 'late'), /Invalid or expired/);
  } finally { fs.rmSync(dir, { recursive: true, force: true }); }
});

test('PM serializes queued chats in order before the coalesced event', async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'pm-chat-'));
  try {
    const store = new PlanStore(path.join(dir, 'ledger')); await store.create(record());
    let release!: () => void; let started!: () => void; const ready = new Promise<void>(r => { started = r; }); const gate = new Promise<void>(r => { release = r; });
    const calls: string[] = []; let inflight = 0; let maximum = 0; let service!: PlanPmService;
    service = new PlanPmService({ store, planDirectory: () => path.join(dir, 'plan'), confirmExit: async () => true,
      executeAuxiliary: async o => { inflight++; maximum = Math.max(maximum, inflight); const label = o.prompt.split('\n')[0]; calls.push(label); await o.onChildPid(123, undefined, 'birth'); o.onNativeSessionId!('session-123');
        if (label.startsWith('event')) await service.ack(id, o.prompt.match(/turnToken: (\w+)/)![1], 'ok');
        if (label === 'event one') { started(); await gate; } inflight--; return success(o); } });
    const first = service.wake(id, { kind: 'event', prompt: 'event one', eventThrough: 1 }); await ready;
    const chatOne = service.wake(id, { kind: 'chat', prompt: 'chat one', eventThrough: 0 });
    const event = service.wake(id, { kind: 'event', prompt: 'event two', eventThrough: 2 });
    const chatTwo = service.wake(id, { kind: 'chat', prompt: 'chat two', eventThrough: 0 });
    let chatDone = false; void chatOne.then(() => { chatDone = true; }); await Promise.resolve(); assert.equal(chatDone, false);
    release(); await Promise.all([first, chatOne, chatTwo, event]);
    assert.deepEqual(calls, ['event one', 'chat one', 'chat two', 'event two']); assert.equal(maximum, 1); assert.equal(store.get(id)!.eventCursor, 2);
  } finally { fs.rmSync(dir, { recursive: true, force: true }); }
});

test('queued chat is rejected rather than silently lost when a turn enters backoff', async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'pm-chat-backoff-'));
  try {
    const store = new PlanStore(path.join(dir, 'ledger')); const plan = record(); plan.pm.sessionId = 'session-123'; plan.pm.sessionCaptured = true; await store.create(plan);
    let release!: () => void; let started!: () => void; const gate = new Promise<void>(r => { release = r; }); const ready = new Promise<void>(r => { started = r; });
    const service = new PlanPmService({ store, planDirectory: () => path.join(dir, 'plan'), confirmExit: async () => true,
      executeAuxiliary: async o => { await o.onChildPid(123, undefined, 'birth'); started(); await gate; return success(o); } });
    const first = service.wake(id, { kind: 'event', prompt: 'event', eventThrough: 1 }); await ready;
    const chat = service.wake(id, { kind: 'chat', prompt: 'keep me', eventThrough: 1 });
    const rejected = assert.rejects(chat, /backoff/); release(); await first; await rejected;
    assert.equal(store.get(id)!.eventCursor, 0);
  } finally { fs.rmSync(dir, { recursive: true, force: true }); }
});

test('failed chat execution rejects its own caller', async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'pm-chat-failure-'));
  try {
    const store = new PlanStore(path.join(dir, 'ledger')); const plan = record(); plan.pm.sessionId = 'session-123'; plan.pm.sessionCaptured = true; await store.create(plan);
    const service = new PlanPmService({ store, planDirectory: () => path.join(dir, 'plan'), confirmExit: async () => true,
      executeAuxiliary: async o => { await o.onChildPid(123, undefined, 'birth'); const result = success(o); result.result.assessment!.success = false; return result; } });
    await assert.rejects(service.wake(id, { kind: 'chat', prompt: 'question', eventThrough: 0 }), /chat turn failed/);
    assert.equal(store.get(id)!.pm.lastTurn!.result, 'failed');
  } finally { fs.rmSync(dir, { recursive: true, force: true }); }
});

test('restart revokes token, waits for exit proof and keeps the session for retry', async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'pm-recover-')); let now = 1000000;
  try {
    const store = new PlanStore(path.join(dir, 'ledger')); const p = record();
    p.pm.sessionId = 'session-123'; p.pm.sessionCaptured = true; p.pm.nextTurn = 1;
    p.pm.turn = { id: 'old', n: 1, kind: 'event', token: 'old-token', tokenValid: true, startedAt: new Date(now).toISOString(), expiresAt: new Date(now + 10000).toISOString(), eventThrough: 1, pid: 44, birthId: 'birth' };
    await store.create(p); let exited = false; const calls: AuxiliaryRunOptions[] = [];
    let service!: PlanPmService;
    service = new PlanPmService({ store, now: () => now, planDirectory: () => path.join(dir, 'plan'), confirmExit: async () => exited,
      executeAuxiliary: async o => { calls.push(o); await o.onChildPid(45, undefined, 'new'); const token = o.prompt.match(/turnToken: (\w+)/)![1]; await service.ack(id, token, 'ok'); return success(o); } });
    assert.equal(await service.recover(id), false); await assert.rejects(service.ack(id, 'old-token', 'late'), /Invalid or expired/);
    await assert.rejects(service.wake(id, { kind: 'event', prompt: '', eventThrough: 1 }), /not been settled/);
    exited = true; assert.equal(await service.recover(id), true); assert.equal(store.get(id)!.eventCursor, 0);
    await service.wake(id, { kind: 'event', prompt: '', eventThrough: 1 }); assert.equal(calls.length, 0);
    now += 30001; await service.wake(id, { kind: 'event', prompt: '', eventThrough: 1 });
    assert.equal(calls[0].isRework, true); assert.equal(calls[0].receiverSessionId, 'session-123'); assert.equal(store.get(id)!.eventCursor, 1);
  } finally { fs.rmSync(dir, { recursive: true, force: true }); }
});

test('unacknowledged events do not advance and repeated failures enter needs_attention', async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'pm-backoff-')); let now = 1000000;
  try {
    const store = new PlanStore(path.join(dir, 'ledger')); const plan = record();
    plan.pm.sessionId = 'session-123'; plan.pm.sessionCaptured = true; await store.create(plan);
    const service = new PlanPmService({ store, now: () => now, failureThreshold: 2, planDirectory: () => path.join(dir, 'plan'), confirmExit: async () => true,
      executeAuxiliary: async o => { await o.onChildPid(123, undefined, 'birth'); return success(o); } });
    await service.wake(id, { kind: 'event', prompt: '', eventThrough: 1 });
    assert.equal(store.get(id)!.pm.lastTurn!.result, 'no_action'); assert.equal(store.get(id)!.eventCursor, 0);
    now += 30001; await service.wake(id, { kind: 'event', prompt: '', eventThrough: 1 });
    assert.equal(store.get(id)!.status, 'needs_attention'); assert.equal(store.get(id)!.eventCursor, 0);
  } finally { fs.rmSync(dir, { recursive: true, force: true }); }
});

test('due retries rebuild durable event input and stop at the failure threshold', async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'pm-due-')); let now = 1000000; let calls = 0;
  try {
    const store = new PlanStore(path.join(dir, 'ledger')); const plan = record(); plan.pm.sessionId = 'session-123'; plan.pm.sessionCaptured = true; await store.create(plan);
    const deps = { store, now: () => now, failureThreshold: 2, planDirectory: () => path.join(dir, 'plan'), confirmExit: async () => true,
      executeAuxiliary: async (o: AuxiliaryRunOptions) => { calls++; await o.onChildPid(123, undefined, 'birth'); return success(o); } };
    const service = new PlanPmService(deps); await service.wake(id, { kind: 'event', prompt: '', eventThrough: 1 });
    const restarted = new PlanPmService(deps); assert.equal(restarted.nextRetryAt(), now + 30000);
    await Promise.all([restarted.wake(id, { kind: 'event', prompt: 'duplicate', eventThrough: 1 }), restarted.wake(id, { kind: 'event', prompt: 'new event', eventThrough: 2 })]);
    await restarted.runDueRetries(async () => ({ kind: 'event', prompt: '', eventThrough: 2 })); assert.equal(calls, 1);
    now += 30001; await restarted.runDueRetries(async p => ({ kind: 'event', prompt: `cursor ${p.eventCursor}`, eventThrough: p.nextEventSeq - 1 }));
    assert.equal(calls, 2); assert.equal(store.get(id)!.eventCursor, 0); assert.equal(store.get(id)!.status, 'needs_attention');
    await restarted.runDueRetries(async () => { throw new Error('must not wake'); }); assert.equal(calls, 2);
  } finally { fs.rmSync(dir, { recursive: true, force: true }); }
});

test('directory failure is settled and placed in retry backoff', async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'pm-prepare-'));
  try {
    const store = new PlanStore(path.join(dir, 'ledger')); await store.create(record());
    const service = new PlanPmService({ store, planDirectory: () => 'relative', executeAuxiliary: async () => { throw new Error('must not launch'); } });
    await service.wake(id, { kind: 'event', prompt: '', eventThrough: 1 });
    assert.equal(store.get(id)!.pm.turn, undefined); assert.ok(store.get(id)!.pm.retryAt);
    assert.equal(await new PlanPmService({ store, planDirectory: () => dir, executeAuxiliary: async () => { throw new Error('unused'); } }).recover(id), true);
  } finally { fs.rmSync(dir, { recursive: true, force: true }); }
});

test('Windows scope proves prelaunch log failure without leaving an orphan turn', { skip: process.platform !== 'win32' }, async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'pm-not-started-'));
  try {
    const store = new PlanStore(path.join(dir, 'ledger')); await store.create(record());
    fs.mkdirSync(path.join(dir, 'plan', 'pm'), { recursive: true }); fs.writeFileSync(path.join(dir, 'plan', 'pm', 'turn_1.log'), 'occupied');
    const runner = new AutonomousRunner(new AgentDetector({ codex: process.execPath }));
    const service = new PlanPmService({ store, planDirectory: () => path.join(dir, 'plan'), executeAuxiliary: o => runner.executeAuxiliary(o) });
    await service.wake(id, { kind: 'event', prompt: '', eventThrough: 1 });
    assert.equal(store.get(id)!.pm.turn, undefined); assert.ok(store.get(id)!.pm.retryAt);
  } finally { fs.rmSync(dir, { recursive: true, force: true }); }
});

test('unknown launch outcome remains isolated without a no-start receipt', { skip: process.platform !== 'win32' }, async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'pm-unknown-'));
  try {
    const store = new PlanStore(path.join(dir, 'ledger')); await store.create(record());
    const deps = { store, planDirectory: () => path.join(dir, 'plan'), executeAuxiliary: async () => { throw new Error('launch outcome unknown'); } };
    await assert.rejects(new PlanPmService(deps).wake(id, { kind: 'event', prompt: '', eventThrough: 1 }), /exit is not confirmed/);
    const turn = store.get(id)!.pm.turn!; assert.ok(turn.scope); assert.equal(turn.tokenValid, false);
    assert.equal(await new PlanPmService(deps).recover(id), false);
    await assert.rejects(new PlanPmService(deps).wake(id, { kind: 'event', prompt: '', eventThrough: 1 }), /not been settled/);
  } finally { fs.rmSync(dir, { recursive: true, force: true }); }
});

test('Windows PM scope survives root exit and blocks a restarted host until descendants exit', { skip: process.platform !== 'win32', timeout: 60000 }, async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'pm-tree-')); let now = 1000000;
  const waitFor = async (f: () => boolean) => { const deadline = Date.now() + 25000; while (!f()) { if (Date.now() > deadline) throw new Error('timed out waiting for controlled process'); await new Promise(r => setTimeout(r, 30)); } };
  const release = path.join(dir, 'release');
  try {
    const store = new PlanStore(path.join(dir, 'ledger')); await store.create(record());
    const runner = new AutonomousRunner(new AgentDetector({ codex: process.execPath }));
    const rootDone = path.join(dir, 'root-done'); const descendantReady = path.join(dir, 'child-ready'); const childError = path.join(dir, 'child-error');
    const childCode = `const fs=require('fs');fs.writeFileSync(${JSON.stringify(descendantReady + '.tmp')},String(process.pid));fs.renameSync(${JSON.stringify(descendantReady + '.tmp')},${JSON.stringify(descendantReady)});setInterval(()=>{if(fs.existsSync(${JSON.stringify(release)})){fs.appendFileSync(${JSON.stringify(childError)},'released');process.exit(0)}},25);setTimeout(()=>{fs.appendFileSync(${JSON.stringify(childError)},'timeout');process.exit(0)},50000)`;
    const rootCode = `const fs=require('fs');const cp=require('child_process');cp.spawn(process.execPath,['-e',${JSON.stringify(childCode)}],{detached:true,stdio:['ignore','ignore',fs.openSync(${JSON.stringify(childError)},'w')]}).unref();console.log(JSON.stringify({type:'thread.started',thread_id:'session-123'}));console.log(JSON.stringify({type:'item.completed',item:{type:'agent_message',text:'done'}}));setTimeout(()=>{fs.writeFileSync(${JSON.stringify(rootDone)},'1');process.exit(0)},200)`;
    let launches = 0; const resumed: Array<{ isRework: boolean; id: string }> = []; let releaseFirst!: () => void;
    const firstGate = new Promise<void>(r => { releaseFirst = r; });
    const deps = { store, now: () => now, planDirectory: () => path.join(dir, 'plan'), executeAuxiliary: async (o: AuxiliaryRunOptions) => {
      launches++; const call = launches; resumed.push({ isRework: o.isRework, id: o.receiverSessionId });
      const result = await runner.executeAuxiliary({ ...o, customCommand: { command: process.execPath, args: ['-e', rootCode] } });
      if (call === 1) await firstGate; return result;
    } };
    const first = new PlanPmService(deps); const running = first.wake(id, { kind: 'event', prompt: '', eventThrough: 1 });
    await waitFor(() => fs.existsSync(rootDone) && fs.existsSync(descendantReady) && !!store.get(id)?.pm.sessionCaptured);
    const descendantPid = Number(fs.readFileSync(descendantReady, 'utf8'));
    assert.ok(Number.isSafeInteger(descendantPid) && descendantPid > 0);
    try { process.kill(descendantPid, 0); } catch (e) {
      const turn = store.get(id)?.pm.turn; const scope = turn?.scope;
      throw new Error(`descendant ${descendantPid} exited; scope=${JSON.stringify(scope)} evidence=${scope?.backend === 'windows-job' ? JSON.stringify(inspectWindowsProcessScopeEvidence(scope)) : 'missing'} childError=${fs.readFileSync(childError, 'utf8')} log=${fs.readFileSync(path.join(dir, 'plan', 'pm', 'turn_1.log'), 'utf8')}: ${String(e)}`);
    }
    await new Promise(resolve => setTimeout(resolve, 11000));
    process.kill(descendantPid, 0);
    const second = new PlanPmService(deps); assert.equal(await second.recover(id), false);
    assert.equal(store.get(id)!.pm.turn!.tokenValid, false);
    const originalScope = store.get(id)!.pm.turn!.scope!;
    const current = store.get(id)!; await store.update(id, current.revision, p => { p.pm.turn!.scope!.runId = 'wrong-turn'; });
    assert.equal(await second.recover(id), false);
    const corrupted = store.get(id)!; await store.update(id, corrupted.revision, p => { p.pm.turn!.scope = originalScope; });
    await assert.rejects(second.wake(id, { kind: 'event', prompt: '', eventThrough: 1 }), /not been settled/);
    fs.writeFileSync(release, '1');
    await waitFor(() => { const scope = store.get(id)?.pm.turn?.scope; return !!scope && scope.backend === 'windows-job' && inspectWindowsProcessScopeEvidence(scope).state === 'exited'; });
    assert.equal(await second.recover(id), true); releaseFirst(); await running;
    assert.equal(store.get(id)!.pm.sessionId, 'session-123');
    now += 30001;
    await second.runDueRetries(async () => ({ kind: 'event', prompt: '', eventThrough: 1 }));
    assert.equal(launches, 2); assert.deepEqual(resumed[1], { isRework: true, id: 'session-123' }); assert.equal(store.get(id)!.pm.sessionId, 'session-123');
  } finally { fs.writeFileSync(release, '1'); await new Promise(r => setTimeout(r, 200)); fs.rmSync(dir, { recursive: true, force: true }); }
});

test('Windows PM scope survives independent host termination and resumes its session', { skip: process.platform !== 'win32', timeout: 60000 }, async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'pm-host-restart-'));
  const ready = path.join(dir, 'ready'); const ledger = path.join(dir, 'ledger'); const planDir = path.join(dir, 'plan');
  const store = new PlanStore(ledger); await store.create(record());
  const runnerModule = require.resolve('../bridge/autonomous-runner'); const detectorModule = require.resolve('../bridge/agent-detector'); const planModule = require.resolve('../bridge/planning');
  const descendant = `const fs=require('fs');fs.writeFileSync(${JSON.stringify(ready + '.tmp')},String(process.pid));fs.renameSync(${JSON.stringify(ready + '.tmp')},${JSON.stringify(ready)});setInterval(()=>{},1000)`;
  const business = `require('child_process').spawn(process.execPath,['-e',${JSON.stringify(descendant)}],{detached:true,stdio:'ignore'}).unref();console.log(JSON.stringify({type:'thread.started',thread_id:'session-123'}));setInterval(()=>{},1000)`;
  const script = `const {PlanStore,PlanPmService}=require(${JSON.stringify(planModule)});const {AutonomousRunner}=require(${JSON.stringify(runnerModule)});const {AgentDetector}=require(${JSON.stringify(detectorModule)});const r=new AutonomousRunner(new AgentDetector({codex:process.execPath}));const s=new PlanPmService({store:new PlanStore(${JSON.stringify(ledger)}),planDirectory:()=>${JSON.stringify(planDir)},executeAuxiliary:o=>r.executeAuxiliary({...o,customCommand:{command:process.execPath,args:['-e',${JSON.stringify(business)}]}})});s.wake(${JSON.stringify(id)},{kind:'event',prompt:'',eventThrough:1}).catch(e=>{console.error(e);process.exit(2)});`;
  const host = spawn(process.execPath, ['-e', script], { stdio: ['ignore', 'ignore', 'pipe'], windowsHide: true });
  const waitFor = async (fn: () => boolean) => { const end = Date.now() + 25000; while (!fn()) { if (Date.now() > end) throw new Error('timed out waiting for host'); await new Promise(r => setTimeout(r, 40)); } };
  try {
    await waitFor(() => fs.existsSync(ready) && !!store.get(id)?.pm.sessionCaptured);
    const turn = store.get(id)!.pm.turn!; assert.equal(turn.scope!.backend, 'windows-job'); process.kill(Number(fs.readFileSync(ready, 'utf8')), 0);
    const early = new PlanPmService({ store, planDirectory: () => planDir, executeAuxiliary: async () => { throw new Error('unexpected'); } });
    assert.equal(await early.recover(id), false); process.kill(Number(fs.readFileSync(ready, 'utf8')), 0);
    const hostExited = new Promise<void>(r => host.once('exit', () => r())); host.kill(); await hostExited;
    await waitFor(() => inspectWindowsProcessScopeEvidence(turn.scope as import('../bridge/process-scope').ProcessScopeRef).state === 'exited');
    const calls: Array<{ rework: boolean; id: string }> = []; const runner = new AutonomousRunner(new AgentDetector({ codex: process.execPath })); let now = Date.now();
    const service = new PlanPmService({ store, now: () => now, planDirectory: () => planDir, executeAuxiliary: o => { calls.push({ rework: o.isRework, id: o.receiverSessionId }); return runner.executeAuxiliary({ ...o, customCommand: { command: process.execPath, args: ['-e', `console.log(JSON.stringify({type:'item.completed',item:{type:'agent_message',text:'done'}}))`] } }); } });
    assert.equal(await service.recover(id), true); now += 30001;
    await service.runDueRetries(async () => ({ kind: 'event', prompt: '', eventThrough: 1 }));
    assert.deepEqual(calls, [{ rework: true, id: 'session-123' }]);
  } finally { if (host.exitCode === null) host.kill(); fs.rmSync(dir, { recursive: true, force: true }); }
});

test('POSIX PM group blocks resume until the group exits and preserves the session', { skip: process.platform === 'win32', timeout: 60000 }, async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'pm-posix-')); const ready = path.join(dir, 'ready'); const release = path.join(dir, 'release'); let now = 1000000;
  const waitFor = async (fn: () => boolean) => { const end = Date.now() + 20000; while (!fn()) { if (Date.now() > end) throw new Error('timed out'); await new Promise(r => setTimeout(r, 25)); } };
  try {
    const store = new PlanStore(path.join(dir, 'ledger')); await store.create(record()); const runner = new AutonomousRunner(new AgentDetector({ codex: process.execPath }));
    const childCode = `const fs=require('fs');fs.writeFileSync(${JSON.stringify(ready + '.tmp')},String(process.pid));fs.renameSync(${JSON.stringify(ready + '.tmp')},${JSON.stringify(ready)});setInterval(()=>{if(fs.existsSync(${JSON.stringify(release)}))process.exit()},30)`;
    const rootCode = `require('child_process').spawn(process.execPath,['-e',${JSON.stringify(childCode)}],{stdio:'ignore'});console.log(JSON.stringify({type:'thread.started',thread_id:'session-123'}));console.log(JSON.stringify({type:'item.completed',item:{type:'agent_message',text:'done'}}));setTimeout(()=>process.exit(),200)`;
    let calls = 0; const resumes: Array<{ rework: boolean; session: string }> = [];
    const deps = { store, now: () => now, planDirectory: () => path.join(dir, 'plan'), executeAuxiliary: (o: AuxiliaryRunOptions) => { calls++; resumes.push({ rework: o.isRework, session: o.receiverSessionId }); return runner.executeAuxiliary({ ...o, customCommand: { command: process.execPath, args: ['-e', rootCode] } }); } };
    const running = new PlanPmService(deps).wake(id, { kind: 'event', prompt: '', eventThrough: 1 });
    await waitFor(() => fs.existsSync(ready) && !!store.get(id)?.pm.sessionCaptured); process.kill(Number(fs.readFileSync(ready, 'utf8')), 0);
    const turn = store.get(id)!.pm.turn!; assert.equal(turn.scope?.backend, 'posix-process-group'); assert.equal(turn.processGroupId, turn.pid);
    const restarted = new PlanPmService(deps); assert.equal(await restarted.recover(id), false); process.kill(-turn.processGroupId!, 0);
    fs.writeFileSync(release, '1'); await running;
    const final = store.get(id)!; if (final.pm.turn) assert.equal(await restarted.recover(id), true);
    now += 30001; await restarted.runDueRetries(async () => ({ kind: 'event', prompt: '', eventThrough: 1 }));
    assert.equal(calls, 2); assert.deepEqual(resumes[1], { rework: true, session: 'session-123' });
  } finally { fs.writeFileSync(release, '1'); await new Promise(r => setTimeout(r, 300)); fs.rmSync(dir, { recursive: true, force: true }); }
});

test('actual POSIX launcher records owner-exit no-start proof before and after PID persistence', { timeout: 60000 }, async () => {
  const waitFor = async (fn: () => boolean) => { const end = Date.now() + 15000; while (!fn()) { if (Date.now() > end) throw new Error('timed out'); await new Promise(r => setTimeout(r, 25)); } };
  for (const persistPid of [false, true]) {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'pm-posix-gate-'));
    const owner = spawn(process.execPath, ['-e', 'setInterval(()=>{},1000)'], { stdio: 'ignore', windowsHide: true });
    let launcher: ReturnType<typeof spawn> | undefined;
    try {
      const ownerBirthId = getProcessBirthId(owner.pid!); assert.ok(ownerBirthId);
      const store = new PlanStore(path.join(dir, 'ledger')); const plan = record();
      const scope = reservePosixPmScope(path.join(dir, 'pm'), id, 'turn-old', 1); scope.ownerPid = owner.pid!; scope.ownerBirthId = ownerBirthId;
      fs.mkdirSync(path.dirname(scope.prefix), { recursive: true });
      plan.pm.sessionId = 'session-123'; plan.pm.sessionCaptured = true;
      plan.pm.turn = { id: 'turn-old', n: 1, kind: 'event', token: 'token', tokenValid: true, startedAt: new Date().toISOString(), expiresAt: new Date(Date.now() + 60000).toISOString(), eventThrough: 1, scope, launchPhase: 'reserved' };
      await store.create(plan);
      const businessMarker = path.join(dir, 'business');
      launcher = spawnPosixPm(scope, process.execPath, ['-e', `require('fs').writeFileSync(${JSON.stringify(businessMarker)},'started')`], { cwd: dir, env: process.env, stdio: 'ignore' });
      const launcherExited = new Promise<number | null>((resolve, reject) => { launcher!.once('error', reject); launcher!.once('exit', resolve); });
      await waitFor(() => fs.existsSync(scope.prefix + '.bound'));
      const bound = JSON.parse(fs.readFileSync(scope.prefix + '.bound', 'utf8'));
      if (persistPid) { const current = store.get(id)!; await store.update(id, current.revision, p => { p.pm.turn!.pid = bound.pid; p.pm.turn!.birthId = bound.birthId; p.pm.turn!.processGroupId = bound.pid; }); }
      const service = new PlanPmService({ store, planDirectory: () => dir, executeAuxiliary: async () => { throw new Error('unexpected launch'); } });
      assert.equal(await service.recover(id), false);
      const ownerExited = new Promise<void>(resolve => owner.once('exit', () => resolve())); owner.kill(); await ownerExited;
      assert.equal(await launcherExited, 125); assert.ok(!fs.existsSync(businessMarker));
      const receiptPath = scope.prefix + '.not-started'; assert.ok(fs.existsSync(receiptPath));
      const receipt = fs.readFileSync(receiptPath, 'utf8'); const bad = JSON.parse(receipt); bad.binding.scope.runId = 'wrong-turn'; fs.writeFileSync(receiptPath, JSON.stringify(bad));
      assert.equal(await service.recover(id), false); fs.writeFileSync(receiptPath, receipt);
      assert.equal(await service.recover(id), true); assert.equal(store.get(id)!.pm.sessionId, 'session-123'); assert.ok(store.get(id)!.pm.retryAt);
    } finally { if (owner.exitCode === null) owner.kill(); if (launcher && launcher.exitCode === null) launcher.kill(); fs.rmSync(dir, { recursive: true, force: true }); }
  }
});

test('POSIX proof refuses a live group, a mismatched binding and a changed gate', { timeout: 30000 }, async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'pm-posix-proof-'));
  try {
    const scope = reservePosixPmScope(dir, id, 'turn-proof', 1);
    const binding = { scope, pid: 123456, birthId: 'birth', processGroupId: 123456 };
    fs.writeFileSync(scope.prefix + '.bound', JSON.stringify(binding));
    fs.writeFileSync(scope.prefix + '.gate', 'stop');
    fs.writeFileSync(scope.prefix + '.not-started', JSON.stringify({ kind: 'owner-exited-before-allow', binding }));
    const modulePath = require.resolve('../bridge/planning/posix-pm-scope'); const platformPath = require.resolve('../bridge/platform');
    const code = `const fs=require('fs');const p=require(${JSON.stringify(platformPath)});const {posixPmExited}=require(${JSON.stringify(modulePath)});const s=${JSON.stringify(scope)};Object.defineProperty(process,'platform',{value:'linux'});p.setProcessProbeProvider(()=> 'exited');let active=true;process.kill=()=>{if(active)return true;const e=new Error('gone');e.code='ESRCH';throw e};const r=[];r.push(posixPmExited(s));active=false;r.push(posixPmExited(s));p.setProcessProbeProvider((pid,birth)=>birth?'exited':'alive');r.push(posixPmExited(s));p.setProcessProbeProvider(()=> 'exited');fs.writeFileSync(s.prefix+'.gate','allow');r.push(posixPmExited(s));fs.unlinkSync(s.prefix+'.not-started');active=true;r.push(posixPmExited(s,123456,'birth'));active=false;r.push(posixPmExited(s,123456,'birth'));r.push(posixPmExited(s,123456,'wrong'));process.stdout.write(JSON.stringify(r));`;
    const child = spawn(process.execPath, ['-e', code], { stdio: ['ignore', 'pipe', 'pipe'], windowsHide: true });
    let stdout = ''; let stderr = ''; child.stdout!.on('data', d => { stdout += d; }); child.stderr!.on('data', d => { stderr += d; });
    const codeResult = await new Promise<number | null>((resolve, reject) => { child.once('error', reject); child.once('close', resolve); });
    assert.equal(codeResult, 0, stderr); assert.deepEqual(JSON.parse(stdout), [false, true, false, false, false, true, false]);
  } finally { fs.rmSync(dir, { recursive: true, force: true }); }
});

test('dead owner with an uncreated reservation is sealed; a delayed launcher cannot run', { timeout: 60000 }, async () => {
  const waitFor = async (fn: () => boolean) => { const end = Date.now() + 15000; while (!fn()) { if (Date.now() > end) throw new Error('timed out'); await new Promise(r => setTimeout(r, 25)); } };
  for (const backend of process.platform === 'win32' ? ['posix', 'windows'] : ['posix']) {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'pm-reserved-')); const ledger = path.join(dir, 'ledger'); const pmDir = path.join(dir, 'pm');
    const store = new PlanStore(ledger); const plan = record(); const ready = path.join(dir, 'ready');
    const planModule = require.resolve('../bridge/planning'); const scopeModule = require.resolve('../bridge/planning/posix-pm-scope');
    const processModule = require.resolve('../bridge/process-scope'); const platformModule = require.resolve('../bridge/platform');
    const script = `const fs=require('fs');const {PlanStore}=require(${JSON.stringify(planModule)});const {reservePosixPmScope}=require(${JSON.stringify(scopeModule)});const {windowsJobProcessScope}=require(${JSON.stringify(processModule)});const {getProcessBirthId}=require(${JSON.stringify(platformModule)});const p=${JSON.stringify(plan)};const d=${JSON.stringify(pmDir)};fs.mkdirSync(d,{recursive:true});let s=${JSON.stringify(backend)}==='posix'?reservePosixPmScope(d,p.planId,'reserved-turn',1):windowsJobProcessScope.reserve(d,{threadId:p.planId,runId:'reserved-turn',operationId:'reserved-turn',generation:1,launchId:'launch-id'});if(s.backend==='windows-job'){s.purpose='plan_pm';s.ownerPid=process.pid;s.ownerBirthId=getProcessBirthId(process.pid);s.launchFence='pm-create-v1'}p.pm.sessionId='session-123';p.pm.sessionCaptured=true;p.pm.turn={id:'reserved-turn',n:1,kind:'event',token:'token',tokenValid:true,startedAt:new Date().toISOString(),expiresAt:new Date(Date.now()+60000).toISOString(),eventThrough:1,scope:s,launchPhase:'reserved'};new PlanStore(${JSON.stringify(ledger)}).create(p).then(()=>{fs.writeFileSync(${JSON.stringify(ready)},'1');setInterval(()=>{},1000)},e=>{console.error(e);process.exit(2)});`;
    const owner = spawn(process.execPath, ['-e', script], { stdio: ['ignore', 'ignore', 'pipe'], windowsHide: true });
    try {
      await waitFor(() => fs.existsSync(ready) && !!store.get(id)?.pm.turn); const turn = store.get(id)!.pm.turn!; const scope = turn.scope!;
      const service = new PlanPmService({ store, planDirectory: () => pmDir, executeAuxiliary: async () => { throw new Error('unexpected'); } });
      assert.equal(await service.recover(id), false); assert.ok(!fs.existsSync(scope.prefix + '.gate'));
      const exited = new Promise<void>(r => owner.once('exit', () => r())); owner.kill(); await exited;
      assert.equal(await service.recover(id), true); assert.equal(store.get(id)!.pm.turn, undefined); assert.ok(store.get(id)!.pm.retryAt);
      assert.equal(fs.readFileSync(scope.prefix + '.gate', 'utf8'), 'stop');
      const business = path.join(dir, 'business'); let delayed: ReturnType<typeof spawn>;
      if (scope.backend === 'posix-process-group') {
        assert.throws(() => spawnPosixPm(scope, process.execPath, [], { cwd: dir, env: process.env, stdio: 'ignore' }), /gate/);
        const payload = Buffer.from(JSON.stringify({ command: process.execPath, args: ['-e', `require('fs').writeFileSync(${JSON.stringify(business)},'bad')`], shell: false, scope })).toString('base64');
        delayed = spawn(process.execPath, [require.resolve('../bridge/planning/posix-pm-launcher'), payload], { cwd: dir, stdio: 'ignore', detached: true, windowsHide: true });
      } else {
        delayed = windowsJobProcessScope.spawnBlocked(scope, process.execPath, ['-e', `require('fs').writeFileSync(${JSON.stringify(business)},'bad')`], { cwd: dir, stdio: 'ignore', windowsHide: true }, pmDir, getProcessBirthId(process.pid)!);
        assert.throws(() => windowsJobProcessScope.allowStart(delayed), /closed|gate/);
      }
      await new Promise<void>((resolve, reject) => { delayed.once('error', reject); delayed.once('exit', () => resolve()); });
      assert.equal(fs.existsSync(business), false);
    } finally { if (owner.exitCode === null) owner.kill(); fs.rmSync(dir, { recursive: true, force: true }); }
  }
});

test('dead owner with a creation claim but no launcher evidence stays isolated', { timeout: 30000 }, async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'pm-claimed-')); const owner = spawn(process.execPath, ['-e', 'setInterval(()=>{},1000)'], { stdio: 'ignore', windowsHide: true });
  try {
    const birth = getProcessBirthId(owner.pid!); assert.ok(birth); const scope = reservePosixPmScope(dir, id, 'unknown-turn', 1);
    scope.ownerPid = owner.pid!; scope.ownerBirthId = birth; fs.writeFileSync(scope.prefix + '.create', JSON.stringify(scope));
    const plan = record(); plan.pm.turn = { id: 'unknown-turn', n: 1, kind: 'event', token: 'token', tokenValid: true, startedAt: new Date().toISOString(), expiresAt: new Date(Date.now() + 60000).toISOString(), eventThrough: 1, scope, launchPhase: 'reserved' };
    const store = new PlanStore(path.join(dir, 'ledger')); await store.create(plan);
    const exited = new Promise<void>(r => owner.once('exit', () => r())); owner.kill(); await exited;
    const service = new PlanPmService({ store, planDirectory: () => dir, executeAuxiliary: async () => { throw new Error('unexpected'); } });
    assert.equal(await service.recover(id), false); assert.ok(store.get(id)!.pm.turn); assert.equal(fs.existsSync(scope.prefix + '.gate'), false);
  } finally { if (owner.exitCode === null) owner.kill(); fs.rmSync(dir, { recursive: true, force: true }); }
});

test('protected PM chat persists accepted answer and turn-bound receipts, then resets only its session', async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'pm-chat-panel-'));
  try {
    const store = new PlanStore(path.join(dir, 'ledger')); const plan = record();
    plan.nodes = [{ id: 'one', title: 'one', prompt: 'work', dependsOn: [], agent: 'codex', reviewer: 'claude_code', origin: 'file', state: 'ready', attempts: [], retriesUsed: 0 }];
    await store.create(plan); let service!: PlanPmService; let release!: () => void; let started!: () => void; let token = ''; const sessions: string[] = []; const reworks: boolean[] = [];
    const gate = new Promise<void>(resolve => { release = resolve; }); const ready = new Promise<void>(resolve => { started = resolve; }); let runs = 0;
    service = new PlanPmService({ store, planDirectory: () => path.join(dir, 'private'), confirmExit: async () => true,
      executeAuxiliary: async o => {
        sessions.push(o.receiverSessionId); reworks.push(o.isRework); runs++; await o.onChildPid(123, undefined, 'birth'); o.onNativeSessionId!(o.receiverSessionId);
        token = o.prompt.match(/turnToken: (\w+)/)![1];
        if (runs === 1) {
          await service.withCurrentTurnIntent(id, token, p => { (p.dispatchIntents ??= []).push({ intentId: 'receipt-1', nodeId: 'one', by: 'pm', acceptedAt: 'now', state: 'accepted' }); return 'receipt-1'; });
          await assert.rejects(service.withCurrentTurnIntent(id, token, () => 'receipt-1'), /New durable PM intent receipt required/);
          started(); await gate;
        }
        return { ...success(o), result: { ...success(o).result, exitCode: 0, assessment: { success: true, stream: { hasActualOutput: true } } as any, extractedOutput: `actual answer ${token}` } };
      } });
    const chat = service.chat(id, 'hello'); await ready;
    await assert.rejects(service.resetSession(id), /queue is active/);
    const during = store.get(id)!; assert.equal(during.pmMessages![0].state, 'running'); assert.ok(during.pmMessages![0].turnId);
    release(); const reply = await chat; assert.equal(reply.answer, 'actual answer [redacted]'); assert.deepEqual(reply.intentIds, ['receipt-1']);
    await assert.rejects(service.withCurrentTurnIntent(id, token, () => 'receipt-1'), /Invalid or expired/);
    const persisted = new PlanStore(path.join(dir, 'ledger')).get(id)!; assert.equal(persisted.pmMessages![0].answer, reply.answer); assert.deepEqual(persisted.pmMessages![0].intentIds, ['receipt-1']);
    const beforeNodes = JSON.stringify(persisted.nodes); const beforeIntents = JSON.stringify(persisted.dispatchIntents);
    await service.resetSession(id); const reset = store.get(id)!; assert.equal(reset.pm.sessionId, undefined); assert.equal(reset.pm.sessionCaptured, false); assert.equal(JSON.stringify(reset.nodes), beforeNodes); assert.equal(JSON.stringify(reset.dispatchIntents), beforeIntents);
    await service.chat(id, 'again'); assert.notEqual(sessions[0], sessions[1]); assert.deepEqual(reworks, [false, false]);
  } finally { fs.rmSync(dir, { recursive: true, force: true }); }
});

test('unconfirmed PM subtree blocks reset and cannot publish a chat answer', async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'pm-chat-unconfirmed-'));
  try {
    const store = new PlanStore(path.join(dir, 'ledger')); await store.create(record());
    const service = new PlanPmService({ store, planDirectory: () => path.join(dir, 'private'), confirmExit: async () => false,
      executeAuxiliary: async o => { await o.onChildPid(123, undefined, 'birth'); o.onNativeSessionId!('session-123'); return { ...success(o), result: { ...success(o).result, exitCode: 0, assessment: { success: true, stream: { hasActualOutput: true } } as any, extractedOutput: 'unconfirmed' } }; } });
    await assert.rejects(service.chat(id, 'hello'), /exit is not confirmed/);
    const current = store.get(id)!; assert.ok(current.pm.turn); assert.equal(current.pmMessages![0].state, 'running'); assert.equal(current.pmMessages![0].answer, undefined);
    await assert.rejects(service.resetSession(id), /exit is not confirmed/);
    assert.equal(store.get(id)!.pmMessages![0].answer, undefined);
  } finally { fs.rmSync(dir, { recursive: true, force: true }); }
});

test('PM chat queue retains the cross-host lock until all queued turns finish', async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'pm-chat-lock-'));
  try {
    const store = new PlanStore(path.join(dir, 'ledger')); await store.create(record());
    let releaseFirst!: () => void; let releaseSecond!: () => void; let firstStarted!: () => void; let secondStarted!: () => void;
    const firstGate = new Promise<void>(r => { releaseFirst = r; }); const secondGate = new Promise<void>(r => { releaseSecond = r; });
    const firstReady = new Promise<void>(r => { firstStarted = r; }); const secondReady = new Promise<void>(r => { secondStarted = r; }); let count = 0;
    const service = new PlanPmService({ store, planDirectory: () => path.join(dir, 'private'), confirmExit: async () => true,
      executeAuxiliary: async o => { count++; const turn = count; await o.onChildPid(123, undefined, 'birth'); o.onNativeSessionId!(o.receiverSessionId); if (turn === 1) { firstStarted(); await firstGate; } else { secondStarted(); await secondGate; } return { ...success(o), result: { ...success(o).result, exitCode: 0, assessment: { success: true, stream: { hasActualOutput: true } } as any, extractedOutput: `answer ${turn}` } }; } });
    const first = service.chat(id, 'first'); await firstReady; const second = service.chat(id, 'second');
    while (store.get(id)!.pmMessages!.length < 2) await new Promise(resolve => setTimeout(resolve, 5));
    let otherEntered = false; const other = new PlanStore(path.join(dir, 'ledger')).withPmLock(id, async () => { otherEntered = true; });
    releaseFirst(); await secondReady; assert.equal(otherEntered, false); await assert.rejects(service.resetSession(id), /queue is active/);
    releaseSecond(); const results = await Promise.all([first, second]); await other; assert.deepEqual(results.map(x => x.answer), ['answer 1', 'answer 2']); assert.equal(otherEntered, true);
  } finally { fs.rmSync(dir, { recursive: true, force: true }); }
});

test('PM chat refuses metadata-only or failed output and records failure', async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'pm-chat-empty-'));
  try {
    const store = new PlanStore(path.join(dir, 'ledger')); await store.create(record());
    const service = new PlanPmService({ store, planDirectory: () => path.join(dir, 'private'), confirmExit: async () => true,
      executeAuxiliary: async o => { o.onNativeSessionId!(o.receiverSessionId); return { ...success(o), result: { ...success(o).result, exitCode: 0, assessment: { success: true, stream: { hasActualOutput: false } } as any, extractedOutput: 'metadata' } }; } });
    await assert.rejects(service.chat(id, 'hello'), /chat turn failed/); const current = store.get(id)!;
    assert.equal(current.pmMessages![0].state, 'failed'); assert.equal(current.pmMessages![0].answer, undefined); assert.equal(current.pm.lastTurn!.result, 'failed');
  } finally { fs.rmSync(dir, { recursive: true, force: true }); }
});

test('isolated cross-process PM intent receipt binds only to the live authenticated turn', async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'pm-intent-ipc-'));
  try {
    const ledger = path.join(dir, 'ledger'); const store = new PlanStore(ledger); await store.create(record());
    let service!: PlanPmService; let token = '';
    const invoke = (credential: string): Promise<number | null> => new Promise((resolve, reject) => {
      const code = `const {PlanStore,PlanPmService}=require(process.env.PM_MODULE); const store=new PlanStore(process.env.PM_LEDGER); const pm=new PlanPmService({store,planDirectory:()=>process.env.PM_LEDGER,executeAuxiliary:async()=>{throw Error('unexpected')}}); pm.withCurrentTurnIntent(process.env.PM_PLAN,process.env.PM_TOKEN,p=>{(p.dispatchIntents??=[]).push({intentId:'external-receipt',nodeId:'n',by:'pm',acceptedAt:'now',state:'accepted'});return 'external-receipt'}).then(()=>process.exit(0),()=>process.exit(2));`;
      const child = spawn(process.execPath, ['-e', code], { env: { ...process.env, PM_MODULE: require.resolve('../bridge/planning'), PM_LEDGER: ledger, PM_PLAN: id, PM_TOKEN: credential }, stdio: 'ignore', windowsHide: true });
      child.once('error', reject); child.once('exit', resolve);
    });
    service = new PlanPmService({ store, planDirectory: () => path.join(dir, 'private'), confirmExit: async () => true,
      executeAuxiliary: async o => { o.onNativeSessionId!(o.receiverSessionId); token = o.prompt.match(/turnToken: (\w+)/)![1]; assert.equal(await invoke(token), 0); return { ...success(o), result: { ...success(o).result, exitCode: 0, assessment: { success: true, stream: { hasActualOutput: true } } as any, extractedOutput: 'answer' } }; } });
    const result = await service.chat(id, 'request'); assert.deepEqual(result.intentIds, ['external-receipt']);
    assert.equal(await invoke(token), 2); const durable = new PlanStore(ledger).get(id)!;
    assert.equal(durable.dispatchIntents!.length, 1); assert.deepEqual(durable.pmMessages![0].intentIds, ['external-receipt']);
  } finally { fs.rmSync(dir, { recursive: true, force: true }); }
});

test('PM event pump marks a crashed pre-turn chat interrupted without replaying it', async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'pm-chat-orphan-')); let child: ReturnType<typeof spawn> | undefined;
  try {
    const ledger = path.join(dir, 'ledger'); const store = new PlanStore(ledger); await store.create(record());
    await store.withPmLock(id, async () => {
      const code = `const {PlanStore,PlanPmService}=require(process.env.PM_MODULE);const s=new PlanStore(process.env.PM_LEDGER);const p=new PlanPmService({store:s,planDirectory:()=>process.env.PM_LEDGER,executeAuxiliary:async()=>{throw Error('unexpected launch')}});p.chat(process.env.PM_PLAN,'preserve this message').then(()=>process.exit(3),()=>process.exit(4));`;
      child = spawn(process.execPath, ['-e', code], { env: { ...process.env, PM_MODULE: require.resolve('../bridge/planning'), PM_LEDGER: ledger, PM_PLAN: id }, stdio: 'ignore', windowsHide: true });
      const deadline = Date.now() + 12000;
      while (!store.get(id)?.pmMessages?.length && Date.now() < deadline && child.exitCode === null) await new Promise(resolve => setTimeout(resolve, 20));
      const message = store.get(id)?.pmMessages?.[0]; assert.ok(message); assert.equal(message.state, 'queued'); assert.equal(message.owner?.pid, child.pid); assert.ok(message.owner?.birthId); assert.equal(store.get(id)?.pm.turn, undefined);
      const exited = new Promise<void>((resolve, reject) => { child!.once('exit', () => resolve()); child!.once('error', reject); });
      assert.equal(child.kill(), true); await exited;
    });
    let launches = 0; const restarted = new PlanStore(ledger);
    const pm = new PlanPmService({ store: restarted, planDirectory: () => path.join(dir, 'private'), confirmExit: async () => false, executeAuxiliary: async () => { launches++; throw new Error('unexpected launch'); } });
    const pump = new PlanPmEventPump(restarted, pm); await pump.run(id); pump.dispose();
    const message = new PlanStore(ledger).get(id)!.pmMessages![0]; assert.equal(message.state, 'interrupted'); assert.equal(message.text, 'preserve this message'); assert.match(message.error!, /send it again/); assert.equal(message.turnId, undefined); assert.equal(launches, 0);
  } finally { if (child && child.exitCode === null && child.signalCode === null) child.kill(); fs.rmSync(dir, { recursive: true, force: true, maxRetries: 10, retryDelay: 100 }); }
});

test('PM recovery retains live, unknown, and turn-bound queued messages', async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'pm-chat-evidence-'));
  const liveHost = spawn(process.execPath, ['-e', 'setInterval(() => {}, 1000)'], { stdio: 'ignore', windowsHide: true });
  try {
    const store = new PlanStore(path.join(dir, 'ledger')); const plan = record();
    let birthId: string | undefined; for (let n = 0; n < 40 && !birthId; n++) { birthId = getProcessBirthId(liveHost.pid!); if (!birthId) await new Promise(resolve => setTimeout(resolve, 25)); } assert.ok(birthId);
    plan.pmMessages = [
      { id: 'live', text: 'live host', at: 'now', state: 'queued', owner: { pid: liveHost.pid!, birthId } },
      { id: 'legacy', text: 'unknown owner', at: 'now', state: 'queued' },
      { id: 'bound', text: 'turn evidence', at: 'now', state: 'queued', owner: { pid: 2147483647, birthId: '1' }, turnId: 'existing-turn' },
      { id: 'receipt', text: 'intent evidence', at: 'now', state: 'queued', owner: { pid: 2147483647, birthId: '1' }, intentIds: ['existing-intent'] },
    ]; await store.create(plan); let launches = 0;
    const pm = new PlanPmService({ store, planDirectory: () => path.join(dir, 'private'), confirmExit: async () => false, executeAuxiliary: async () => { launches++; throw new Error('unexpected launch'); } });
    const pump = new PlanPmEventPump(store, pm); await pump.run(id);
    let current = store.get(id)!; assert.deepEqual(current.pmMessages!.map(m => m.state), ['queued', 'queued', 'queued', 'queued']); assert.equal(launches, 0);
    current.pm.turn = { id: 'existing-turn', n: 1, kind: 'chat', token: 'secret', tokenValid: true, startedAt: 'now', expiresAt: '2099-01-01T00:00:00Z', eventThrough: 0, chatMessageId: 'bound' };
    await store.update(id, current.revision, p => { p.pm.turn = current.pm.turn; }); await pump.run(id); pump.dispose();
    current = store.get(id)!; assert.equal(current.pm.turn?.id, 'existing-turn'); assert.equal(current.pmMessages!.find(m => m.id === 'bound')?.state, 'queued'); assert.equal(current.pmMessages!.find(m => m.id === 'receipt')?.state, 'queued'); assert.equal(launches, 0);
  } finally { if (liveHost.exitCode === null && liveHost.signalCode === null) { const exited = new Promise<void>(resolve => liveHost.once('exit', () => resolve())); liveHost.kill(); await exited; } fs.rmSync(dir, { recursive: true, force: true }); }
});
