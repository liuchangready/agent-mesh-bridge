import { test } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { spawn } from 'child_process';
import * as readline from 'readline';
import { PlanPmService, PlanStore, PlanRecord } from '../bridge/planning';
import { saveBridgePolicy } from '../bridge/bridge-policy';
import { PlanPanelQuery } from '../ui/plan-panel-query';

test('fixed-plan stdio outbox receipts bind only to the answering PM turn', { timeout: 90000 }, async () => {
  const home = fs.mkdtempSync(path.join(os.tmpdir(), 'pm-real-attribution-')); const root = path.join(home, '.agent-mesh-bridge');
  const id = 'plan_20261204_120000_abcdef01'; const store = new PlanStore(path.join(root, 'plans'));
  const node = (nodeId: string) => ({ id: nodeId, title: nodeId, prompt: 'work', dependsOn: [] as string[], agent: 'codex' as const, reviewer: 'claude_code' as const, origin: 'file' as const, state: 'ready' as const, attempts: [], retriesUsed: 0 });
  const failed = { ...node('failed'), state: 'failed' as const, threadId: 'task-failed', attempts: [{ attemptNo: 1, action: 'dispatch' as const, by: 'pm' as const, intentId: 'prior', threadId: 'task-failed', at: 'now', result: 'executed' as const }], observedFailures: [{ threadId: 'task-failed', failureRevision: 1 }] };
  const plan: PlanRecord = { schema: 'mesh-plan/v1', planId: id, revision: 0, title: 'attribution', workspaceId: 'w', deliveryTarget: 'refs/heads/main', source: { path: '', sha256: '', importedAt: '', id: 'x' }, status: 'running', policy: { maxActiveTasks: 6, maxRetriesPerNode: 2, countWaitingAsActive: true }, pm: { agent: 'codex', sessionCaptured: false, consecutiveFailures: 0 }, nodes: [node('a'), node('b'), node('c'), failed], eventCursor: 0, nextEventSeq: 1, createdAt: '', updatedAt: '' };
  await store.create(plan); saveBridgePolicy({ planMaxActiveTasksCap: 6 }, root);
  const env: NodeJS.ProcessEnv = { ...process.env, HOME: home, USERPROFILE: home }; delete env.MESH_PLAN_PM; delete env.MESH_PLAN_ID;
  const child = spawn(process.execPath, [path.resolve(__dirname, '../../bin/agent-bridge-mcp.cjs'), '--plan-pm', id], { env, stdio: ['pipe', 'pipe', 'pipe'], windowsHide: true }); child.stderr.resume();
  const lines = readline.createInterface({ input: child.stdout }); const pending = new Map<number, (value: any) => void>(); let seq = 0;
  lines.on('line', line => { const result = JSON.parse(line); pending.get(result.id)?.(result); pending.delete(result.id); });
  const call = (name: string, args: object) => new Promise<any>((resolve, reject) => { const n = ++seq; const timer = setTimeout(() => reject(new Error('stdio timeout')), 30000); pending.set(n, result => { clearTimeout(timer); resolve(result); }); child.stdin.write(JSON.stringify({ jsonrpc: '2.0', id: n, method: 'tools/call', params: { name, arguments: args } }) + '\n'); });
  const accepted: string[] = []; let fourthIntent = ''; let previousToken = ''; let turns = 0;
  const pm = new PlanPmService({ store, planDirectory: () => path.join(home, 'private'), confirmExit: async () => true,
    executeAuxiliary: async options => {
      turns++; options.onNativeSessionId!(options.receiverSessionId); const token = options.prompt.match(/turnToken: (\w+)/)![1];
      const request = (name: string, args: object, credential = token) => call(name, { planId: id, turnToken: credential, ...args });
      if (turns === 1) {
        const invalid = await request('plan_escalate', { message: 'not accepted' }, 'invalid'); assert.match(invalid.error.message, /Invalid or expired/);
        const dispatch = JSON.parse((await request('plan_dispatch', { nodeIds: ['a', 'missing'] })).result.content[0].text);
        assert.equal(dispatch.results[0].status, 'ACCEPTED'); assert.notEqual(dispatch.results[1].status, 'ACCEPTED'); accepted.push(dispatch.results[0].intentId);
        const amend = JSON.parse((await request('plan_amend', { ops: [{ type: 'add_dependency', nodeId: 'b', dependencyId: 'c' }] })).result.content[0].text); assert.equal(amend.status, 'ACCEPTED'); accepted.push(amend.intentId);
        const escalation = JSON.parse((await request('plan_escalate', { message: 'attention' })).result.content[0].text); assert.equal(escalation.status, 'ACCEPTED'); accepted.push(escalation.intentId);
        const control = JSON.parse((await request('plan_skip', { nodeId: 'failed', reason: 'skip' })).result.content[0].text); assert.equal(control.status, 'ACCEPTED'); accepted.push(control.intentId);
        const turn = store.get(id)!.pm.turn!;
        for (const [kind, intentId] of [['', accepted[0]], ['amend', accepted[1]], ['pm-control', accepted[2]], ['pm-task-control', accepted[3]]]) {
          const file = path.join(root, 'plans', id, 'intents', kind, `${intentId}.json`); const saved = JSON.parse(fs.readFileSync(file, 'utf8'));
          assert.deepEqual(saved.pmTurn, { planId: id, turnId: turn.id, turnNumber: turn.n }); assert.ok(!JSON.stringify(saved).includes(token));
        }
        await new PlanStore(path.join(root, 'plans')).sync(id); // Durable outbox reconciliation before the answer settles.
      } else {
        const expired = await request('plan_escalate', { message: 'old token' }, previousToken); assert.match(expired.error.message, /Invalid or expired/);
        if (turns === 3) { const rejected = await request('plan_skip', { nodeId: 'missing', reason: 'not allowed' }); assert.ok(rejected.error); }
        if (turns === 4) { const next = JSON.parse((await request('plan_escalate', { message: 'fourth turn' })).result.content[0].text); assert.equal(next.status, 'ACCEPTED'); fourthIntent = next.intentId; }
      }
      previousToken = token;
      return { ownerKind: 'plan_pm', ownerId: id, executionId: options.executionId, logPath: options.logPath, result: { exitCode: 0, stdout: '', stderr: '', extractedOutput: `answer ${turns}`, durationMs: 1, assessment: { success: true, stream: { hasActualOutput: true } } as any } };
    } });
  try {
    const first = await pm.chat(id, 'first'); assert.deepEqual(first.intentIds, [...accepted].sort());
    const second = await pm.chat(id, 'no actions'); assert.deepEqual(second.intentIds, []);
    const third = await pm.chat(id, 'rejected action'); assert.deepEqual(third.intentIds, []);
    const fourth = await pm.chat(id, 'new action'); assert.deepEqual(fourth.intentIds, [fourthIntent]); assert.ok(!accepted.includes(fourthIntent));
    const otherPlan = await call('plan_get_status', { planId: 'plan_20261204_120000_abcdef02', turnToken: previousToken }); assert.match(otherPlan.error.message, /another plan|Invalid or expired/);
    const reopened = new PlanStore(path.join(root, 'plans')); const messages = reopened.get(id)!.pmMessages!;
    assert.deepEqual(messages.map(m => m.answer), ['answer 1', 'answer 2', 'answer 3', 'answer 4']); assert.deepEqual(messages[0].intentIds, [...accepted].sort()); assert.deepEqual(messages[1].intentIds, []); assert.deepEqual(messages[2].intentIds, []); assert.deepEqual(messages[3].intentIds, [fourthIntent]);
    const query = new PlanPanelQuery(reopened, { getFreshTask: () => undefined } as any); assert.deepEqual(query.get(id)!.plan.pmMessages![0].intentIds, [...accepted].sort());
    const Module = require('module') as any; const load = Module._load; Module._load = function(name: string, ...args: unknown[]) { return name === 'vscode' ? {} : load.call(this, name, ...args); };
    try { const { renderPlanPanel } = require('../ui/plan-panel'); const html: string = renderPlanPanel(query.get(id), 'nonce'); for (const intentId of accepted) assert.ok(html.includes(intentId)); assert.ok(html.includes('answer 1')); assert.ok(!html.includes(previousToken)); } finally { Module._load = load; }
  } finally { child.stdin.end(); const closed = new Promise<void>(resolve => child.once('exit', () => resolve())); child.kill(); lines.close(); await closed; fs.rmSync(home, { recursive: true, force: true, maxRetries: 20, retryDelay: 50 }); }
});
