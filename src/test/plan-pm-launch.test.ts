import { test } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { AutonomousRunner, AuxiliaryRunOptions, RunCommand } from '../bridge/autonomous-runner';
import { AgentDetector } from '../bridge/agent-detector';
import { PlanPmService, PlanRecord, PlanStore } from '../bridge/planning';

// The fixture supplies a controlled child and records the final launch boundary.
class FixtureRunner extends AutonomousRunner {
  public readonly checked: Array<{ command: RunCommand; env: NodeJS.ProcessEnv; planId: string; cwd: string }> = [];
  protected assertPlanPmAdmission(command: RunCommand, env: Readonly<NodeJS.ProcessEnv>, planId: string, cwd: string): void {
    this.checked.push({ command, env: { ...env }, planId, cwd });
  }
  public buildPlanPmCommand(options: AuxiliaryRunOptions): ReturnType<AutonomousRunner['buildPlanPmCommand']> {
    const script = `let input=''; process.stdin.setEncoding('utf8'); process.stdin.on('data',x=>input+=x); process.stdin.on('end',()=>{const args=process.argv.slice(1); const session=args[1]; console.log(JSON.stringify({type:'system',session_id:session,argv:args,plan:process.env.MESH_PLAN_ID,marker:process.env.MESH_PLAN_PM,leak:process.env.MESH_TASK_RECEIVER})); const token=(input.match(/turnToken: (\\w+)/)||[])[1]; setTimeout(()=>console.log(JSON.stringify({type:'result',result:'done '+token})),600); });`;
    return { command: process.execPath, useShell: false, stdinPayload: options.prompt,
      args: ['-e', script, '--', options.isRework ? 'resume' : 'initial', options.receiverSessionId] };
  }
}

test('plan service exercises the dedicated launch for initial and resumed turns with a controlled child', { timeout: 30000 }, async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'pm-wiring-'));
  const id = 'plan_20261203_120000_abcdef01';
  const plan: PlanRecord = { schema: 'mesh-plan/v1', planId: id, revision: 0, title: 'fixture', workspaceId: 'workspace', deliveryTarget: 'refs/heads/master', source: { path: 'source', sha256: 'hash', importedAt: 'now', id: 'x' }, status: 'running', policy: { maxActiveTasks: 1, maxRetriesPerNode: 0, countWaitingAsActive: true }, pm: { agent: 'antigravity', sessionCaptured: false, consecutiveFailures: 0 }, nodes: [], eventCursor: 0, nextEventSeq: 3, createdAt: 'now', updatedAt: 'now' };
  const runner = new FixtureRunner(new AgentDetector());
  const store = new PlanStore(path.join(dir, 'ledger'));
  try {
    await store.create(plan);
    let service!: PlanPmService;
    service = new PlanPmService({ store, planDirectory: () => path.join(dir, 'plan'),
      executeAuxiliary: async options => {
        const run = runner.executePlanPm(options);
        const deadline = Date.now() + 10000;
        while (true) {
          const turn = store.get(id)?.pm.turn;
          const gate = turn?.scope?.prefix && turn.scope.prefix + '.gate';
          if (turn?.pid && gate && fs.existsSync(gate) && fs.readFileSync(gate, 'utf8') === 'allow') break;
          if (Date.now() > deadline) throw new Error('fixture child did not start');
          await new Promise(resolve => setTimeout(resolve, 20));
        }
        const token = store.get(id)!.pm.turn!.token;
        await service.ack(id, token, 'fixture acknowledged');
        return run;
      } });
    await service.wake(id, { kind: 'event', prompt: 'first', eventThrough: 1 });
    const session = store.get(id)!.pm.sessionId!;
    assert.equal(store.get(id)!.eventCursor, 1);
    await service.wake(id, { kind: 'event', prompt: 'second', eventThrough: 2 });
    assert.equal(store.get(id)!.eventCursor, 2);
    assert.equal(store.get(id)!.pm.sessionId, session);
    assert.equal(runner.checked.length, 2);
    for (const [n, mode] of [[1, 'initial'], [2, 'resume']] as const) {
      const log = fs.readFileSync(path.join(dir, 'plan', 'pm', `turn_${n}.log`), 'utf8');
      const observed = JSON.parse(log.match(/\[stdout\] (\{"type":"system"[^\n]*\})/)![1]);
      assert.equal(observed.argv[0], mode); assert.equal(observed.argv[1], session);
      assert.equal(observed.plan, id); assert.equal(observed.marker, '1'); assert.equal(observed.leak, undefined);
      const checked = runner.checked[n - 1];
      assert.deepEqual(checked.command.args.slice(3), observed.argv);
      assert.equal(checked.env.MESH_PLAN_ID, observed.plan); assert.equal(checked.env.MESH_PLAN_PM, observed.marker);
      assert.equal(checked.planId, id); assert.equal(checked.cwd, path.join(dir, 'plan'));
      assert.ok(log.includes('[redacted]'));
      assert.doesNotMatch(log, /done [a-f0-9]{64}/);
    }
  } finally { fs.rmSync(dir, { recursive: true, force: true }); }
});

test('restricted PM command binds both session modes and rejects unverified admission', async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'pm-launch-'));
  const runner = new AutonomousRunner(new AgentDetector({ claude_code: process.execPath }));
  runner.planPmLaunchConfig = { nodePath: process.execPath, launcherPath: path.resolve(__dirname, '../../bin/agent-bridge-mcp.cjs') };
  const base: AuxiliaryRunOptions = { ownerKind: 'plan_pm', ownerId: 'plan_20261203_120000_abcdef01', executionId: 'turn', agent: 'claude_code', prompt: 'secret-token', cwd: dir, logPath: path.join(dir, 'first.log'), receiverSessionId: '90ae7192-2455-4479-88a2-ab4264723c5c', isRework: false, onChildPid: () => {}, redactStrings: ['secret-token'], extraEnv: { MESH_PLAN_PM: '1', MESH_PLAN_ID: 'plan_20261203_120000_abcdef01' } };
  try {
    const build = runner.buildPlanPmCommand.bind(runner);
    const first = build(base);
    const resumed = build({ ...base, isRework: true });
    for (const command of [first, resumed]) {
      assert.ok(command.args?.includes('--restricted'));
      assert.ok(command.args?.includes('--strict-mcp-config'));
      assert.ok(!command.args?.includes('--dangerously-skip-permissions'));
      const config = JSON.parse(command.args![command.args!.indexOf('--mcp-config') + 1]);
      assert.deepEqual(config.mcpServers.mesh_plan.args.slice(-2), ['--plan-pm', base.ownerId]);
    }
    assert.ok(first.args?.includes('--session-id'));
    assert.ok(resumed.args?.includes('--resume'));
    let spawns = 0;
    await assert.rejects(() => runner.executePlanPm({ ...base, onChildPid: () => { spawns++; } }), /PLAN_PM_AGENT_UNSUPPORTED/);
    runner.planPmLaunchConfig = undefined;
    assert.throws(() => build(base), /explicit isolated/);
    runner.planPmLaunchConfig = { nodePath: process.execPath, launcherPath: process.execPath };
    assert.throws(() => build(base), /conflicts/);
    assert.equal(spawns, 0);
    assert.throws(() => build({ ...base, agent: 'codex' }), /not been established/);
  } finally { fs.rmSync(dir, { recursive: true, force: true }); }
});

test('the draft Claude PM command resolves its executable once', () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'pm-executable-'));
  try {
    const detector = new AgentDetector({ claude_code: process.execPath });
    let resolutions = 0;
    detector.resolveExecutable = () => { resolutions++; return resolutions === 1 ? process.execPath : path.join(dir, 'unexpected'); };
    const runner = new AutonomousRunner(detector);
    runner.planPmLaunchConfig = { nodePath: process.execPath, launcherPath: path.resolve(__dirname, '../../bin/agent-bridge-mcp.cjs') };
    const command = runner.buildPlanPmCommand({ ownerKind: 'plan_pm', ownerId: 'plan_20261203_120000_abcdef01', executionId: 'turn', agent: 'claude_code', prompt: '', cwd: dir, logPath: path.join(dir, 'turn.log'), receiverSessionId: '90ae7192-2455-4479-88a2-ab4264723c5c', isRework: false, onChildPid: () => {} });
    assert.equal(command.command, fs.realpathSync(process.execPath));
    assert.equal(resolutions, 1);
  } finally { fs.rmSync(dir, { recursive: true, force: true }); }
});
