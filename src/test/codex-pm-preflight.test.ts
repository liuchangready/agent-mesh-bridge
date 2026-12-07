import { test } from 'node:test';
import * as fs from 'fs';
import * as path from 'path';
import * as os from 'os';
import { createHash } from 'crypto';
import * as assert from 'node:assert/strict';
import { inspectCodexPmCandidate } from '../bridge/planning/codex-pm-preflight';
import { AutonomousRunner, AuxiliaryRunOptions } from '../bridge/autonomous-runner';
import { AgentDetector } from '../bridge/agent-detector';
import { readMcpBuild } from '../bridge/standalone-mcp-status';

test('Windows Codex candidate constructs both turns and refuses unknown trust and policy', { skip: process.platform !== 'win32' }, async () => {
  const root = fs.mkdtempSync(path.join(process.cwd(), '.codex-pm-preflight-'));
  const state = fs.mkdtempSync(path.join(process.cwd(), '.codex-pm-state-'));
  const plan = 'plan_20261204_195000_5aef1001';
  try {
    const config = { schema: 'mesh-plan-pm-local-candidate/v1', agent: 'codex', planId: plan, bridgeRoot: 'bridge', executablePath: 'runtime/codex.exe', nodePath: 'runtime/node.exe', launcherPath: 'bridge/bin/agent-bridge-mcp.cjs', codexHome: 'profile/codex', profile: 'profile', scratch: 'tmp', bridgeHome: 'ledger', policy: { sandbox: 'read-only', approvals: 'never', windowsSandbox: 'unelevated', credentialStore: 'file' } };
    const files = ['configuration.json', config.executablePath, config.nodePath, config.launcherPath, 'bridge/bin/agent-bridge-windows-job.exe', 'bridge/out/bridge/autonomous-runner.js', 'profile/codex/config.toml'];
    for (const file of files) { const target = path.join(root, file); fs.mkdirSync(path.dirname(target), { recursive: true }); fs.writeFileSync(target, file === 'configuration.json' ? JSON.stringify(config) : file); }
    const actualRoot = path.resolve(__dirname, '../..');
    fs.copyFileSync(path.join(actualRoot, 'package.json'), path.join(root, 'bridge/package.json'));
    fs.copyFileSync(path.join(actualRoot, 'bin/agent-bridge-mcp.cjs'), path.join(root, 'bridge/bin/agent-bridge-mcp.cjs'));
    fs.copyFileSync(path.join(actualRoot, 'bin/agent-bridge-windows-job.exe'), path.join(root, 'bridge/bin/agent-bridge-windows-job.exe'));
    fs.cpSync(path.join(actualRoot, 'out/bridge'), path.join(root, 'bridge/out/bridge'), { recursive: true });
    fs.mkdirSync(path.join(root, 'tmp')); fs.mkdirSync(path.join(root, 'ledger'));
    fs.mkdirSync(path.join(root, 'ledger/plans', plan), { recursive: true });
    const f = (s: string) => JSON.stringify(fs.realpathSync(path.join(root, s)));
    fs.writeFileSync(path.join(root, 'profile/codex/config.toml'), ['approval_policy = "never"', 'sandbox_mode = "read-only"', 'cli_auth_credentials_store = "file"', '', '[windows]', 'sandbox = "unelevated"', '', '[mcp_servers.mesh_plan]', 'command = ' + f(config.nodePath), 'args = ' + JSON.stringify([fs.realpathSync(path.join(root, config.launcherPath)), '--plan-pm', plan]), '', '[mcp_servers.mesh_plan.env]', 'AGENT_MESH_BRIDGE_HOME = ' + f(config.bridgeHome), 'HOME = ' + f(config.profile), 'USERPROFILE = ' + f(config.profile), 'TEMP = ' + f(config.scratch), 'TMP = ' + f(config.scratch), ''].join('\n'));
    const sha256 = Object.fromEntries(files.map(file => [file, createHash('sha256').update(fs.readFileSync(path.join(root, file))).digest('hex')]));
    const fingerprint = readMcpBuild(path.join(root, 'bridge')).fingerprint;
    fs.mkdirSync(path.join(root, 'evidence')); fs.writeFileSync(path.join(root, 'evidence/pins.json'), JSON.stringify({ sha256, fingerprint }));
    assert.equal(inspectCodexPmCandidate(root, plan).ready, false);
    const runner = new AutonomousRunner(new AgentDetector());
    runner.planPmLaunchConfig = { nodePath: path.join(root, config.nodePath), launcherPath: path.join(root, config.launcherPath), codexCandidateRoot: root };
    let spawned = false;
    const options: AuxiliaryRunOptions = { ownerKind: 'plan_pm', ownerId: plan, executionId: 'turn', agent: 'codex', prompt: 'fixture', cwd: path.join(root, 'ledger/plans', plan), logPath: path.join(root, 'run.log'), receiverSessionId: '90ae7192-2455-4479-88a2-ab4264723c5c', isRework: false, extraEnv: { MESH_PLAN_PM: '1', MESH_PLAN_ID: plan }, onChildPid: () => { spawned = true; } };
    const first = runner.buildPlanPmCommand(options);
    const resume = runner.buildPlanPmCommand({ ...options, isRework: true });
    assert.equal(first.command, fs.realpathSync(path.join(root, config.executablePath)));
    assert.equal(first.env?.CODEX_HOME, fs.realpathSync(path.join(root, config.codexHome)));
    assert.ok(!first.args!.includes('resume')); assert.ok(resume.args!.includes('resume')); assert.ok(resume.args!.includes(options.receiverSessionId));
    await assert.rejects(() => runner.executePlanPm(options), /managed and remote policy is unverified/);
    assert.equal(spawned, false);
    await assert.rejects(() => runner.executePlanPm({ ...options, cwd: root, logPath: path.join(root, 'bad-cwd.log') }), /working directory conflicts/);
    assert.equal(spawned, false);
    const bridgeModule = path.join(root, 'bridge/out/bridge/autonomous-runner.js');
    const bridgeBytes = fs.readFileSync(bridgeModule);
    fs.appendFileSync(bridgeModule, '\n// changed\n');
    await assert.rejects(() => runner.executePlanPm({ ...options, logPath: path.join(root, 'bad-build.log') }), /build differs/);
    assert.equal(spawned, false);
    fs.writeFileSync(bridgeModule, bridgeBytes);
    await assert.rejects(() => runner.executePlanPm({ ...options, logPath: path.join(root, 'bad-env.log'), extraEnv: { ...options.extraEnv, CODEX_HOME: 'wrong' } }), /environment conflicts/);
    assert.equal(spawned, false);
    assert.throws(() => inspectCodexPmCandidate(root, 'plan_20261204_195000_5aef1002'), /conflicts/);
    const cfgPath = path.join(root, 'profile/codex/config.toml');
    const original = fs.readFileSync(cfgPath, 'utf8');
    fs.writeFileSync(cfgPath, original + '\n[mcp_servers.other]\ncommand = "bad"\n');
    sha256['profile/codex/config.toml'] = createHash('sha256').update(fs.readFileSync(cfgPath)).digest('hex');
    fs.writeFileSync(path.join(root, 'evidence/pins.json'), JSON.stringify({ sha256, fingerprint }));
    assert.throws(() => inspectCodexPmCandidate(root, plan), /fixed-plan policy/);
    fs.writeFileSync(cfgPath, original);
    sha256['profile/codex/config.toml'] = createHash('sha256').update(original).digest('hex');
    fs.writeFileSync(path.join(root, 'evidence/pins.json'), JSON.stringify({ sha256, fingerprint }));
    fs.writeFileSync(path.join(root, config.launcherPath), 'changed');
    assert.throws(() => inspectCodexPmCandidate(root, plan), /build differs|drift/);
    fs.copyFileSync(path.join(actualRoot, 'bin/agent-bridge-mcp.cjs'), path.join(root, config.launcherPath));

    const sealedConfig = { ...config, schema: 'mesh-plan-pm-local-candidate/v2', stateRoot: state,
      moduleGuard: 'bridge/bin/agent-bridge-pm-module-guard.cjs', bridgeHome: 'profile/.agent-mesh-bridge' };
    fs.copyFileSync(path.join(actualRoot, 'bin/agent-bridge-pm-module-guard.cjs'), path.join(root, sealedConfig.moduleGuard));
    sha256[sealedConfig.moduleGuard] = createHash('sha256').update(fs.readFileSync(path.join(root, sealedConfig.moduleGuard))).digest('hex');
    const setSealedConfig = (value: typeof sealedConfig) => {
      const metadata = JSON.stringify(value);
      fs.writeFileSync(path.join(root, 'configuration.json'), metadata);
      sha256['configuration.json'] = createHash('sha256').update(metadata).digest('hex');
      fs.writeFileSync(path.join(root, 'evidence/pins.json'), JSON.stringify({ sha256, fingerprint }));
    };
    setSealedConfig(sealedConfig);
    const stateCwd = path.join(state, sealedConfig.bridgeHome, 'plans', plan);
    for (const dir of [path.join(state, config.codexHome), path.join(state, config.scratch), stateCwd]) {
      fs.mkdirSync(dir, { recursive: true });
    }
    fs.writeFileSync(path.join(state, config.codexHome, 'config.toml'), 'invalid [user override');
    const isolated = inspectCodexPmCandidate(root, plan);
    assert.equal(isolated.codexHome, fs.realpathSync(path.join(state, config.codexHome)));
    assert.equal(isolated.codexConfig, undefined);
    const inlineArgs = runner.buildPlanPmCommand({ ...options, cwd: stateCwd, isRework: true }).args!;
    assert.ok(inlineArgs.includes('--ignore-user-config'));
    assert.ok(inlineArgs.includes('mcp_servers.mesh_plan.args=' + JSON.stringify([
      '--require', isolated.moduleGuard, isolated.launcher, '--plan-pm', plan,
    ])));
    assert.ok(inlineArgs.includes('mcp_servers.mesh_plan.env.USERPROFILE=' + JSON.stringify(isolated.profile)));
    setSealedConfig({ ...sealedConfig, stateRoot: path.join(root, 'profile') });
    assert.throws(() => inspectCodexPmCandidate(root, plan), /state root must be separate/);
  } finally {
    fs.rmSync(root, { recursive: true, force: true });
    fs.rmSync(state, { recursive: true, force: true });
  }
});
