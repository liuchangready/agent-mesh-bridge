'use strict';

const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { spawnSync } = require('node:child_process');
const { isolatedPlanPmEnvironment } = require('../out/bridge/autonomous-runner');
const { inspectCodexPmCandidate, measureCodexPmInstallation } = require('../out/bridge/planning/codex-pm-preflight');
const { createSession, runSignedPmTurn, verifySandboxGuest } = require('./plan-pm-windows-host.cjs');

const candidate = fs.realpathSync(path.join(__dirname, '..', '..'));
const output = 'C:\\MeshPmResults';
const trust = 'C:\\MeshPmTrust';
const mode = process.argv[2];
const json = file => JSON.parse(fs.readFileSync(file, 'utf8').replace(/^\uFEFF/, ''));
const publish = (file, value) => fs.writeFileSync(path.join(output, file), JSON.stringify(value, null, 2)+'\n', { flag: 'wx' });

function samePlanRead(result, planId) {
  return (result?.stdout || '').split(/\r?\n/).some(line => {
    let event;
    try { event = JSON.parse(line); } catch { return false; }
    const item = event.item;
    if (event.type !== 'item.completed' || item?.type !== 'mcp_tool_call' ||
        item.server !== 'mesh_plan' || item.tool !== 'plan_get_status' || item.status !== 'completed') return false;
    return item.result?.content?.some(block => {
      try { return block.type === 'text' && JSON.parse(block.text).planId === planId; } catch { return false; }
    });
  });
}

async function main() {
  assert.ok(['check', 'initial', 'resume'].includes(mode), 'Usage: plan-pm-windows-native.cjs check|initial|resume');
  const { planId, nativeRunId } = json(path.join(candidate, 'configuration.json'));
  assert.match(nativeRunId, /^[0-9a-f-]{36}$/);
  const config = inspectCodexPmCandidate(candidate, planId);
  assert.ok(config.nativeRuntime && config.inlineConfig, 'A host-approved native Codex package is required');
  const isolation = await verifySandboxGuest(candidate);
  const installationDigest = measureCodexPmInstallation(config);
  const launchEnv = isolatedPlanPmEnvironment({
    HOME: config.profile, USERPROFILE: config.profile, CODEX_HOME: config.codexHome, TEMP: config.scratch, TMP: config.scratch,
  });
  const login = spawnSync(config.executable, ['-c', 'cli_auth_credentials_store="file"', 'login', 'status'], {
    cwd: config.cwd, env: launchEnv, windowsHide: true, encoding: 'utf8', timeout: 20000,
  });
  if (login.error || ![0, 1].includes(login.status)) throw new Error('Native Codex login status could not be established');
  if (login.status !== 0) {
    assert.match(login.stdout + login.stderr, /not logged in/i, 'Native Codex returned an unsupported login status');
    throw new Error('Verify the disposable test login inside Windows Sandbox before continuing');
  }
  const identity = { nativeRunId, guest: process.env.COMPUTERNAME, identity: process.env.USERNAME, installationDigest };
  if (mode === 'check') {
    publish('native-login-check.json', { ...identity, loggedIn: true, isolation });
    return;
  }
  const bundle = json(path.join(trust, 'native-' + mode + '.json'));
  assert.equal(bundle.nativeRunId, nativeRunId);
  assert.equal(bundle.guest, identity.guest);
  const store = await createSession(config, planId, 'Windows WP17 disposable plan');
  const previous = store.get(planId);
  assert.equal(previous.pm.turn, undefined, 'An incomplete previous turn requires investigation');
  if (mode === 'initial') assert.ok(!previous.pm.sessionCaptured && !previous.pm.lastTurn);
  else {
    const initial = json(path.join(output, 'native-initial.json'));
    assert.equal(initial.status, 'PASS');
    assert.equal(initial.nativeRunId, nativeRunId);
    assert.equal(initial.installationDigest, installationDigest);
    assert.equal(initial.guest, identity.guest);
    assert.equal(initial.sessionId, previous.pm.sessionId);
    assert.ok(previous.pm.sessionCaptured && previous.pm.lastTurn?.n === 1 && previous.pm.lastTurn.result === 'ok');
  }
  const prompt = 'This is a disposable WP17 probe. Use mesh_plan plan_get_status with the current planId and turnToken. Read only. Then report the plan title.';
  const result = await runSignedPmTurn({ candidate, config, store, planId, output, bundle,
    label: mode, prompt, timeoutMs: 120000 });
  const read = samePlanRead(result.runnerResult?.result, planId);
  const sessionId = result.plan.pm.sessionId;
  const passed = !result.error && result.starts === 1 && result.receipt?.result === 'exited' &&
    result.plan.pm.sessionCaptured && result.plan.pm.lastTurn?.result === 'ok' && read &&
    (mode === 'initial' || sessionId === previous.pm.sessionId);
  publish('native-' + mode + '.json', { ...identity, phase: mode, status: passed ? 'PASS' : 'FAIL',
    sessionId, entry: 'PlanPmService.chat', samePlanRead: Boolean(read), starts: result.starts, receipt: result.receipt });
  assert.ok(passed, 'Native turn did not complete with confirmed exit and same-plan MCP read. Inspect the guest-local Plan PM log.');
}

main().catch(error => {
  console.error(error.message);
  process.exitCode = 1;
});
