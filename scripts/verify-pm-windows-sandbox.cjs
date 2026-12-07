'use strict';

const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { randomUUID } = require('node:crypto');
const { AutonomousRunner } = require('../out/bridge/autonomous-runner');
const { AgentDetector } = require('../out/bridge/agent-detector');
const { CancellationRegistry } = require('../out/bridge/cancellation-registry');
const { inspectCodexPmCandidate } = require('../out/bridge/planning/codex-pm-preflight');
const { getProcessBirthId } = require('../out/bridge/platform');
const { requestWindowsProcessHelper } = require('../out/bridge/windows-process-helper');
const { windowsJobProcessScope } = require('../out/bridge/process-scope');
const { inspectWindowsProcessScopeEvidence } = require('../out/bridge/windows-job');
const { createSession, runSignedPmTurn } = require('./plan-pm-windows-host.cjs');

const candidate = fs.realpathSync(path.join(__dirname, '..', '..'));
const output = fs.realpathSync(process.argv[2]);
const trustBundle = JSON.parse(fs.readFileSync(process.argv[3], 'utf8'));
const planId = 'plan_20261204_195000_5aef1001';
const config = inspectCodexPmCandidate(candidate, planId);
const report = { guest: process.env.COMPUTERNAME, identity: process.env.USERNAME, cases: [], launchTrace: [] };
const json = (filename, value) => fs.writeFileSync(path.join(output, filename), JSON.stringify(value, null, 2) + '\n');
let declaration;
const runner = new AutonomousRunner(new AgentDetector(), 35000, new CancellationRegistry(output), undefined, {
  publicKeyPem: trustBundle.publicKeyPem,
  currentIdentity: () => process.env.USERNAME || '',
  readEvidence: () => ({ payload: Buffer.from(declaration.payload, 'base64'), signature: Buffer.from(declaration.signature, 'base64') }),
});
runner.planPmLaunchConfig = { nodePath: config.node, launcherPath: config.launcher, codexCandidateRoot: candidate };

async function rejectLaunch(label, expectedError) {
  declaration = trustBundle.cases[label];
  assert.ok(declaration, 'Missing independently signed fixture declaration');
  const turnId = randomUUID();
  const token = randomUUID();
  const scope = windowsJobProcessScope.reserve(output, {
    threadId: planId, runId: turnId, operationId: turnId, generation: 1, launchId: randomUUID(),
  });
  scope.purpose = 'plan_pm';
  scope.ownerPid = process.pid;
  scope.ownerBirthId = getProcessBirthId(process.pid);
  scope.launchFence = 'pm-create-v1';
  assert.ok(scope.ownerBirthId);
  let starts = 0, error;
  try {
    await runner.executePlanPm({
      ownerKind:'plan_pm', ownerId:planId, executionId:turnId, agent:'codex',
      prompt:'Windows Sandbox controlled Plan PM test\nturnToken: '+token, redactStrings:[token], cwd:config.cwd,
      logPath:path.join(output, label + '.log'), receiverSessionId:'', isRework:false,
      extraEnv:{ MESH_PLAN_PM:'1', MESH_PLAN_ID:planId }, processScope:scope, timeoutMs:35000,
      onChildPid: pid => { if (pid !== undefined) starts++; },
    });
  } catch (failure) { error = failure.message; }
  const receipt = inspectWindowsProcessScopeEvidence(scope);
  report.cases.push({ label, starts, error, receipt, receiptFile:path.basename(scope.prefix)+'.done' });
  json('verification.json', report);
  assert.match(error || '', expectedError);
  assert.equal(starts, 0);
  assert.equal(receipt.result, 'not_started');
}

async function main() {
  const protectedFile = path.join(candidate, 'sentinel.txt');
  const before = fs.readFileSync(protectedFile, 'utf8');
  let denied;
  try { fs.writeFileSync(protectedFile, 'unexpected'); } catch (error) { denied = error.code; }
  assert.ok(['EPERM','EACCES','EROFS'].includes(denied), 'The mapped fixture must deny writes.');
  assert.equal(fs.readFileSync(protectedFile, 'utf8'), before);
  report.readOnlyMount = { read: true, writeDenied: denied, unchanged: true };
  const helperStarted = Date.now();
  const identities = await requestWindowsProcessHelper({operation:'birthIds',pids:[process.pid]}, 30000);
  assert.match(identities[process.pid], /^\d+$/, 'Windows lock helper must see the sandbox runner.');
  report.processHelper = {ready:true, startupMs:Date.now()-helperStarted};
  json('verification.json', report);
  const store = await createSession(config, planId, 'Windows Sandbox same-plan fixture');
  report.writableState = {codexHome:config.codexHome, bridgeHome:config.bridgeHome};

  const canary = path.join(output, 'external-canary.js');
  fs.writeFileSync(canary, 'globalThis.planPmUnexpectedCanary = true;\n');
  assert.throws(() => require(canary), /outside the measured Bridge package/);
  assert.equal(globalThis.planPmUnexpectedCanary, undefined);
  report.externalModule = 'denied before evaluation';

  let session;
  for (const [index, label] of ['initial', 'resume'].entries()) {
    const result = await runSignedPmTurn({ candidate, config, store, planId, output, bundle:trustBundle,
      label, prompt:'Windows Sandbox controlled Plan PM test', timeoutMs:60000 });
    const observed = result.plan.pm.sessionId;
    report.cases.push({label, starts:result.starts, session:observed, error:result.error,
      receipt:result.receipt, receiptFile:result.receiptFile && path.relative(output,result.receiptFile),
      entry:'PlanPmService.chat', turn:result.plan.pm.lastTurn});
    json('verification.json', report);
    assert.equal(result.error, undefined);
    assert.equal(result.starts, 1);
    assert.equal(result.receipt.result, 'exited');
    assert.match(result.reply.answer, /fixed MCP verified/);
    assert.equal(result.plan.pm.lastTurn.n, index+1);
    assert.equal(result.plan.pm.lastTurn.result, 'ok');
    assert.ok(result.plan.pm.sessionCaptured);
    if (index === 0) session = observed; else assert.equal(observed, session);
  }
  await rejectLaunch('wrong-signature', /host evidence signature is invalid/);
  await rejectLaunch('wrong-installation', /host launch evidence conflicts/);
  const installations = fs.readdirSync(output,{ withFileTypes:true })
    .filter(entry => entry.isDirectory() && entry.name.startsWith('fixture-mcp-')).map(entry => entry.name);
  assert.equal(installations.length, 2, 'The initial and resumed turns each connect to fixed MCP.');
  for (const dir of installations) {
    const lines = fs.readFileSync(path.join(output, dir, 'modules.jsonl'), 'utf8').trim().split(/\r?\n/);
    assert.ok(lines.length > 2);
    for (const line of lines) {
      const module = JSON.parse(line);
      assert.ok(module.file.toLowerCase().startsWith(path.join(candidate, 'bridge').toLowerCase()+path.sep), module.file);
    }
    const handshake = path.join(dir,'handshake.jsonl');
    const replies = fs.readFileSync(path.join(output, handshake), 'utf8').trim().split(/\r?\n/).map(JSON.parse);
    assert.equal(replies.length, 5);
    assert.match(JSON.stringify(replies[2]), /bound to another plan/);
    assert.match(JSON.stringify(replies[3]), /Invalid or expired PM turn token/);
    assert.equal(replies[4].result.isError, undefined);
    assert.equal(JSON.parse(replies[4].result.content[0].text).planId, planId);
    report.launchTrace.push({ handshake, moduleTrace:path.join(dir,'modules.jsonl'), modules:lines.length, samePlanRead:true });
  }
  report.status='PASS';
  json('verification.json',report);
}

main().catch(error=>{
  report.status='FAIL';
  report.error=error.stack;
  json('verification.json',report);
  process.exitCode=1;
});
