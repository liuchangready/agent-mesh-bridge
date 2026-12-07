'use strict';

const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { AutonomousRunner } = require('../out/bridge/autonomous-runner');
const { AgentDetector } = require('../out/bridge/agent-detector');
const { CancellationRegistry } = require('../out/bridge/cancellation-registry');
const { PlanPmService } = require('../out/bridge/planning/pm-service');
const { PlanStore } = require('../out/bridge/planning/store');
const { requestWindowsProcessHelper } = require('../out/bridge/windows-process-helper');
const { inspectWindowsProcessScopeEvidence } = require('../out/bridge/windows-job');

async function verifySandboxGuest(candidate) {
  assert.equal(process.platform, 'win32');
  assert.equal(process.env.USERNAME, 'WDAGUtilityAccount');
  const sentinel = path.join(candidate, 'sentinel.txt');
  const original = fs.readFileSync(sentinel);
  assert.throws(() => fs.openSync(sentinel, 'r+'), { code: /^(EPERM|EACCES|EROFS)$/ });
  assert.deepEqual(fs.readFileSync(sentinel), original);
  const started = Date.now();
  const identities = await requestWindowsProcessHelper({ operation: 'birthIds', pids: [process.pid] }, 30000);
  assert.match(identities[process.pid], /^\d+$/);
  return { readOnly: true, helperStartupMs: Date.now() - started };
}

async function createSession(config, planId, title) {
  const store = new PlanStore(path.join(config.bridgeHome, 'plans'));
  const time = new Date().toISOString();
  if (!store.get(planId)) {
    await store.create({
      schema: 'mesh-plan/v1', planId, revision: 0, title, workspaceId: 'windows-fixture',
      deliveryTarget: 'refs/heads/master', source: { path: 'fixture', sha256: 'fixture', importedAt: time, id: 'fixture' },
      status: 'running', policy: { maxActiveTasks: 1, maxRetriesPerNode: 0, countWaitingAsActive: true },
      pm: { agent: 'codex', sessionCaptured: false, consecutiveFailures: 0 },
      nodes: [], eventCursor: 0, nextEventSeq: 1, createdAt: time, updatedAt: time,
    });
  }
  const plan = store.get(planId);
  assert.ok(plan && plan.title === title && plan.status === 'running' && plan.pm.agent === 'codex');
  assert.equal(plan.pm.model, undefined);
  return store;
}

async function runSignedPmTurn({ candidate, config, store, planId, output, bundle, label, prompt, timeoutMs }) {
  const declaration = bundle.cases[label];
  assert.ok(declaration, 'Missing signed Windows PM declaration');
  let scope, starts = 0, runnerResult, launchError;
  const runner = new AutonomousRunner(new AgentDetector(), timeoutMs, new CancellationRegistry(output), undefined, {
    publicKeyPem: bundle.publicKeyPem,
    currentIdentity: () => process.env.USERNAME || '',
    readEvidence: () => ({
      payload: Buffer.from(declaration.payload, 'base64'), signature: Buffer.from(declaration.signature, 'base64'),
    }),
  });
  runner.planPmLaunchConfig = { nodePath: config.node, launcherPath: config.launcher, codexCandidateRoot: candidate };
  const service = new PlanPmService({
    store, timeoutMs, planDirectory: () => config.cwd,
    executeAuxiliary: async options => {
      scope = options.processScope;
      try {
        runnerResult = await runner.executePlanPm({
          ...options,
          onChildPid: async (...args) => {
            await options.onChildPid(...args);
            if (args[0] !== undefined) starts++;
          },
        });
        return runnerResult;
      } catch (error) {
        launchError = error.message;
        throw error;
      }
    },
  });
  let reply, error;
  try { reply = await service.chat(planId, prompt); }
  catch (failure) { error = launchError || failure.message; }
  const plan = store.get(planId);
  const receipt = scope && inspectWindowsProcessScopeEvidence(scope);
  return {
    plan, receipt, starts, error, reply, runnerResult,
    receiptFile: scope && scope.prefix + '.done',
  };
}

module.exports = { createSession, runSignedPmTurn, verifySandboxGuest };
