#!/usr/bin/env node
'use strict';
// Read-only inspection; this command never starts an agent or reads credentials.
const fs = require('fs');
const path = require('path');
const { AutonomousRunner, isolatedPlanPmEnvironment } = require('../out/bridge/autonomous-runner');
const { AgentDetector } = require('../out/bridge/agent-detector');
const { inspectCodexPmCandidate } = require('../out/bridge/planning/codex-pm-preflight');
try {
  const [rootArg, planId, sessionId] = process.argv.slice(2);
  if (!rootArg || !planId) throw new Error('Usage: node scripts/inspect-codex-plan-pm.cjs <candidate-root> <plan-id> [session-id]');
  const root = fs.realpathSync(rootArg);
  const candidate = inspectCodexPmCandidate(root, planId);
  const runner = new AutonomousRunner(new AgentDetector());
  runner.planPmLaunchConfig = { nodePath: candidate.node, launcherPath: candidate.launcher, codexCandidateRoot: root };
  const command = runner.buildPlanPmCommand({ ownerKind: 'plan_pm', ownerId: planId, executionId: 'inspection', agent: 'codex', prompt: '<redacted>', cwd: candidate.cwd, logPath: path.join(candidate.cwd, 'pm', 'unused.log'), receiverSessionId: sessionId || '', isRework: !!sessionId, onChildPid: () => {} });
  const env = isolatedPlanPmEnvironment(command.env);
  env.MESH_PLAN_PM = '1'; env.MESH_PLAN_ID = planId;
  console.log(JSON.stringify({ command: command.command, args: command.args, cwd: candidate.cwd, env, stdin: '<redacted>', mcp: { node: candidate.node, launcher: candidate.launcher, planId }, ready: candidate.ready, blockers: candidate.blockers }, null, 2));
} catch (error) { console.error(String(error.message || error)); process.exitCode = 1; }
