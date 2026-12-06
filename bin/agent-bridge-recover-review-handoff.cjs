#!/usr/bin/env node
const { TaskStore } = require('../out/bridge/task-store');
const { recoverConfirmedBootstrapHandoff, recoverRebootedReview, recoverTimedOutReviewHandoff, resumeParkedPausedRework } = require('../out/bridge/review-handoff-recovery');

async function main() {
  const args = process.argv.slice(2);
  if (args[0] === '--recover-rebooted-review') {
    const [, threadId, scopeId, checkOnly] = args;
    if (args.length !== 3 && !(args.length === 4 && checkOnly === '--check-only')) {
      throw new Error('Usage: agent-bridge-recover-review-handoff --recover-rebooted-review <threadId> <reviewerWindowsJobScopeId> [--check-only]');
    }
    const store = new TaskStore();
    try {
      const task = await recoverRebootedReview(store, threadId, scopeId, checkOnly === '--check-only');
      process.stdout.write(JSON.stringify({ threadId: task.threadId, status: task.status, round: task.execution.round,
        phase: task.execution.phase, revision: task.execution.revision, checkOnly: checkOnly === '--check-only' }) + '\n');
    } finally {
      store.dispose();
    }
    return;
  }
  if (args[0] === '--recover-bootstrap') {
    if (args.length !== 3) {
      throw new Error('Usage: agent-bridge-recover-review-handoff --recover-bootstrap <threadId> <reviewerWindowsJobScopeId>');
    }
    const store = new TaskStore();
    try {
      const task = await recoverConfirmedBootstrapHandoff(store, args[1], args[2]);
      process.stdout.write(JSON.stringify({ threadId: task.threadId, status: task.status,
        round: task.execution.round, phase: task.execution.phase, revision: task.execution.revision }) + '\n');
    } finally {
      store.dispose();
    }
    return;
  }
  const parked = args[0] === '--resume-parked';
  const [threadId, round, scopeId, parkedScopeId] = parked ? args.slice(1) : args;
  if (args.length !== (parked ? 5 : 3) || !/^\d+$/.test(round)) {
    throw new Error('Usage: agent-bridge-recover-review-handoff [--resume-parked] <threadId> <reworkRound> <windowsJobScopeId> [parkedScopeId]');
  }
  const store = new TaskStore();
  try {
    const task = parked
      ? await resumeParkedPausedRework(store, threadId, Number(round), scopeId, parkedScopeId)
      : await recoverTimedOutReviewHandoff(store, threadId, Number(round), scopeId);
    process.stdout.write(JSON.stringify({ threadId: task.threadId, status: task.status,
      round: task.execution.round, phase: task.execution.phase, revision: task.execution.revision }) + '\n');
  } finally {
    store.dispose();
  }
}

main().catch(error => {
  process.stderr.write(`[agent-bridge-recover-review-handoff] ${error.message}\n`);
  process.exitCode = 2;
});
