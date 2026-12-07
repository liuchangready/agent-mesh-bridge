import { test } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { spawn } from 'node:child_process';
import { getProcessBirthId, probeProcessIdentity } from '../bridge/platform';
import { MeshFileLock } from '../bridge/mesh-file-lock';
import { fixture, git, trace, waitForEvent, waitForTask } from './fixtures/mock-agent-e2e-fixture';

async function waitForFile(file: string, timeoutMs = 120_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!fs.existsSync(file) && Date.now() < deadline) await new Promise(resolve => setTimeout(resolve, 20));
  assert.ok(fs.existsSync(file), `Timed out waiting for ${file}`);
}

test('resident Bridge takes over after submitter exits and delivers three rounds', { timeout: 420_000 }, async t => {
  const f = await fixture(t, {
    rounds: 3, reviewerTailMs: 200, bootstrapProcessChurn: process.platform === 'win32', pauseAt: { bootstrap: true },
  }, true);
  const queued = await waitForTask(f.root, f.threadId, task => task.workspace?.dispatchAccepted === true);
  assert.equal(queued.status, 'queued');
  assert.equal(queued.execution?.run, undefined);
  assert.equal(trace(f.root).filter(entry => entry.kind === 'agent.start').length, 0);
  await f.closeSubmitter();
  fs.writeFileSync(f.residentGate, '');
  const running = await waitForTask(f.root, f.threadId, task => task.execution?.run?.state === 'active');
  assert.equal(running.execution?.run?.owner.pid, f.residentPid);
  assert.equal(running.execution?.purpose, 'bootstrap');
  // Let the controlled waiting agent proceed through bootstrap and delivery.
  const gate = await waitForEvent(f.root, 'agent.pause-ready', entry => entry.role === 'bootstrap');
  fs.writeFileSync(path.join(f.root, 'bootstrap-' + gate.round + '.release'), '');
  const task = await waitForTask(
    f.root,
    f.threadId,
    task => task.status === 'completed' && task.worktree?.integration?.phase === 'merged' && !task.execution?.run,
    process.platform === 'win32' ? 150_000 : 80_000,
  );
  const events = trace(f.root);
  const agents = events.filter(entry => entry.kind === 'agent.start');
  const workers = agents.filter(entry => entry.role === 'worker');
  const reviewers = agents.filter(entry => entry.role === 'reviewer');
  assert.equal(agents.filter(entry => entry.role === 'bootstrap').length, 1);
  assert.equal(events.filter(entry => entry.kind === 'bootstrap.confirmed').length, 1);
  if (process.platform === 'win32') {
    assert.ok(workers.every(entry => entry.jobId), 'every Windows developer run must register a Job');
    assert.equal(new Set(workers.map(entry => entry.jobId)).size, workers.length);
    const churn = events.find(entry => entry.kind === 'bootstrap.process-churn');
    assert.ok(churn?.backgroundPid);
    assert.equal(probeProcessIdentity(churn.backgroundPid), 'exited', 'background descendant outlived bootstrap Job');
  }
  assert.deepEqual(workers.map(entry => entry.round), [1, 2, 3]);
  assert.deepEqual(workers.map(entry => entry.resume), [false, true, true]);
  assert.equal(new Set(workers.map(entry => entry.sessionId)).size, 1);
  assert.equal(reviewers.length, 3);
  assert.ok(reviewers.every(entry => entry.resume && entry.sessionId === task.reviewerSessionId));
  assert.notEqual(task.reviewerSessionId, task.receiverSessionId);
  assert.ok(workers.every(entry => entry.model === 'model="mock-worker"'));
  assert.ok(reviewers.every(entry => entry.model === 'model="mock-reviewer"'));
  assert.equal(events.filter(entry => entry.kind === 'receiver.guards').length, 3);
  assert.deepEqual(events.filter(entry => entry.kind === 'reviewer.verdict').map(entry => entry.tool),
    ['request_rework', 'request_rework', 'approve_task']);
  for (const agent of workers.slice(1)) {
    const precedingReviewer = reviewers[workers.indexOf(agent) - 1];
    const closed = events.find(entry => entry.kind === 'process.close' && entry.launchId === precedingReviewer.launchId);
    assert.ok(closed && BigInt(closed.at) < BigInt(agent.at), 'Next worker started before the reviewer process closed');
  }
  assert.deepEqual(task.rounds.filter(round => round.type !== 'approval').map(round => round.round), [1, 2, 3]);
  assert.ok(task.rounds.filter(round => round.type !== 'approval').every(round => round.assessment?.success));
  for (const round of [1, 2, 3]) {
    const log = await f.resident.tool('get_reviewer_log', { threadId: f.threadId, round });
    assert.equal(log.available, true);
    assert.match(log.content, /"type":"thread.started"/);
  }
  assert.equal(task.worktree?.integration?.phase, 'merged');
  assert.equal(task.worktree?.validation?.result, 'passed');
  assert.ok(task.finalSummary);
  assert.equal(fs.readFileSync(path.join(f.repo, 'result.txt'), 'utf8'), 'round 3\n');
  assert.notEqual(git(f.repo, 'rev-parse', 'HEAD'), f.base);
  assert.equal(git(f.repo, 'status', '--porcelain'), '');
  const validation = fs.readFileSync(path.join(f.root, 'validation.jsonl'), 'utf8').trim().split('\n').map(line => JSON.parse(line));
  assert.deepEqual(validation.map(entry => entry.step), ['compile', 'test']);
  assert.ok(validation.every(entry => entry.cwd !== f.repo), 'Validation must use the combined validation worktree');
  assert.equal(fs.readdirSync(path.join(f.root, 'home', '.agent-mesh-bridge', 'threads')).filter(name => name.endsWith('.json')).length, 1);
  const summary = await f.resident.tool('get_task_summary', { threadId: f.threadId });
  assert.equal(summary.status, 'completed');
  assert.ok(summary.finalSummary);
  f.finish();
});

test('Windows native merge recovery lets an unrelated reviewer hand off rework and queue approval over stdio', {
  skip: process.platform !== 'win32', timeout: 240_000,
}, async t => {
  const owner = 'thread_unrelated_merge';
  let mergeLock: MeshFileLock;
  let release: (() => void) | undefined;
  const f = await fixture(t, { rounds: 2 }, false, async (storage, repo, base) => {
    const now = new Date().toISOString();
    const deliveryTarget = { branch: 'master', ref: 'refs/heads/master', repositoryPath: repo, checkoutPath: repo, baseCommit: base };
    const task = {
      threadId: owner, reviewFlow: 'dedicated', status: 'paused', currentRound: 1, createdAt: now, updatedAt: now,
      rounds: [], summary: {}, execution: {
        version: 2, phase: 'merge', revision: 1, generation: 1, operationId: 'active-merge-operation', round: 1,
      },
    };
    fs.writeFileSync(path.join(storage, 'threads', owner + '.json'), JSON.stringify(task));
    fs.writeFileSync(path.join(storage, 'delegation_threads.json'), JSON.stringify([task]));
    fs.mkdirSync(path.join(storage, 'executions'));
    fs.writeFileSync(path.join(storage, 'executions', owner + '.json'), JSON.stringify({
      threadId: owner, agent: 'merge-validation', pid: process.pid, childPid: process.pid,
    }));
    mergeLock = new MeshFileLock(path.join(storage, 'merge.lock'));
    release = await mergeLock.acquire(undefined, undefined, 5_000, true, true, {
      threadId: owner, runId: 'active-merge-run', operationId: task.execution.operationId, generation: 1, deliveryTarget,
    });
    assert.ok(release, 'the unrelated task owns a real native Windows merge lease');
    t.after(async () => { if (release) await mergeLock.releaseAndConfirm(release, 10_000); });
  });

  const approved = await waitForTask(f.root, f.threadId, task => task.status === 'queued' &&
    !task.execution?.run && (task.execution?.next?.phase ?? task.execution?.phase) === 'merge', 60_000);
  assert.ok(approved.worktree?.approvedCommit);
  assert.deepEqual(trace(f.root).filter(entry => entry.kind === 'reviewer.verdict').map(entry => entry.tool),
    ['request_rework', 'approve_task']);
  assert.deepEqual(trace(f.root).filter(entry => entry.kind === 'agent.start' && entry.role === 'worker').map(entry => entry.round), [1, 2]);
  assert.equal(git(f.repo, 'rev-parse', 'HEAD'), f.base);
  assert.equal(fs.existsSync(path.join(f.root, 'validation.jsonl')), false);

  assert.ok(await mergeLock!.releaseAndConfirm(release!, 10_000));
  release = undefined;

  // The outstanding validation registration also blocks a new merge after the native lease releases.
  const waiting = await f.resident.tool('get_thread_details', { threadId: f.threadId });
  assert.equal(waiting.status, 'queued');
  assert.equal(git(f.repo, 'rev-parse', 'HEAD'), f.base);
  fs.unlinkSync(path.join(f.storage, 'executions', owner + '.json'));

  const completed = await waitForTask(f.root, f.threadId, task => task.status === 'completed' &&
    task.worktree?.integration?.phase === 'merged' && !task.execution?.run, 120_000);
  assert.equal(completed.worktree?.validation?.result, 'passed');
  assert.equal(fs.readFileSync(path.join(f.repo, 'result.txt'), 'utf8'), 'round 2\n');
  f.finish();
});

test('Windows v2 receiver cannot forward over stdio after the CLI scrubs receiver markers', {
  skip: process.platform !== 'win32', timeout: 180_000,
}, async t => {
  const f = await fixture(t, { rounds: 1, scrubReceiverMcpEnv: true });
  const task = await waitForTask(f.root, f.threadId, task => task.status === 'completed' && !task.execution?.run, 120_000);
  const events = trace(f.root);
  assert.ok(events.some(entry => entry.kind === 'receiver.guards' && entry.threadId === f.threadId));
  assert.ok(events.some(entry => entry.kind === 'bootstrap.confirmed' && entry.threadId === f.threadId));
  assert.ok(events.some(entry => entry.kind === 'reviewer.verdict' && entry.tool === 'approve_task'));
  assert.equal(task.worktree?.integration?.phase, 'merged');
  const ledger = path.join(f.root, 'home', '.agent-mesh-bridge', 'threads');
  assert.deepEqual(fs.readdirSync(ledger).filter(name => name.endsWith('.json')), [`${f.threadId}.json`]);
  f.finish();
});

test('mock v2 pause/resume: same task, sessions and delivery through all four phases', { timeout: 360_000 }, async t => {
  const rounds = 2;
  const pauseAt = { bootstrap: true, develop: rounds, review: rounds, merge: true } as const;
  const f = await fixture(t, { rounds, pauseAt });
  const initialTask = await waitForTask(f.root, f.threadId, task => Boolean(task.worktree?.path));
  const worktree = initialTask.worktree?.path;
  assert.ok(worktree);
  let agentsBeforeMerge = 0;

  for (const phase of ['bootstrap', 'develop', 'review', 'merge'] as const) {
    const executionPhase = phase === 'bootstrap' ? 'review' : phase;
    const role = phase === 'develop' ? 'worker' : phase === 'review' ? 'reviewer' : phase;
    const pauseRound = pauseAt[phase];
    let heldValidation: { pid: number; birthId: string } | undefined;
    let gateEvent: any;

    if (phase === 'merge') {
      const mergeReady = path.join(f.root, 'merge.ready');
      await waitForFile(mergeReady);
      const gate = JSON.parse(fs.readFileSync(mergeReady, 'utf8'));
      const birthId = getProcessBirthId(gate.pid);
      assert.ok(birthId, 'the held validation child must have captured process identity');
      heldValidation = { pid: gate.pid, birthId };
      const events = trace(f.root);
      const agents = events.filter(entry => entry.kind === 'agent.start');
      agentsBeforeMerge = agents.length;
      const lastReviewer = agents.filter(entry => entry.role === 'reviewer').at(-1);
      assert.ok(lastReviewer);
      const closed = events.find(entry => entry.kind === 'process.close' && entry.launchId === lastReviewer.launchId);
      assert.ok(closed && BigInt(closed.at) < BigInt(gate.at), 'reviewer must exit before merge consumes its handoff');
    } else {
      gateEvent = await waitForEvent(f.root, 'agent.pause-ready', entry => entry.threadId === f.threadId && entry.role === role &&
        (pauseRound === true || entry.round === pauseRound));
    }

    const running = await waitForTask(f.root, f.threadId, task => task.execution?.run?.state === 'active' &&
      task.execution.phase === executionPhase && (gateEvent ? task.execution.run.id === gateEvent.runId : task.status === 'merging'));
    assert.equal(running.execution?.version, 2, `${phase} must use admitted production v2 execution`);
    assert.ok(running.execution.run?.id);
    const oldRunId = running.execution.run.id;
    const round = running.execution.round;
    if (typeof pauseRound === 'number') assert.equal(round, pauseRound, `${phase} must pause in the selected round`);
    assert.equal(running.threadId, f.threadId);
    assert.equal(running.worktree?.path, worktree);

    const pauseStarted = performance.now();
    const pausedByMcp = await f.client.tool('pause_task', { threadId: f.threadId, reason: `E2E pause at ${phase}` });
    const pauseResponseMs = performance.now() - pauseStarted;
    assert.ok(['PAUSED', 'STOPPING'].includes(pausedByMcp.status), JSON.stringify(pausedByMcp));
    const paused = await waitForTask(f.root, f.threadId, task => task.status === 'paused' && !task.execution?.run,
      phase === 'merge' ? 30_000 : undefined);
    t.diagnostic(`${phase} pause: MCP ${pauseResponseMs.toFixed(0)}ms, settled ${(performance.now() - pauseStarted).toFixed(0)}ms`);
    assert.equal(paused.execution?.phase, executionPhase, `pause must preserve ${phase}`);
    assert.equal(paused.execution?.round, round, 'pause must preserve the round');
    if (heldValidation) assert.equal(probeProcessIdentity(heldValidation.pid, heldValidation.birthId), 'exited', 'pause must stop the held validation child');
    if (phase === 'merge' && process.platform === 'win32') {
      assert.equal(running.execution.run.owner.pid, f.residentPid);
      assert.notEqual(running.execution.run.owner.pid, f.client.child.pid);
      const native = running.execution.run.mergeLockHelper?.native;
      assert.ok(native, 'merge validation must run inside the resident native Job');
      const receipt = JSON.parse(fs.readFileSync(native.statePath, 'utf8'));
      assert.equal(receipt.state, 'released');
      assert.equal(receipt.releaseProof?.run?.runId, oldRunId);
      assert.equal(receipt.releaseProof?.subtreeExitConfirmed, true);
      assert.equal(receipt.releaseProof?.activeProcesses, 0);
    }
    if (gateEvent) {
      assert.ok(gateEvent.launchId);
      await waitForEvent(f.root, 'process.close', entry => entry.launchId === gateEvent.launchId);
    }

    const [resumed, resumeResult] = await Promise.all([
      waitForTask(f.root, f.threadId, task => Boolean(task.execution?.run && task.execution.run.id !== oldRunId), 60_000),
      f.client.tool('resume_task', { threadId: f.threadId }),
    ]);
    assert.ok(resumeResult, `resume_task must respond through real MCP during ${phase}`);
    assert.equal(resumed.execution?.version, 2);
    assert.ok(resumed.execution.run?.id);
    assert.notEqual(resumed.execution.run.id, oldRunId, 'resume must use a unique v2 run ID');
    assert.equal(resumed.execution.phase, executionPhase);
    assert.equal(resumed.execution.round, round);
    assert.equal(resumed.execution.purpose, running.execution.purpose);
    assert.equal(resumed.threadId, f.threadId);
    assert.equal(resumed.worktree?.path, worktree);

    if (phase === 'merge') continue;
    const agent = await waitForEvent(f.root, 'agent.start', entry => entry.threadId === f.threadId &&
      entry.runId === resumed.execution?.run?.id && entry.role === role);
    if (phase === 'bootstrap') {
      if (paused.reviewerSessionCaptured) {
        assert.equal(agent.sessionId, paused.reviewerSessionId);
      } else {
        const prompt = await waitForEvent(f.root, 'bootstrap.prompt', entry => entry.launchId === agent.launchId);
        assert.ok(gateEvent.bootstrapToken);
        assert.equal(prompt.bootstrapToken, gateEvent.bootstrapToken, 'uncaptured bootstrap retries must carry the original credential token');
      }
    } else if (phase === 'develop') {
      assert.ok(paused.receiverSessionCaptured && paused.receiverSessionId, 'round 2 starts with the captured developer session');
      assert.equal(agent.sessionId, paused.receiverSessionId);
    } else {
      assert.ok(paused.reviewerSessionCaptured && paused.reviewerSessionId, 'review starts with the captured reviewer session');
      assert.equal(agent.sessionId, paused.reviewerSessionId);
      const verdict = await waitForEvent(f.root, 'reviewer.verdict', entry => entry.launchId === agent.launchId);
      assert.equal(verdict.tool, 'approve_task');
    }
  }

  const finalTask = await waitForTask(f.root, f.threadId, task => task.status === 'completed' && task.worktree?.integration?.phase === 'merged' && !task.execution?.run, 300_000);
  assert.equal(finalTask.threadId, f.threadId);
  assert.equal(finalTask.worktree?.path, worktree);
  assert.equal(finalTask.worktree?.deliveryTarget?.ref, 'refs/heads/master');
  assert.equal(finalTask.execution?.version, 2);
  assert.equal(finalTask.worktree?.validation?.result, 'passed');
  const agents = trace(f.root).filter(entry => entry.kind === 'agent.start');
  assert.equal(agents.length, agentsBeforeMerge, 'merge resume must not launch another agent');
  assert.ok(finalTask.receiverSessionId && finalTask.reviewerSessionId);
  assert.ok(agents.filter(entry => entry.role === 'worker').every(entry => entry.sessionId === finalTask.receiverSessionId));
  assert.ok(agents.filter(entry => entry.role === 'reviewer').every(entry => entry.sessionId === finalTask.reviewerSessionId));
  assert.equal(git(f.repo, 'rev-parse', 'HEAD'), finalTask.worktree?.integration?.targetCommit);
  assert.equal(fs.readFileSync(path.join(f.repo, 'result.txt'), 'utf8'), `round ${rounds}\n`);
  assert.equal(git(f.repo, 'status', '--porcelain'), '');
  f.finish();
});

test('Windows Job emits an exit receipt when the controller process exits', { skip: process.platform !== 'win32', timeout: 20_000 }, async () => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'amb-job-owner-exit-'));
  const platform = path.resolve(__dirname, '../bridge/platform.js');
  const jobs = path.resolve(__dirname, '../bridge/windows-job.js');
  const work = [
    "const child = require('node:child_process').spawn(process.execPath, ['-e', 'setInterval(() => {}, 1000)'], { detached: true, stdio: 'ignore' });",
    "child.unref();",
    "require('node:fs').writeFileSync(process.argv[1], JSON.stringify([process.pid, child.pid]));",
    "setInterval(() => {}, 1000);",
  ].join('\n');
  const ownerScript = [
    "const fs = require('node:fs'), path = require('node:path');",
    "const [platform, jobs, root, work] = process.argv.slice(1);",
    "const { getProcessBirthId } = require(platform);",
    "const { spawnWindowsJob, startWindowsJob, windowsJobOf } = require(jobs);",
    "const pids = path.join(root, 'pids.json');",
    "const child = spawnWindowsJob(process.execPath, ['-e', work, pids], { stdio: 'ignore', windowsHide: true }, root, getProcessBirthId(process.pid));",
    "fs.writeFileSync(path.join(root, 'job.json'), JSON.stringify(windowsJobOf(child)));",
    "startWindowsJob(child);",
    "setInterval(() => { if (fs.existsSync(pids)) process.exit(0); }, 20);",
    "setTimeout(() => process.exit(1), 10000).unref();",
  ].join('\n');
  const owner = spawn(process.execPath, ['-e', ownerScript, platform, jobs, root, work], { stdio: 'ignore', windowsHide: true });
  const code = await new Promise<number | null>((resolve, reject) => {
    owner.once('error', reject);
    owner.once('close', (exitCode) => resolve(exitCode));
  });
  assert.equal(code, 0, root);
  const job = JSON.parse(fs.readFileSync(path.join(root, 'job.json'), 'utf8'));
  await waitForFile(job.prefix + '.done', 8_000);
  const pids: number[] = JSON.parse(fs.readFileSync(path.join(root, 'pids.json'), 'utf8'));
  assert.equal(pids.length, 2);
  assert.ok(pids.every(pid => probeProcessIdentity(pid) === 'exited'), root);
  const realRoot = fs.realpathSync.native(root);
  const temp = fs.realpathSync.native(os.tmpdir()) + path.sep;
  assert.ok(realRoot.startsWith(temp) && path.basename(realRoot).startsWith('amb-job-owner-exit-'));
  fs.rmSync(realRoot, { recursive: true, force: true, maxRetries: 5, retryDelay: 100 });
});
