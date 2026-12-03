import { test, describe } from 'node:test';
import * as assert from 'node:assert';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { CallbackManager } from '../bridge/callback-manager';
import { AgentDetector } from '../bridge/agent-detector';
import { AutonomousRunner } from '../bridge/autonomous-runner';
import { DelegationRound } from '../bridge/types';
import { readReviewerLogTail, reviewerBootstrapLogPath, statReviewerLog } from '../bridge/reviewer-log';
import { confirmReviewerBootstrapTask, writeReviewerBootstrapToken } from '../bridge/reviewer-bootstrap';
import { createThread, setupFixture } from './unified-execution-fixture';

const completedRound: DelegationRound = {
  round: 1,
  type: 'initial',
  prompt: 'Implement the composition',
  status: 'completed',
  durationMs: 1000,
  timestamp: '2026-10-20T04:30:26.662Z',
  output: 'receiver report',
};

describe('Reviewer stream capture', () => {
  test('streams V2 reviewer output to the task log before the reviewer exits', async (t) => {
    const artifactDir = fs.mkdtempSync(path.join(os.tmpdir(), 'v2-review-log-'));
    t.after(() => fs.rmSync(artifactDir, { recursive: true, force: true }));
    const thread = createThread('thread_v2_live_reviewer_log', 'review');
    thread.status = 'reviewing';
    thread.artifactDir = artifactDir;
    const execution = thread.execution!;
    const identity = {
      runId: 'review-run', operationId: execution.operationId, generation: execution.generation,
      phase: 'review', round: 1, role: 'reviewer',
    } as const;
    execution.run = {
      id: identity.runId, owner: { pid: process.pid }, state: 'active', step: 'executing',
      startedAt: thread.createdAt, role: 'reviewer',
    };

    const detector = new AgentDetector();
    const runner = new AutonomousRunner(detector);
    const manager = new CallbackManager(detector);
    manager.setAutonomousRunner(runner);
    runner.execute = async (options) => {
      assert.equal(options.extraEnv?.MESH_REVIEW_SESSION_ID, thread.reviewerSessionId);
      assert.equal(options.extraEnv?.MESH_REVIEW_RUN_ID, identity.runId);
      options.onStdoutChunk?.('reviewer stdout\n');
      options.onStderrChunk?.('reviewer stderr\n');
      const live = readReviewerLogTail(thread.threadId, 1, { artifactDir });
      assert.match(live?.content || '', /reviewer stdout\nreviewer stderr/);
      return { exitCode: 7, stdout: '', stderr: '', extractedOutput: '', durationMs: 0 };
    };

    const outcome = await manager.launchReviewer(thread, completedRound, undefined, identity);
    assert.strictEqual(outcome.exitCode, 7);
    assert.match(readReviewerLogTail(thread.threadId, 1, { artifactDir })?.content || '', /\[exit\] code=7/);
  });

  test('writes bootstrap output separately and redacts the one-time credential', async (t) => {
    const artifactDir = fs.mkdtempSync(path.join(os.tmpdir(), 'v2-bootstrap-log-'));
    t.after(() => fs.rmSync(artifactDir, { recursive: true, force: true }));
    const thread = createThread('thread_v2_bootstrap_log', 'review');
    thread.artifactDir = artifactDir;
    thread.reviewBootstrap = { phase: 'pending', attempts: 1 };
    const token = 'a7bb1630-2925-4e9e-aa7c-b560da4c06f1';
    assert.ok(writeReviewerBootstrapToken({
      threadId: thread.threadId, token, agent: thread.initiatorAgent, createdAt: thread.createdAt,
    }, artifactDir, artifactDir));

    const detector = new AgentDetector();
    const runner = new AutonomousRunner(detector);
    const manager = new CallbackManager(detector, artifactDir);
    manager.setAutonomousRunner(runner);
    runner.execute = async () => ({
      exitCode: 1, stdout: `tool arguments ${token}`, stderr: `warning ${token}`, extractedOutput: '', durationMs: 0,
    });

    const execution = thread.execution!;
    const identity = {
      runId: 'bootstrap-run', operationId: execution.operationId, generation: execution.generation,
      phase: 'review', round: execution.round, role: 'reviewer',
    } as const;
    execution.run = {
      id: identity.runId, owner: { pid: process.pid }, state: 'active', step: 'executing',
      startedAt: thread.createdAt, role: 'reviewer',
    };
    assert.strictEqual((await manager.launchReviewerBootstrap(thread, undefined, identity)).confirmed, false);
    const log = reviewerBootstrapLogPath(thread.threadId, undefined, artifactDir);
    const content = fs.readFileSync(log, 'utf8');
    assert.match(content, /tool arguments \[redacted\]/);
    assert.match(content, /warning \[redacted\]/);
    assert.match(content, /\[exit\] code=1/);
    assert.ok(!content.includes(token));
    assert.ok(!statReviewerLog(thread.threadId, 1, undefined, artifactDir).exists);
  });

  test('bootstrap completion reuses the already captured and bound reviewer session', async t => {
    const fixture = await setupFixture({ useFastLock: true });
    t.after(() => fixture.cleanup());
    const { store, runner, callbackManager } = fixture;
    const thread = createThread('thread_already_captured_bootstrap', 'review');
    thread.artifactDir = path.join(fixture.dir, 'artifacts');
    thread.reviewBootstrap = { phase: 'pending', attempts: 1 };
    const execution = thread.execution!;
    execution.purpose = 'bootstrap';
    const identity = {
      runId: 'bootstrap-run', operationId: execution.operationId, generation: execution.generation,
      phase: 'review', round: execution.round, role: 'reviewer',
    } as const;
    execution.run = {
      id: identity.runId, owner: { pid: process.pid }, state: 'active', step: 'executing',
      startedAt: thread.createdAt, role: 'reviewer',
    };
    fixture.addRunnableThread(thread);
    const token = 'bootstrap-credential';
    assert.ok(writeReviewerBootstrapToken({
      threadId: thread.threadId, token, agent: thread.initiatorAgent, createdAt: thread.createdAt,
    }, fixture.dir, thread.artifactDir));

    let confirmedRevision: number | undefined;
    runner.setOnExecute(async () => {
      const confirmed = await confirmReviewerBootstrapTask(store, thread.threadId, { token }, fixture.dir);
      confirmedRevision = confirmed.execution!.revision;
      return { actualSessionId: thread.reviewerSessionId };
    });
    const outcome = await callbackManager.launchReviewerBootstrap(thread, undefined, identity);
    assert.deepStrictEqual(outcome, { confirmed: true });
    assert.strictEqual(store.reloadTask(thread.threadId)!.execution!.revision, confirmedRevision);
  });
});
