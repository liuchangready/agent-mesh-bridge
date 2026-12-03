import { testWorkspace } from './workspace-fixture';
import { test, describe, before, beforeEach, afterEach, after } from 'node:test';
import * as assert from 'node:assert';
import * as fs from 'fs';
import * as path from 'path';
import * as os from 'os';
import * as crypto from 'crypto';
import { spawn, spawnSync } from 'child_process';

const isolatedHome = fs.mkdtempSync(path.join(os.tmpdir(), 'agent-bridge-mcp-home-'));
process.env.USERPROFILE = isolatedHome;
process.env.HOME = isolatedHome;
const gitExe = process.env.MESH_GIT_PATH || (process.platform === 'win32' ? 'D:\\Git\\cmd\\git.exe' : 'git');
process.env.MESH_GIT_PATH = gitExe;
let originalCwd = process.cwd();

function initGitRepo(root: string): void {
  const run = (...args: string[]) => {
    const result = spawnSync(gitExe, args, { cwd: root, encoding: 'utf8', windowsHide: true });
    if (result.status !== 0) throw new Error(result.stderr || `git ${args.join(' ')} failed`);
  };
  run('init', '-b', 'test/source');
  run('config', 'user.name', 'Mesh Test');
  run('config', 'user.email', 'mesh-test@example.test');
  run('commit', '--allow-empty', '-m', 'base');
}

import { TaskStore } from '../bridge/task-store';
import { createThread, makeBootstrapExecution } from './unified-execution-fixture';
import { AgentDetector } from '../bridge/agent-detector';
import { ActiveAgentResolver } from '../bridge/active-agent-resolver';
import { AutonomousRunner } from '../bridge/autonomous-runner';
import { CallbackManager } from '../bridge/callback-manager';
import { AsyncDispatcher } from '../bridge/async-dispatcher';
import { ReworkController } from '../bridge/rework-controller';
import { MCPServer } from '../bridge/mcp-server';
import { TaskExecutionRegistry } from '../bridge/task-execution-registry';
import { ExecutionController } from '../bridge/execution-controller';
import * as platform from '../bridge/platform';
import { getProcessBirthId, probeProcessIdentity } from '../bridge/platform';
import { registerRunChildV2 } from '../bridge/process-binding';
import { meshTargetMergeLockPath, resolveGitMergeLockIdentity } from '../bridge/mesh-file-lock';
import { seedTestMergeLockProtocol } from './merge-lock-fixture';
import { MeshFileLock } from '../bridge/mesh-file-lock';
import { roundOutputArchivePath } from '../bridge/round-log';
import {
  getBridgeHome,
  invalidateConfiguredModelCache,
  saveModelDefaults,
} from '../bridge/model-catalog';
import {
  clearReviewerBootstrapToken,
  readReviewerBootstrapToken,
  writeReviewerBootstrapToken,
} from '../bridge/reviewer-bootstrap';
import { DelegationRound } from '../bridge/types';
import type { CutoverBlocker } from '../bridge/shutdown-preflight';
import { createTaskWorktree, gitOutput, resolveGitRepository } from '../bridge/git-worktree';
import { WindowWorkspace, WorkspaceRegistry, physicalDirectory } from '../bridge/workspace';

const { createBridgeHost } = require('../../bin/agent-bridge-mcp.cjs') as { createBridgeHost: (options?: any) => any };

function configureCodexReviewerFixture(): void {
  const home = getBridgeHome();
  saveModelDefaults({ codex: 'gpt-6-flash' }, home, { initiatorModels: { codex: 'gpt-6-pro' } });
  invalidateConfiguredModelCache();
}

describe('MCPServer Protocol Tests', () => {
  const repositoryTemplate = path.join(isolatedHome, 'repository-template');
  let tempDir: string;
  let taskStore: TaskStore;
  let detector: AgentDetector;
  let resolver: ActiveAgentResolver;
  let runner: AutonomousRunner;
  let callbackManager: CallbackManager;
  let dispatcher: AsyncDispatcher;
  let reworkController: ReworkController;
  let mcpServer: MCPServer;
  let savedReceiverEnv: string | undefined;
  let savedThreadIdEnv: string | undefined;

  before(() => {
    fs.mkdirSync(repositoryTemplate);
    initGitRepo(repositoryTemplate);
  });

  after(() => {
    fs.rmSync(repositoryTemplate, { recursive: true, force: true });
  });

  beforeEach(() => {
    savedReceiverEnv = process.env.MESH_TASK_RECEIVER;
    savedThreadIdEnv = process.env.MESH_TASK_THREAD_ID;
    delete process.env.MESH_TASK_RECEIVER;
    delete process.env.MESH_TASK_THREAD_ID;
    saveModelDefaults({}, getBridgeHome(), { initiatorModels: {} });
    invalidateConfiguredModelCache();
    tempDir = fs.mkdtempSync(path.join(os.tmpdir(), 'agent-bridge-mcp-test-'));
    const workspace = path.join(tempDir, 'repo');
    fs.cpSync(repositoryTemplate, workspace, { recursive: true });
    originalCwd = process.cwd();
    process.chdir(workspace);
    taskStore = new TaskStore(tempDir);
    detector = new AgentDetector();
    resolver = new ActiveAgentResolver(detector);
    runner = new AutonomousRunner(detector);
    // Never spawn a real agent from a protocol test.
    runner.execute = async () => ({
      exitCode: 0,
      stdout: 'ok',
      stderr: '',
      extractedOutput: 'ok',
      durationMs: 1,
    });
    callbackManager = new CallbackManager(detector);
    callbackManager.notifyReviewer = async () => true;
    // Never spawn a real caller CLI from a protocol test.
    dispatcher = new AsyncDispatcher(taskStore, resolver);
    reworkController = new ReworkController(taskStore, callbackManager);
    mcpServer = new MCPServer(dispatcher, reworkController, taskStore, detector, resolver, runner);
  });

  afterEach(() => {
    if (savedReceiverEnv !== undefined) {
      process.env.MESH_TASK_RECEIVER = savedReceiverEnv;
    } else {
      delete process.env.MESH_TASK_RECEIVER;
    }
    if (savedThreadIdEnv !== undefined) {
      process.env.MESH_TASK_THREAD_ID = savedThreadIdEnv;
    } else {
      delete process.env.MESH_TASK_THREAD_ID;
    }
    process.chdir(originalCwd);
    taskStore.dispose();
    try {
      fs.rmSync(tempDir, { recursive: true, force: true });
    } catch {}
  });

  test('independent MCP host dispatches v2 through bootstrap, rework, approval, and merge after child exit', async () => {
    reworkController.dispose();
    taskStore.dispose();
    const taskLockTails = new Map<string, Promise<void>>();
    taskStore = new TaskStore(tempDir, { lockFactory: (lockPath) => ({
      acquire: async () => {
        const key = path.resolve(lockPath);
        const previous = taskLockTails.get(key) || Promise.resolve();
        let releaseNext!: () => void;
        const next = new Promise<void>((resolve) => { releaseNext = resolve; });
        taskLockTails.set(key, next);
        await previous;
        let released = false;
        return () => {
          if (released) return;
          released = true;
          releaseNext();
          if (taskLockTails.get(key) === next) taskLockTails.delete(key);
        };
      },
      dispose: () => undefined,
    }) });
    const registry = new TaskExecutionRegistry(tempDir);
    callbackManager.setTaskStore(taskStore);
    callbackManager.setAutonomousRunner(runner);
    const host = createBridgeHost({ taskStore, detector, resolver, runner, callbackManager, registry,
      v2StartupAdmission: { ready: true, blockers: [] },
      executionControllerOptions: { storageDir: tempDir, standingScanIntervalMs: 0 } });
    dispatcher = host.dispatcher;
    reworkController = host.reworkController;
    mcpServer = host.server;
    assert.equal(host.executionController.ownsRuns, false);
    host.executionController.dispose();
    const controller = new ExecutionController(taskStore, runner, callbackManager, reworkController.getMergeCoordinator(),
      registry, { storageDir: tempDir, standingScanIntervalMs: 0, streamSyncIntervalMs: 60_000 });
    const residentWindow = new WindowWorkspace(tempDir, [process.cwd()]);
    residentWindow.advertiseExecutionOwner();
    const mergeActiveMarker = path.join(tempDir, 'merge-helper-active');
    const mergeReleaseMarker = path.join(tempDir, 'merge-helper-release');
    const validationDir = path.join(process.cwd(), '.agent-mesh-bridge');
    fs.mkdirSync(validationDir, { recursive: true });
    fs.writeFileSync(path.join(validationDir, 'validate.json'), JSON.stringify({
      commands: [{ command: process.execPath, args: ['-e', `const fs=require('fs');const p=${JSON.stringify(mergeActiveMarker)};const r=${JSON.stringify(mergeReleaseMarker)};fs.writeFileSync(p,'active');const t=setInterval(()=>{if(fs.existsSync(r)){clearInterval(t);try{fs.unlinkSync(p)}catch{};process.exit(0)}},20)`], label: 'fixture validation' }],
    }), 'utf8');
    const fixtureValidationCommit = spawnSync(gitExe, ['add', '.agent-mesh-bridge/validate.json'], { cwd: process.cwd(), encoding: 'utf8', windowsHide: true });
    assert.equal(fixtureValidationCommit.status, 0, fixtureValidationCommit.stderr);
    const fixtureBaselineCommit = spawnSync(gitExe, ['commit', '-m', 'declare isolated merge validation'], { cwd: process.cwd(), encoding: 'utf8', windowsHide: true });
    assert.equal(fixtureBaselineCommit.status, 0, fixtureBaselineCommit.stderr);
    const previousReviewSession = process.env.MESH_REVIEW_SESSION_ID;
    const previousReviewRun = process.env.MESH_REVIEW_RUN_ID;
    const previousMergeProtocol = process.env.MESH_MERGE_LOCK_PROTOCOL;
    seedTestMergeLockProtocol(tempDir);
    process.env.MESH_MERGE_LOCK_PROTOCOL = 'repo-ref-v1';
    let bootstrapStage = 'not_started';
    let residentScan: NodeJS.Timeout | undefined;
    let residentScanError: unknown;
    const processEvents: Array<{ at: number; event: string; pid?: number; detail?: string }> = [];
    const recordProcessEvent = (event: string, pid?: number, detail?: string) => processEvents.push({ at: Date.now(), event, pid, detail });
    const originalTransitionExecution = taskStore.transitionExecution.bind(taskStore);
    taskStore.transitionExecution = (async (threadId: string, expectedRevision: number, change: (thread: any) => void) => {
      const startedAt = Date.now();
      recordProcessEvent('task_cas_begin', undefined, `rev=${expectedRevision}`);
      try {
        const result = await originalTransitionExecution(threadId, expectedRevision, change);
        recordProcessEvent('task_cas_ack', undefined, `rev=${result.execution?.revision};elapsed=${Date.now() - startedAt}`);
        return result;
      } catch (error: any) {
        recordProcessEvent('task_cas_rejected', undefined, `rev=${expectedRevision};elapsed=${Date.now() - startedAt};error=${error?.message || error}`);
        throw error;
      }
    }) as any;
    const controlledChildren = new Set<{ child: any; pid: number; birthId: string; closed: Promise<void>; isClosed: () => boolean }>();
    const rpc = async (name: string, args: any) => {
      const response = await mcpServer.handleRpcMessage({ jsonrpc: '2.0', id: crypto.randomUUID(), method: 'tools/call', params: { name, arguments: args } });
      if (response?.error) throw new Error(response.error.message);
      if (response?.result?.isError) throw new Error(response.result.content?.[0]?.text || `${name} failed`);
      return JSON.parse(response.result.content[0].text);
    };
    const waitFor = async (predicate: () => boolean, label: string, timeoutMs = 30_000) => {
      const deadline = Date.now() + timeoutMs;
      while (Date.now() < deadline) {
        if (residentScanError) throw residentScanError;
        taskStore.loadFromDisk();
        if (predicate()) return;
        await new Promise((resolve) => setTimeout(resolve, 20));
      }
      throw new Error(`Timed out waiting for ${label}; state=${JSON.stringify({ calls: { bootstrapSeen, bootstrapStage, developerCalls, reviewCalls }, processEvents, tasks: taskStore.getAllTasks().map((task) => ({ id: task.threadId, status: task.status, phase: task.execution?.phase, run: task.execution?.run, next: task.execution?.next, queue: task.execution?.queue, lastOutcome: task.execution?.lastOutcome, failure: task.failure, bootstrap: task.reviewBootstrap })) })}`);
    };
    const controlledChild = async (onChildPid?: (pid: number | undefined, child?: any, birthId?: string) => void, duringAlive?: (pid: number) => Promise<void>) => {
      const child = spawn(process.execPath, ['-e', 'setInterval(()=>{},1000)'], { stdio: ['ignore', 'ignore', 'ignore'], windowsHide: true });
      let isClosed = false;
      let resolveClosed!: () => void;
      const closed = new Promise<void>((resolve) => { resolveClosed = resolve; });
      child.once('close', () => { isClosed = true; recordProcessEvent('child_close', child.pid); resolveClosed(); });
      const childRecord: { child: any; pid: number; birthId: string; closed: Promise<void>; isClosed: () => boolean } = { child, pid: 0, birthId: '', closed, isClosed: () => isClosed };
      try {
        await new Promise<void>((resolve, reject) => { child.once('error', reject); child.once('spawn', resolve); });
        const pid = child.pid;
        const birthId = pid ? getProcessBirthId(pid) : undefined;
        if (!pid || !birthId) throw new Error('Controlled subprocess identity was not observable after spawn.');
        childRecord.pid = pid;
        childRecord.birthId = birthId;
        controlledChildren.add(childRecord);
        recordProcessEvent('child_spawned', pid, birthId);
        recordProcessEvent('child_binding_begin', pid, birthId);
        await onChildPid?.(pid, child, birthId);
        recordProcessEvent('child_binding_ack', pid, birthId);
        await duringAlive?.(pid);
        recordProcessEvent('child_stop_requested', pid, birthId);
        if (!isClosed) child.kill('SIGKILL');
        await Promise.race([closed, new Promise<never>((_resolve, reject) => setTimeout(() => reject(new Error(`Controlled child ${pid}/${birthId} did not emit close.`)), 5000))]);
        recordProcessEvent('child_close_confirmed', pid, `${birthId};probe=${probeProcessIdentity(pid, birthId)}`);
        if (probeProcessIdentity(pid, birthId) !== 'exited') throw new Error(`Controlled child ${pid}/${birthId} emitted close but its identity is not confirmed exited.`);
        recordProcessEvent('child_exit_callback_begin', pid, birthId);
        await onChildPid?.(undefined);
        recordProcessEvent('child_exit_callback_ack', pid, birthId);
      } finally {
        if (!isClosed) {
          recordProcessEvent('child_failure_cleanup', child.pid);
          try { child.kill('SIGKILL'); } catch {}
          await Promise.race([closed, new Promise((resolve) => setTimeout(resolve, 5000))]);
        }
        if (isClosed) controlledChildren.delete(childRecord);
      }
    };
    let bootstrapSeen = false;
    let developerCalls = 0;
    let reworkPrompt = '';
    let reviewCalls = 0;
    let requesterSessionUsed = false;
    try {
      runner.execute = async (options: any) => {
        if (!bootstrapSeen) {
          bootstrapSeen = true;
          bootstrapStage = 'loading_token';
          const task = taskStore.getTask(options.taskThreadId)!;
          const credential = readReviewerBootstrapToken(task.threadId, tempDir, task.artifactDir)!;
          bootstrapStage = 'child_started';
          await controlledChild(options.onChildPid, async () => { bootstrapStage = 'confirming'; await rpc('dispatch_task', { reviewBootstrap: { threadId: task.threadId, token: credential.token } }); bootstrapStage = 'confirmed'; });
          bootstrapStage = 'child_exited';
          return { exitCode: 0, stdout: 'reviewer ready', stderr: '', extractedOutput: 'reviewer ready', actualSessionId: 'reviewer-session-fixed', durationMs: 1 };
        }
        bootstrapStage = 'business_runner';
        developerCalls++;
        if (developerCalls === 2) reworkPrompt = options.prompt;
        recordProcessEvent('developer_runner_start', undefined, `round=${developerCalls}`);
        fs.writeFileSync(path.join(options.cwd, `round-${developerCalls}.txt`), `work ${developerCalls}\n`);
        await controlledChild(options.onChildPid);
        return {
          exitCode: 0, stdout: `developer output ${developerCalls}`, stderr: '',
          extractedOutput: `developer output ${developerCalls}`, actualSessionId: 'developer-session-fixed', durationMs: 1,
          assessment: { success: true, exitCode: 0, stream: { hasActualOutput: true, chunkCount: 1, stdoutBytes: 12, stderrBytes: 0, continuous: true, gapExceeded: false, maxGapMs: 0, gapThresholdMs: 60_000 } },
        } as any;
      };
      callbackManager.launchReviewer = (async (thread: any, _round: any, onChildPid: any) => {
        reviewCalls++;
        recordProcessEvent('reviewer_runner_start', undefined, `review=${reviewCalls}`);
        const reviewer = thread.reviewerSessionId;
        assert.equal(reviewer, 'reviewer-session-fixed');
        assert.notEqual(reviewer, thread.requesterSessionId);
        requesterSessionUsed ||= reviewer === thread.callerSessionId && reviewer !== 'reviewer-session-fixed';
        process.env.MESH_REVIEW_SESSION_ID = reviewer;
        const doReview = async (pid: number) => {
          process.env.MESH_REVIEW_RUN_ID = taskStore.getTask(thread.threadId)!.execution!.run!.id;
          if (reviewCalls === 1) {
            const requestRework = () => rpc('request_rework', {
              threadId: thread.threadId, feedback: 'add a second change', callerSessionId: reviewer,
            });
            delete process.env.MESH_REVIEW_SESSION_ID;
            await assert.rejects(requestRework, /runRole=reviewer runState=active .*reviewerSessionCaptured=true MESH_REVIEW_SESSION_ID=missing/);
            const wrongSession = 'unrelated-reviewer-session';
            process.env.MESH_REVIEW_SESSION_ID = wrongSession;
            await assert.rejects(requestRework, (error: Error) => {
              assert.match(error.message, /MESH_REVIEW_SESSION_ID=mismatch/);
              assert.ok(!error.message.includes(wrongSession) && !error.message.includes(reviewer));
              return true;
            });
            assert.equal(taskStore.getTask(thread.threadId)?.execution?.next, undefined);
            process.env.MESH_REVIEW_SESSION_ID = reviewer;
            await rpc('request_rework', { threadId: thread.threadId, feedback: 'add a second change' });
            recordProcessEvent('rework_decision_persisted', pid);
          const handed = taskStore.getTask(thread.threadId)!;
          assert.equal(handed.execution?.next?.phase, 'develop', 'review decision and next phase are durable together');
          assert.equal(handed.execution?.run?.role, 'reviewer', 'reviewer run remains until its controlled child exits');
          assert.equal(developerCalls, 1, 'next is not consumed while the reviewer child is alive');
          } else {
            await rpc('approve_task', { threadId: thread.threadId, remarks: 'accepted' });
            recordProcessEvent('approve_decision_persisted', pid);
          const handed = taskStore.getTask(thread.threadId)!;
          assert.equal(handed.execution?.next?.phase, 'merge', 'approval and merge handoff are durable together');
          assert.equal(handed.execution?.run?.role, 'reviewer', 'approved reviewer run remains until its child exits');
          }
        };
        await controlledChild(onChildPid, doReview);
        return { success: false, exitCode: 17, error: 'controlled reviewer tail exits nonzero after durable decision' };
      }) as any;

      const dispatched = await rpc('dispatch_task', {
        workspaceRoot: process.cwd(), targetAgent: 'claude_code', initiatorAgent: 'codex',
        title: 'Independent MCP v2 lifecycle', prompt: 'Implement the fixture change',
      });
      const threadId = dispatched.threadId;
      assert.equal(dispatched.status, 'QUEUED');
      assert.equal(taskStore.getTask(threadId)?.execution?.run, undefined);
      assert.equal(taskStore.getTask(threadId)?.execution?.version, 2, 'formal independent MCP dispatch creates v2');
      const targetAdvance = spawnSync(gitExe, ['commit', '--allow-empty', '-m', 'advance delivery target for merge fixture'], { cwd: process.cwd(), encoding: 'utf8', windowsHide: true });
      assert.equal(targetAdvance.status, 0, targetAdvance.stderr || 'could not advance temporary delivery target');
      await controller.scanAndDrain();
      // The resident host keeps scanning when a bounded merge lock attempt leaves work queued.
      residentScan = setInterval(() => {
        void controller.scanAndDrain().catch(error => { residentScanError ??= error; });
      }, 5_000);
      residentScan.unref();
      await waitFor(() => developerCalls >= 1, 'first developer launch after bootstrap exit ACK');
      await waitFor(() => reviewCalls >= 1, 'reviewer launch after first developer exit ACK');
      await waitFor(() => processEvents.some((event) => event.event === 'rework_decision_persisted'), 'durable rework decision');
      const firstReworkPid = processEvents.find((event) => event.event === 'rework_decision_persisted')?.pid;
      assert.ok(firstReworkPid, 'the rework decision must be tied to its real reviewer child');
      await waitFor(() => processEvents.some((event) => event.event === 'child_exit_callback_ack' && event.pid === firstReworkPid), 'reviewer child close and run exit ACK');
      await waitFor(() => developerCalls >= 2, 'next consumption after reviewer exit ACK');
      assert.doesNotMatch(reworkPrompt, /context_compaction|胶囊/);
      await waitFor(() => reviewCalls >= 2, 'second review');
      await waitFor(() => fs.existsSync(mergeActiveMarker), 'merge helper child to hold the target merge lock', 90_000);
      const mergeRun = taskStore.reloadTask(threadId)?.execution?.run;
      assert.ok(mergeRun?.child?.birthId && mergeRun.mergeLockHelper?.birthId,
        'the validation command starts only after both v2 run binding and merge lock helper acknowledgement');
      recordProcessEvent('merge_helper_active');
      const worktree = taskStore.reloadTask(threadId)!.worktree!;
      const target = worktree.deliveryTarget!;
      const { commonDir } = resolveGitMergeLockIdentity(target.repositoryPath, worktree.commonDir, tempDir);
      const lockPath = meshTargetMergeLockPath(tempDir, commonDir, target.ref);
      const mergeIdentity = mergeRun.mergeLockHelper!.native?.identity;
      if (process.platform === 'win32') assert.ok(mergeIdentity, 'merge run persists its exact native host identity');
      const competingMergeLock = new MeshFileLock(lockPath);
      const stolenMergeLock = await competingMergeLock.acquire(undefined, undefined, 10_000, true, Boolean(mergeIdentity), mergeIdentity);
      assert.equal(stolenMergeLock, undefined, 'the target merge lock remains unavailable while the validation child is alive');
      competingMergeLock.dispose();
      fs.writeFileSync(mergeReleaseMarker, 'release', 'utf8');
      recordProcessEvent('merge_helper_release_requested');
      await waitFor(() => taskStore.getTask(threadId)?.status === 'completed', 'merge completion', 90_000);
      assert.equal(fs.existsSync(mergeActiveMarker), false, 'the merge hook child exited before lock release was acknowledged');
      const completed = taskStore.getTask(threadId)!;
      assert.equal(completed.reviewerSessionId, 'reviewer-session-fixed');
      assert.equal(completed.callerSessionId, 'reviewer-session-fixed');
      assert.equal(requesterSessionUsed, false);
      assert.equal(developerCalls, 2);
      assert.equal(reviewCalls, 2);
      const reworkIndex = processEvents.findIndex((event) => event.event === 'rework_decision_persisted');
      const reworkPid = processEvents[reworkIndex]?.pid;
      const reworkExitAckIndex = processEvents.findIndex((event) => event.event === 'child_exit_callback_ack' && event.pid === reworkPid);
      const secondDeveloperIndex = processEvents.findIndex((event) => event.event === 'developer_runner_start' && event.detail === 'round=2');
      assert.ok(reworkIndex >= 0 && reworkIndex < reworkExitAckIndex && reworkExitAckIndex < secondDeveloperIndex,
        `rework was not consumed after confirmed child close/exit callback: ${JSON.stringify(processEvents)}`);
      assert.equal(completed.status, 'completed', 'the MCP flow reaches terminal status only after native merge release is confirmed');
    } finally {
      clearInterval(residentScan);
      try { fs.writeFileSync(mergeReleaseMarker, 'failure cleanup release', 'utf8'); } catch {}
      const mergeExitDeadline = Date.now() + 5000;
      while (fs.existsSync(mergeActiveMarker) && Date.now() < mergeExitDeadline) {
        await new Promise((resolve) => setTimeout(resolve, 20));
      }
      for (const child of [...controlledChildren]) {
        if (!child.isClosed()) {
          recordProcessEvent('outer_failure_cleanup', child.pid, child.birthId);
          try { child.child.kill('SIGKILL'); } catch {}
        }
        await Promise.race([child.closed, new Promise((resolve) => setTimeout(resolve, 5000))]);
        controlledChildren.delete(child);
      }
      if (previousReviewSession === undefined) delete process.env.MESH_REVIEW_SESSION_ID;
      else process.env.MESH_REVIEW_SESSION_ID = previousReviewSession;
      if (previousReviewRun === undefined) delete process.env.MESH_REVIEW_RUN_ID;
      else process.env.MESH_REVIEW_RUN_ID = previousReviewRun;
      if (previousMergeProtocol === undefined) delete process.env.MESH_MERGE_LOCK_PROTOCOL;
      else process.env.MESH_MERGE_LOCK_PROTOCOL = previousMergeProtocol;
      await controller.waitForActiveExecutions(5000);
      controller.dispose();
      residentWindow.dispose();
      registry.dispose();
    }
  });

  test('MCP merge-resolution reviewer is run-bound through submission and decision writes', async () => {
    const controller = new ExecutionController(taskStore, runner, callbackManager, reworkController.getMergeCoordinator(), undefined,
      { storageDir: tempDir, standingScanIntervalMs: 0 } as any);
    const savedSession = process.env.MESH_REVIEW_SESSION_ID, savedRun = process.env.MESH_REVIEW_RUN_ID;
    const blockers: CutoverBlocker[] = [{ code: 'NATIVE_MERGE_LEASE_UNCONFIRMED', threadId: 'other-merge', evidence: 'unconfirmed' }];
    const blocked = new MCPServer(dispatcher, reworkController, taskStore, detector, resolver, runner, { ready: false, blockers });
    const makeReview = (id: string) => {
      const thread = createThread(id, 'review');
      thread.status = 'reviewing'; thread.rounds[0].status = 'completed';
      thread.execution!.purpose = 'merge_resolution';
      thread.execution!.run = makeBootstrapExecution(id).run;
      (thread.execution!.run as any).purpose = 'merge_resolution';
      const oldCommit = gitOutput(process.cwd(), ['rev-parse', 'HEAD']);
      const root = path.join(tempDir, 'merge-worktrees'); fs.mkdirSync(root, { recursive: true });
      const resolution = path.join(root, id + '-resolution');
      const created = spawnSync(gitExe, ['worktree', 'add', '--detach', resolution, oldCommit], { cwd: process.cwd(), encoding: 'utf8', windowsHide: true });
      assert.equal(created.status, 0, created.stderr);
      fs.writeFileSync(path.join(resolution, 'resolved.txt'), 'resolved');
      const staged = spawnSync(gitExe, ['add', 'resolved.txt'], { cwd: resolution, encoding: 'utf8', windowsHide: true });
      assert.equal(staged.status, 0, staged.stderr);
      thread.workspace = { ...testWorkspace(process.cwd()), executionPath: resolution };
      thread.worktree = { path: resolution, commonDir: gitOutput(resolution, ['rev-parse', '--path-format=absolute', '--git-common-dir']),
        approvedCommit: oldCommit, mergeResolutionSourceCommit: oldCommit, mergeResolutionPath: resolution,
        mergePending: true, integration: { phase: 'conflict', targetOldCommit: oldCommit } } as any;
      taskStore.upsertTask(thread);
      process.env.MESH_REVIEW_SESSION_ID = thread.reviewerSessionId;
      process.env.MESH_REVIEW_RUN_ID = thread.execution!.run!.id;
      return thread;
    };
    try {
      const submit = makeReview('thread_mcp_merge_submit');
      const callSubmit = () => mcpServer.handleToolCall('submit_merge_resolution', { threadId: submit.threadId });
      process.env.MESH_REVIEW_RUN_ID = 'old-run';
      await assert.rejects(callSubmit, /MESH_REVIEW_RUN_ID=mismatch/);
      process.env.MESH_REVIEW_RUN_ID = submit.execution!.run!.id;
      const transition = taskStore.transitionExecution.bind(taskStore);
      taskStore.transitionExecution = ((id: string, revision: number, change: (task: any) => void) =>
        transition(id, revision, fresh => { (fresh.execution!.run as any).purpose = 'native_maintenance'; change(fresh); })) as any;
      try { await assert.rejects(callSubmit, /active reviewer run changed/); }
      finally { taskStore.transitionExecution = transition; }
      taskStore.transitionExecution = ((id: string, revision: number, change: (task: any) => void) =>
        transition(id, revision, fresh => { fresh.reviewerSessionId = 'new-session'; fresh.callerSessionId = 'new-session'; change(fresh); })) as any;
      try { await assert.rejects(callSubmit, /active reviewer session changed/); }
      finally { taskStore.transitionExecution = transition; }
      await assert.rejects(blocked.handleToolCall('submit_merge_resolution', { threadId: submit.threadId }), /V2_STARTUP_BLOCKED/);
      assert.equal(taskStore.reloadTask(submit.threadId)!.worktree!.mergeResolutionSubmitted, undefined);
      assert.equal((await callSubmit()).status, 'QUEUED');
      const submitted = taskStore.reloadTask(submit.threadId)!;
      assert.equal(submitted.worktree!.mergeResolutionSubmitted, true);
      assert.equal(submitted.execution!.next!.sourceRunId, submit.execution!.run!.id);
      assert.equal(submitted.execution!.next!.phase, 'merge');

      const review = makeReview('thread_mcp_merge_decision');
      const request = { threadId: review.threadId, question: 'How should the conflict be resolved?', background: '', suggestion: '' };
      process.env.MESH_REVIEW_RUN_ID = 'old-run';
      await assert.rejects(mcpServer.handleToolCall('request_merge_decision', request), /MESH_REVIEW_RUN_ID=mismatch/);
      process.env.MESH_REVIEW_RUN_ID = review.execution!.run!.id;
      await assert.rejects(blocked.handleToolCall('request_merge_decision', request), /V2_STARTUP_BLOCKED/);
      const result = await mcpServer.handleToolCall('request_merge_decision', request);
      assert.equal(result.status, 'wait_decision');
      const waiting = taskStore.reloadTask(review.threadId)!;
      assert.equal(waiting.decision!.sourceRunId, review.execution!.run!.id);
      assert.equal(waiting.decision!.resumePoint, 'retry_merge');
      assert.equal(waiting.execution!.run!.state, 'stopping');
    } finally {
      controller.dispose();
      if (savedSession === undefined) delete process.env.MESH_REVIEW_SESSION_ID; else process.env.MESH_REVIEW_SESSION_ID = savedSession;
      if (savedRun === undefined) delete process.env.MESH_REVIEW_RUN_ID; else process.env.MESH_REVIEW_RUN_ID = savedRun;
    }
  });

  test('should handle initialize request with proper capabilities', async () => {
    const initReq = {
      jsonrpc: '2.0',
      id: 1,
      method: 'initialize',
      params: { clientInfo: { name: 'test-client', version: '1.0' } },
    };

    const res = await mcpServer.handleRpcMessage(initReq);
    assert.strictEqual(res.jsonrpc, '2.0');
    assert.strictEqual(res.id, 1);
    assert.strictEqual(res.result.serverInfo.name, 'agent-mesh-bridge');
    assert.ok(res.result.capabilities.tools);
  });

  test('a startup-blocked MCP host records verdicts only for the current reviewer of an unrelated v2 merge', async (t) => {
    const mergeThreadId = 'thread_unconfirmed_native_merge';
    const blockers = [
      { code: 'NATIVE_MERGE_LEASE_UNCONFIRMED', threadId: mergeThreadId, evidence: 'Native merge release is not confirmed.' },
      { code: 'RUNTIME_PROCESS_IDENTITY_UNVERIFIED', threadId: mergeThreadId, evidence: 'Validation child has no birth ID.' },
      { code: 'RUNTIME_OLD_PROCESS_ALIVE', threadId: mergeThreadId, evidence: 'The native merge host is alive.' },
    ];
    const createBlockedHost = (extraBlockers: CutoverBlocker[] = []) => createBridgeHost({
      taskStore, detector, resolver, runner, callbackManager,
      v2StartupAdmission: { ready: false, blockers: [...blockers, ...extraBlockers] },
    });
    const host = createBlockedHost();
    t.after(() => { host.executionController.dispose(); host.reworkController.dispose(); });
    const savedSession = process.env.MESH_REVIEW_SESSION_ID;
    const savedRun = process.env.MESH_REVIEW_RUN_ID;
    t.after(() => {
      if (savedSession === undefined) delete process.env.MESH_REVIEW_SESSION_ID;
      else process.env.MESH_REVIEW_SESSION_ID = savedSession;
      if (savedRun === undefined) delete process.env.MESH_REVIEW_RUN_ID;
      else process.env.MESH_REVIEW_RUN_ID = savedRun;
    });
    const startReview = (threadId: string, withWorktree = false) => {
      const thread = createThread(threadId, 'review');
      thread.status = 'reviewing';
      thread.rounds[0].status = 'completed';
      const { run } = makeBootstrapExecution(threadId);
      thread.execution!.run = run;
      if (withWorktree) {
        thread.artifactDir = path.join(tempDir, 'tasks', threadId);
        thread.worktree = createTaskWorktree(resolveGitRepository(process.cwd(), tempDir), threadId, tempDir, thread.artifactDir);
        thread.workspace = { ...testWorkspace(process.cwd()), executionPath: thread.worktree.path };
        fs.writeFileSync(path.join(thread.worktree.path, 'reviewed.txt'), 'reviewed change');
      }
      taskStore.upsertTask(thread);
      process.env.MESH_REVIEW_SESSION_ID = thread.reviewerSessionId;
      process.env.MESH_REVIEW_RUN_ID = run!.id;
      return taskStore.reloadTask(threadId)!;
    };

    const review = startReview('thread_review_while_merge_is_protected');
    const rework = { threadId: review.threadId, feedback: 'Fix the concrete defect found in review.' };
    await assert.rejects(host.server.handleToolCall('dispatch_task', {
      title: 'new work', prompt: 'must remain blocked', targetAgent: 'claude_code', workspaceRoot: process.cwd(),
    }), /V2_STARTUP_BLOCKED/);
    await assert.rejects(host.server.handleToolCall('resume_task', rework), /V2_STARTUP_BLOCKED/);
    await assert.rejects(host.server.handleToolCall('request_rework', { ...rework, targetAgent: 'antigravity' }), /V2_STARTUP_BLOCKED/);
    process.env.MESH_REVIEW_RUN_ID = 'different-review-run';
    await assert.rejects(host.server.handleToolCall('request_rework', rework), /V2_STARTUP_BLOCKED/);
    process.env.MESH_REVIEW_RUN_ID = review.execution!.run!.id;
    process.env.MESH_REVIEW_SESSION_ID = 'different-review-session';
    await assert.rejects(host.server.handleToolCall('request_rework', rework), /MESH_REVIEW_SESSION_ID=mismatch/);
    process.env.MESH_REVIEW_SESSION_ID = review.reviewerSessionId;
    assert.equal(taskStore.reloadTask(review.threadId)?.execution?.next, undefined);

    const result = await host.server.handleToolCall('request_rework', rework);
    assert.equal(result.round, 2);
    const saved = taskStore.reloadTask(review.threadId)!;
    assert.deepEqual(saved.execution?.next, { phase: 'develop', round: 2, sourceRunId: review.execution!.run!.id });
    assert.equal(saved.execution?.run?.id, review.execution?.run?.id);
    assert.equal(saved.receiverSessionId, review.receiverSessionId);
    assert.equal(saved.rounds[1].prompt, rework.feedback);
    await assert.rejects(host.server.handleToolCall('request_rework', rework), /V2_STARTUP_BLOCKED/);

    const approval = startReview('thread_approve_while_merge_is_protected', true);
    const targetRef = approval.worktree!.deliveryTarget!.ref;
    const targetHead = gitOutput(process.cwd(), ['rev-parse', targetRef]);
    const approved = await host.server.handleToolCall('approve_task', { threadId: approval.threadId, remarks: 'Verified' });
    assert.equal(approved.status, 'QUEUED');
    const approvedTask = taskStore.reloadTask(approval.threadId)!;
    assert.equal(approvedTask.rounds.at(-1)?.type, 'approval');
    assert.ok(approvedTask.worktree?.approvedCommit);
    assert.equal(approvedTask.execution?.next?.phase, 'merge');
    assert.equal(approvedTask.execution?.next?.sourceRunId, approval.execution?.run?.id);
    assert.equal(approvedTask.execution?.run?.id, approval.execution?.run?.id);
    assert.equal(gitOutput(process.cwd(), ['rev-parse', targetRef]), targetHead);
    assert.deepEqual(await host.executionController.startExecution(approval.threadId, 'merge'),
      { started: false, reason: 'V2_STARTUP_BLOCKED' });

    const decision = startReview('thread_decision_while_merge_is_protected');
    const request = { threadId: decision.threadId, question: 'Which behavior is intended?', resumePoint: 'continue_review' };
    await assert.rejects(host.server.handleToolCall('request_task_decision', { ...request, resumePoint: 'continue_develop' }),
      /V2_STARTUP_BLOCKED/);
    const asked = await host.server.handleToolCall('request_task_decision', request);
    assert.equal(asked.status, 'wait_decision');
    const waiting = taskStore.reloadTask(decision.threadId)!;
    assert.equal(waiting.decision?.sourceRunId, decision.execution?.run?.id);
    assert.equal(waiting.execution?.run?.state, 'stopping');

    const protectedReview = startReview(mergeThreadId);
    await assert.rejects(host.server.handleToolCall('request_rework', { ...rework, threadId: protectedReview.threadId }), /V2_STARTUP_BLOCKED/);
    const unverified = createBlockedHost([
      { code: 'RUNTIME_COMPONENT_INVENTORY_UNVERIFIED', evidence: 'Inventory missing.' },
    ]);
    t.after(() => { unverified.executionController.dispose(); unverified.reworkController.dispose(); });
    const noInventory = startReview('thread_review_without_inventory');
    await assert.rejects(unverified.server.handleToolCall('request_rework', { ...rework, threadId: noInventory.threadId }), /V2_STARTUP_BLOCKED/);
    assert.equal(taskStore.reloadTask(noInventory.threadId)?.execution?.next, undefined);
  });

  test('standalone stdio reads historical history but refuses retry without changing ledger files', async () => {
    const isolatedUserHome = path.join(tempDir, 'stdio-user-home');
    const bridgeHome = path.join(isolatedUserHome, '.agent-mesh-bridge');
    const fixtureStore = new TaskStore(bridgeHome);
    const historical = [
      { threadId: 'thread_stdio_completed_v1_history', version: 1 },
      { threadId: 'thread_stdio_completed_no_execution_history', version: undefined },
      { threadId: 'thread_stdio_completed_unknown_version_history', version: 99 },
      { threadId: 'thread_stdio_completed_v1_live_ledger_owner', version: 1, liveOwner: true },
    ];
    const heldLegacyOwnerPid = process.pid;
    const heldLegacyBirthId = getProcessBirthId(heldLegacyOwnerPid);
    assert.ok(heldLegacyBirthId, 'live historical owner must have an exact PID/birthId');
    for (const fixture of historical) fixtureStore.upsertTask({
      threadId: fixture.threadId,
      title: `Completed historical fixture ${fixture.threadId}`,
      initiatorAgent: 'codex', targetAgent: 'claude_code', reviewFlow: 'dedicated', status: 'completed', currentRound: 1,
      createdAt: new Date().toISOString(), updatedAt: new Date().toISOString(),
      receiverSessionId: 'historical-session-never-resumed', workspace: testWorkspace(tempDir),
      rounds: [{ round: 1, type: 'initial', prompt: 'historical work', status: 'completed', durationMs: 1, timestamp: new Date().toISOString(), output: 'done' }],
      summary: { lastPromptSnippet: 'historical work', lastOutputSnippet: 'done', totalDurationMs: 1 },
      ...(fixture.version === undefined ? {} : { execution: {
        version: fixture.version, revision: 1, operationId: 'legacy_operation', phase: 'develop', round: 1,
        generation: 1, attempt: 0, autoRetriesUsed: 0,
        budget: { limitMs: 120_000, spentActiveMs: 1, maxAutoRetries: 2 },
        ...(fixture.liveOwner ? { run: { id: 'legacy-live-run', owner: { pid: heldLegacyOwnerPid, birthId: heldLegacyBirthId },
          state: 'stopping', step: 'develop', startedAt: new Date().toISOString() }, next: { phase: 'review', round: 2, sourceRunId: 'legacy-live-run' } } : {}),
      } }),
    } as any);
    fixtureStore.dispose();
    const before = new Map(historical.map(({ threadId }) => {
      const file = path.join(bridgeHome, 'threads', `${threadId}.json`);
      return [threadId, fs.readFileSync(file)] as const;
    }));
    const packageRoot = path.resolve(__dirname, '../..');
    const packageVersion = JSON.parse(fs.readFileSync(path.join(packageRoot, 'package.json'), 'utf8')).version;
    fs.writeFileSync(path.join(bridgeHome, 'v2-runtime-components.json'), JSON.stringify({
      schemaVersion: 1, cutoverApproved: true,
      components: [
        { component: 'extension-host', version: packageVersion, packageRoot, path: path.join(packageRoot, 'out', 'extension.js'), completeProcessInventory: true, previousProcesses: [] },
        { component: 'standalone-mcp', version: packageVersion, packageRoot, path: path.join(packageRoot, 'bin', 'agent-bridge-mcp.cjs'), completeProcessInventory: true, previousProcesses: [] },
      ],
    }));
    const snapshotFiles = (root: string): Map<string, Buffer> => {
      const files = new Map<string, Buffer>();
      const visit = (directory: string) => {
        for (const entry of fs.readdirSync(directory, { withFileTypes: true })) {
          const absolute = path.join(directory, entry.name);
          if (entry.isDirectory()) visit(absolute);
          else if (entry.isFile()) files.set(path.relative(root, absolute).replace(/\\/g, '/'), fs.readFileSync(absolute));
        }
      };
      visit(root);
      return files;
    };
    const serverEntry = path.resolve(__dirname, '../../bin/agent-bridge-mcp.cjs');
    const child = spawn(process.execPath, [serverEntry, '--caller', 'codex'], {
      cwd: process.cwd(), windowsHide: true,
      env: { ...process.env, AGENT_MESH_BRIDGE_HOME: bridgeHome, USERPROFILE: isolatedUserHome, HOME: isolatedUserHome },
      stdio: ['pipe', 'pipe', 'pipe'],
    });
    let output = '';
    let stderr = '';
    let closed = false;
    child.stdout.setEncoding('utf8');
    child.stderr.setEncoding('utf8');
    child.stdout.on('data', (chunk) => { output += chunk; });
    child.stderr.on('data', (chunk) => { stderr += chunk; });
    const waitResponse = async (id: number): Promise<any> => {
      const deadline = Date.now() + 10_000;
      while (Date.now() < deadline) {
        const lines = output.split(/\r?\n/);
        for (const line of lines) {
          if (!line.trim()) continue;
          try {
            const message = JSON.parse(line);
            if (message.id === id) return message;
          } catch {}
        }
        await new Promise((resolve) => setTimeout(resolve, 10));
      }
      throw new Error(`stdio response ${id} timed out; stdout=${output}; stderr=${stderr}`);
    };
    const request = async (id: number, method: string, params: any = {}) => {
      child.stdin.write(`${JSON.stringify({ jsonrpc: '2.0', id, method, params })}\n`);
      return waitResponse(id);
    };
    try {
      const initialized = await request(1, 'initialize', { protocolVersion: '2024-11-05', capabilities: {}, clientInfo: { name: 'history-gate-test', version: '1' } });
      assert.equal(initialized.result?.serverInfo?.name, 'agent-mesh-bridge', JSON.stringify(initialized));
      child.stdin.write(`${JSON.stringify({ jsonrpc: '2.0', method: 'notifications/initialized' })}\n`);
      let requestId = 2;
      const retryIds: string[] = [];
      for (const { threadId, version } of historical) {
        const summary = await request(requestId++, 'tools/call', { name: 'get_task_summary', arguments: { threadId } });
        assert.ok(summary.result?.content?.[0]?.text, `stdio summary failed: ${JSON.stringify(summary)}; stderr=${stderr}`);
        assert.equal(JSON.parse(summary.result.content[0].text).status, 'completed', 'history reads remain available over actual stdio');
        retryIds.push(threadId);
      }
      const beforeControlCalls = snapshotFiles(bridgeHome);
      for (const [index, threadId] of retryIds.entries()) {
        const { version } = historical[index];
        const retry = await request(requestId++, 'tools/call', { name: 'retry_task', arguments: { threadId } });
        const reason = version === 1 ? 'LEGACY_VERSION_1' : version === undefined ? 'NO_EXECUTION' : 'UNKNOWN_VERSION';
        assert.match(retry.error?.message || '', new RegExp(`HISTORICAL_TASK_READ_ONLY.*${reason}`));
      }
      const afterControlCalls = snapshotFiles(bridgeHome);
      assert.deepEqual([...afterControlCalls.keys()].sort(), [...beforeControlCalls.keys()].sort(), 'historical retry must not create or remove control/session files');
      for (const [relative, bytes] of beforeControlCalls) {
        assert.deepEqual(afterControlCalls.get(relative), bytes, `${relative} changed after rejecting historical execution`);
      }
      for (const [threadId, bytes] of before) {
        assert.deepEqual(fs.readFileSync(path.join(bridgeHome, 'threads', `${threadId}.json`)), bytes,
          `${threadId} retry must not alter generation, execution, rounds, or any ledger bytes`);
      }
      const dispatch = await request(requestId++, 'tools/call', { name: 'dispatch_task', arguments: {
        targetAgent: 'claude_code', title: 'blocked before v2 activation', prompt: 'must not spawn', workspaceRoot: process.cwd(),
      } });
      assert.match(dispatch.error?.message || '', /V2_STARTUP_BLOCKED.*(RUN_RECORD_REMAINS|RUNTIME_OLD_PROCESS_ALIVE|HISTORICAL_TASK_NOT_DRAINED)/);
      assert.deepEqual(snapshotFiles(bridgeHome), beforeControlCalls, 'failed runtime admission must not add a task, run, session, or control record');
    } finally {
      child.stdin.end();
      const exited = await Promise.race([
        new Promise<boolean>((resolve) => child.once('close', () => { closed = true; resolve(true); })),
        new Promise<boolean>((resolve) => setTimeout(() => resolve(false), 2_000)),
      ]);
      if (!exited) {
        child.kill();
        await new Promise<void>((resolve) => child.once('close', () => { closed = true; resolve(); }));
      }
      assert.equal(closed, true, 'standalone stdio process must exit after stdin closes');
    }
  });

  test('two standalone stdio hosts recover admission for the exact live v2 merge helper without acquiring another lock', async () => {
    const isolatedHome = path.join(tempDir, 'stdio-v2-live-merge-home');
    const bridgeHome = path.join(isolatedHome, '.agent-mesh-bridge');
    const threadId = 'thread_stdio_v2_live_merge';
    const token = 'stdio-live-merge-token';
    const channelPath = path.join(bridgeHome, `merge.lock.${token}`);
    const owner = spawn(process.execPath, ['-e', 'setInterval(()=>{},1000)'], { stdio: 'ignore', windowsHide: true });
    const helper = spawn(process.execPath, ['-e', 'setInterval(()=>{},1000)'], { stdio: 'ignore', windowsHide: true });
    const validation = spawn(process.execPath, ['-e', 'setInterval(()=>{},1000)'], { stdio: 'ignore', windowsHide: true });
    assert.ok(owner.pid && helper.pid && validation.pid);
    const ownerBirth = getProcessBirthId(owner.pid!);
    const helperBirth = getProcessBirthId(helper.pid!);
    const validationBirth = getProcessBirthId(validation.pid!);
    assert.ok(ownerBirth && helperBirth && validationBirth);
    fs.mkdirSync(path.join(bridgeHome, 'threads'), { recursive: true });
    const task = {
      threadId, title: 'Active merge recovery fixture', initiatorAgent: 'codex', targetAgent: 'claude_code',
      status: 'merging', currentRound: 1, createdAt: new Date().toISOString(), updatedAt: new Date().toISOString(),
      reviewFlow: 'dedicated', workspace: testWorkspace(process.cwd()), rounds: [], summary: { lastPromptSnippet: '', lastOutputSnippet: '', totalDurationMs: 0 },
      execution: { version: 2, revision: 1, operationId: 'merge-operation', phase: 'merge', round: 1, generation: 1,
        attempt: 0, autoRetriesUsed: 0, budget: { limitMs: 120_000, spentActiveMs: 10, maxAutoRetries: 2 },
        run: { id: 'live-merge-run', owner: { pid: owner.pid, birthId: ownerBirth }, child: { pid: validation.pid, birthId: validationBirth },
          subtrees: [{ root: { pid: validation.pid, birthId: validationBirth }, descendants: [] }],
          mergeLockHelper: { pid: helper.pid, birthId: helperBirth, channelPath, reason: 'held for restart recovery', observedAt: new Date().toISOString() },
          state: 'active', step: 'merge', startedAt: new Date().toISOString() },
      },
    } as any;
    fs.writeFileSync(path.join(bridgeHome, 'threads', `${threadId}.json`), JSON.stringify(task));
    fs.writeFileSync(path.join(bridgeHome, 'delegation_threads.json'), JSON.stringify([task]));
    const packageRoot = path.resolve(__dirname, '../..');
    const packageVersion = JSON.parse(fs.readFileSync(path.join(packageRoot, 'package.json'), 'utf8')).version;
    fs.writeFileSync(path.join(bridgeHome, 'v2-runtime-components.json'), JSON.stringify({ schemaVersion: 1, cutoverApproved: true,
      components: [
        { component: 'extension-host', version: packageVersion, packageRoot, path: path.join(packageRoot, 'out', 'extension.js'), completeProcessInventory: true, previousProcesses: [] },
        { component: 'standalone-mcp', version: packageVersion, packageRoot, path: path.join(packageRoot, 'bin', 'agent-bridge-mcp.cjs'), completeProcessInventory: true, previousProcesses: [] },
      ] }));
    fs.writeFileSync(`${channelPath}.helper-pid`, String(helper.pid));
    fs.writeFileSync(`${channelPath}.helper-birth`, helperBirth);
    fs.writeFileSync(`${channelPath}.child.${validation.pid}`, 'tracked');
    fs.writeFileSync(path.join(bridgeHome, 'merge.lock.owner.json'), JSON.stringify({ token, pid: owner.pid, birthId: ownerBirth,
      helperPid: helper.pid, helperBirthId: helperBirth, acquiredAt: Date.now() }));

    const beforeTask = fs.readFileSync(path.join(bridgeHome, 'threads', `${threadId}.json`));
    const beforeOwner = fs.readFileSync(path.join(bridgeHome, 'merge.lock.owner.json'));
    const beforeChannels = fs.readdirSync(bridgeHome).filter((name) => name.startsWith('merge.lock.')).sort();
    const entry = path.resolve(__dirname, '../../bin/agent-bridge-mcp.cjs');
    const startHost = () => spawn(process.execPath, [entry, '--caller', 'codex'], { cwd: process.cwd(), windowsHide: true,
      env: { ...process.env, AGENT_MESH_BRIDGE_HOME: bridgeHome, USERPROFILE: isolatedHome, HOME: isolatedHome, MESH_GIT_PATH: gitExe },
      stdio: ['pipe', 'pipe', 'pipe'] });
    const hosts = [startHost(), startHost()];
    const connectAndRead = async (host: ReturnType<typeof spawn>) => {
      let stdout = ''; let stderr = '';
      host.stdout!.setEncoding('utf8'); host.stderr!.setEncoding('utf8');
      host.stdout!.on('data', (chunk) => { stdout += chunk; }); host.stderr!.on('data', (chunk) => { stderr += chunk; });
      const response = async (id: number) => {
        const deadline = Date.now() + 15_000;
        while (Date.now() < deadline) {
          for (const line of stdout.split(/\r?\n/)) {
            try { const message = JSON.parse(line); if (message.id === id) return message; } catch {}
          }
          await new Promise((resolve) => setTimeout(resolve, 10));
        }
        throw new Error(`stdio ${id} timed out; stdout=${stdout}; stderr=${stderr}`);
      };
      host.stdin!.write(`${JSON.stringify({ jsonrpc: '2.0', id: 1, method: 'initialize', params: { protocolVersion: '2024-11-05', capabilities: {}, clientInfo: { name: 'live-v2-restart', version: '1' } } })}\n`);
      const initialized = await response(1);
      assert.equal(initialized.result?.serverInfo?.name, 'agent-mesh-bridge', JSON.stringify(initialized));
      host.stdin!.write(`${JSON.stringify({ jsonrpc: '2.0', method: 'notifications/initialized' })}\n`);
      host.stdin!.write(`${JSON.stringify({ jsonrpc: '2.0', id: 2, method: 'tools/call', params: { name: 'get_task_summary', arguments: { threadId } } })}\n`);
      const summary = await response(2);
      assert.ok(summary.result?.content?.[0]?.text, JSON.stringify(summary));
      assert.equal(JSON.parse(summary.result.content[0].text).status, 'merging');
      host.stdin!.end();
      await Promise.race([new Promise<void>((resolve) => host.once('close', () => resolve())), new Promise<void>((resolve) => setTimeout(resolve, 5_000))]);
      if (host.exitCode === null && host.signalCode === null) host.kill();
    };
    try {
      await Promise.all(hosts.map(connectAndRead));
      assert.deepEqual(fs.readFileSync(path.join(bridgeHome, 'threads', `${threadId}.json`)), beforeTask,
        'restart scanners must leave the live merge run untouched until owner/helper/child exit evidence changes');
      assert.deepEqual(fs.readFileSync(path.join(bridgeHome, 'merge.lock.owner.json')), beforeOwner,
        'restart must not replace or duplicate the current OS helper owner');
      assert.deepEqual(fs.readdirSync(bridgeHome).filter((name) => name.startsWith('merge.lock.')).sort(), beforeChannels,
        'parallel stdio restarts must not create another helper channel while the exact v2 run owns the merge');
    } finally {
      for (const host of hosts) { try { if (host.exitCode === null && host.signalCode === null) host.kill(); } catch {} }
      const stop = async (child: ReturnType<typeof spawn>) => {
        if (child.exitCode !== null || child.signalCode !== null) return;
        await new Promise<void>((resolve) => { child.once('close', () => resolve()); try { child.kill(); } catch { resolve(); } });
      };
      await Promise.all([stop(owner), stop(helper), stop(validation)]);
    }
  });

  test('client roots resolve only a unique live window and its manual default', async () => {
    const window = new WindowWorkspace(tempDir, [process.cwd()]);
    const registry = new WorkspaceRegistry(tempDir);
    const selected = registry.register(process.cwd(), 'user');
    window.setDefault(selected.id);
    try {
      (mcpServer as any).clientRoots = Promise.resolve([physicalDirectory(process.cwd())]);
      const nonGit = path.join(tempDir, 'not-git'); fs.mkdirSync(nonGit);
      const invalid = registry.register(nonGit, 'user'); window.setDefault(invalid.id);
      await assert.rejects(mcpServer.handleToolCall('dispatch_task', { targetAgent: 'claude_code', title: 'failed', prompt: 'run' }), /Git|repository/);
      assert.equal((mcpServer as any).workspaceContext, undefined);
      assert.equal(window.context.defaultWorkspaceId, invalid.id);
      window.setDefault(selected.id);
      assert.deepEqual(await mcpServer.handleToolCall('list_recent_tasks', { scope: 'current' }), []);
      const result = await mcpServer.handleToolCall('dispatch_task', { targetAgent: 'claude_code', title: 'root context', prompt: 'run' });
      assert.equal(result.workspace.id, selected.id);
      assert.equal(result.workspace.source, 'window-default');
      assert.equal(result.workspace.origin.hostInstanceId, window.context.hostInstanceId);
      const second = new WindowWorkspace(tempDir, [process.cwd()]);
      try {
        (mcpServer as any).workspaceContext = undefined;
        await assert.rejects(mcpServer.handleToolCall('dispatch_task', { targetAgent: 'claude_code', title: 'ambiguous', prompt: 'run' }), /WORKSPACE_AMBIGUOUS/);
      } finally { second.dispose(); }
    } finally { window.dispose(); }
  });

  test('linked workspace ID, root and bound context list the dispatch workspace', async () => {
    const main = process.cwd();
    const linked = path.join(tempDir, 'linked');
    const git = spawnSync(gitExe, ['worktree', 'add', '-b', 'linked-test', linked], { cwd: main, encoding: 'utf8', windowsHide: true });
    assert.equal(git.status, 0, git.stderr);
    const registry = new WorkspaceRegistry(tempDir);
    const linkedId = registry.register(linked).id;
    const mainId = registry.register(main).id;
    const byId = await mcpServer.handleToolCall('list_task_templates', { workspaceId: linkedId });
    const byRoot = await mcpServer.handleToolCall('list_task_templates', { workspaceRoot: linked });
    (mcpServer as any).workspaceContext = { id: linkedId };
    const inherited = await mcpServer.handleToolCall('list_task_templates', {});
    assert.equal(byId.workspaceId, mainId);
    assert.equal(byRoot.workspaceId, mainId);
    assert.equal(inherited.workspaceId, mainId);
    assert.equal(fs.existsSync(path.join(linked, '.agent_bridge')), false);
    const count = taskStore.listTasks(1000, 'all').length;
    await assert.rejects(mcpServer.handleToolCall('dispatch_task', { workspaceId: linkedId, targetAgent: 'claude_code', initiatorAgent: 'codex', title: 'invalid template', prompt: 'work', templateId: 'missing' }), /TASK_TEMPLATE_INVALID_OR_NOT_FOUND/);
    assert.equal(taskStore.listTasks(1000, 'all').length, count);
    const template = byId.templates.find((t: any) => t.id === 'programming');
    assert.ok(template);
    assert.equal(template.workerInstructions, undefined);
    const realDispatch = dispatcher.dispatchTask.bind(dispatcher);
    dispatcher.dispatchTask = params => realDispatch({ ...params, reviewFlow: 'dedicated' });
    const result = await mcpServer.handleToolCall('dispatch_task', { workspaceId: linkedId, targetAgent: 'claude_code', initiatorAgent: 'codex', title: 'linked template', prompt: 'work', templateId: template.id });
    assert.equal(result.workspace.id, mainId);
    assert.equal(taskStore.getTask(result.threadId)?.taskTemplate?.id, template.id);
  });

  test('explicit cross-workspace dispatch keeps caller window on first and later calls', async () => {
    const rootA = process.cwd();
    const rootB = path.join(tempDir, 'repo-b');
    fs.cpSync(repositoryTemplate, rootB, { recursive: true });
    const registry = new WorkspaceRegistry(tempDir);
    const workspaceA = registry.register(rootA, 'user');
    const workspaceB = registry.register(rootB, 'user');
    const windowA = new WindowWorkspace(tempDir, [rootA]);
    const windowB = new WindowWorkspace(tempDir, [rootB]);
    windowA.setDefault(workspaceA.id);
    const heartbeat = setInterval(() => { windowA.publish(); windowB.publish(); }, 5000);
    const realDispatch = dispatcher.dispatchTask.bind(dispatcher);
    dispatcher.dispatchTask = (params) => realDispatch({ ...params, reviewFlow: 'dedicated' });
    try {
      (mcpServer as any).clientRoots = Promise.resolve([physicalDirectory(rootA)]);
      const send = (workspaceRoot?: string) => mcpServer.handleToolCall('dispatch_task', {
        targetAgent: 'claude_code', initiatorAgent: 'codex', title: 'Window origin', prompt: 'run', ...(workspaceRoot ? { workspaceRoot } : {}),
      });
      const first = await send(rootB);
      assert.equal(first.workspace.id, workspaceB.id);
      assert.equal(first.workspace.origin.hostInstanceId, windowA.context.hostInstanceId);
      assert.equal(windowB.adopt(first.workspace), false);
      assert.equal(windowB.context.defaultWorkspaceId, undefined);
      const next = await send();
      assert.equal(next.workspace.id, workspaceA.id);
      assert.equal(next.workspace.origin.hostInstanceId, windowA.context.hostInstanceId);
      const again = await send(rootB);
      assert.equal(again.workspace.origin.hostInstanceId, windowA.context.hostInstanceId);
      assert.equal(windowB.adopt(again.workspace), false);
      const byId = await mcpServer.handleToolCall('dispatch_task', { workspaceId: workspaceB.id,
        targetAgent: 'claude_code', initiatorAgent: 'codex', title: 'Workspace by id', prompt: 'run' });
      assert.equal(byId.workspace.id, workspaceB.id);
      assert.equal(byId.workspace.origin.hostInstanceId, windowA.context.hostInstanceId);
      assert.equal(windowB.adopt(byId.workspace), false);

      (mcpServer as any).workspaceContext = undefined;
      const invoked = await mcpServer.handleToolCall('invoke_antigravity', { workspaceRoot: rootB, prompt: 'run' });
      assert.equal(invoked.workspace.id, workspaceB.id);
      assert.equal(invoked.workspace.origin.hostInstanceId, windowA.context.hostInstanceId);
      assert.equal(windowB.adopt(invoked.workspace), false);

      (mcpServer as any).workspaceContext = { id: workspaceB.id };
      const lateRoots = await send(rootB);
      assert.equal(lateRoots.workspace.origin.hostInstanceId, windowA.context.hostInstanceId);
      assert.equal(windowB.adopt(lateRoots.workspace), false);

      const otherA = new WindowWorkspace(tempDir, [rootA]);
      try {
        (mcpServer as any).workspaceContext = undefined;
        const ambiguous = await send(rootB);
        assert.equal(ambiguous.workspace.origin, undefined);
        assert.equal(windowB.adopt(ambiguous.workspace), false);
      } finally { otherA.dispose(); }
    } finally { clearInterval(heartbeat); windowA.dispose(); windowB.dispose(); }
  });

  test('lists the MCP tool contract and dispatch schema', async () => {
    const listReq = {
      jsonrpc: '2.0',
      id: 2,
      method: 'tools/list',
      params: {},
    };

    const res = await mcpServer.handleRpcMessage(listReq);
    assert.strictEqual(res.id, 2);
    const tools = res.result.tools;
    assert.ok(Array.isArray(tools));
    const toolNames = tools.map((t: any) => t.name);

    assert.ok(toolNames.includes('dispatch_task'));
    assert.ok(toolNames.includes('request_rework'));
    assert.ok(toolNames.includes('approve_task'));
    assert.ok(toolNames.includes('pause_task'));
    assert.ok(toolNames.includes('resume_task'));
    assert.ok(toolNames.includes('retry_task'));
    assert.ok(toolNames.includes('retarget_task'));
    assert.ok(toolNames.includes('delete_task'));
    assert.ok(toolNames.includes('record_merge_request'));
    assert.ok(toolNames.includes('list_recent_tasks'));
    assert.ok(toolNames.includes('list_workspaces'));
    assert.ok(toolNames.includes('get_thread_details'));
    assert.ok(toolNames.includes('invoke_agent'));
    assert.ok(toolNames.includes('query_agent_mesh_status'));
    assert.ok(toolNames.includes('get_recent_logs'));
    assert.ok(toolNames.includes('get_round_raw_log'));
    assert.ok(toolNames.includes('get_task_token_usage'));
    assert.ok(toolNames.includes('get_reviewer_log'));
    assert.ok(toolNames.includes('list_agent_models'));
    assert.ok(toolNames.includes('get_task_summary'));
    const dispatch = tools.find((t: any) => t.name === 'dispatch_task');
    assert.equal(dispatch.inputSchema.properties.targetBranch.type, 'string');
    assert.equal(dispatch.inputSchema.properties.workspaceRoot.type, 'string');
    assert.ok(!Object.prototype.hasOwnProperty.call(dispatch.inputSchema.properties, 'workspacePath'));
    assert.ok(!Object.prototype.hasOwnProperty.call(dispatch.inputSchema.properties, 'expectedFiles'));
    assert.ok(!Object.prototype.hasOwnProperty.call(dispatch.inputSchema.properties, 'allowNoScope'));
    assert.ok(toolNames.includes('submit_merge_resolution'));
    assert.ok(toolNames.includes('get_merge_log'));
    assert.ok(toolNames.includes('submit_merge_decision'));
    assert.ok(toolNames.includes('list_task_templates'));
    assert.ok(toolNames.includes('request_task_decision'));
    assert.ok(toolNames.includes('submit_task_decision'));
    assert.strictEqual(toolNames.length, 28);
  });

  test('list_agent_models reports the receiver and sender defaults separately', async () => {
    const call = async (name: string, args: any) =>
      mcpServer.handleRpcMessage({
        jsonrpc: '2.0',
        id: 62,
        method: 'tools/call',
        params: { name, arguments: args },
      });
    const payload = (res: any) => {
      assert.ok(res?.result?.content?.[0]?.text, `MCP call failed: ${JSON.stringify(res)}`);
      return JSON.parse(res.result.content[0].text);
    };

    const home = getBridgeHome();
    // Sender and receiver defaults are independent per agent (self-dispatch is
    // rejected, so this only pins how each side is reported).
    saveModelDefaults({ deepseek_harness: 'deepseek-v4.1-flash' }, home, {
      initiatorModels: { deepseek_harness: 'deepseek-v4.1-pro' },
    });
    invalidateConfiguredModelCache();
    // Skip live CLI/provider discovery: the payload contract is what this test pins.
    (mcpServer as any).modelCatalog = {
      getAll: async () => ({
        deepseek_harness: {
          agent: 'deepseek_harness',
          models: [
            { id: 'deepseek-v4.1-pro' },
            { id: 'deepseek-v4.1-flash' },
          ],
          source: 'config',
          updatedAt: new Date().toISOString(),
        },
      }),
    };

    try {
      const result = payload(await call('list_agent_models', { targetAgent: 'deepseek_harness' }));
      const dsh = result.agents.deepseek_harness;
      assert.strictEqual(dsh.configuredModel, 'deepseek-v4.1-flash');
      assert.strictEqual(dsh.initiatorModel, 'deepseek-v4.1-pro');
      // The receiver default still leads the catalogue and is tagged in place.
      assert.strictEqual(dsh.models[0].id, 'deepseek-v4.1-flash');
      assert.match(dsh.models[0].hint, /configured default/);
      assert.match(result.hint, /sender-side default/);
    } finally {
      saveModelDefaults({}, home, { initiatorModels: {} });
      invalidateConfiguredModelCache();
    }
  });

  test('get_thread_details preserves legacy compacted rounds and bounds ordinary history', async () => {
    const call = async (name: string, args: any) =>
      mcpServer.handleRpcMessage({
        jsonrpc: '2.0',
        id: 61,
        method: 'tools/call',
        params: { name, arguments: args },
      });
    const payload = (res: any) => JSON.parse(res.result.content[0].text);

    const threadId = 'thread_capsule_projection';
    const longOutput = 'A'.repeat(9_000);
    const legacyOriginal = 'legacy original output '.repeat(400);
    const now = new Date().toISOString();
    const round = (
      roundNumber: number,
      type: 'initial' | 'rework',
      output: string,
    ): DelegationRound => ({
      round: roundNumber,
      type,
      prompt: `prompt ${roundNumber}`,
      output,
      durationMs: 1,
      status: 'completed',
      timestamp: now,
    });

    taskStore.upsertTask({
    reviewFlow: 'dedicated',
    reviewBootstrap: { phase: 'confirmed', attempts: 1 },
    reviewerSessionCaptured: true,
    reviewerSessionId: ('reviewer-' + (threadId)),
    callerSessionId: ('reviewer-' + (threadId)),
      threadId,
      title: 'capsule projection',
      initiatorAgent: 'codex',
      targetAgent: 'claude_code',
      status: 'reviewing',
      currentRound: 4,
      createdAt: now,
      updatedAt: now,
      receiverSessionId: 'session-abcdef12',
      workspace: testWorkspace(tempDir),
      summary: { lastPromptSnippet: '', lastOutputSnippet: '', totalDurationMs: 3 },
      rounds: [
        {
          ...round(1, 'initial', 'legacy compact summary card'),
          isCompacted: true,
          compactSummary: { headline: 'legacy compact summary', touchedFiles: [], resolvedIssues: [], longTermConstraints: [], metrics: { originalChars: legacyOriginal.length, compactedChars: 27, compressionRatio: 0.01, compactedAt: now, source: 'deterministic_truncation' } },
          rawOutputFilePath: roundOutputArchivePath(threadId, 1, tempDir),
        },
        round(2, 'rework', longOutput),
        round(3, 'rework', longOutput),
        round(4, 'rework', 'latest output'),
      ],
    });

    const legacyArchive = roundOutputArchivePath(threadId, 1, tempDir);
    fs.mkdirSync(path.dirname(legacyArchive), { recursive: true });
    fs.writeFileSync(legacyArchive, legacyOriginal, 'utf8');

    // Default view: latest verbatim, older oversized rounds excerpted, no logs.
    const details = payload(await call('get_thread_details', { threadId }));
    assert.strictEqual(details.rounds[3].output, 'latest output');
    assert.equal(details.rounds[0].isCompacted, true);
    assert.equal(details.rounds[0].compactSummary.headline, 'legacy compact summary');
    assert.equal(details.rounds[0].output, 'legacy compact summary card');
    assert.strictEqual(details.rounds[1].outputTruncated, true);
    assert.ok(details.rounds[1].output.length < longOutput.length);
    assert.match(details.rounds[1].recallHint, /get_round_raw_log/);
    assert.strictEqual(details.recentLogs, undefined, 'log dump is opt-in');
    assert.ok(details.fullHistoryHint);

    // Opting in still returns the unbounded history.
    const full = payload(await call('get_thread_details', { threadId, includeRawLogs: true }));
    assert.strictEqual(full.rounds[1].output.length, longOutput.length);
    assert.ok(typeof full.recentLogs === 'string');

    // Paged raw log: the archive is served in bounded windows.
    const archive = roundOutputArchivePath(threadId, 2, tempDir);
    fs.mkdirSync(path.dirname(archive), { recursive: true });
    fs.writeFileSync(archive, longOutput, 'utf8');

    const first = payload(
      await call('get_round_raw_log', { threadId, round: 2, maxBytes: 100 }),
    );
    assert.strictEqual(first.available, true);
    assert.strictEqual(first.content.length, 100);
    assert.strictEqual(first.truncated, true);
    assert.strictEqual(first.totalBytes, 9_000);

    const legacyPage = payload(await call('get_round_raw_log', { threadId, round: 1, maxBytes: 80 }));
    assert.equal(legacyPage.available, true);
    assert.equal(legacyPage.content, legacyOriginal.slice(0, 80));
    assert.equal(legacyPage.isCompacted, true);

    const second = payload(
      await call('get_round_raw_log', {
        threadId,
        round: 2,
        offsetBytes: first.nextOffset,
        maxBytes: 100,
      }),
    );
    assert.strictEqual(second.startOffset, 100);
    assert.strictEqual(second.content.length, 100);

    // `maxBytes` is clamped, never trusted as-is.
    const clamped = payload(
      await call('get_round_raw_log', { threadId, round: 2, maxBytes: 10_000_000 }),
    );
    assert.ok(clamped.content.length <= 200_000);
  });

  test('get_merge_log reads bounded pages from the task-owned log', async () => {
    const threadId = 'thread_merge_log_page'; const now = new Date().toISOString();
    const logPath = path.join(tempDir, 'tasks', threadId, 'merge_log', `${threadId}_merge_1.log`);
    fs.mkdirSync(path.dirname(logPath), { recursive: true }); fs.writeFileSync(logPath, 'abcdefghij');
    taskStore.upsertTask({
    reviewFlow: 'dedicated',
    reviewBootstrap: { phase: 'confirmed', attempts: 1 },
    reviewerSessionCaptured: true,
    reviewerSessionId: ('reviewer-' + (threadId)),
    callerSessionId: ('reviewer-' + (threadId)), threadId, title: 'merge log', initiatorAgent: 'codex', targetAgent: 'claude_code',
      status: 'reviewing', currentRound: 1, createdAt: now, updatedAt: now, receiverSessionId: 'session-abcdef12',
      workspace: testWorkspace(tempDir), summary: { lastPromptSnippet: '', lastOutputSnippet: '', totalDurationMs: 0 }, rounds: [],
      mergeHistory: [{ id: 'one', number: 1, at: now, phase: 'conflict', result: 'failed', logPath }] });
    const res = await mcpServer.handleRpcMessage({ jsonrpc: '2.0', id: 800, method: 'tools/call',
      params: { name: 'get_merge_log', arguments: { threadId, number: 1, offset: 2, limit: 4 } } });
    const page = JSON.parse(res.result.content[0].text);
    assert.equal(page.content, 'cdef'); assert.equal(page.nextOffset, 6); assert.equal(page.size, 10);
  });

  test('get_merge_log resolves decision and legacy file numbers but rejects paths outside the task log', async () => {
    const threadId = 'thread_merge_log_mapping'; const now = new Date().toISOString();
    const dir = path.join(tempDir, 'tasks', threadId, 'merge_log'); fs.mkdirSync(dir, { recursive: true });
    const logPath = path.join(dir, `${threadId}_merge_2.log`); fs.writeFileSync(logPath, 'abcdefghij');
    const decisionLog = path.join(dir, `${threadId}_merge_9.log`); fs.writeFileSync(decisionLog, 'decision context');
    const outside = path.join(tempDir, `${threadId}_merge_2.log`); fs.writeFileSync(outside, 'private');
    taskStore.upsertTask({
    reviewFlow: 'dedicated',
    reviewBootstrap: { phase: 'confirmed', attempts: 1 },
    reviewerSessionCaptured: true,
    reviewerSessionId: ('reviewer-' + (threadId)),
    callerSessionId: ('reviewer-' + (threadId)), threadId, title: 'merge log', initiatorAgent: 'codex', targetAgent: 'claude_code',
      status: 'reviewing', currentRound: 1, createdAt: now, updatedAt: now, receiverSessionId: 'session-abcdef12',
      workspace: testWorkspace(tempDir), summary: { lastPromptSnippet: '', lastOutputSnippet: '', totalDurationMs: 0 }, rounds: [],
      mergeHistory: [
        { id: 'legacy', number: 1, at: now, phase: 'attempt', result: 'started', logPath },
        { id: 'decision', number: 2, at: now, phase: 'decision', result: 'requested', logPath, logNumber: 1 },
        { id: 'outside', number: 3, at: now, phase: 'attempt', result: 'started', logPath: outside, logFileNumber: 2 },
        { id: 'mismatch', number: 4, at: now, phase: 'attempt', result: 'started', logPath, logFileNumber: 1 },
        { id: 'new', number: 5, at: now, phase: 'attempt', result: 'started', logPath: decisionLog, logFileNumber: 9 },
      ] });
    const legacy = await mcpServer.handleToolCall('get_merge_log', { threadId, number: 1, offset: 2, limit: 4 });
    const decision = await mcpServer.handleToolCall('get_merge_log', { threadId, number: 2, offset: 2, limit: 4 });
    assert.equal(legacy.content, 'cdef'); assert.equal(decision.content, 'cdef');
    await assert.rejects(mcpServer.handleToolCall('get_merge_log', { threadId, number: 3 }), /Invalid merge log path/);
    await assert.rejects(mcpServer.handleToolCall('get_merge_log', { threadId, number: 4 }), /Invalid merge log path/);
    const current = taskStore.getTask(threadId)!;
    const question = { id: 'historical-decision', decisionId: 'historical-decision', number: 6,
      at: now, phase: 'decision' as const, result: 'requested' as const, question: 'Which fix?',
      background: 'background', suggestion: 'suggestion', logPath: decisionLog, logNumber: 5, logFileNumber: 9 };
    taskStore.upsertTask({ ...current, mergeHistory: [...(current.mergeHistory || []), question] });
    assert.equal(question.logNumber, 5); assert.equal(question.logFileNumber, 9);
    const context = await mcpServer.handleToolCall('get_merge_log', { threadId, number: question.number, limit: 8 });
    assert.equal(context.content, 'decision');
  });

  test('historical merge_failed records stay readable but cannot retry through V2 controls', async () => {
    const threadId = 'thread_merge_failed_control'; const now = new Date().toISOString();
    taskStore.upsertTask({
    reviewFlow: 'dedicated',
    reviewBootstrap: { phase: 'confirmed', attempts: 1 },
    reviewerSessionCaptured: true,
    reviewerSessionId: 'reviewer-session', threadId, title: 'merge failure', initiatorAgent: 'codex', targetAgent: 'claude_code', status: 'failed', failure: { stage: 'merge', reason: 'conflict', at: now }, failureRevision: 1,
      currentRound: 1, createdAt: now, updatedAt: now, receiverSessionId: 'session-abcdef12', callerSessionId: 'reviewer-session',
      workspace: testWorkspace(tempDir), summary: { lastPromptSnippet: '', lastOutputSnippet: '', totalDurationMs: 0 }, rounds: [],
      mergeControl: { revision: 1, retryGeneration: 0, consecutiveRetries: 6, failureFingerprint: 'failure' } });
      for (const name of ['approve_task', 'request_rework', 'retry_task', 'retarget_task']) {
        await assert.rejects(() => mcpServer.handleToolCall(name, { threadId }), /HISTORICAL_TASK_READ_ONLY/);
    }
    const beforeRetry = taskStore.getTask(threadId)!;
    await assert.rejects(() => mcpServer.handleToolCall('retry_merge', { threadId }), /HISTORICAL_TASK_READ_ONLY/);
    assert.deepEqual(taskStore.getTask(threadId), beforeRetry);
      taskStore.upsertTask({ ...taskStore.getTask(threadId)!, status: 'failed', failure: { stage: 'merge', reason: 'conflict', at: now }, execution: {
        version: 2, revision: 1, operationId: 'merge-failed-live-op', phase: 'merge', round: 1,
        generation: 1, attempt: 1, autoRetriesUsed: 0,
        run: { id: 'merge-failed-live-run', owner: { pid: process.pid }, state: 'active', step: 'executing', startedAt: now, spawnIntentAt: now },
        budget: { limitMs: 120_000, spentActiveMs: 0, maxAutoRetries: 2 },
      } });
      const paused = await mcpServer.handleToolCall('pause_task', { threadId, reason: 'pause failed merge run' });
      assert.equal(paused.status, 'STOPPING');
      assert.equal(taskStore.reloadTask(threadId)?.status, 'paused');
      assert.equal(taskStore.reloadTask(threadId)?.execution?.run?.state, 'stopping');
  });

  test('get_task_token_usage reports task rollup and single-round detail', async () => {
    const call = async (name: string, args: any) =>
      mcpServer.handleRpcMessage({
        jsonrpc: '2.0',
        id: 62,
        method: 'tools/call',
        params: { name, arguments: args },
      });
    const payload = (res: any) => JSON.parse(res.result.content[0].text);

    const threadId = 'thread_token_usage';
    const now = new Date().toISOString();
    const usage = (
      total: number,
      prompt: number,
      output: number,
    ): import('../bridge/types').TokenUsageMetrics => ({
      uncachedInputTokens: prompt - 10,
      cacheReadTokens: 10,
      cacheWriteTokens: 0,
      promptTokens: prompt,
      outputTokens: output,
      totalTokens: total,
      agent: 'codex',
      model: 'gpt-6-sol',
      source: 'native_reported',
      available: true,
      attempts: 1,
      collectedAt: now,
    });

    taskStore.upsertTask({
    reviewFlow: 'dedicated',
    reviewBootstrap: { phase: 'confirmed', attempts: 1 },
    reviewerSessionCaptured: true,
    reviewerSessionId: ('reviewer-' + (threadId)),
    callerSessionId: ('reviewer-' + (threadId)),
      threadId,
      title: 'token usage',
      initiatorAgent: 'claude_code',
      targetAgent: 'codex',
      status: 'reviewing',
      currentRound: 2,
      createdAt: now,
      updatedAt: now,
      receiverSessionId: 'session-token-01',
      workspace: testWorkspace(tempDir),
      summary: { lastPromptSnippet: '', lastOutputSnippet: '', totalDurationMs: 2 },
      rounds: [
        {
          round: 1,
          type: 'initial',
          prompt: 'p1',
          output: 'o1',
          durationMs: 1,
          status: 'completed',
          timestamp: now,
          executorAgent: 'codex',
          executorModel: 'gpt-6-sol',
          tokenUsage: usage(1_200, 1_000, 200),
        },
        {
          round: 2,
          type: 'rework',
          prompt: 'p2',
          output: 'o2',
          durationMs: 1,
          status: 'completed',
          timestamp: now,
          executorAgent: 'codex',
          executorModel: 'gpt-6-sol',
          tokenUsage: usage(800, 600, 200),
        },
      ],
    });

    const whole = payload(await call('get_task_token_usage', { threadId }));
    assert.strictEqual(whole.tokenUsage.totalTokens, 2_000);
    assert.strictEqual(whole.tokenUsage.totalPromptTokens, 1_600);
    assert.strictEqual(whole.tokenUsage.totalOutputTokens, 400);
    assert.strictEqual(whole.tokenUsage.measuredRounds, 2);
    assert.strictEqual(whole.tokenUsage.byAgent.codex, 2_000);
    assert.strictEqual(whole.rounds.length, 2);
    assert.strictEqual(whole.rounds[0].tokenUsage.totalTokens, 1_200);

    const single = payload(await call('get_task_token_usage', { threadId, round: 1 }));
    assert.strictEqual(single.round, 1);
    assert.strictEqual(single.tokenUsage.totalTokens, 1_200);
    assert.strictEqual(single.taskTotal.totalTokens, 2_000);

    // The details payload also carries the derived rollup.
    const details = payload(await call('get_thread_details', { threadId }));
    assert.strictEqual(details.tokenUsage.totalTokens, 2_000);
  });

  test('disposing the current execution controller clears its process singleton', () => {
    const controller = new ExecutionController(taskStore, runner, callbackManager,
      reworkController.getMergeCoordinator(), undefined,
      { storageDir: tempDir, standingScanIntervalMs: 0 } as any);
    assert.strictEqual(ExecutionController.getInstance(), controller);
    controller.dispose();
    assert.strictEqual(ExecutionController.getInstance(), undefined);
  });

  test('should hide forwarding tools and reject them while acting as a task receiver', async () => {
    const savedReceiver = process.env.MESH_TASK_RECEIVER;
    const savedThread = process.env.MESH_TASK_THREAD_ID;
    try {
      process.env.MESH_TASK_RECEIVER = '1';
      process.env.MESH_TASK_THREAD_ID = 'thread_receiver_1';

      // The model should not even see new-work tools.
      const toolNames = (await mcpServer.getToolDefinitions()).map(tool => tool.name);
      assert.ok(!toolNames.includes('dispatch_task'));
      assert.ok(!toolNames.includes('list_task_templates'));
      await assert.rejects(mcpServer.handleToolCall('list_task_templates', {}), /receiver/i);
      assert.ok(!toolNames.includes('invoke_agent'));
      assert.ok(toolNames.includes('request_rework'));
      assert.ok(toolNames.includes('approve_task'));

      // And direct JSON-RPC calls are rejected even if the client cached them.
      const dispatchRes = await mcpServer.handleRpcMessage({
        jsonrpc: '2.0',
        id: 30,
        method: 'tools/call',
        params: {
          name: 'dispatch_task',
          arguments: { workspaceRoot: process.cwd(), targetAgent: 'codex', title: 'nested', prompt: 'do more work' },
        },
      });
      assert.match(dispatchRes.error.message, /receiver/i);
      assert.match(dispatchRes.error.message, /forward/i);

      const invokeRes = await mcpServer.handleRpcMessage({
        jsonrpc: '2.0',
        id: 31,
        method: 'tools/call',
        params: {
          name: 'invoke_agent',
          arguments: { targetAgent: 'codex', prompt: 'nested query' },
        },
      });
      assert.match(invokeRes.error.message, /receiver/i);

      // A receiver must not drive the review loop of the task it is executing.
      const reworkRes = await mcpServer.handleRpcMessage({
        jsonrpc: '2.0',
        id: 32,
        method: 'tools/call',
        params: {
          name: 'request_rework',
          arguments: { threadId: 'thread_receiver_1', feedback: 'again' },
        },
      });
      assert.match(reworkRes.error.message, /receiver/i);

      // Nor pause/delete the task it is currently executing.
      const pauseRes = await mcpServer.handleRpcMessage({
        jsonrpc: '2.0',
        id: 33,
        method: 'tools/call',
        params: {
          name: 'pause_task',
          arguments: { threadId: 'thread_receiver_1', reason: 'self pause' },
        },
      });
      assert.match(pauseRes.error.message, /receiver/i);

      const deleteRes = await mcpServer.handleRpcMessage({
        jsonrpc: '2.0',
        id: 34,
        method: 'tools/call',
        params: {
          name: 'delete_task',
          arguments: { threadId: 'thread_receiver_1', reason: 'self delete' },
        },
      });
      assert.match(deleteRes.error.message, /receiver/i);

      // Nor move its own task to another agent/model.
      const retargetRes = await mcpServer.handleRpcMessage({
        jsonrpc: '2.0',
        id: 36,
        method: 'tools/call',
        params: {
          name: 'retarget_task',
          arguments: { threadId: 'thread_receiver_1', targetAgent: 'codex' },
        },
      });
      assert.match(retargetRes.error.message, /receiver/i);

      const mrRes = await mcpServer.handleRpcMessage({
        jsonrpc: '2.0',
        id: 35,
        method: 'tools/call',
        params: {
          name: 'record_merge_request',
          arguments: {
            threadId: 'thread_receiver_1',
            url: 'https://example.com/mr/1',
          },
        },
      });
      assert.match(mrRes.error.message, /receiver/i);
    } finally {
      if (savedReceiver === undefined) delete process.env.MESH_TASK_RECEIVER;
      else process.env.MESH_TASK_RECEIVER = savedReceiver;
      if (savedThread === undefined) delete process.env.MESH_TASK_THREAD_ID;
      else process.env.MESH_TASK_THREAD_ID = savedThread;
    }
  });

  test('should detect a receiver by the pid of the launched task process when the host scrubs the environment', async () => {
    // Codex hands its MCP servers ONLY the `env` table from config.toml, and
    // DeepSeek Harness scrubs inherited variables, so MESH_TASK_RECEIVER never
    // arrives. The bridge therefore also matches the pid of the CLI it launched.
    // Before this channel existed a receiver could silently dispatch a nested
    // task, which produced chains of tasks each delegating the same blocked brief.
    const savedReceiver = process.env.MESH_TASK_RECEIVER;
    const savedThread = process.env.MESH_TASK_THREAD_ID;
    const savedRound = process.env.MESH_TASK_ROUND;
    const registry = new TaskExecutionRegistry(tempDir);
    const originalPpid = Object.getOwnPropertyDescriptor(process, 'ppid');
    let registration: ReturnType<TaskExecutionRegistry['begin']> | undefined;
    try {
      delete process.env.MESH_TASK_RECEIVER;
      delete process.env.MESH_TASK_THREAD_ID;
      delete process.env.MESH_TASK_ROUND;

      const threadId = 'thread_receiver_by_pid';
      registration = registry.begin(threadId, 2, 'codex', tempDir, 'developer');
      // The MCP server the agent spawns is a child of the CLI the bridge
      // launched, so its ppid is the recorded child pid.
      registry.attachChildPid(4321, registration);
      Object.defineProperty(process, 'ppid', { value: 4321, configurable: true });

      const toolNames = (await mcpServer.getToolDefinitions()).map(tool => tool.name);
      assert.ok(!toolNames.includes('dispatch_task'), 'forwarding tools must stay hidden');
      assert.ok(toolNames.includes('approve_task'));

      const dispatchRes = await mcpServer.handleRpcMessage({
        jsonrpc: '2.0',
        id: 40,
        method: 'tools/call',
        params: {
          name: 'dispatch_task',
          arguments: { workspaceRoot: process.cwd(), targetAgent: 'codex', title: 'nested', prompt: 'delegate again' },
        },
      });
      assert.match(dispatchRes.error.message, /receiver/i);
      assert.match(dispatchRes.error.message, /thread_receiver_by_pid/);

      // The receiver must not drive its own task's review loop either.
      const reworkRes = await mcpServer.handleRpcMessage({
        jsonrpc: '2.0',
        id: 41,
        method: 'tools/call',
        params: {
          name: 'request_rework',
          arguments: { threadId, feedback: 'again' },
        },
      });
      assert.match(reworkRes.error.message, /receiver|not its initiator/i);
    } finally {
      if (originalPpid) Object.defineProperty(process, 'ppid', originalPpid);
      if (registration) registry.end(registration);
      registry.dispose();
      if (savedReceiver === undefined) delete process.env.MESH_TASK_RECEIVER;
      else process.env.MESH_TASK_RECEIVER = savedReceiver;
      if (savedThread === undefined) delete process.env.MESH_TASK_THREAD_ID;
      else process.env.MESH_TASK_THREAD_ID = savedThread;
      if (savedRound === undefined) delete process.env.MESH_TASK_ROUND;
      else process.env.MESH_TASK_ROUND = savedRound;
    }
  });

  test('should not treat an unrelated process as a receiver when no execution record matches its pid', async () => {
    const savedReceiver = process.env.MESH_TASK_RECEIVER;
    const originalPpid = Object.getOwnPropertyDescriptor(process, 'ppid');
    try {
      delete process.env.MESH_TASK_RECEIVER;
      Object.defineProperty(process, 'ppid', { value: 987654, configurable: true });

      const toolNames = (await mcpServer.getToolDefinitions()).map(tool => tool.name);
      assert.ok(toolNames.includes('dispatch_task'), 'a normal caller keeps the forwarding tools');
    } finally {
      if (originalPpid) Object.defineProperty(process, 'ppid', originalPpid);
      if (savedReceiver === undefined) delete process.env.MESH_TASK_RECEIVER;
      else process.env.MESH_TASK_RECEIVER = savedReceiver;
    }
  });

  test('Windows receiver ancestry rejects a reused PID and blocks forwarding if ancestry is unavailable', {
    skip: process.platform !== 'win32',
  }, async t => {
    const candidate = { threadId: 'thread_windows_developer', round: 1, process: { pid: 4321, birthId: '123' } };
    t.mock.method(taskStore, 'listDeveloperRunProcesses', () => [candidate]);
    const ancestors = t.mock.method(platform, 'getWindowsProcessAncestorPids', async () => new Set([4321]));
    t.mock.method(platform, 'getProcessBirthIds', async () => new Map([[4321, '456']]));

    const visible = await mcpServer.getToolDefinitions();
    assert.ok(visible.some(tool => tool.name === 'dispatch_task'), 'a reused PID must not mark an ordinary caller as receiver');

    ancestors.mock.mockImplementation(async () => { throw new Error('CIM offline'); });
    const hidden = await mcpServer.getToolDefinitions();
    assert.ok(!hidden.some(tool => tool.name === 'dispatch_task'));
    await assert.rejects(mcpServer.handleToolCall('dispatch_task', {}), /RECEIVER_IDENTITY_UNVERIFIED/);
    assert.deepEqual(await mcpServer.handleToolCall('list_recent_tasks', { limit: 1 }), []);
  });

  test('should never treat a reviewer or bootstrap round as a task receiver', async () => {
    // A reviewer round is registered against the SAME thread and also binds the
    // reviewer CLI pid. If the pid channel matched those records, the conversation
    // whose job is to confirm the task would lose `dispatch_task`.
    const savedReceiver = process.env.MESH_TASK_RECEIVER;
    const registry = new TaskExecutionRegistry(tempDir);
    const originalPpid = Object.getOwnPropertyDescriptor(process, 'ppid');
    const registrations: Array<ReturnType<TaskExecutionRegistry['begin']>> = [];
    try {
      delete process.env.MESH_TASK_RECEIVER;
      for (const [role, pid, threadId] of [
        ['reviewer', 5101, 'thread_reviewer_role'],
        ['bootstrap', 5102, 'thread_bootstrap_role'],
        ['maintenance', 5103, 'thread_maintenance_role'],
      ] as const) {
        const registration = registry.begin(threadId, 1, 'codex', tempDir, role);
        registry.attachChildPid(pid, registration);
        registrations.push(registration);
        Object.defineProperty(process, 'ppid', { value: pid, configurable: true });
        assert.strictEqual(registry.findByChildPid(pid), undefined, `${role} must not resolve as a receiver`);
      }
      Object.defineProperty(process, 'ppid', { value: 5101, configurable: true });
      const toolNames = (await mcpServer.getToolDefinitions()).map(tool => tool.name);
      assert.ok(toolNames.includes('dispatch_task'), 'a reviewer keeps its forwarding tools');
    } finally {
      if (originalPpid) Object.defineProperty(process, 'ppid', originalPpid);
      for (const registration of registrations) registry.end(registration);
      registry.dispose();
      if (savedReceiver === undefined) delete process.env.MESH_TASK_RECEIVER;
      else process.env.MESH_TASK_RECEIVER = savedReceiver;
    }
  });

  test('should execute query_agent_mesh_status and return mesh info', async () => {
    const statusCall = {
      jsonrpc: '2.0',
      id: 20,
      method: 'tools/call',
      params: {
        name: 'query_agent_mesh_status',
        arguments: {},
      },
    };

    const res = await mcpServer.handleRpcMessage(statusCall);
    assert.strictEqual(res.id, 20);
    const data = JSON.parse(res.result.content[0].text);
    assert.ok(data.activeAgent);
    assert.ok(data.agents.antigravity);
    assert.ok(data.agents.claude_code);
    assert.ok(data.agents.codex);
  });

  test('MCP v2 retry_task and resume_task reject a live child without clearing its run or generation', async () => {
    const controller = new ExecutionController(taskStore, runner, callbackManager,
      reworkController.getMergeCoordinator(), undefined,
      { storageDir: tempDir, standingScanIntervalMs: 0 } as any);
    let child: ReturnType<typeof spawn> | undefined;
    const oldExecute = runner.execute;
    let executions = 0;
    runner.execute = async (...args: any[]) => { executions++; return oldExecute.apply(runner, args as any); };
    try {
      child = spawn(process.execPath, ['-e', 'setInterval(()=>{},1000)'], { stdio: 'ignore', windowsHide: true });
      await new Promise<void>((resolve, reject) => { child!.once('error', reject); child!.once('spawn', resolve); });
      const pid = child.pid!;
      const birthId = getProcessBirthId(pid);
      assert.ok(birthId);
      const makeV2 = (threadId: string, status: 'failed' | 'paused') => ({
        threadId, title: threadId, initiatorAgent: 'codex', targetAgent: 'claude_code',
        status, currentRound: 1, createdAt: new Date().toISOString(), updatedAt: new Date().toISOString(),
        receiverSessionId: `receiver-${threadId}`, receiverSessionCaptured: true,
        reviewerSessionId: `reviewer-${threadId}`, reviewFlow: 'dedicated',
        workspace: testWorkspace(process.cwd()),
        reviewBootstrap: { phase: 'confirmed', attempts: 1 }, rounds: [],
        summary: { lastPromptSnippet: '', lastOutputSnippet: '', totalDurationMs: 0 },
        execution: {
          version: 2, revision: 1, operationId: `op-${threadId}`, phase: 'develop', round: 1,
          generation: 7, attempt: 1, autoRetriesUsed: 0,
          budget: { limitMs: 120 * 60 * 1000, spentActiveMs: 25, maxAutoRetries: 2 },
          run: {
            id: `run-${threadId}`, role: 'developer', owner: { pid: process.pid, birthId: getProcessBirthId(process.pid) },
            child: { pid, birthId }, subtrees: [{ root: { pid, birthId }, descendants: [] }],
            step: 'executing', state: 'active', startedAt: new Date().toISOString(),
            spawnIntentAt: new Date().toISOString(), registeredAt: new Date().toISOString(),
          },
        },
      });
      const retryThread: any = makeV2('mcp-v2-live-retry', 'failed');
      const resumeThread: any = makeV2('mcp-v2-live-resume', 'paused');
      taskStore.upsertTask(retryThread);
      taskStore.upsertTask(resumeThread);

      for (const [name, threadId] of [['retry_task', retryThread.threadId], ['resume_task', resumeThread.threadId]] as const) {
        const response = await mcpServer.handleRpcMessage({
          jsonrpc: '2.0', id: 801, method: 'tools/call', params: { name, arguments: { threadId } },
        });
        assert.equal(response.error?.code, -32000, `${name} reports an actionable rejection`);
        assert.match(response.error?.message || '', /previous run exit is not confirmed/);
        const after = taskStore.reloadTask(threadId)!;
        assert.equal(after.execution?.run?.id, `run-${threadId}`);
        assert.equal(after.execution?.generation, 7);
      }
      assert.equal(executions, 0, 'neither control path starts a replacement runner');
    } finally {
      runner.execute = oldExecute;
      controller.dispose();
      if (child && child.exitCode === null && child.signalCode === null) {
        const closed = new Promise<void>((resolve) => child!.once('close', () => resolve()));
        try { child.kill('SIGKILL'); } catch {}
        await closed;
      }
    }
  });

  test('decision requests use one bound receiver identity for admission and default resume point', async () => {
    const controller = new ExecutionController(taskStore, runner, callbackManager, reworkController.getMergeCoordinator(), undefined,
      { storageDir: tempDir, standingScanIntervalMs: 0 } as any);
    const savedReceiver = process.env.MESH_TASK_RECEIVER, savedThread = process.env.MESH_TASK_THREAD_ID;
    const registry = new TaskExecutionRegistry(tempDir);
    const originalPpid = Object.getOwnPropertyDescriptor(process, 'ppid');
    let registration: ReturnType<TaskExecutionRegistry['begin']> | undefined;
    const original = controller.requestTaskDecision;
    const calls: any[] = [];
    controller.requestTaskDecision = (async (id: string, input: any) => { calls.push({ id, input }); return { id: 'decision-1' }; }) as any;
    const thread = createThread('decision-identity');
    taskStore.upsertTask(thread);
    try {
      process.env.MESH_TASK_RECEIVER = '1'; process.env.MESH_TASK_THREAD_ID = thread.threadId;
      await mcpServer.handleToolCall('request_task_decision', { threadId: thread.threadId, question: 'q' });
      assert.equal(calls[0].input.resumePoint, 'continue_develop');
      await assert.rejects(mcpServer.handleToolCall('request_task_decision', { threadId: 'other', question: 'q' }), /Task thread not found|cannot request decisions/);
      delete process.env.MESH_TASK_THREAD_ID;
      await assert.rejects(mcpServer.handleToolCall('request_task_decision', { threadId: thread.threadId, question: 'q' }), /only for its own task/);
      delete process.env.MESH_TASK_RECEIVER;
      registration = registry.begin(thread.threadId, 1, 'claude_code', tempDir, 'developer');
      registry.attachChildPid(4321, registration);
      Object.defineProperty(process, 'ppid', { value: 4321, configurable: true });
      await mcpServer.handleToolCall('request_task_decision', { threadId: thread.threadId, question: 'q' });
      assert.equal(calls[1].input.resumePoint, 'continue_develop');
      const other = createThread('decision-other'); taskStore.upsertTask(other);
      await assert.rejects(mcpServer.handleToolCall('request_task_decision', { threadId: other.threadId, question: 'q' }), /cannot request decisions/);
      registry.end(registration); registration = undefined;
      if (originalPpid) Object.defineProperty(process, 'ppid', originalPpid);
      await assert.rejects(mcpServer.handleToolCall('request_task_decision', { threadId: thread.threadId, question: 'q' }), /reviewer run and fixed reviewer session/);
      assert.equal(calls.length, 2);
    } finally {
      controller.requestTaskDecision = original; controller.dispose();
      if (registration) registry.end(registration); registry.dispose();
      if (originalPpid) Object.defineProperty(process, 'ppid', originalPpid);
      if (savedReceiver === undefined) delete process.env.MESH_TASK_RECEIVER; else process.env.MESH_TASK_RECEIVER = savedReceiver;
      if (savedThread === undefined) delete process.env.MESH_TASK_THREAD_ID; else process.env.MESH_TASK_THREAD_ID = savedThread;
    }
  });

  test('MCP decision keeps a v2 spawn-intent run until owner/child exit acknowledgement; answer is durable next', async () => {
    const controller = new ExecutionController(taskStore, runner, callbackManager,
      reworkController.getMergeCoordinator(), undefined,
      { storageDir: tempDir, standingScanIntervalMs: 0 } as any);
    const oldReceiver = process.env.MESH_TASK_RECEIVER;
    const oldThread = process.env.MESH_TASK_THREAD_ID;
    const children: ReturnType<typeof spawn>[] = [];
    const ownerBirthId = getProcessBirthId(process.pid);
    assert.ok(ownerBirthId);
    const makeRun = (threadId: string, child?: { pid: number; birthId: string }) => ({
      threadId, title: threadId, initiatorAgent: 'codex', targetAgent: 'claude_code',
      status: 'running', currentRound: 1, createdAt: new Date().toISOString(), updatedAt: new Date().toISOString(),
      receiverSessionId: `receiver-${threadId}`, receiverSessionCaptured: true,
      reviewerSessionId: `reviewer-${threadId}`, reviewFlow: 'dedicated',
      reviewBootstrap: { phase: 'confirmed', attempts: 1 }, workspace: testWorkspace(process.cwd()),
      rounds: [{ round: 1, type: 'initial', prompt: 'work', status: 'running', durationMs: 0, timestamp: new Date().toISOString() }],
      summary: { lastPromptSnippet: '', lastOutputSnippet: '', totalDurationMs: 0 },
      execution: {
        version: 2, revision: 1, operationId: `op-${threadId}`, phase: 'develop', round: 1,
        generation: 3, attempt: 1, autoRetriesUsed: 0,
        budget: { limitMs: 120 * 60 * 1000, spentActiveMs: 10, maxAutoRetries: 2 },
        run: {
          id: `run-${threadId}`, role: 'developer', owner: { pid: process.pid, birthId: ownerBirthId },
          ...(child ? { child: { pid: child.pid, birthId: child.birthId }, subtrees: [{ root: child, descendants: [] }], registeredAt: new Date().toISOString() } : {}),
          step: child ? 'spawning' : 'spawning', state: 'starting', spawnIntentAt: new Date().toISOString(), startedAt: new Date().toISOString(),
        },
      },
    });
    try {
      process.env.MESH_TASK_RECEIVER = '1';
      const noBindingId = 'mcp-v2-decision-no-binding';
      process.env.MESH_TASK_THREAD_ID = noBindingId;
      taskStore.upsertTask(makeRun(noBindingId) as any);
      const request = await mcpServer.handleRpcMessage({
        jsonrpc: '2.0', id: 821, method: 'tools/call',
        params: { name: 'request_task_decision', arguments: { threadId: noBindingId, question: 'Need direction', resumePoint: 'continue_develop' } },
      });
      assert.equal(request.error, undefined);
      let persisted = taskStore.reloadTask(noBindingId)!;
      assert.equal(persisted.status, 'wait_decision');
      assert.equal(persisted.execution?.run?.id, `run-${noBindingId}`);
      assert.equal(persisted.execution?.run?.state, 'stopping');
      assert.equal(persisted.execution?.run?.unconfirmed, true, 'spawn intent without a bound child is not treated as no-spawn proof');

      const noBindingDecisionId = persisted.decision!.id;
      const answerScript = `const {TaskStore}=require(${JSON.stringify(require.resolve('../bridge/task-store'))});
        const {ExecutionController}=require(${JSON.stringify(require.resolve('../bridge/execution-controller'))});
        const store=new TaskStore(${JSON.stringify(tempDir)});
        const controller=new ExecutionController(store,{execute:async()=>{throw new Error('unexpected spawn')}},{},{},undefined,{storageDir:${JSON.stringify(tempDir)},standingScanIntervalMs:0});
        controller.submitTaskDecision(${JSON.stringify(noBindingId)},${JSON.stringify(noBindingDecisionId)},'Proceed carefully').then(()=>{process.stdout.write('answered');controller.dispose();store.dispose()}).catch(e=>{process.stderr.write(String(e.stack||e));controller.dispose();store.dispose();process.exitCode=1});`;
      const answerProcess = spawnSync(process.execPath, ['-e', answerScript], { encoding: 'utf8', windowsHide: true });
      assert.equal(answerProcess.status, 0, answerProcess.stderr);
      assert.equal(answerProcess.stdout, 'answered', 'a separate real control process may durably answer without clearing the uncertain run');
      persisted = taskStore.reloadTask(noBindingId)!;
      assert.equal(persisted.execution?.run?.id, `run-${noBindingId}`);
      assert.equal(persisted.execution?.next?.sourceRunId, `run-${noBindingId}`);
      assert.equal(persisted.status, 'wait_decision', 'answer is durable while previous run remains protected');

      const child = spawn(process.execPath, ['-e', 'setInterval(()=>{},1000)'], { stdio: 'ignore', windowsHide: true });
      children.push(child);
      await new Promise<void>((resolve, reject) => { child.once('error', reject); child.once('spawn', resolve); });
      const childBirthId = getProcessBirthId(child.pid!);
      assert.ok(childBirthId);
      const childThreadId = 'mcp-v2-decision-bound-child';
      taskStore.upsertTask(makeRun(childThreadId, { pid: child.pid!, birthId: childBirthId }) as any);
      process.env.MESH_TASK_THREAD_ID = childThreadId;
      const childRequest = await mcpServer.handleRpcMessage({
        jsonrpc: '2.0', id: 822, method: 'tools/call',
        params: { name: 'request_task_decision', arguments: { threadId: childThreadId, question: 'Confirm stop', resumePoint: 'continue_develop' } },
      });
      assert.equal(childRequest.error, undefined);
      assert.equal(probeProcessIdentity(child.pid!, childBirthId), 'exited', 'controlled child was stopped and positively observed exited');
      const childState = taskStore.reloadTask(childThreadId)!;
      assert.equal(childState.execution?.run?.id, `run-${childThreadId}`, 'controller-owner exit/release evidence is still required');
      assert.equal(childState.execution?.run?.unconfirmed, true);
      const late = await registerRunChildV2({
        taskStore, threadId: childThreadId,
        identity: { runId: `run-${childThreadId}`, operationId: childState.execution!.operationId, generation: 3, phase: 'develop', round: 1 },
        childPid: child.pid!, childBirthId,
      });
      assert.equal(late.success, false, 'late callback cannot rebind a stopping decision run');
      assert.equal(taskStore.reloadTask(childThreadId)?.execution?.run?.id, `run-${childThreadId}`);
    } finally {
      for (const child of children) {
        if (child.exitCode === null && child.signalCode === null) {
          const closed = new Promise<void>((resolve) => child.once('close', () => resolve()));
          try { child.kill('SIGKILL'); } catch {}
          await closed;
        }
      }
      if (oldReceiver === undefined) delete process.env.MESH_TASK_RECEIVER; else process.env.MESH_TASK_RECEIVER = oldReceiver;
      if (oldThread === undefined) delete process.env.MESH_TASK_THREAD_ID; else process.env.MESH_TASK_THREAD_ID = oldThread;
      controller.dispose();
    }
  });

  test('v2 decision cannot replace a first review-run rework handoff', async () => {
    const controller = new ExecutionController(taskStore, runner, callbackManager,
      reworkController.getMergeCoordinator(), undefined,
      { storageDir: tempDir, standingScanIntervalMs: 0 } as any);
    const ownerBirthId = getProcessBirthId(process.pid)!;
    const createReview = (threadId: string, pendingDecision = false) => {
      const runId = `review-run-${threadId}`;
      const decision = pendingDecision ? {
        id: `decision-${threadId}`, sourceRunId: runId, operationId: `op-${threadId}`, generation: 4,
        phase: 'review', round: 1, question: 'change or approve?', resumePoint: 'continue_review',
        createdAt: new Date().toISOString(),
      } : undefined;
      return {
        threadId, title: threadId, initiatorAgent: 'codex', targetAgent: 'claude_code',
        status: pendingDecision ? 'wait_decision' : 'reviewing', currentRound: 1,
        createdAt: new Date().toISOString(), updatedAt: new Date().toISOString(),
        reviewerSessionId: `reviewer-${threadId}`, reviewerSessionCaptured: true, reviewFlow: 'dedicated',
        reviewBootstrap: { phase: 'confirmed', attempts: 1 }, workspace: testWorkspace(process.cwd()),
        rounds: [{ round: 1, type: 'initial', prompt: 'review work', status: 'completed', durationMs: 1, timestamp: new Date().toISOString() }],
        summary: { lastPromptSnippet: '', lastOutputSnippet: '', totalDurationMs: 1 },
        ...(decision ? { decision, decisions: [decision] } : {}),
        execution: {
          version: 2, revision: 1, operationId: `op-${threadId}`, phase: 'review', round: 1,
          generation: 4, attempt: 0, autoRetriesUsed: 0,
          budget: { limitMs: 120 * 60 * 1000, spentActiveMs: 0, maxAutoRetries: 2 },
          next: { phase: 'develop', round: 2, sourceRunId: runId },
          run: { id: runId, role: 'reviewer', owner: { pid: process.pid, birthId: ownerBirthId },
            state: pendingDecision ? 'stopping' : 'active', step: 'executing', startedAt: new Date().toISOString(), registeredAt: new Date().toISOString() },
        },
      };
    };
    try {
      const requestId = 'v2-decision-existing-rework';
      taskStore.upsertTask(createReview(requestId) as any);
      await assert.rejects(
        controller.requestTaskDecision(requestId, { question: 'Continue reviewing?', resumePoint: 'continue_review' }),
        /already has a durable handoff/,
      );
      let saved = taskStore.reloadTask(requestId)!;
      assert.deepEqual(saved.execution?.next, { phase: 'develop', round: 2, sourceRunId: `review-run-${requestId}` });
      assert.equal(saved.status, 'reviewing');
      assert.equal(saved.decision, undefined);

      const submitId = 'v2-submit-existing-rework';
      taskStore.upsertTask(createReview(submitId, true) as any);
      await assert.rejects(controller.submitTaskDecision(submitId, `decision-${submitId}`, 'continue review'), /cannot replace an existing durable handoff/);
      saved = taskStore.reloadTask(submitId)!;
      assert.deepEqual(saved.execution?.next, { phase: 'develop', round: 2, sourceRunId: `review-run-${submitId}` });
      assert.equal(saved.execution?.run?.id, `review-run-${submitId}`);
      assert.equal(saved.decision?.answer, undefined);
    } finally {
      controller.dispose();
    }
  });

  test('rejects self-dispatch instead of parking a task that can never be reviewed', async () => {
    const call = async (name: string, args: any) =>
      mcpServer.handleRpcMessage({
        jsonrpc: '2.0',
        id: 72,
        method: 'tools/call',
        params: { name, arguments: args },
      });

    // A caller naming itself as the receiver used to create a task whose review
    // callback could never be delivered (the caller session is busy running the
    // round). It must be an error, and nothing may reach the ledger.
    const rejected = await call('dispatch_task', { workspaceRoot: process.cwd(),
      targetAgent: 'codex',
      initiatorAgent: 'codex',
      title: 'Self dispatch',
      prompt: 'do the work',
    });
    assert.ok(rejected.error, 'a self-dispatch must be an error, not a queued task');
    assert.match(
      String(rejected.error.message),
      /configure a sender-side reviewer model/,
    );
    assert.strictEqual(taskStore.getAllTasks().length, 0);

    // The synchronous call follows the same rule, using the caller identity the
    // bridge injects into each agent's MCP process.
    const previous = process.env.MESH_CALLER_AGENT;
    process.env.MESH_CALLER_AGENT = 'codex';
    try {
      const invoked = await call('invoke_agent', { targetAgent: 'codex', prompt: 'say hi' });
      assert.ok(invoked.error);
      assert.match(String(invoked.error.message), /cannot send work to itself/);
    } finally {
      if (previous === undefined) delete process.env.MESH_CALLER_AGENT;
      else process.env.MESH_CALLER_AGENT = previous;
    }
});
  test('reviewer bootstrap confirms the prepared task instead of creating a new one', async () => {
    const home = getBridgeHome();
    const threadId = 'thread_bootstrap_confirm';
    const token = 'bootstrap-token-1';
    taskStore.upsertTask({
      threadId,
      title: 'Prepared task',
      initiatorAgent: 'codex',
      targetAgent: 'claude_code',
      status: 'queued',
      currentRound: 1,
      createdAt: new Date().toISOString(),
      updatedAt: new Date().toISOString(),
      receiverSessionId: 'receiver-bootstrap-1',
      execution: makeBootstrapExecution(threadId),
      workspace: testWorkspace(tempDir),
      reviewFlow: 'dedicated',
      reviewerModel: 'gpt-6-pro',
      targetModel: 'sonnet',
      reviewBootstrap: { phase: 'pending', attempts: 0 },
      summary: { lastPromptSnippet: '', lastOutputSnippet: '', totalDurationMs: 0 },
      rounds: [
        {
          round: 1,
          type: 'initial',
          prompt: 'do it',
          status: 'running',
          durationMs: 0,
          timestamp: new Date().toISOString(),
        },
      ],
    });
    assert.strictEqual(
      writeReviewerBootstrapToken(
        { threadId, token, agent: 'codex', createdAt: new Date().toISOString() },
        home,
      ),
      true,
    );

    const prevBootstrap = process.env.MESH_REVIEW_BOOTSTRAP;
    const prevToken = process.env.MESH_REVIEW_BOOTSTRAP_TOKEN;
    const prevThread = process.env.MESH_REVIEW_THREAD_ID;
    const prevCaller = process.env.MESH_CALLER_AGENT;
    process.env.MESH_REVIEW_BOOTSTRAP = '1';
    process.env.MESH_REVIEW_BOOTSTRAP_TOKEN = token;
    process.env.MESH_REVIEW_THREAD_ID = threadId;
    process.env.MESH_CALLER_AGENT = 'codex';
    try {
      const res = await mcpServer.handleRpcMessage({
        jsonrpc: '2.0',
        id: 90,
        method: 'tools/call',
        params: { name: 'dispatch_task', arguments: {} },
      });
      assert.ok(res.result, JSON.stringify(res));
      const payload = JSON.parse(res.result.content[0].text);
      assert.strictEqual(payload.status, 'DISPATCHED');
      assert.strictEqual(payload.threadId, threadId);
      assert.strictEqual(taskStore.getAllTasks().length, 1, 'no second task was created');

      const stored = taskStore.getTask(threadId)!;
      assert.strictEqual(stored.reviewBootstrap?.phase, 'confirmed');
      assert.strictEqual(stored.status, 'queued');
      assert.strictEqual(readReviewerBootstrapToken(threadId, home), undefined);
    } finally {
      if (prevBootstrap === undefined) delete process.env.MESH_REVIEW_BOOTSTRAP;
      else process.env.MESH_REVIEW_BOOTSTRAP = prevBootstrap;
      if (prevToken === undefined) delete process.env.MESH_REVIEW_BOOTSTRAP_TOKEN;
      else process.env.MESH_REVIEW_BOOTSTRAP_TOKEN = prevToken;
      if (prevThread === undefined) delete process.env.MESH_REVIEW_THREAD_ID;
      else process.env.MESH_REVIEW_THREAD_ID = prevThread;
      if (prevCaller === undefined) delete process.env.MESH_CALLER_AGENT;
      else process.env.MESH_CALLER_AGENT = prevCaller;
      clearReviewerBootstrapToken(threadId, home);
    }
  });

  test('reviewer bootstrap still confirms when the host scrubs the MCP server environment', async () => {
    // Codex passes ONLY the `env` table from config.toml to the MCP servers it
    // spawns, and DeepSeek Harness scrubs inherited variables: MESH_REVIEW_*
    // never arrives. The launched reviewer pid must identify the process instead.
    const home = getBridgeHome();
    const threadId = 'thread_bootstrap_host_pid';
    taskStore.upsertTask({
      threadId,
      title: 'Prepared task behind a closed-env host',
      initiatorAgent: 'codex',
      targetAgent: 'claude_code',
      status: 'queued',
      currentRound: 1,
      createdAt: new Date().toISOString(),
      updatedAt: new Date().toISOString(),
      receiverSessionId: 'receiver-bootstrap-pid',
      execution: makeBootstrapExecution(threadId),
      workspace: testWorkspace(tempDir),
      reviewFlow: 'dedicated',
      reviewerModel: 'gpt-6-pro',
      targetModel: 'sonnet',
      reviewBootstrap: { phase: 'pending', attempts: 0 },
      summary: { lastPromptSnippet: '', lastOutputSnippet: '', totalDurationMs: 0 },
      rounds: [
        {
          round: 1,
          type: 'initial',
          prompt: 'do it',
          status: 'running',
          durationMs: 0,
          timestamp: new Date().toISOString(),
        },
      ],
    });
    assert.strictEqual(
      writeReviewerBootstrapToken(
        {
          threadId,
          token: 'bootstrap-token-pid',
          agent: 'codex',
          createdAt: new Date().toISOString(),
          hostPid: process.ppid,
        },
        home,
      ),
      true,
    );

    const saved = ['MESH_REVIEW_BOOTSTRAP', 'MESH_REVIEW_BOOTSTRAP_TOKEN', 'MESH_REVIEW_THREAD_ID'].map(
      (name) => [name, process.env[name]] as [string, string | undefined],
    );
    for (const [name] of saved) delete process.env[name];
    const prevCaller = process.env.MESH_CALLER_AGENT;
    process.env.MESH_CALLER_AGENT = 'codex';
    try {
      const res = await mcpServer.handleRpcMessage({
        jsonrpc: '2.0',
        id: 91,
        method: 'tools/call',
        params: { name: 'dispatch_task', arguments: {} },
      });
      assert.ok(res.result, JSON.stringify(res));
      const payload = JSON.parse(res.result.content[0].text);
      assert.strictEqual(payload.status, 'DISPATCHED');
      assert.strictEqual(payload.threadId, threadId);
      assert.strictEqual(taskStore.getAllTasks().length, 1, 'no second task was created');

      const stored = taskStore.getTask(threadId)!;
      assert.strictEqual(stored.reviewBootstrap?.phase, 'confirmed');
      assert.strictEqual(stored.status, 'queued');
      assert.strictEqual(readReviewerBootstrapToken(threadId, home), undefined);
    } finally {
      for (const [name, value] of saved) {
        if (value === undefined) delete process.env[name];
        else process.env[name] = value;
      }
      if (prevCaller === undefined) delete process.env.MESH_CALLER_AGENT;
      else process.env.MESH_CALLER_AGENT = prevCaller;
      clearReviewerBootstrapToken(threadId, home);
    }
  });

});
