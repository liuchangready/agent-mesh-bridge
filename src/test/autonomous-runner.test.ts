import { testWorkspace } from './workspace-fixture';
import { test, describe } from 'node:test';
import * as assert from 'node:assert';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import {
  AutonomousRunner,
  DEFAULT_SILENCE_TIMEOUT_MS,
  clearStaleClaudeSessionLocks,
  detectRateLimitSignal,
  detectStructuredRateLimitSignal,
  detectsAuthTimeout,
  parseInUseSessionId,
} from '../bridge/autonomous-runner';
import { AgentDetector } from '../bridge/agent-detector';
import { RateLimitTracker } from '../bridge/rate-limit-tracker';
import { CancellationRegistry } from '../bridge/cancellation-registry';
import { TaskStore } from '../bridge/task-store';
import { DelegationThread } from '../bridge/types';
import { windowsJobProcessScope } from '../bridge/process-scope';

test('Plan PM auxiliary execution rejects uncertified agents before opening a log or spawning a command', async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-aux-pm-agent-'));
  const runner = new AutonomousRunner(new AgentDetector());
  try {
    for (const agent of ['claude_code', 'deepseek_harness'] as const) {
      const logPath = path.join(dir, agent + '.log');
      await assert.rejects(runner.executeAuxiliary({
        ownerKind: 'plan_pm', ownerId: 'plan-1', executionId: agent, agent,
        prompt: '', cwd: dir, logPath, receiverSessionId: '', isRework: false,
        onChildPid: () => assert.fail('Unsupported PM spawned a child'),
        customCommand: { command: process.execPath, args: ['-e', 'process.exit(0)'] },
      }), /PLAN_PM_AGENT_UNSUPPORTED/);
      assert.equal(fs.existsSync(logPath), false);
    }
  } finally { fs.rmSync(dir, { recursive: true, force: true }); }
});

test('plan auxiliary scrubs inherited and overridden task and reviewer identities', async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-aux-env-'));
  const runner = new AutonomousRunner(new AgentDetector({ codex: process.execPath }));
  const parentKeys = ['MESH_REVIEW_SESSION_ID', 'MESH_REVIEW_RUN_ID'];
  const previous = parentKeys.map(key => process.env[key]);
  try {
    for (const key of parentKeys) process.env[key] = 'parent-fixture';
    const result = await runner.executeAuxiliary({
      ownerKind: 'plan_pm', ownerId: 'plan-1', executionId: 'env-1', agent: 'codex',
      prompt: '', cwd: dir, logPath: path.join(dir, 'env.log'), receiverSessionId: '',
      isRework: false, onChildPid: () => {},
      extraEnv: { mesh_review_run_id: 'extra', MeSh_TaSk_RoUnD: '3', MESH_PLAN_TOKEN: 'plan-value' },
      customCommand: {
        command: process.execPath,
        env: { mesh_review_session_id: 'command', MeSh_ReViEw_BoOtStRaP: '1', mesh_caller_agent: 'codex' },
        args: ['-e', `
          const names = Object.keys(process.env).filter(k => /^(MESH_TASK_|MESH_REVIEW_|MESH_CALLER_AGENT$)/i.test(k));
          console.log(JSON.stringify({names, plan: process.env.MESH_PLAN_TOKEN}));
        `],
      },
    });
    assert.strictEqual(result.result.exitCode, 0);
    assert.deepStrictEqual(JSON.parse(result.result.stdout.trim()), { names: [], plan: 'plan-value' });
  } finally {
    parentKeys.forEach((key, index) => {
      if (previous[index] === undefined) delete process.env[key];
      else process.env[key] = previous[index];
    });
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test('plan auxiliary redacts a secret split across output chunks', async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-aux-secret-'));
  try {
    const runner = new AutonomousRunner(new AgentDetector({ codex: process.execPath }));
    const logPath = path.join(dir, 'turn.log');
    await runner.executeAuxiliary({ ownerKind: 'plan_pm', ownerId: 'plan-1', executionId: 'secret', agent: 'codex',
      prompt: '', cwd: dir, logPath, receiverSessionId: '', isRework: false, onChildPid: () => {}, redactStrings: ['secret-token'],
      customCommand: { command: process.execPath, args: ['-e', "process.stdout.write('secret-'); setTimeout(() => process.stdout.write('token\\n'), 100)"] } });
    const log = fs.readFileSync(logPath, 'utf8');
    assert.ok(log.includes('[redacted]')); assert.ok(!log.includes('secret-token')); assert.ok(!log.includes('secret-'));
  } finally { fs.rmSync(dir, { recursive: true, force: true }); }
});

test('plan auxiliary redacts self-overlapping tokens in one chunk, across chunks and at EOF', async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-aux-overlap-'));
  try {
    const runner = new AutonomousRunner(new AgentDetector({ codex: process.execPath }));
    for (const [name, script] of [
      ['one', "process.stdout.write('a12a');setTimeout(()=>process.stdout.write('\\n'),100)"],
      ['split', "process.stdout.write('a1');setTimeout(()=>process.stdout.write('2a'),100)"],
      ['eof', "process.stdout.write('a12a')"],
    ]) {
      const logPath = path.join(dir, `${name}.log`);
      await runner.executeAuxiliary({ ownerKind: 'plan_pm', ownerId: 'plan-1', executionId: name, agent: 'codex', prompt: '', cwd: dir,
        logPath, receiverSessionId: '', isRework: false, onChildPid: () => {}, redactStrings: ['a12a'],
        customCommand: { command: process.execPath, args: ['-e', script] } });
      const log = fs.readFileSync(logPath, 'utf8').replace(/\[(stdout|stderr)\] /g, '');
      assert.ok(log.includes('[redacted]'), `${name}: ${log}`); assert.ok(!log.includes('a12a'), `${name}: ${log}`);
    }
  } finally { fs.rmSync(dir, { recursive: true, force: true }); }
});

test('plan auxiliary execution keeps its own identity, log and captured session', async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-auxiliary-'));
  const store = new TaskStore(path.join(dir, 'ledger'));
  const runner = new AutonomousRunner(new AgentDetector({ codex: process.execPath }), undefined,
    new CancellationRegistry(path.join(dir, 'cancellations')), store);
  const pids: Array<number | undefined> = [];
  const sessions: string[] = [];
  const logPath = path.join(dir, 'turn.log');
  try {
    const execution = await runner.executeAuxiliary({
      ownerKind: 'plan_pm', ownerId: 'plan-1', executionId: 'turn-1', agent: 'codex', prompt: 'test',
      cwd: dir, logPath, receiverSessionId: '', isRework: false,
      extraEnv: { MESH_TASK_RECEIVER: '1', MESH_TASK_THREAD_ID: 'wrong', MESH_REVIEW_BOOTSTRAP: '1' },
      onChildPid: pid => { pids.push(pid); },
      onNativeSessionId: id => { sessions.push(id); },
      customCommand: { command: process.execPath, args: ['-e', `
        if (process.env.MESH_TASK_RECEIVER || process.env.MESH_TASK_THREAD_ID || process.env.MESH_REVIEW_BOOTSTRAP) process.exit(9);
        process.stdout.write(JSON.stringify({type:'thread.started',thread_id:'session-123'})+'\\n');
        process.stdout.write(JSON.stringify({type:'item.completed',item:{type:'agent_message',text:'done'}})+'\\n');
      `] },
    });
    assert.strictEqual(execution.ownerId, 'plan-1');
    assert.strictEqual(execution.executionId, 'turn-1');
    assert.strictEqual(execution.result.assessment?.success, true);
    assert.strictEqual(execution.result.actualSessionId, 'session-123');
    assert.strictEqual(execution.result.extractedOutput, 'done');
    assert.ok(sessions.includes('session-123'));
    assert.ok(pids.some(pid => typeof pid === 'number'));
    assert.ok(fs.readFileSync(logPath, 'utf8').includes('session-123'));
    assert.deepStrictEqual(store.getAllTasks(), []);
    await assert.rejects(() => runner.executeAuxiliary({
      ownerKind: 'plan_pm', ownerId: 'plan-1', executionId: 'turn-2', agent: 'codex', prompt: '', cwd: dir,
      logPath, receiverSessionId: '', isRework: false, onChildPid: () => {},
    }), /EEXIST/);
    const failed = await runner.executeAuxiliary({
      ownerKind: 'plan_pm', ownerId: 'plan-1', executionId: 'turn-3', agent: 'codex',
      prompt: '', cwd: dir, logPath: path.join(dir, 'failed.log'), receiverSessionId: '',
      isRework: false, onChildPid: () => {},
      customCommand: { command: process.execPath, args: ['-e', 'process.exit(7)'] },
    });
    assert.strictEqual(failed.result.assessment?.errorCode, 'NONZERO_EXIT');
  } finally {
    store.dispose();
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

function createManagedRunner(threadId: string, detector: AgentDetector, cancellationRegistry?: CancellationRegistry) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'agent-bridge-managed-runner-'));
  const store = new TaskStore(dir);
  const runner = new AutonomousRunner(detector, undefined, cancellationRegistry || new CancellationRegistry(dir), store);
  const now = new Date().toISOString();
  const runId = `${threadId}-run`;
  const operationId = `${threadId}-operation`;
  const artifactDir = path.join(dir, threadId);
  fs.mkdirSync(artifactDir, { recursive: true });
  const task: DelegationThread = {
    threadId, title: 'managed runner cancellation', initiatorAgent: 'codex', targetAgent: 'antigravity',
    reviewFlow: 'dedicated', reviewBootstrap: { phase: 'confirmed', attempts: 1 },
    reviewerSessionCaptured: true, reviewerSessionId: `${threadId}-reviewer`, callerSessionId: `${threadId}-reviewer`,
    status: 'running', currentRound: 1, createdAt: now, updatedAt: now, receiverSessionId: '',
    workspace: testWorkspace(process.cwd()), artifactDir,
    summary: { lastPromptSnippet: '', lastOutputSnippet: '', totalDurationMs: 0 },
    rounds: [{ round: 1, type: 'initial', prompt: 'managed cancellation', status: 'running', durationMs: 0, timestamp: now }],
    execution: {
      version: 2, revision: 1, operationId, phase: 'develop', round: 1, generation: 1,
      attempt: 1, autoRetriesUsed: 0, budget: { limitMs: 120_000, spentActiveMs: 0, maxAutoRetries: 0 },
      run: { id: runId, threadId, operationId, generation: 1, owner: { pid: process.pid }, role: 'developer', step: 'develop', state: 'active', startedAt: now },
    },
  };
  store.upsertTask(task);
  const onProcessScopeReserved = async (scope: import('../bridge/process-scope').ProcessScopeRef) => {
    store.loadFromDisk();
    const fresh = store.getTask(threadId);
    assert.ok(fresh?.execution);
    await store.transitionExecution(threadId, fresh.execution.revision, (current) => {
      const run = current.execution?.run;
      if (!run || run.id !== runId) throw new Error('Test process scope lost its active v2 run.');
      run.processScopes ||= [];
      run.processScopes.push(scope);
    });
  };
  let resolveChildBound!: () => void;
  const childBound = new Promise<void>((resolve) => { resolveChildBound = resolve; });
  const onChildPid = async (pid: number | undefined, child?: import('child_process').ChildProcess) => {
    if (pid && child) {
      windowsJobProcessScope.allowStart(child);
      resolveChildBound();
    }
  };
  return {
    dir, store, runner, task,
    executionIdentity: { runId, operationId, generation: 1, phase: 'develop' as const, round: 1, role: 'developer' as const },
    onProcessScopeReserved,
    onChildPid,
    childBound,
    dispose: () => { store.dispose(); fs.rmSync(dir, { recursive: true, force: true }); },
  };
}

describe('AutonomousRunner Tests', () => {
  // The runner refuses to spawn an agent it cannot resolve, so a test that only
  // exercises the execution pipeline must not depend on a real Claude install.
  // `process.execPath` exists and is executable everywhere; the tests that care
  // about the spawned program override `buildCommand` anyway.
  const detector = new AgentDetector({ claude_code: process.execPath, antigravity: process.execPath });
  const runner = new AutonomousRunner(detector);

  test('warns on output gaps above 10 minutes by default', () => {
    assert.strictEqual(DEFAULT_SILENCE_TIMEOUT_MS, 600_000);
  });

  test('a successful round with a stream gap records a warning without being killed', async () => {
    // Stream gaps remain observable while the controller owns termination.
    const silentRunner = new AutonomousRunner(detector);
    silentRunner.buildCommand = () => ({
      command: process.execPath,
      args: ['-e', 'process.stdout.write("start\\n"); setTimeout(() => process.stdout.write("late\\n"), 400);'],
      useShell: false,
    });

    const result = await silentRunner.execute({
      agent: 'antigravity',
      prompt: 'x',
      isRework: false,
      receiverSessionId: 'session-silent',
      timeoutMs: 120_000,
      silenceTimeoutMs: 100,
      retryBackoffMs: 10,
    });

    assert.strictEqual(result.interruption, undefined);
    assert.strictEqual(result.assessment?.success, true);
    assert.ok(result.assessment?.warnings?.some(warning => warning.code === 'STREAM_GAP_EXCEEDED'));
    assert.strictEqual(result.assessment?.stream.gapExceeded, true);
  });

  test('detects provider rate-limit signals in structured output and stderr text', () => {
    // Claude Code stream-json retry event �?the exact shape that kept a round
    // burning quota for minutes.
    assert.ok(
      detectRateLimitSignal(
        '{"type":"system","subtype":"api_retry","attempt":9,"error_status":429,"error":"rate_limit"}',
      ),
    );
    assert.ok(detectRateLimitSignal('HTTP 429 Too Many Requests'));
    assert.ok(detectRateLimitSignal('{"status":429,"message":"slow down"}'));
    assert.ok(detectRateLimitSignal('rate_limit_error: quota temporarily exhausted'));
    // Ordinary failures and code that merely mentions the words must not trip it.
    assert.strictEqual(detectRateLimitSignal('Process exited with code 1'), undefined);
    assert.strictEqual(detectRateLimitSignal('{"status":500,"error":"boom"}'), undefined);
    assert.strictEqual(detectRateLimitSignal(''), undefined);
  });

  test('ignores rate-limit words quoted from source, tool output and final answers', () => {
    // Regression: a delegated round that implements rate limiting prints its own
    // "RATE_LIMITED" error code. Scanning raw stdout treated that as a provider
    // refusal and killed the round before it could commit anything.
    const transcript = [
      '{"type":"assistant","message":{"content":[{"type":"text","text":"EnqueueError(ServerBusy, \\"connection\\", \\"RATE_LIMITED\\")"}]}}',
      '{"type":"user","message":{"role":"user","content":[{"type":"tool_result","content":"retryAfterMs: 250, code RATE_LIMITED, HTTP 429 too many requests"}]}}',
      '{"type":"result","subtype":"success","is_error":false,"result":"fixed the RATE_LIMITED path"}',
      '{"type":"system","subtype":"thinking_tokens","estimated_tokens":42}',
      '{"type":"status","phase":"step_end","usage":{"inputTokens":1}}',
      '{"type":"tool_use","name":"Read","input":{"file_path":"TableSessionHandler.cs"}}',
    ];
    for (const line of transcript) {
      assert.strictEqual(
        detectStructuredRateLimitSignal(line),
        undefined,
        `transcript line must not abort the run: ${line}`,
      );
    }
    // Partial JSON (streamed in pieces) is never guessed at.
    assert.strictEqual(detectStructuredRateLimitSignal('{"type":"error","message":"429 Too'), undefined);
  });

  test('still detects structured provider errors', () => {
    assert.ok(
      detectStructuredRateLimitSignal(
        '{"type":"system","subtype":"api_retry","attempt":3,"error_status":429,"error":"rate_limit"}',
      ),
    );
    assert.ok(detectStructuredRateLimitSignal('{"type":"error","message":"429 Too Many Requests"}'));
    assert.ok(
      detectStructuredRateLimitSignal('{"type":"result","is_error":true,"result":"API Error: 429 rate_limit"}'),
    );
    // A 429 status is structured evidence even without an error type.
    assert.ok(detectStructuredRateLimitSignal('{"status":429,"message":"slow down"}'));
    assert.strictEqual(detectStructuredRateLimitSignal('{"status":500,"error":"boom"}'), undefined);
  });

  test('replays a DSH round without --session-id when the native session vanished', async () => {
    const local = new AutonomousRunner(new AgentDetector({ deepseek_harness: process.execPath }));
    const seen: Array<{ isRework: boolean; receiverSessionId: string }> = [];
    (local as any).executeOnce = async (opts: any) => {
      seen.push({ isRework: opts.isRework, receiverSessionId: opts.receiverSessionId });
      if (seen.length === 1) {
        const message =
          'dsh: session "session-gone" does not exist; omit --session-id to start a new Session';
        return {
          exitCode: 1,
          stdout: '',
          stderr: message,
          error: message,
          durationMs: 1,
          assessment: {
            success: false,
            errorCode: 'NONZERO_EXIT',
            exitCode: 1,
            stream: {
              chunkCount: 1,
              stdoutBytes: 0,
              stderrBytes: message.length,
              maxGapMs: 1,
              gapThresholdMs: 600_000,
              hasActualOutput: false,
              continuous: true,
            },
          },
        };
      }
      return {
        exitCode: 0,
        stdout: '{"type":"session","sessionId":"session-new"}',
        stderr: '',
        extractedOutput: 'ok',
        actualSessionId: 'session-new',
        durationMs: 1,
        assessment: {
          success: true,
          errorCode: 'OK',
          exitCode: 0,
          stream: {
            chunkCount: 1,
            stdoutBytes: 40,
            stderrBytes: 0,
            maxGapMs: 1,
            gapThresholdMs: 600_000,
            hasActualOutput: true,
            continuous: true,
          },
        },
      };
    };

    const result = await local.execute({
      agent: 'deepseek_harness',
      prompt: 'do it',
      isRework: true,
      receiverSessionId: 'session-gone',
      retryBackoffMs: 1,
      maxRetries: 3,
    });

    assert.strictEqual(result.exitCode, 0, 'the fresh session run succeeds');
    assert.strictEqual(result.actualSessionId, 'session-new');
    assert.strictEqual(seen.length, 2, 'exactly one replay without the id');
    assert.deepStrictEqual(seen[1], { isRework: false, receiverSessionId: '' });
  });

  test('replays a Claude round fresh when its reserved session has no transcript', async () => {
    // Regression: claude_code reserves its session id with `--session-id` before
    // the process starts, so `receiverSessionCaptured` is optimistic. A round
    // that died before emitting anything leaves an id with no transcript on
    // disk, and `--resume` then answers "No conversation found with session ID".
    // Reserving the same id again is what creates it, so the round must retry as
    // a fresh initial run instead of failing the task permanently.
    const local = new AutonomousRunner(new AgentDetector({ claude_code: process.execPath }));
    const seen: Array<{ isRework: boolean; receiverSessionId: string }> = [];
    (local as any).executeOnce = async (opts: any) => {
      seen.push({ isRework: opts.isRework, receiverSessionId: opts.receiverSessionId });
      if (seen.length === 1) {
        const message = `No conversation found with session ID: ${opts.receiverSessionId}`;
        const stdout = JSON.stringify({
          type: 'result',
          subtype: 'error_during_execution',
          is_error: true,
          session_id: opts.receiverSessionId,
          errors: [message],
        });
        return {
          exitCode: 1,
          stdout,
          stderr: message,
          error: message,
          durationMs: 1,
          actualSessionId: opts.receiverSessionId,
          assessment: {
            success: false,
            errorCode: 'NONZERO_EXIT',
            exitCode: 1,
            stream: {
              chunkCount: 1,
              stdoutBytes: stdout.length,
              stderrBytes: message.length,
              maxGapMs: 1,
              gapThresholdMs: 600_000,
              hasActualOutput: false,
              continuous: true,
            },
          },
        };
      }
      return {
        exitCode: 0,
        stdout: JSON.stringify({ type: 'result', subtype: 'success', is_error: false, result: 'ok' }),
        stderr: '',
        extractedOutput: 'ok',
        durationMs: 1,
        assessment: {
          success: true,
          errorCode: 'OK',
          exitCode: 0,
          stream: {
            chunkCount: 1,
            stdoutBytes: 40,
            stderrBytes: 0,
            maxGapMs: 1,
            gapThresholdMs: 600_000,
            hasActualOutput: true,
            continuous: true,
          },
        },
      };
    };

    const sessionId = '5c562220-839a-47d5-92c6-e61561e66f07';
    const result = await local.execute({
      agent: 'claude_code',
      prompt: 'do it',
      isRework: true,
      receiverSessionId: sessionId,
      retryBackoffMs: 1,
      maxRetries: 3,
    });

    assert.strictEqual(result.exitCode, 0, 'the fresh run succeeds');
    assert.strictEqual(seen.length, 2, 'exactly one replay as a fresh run');
    assert.deepStrictEqual(
      seen[1],
      { isRework: false, receiverSessionId: sessionId },
      'the replay reserves the same id with --session-id instead of resuming it',
    );
  });

  test('a transcript quoting RATE_LIMITED does not abort the run', async () => {
    const runner = new AutonomousRunner(detector);
    const transcript = [
      '{"type":"assistant","message":{"content":[{"type":"text","text":"reading TableSessionHandler.cs"}]}}',
      '{"type":"user","message":{"role":"user","content":[{"type":"tool_result","content":"EnqueueError(ProtocolErrorCode.ServerBusy, \\"connection\\", \\"RATE_LIMITED\\", retryable: true, retryAfterMs: 250);"}]}}',
      '{"type":"result","subtype":"success","is_error":false,"result":"implemented the RATE_LIMITED branch"}',
    ]
      .map((line) => `console.log(${JSON.stringify(line)});`)
      .join('');
    runner.buildCommand = () => ({
      command: process.execPath,
      args: ['-e', `${transcript}process.exit(0)`],
      useShell: false,
    });

    const started = Date.now();
    const result = await runner.executeOnce({
      agent: 'claude_code',
      prompt: 'x',
      isRework: false,
      receiverSessionId: 'sess-2',
      timeoutMs: 60_000,
      silenceTimeoutMs: 60_000,
    });
    const elapsed = Date.now() - started;

    assert.ok(elapsed < 15_000, `should not be killed as a rate limit, took ${elapsed}ms`);
    assert.strictEqual(result.exitCode, 0);
    assert.notStrictEqual(
      result.assessment?.errorCode,
      'RATE_LIMITED',
      'the transcript must not be mistaken for a provider refusal',
    );
  });

  test('failed assistant transcript mentioning HTTP 429 does not poison the rate-limit tracker', async (t) => {
    const storageDir = fs.mkdtempSync(path.join(os.tmpdir(), 'runner-rate-limit-transcript-'));
    t.after(() => fs.rmSync(storageDir, { recursive: true, force: true }));
    const tracker = new RateLimitTracker(storageDir);
    const local = new AutonomousRunner(new AgentDetector({ claude_code: process.execPath }, tracker));
    local.buildCommand = () => ({
      command: process.execPath,
      args: ['-e', `console.log(${JSON.stringify('{"type":"assistant","message":"The unit test asserts HTTP 429 and retry after 90 seconds"}')});process.exit(1)`],
      useShell: false,
    });
    const result = await local.executeOnce({
      agent: 'claude_code', prompt: 'x', isRework: false, receiverSessionId: 'sess-rate-limit-transcript',
      timeoutMs: 60_000, silenceTimeoutMs: 60_000,
    });
    assert.equal(result.exitCode, 1);
    assert.equal(tracker.getRateLimitInfo('claude_code'), undefined);
  });

  test('waits for the real child close and PID-binding ACK before settling', async (t) => {
    const output = JSON.stringify({ type: 'result', subtype: 'success', result: 'business completed' }) + '\n';
    const local = new AutonomousRunner(detector);
    local.buildCommand = () => ({
      command: process.execPath,
      args: ['-e', `process.stdout.write(${JSON.stringify(output)});setInterval(()=>{},1000)`],
      useShell: false,
    });

    let child: import('child_process').ChildProcess | undefined;
    let pid: number | undefined;
    let cleared = false;
    let settled = false;
    let releaseRegistrationAck!: () => void;
    const registrationAck = new Promise<void>((resolve) => { releaseRegistrationAck = resolve; });
    let resolvePidCallback!: () => void;
    const pidCallback = new Promise<void>((resolve) => { resolvePidCallback = resolve; });
    let resolveOutput!: () => void;
    const outputSeen = new Promise<void>((resolve) => { resolveOutput = resolve; });
    let resolveClose!: () => void;
    const childClosed = new Promise<void>((resolve) => { resolveClose = resolve; });

    const resultPromise = local.executeOnce({
      agent: 'claude_code', prompt: 'temporary child only', isRework: false,
      receiverSessionId: 'temp-native-pid-binding', timeoutMs: 10_000, silenceTimeoutMs: 10_000,
      onStdoutChunk: (chunk) => { if (chunk.includes('business completed')) resolveOutput(); },
      onChildPid: async (value, childProcess) => {
        if (value) {
          pid = value;
          child = childProcess;
          childProcess?.once('close', () => resolveClose());
          resolvePidCallback();
          await registrationAck;
          throw new Error('Could not acquire the native-session owner gate to persist the child PID.');
        }
        cleared = true;
      },
    });
    resultPromise.then(() => { settled = true; });
    t.after(() => {
      releaseRegistrationAck();
      try { child?.kill(); } catch {}
    });

    await Promise.all([pidCallback, outputSeen]);
    assert.ok(pid, 'the real child PID was reported');
    assert.ok(child, 'the ChildProcess handle was reported');

    // Close the real process while its durable PID-registration callback remains
    // deliberately blocked. The runner must still be waiting for that ACK.
    child!.kill();
    await childClosed;
    assert.equal(settled, false, 'worker cannot settle before registration ACK');

    releaseRegistrationAck();
    const result = await resultPromise;
    assert.equal(settled, true, 'worker settles after registration ACK is released');
    assert.equal(cleared, true, 'PID cleanup runs after the registration callback and close');
    assert.equal(result.exitCode, -1);
    assert.equal(result.assessment?.success, false);
    assert.match(result.error || '', /native child ownership/i);
    assert.match(result.extractedOutput, /business completed/);
  });

  test('clears only dead-owner Claude session records', () => {
    const home = fs.mkdtempSync(path.join(os.tmpdir(), 'bridge-claude-reg-'));
    const dir = path.join(home, '.claude', 'sessions');
    fs.mkdirSync(dir, { recursive: true });
    fs.writeFileSync(
      path.join(dir, '999999.json'),
      JSON.stringify({ pid: 999999, sessionId: 'dead-session' }),
    );
    fs.writeFileSync(
      path.join(dir, `${process.pid}.json`),
      JSON.stringify({ pid: process.pid, sessionId: 'live-session' }),
    );

    const removed = clearStaleClaudeSessionLocks({}, home);
    assert.strictEqual(removed.length, 1);
    assert.strictEqual(removed[0].sessionId, 'dead-session');
    assert.strictEqual(fs.existsSync(path.join(dir, '999999.json')), false);
    assert.strictEqual(
      fs.existsSync(path.join(dir, `${process.pid}.json`)),
      true,
      'a live process keeps its lock',
    );

    // A live record must never be deleted even when it is selected by session id.
    assert.strictEqual(clearStaleClaudeSessionLocks({ sessionId: 'live-session' }, home).length, 0);
    fs.rmSync(home, { recursive: true, force: true });
  });

  test('parses the session id out of the in-use error', () => {
    assert.strictEqual(
      parseInUseSessionId(
        'Error: Session ID e327178b-f398-4c25-a7c3-9f5c8f60e0e0 is already in use.',
      ),
      'e327178b-f398-4c25-a7c3-9f5c8f60e0e0',
    );
    assert.strictEqual(parseInUseSessionId('some other failure'), undefined);
  });

  test('a fresh start that hits an existing session resumes it instead of failing', async () => {
    const sessionId = 'aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee';
    const runner = new AutonomousRunner(detector);
    runner.homeDir = fs.mkdtempSync(path.join(os.tmpdir(), 'bridge-claude-resume-'));
    let spawns = 0;
    const isReworkCalls: boolean[] = [];
    runner.buildCommand = (opts) => {
      spawns += 1;
      isReworkCalls.push(Boolean(opts.isRework));
      if (spawns === 1) {
        return {
          command: process.execPath,
          args: [
            '-e',
            `console.error('Error: Session ID ${sessionId} is already in use.');process.exit(1)`,
          ],
          useShell: false,
        };
      }
      return {
        command: process.execPath,
        args: [
          '-e',
          "console.log(JSON.stringify({type:'result',subtype:'success',is_error:false,result:'resumed ok'}))",
        ],
        useShell: false,
      };
    };

    const result = await runner.execute({
      agent: 'claude_code',
      prompt: 'x',
      isRework: false,
      receiverSessionId: sessionId,
      timeoutMs: 60_000,
      silenceTimeoutMs: 60_000,
      retryBackoffMs: 10,
    });

    assert.deepStrictEqual(
      isReworkCalls,
      [false, true],
      'the replay must resume the existing session instead of reserving it again',
    );
    assert.strictEqual(result.exitCode, 0);
  });

  test('clears a stale Claude session lock and retries instead of failing in one second', async () => {
    const home = fs.mkdtempSync(path.join(os.tmpdir(), 'bridge-claude-lock-'));
    const sessions = path.join(home, '.claude', 'sessions');
    fs.mkdirSync(sessions, { recursive: true });
    const sessionId = 'aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee';
    const lockFile = path.join(sessions, '999999.json');
    fs.writeFileSync(lockFile, JSON.stringify({ pid: 999999, sessionId }));

    const runner = new AutonomousRunner(detector);
    runner.homeDir = home;
    let spawns = 0;
    runner.buildCommand = () => {
      spawns += 1;
      if (spawns === 1) {
        return {
          command: process.execPath,
          args: [
            '-e',
            `console.error('Error: Session ID ${sessionId} is already in use.');process.exit(1)`,
          ],
          useShell: false,
        };
      }
      return {
        command: process.execPath,
        args: [
          '-e',
          "console.log(JSON.stringify({type:'result',subtype:'success',is_error:false,result:'resumed ok',usage:{input_tokens:1,output_tokens:1}}))",
        ],
        useShell: false,
      };
    };

    const result = await runner.execute({
      agent: 'claude_code',
      prompt: 'x',
      isRework: true,
      receiverSessionId: sessionId,
      timeoutMs: 60_000,
      silenceTimeoutMs: 60_000,
      retryBackoffMs: 10,
    });

    assert.strictEqual(spawns, 2, 'the runner must replay the session after clearing the lock');
    assert.strictEqual(result.exitCode, 0);
    assert.strictEqual(fs.existsSync(lockFile), false, 'the stale record is gone');
    fs.rmSync(home, { recursive: true, force: true });
  });

  test('aborts immediately on a provider 429 instead of waiting out CLI retries', async () => {
    const runner = new AutonomousRunner(detector);
    const retryMarker = 'CLI_RETRY_STARTED';
    runner.buildCommand = () => ({
      command: process.execPath,
      args: [
        '-e',
        [
          "console.log(JSON.stringify({type:'system',subtype:'api_retry',attempt:1,max_retries:10,error_status:429,error:'rate_limit'}));",
          'setTimeout(() => console.log(process.argv[1]), 30_000);',
        ].join('\n'),
        retryMarker,
      ],
      useShell: false,
    });

    const result = await runner.executeOnce({
      agent: 'antigravity',
      prompt: 'x',
      isRework: false,
      receiverSessionId: 'sess-1',
      timeoutMs: 60_000,
      silenceTimeoutMs: 60_000,
    });
    assert.ok(!result.stdout.includes(retryMarker), 'the CLI must exit before it reaches its next retry');
    assert.strictEqual(result.assessment?.errorCode, 'RATE_LIMITED');
    assert.strictEqual(result.assessment?.success, false);
    assert.match(result.error || '', /rate limit/i);
    assert.strictEqual(
      runner.isRetryableFailure(result),
      false,
      'a rate limit must not be replayed immediately',
    );
  });

  test('should generate compliant skip-danger command for Codex initial run', () => {
    const cmdInfo = runner.buildCommand({
      agent: 'codex',
      prompt: 'Implement auth token parser',
      isRework: false,
      receiverSessionId: 'sess-uuid-001',
    });

    assert.ok(cmdInfo.command.includes('codex'));
    assert.ok(cmdInfo.args.includes('exec'));
    assert.ok(cmdInfo.args.includes('Implement auth token parser'));
    assert.ok(cmdInfo.args.includes('--dangerously-bypass-approvals-and-sandbox'));
    assert.ok(cmdInfo.args.includes('--dangerously-bypass-hook-trust'));
    assert.ok(cmdInfo.args.includes('--skip-git-repo-check'));
    assert.ok(cmdInfo.args.includes('--ask-for-approval'));
    assert.ok(cmdInfo.args.includes('never'));
    assert.ok(cmdInfo.args.includes('--json'));
    // `--ask-for-approval` is a GLOBAL Codex option. If it lands after `exec`,
    // Codex rejects the entire invocation and every delegated task is blocked
    // before it starts.
    assert.ok(
      cmdInfo.args.indexOf('--ask-for-approval') < cmdInfo.args.indexOf('exec'),
      `--ask-for-approval must precede exec: ${cmdInfo.args.join(' ')}`,
    );
  });

  test('should generate compliant rework resume command for Codex reusing exact session ID', () => {
    const sessionId = 'codex-fixed-session-999';
    const cmdInfo = runner.buildCommand({
      agent: 'codex',
      prompt: 'Fix 2 failing test assertions',
      isRework: true,
      receiverSessionId: sessionId,
    });

    assert.ok(cmdInfo.args.includes('exec'));
    assert.ok(cmdInfo.args.includes('resume'));
    assert.ok(cmdInfo.args.includes(sessionId));
    assert.ok(cmdInfo.args.includes('Fix 2 failing test assertions'));
    assert.ok(cmdInfo.args.includes('--dangerously-bypass-approvals-and-sandbox'));
    assert.ok(cmdInfo.args.includes('--dangerously-bypass-hook-trust'));
    assert.ok(cmdInfo.args.includes('--skip-git-repo-check'));
    assert.ok(cmdInfo.args.includes('--json'));
    assert.ok(
      cmdInfo.args.indexOf('--ask-for-approval') < cmdInfo.args.indexOf('exec'),
      `--ask-for-approval must precede exec: ${cmdInfo.args.join(' ')}`,
    );
  });

  test('should generate compliant skip-danger command for Claude Code initial run', () => {
    const sessionId = 'claude-session-123';
    const prompt = 'Refactor logger interface\n\nThis second line must survive too';
    const cmdInfo = runner.buildCommand({
      agent: 'claude_code',
      prompt,
      isRework: false,
      receiverSessionId: sessionId,
      title: 'Logger Task',
    });

    assert.ok(cmdInfo.args.includes('-p'));
    // The prompt travels on stdin: a multi-line argv element is truncated by
    // cmd.exe on Windows (the npm shim is a .cmd), so the agent would silently
    // lose everything after the first line.
    assert.strictEqual(cmdInfo.stdinPayload, prompt);
    assert.ok(!cmdInfo.args.includes(prompt), cmdInfo.args.join(' '));
    assert.ok(cmdInfo.args.includes('--session-id'));
    assert.ok(cmdInfo.args.includes(sessionId));
    assert.ok(cmdInfo.args.includes('-n'));
    assert.ok(cmdInfo.args.includes('Logger Task'));
    assert.ok(cmdInfo.args.includes('--dangerously-skip-permissions'));
    assert.ok(cmdInfo.args.includes('--output-format'));
    assert.ok(cmdInfo.args.includes('stream-json'));
    assert.ok(cmdInfo.args.includes('--verbose'));
  });

  test('should generate compliant rework resume command for Claude Code reusing exact session ID', () => {
    const sessionId = 'claude-resume-target-777';
    const prompt = 'Update documentation and types\n- keep the same session';
    const cmdInfo = runner.buildCommand({
      agent: 'claude_code',
      prompt,
      isRework: true,
      receiverSessionId: sessionId,
    });

    assert.ok(cmdInfo.args.includes('-p'));
    assert.strictEqual(cmdInfo.stdinPayload, prompt);
    assert.ok(!cmdInfo.args.includes(prompt), cmdInfo.args.join(' '));
    assert.ok(cmdInfo.args.includes('--resume'));
    assert.ok(cmdInfo.args.includes(sessionId));
    assert.ok(!cmdInfo.args.includes('--session-id'));
    assert.ok(cmdInfo.args.includes('--dangerously-skip-permissions'));
    assert.ok(cmdInfo.args.includes('stream-json'));
  });

  test('should generate compliant skip-danger command for Antigravity initial and rework', () => {
    const sessionId = 'anti-sess-456';
    const initialCmd = runner.buildCommand({
      agent: 'antigravity',
      prompt: 'Add benchmark script',
      isRework: false,
      receiverSessionId: sessionId,
    });

    assert.ok(initialCmd.args.includes('-p'));
    assert.ok(initialCmd.args.includes('Add benchmark script'));
    // Antigravity does not take --conversation on initial run
    assert.ok(!initialCmd.args.includes('--conversation'));
    assert.ok(initialCmd.args.includes('--dangerously-skip-permissions'));
    assert.ok(initialCmd.args.includes('--mode'));
    assert.ok(initialCmd.args.includes('accept-edits'));
    assert.ok(initialCmd.args.includes('--output-format'));
    assert.ok(initialCmd.args.includes('stream-json'));

    const reworkCmd = runner.buildCommand({
      agent: 'antigravity',
      prompt: 'Fix memory leak in benchmark',
      isRework: true,
      receiverSessionId: sessionId,
    });

    assert.ok(reworkCmd.args.includes('--conversation'));
    assert.ok(reworkCmd.args.includes(sessionId));
    assert.ok(reworkCmd.args.includes('-p'));
    assert.ok(reworkCmd.args.includes('Fix memory leak in benchmark'));
    assert.ok(reworkCmd.args.includes('--dangerously-skip-permissions'));
    assert.ok(reworkCmd.args.includes('--output-format'));
    assert.ok(reworkCmd.args.includes('stream-json'));
  });

  test('should assess success by error code AND continuous actual output (Codex JSON)', () => {
    const codexStream = [
      '{"type":"thread.started","thread_id":"01a1549a-0034-7843-8af8-846a650058eb"}',
      '{"type":"turn.started"}',
      '{"type":"item.completed","item":{"id":"item_2","type":"agent_message","text":"PONG"}}',
      '{"type":"turn.completed","usage":{"input_tokens":10,"output_tokens":1}}',
    ].join('\n');

    const success = runner.evaluateResponse({
      exitCode: 0,
      stdout: codexStream,
      stderr: '',
      chunkCount: 4,
      stdoutBytes: codexStream.length,
      stderrBytes: 0,
      firstOutputAtMs: 20,
      lastOutputAtMs: 900,
      maxGapMs: 400,
      gapThresholdMs: 180_000,
    });
    assert.strictEqual(success.success, true);
    assert.strictEqual(success.errorCode, 'OK');
    assert.strictEqual(success.stream.hasActualOutput, true);
    assert.strictEqual(success.stream.continuous, true);
    assert.strictEqual(
      runner.extractSessionId(codexStream),
      '01a1549a-0034-7843-8af8-846a650058eb',
    );

    const statusOnly = [
      '{"type":"thread.started","thread_id":"01a1549a-0034-7843-8af8-846a650058eb"}',
      '{"type":"turn.started"}',
      '{"type":"turn.completed","usage":{"input_tokens":10,"output_tokens":0}}',
    ].join('\n');
    const empty = runner.evaluateResponse({
      exitCode: 0,
      stdout: statusOnly,
      stderr: '',
      chunkCount: 3,
      stdoutBytes: statusOnly.length,
      stderrBytes: 0,
      firstOutputAtMs: 20,
      lastOutputAtMs: 500,
      maxGapMs: 200,
      gapThresholdMs: 180_000,
    });
    assert.strictEqual(empty.success, false);
    assert.strictEqual(empty.errorCode, 'EMPTY_OUTPUT');

    const stalled = runner.evaluateResponse({
      exitCode: 0,
      stdout: 'PONG',
      stderr: '',
      chunkCount: 2,
      stdoutBytes: 4,
      stderrBytes: 0,
      firstOutputAtMs: 10,
      lastOutputAtMs: 200_000,
      maxGapMs: 199_990,
      gapThresholdMs: 180_000,
      streamGapPolicy: 'fail',
    });
    assert.strictEqual(stalled.success, false);
    assert.strictEqual(stalled.errorCode, 'STREAM_STALLED');
    assert.match(stalled.reason || '', /longest output gap 199990ms/);

    // Default policy: exit 0 + a real answer means the round keeps its work and
    // the long gap becomes a warning instead of a failure.
    const warned = runner.evaluateResponse({
      exitCode: 0,
      stdout: 'PONG',
      stderr: '',
      chunkCount: 2,
      stdoutBytes: 4,
      stderrBytes: 0,
      firstOutputAtMs: 10,
      lastOutputAtMs: 4_990_859,
      maxGapMs: 4_990_859,
      gapThresholdMs: 600_000,
    });
    assert.strictEqual(warned.success, true);
    assert.strictEqual(warned.errorCode, 'OK');
    assert.strictEqual(warned.stream.continuous, false);
    assert.strictEqual(warned.stream.gapExceeded, true);
    assert.strictEqual(warned.warnings?.length, 1);
    assert.strictEqual(warned.warnings?.[0].code, 'STREAM_GAP_EXCEEDED');
    assert.match(warned.warnings?.[0].message || '', /4990859ms/);

    // Host sleep is not agent silence: an 83-minute wall-clock gap whose whole
    // duration is a suspension window leaves an effective gap of ~0.
    const slept = runner.evaluateResponse({
      exitCode: 0,
      stdout: 'PONG',
      stderr: '',
      chunkCount: 2,
      stdoutBytes: 4,
      stderrBytes: 0,
      firstOutputAtMs: 10,
      lastOutputAtMs: 4_990_859,
      maxGapMs: 0,
      rawMaxGapMs: 4_990_859,
      excludedSuspensionMs: 4_990_859,
      suspensionCount: 1,
      gapThresholdMs: 600_000,
    });
    assert.strictEqual(slept.success, true);
    assert.strictEqual(slept.errorCode, 'OK');
    assert.strictEqual(slept.stream.continuous, true);
    assert.strictEqual(slept.stream.gapExceeded, false);
    assert.strictEqual(slept.stream.maxGapMs, 0);
    assert.strictEqual(slept.stream.rawMaxGapMs, 4_990_859);
    assert.strictEqual(slept.stream.excludedSuspensionMs, 4_990_859);
    assert.strictEqual(slept.stream.suspensionCount, 1);
    assert.strictEqual(slept.warnings, undefined);

    const nonzero = runner.evaluateResponse({
      exitCode: 1,
      stdout: 'PONG',
      stderr: 'boom',
      chunkCount: 1,
      stdoutBytes: 4,
      stderrBytes: 4,
      firstOutputAtMs: 10,
      lastOutputAtMs: 10,
      maxGapMs: 10,
      gapThresholdMs: 180_000,
    });
    assert.strictEqual(nonzero.success, false);
    assert.strictEqual(nonzero.errorCode, 'NONZERO_EXIT');

    // Legacy non-streaming CLIs emit one final object after a long run; a
    // single substantive chunk is still a valid response when streaming is
    // explicitly not expected. Claude Code no longer takes this path.
    const singleFinal = runner.evaluateResponse({
      exitCode: 0,
      stdout: '{"type":"result","result":"DONE"}',
      stderr: '',
      chunkCount: 1,
      stdoutBytes: 32,
      stderrBytes: 0,
      firstOutputAtMs: 600_000,
      lastOutputAtMs: 600_000,
      maxGapMs: 600_000,
      gapThresholdMs: 180_000,
      expectStreaming: false,
    });
    assert.strictEqual(singleFinal.success, true);
    assert.strictEqual(singleFinal.errorCode, 'OK');
  });

  test('should accurately extract session ID and output from stream-json stream', () => {
    const streamSample = [
      '{"event":"init","conversation_id":"conv-test-999","init":{"cwd":"/repo"}}',
      '{"event":"step_update","step_update":{"conversation_id":"conv-test-999","step_index":1,"state":"ACTIVE","text_delta":"Processing"}}',
      '{"event":"result","result":{"conversation_id":"conv-test-999","status":"SUCCESS","response":"Done with refactor"}}',
    ].join('\n');

    const sessionId = runner.extractSessionId(streamSample);
    assert.strictEqual(sessionId, 'conv-test-999');

    const output = runner.extractCleanOutput(streamSample);
    assert.strictEqual(output, 'Done with refactor');
  });

  test('Claude Code stream-json supplies stream metrics and the final answer', () => {
    const claudeStream = [
      '{"type":"system","subtype":"init","session_id":"sess-1","tools":[]}',
      '{"type":"system","subtype":"thinking_tokens","estimated_tokens":7}',
      '{"type":"assistant","message":{"role":"assistant","content":[{"type":"thinking","thinking":"plan"}]}}',
      '{"type":"assistant","message":{"role":"assistant","content":[{"type":"text","text":"PONG"}]}}',
      '{"type":"result","subtype":"success","is_error":false,"result":"PONG","usage":{"input_tokens":15,"output_tokens":3}}',
    ].join('\n');

    assert.strictEqual(runner.extractAnswerOnly(claudeStream), 'PONG');

    const ok = runner.evaluateResponse({
      exitCode: 0,
      stdout: claudeStream,
      stderr: '',
      chunkCount: 5,
      stdoutBytes: claudeStream.length,
      stderrBytes: 0,
      firstOutputAtMs: 900,
      lastOutputAtMs: 58_000,
      maxGapMs: 12_000,
      gapThresholdMs: DEFAULT_SILENCE_TIMEOUT_MS,
    });
    assert.strictEqual(ok.success, true);
    assert.strictEqual(ok.errorCode, 'OK');
    assert.strictEqual(ok.stream.chunkCount, 5);
    assert.strictEqual(ok.stream.hasActualOutput, true);
  });

  test('Claude Code stream killed before the result event still yields assistant text', () => {
    const killed = [
      '{"type":"system","subtype":"init","session_id":"sess-1"}',
      '{"type":"assistant","message":{"role":"assistant","content":[{"type":"text","text":"partial answer"}]}}',
    ].join('\n');

    // Without a result event, the assistant text is the only real
    // output, and the status/metadata events must never be mistaken for it.
    assert.strictEqual(runner.extractAnswerOnly(killed), 'partial answer');
  });

  test('cancelThread kills the child and reports a paused interruption', async () => {
    const managed = createManagedRunner('thread_cancel_local', detector);
    const runner = managed.runner;
    runner.buildCommand = () => ({
      command: process.execPath,
      args: ['-e', 'setInterval(() => {}, 1000)'],
      useShell: false,
    });

    const execution = runner.execute({
      agent: 'antigravity',
      prompt: 'long running',
      isRework: false,
      receiverSessionId: 'session-cancel-local',
      taskThreadId: 'thread_cancel_local',
      taskRound: 1,
      executionIdentity: managed.executionIdentity,
      artifactDir: managed.task.artifactDir,
      onChildPid: managed.onChildPid,
      onProcessScopeReserved: managed.onProcessScopeReserved,
    });

    await managed.childBound;
    const canceled = runner.cancelThread('thread_cancel_local', 'pause', 'pause from test', 'test');
    assert.strictEqual(canceled, true);

    const result = await execution;
    assert.strictEqual(result.interruption?.kind, 'paused', JSON.stringify(result));
    assert.match(result.error || '', /pause from test/);
    assert.notStrictEqual(result.exitCode, 0);
    managed.dispose();
  });

  test('a cancellation file from another process stops the child', async () => {
    const tempDir = fs.mkdtempSync(path.join(os.tmpdir(), 'agent-bridge-cancel-'));
    const registry = new CancellationRegistry(tempDir);
    const managed = createManagedRunner('thread_cancel_external', detector, registry);
    const runner = managed.runner;
    runner.buildCommand = () => ({
      command: process.execPath,
      args: ['-e', 'setInterval(() => {}, 1000)'],
      useShell: false,
    });

    try {
      const execution = runner.execute({
        agent: 'antigravity',
        prompt: 'long running',
        isRework: false,
        receiverSessionId: 'session-cancel-external',
        taskThreadId: 'thread_cancel_external',
        taskRound: 1,
        executionIdentity: managed.executionIdentity,
        artifactDir: managed.task.artifactDir,
        onChildPid: managed.onChildPid,
        onProcessScopeReserved: managed.onProcessScopeReserved,
      });

      await managed.childBound;
      registry.request('thread_cancel_external', 'pause', 'external pause', 'other-process');

      const result = await execution;
      assert.strictEqual(result.interruption?.kind, 'paused');
      assert.match(result.error || '', /external pause/);
    } finally {
      runner.cancelThread('thread_cancel_external', 'stop', 'test cleanup', 'test');
      try {
        fs.rmSync(tempDir, { recursive: true, force: true });
      } catch {}
      managed.store.dispose();
    }
  });

  test('should detect active sessions for claude_code and antigravity', () => {
    // Detection reads the agents' native session stores under the user home, so
    // the fixtures live in a throwaway home instead of a pre-existing install.
    const home = fs.mkdtempSync(path.join(os.tmpdir(), 'bridge-detect-session-'));
    const workspace = path.join(home, 'workspace');
    const claudeSession = '7f3c9a1e-0b2d-4c5e-8f60-112233445566';
    const antigravitySession = 'anti-session-fixture';
    const previousHome = process.env.HOME;
    const previousUserProfile = process.env.USERPROFILE;

    try {
      fs.mkdirSync(path.join(home, '.claude', 'projects', 'workspace-project'), { recursive: true });
      fs.writeFileSync(
        path.join(home, '.claude', 'projects', 'workspace-project', `${claudeSession}.jsonl`),
        '{}\n',
      );
      const conversations = path.join(home, '.gemini', 'antigravity-cli', 'conversations');
      fs.mkdirSync(conversations, { recursive: true });
      fs.writeFileSync(path.join(conversations, `${antigravitySession}.db`), 'fixture');

      process.env.HOME = home;
      process.env.USERPROFILE = home;

      const detectedClaude = detector.detectActiveSession('claude_code', workspace);
      assert.strictEqual(detectedClaude, claudeSession);

      const detectedAnti = detector.detectActiveSession('antigravity', undefined, [
        'non-existent-excluded-session',
      ]);
      assert.strictEqual(detectedAnti, antigravitySession);
    } finally {
      if (previousHome === undefined) delete process.env.HOME;
      else process.env.HOME = previousHome;
      if (previousUserProfile === undefined) delete process.env.USERPROFILE;
      else process.env.USERPROFILE = previousUserProfile;
      fs.rmSync(home, { recursive: true, force: true });
    }
  });

  test('should detect transient network and eligibility errors correctly', () => {
    const eofErr = {
      exitCode: 1,
      stdout: '',
      stderr: 'Eligibility check failed: Post "https://daily-cloudcode-pa.googleapis.com/v1internal:loadCodeAssist": EOF',
      extractedOutput: '',
      durationMs: 7500,
      error: 'Eligibility check failed: Post "https://daily-cloudcode-pa.googleapis.com/v1internal:loadCodeAssist": EOF',
    };
    assert.strictEqual(runner.isTransientError(eofErr), true);

    const normalErr = {
      exitCode: 1,
      stdout: '',
      stderr: 'Compilation error: Unresolved reference: foo',
      extractedOutput: '',
      durationMs: 12000,
      error: 'Compilation error: Unresolved reference: foo',
    };
    assert.strictEqual(runner.isTransientError(normalErr), false);

    const successRes = {
      exitCode: 0,
      stdout: 'All done',
      stderr: '',
      extractedOutput: 'All done',
      durationMs: 5000,
    };
    assert.strictEqual(runner.isTransientError(successRes), false);
  });

  test('should treat the DSH transport connection error as transient and retryable', () => {
    const transportFailure = {
      exitCode: 1,
      stdout: '',
      stderr: 'dsh: TRANSPORT: Connection error.',
      extractedOutput: '',
      durationMs: 900,
      error: 'dsh: TRANSPORT: Connection error.',
    };
    assert.strictEqual(runner.isTransportFailure(transportFailure), true);
    assert.strictEqual(runner.isTransientError(transportFailure), true);
    assert.strictEqual(runner.isRetryableFailure(transportFailure), true);

    // A genuine failure must not be replayed just because it mentions a socket.
    const realFailure = {
      exitCode: 1,
      stdout: '',
      stderr: 'error TS2304: Cannot find name "connection".',
      extractedOutput: '',
      durationMs: 12_000,
    };
    assert.strictEqual(runner.isTransportFailure(realFailure), false);
    assert.strictEqual(runner.isRetryableFailure(realFailure), false);
  });

  test('should treat an agy non-interactive auth timeout as transient and retryable', () => {
    const authTimeout = {
      exitCode: 1,
      stdout:
        'Authentication required. Please visit the URL to log in:\n' +
        '  https://accounts.google.com/o/oauth2/auth?client_id=abc\n\n' +
        'Waiting for authentication (timeout 60s)...\n' +
        'Or, paste the authorization code here and press Enter:\n' +
        'Error: authentication timed out.\n',
      stderr: 'error: authentication failed or timed out',
      extractedOutput: '',
      durationMs: 60_500,
      error: 'authentication failed or timed out',
    };
    assert.strictEqual(detectsAuthTimeout(authTimeout.stdout), true);
    assert.strictEqual(runner.isTransientError(authTimeout), true);
    assert.strictEqual(runner.isRetryableFailure(authTimeout), true);

    // A run that printed the login URL but then authenticated on the keyring is
    // not a timeout: replaying it would duplicate the round.
    const recovered = {
      exitCode: 0,
      stdout:
        'Authentication required. Please visit the URL to log in:\n  https://accounts.google.com/x\n' +
        'Print mode: silent auth succeeded\n',
      stderr: '',
      extractedOutput: 'OK',
      durationMs: 4200,
    };
    assert.strictEqual(detectsAuthTimeout(recovered.stdout), false);
    assert.strictEqual(runner.isRetryableFailure(recovered), false);
  });

  test('should replay an agent that died in the auth fallback and succeed on the retry', async () => {
    // First launch reproduces the real failure: agy cannot read the keyring in
    // time, falls back to interactive OAuth and aborts after the prompt. The
    // replay must recover instead of failing the whole round.
    const marker = path.join(os.tmpdir(), `agy-auth-retry-${process.pid}-${Math.random().toString(16).slice(2)}`);
    const authRunner = new AutonomousRunner(detector);
    authRunner.buildCommand = () => ({
      command: process.execPath,
      args: [
        '-e',
        [
          `const fs = require('fs'); const m = ${JSON.stringify(marker)};`,
          'if (!fs.existsSync(m)) {',
          "  fs.writeFileSync(m, '1');",
          "  process.stdout.write('Waiting for authentication (timeout 60s)...\\n');",
          "  process.stderr.write('error: authentication failed or timed out\\n');",
          '  process.exit(1);',
          '}',
          "process.stdout.write('OK\\n');",
        ].join(''),
      ],
      useShell: false,
    });

    try {
      const result = await authRunner.execute({
        agent: 'antigravity',
        prompt: 'x',
        isRework: false,
        receiverSessionId: 'session-auth-retry',
        timeoutMs: 60_000,
        maxRetries: 3,
        retryBackoffMs: 1,
        authBackoffMs: 1,
      });

      assert.strictEqual(result.exitCode, 0, `retry should recover, got: ${result.stderr}`);
      assert.match(result.stdout, /OK/);
    } finally {
      try {
        fs.unlinkSync(marker);
      } catch {
        /* best effort */
      }
    }
  });

  test('should retry a dropped transport that still exited 0 with no final answer', () => {
    const emptyStream = {
      chunkCount: 1,
      stdoutBytes: 0,
      stderrBytes: 34,
      maxGapMs: 0,
      gapThresholdMs: 600_000,
      hasActualOutput: false,
      continuous: true,
    };
    const swallowedTransport = {
      exitCode: 0,
      stdout: '',
      stderr: 'dsh: TRANSPORT: Connection error.',
      extractedOutput: '',
      durationMs: 800,
      assessment: {
        success: false,
        errorCode: 'EMPTY_OUTPUT',
        exitCode: 0,
        stream: emptyStream,
        reason: 'no final answer',
      },
    };
    assert.strictEqual(runner.isRetryableFailure(swallowedTransport as any), true);

    // Exit 0 + empty output with no transport evidence stays a hard failure.
    const quietEmpty = {
      ...swallowedTransport,
      stderr: '',
      assessment: { ...swallowedTransport.assessment, reason: 'no final answer' },
    };
    assert.strictEqual(runner.isRetryableFailure(quietEmpty as any), false);

    // A paused/stopped run must never be revived by the retry loop.
    const paused = {
      ...swallowedTransport,
      exitCode: 1,
      interruption: { kind: 'paused', reason: 'user pause', at: new Date().toISOString() },
    };
    assert.strictEqual(runner.isRetryableFailure(paused as any), false);
  });

  test('execute replays the same prompt after a transport drop and returns the good attempt', async () => {
    const tempDir = fs.mkdtempSync(path.join(os.tmpdir(), 'agent-bridge-retry-'));
    const counterFile = path.join(tempDir, 'attempts.txt');
    const retryRunner = new AutonomousRunner(detector);
    retryRunner.buildCommand = () => {
      const seen = fs.existsSync(counterFile) ? Number(fs.readFileSync(counterFile, 'utf8')) : 0;
      fs.writeFileSync(counterFile, String(seen + 1));
      const script =
        seen === 0
          ? 'process.stderr.write("dsh: TRANSPORT: Connection error.\\n"); process.exit(0);'
          : 'process.stdout.write("recovered answer\\n");';
      return { command: process.execPath, args: ['-e', script], useShell: false };
    };

    try {
      const result = await retryRunner.execute({
        agent: 'deepseek_harness',
        prompt: 'same prompt',
        isRework: false,
        receiverSessionId: 'session-retry',
        maxRetries: 2,
        retryBackoffMs: 10,
      });

      assert.strictEqual(result.exitCode, 0);
      assert.strictEqual(result.assessment?.success, true);
      assert.match(result.extractedOutput, /recovered answer/);
      assert.strictEqual(fs.readFileSync(counterFile, 'utf8').trim(), '2');
    } finally {
      try {
        fs.rmSync(tempDir, { recursive: true, force: true });
      } catch {}
    }
  });

  test('execute records wall-clock and suspension-adjusted gap metrics separately', async () => {
    const gapRunner = new AutonomousRunner(detector);
    gapRunner.buildCommand = () => ({
      command: process.execPath,
      args: ['-e', 'process.stdout.write("done\\n")'],
      useShell: false,
    });

    const result = await gapRunner.executeOnce({
      agent: 'antigravity',
      prompt: 'x',
      isRework: false,
      receiverSessionId: 'session-gap-metrics',
    });

    assert.strictEqual(result.assessment?.success, true);
    const stream = result.assessment!.stream;
    assert.strictEqual(typeof stream.rawMaxGapMs, 'number');
    assert.ok((stream.rawMaxGapMs ?? 0) >= stream.maxGapMs);
    assert.strictEqual(stream.excludedSuspensionMs, 0);
    assert.strictEqual(stream.suspensionCount, 0);
    assert.strictEqual(stream.gapExceeded, false);
  });

  test('execute resumes the native session opened by the failed attempt instead of starting a new one', async () => {
    const retryRunner = new AutonomousRunner(detector);
    const seen: any[] = [];
    retryRunner.executeOnce = async (options: any) => {
      seen.push(options);
      if (seen.length === 1) {
        return {
          exitCode: 1,
          stdout: '',
          stderr: 'dsh: TRANSPORT: Connection error.',
          extractedOutput: '',
          durationMs: 5,
          actualSessionId: 'session-carried-1',
          error: 'dsh: TRANSPORT: Connection error.',
        };
      }
      return {
        exitCode: 0,
        stdout: 'done',
        stderr: '',
        extractedOutput: 'done',
        durationMs: 5,
        actualSessionId: 'session-carried-1',
      };
    };

    const result = await retryRunner.execute({
      agent: 'deepseek_harness',
      prompt: 'same prompt',
      isRework: false,
      receiverSessionId: '',
      maxRetries: 1,
      retryBackoffMs: 5,
    });

    assert.strictEqual(result.exitCode, 0);
    assert.strictEqual(seen.length, 2);
    assert.strictEqual(seen[0].isRework, false);
    assert.strictEqual(
      seen[1].isRework,
      true,
      'the retry must continue the session the failed attempt already opened',
    );
    assert.strictEqual(seen[1].receiverSessionId, 'session-carried-1');
  });

  test('execute aborts retry loop and does not spawn subsequent attempts when cancelled during backoff sleep', async () => {
    const managed = createManagedRunner('thread_cancel_sleep', detector);
    const retryRunner = managed.runner;
    let attempts = 0;
    retryRunner.executeOnce = async () => {
      attempts++;
      return {
        exitCode: 1,
        stdout: '',
        stderr: 'dsh: TRANSPORT: Connection error.',
        extractedOutput: '',
        durationMs: 5,
        error: 'dsh: TRANSPORT: Connection error.',
      };
    };

    const execution = retryRunner.execute({
      agent: 'deepseek_harness',
      prompt: 'will be cancelled',
      isRework: false,
      receiverSessionId: '',
      taskThreadId: 'thread_cancel_sleep',
      maxRetries: 3,
      retryBackoffMs: 500,
      executionIdentity: managed.executionIdentity,
      artifactDir: managed.task.artifactDir,
      onChildPid: managed.onChildPid,
      onProcessScopeReserved: managed.onProcessScopeReserved,
    });

    // Wait until attempt 1 fails and enters cancellable backoff sleep
    await new Promise((r) => setTimeout(r, 60));
    retryRunner.cancelThread('thread_cancel_sleep', 'delete', 'user deleted task', 'test');

    const result = await execution;
    assert.strictEqual(result.interruption?.kind, 'deleted');
    assert.strictEqual(result.interruption?.reason, 'user deleted task');
    assert.strictEqual(attempts, 1, 'retry runner must never spawn attempt 2 after cancellation');
    managed.dispose();
  });

  test('pre-spawn cancellation check prevents any process from being spawned', async () => {
    const managed = createManagedRunner('thread_precancel', detector);
    const runner = managed.runner;
    let spawned = false;
    runner.buildCommand = () => {
      spawned = true;
      return { command: process.execPath, args: ['-e', 'process.exit(0)'], useShell: false };
    };

    // Pre-cancel before execute is called
    runner.cancelThread('thread_precancel', 'pause', 'pre-spawn pause', 'test');

    const result = await runner.execute({
      agent: 'antigravity',
      prompt: 'should never run',
      isRework: false,
      receiverSessionId: '',
      taskThreadId: 'thread_precancel',
      taskRound: 1,
      executionIdentity: managed.executionIdentity,
      artifactDir: managed.task.artifactDir,
      onChildPid: managed.onChildPid,
      onProcessScopeReserved: managed.onProcessScopeReserved,
    });

    assert.strictEqual(result.interruption?.kind, 'paused');
    assert.strictEqual(result.interruption?.reason, 'pre-spawn pause');
    assert.strictEqual(spawned, false, 'process must never be spawned when cancelled upfront');
    managed.dispose();
  });

  test('a pause remembered without a child must be cleared before a resume can run', async () => {
    const managed = createManagedRunner('thread_remembered_pause', detector);
    const resumeRunner = managed.runner;
    let spawns = 0;
    resumeRunner.buildCommand = () => {
      spawns++;
      return {
        command: process.execPath,
        args: ['-e', 'console.log("resumed")'],
        useShell: false,
      };
    };
    resumeRunner.executeOnce = async () => {
      spawns++;
      return {
        exitCode: 0, stdout: 'resumed', stderr: '', extractedOutput: 'resumed', durationMs: 1,
        assessment: { success: true, errorCode: 'OK', exitCode: 0,
          stream: { chunkCount: 1, stdoutBytes: 7, stderrBytes: 0, firstOutputAtMs: 0, lastOutputAtMs: 0,
            maxGapMs: 0, rawMaxGapMs: 0, excludedSuspensionMs: 0, suspensionCount: 0, gapThresholdMs: 600_000,
            hasActualOutput: true, continuous: true, gapExceeded: false } },
      };
    };

    // A pause that landed while the round had no child yet (queued / pre-spawn).
    // No settling round ever consumes it, so it stays remembered.
    resumeRunner.cancelThread('thread_remembered_pause', 'pause', 'queued pause', 'test');

    const blocked = await resumeRunner.execute({
      agent: 'antigravity',
      prompt: 'resume me',
      isRework: true,
      receiverSessionId: '',
      taskThreadId: 'thread_remembered_pause',
      taskRound: 1,
      maxRetries: 0,
      executionIdentity: managed.executionIdentity,
      artifactDir: managed.task.artifactDir,
      onChildPid: managed.onChildPid,
      onProcessScopeReserved: managed.onProcessScopeReserved,
    });
    assert.strictEqual(blocked.interruption?.kind, 'paused');
    assert.strictEqual(spawns, 0, 'a remembered pause must still stop the run it was raised for');

    // Resuming re-arms the same task; the resume path clears the remembered pause.
    resumeRunner.clearPendingCancellation('thread_remembered_pause');
    const resumed = await resumeRunner.execute({
      agent: 'antigravity',
      prompt: 'resume me',
      isRework: true,
      receiverSessionId: '',
      taskThreadId: 'thread_remembered_pause',
      taskRound: 1,
      maxRetries: 0,
      executionIdentity: managed.executionIdentity,
      artifactDir: managed.task.artifactDir,
      onChildPid: managed.onChildPid,
      onProcessScopeReserved: managed.onProcessScopeReserved,
    });

    assert.strictEqual(resumed.interruption, undefined, 'the resumed round must actually run');
    assert.strictEqual(resumed.exitCode, 0);
    assert.strictEqual(spawns, 1);
    managed.dispose();
  });

  test('a runner holding the task store reports a paused or deleted task as cancelled', () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'agent-bridge-runner-store-'));
    const store = new TaskStore(dir);
    const now = new Date().toISOString();
    const storeRunner = new AutonomousRunner(
      detector,
      undefined,
      new CancellationRegistry(dir),
      store,
    );

    try {
      store.upsertTask({
    reviewFlow: 'dedicated',
    reviewBootstrap: { phase: 'confirmed', attempts: 1 },
    reviewerSessionCaptured: true,
    reviewerSessionId: ('reviewer-' + ('thread_store_1')),
    callerSessionId: ('reviewer-' + ('thread_store_1')),
        threadId: 'thread_store_1',
        title: 'store-driven cancellation',
        initiatorAgent: 'codex',
        targetAgent: 'antigravity',
        status: 'running',
        currentRound: 1,
        createdAt: now,
        updatedAt: now,
        receiverSessionId: '',
        workspace: testWorkspace(process.cwd()),
        summary: { lastPromptSnippet: '', lastOutputSnippet: '', totalDurationMs: 0 },
        rounds: [
          {
            round: 1,
            type: 'initial',
            prompt: 'do the work',
            status: 'running',
            durationMs: 0,
            timestamp: now,
          },
        ],
      } as DelegationThread);

      assert.strictEqual(
        storeRunner.checkPendingCancellation('thread_store_1', true),
        undefined,
        'a healthy running task is not cancelled',
      );

      const paused = store.getTask('thread_store_1')!;
      paused.status = 'paused';
      paused.interruption = {
        kind: 'paused',
        reason: 'paused in store',
        at: now,
        by: 'user',
      };
      store.upsertTask(paused);

      const pauseRequest = storeRunner.checkPendingCancellation('thread_store_1', true);
      assert.strictEqual(pauseRequest?.action, 'pause');
      assert.strictEqual(pauseRequest?.reason, 'paused in store');

      store.deleteTask('thread_store_1');
      assert.strictEqual(
        storeRunner.checkPendingCancellation('thread_store_1', true)?.action,
        'delete',
        'a task deleted from the store aborts its running round',
      );
      assert.strictEqual(
        storeRunner.checkPendingCancellation('thread_store_1', false),
        undefined,
        'a task that never existed is not reported as deleted',
      );
    } finally {
      store.dispose();
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });

  test('should distinguish rate limit errors from innocent code outputs, hashes, UUIDs and line numbers', () => {
    // Innocent patterns that should NOT trigger rate limiting
    assert.strictEqual(
      runner.isRateLimitOrQuotaError('609e3083621647429d255ca4b10c431a'),
      false,
      'Random hash containing 429 substring should not trigger rate limit',
    );
    assert.strictEqual(
      runner.isRateLimitOrQuotaError('141a642999ef43fabbff3086f2ab5333'),
      false,
      'Another hash containing 429 substring should not trigger rate limit',
    );
    assert.strictEqual(
      runner.isRateLimitOrQuotaError('bot-a95fea8c-8905-4293-b1fd-6c70bfffc304'),
      false,
      'UUID containing 4293 should not trigger rate limit',
    );
    assert.strictEqual(
      runner.isRateLimitOrQuotaError('429: val stepEvents = mutableListOf<GameEvent>()'),
      false,
      'Code line number 429: should not trigger rate limit',
    );
    assert.strictEqual(
      runner.isRateLimitOrQuotaError('2429: val ledgerConfig = CheatEconomyConfig()'),
      false,
      'Code line number 2429: should not trigger rate limit',
    );
    assert.strictEqual(
      runner.isRateLimitOrQuotaError('fun isOverloaded(): Boolean = false'),
      false,
      'Normal programming term "overloaded" should not trigger rate limit',
    );
    assert.strictEqual(
      runner.isRateLimitOrQuotaError('resetForNewRound() resets state across rounds'),
      false,
      '"resets state" should not trigger rate limit',
    );

    // Genuine rate limit errors that SHOULD trigger
    assert.strictEqual(
      runner.isRateLimitOrQuotaError('Error 429: Too Many Requests. Please retry after 120 seconds.'),
      true,
      'Error 429 should trigger rate limit',
    );
    assert.strictEqual(
      runner.isRateLimitOrQuotaError('HTTP 429 Too Many Requests'),
      true,
      'HTTP 429 should trigger rate limit',
    );
    assert.strictEqual(
      runner.isRateLimitOrQuotaError('{"error": {"code": 429, "message": "Rate limit exceeded"}}'),
      true,
      'JSON error with code 429 should trigger rate limit',
    );
    assert.strictEqual(
      runner.isRateLimitOrQuotaError('Rate limit exceeded: please try again in 5 minutes'),
      true,
      'Rate limit exceeded message should trigger rate limit',
    );
    assert.strictEqual(
      runner.isRateLimitOrQuotaError('Quota exceeded for metric gemini.googleapis.com/requests'),
      true,
      'Quota exceeded should trigger rate limit',
    );
    assert.strictEqual(
      runner.isRateLimitOrQuotaError('Resource exhausted (429): model is overloaded'),
      true,
      'Resource exhausted / model is overloaded should trigger rate limit',
    );
  });
});

