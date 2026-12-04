import { test, describe } from 'node:test';
import * as assert from 'node:assert';
import * as child_process from 'child_process';
import * as fs from 'fs';
import * as path from 'path';
import * as os from 'os';
import { TaskExecutionRegistry } from '../bridge/task-execution-registry';
import { getProcessBirthId, probeProcessIdentity, windowsDescendantIdentitiesFromSnapshot } from '../bridge/platform';

const dirs: string[] = [];
function tempDir(): string {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'agent-bridge-execution-registry-'));
  dirs.push(dir);
  return dir;
}

describe('TaskExecutionRegistry - observation without mutual exclusion', () => {
  test('same-workspace registrations coexist and legacy lock files do not block them', () => {
    const storage = tempDir();
    const ws = path.join(storage, 'workspace');
    fs.mkdirSync(path.join(storage, 'leases'), { recursive: true });
    const old = { token: 'old', pid: process.pid, threadId: 'legacy', round: 1, acquiredAt: Date.now(), updatedAt: Date.now(), workspace: ws };
    fs.writeFileSync(path.join(storage, 'execution.lock'), JSON.stringify(old));
    fs.writeFileSync(path.join(storage, 'leases', 'old.lock'), JSON.stringify(old));

    const a = new TaskExecutionRegistry(storage);
    const b = new TaskExecutionRegistry(storage);
    const first = a.begin('thread_a', 1, 'codex', ws);
    const second = b.begin('thread_b', 1, 'claude_code', ws);
    const firstRecord = JSON.parse(fs.readFileSync(first.recordPath, 'utf8'));
    assert.equal(firstRecord.birthId, undefined, 'legacy registry callers keep their historical identity shape');

    assert.notStrictEqual(first.token, second.token);
    assert.deepStrictEqual(
      a.listOwners().map((owner) => owner.threadId).sort(),
      ['thread_a', 'thread_b'],
      'legacy records must not count against other threads or enabled concurrency limits',
    );
    assert.strictEqual(a.getOwner('legacy')?.threadId, 'legacy', 'legacy lock remains readable for same-thread recovery');
    assert.strictEqual(fs.existsSync(path.join(storage, 'execution.lock')), true, 'legacy files are ignored, not rewritten');
    const ownBirthId = getProcessBirthId(process.pid);
    const v2 = a.begin('thread_v2', 1, 'codex', ws, 'developer', ownBirthId);
    assert.equal(JSON.parse(fs.readFileSync(v2.recordPath, 'utf8')).birthId, ownBirthId);
    a.end(first);
    b.end(second);
    a.end(v2);
    a.dispose();
    b.dispose();
  });

  test('end only removes the matching thread registration', () => {
    const storage = tempDir();
    const registry = new TaskExecutionRegistry(storage);
    const first = registry.begin('thread_a', 1, 'codex');
    const second = registry.begin('thread_b', 1, 'agy');
    registry.end(first);
    assert.deepStrictEqual(registry.listOwners().map((owner) => owner.threadId), ['thread_b']);
    registry.end(second);
    registry.dispose();
  });

  test('orphan cancellation targets the registered thread PID only', async () => {
    const storage = tempDir();
    const registry = new TaskExecutionRegistry(storage, { orphanGraceMs: 0 });
    const child = child_process.spawn(process.execPath, ['-e', 'setInterval(() => {}, 1000)'], {
      stdio: 'ignore',
      windowsHide: true,
    });
    assert.ok(child.pid);
    const exited = new Promise<void>((resolve) => child.once('exit', () => resolve()));
    const target = registry.begin('thread_target', 1, 'codex');
    const other = registry.begin('thread_other', 1, 'claude_code');
    try {
      const childBirthId = getProcessBirthId(child.pid!);
      registry.attachChildPid(child.pid!, target, childBirthId);
      assert.equal(JSON.parse(fs.readFileSync(target.recordPath, 'utf8')).childBirthId, childBirthId);
      registry.killOrphanChild('thread_other', true);
      assert.strictEqual(child.exitCode, null, 'cancelling an unrelated thread must not kill this child');
      const stopped = registry.killOrphanChild('thread_target', true);
      if (process.platform === 'win32') assert.strictEqual(stopped, true);
      await exited;
      assert.notStrictEqual(child.exitCode, null);
    } finally {
      if (child.exitCode === null) child.kill('SIGKILL');
      registry.end(target);
      registry.end(other);
      registry.dispose();
    }
  });

  test('Windows orphan stop refuses missing and mismatched identity', { skip: process.platform !== 'win32' }, () => {
    const registry = new TaskExecutionRegistry(tempDir());
    const child = child_process.spawn(process.execPath, ['-e', 'setInterval(() => {}, 1000)'], { stdio: 'ignore', windowsHide: true });
    assert.ok(child.pid);
    const birth = getProcessBirthId(child.pid!);
    assert.ok(birth);
    const registration = registry.begin('thread_orphan_identity', 1);
    try {
      registry.attachChildPid(child.pid, registration);
      assert.strictEqual(registry.killOrphanChild(registration.threadId, true), false);
      registry.attachChildPid(child.pid, registration, '1');
      assert.strictEqual(registry.killOrphanChild(registration.threadId, true), false);
      assert.strictEqual(probeProcessIdentity(child.pid!, birth), 'alive');
    } finally { child.kill(); registry.end(registration); registry.dispose(); }
  });
});

test('Windows ancestry identities come from the same snapshot as parent links', () => {
  const rows = [{ ProcessId: 10, ParentProcessId: 1, Created: '100' },
    { ProcessId: 11, ParentProcessId: 10, Created: '200' }];
  assert.deepStrictEqual(windowsDescendantIdentitiesFromSnapshot(10, '100', rows), [{ pid: 11, birthId: '200' }]);
  assert.throws(() => windowsDescendantIdentitiesFromSnapshot(10, '101', rows));
  assert.throws(() => windowsDescendantIdentitiesFromSnapshot(10, '100', [rows[0], { ...rows[1], Created: null }]));
  assert.throws(() => windowsDescendantIdentitiesFromSnapshot(10, '100', [rows[1]]));
  assert.deepStrictEqual(windowsDescendantIdentitiesFromSnapshot(10, '100', [rows[1]], true), [{ pid: 11, birthId: '200' }]);
  assert.throws(() => windowsDescendantIdentitiesFromSnapshot(10, '100', [{ ...rows[0], Created: '300' }, rows[1]], true));
});

test('temp execution-registry directories are removed', () => {
  while (dirs.length > 0) {
    fs.rmSync(dirs.pop()!, { recursive: true, force: true });
  }
});

// Exercise the public domain entry points with ledger snapshots, without a store or process probes.
describe('record-only execution domain rules', () => {
  test('historical records and terminal or reserved tasks fail v2 admission', async () => {
    const { validateV2ExecutionEligibility } = await import('../bridge/domain/execution-rules');
    const task = { threadId: 'historical', status: 'queued' } as import('../bridge/types').DelegationThread;
    assert.equal(validateV2ExecutionEligibility(task).eligible, false);
    const v1 = { ...task, execution: { version: 1 } } as import('../bridge/types').DelegationThread;
    assert.deepStrictEqual((validateV2ExecutionEligibility(v1) as { code: string }).code, 'LEGACY_VERSION_1');
    const v2 = { ...task, execution: { version: 2, revision: 0, operationId: 'op', phase: 'develop' } } as import('../bridge/types').DelegationThread;
    assert.equal(validateV2ExecutionEligibility(v2).eligible, true);
    assert.equal((validateV2ExecutionEligibility({ ...v2, status: 'completed' }) as { code: string }).code, 'TERMINAL_STATUS');
    assert.equal((validateV2ExecutionEligibility({ ...v2, archivedAt: 'then' }) as { code: string }).code, 'ARCHIVED');
  });

  test('a verdict belongs only to the active dedicated reviewer run', async () => {
    const { isCurrentReviewerRun } = await import('../bridge/domain/execution-rules');
    const task = {
      reviewFlow: 'dedicated', status: 'reviewing', reviewBootstrap: { phase: 'confirmed' },
      reviewerSessionCaptured: true, callerSessionId: 'reviewer-session', reviewerSessionId: 'reviewer-session',
      execution: { version: 2, phase: 'review', run: { id: 'run-a', role: 'reviewer', state: 'active' } },
    } as import('../bridge/types').DelegationThread;
    assert.equal(isCurrentReviewerRun(task, 'run-a'), true);
    assert.equal(isCurrentReviewerRun(task, 'run-b'), false);
    assert.equal(isCurrentReviewerRun({ ...task, reviewFlow: 'legacy' }, 'run-a'), false);
    assert.equal(isCurrentReviewerRun({ ...task, status: 'running' }, 'run-a'), false);
    assert.equal(isCurrentReviewerRun({ ...task, callerSessionId: 'other' }, 'run-a'), false);
    assert.equal(isCurrentReviewerRun({ ...task, execution: { ...task.execution!, next: { phase: 'develop', round: 2 } } }, 'run-a'), false);
    assert.equal(isCurrentReviewerRun({ ...task, execution: { ...task.execution!, run: { ...task.execution!.run!, unconfirmed: true } } }, 'run-a'), false);
  });
});

describe('phase admission and failure classification domain rules', () => {
  test('compares the requested phase and round to the persisted handoff or current execution', async () => {
    const { executionPhaseMismatch } = await import('../bridge/domain/execution-rules');
    const current = { phase: 'review', round: 1 } as import('../bridge/types').ExecutionControl;
    assert.equal(executionPhaseMismatch(current, 'review', 1), undefined);
    assert.equal(executionPhaseMismatch(current, 'develop', 1), 'PHASE_MISMATCH: expected develop, found review');
    assert.equal(executionPhaseMismatch(current, 'review', 2), 'ROUND_MISMATCH: expected 2, found 1');
    const handoff = { ...current, next: { phase: 'develop' as const, round: 2 } };
    assert.equal(executionPhaseMismatch(handoff, 'develop', 2), undefined);
    assert.equal(executionPhaseMismatch(handoff, 'review', 1), 'NEXT_MISMATCH: persisted handoff no longer matches the requested phase.');
    assert.equal(executionPhaseMismatch(handoff, 'develop', 1), 'NEXT_MISMATCH: persisted handoff no longer matches the requested phase.');
    assert.equal(executionPhaseMismatch({ ...current, round: 0 }, 'review', 2), undefined);
  });

  test('quota precedes retry and either automatic path requires both budgets', async () => {
    const { classifyPhaseFailure } = await import('../bridge/domain/execution-rules');
    const execution = { autoRetriesUsed: 0, budget: { maxAutoRetries: 2, spentActiveMs: 0, limitMs: 100 } };
    assert.deepStrictEqual(classifyPhaseFailure({ code: 'OTHER', transient: true, quotaResetsAt: 'reset' }, execution), { kind: 'quota', quotaResetsAt: 'reset' });
    assert.deepStrictEqual(classifyPhaseFailure({ code: 'TRANSIENT', transient: true }, execution), { kind: 'retry', nextUsed: 1 });
    assert.deepStrictEqual(classifyPhaseFailure({ code: 'RATE_LIMITED', transient: true }, execution), { kind: 'fail' });
    assert.deepStrictEqual(classifyPhaseFailure({ code: 'OTHER' }, execution), { kind: 'fail' });
    for (const exhausted of [
      { ...execution, autoRetriesUsed: 2 },
      { ...execution, budget: { ...execution.budget, spentActiveMs: 100 } },
    ]) {
      assert.deepStrictEqual(classifyPhaseFailure({ code: 'RATE_LIMITED', quotaResetsAt: 'reset' }, exhausted), { kind: 'fail' });
      assert.deepStrictEqual(classifyPhaseFailure({ code: 'TRANSIENT', transient: true }, exhausted), { kind: 'fail' });
    }
  });
});
