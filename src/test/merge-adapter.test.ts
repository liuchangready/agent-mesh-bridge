import { test } from 'node:test';
import * as assert from 'node:assert/strict';
import { MergeAdapter } from '../bridge/merge-adapter';
import type { TaskStore } from '../bridge/task-store';
import type { MergeCoordinator } from '../bridge/merge-coordinator';
import type { MeshFileLock } from '../bridge/mesh-file-lock';

function fixture() {
  const thread: any = { status: 'merging', execution: { version: 2, operationId: 'operation', generation: 2, round: 1, run: { id: 'run', state: 'running' } } };
  const calls: any[][] = [];
  const store = { ensureUpToDate() {}, getTask() { return thread; } } as unknown as TaskStore;
  const coordinator = { async mergeApprovedAttempt(...args: any[]) { calls.push(args); return { status: 'merged' }; } } as unknown as MergeCoordinator;
  const adapter = new MergeAdapter(store, coordinator, async () => { throw new Error('unexpected transition'); });
  return { thread, calls, adapter };
}

test('merge adapter forwards the controller-owned lock and child registration to Git delivery', async () => {
  const { adapter, calls } = fixture();
  const onChildPid = () => {};
  const release = () => {};
  const lock = {} as MeshFileLock;
  const result = await adapter.executeMergeAdapter('thread', 'run', undefined, onChildPid, release, { operationId: 'operation', generation: 2, round: 1 }, lock);
  assert.deepEqual(result, { ok: true });
  assert.deepEqual(calls, [['thread', onChildPid, release, false, lock]]);
});

test('merge adapter rejects stale or paused runs before entering Git delivery', async () => {
  const { thread, calls, adapter } = fixture();
  for (const mutation of [() => { thread.execution.run.id = 'other'; }, () => { thread.execution.run.id = 'run'; thread.status = 'paused'; }, () => { thread.status = 'merging'; thread.execution.run.unconfirmed = true; }]) {
    mutation();
    const result = await adapter.executeMergeAdapter('thread', 'run', undefined, undefined, undefined, { operationId: 'operation', generation: 2, round: 1 });
    assert.equal(result.ok, false);
    if (!result.ok) assert.equal(result.code, 'INVALIDATED_BEFORE_SPAWN');
  }
  assert.equal(calls.length, 0);
});
