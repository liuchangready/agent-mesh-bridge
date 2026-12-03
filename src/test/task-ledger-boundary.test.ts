import { test } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { TaskStore } from '../bridge/task-store';
import { createThread, FastInMemoryLock } from './unified-execution-fixture';

test('file ledger preserves plan binding, revision, cleanup evidence and deletion against stale copies', async () => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-ledger-boundary-'));
  const options = { lockFactory: (file: string) => new FastInMemoryLock(file) };
  const first = new TaskStore(root, options);
  const second = new TaskStore(root, options);
  try {
    const thread = createThread('thread_ledger_plan');
    thread.execution!.version = 1;
    thread.execution!.run = { id: 'run-ledger-proof', role: 'developer', state: 'active', step: 'executing', owner: { pid: process.pid, birthId: 'test-owner' }, startedAt: new Date().toISOString() };
    thread.planRef = { planId: 'plan', nodeId: 'node', attemptNo: 2, intentId: 'intent' };
    first.upsertTask(thread);
    const stale = structuredClone(thread);
    delete stale.planRef;
    second.upsertTask(stale);
    assert.deepEqual(first.reloadTask(thread.threadId)?.planRef, thread.planRef);
    delete second.reloadTask(thread.threadId)!.planRef;
    second.saveToDisk();
    assert.deepEqual(first.reloadTask(thread.threadId)?.planRef, thread.planRef);
    // Force the legacy store's ordinary directory scan to miss the CAS write.
    second.reloadTask(thread.threadId);
    const staleRevision = thread.execution!.revision;
    const next = await first.transitionExecution(thread.threadId, staleRevision, t => { t.status = 'running'; });
    second.ensureUpToDate = () => [];
    second.saveToDisk();
    const afterSave = JSON.parse(fs.readFileSync(path.join(root, 'threads', `${thread.threadId}.json`), 'utf8'));
    assert.equal(afterSave.execution.revision, 2);
    assert.equal(afterSave.status, 'running');
    assert.deepEqual(afterSave.planRef, thread.planRef);
    await assert.rejects(second.transitionExecution(thread.threadId, staleRevision, t => { t.title = 'stale'; }), /revision mismatch/);
    const marked = await first.markTaskCleanup(thread.threadId, 'delete', { pid: process.pid, birthId: 'test-owner' });
    second.upsertTask(stale);
    const disk = JSON.parse(fs.readFileSync(path.join(root, 'threads', `${thread.threadId}.json`), 'utf8'));
    assert.equal(disk.execution.revision, next.execution!.revision + 1);
    assert.equal(disk.cleanup.token, marked.token);
    assert.equal(disk.cleanup.runId, 'run-ledger-proof');
    assert.deepEqual(disk.planRef, thread.planRef);
    first.appendTombstone({ threadId: thread.threadId, cleanupToken: marked.token, cleanupManifest: { execution: disk.execution, cleanup: disk.cleanup } });
    second.upsertTask(stale);
    await assert.rejects(second.transitionExecution(thread.threadId, disk.execution.revision, () => {}), /tombstone/);
    const evidence = JSON.parse(fs.readFileSync(path.join(root, 'deleted_tasks.log'), 'utf8').trim());
    assert.equal(evidence.cleanupManifest.cleanup.token, marked.token);
    assert.equal(evidence.cleanupManifest.execution.run.id, 'run-ledger-proof');
  } finally {
    first.dispose(); second.dispose();
    fs.rmSync(root, { recursive: true, force: true });
  }
});
