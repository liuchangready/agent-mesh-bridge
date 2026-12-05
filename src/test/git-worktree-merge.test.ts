import { test } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { resolveGitRepository, createTaskWorktree, commitTaskChanges, gitOutput, removeTaskWorktree, snapshotTaskWorktree } from '../bridge/git-worktree';
import * as gitWorktree from '../bridge/git-worktree';
import { MergeCoordinator, MeshFileLock, validationNodeDirs } from '../bridge/merge-coordinator';
import { meshRepositoryMergeLockPath, meshTargetMergeLockPath, resolveGitMergeLockIdentity } from '../bridge/mesh-file-lock';
import { enableTestMergeLockProtocol as enableMergeLockProtocol } from './merge-lock-fixture';
import { TaskStore } from '../bridge/task-store';
import { TaskControlService } from '../bridge/task-control';
import { AsyncDispatcher } from '../bridge/async-dispatcher';
import { AgentDetector } from '../bridge/agent-detector';
import { ActiveAgentResolver } from '../bridge/active-agent-resolver';
import { CallbackManager } from '../bridge/callback-manager';
import { ReworkController } from '../bridge/rework-controller';
import {
  git, assertSameExistingPath, initRepo, thread, waitForValidationStart,
  storeApprovedGitSnapshot, storeQueuedGitResolution,
} from './git-worktree-fixture';

test('Windows retries abnormal Git exits for identity reads only', { skip: process.platform !== 'win32' }, (t) => {
  const childProcess = require('node:child_process');
  const statuses = [0xc0000142, 0xc00000fd, 0, 0xc0000142, 1];
  const spawn = t.mock.method(childProcess, 'spawnSync', () => ({
    status: statuses.shift(), stdout: '', stderr: '',
  }));
  assert.equal(gitWorktree.spawnGitSync('git', process.cwd(), ['check-ref-format', 'refs/heads/main']).status, 0);
  assert.equal(spawn.mock.callCount(), 3);
  assert.equal(gitWorktree.spawnGitSync('git', process.cwd(), ['update-ref', 'refs/heads/main', 'HEAD']).status, 0xc0000142);
  assert.equal(gitWorktree.spawnGitSync('git', process.cwd(), ['rev-parse', '--verify', 'missing']).status, 1);
  assert.equal(spawn.mock.callCount(), 5);
});

test('checkout status preserves a detached HEAD when a staged rename source resembles a branch header', async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-checkout-status-'));
  const repository = path.join(root, 'repo');
  const storage = path.join(root, 'ledger');
  const store = new TaskStore(storage);
  t.after(() => { store.dispose(); fs.rmSync(root, { recursive: true, force: true }); });
  initRepo(repository);
  const source = `# branch.oid ${'a'.repeat(40)}`;
  git(repository, 'mv', 'shared.txt', source);
  git(repository, 'commit', '-m', 'rename source');
  git(repository, 'switch', '--detach', 'HEAD');
  const head = git(repository, 'rev-parse', 'HEAD');
  const coordinator = new MergeCoordinator(store, storage);
  const readCheckout = () => (coordinator as any).readCheckoutState(repository);
  git(repository, 'mv', source, 'renamed.txt');
  assert.deepEqual(await readCheckout(), { head, dirty: true, unstagedOrUntracked: false });
  fs.appendFileSync(path.join(repository, 'renamed.txt'), 'unstaged change\n');
  assert.deepEqual(await readCheckout(), { head, dirty: true, unstagedOrUntracked: true });
});

test('candidate snapshots preserve the worker index and exclude ignored and later changes', (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-snapshot-'));
  const repository = path.join(root, 'repo');
  initRepo(repository);
  const worktree = createTaskWorktree(resolveGitRepository(repository, path.join(root, 'ledger')), 'thread_snapshot', path.join(root, 'ledger'));
  t.after(() => {
    removeTaskWorktree(worktree);
    const writable = (dir: string): void => {
      for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
        const file = path.join(dir, entry.name);
        if (entry.isDirectory()) writable(file); else fs.chmodSync(file, 0o666);
      }
    };
    writable(root);
    fs.rmSync(root, { recursive: true, force: true, maxRetries: 10, retryDelay: 100 });
  });
  fs.writeFileSync(path.join(worktree.path, '.gitignore'), 'ignored.txt\n');
  fs.writeFileSync(path.join(worktree.path, 'shared.txt'), 'staged\n');
  git(worktree.path, 'add', 'shared.txt');
  fs.writeFileSync(path.join(worktree.path, 'shared.txt'), 'final\n');
  fs.writeFileSync(path.join(worktree.path, 'new.txt'), 'new\n');
  fs.writeFileSync(path.join(worktree.path, 'ignored.txt'), 'ignored\n');
  fs.unlinkSync(path.join(worktree.path, 'validate.js'));
  const status = git(worktree.path, 'status', '--porcelain');
  const head = git(worktree.path, 'rev-parse', 'HEAD');
  const candidate = snapshotTaskWorktree(worktree);
  assert.equal(git(worktree.path, 'rev-parse', 'HEAD'), head);
  assert.equal(git(worktree.path, 'status', '--porcelain'), status);
  fs.writeFileSync(path.join(worktree.path, 'shared.txt'), 'later\n');
  assert.equal(git(worktree.path, 'show', `${candidate.commit}:shared.txt`), 'final');
  assert.equal(git(worktree.path, 'show', `${candidate.commit}:new.txt`), 'new');
  assert.equal(git(worktree.path, 'ls-tree', '--name-only', candidate.commit, 'ignored.txt', 'validate.js'), '');
  assert.equal(git(worktree.path, 'rev-parse', `${candidate.commit}^{tree}`), candidate.tree);
});

test('merge integrates the frozen dirty candidate after later worker edits', { skip: process.platform === 'win32' }, async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-snapshot-approval-'));
  const repository = path.join(root, 'repo'); const storage = path.join(root, 'ledger');
  initRepo(repository);
  const target = resolveGitRepository(repository, storage);
  const worktree = createTaskWorktree(target, 'thread_approval_snapshot', storage);
  const store = new TaskStore(storage);
  const coordinator = new MergeCoordinator(store, storage);
  t.after(() => { store.dispose(); try { fs.rmSync(root, { recursive: true, force: true }); } catch {} });
  const item = thread('thread_approval_snapshot', worktree);
  item.status = 'reviewing';
  item.worktree!.approvedCommit = undefined;
  item.worktree!.integration = { phase: 'ready', updatedAt: new Date().toISOString() };
  store.upsertTask(item);
  fs.writeFileSync(path.join(worktree.path, 'shared.txt'), 'A approved\nmiddle\nbeta\n');
  const before = git(worktree.path, 'status', '--porcelain');
  const head = git(worktree.path, 'rev-parse', 'HEAD');
  storeApprovedGitSnapshot(store, item);
  assert.equal(git(worktree.path, 'status', '--porcelain'), before);
  assert.equal(git(worktree.path, 'rev-parse', 'HEAD'), head);
  fs.writeFileSync(path.join(worktree.path, 'shared.txt'), 'later change\n');
  const result = await coordinator.mergeApproved(item.threadId);
  assert.equal(result.status, 'merged', result.message);
  assert.equal(git(repository, 'show', `${target.targetRef}:shared.txt`), 'A approved\nmiddle\nbeta');
  assert.equal(fs.readFileSync(path.join(worktree.path, 'shared.txt'), 'utf8'), 'later change\n');
  const log = fs.readFileSync(store.getTask(item.threadId)!.mergeHistory!.find((entry) => entry.phase === 'attempt')!.logPath!, 'utf8');
  assert.match(log, /\$ git merge --no-commit --no-ff/);
  assert.match(log, /compile passed/); assert.match(log, /test passed/);
});

test('CAS competition retries against the advanced target without waking a reviewer', { skip: process.platform === 'win32' }, async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-cas-retry-'));
  const repository = path.join(root, 'repo'); const storage = path.join(root, 'ledger');
  initRepo(repository);
  const target = resolveGitRepository(repository, storage);
  const worktree = createTaskWorktree(target, 'thread_cas_retry', storage);
  const store = new TaskStore(storage);
  t.after(() => { store.dispose(); try { fs.rmSync(root, { recursive: true, force: true }); } catch {} });
  const item = thread('thread_cas_retry', worktree);
  fs.writeFileSync(path.join(worktree.path, 'shared.txt'), 'A approved\nmiddle\nbeta\n');
  const snapshot = snapshotTaskWorktree(worktree);
  item.worktree!.approvedCommit = snapshot.commit; item.worktree!.approvedSnapshot = snapshot;
  fs.writeFileSync(path.join(repository, 'local.txt'), 'local');
  store.upsertTask(item);
  let wakes = 0;
  const coordinator = new MergeCoordinator(store, storage, new MeshFileLock(path.join(storage, 'merge.lock')), () => { wakes++; });
  const original = (coordinator as any).loggedGit.bind(coordinator);
  let advanced = false;
  (coordinator as any).loggedGit = async (id: string, cwd: string, args: string[]) => {
    if (!advanced && args[0] === 'update-ref' && args[1] === target.targetRef) {
      advanced = true;
      fs.writeFileSync(path.join(repository, 'target.txt'), 'concurrent change\n');
      git(repository, 'add', 'target.txt'); git(repository, 'commit', '-m', 'concurrent update');
    }
    return original(id, cwd, args);
  };
  const result = await coordinator.mergeApproved(item.threadId);
  assert.equal(result.status, 'merged', result.message);
  assert.equal(git(repository, 'show', `${target.targetRef}:target.txt`), 'concurrent change');
  assert.equal(git(repository, 'show', `${target.targetRef}:shared.txt`), 'A approved\nmiddle\nbeta');
  assert.equal(fs.readFileSync(path.join(repository, 'local.txt'), 'utf8'), 'local');
  assert.ok(store.getTask(item.threadId)!.mergeHistory!.some((entry) => entry.errorCode === 'CAS_FAILED'));
  assert.equal(wakes, 0);
});

test('snapshot failure records a blocked merge and requests a reviewer wake', async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-snapshot-failure-'));
  const repository = path.join(root, 'repo'); const storage = path.join(root, 'ledger');
  initRepo(repository);
  const worktree = createTaskWorktree(resolveGitRepository(repository, storage), 'thread_snapshot_failure', storage);
  const store = new TaskStore(storage); const detector = new AgentDetector();
  const callback = new CallbackManager(detector, storage);
  let woken = false; callback.notifyReviewer = async () => { woken = true; return true; };
  const controller = new ReworkController(store, callback);
  t.after(() => { controller.dispose(); store.dispose(); try { fs.rmSync(root, { recursive: true, force: true }); } catch {} });
  const item = thread('thread_snapshot_failure', worktree);
  item.status = 'reviewing'; item.worktree!.approvedCommit = undefined;
  item.execution = { version: 2, revision: 1, operationId: 'snapshot-failure-review', phase: 'review', round: 1,
    generation: 1, attempt: 0, autoRetriesUsed: 0, budget: { limitMs: 120_000, spentActiveMs: 0, maxAutoRetries: 2 } };
  store.upsertTask(item);
  removeTaskWorktree(worktree);
  assert.equal((await controller.approveTask({ threadId: item.threadId })).status, 'REVIEWING');
  await new Promise((resolve) => setTimeout(resolve, 20));
  const saved = store.getTask(item.threadId)!;
  assert.equal(saved.status, 'reviewing');
  assert.equal(saved.worktree!.integration!.phase, 'blocked');
  assert.equal(saved.mergeHistory![0].phase, 'snapshot');
  assert.match(fs.readFileSync(saved.mergeHistory![0].logPath!, 'utf8'), /Could not create approved snapshot/);
  assert.equal(woken, true);
});

test('conflicting approved snapshot keeps the merge workspace and approval for review', { skip: process.platform === 'win32' }, async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-snapshot-conflict-'));
  const repository = path.join(root, 'repo'); const storage = path.join(root, 'ledger');
  initRepo(repository);
  const target = resolveGitRepository(repository, storage);
  const worktree = createTaskWorktree(target, 'thread_snapshot_conflict', storage);
  const store = new TaskStore(storage);
  const coordinator = new MergeCoordinator(store, storage);
  t.after(() => { store.dispose(); try { fs.rmSync(root, { recursive: true, force: true }); } catch {} });
  const item = thread('thread_snapshot_conflict', worktree);
  item.status = 'reviewing'; item.worktree!.approvedCommit = undefined;
  store.upsertTask(item);
  fs.writeFileSync(path.join(worktree.path, 'shared.txt'), 'worker\nmiddle\nbeta\n');
  storeApprovedGitSnapshot(store, item);
  const candidate = store.getTask(item.threadId)!.worktree!.approvedCommit;
  fs.writeFileSync(path.join(repository, 'shared.txt'), 'target\nmiddle\nbeta\n');
  git(repository, 'add', 'shared.txt'); git(repository, 'commit', '-m', 'advance target');
  const result = await coordinator.mergeApproved(item.threadId);
  const saved = store.getTask(item.threadId)!;
  assert.equal(result.status, 'conflict');
  assert.equal(saved.status, 'reviewing');
  assert.equal(saved.worktree!.approvedCommit, candidate);
  assert.deepEqual(saved.worktree!.integration!.conflictFiles, ['shared.txt']);
  assert.ok(fs.existsSync(saved.worktree!.mergeResolutionPath!));
  assert.match(fs.readFileSync(path.join(saved.worktree!.mergeResolutionPath!, 'shared.txt'), 'utf8'), /<<<<<<< /);
  const resolution = saved.worktree!.mergeResolutionPath!;
  fs.writeFileSync(path.join(resolution, 'shared.txt'), 'A resolved\nmiddle\nbeta\n');
  git(resolution, 'add', 'shared.txt');
  storeQueuedGitResolution(store, item.threadId);
  const merged = await coordinator.mergeApproved(item.threadId);
  assert.equal(merged.status, 'merged', merged.message);
  assert.equal(git(repository, 'show', `${target.targetRef}:shared.txt`), 'A resolved\nmiddle\nbeta');
  assert.equal(git(repository, 'rev-parse', `${merged.commit}^1`), saved.worktree!.integration!.targetOldCommit);
});

test('failed combined validation retains the approved snapshot and resolution workspace', { skip: process.platform === 'win32' }, async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-snapshot-validation-'));
  const repository = path.join(root, 'repo'); const storage = path.join(root, 'ledger');
  initRepo(repository);
  const target = resolveGitRepository(repository, storage);
  const worktree = createTaskWorktree(target, 'thread_snapshot_validation', storage);
  const store = new TaskStore(storage);
  const coordinator = new MergeCoordinator(store, storage);
  t.after(() => { delete process.env.MESH_VALIDATION_FAIL; store.dispose(); try { fs.rmSync(root, { recursive: true, force: true }); } catch {} });
  const item = thread('thread_snapshot_validation', worktree); item.status = 'reviewing'; item.worktree!.approvedCommit = undefined;
  store.upsertTask(item);
  fs.writeFileSync(path.join(worktree.path, 'shared.txt'), 'A approved\nmiddle\nbeta\n');
  fs.writeFileSync(path.join(worktree.path, 'validate.js'), `if(process.env.MESH_VALIDATION_FAIL==='1'){process.stdout.write('START-OUTPUT-'+ 'x'.repeat(25000)+'-END-OUTPUT');process.exitCode=6;}`);
  storeApprovedGitSnapshot(store, item);
  const candidate = store.getTask(item.threadId)!.worktree!.approvedCommit;
  process.env.MESH_VALIDATION_FAIL = '1';
  const failed = await coordinator.mergeApproved(item.threadId); delete process.env.MESH_VALIDATION_FAIL;
  const saved = store.getTask(item.threadId)!;
  assert.equal(failed.status, 'validation_failed', failed.message); assert.equal(saved.status, 'reviewing');
  assert.equal(saved.worktree!.approvedCommit, candidate);
  assert.ok(fs.existsSync(saved.worktree!.mergeResolutionPath!));
  const mergeLog = fs.readFileSync(saved.mergeHistory![0].logPath!, 'utf8');
  assert.match(mergeLog, /failed \(exit 6\)/);
  assert.match(mergeLog, /\$ git merge --no-commit --no-ff/);
  assert.ok(mergeLog.includes('START-OUTPUT-') && mergeLog.includes('-END-OUTPUT'));
  storeQueuedGitResolution(store, item.threadId);
  const merged = await coordinator.mergeApproved(item.threadId);
  assert.equal(merged.status, 'merged', merged.message);
});

test('a submitted resolution with ignored build output can be retried after the target advances', async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-resolution-build-output-'));
  const repository = path.join(root, 'repo'); const storage = path.join(root, 'ledger');
  initRepo(repository);
  const target = resolveGitRepository(repository, storage);
  const worktree = createTaskWorktree(target, 'thread_resolution_build_output', storage);
  const store = new TaskStore(storage);
  const coordinator = new MergeCoordinator(store, storage);
  t.after(() => { store.dispose(); fs.rmSync(root, { recursive: true, force: true, maxRetries: 5, retryDelay: 100 }); });
  const item = thread('thread_resolution_build_output', worktree);
  fs.writeFileSync(path.join(worktree.path, '.gitignore'), 'out/\n');
  fs.writeFileSync(path.join(worktree.path, 'shared.txt'), 'approved change\n');
  fs.writeFileSync(path.join(worktree.path, 'validate.js'), `
    const fs = require('node:fs');
    if (!fs.existsSync('out/generated.txt')) {
      fs.mkdirSync('out', { recursive: true });
      fs.writeFileSync('out/generated.txt', 'generated by validation');
      process.exit(6);
    }
    if (fs.readFileSync('out/generated.txt', 'utf8').trim() !== 'tracked by target' ||
        fs.readFileSync('shared.txt', 'utf8').trim() !== 'reviewer fix') process.exit(7);
  `);
  storeApprovedGitSnapshot(store, item);
  const failed = await coordinator.mergeApproved(item.threadId);
  assert.equal(failed.status, 'validation_failed', failed.message);
  const resolution = store.getTask(item.threadId)!.worktree!.mergeResolutionPath!;
  const generated = path.join(resolution, 'out', 'generated.txt');
  assert.equal(fs.readFileSync(generated, 'utf8'), 'generated by validation');
  fs.writeFileSync(path.join(resolution, 'shared.txt'), 'reviewer fix\n');
  git(resolution, 'add', 'shared.txt');
  storeQueuedGitResolution(store, item.threadId);

  fs.mkdirSync(path.join(repository, 'out'));
  fs.writeFileSync(path.join(repository, 'out', 'generated.txt'), 'tracked by target\n');
  git(repository, 'add', 'out/generated.txt');
  git(repository, 'commit', '-m', 'Track the former build-output path');
  const advanced = git(repository, 'rev-parse', target.targetRef);

  const merged = await coordinator.mergeApproved(item.threadId);
  assert.equal(merged.status, 'merged', merged.message);
  assert.equal(git(repository, 'rev-parse', `${merged.commit}^1`), advanced);
  assert.equal(git(repository, 'show', `${target.targetRef}:shared.txt`), 'reviewer fix');
  assert.equal(git(repository, 'show', `${target.targetRef}:out/generated.txt`), 'tracked by target');
  assert.equal(fs.readFileSync(generated, 'utf8'), 'generated by validation');
  assert.ok(store.getTask(item.threadId)!.worktree!.supersededMergeResolutionPaths!.includes(resolution));
});

test('the last repeated validation failure exhausts the merge review budget', { skip: process.platform === 'win32' }, async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-merge-budget-'));
  const repository = path.join(root, 'repo'); const storage = path.join(root, 'ledger'); initRepo(repository);
  const target = resolveGitRepository(repository, storage);
  const worktree = createTaskWorktree(target, 'thread_merge_budget', storage);
  const store = new TaskStore(storage);
  const coordinator = new MergeCoordinator(store, storage);
  t.after(() => { store.dispose(); try { fs.rmSync(root, { recursive: true, force: true }); } catch {} });
  const item = thread('thread_merge_budget', worktree); item.status = 'reviewing'; item.worktree!.approvedCommit = undefined;
  store.upsertTask(item); fs.writeFileSync(path.join(worktree.path, 'shared.txt'), 'A change\nmiddle\nbeta\n');
  storeApprovedGitSnapshot(store, item);
  (coordinator as any).validate = async () => ({ ok: false, error: 'test failed (exit 2): same failure' });
  assert.equal((await coordinator.mergeApproved(item.threadId)).status, 'validation_failed');
  const firstFailure = store.getTask(item.threadId)!;
  assert.equal(firstFailure.mergeControl!.consecutiveRetries, 0);
  assert.equal(firstFailure.status, 'reviewing');
  // merge-recovery.test.ts covers every counter transition; exercise only the real Git boundaries here.
  firstFailure.mergeControl!.consecutiveRetries = 5;
  firstFailure.mergeControl!.revision++;
  store.upsertTask(firstFailure);
  storeQueuedGitResolution(store, item.threadId);
  assert.equal((await coordinator.mergeApproved(item.threadId)).status, 'validation_failed');
  const exhausted = store.getTask(item.threadId)!;
  assert.equal(exhausted.mergeControl!.consecutiveRetries, 6);
  assert.equal(exhausted.status, 'failed');
  assert.equal(exhausted.failure?.stage, 'merge');
  assert.ok(exhausted.failure.reason);
  assert.ok((exhausted.failureRevision || 0) > 0);
});

test('deleting an unmerged snapshot unregisters its retained resolution worktree', { skip: process.platform === 'win32' }, async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-delete-resolution-'));
  const repository = path.join(root, 'repo'); const storage = path.join(root, 'ledger'); initRepo(repository);
  const target = resolveGitRepository(repository, storage);
  const worktree = createTaskWorktree(target, 'thread_delete_resolution', storage);
  const store = new TaskStore(storage);
  const coordinator = new MergeCoordinator(store, storage);
  t.after(() => { store.dispose(); try { fs.rmSync(root, { recursive: true, force: true }); } catch {} });
  const item = thread('thread_delete_resolution', worktree); item.status = 'reviewing'; item.worktree!.approvedCommit = undefined;
  store.upsertTask(item); fs.writeFileSync(path.join(worktree.path, 'shared.txt'), 'worker\nmiddle\nbeta\n');
  storeApprovedGitSnapshot(store, item);
  fs.writeFileSync(path.join(repository, 'shared.txt'), 'target\nmiddle\nbeta\n');
  git(repository, 'add', 'shared.txt'); git(repository, 'commit', '-m', 'advance target');
  assert.equal((await coordinator.mergeApproved(item.threadId)).status, 'conflict');
  const resolution = store.getTask(item.threadId)!.worktree!.mergeResolutionPath!;
  const control = new TaskControlService(store, undefined, undefined, storage, undefined, new MeshFileLock(path.join(root, 'merge.lock')));
  const deleted = await control.deleteTask(item.threadId, 'discard candidate', 'test', true);
  assert.equal(deleted.status, 'DELETED');
  assert.equal(fs.existsSync(resolution), false);
  assert.equal(git(repository, 'worktree', 'list', '--porcelain').replace(/\\/g, '/').includes(resolution.replace(/\\/g, '/')), false);
});

test('a target that advances during conflict resolution is merged with the staged fix', { skip: process.platform === 'win32' }, async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-resolution-target-'));
  const repository = path.join(root, 'repo'); const storage = path.join(root, 'ledger'); initRepo(repository);
  const target = resolveGitRepository(repository, storage);
  const worktree = createTaskWorktree(target, 'thread_resolution_advance', storage);
  const store = new TaskStore(storage);
  const coordinator = new MergeCoordinator(store, storage);
  t.after(() => { store.dispose(); try { fs.rmSync(root, { recursive: true, force: true }); } catch {} });
  const item = thread('thread_resolution_advance', worktree); item.status = 'reviewing'; item.worktree!.approvedCommit = undefined;
  store.upsertTask(item); fs.writeFileSync(path.join(worktree.path, 'shared.txt'), 'worker\nmiddle\nbeta\n');
  storeApprovedGitSnapshot(store, item);
  fs.writeFileSync(path.join(repository, 'shared.txt'), 'target\nmiddle\nbeta\n');
  git(repository, 'add', 'shared.txt'); git(repository, 'commit', '-m', 'advance target');
  assert.equal((await coordinator.mergeApproved(item.threadId)).status, 'conflict');
  const resolution = store.getTask(item.threadId)!.worktree!.mergeResolutionPath!;
  fs.writeFileSync(path.join(resolution, 'shared.txt'), 'A resolved\nmiddle\nbeta\n'); git(resolution, 'add', 'shared.txt');
  storeQueuedGitResolution(store, item.threadId);
  fs.writeFileSync(path.join(repository, 'next.txt'), 'next\n'); git(repository, 'add', 'next.txt'); git(repository, 'commit', '-m', 'advance again');
  const head = git(repository, 'rev-parse', target.targetRef);
  const merged = await coordinator.mergeApproved(item.threadId);
  assert.equal(merged.status, 'merged', merged.message);
  assert.equal(git(repository, 'rev-parse', `${merged.commit}^1`), head);
  assert.equal(git(repository, 'show', `${target.targetRef}:shared.txt`), 'A resolved\nmiddle\nbeta');
  assert.equal(git(repository, 'show', `${target.targetRef}:next.txt`), 'next');
  assert.equal(store.getTask(item.threadId)!.status, 'completed');
});

test('a second conflict after target advancement keeps the same resolution workspace for another review', { skip: process.platform === 'win32' }, async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-resolution-reconflict-'));
  const repository = path.join(root, 'repo'); const storage = path.join(root, 'ledger'); initRepo(repository);
  const target = resolveGitRepository(repository, storage);
  const worktree = createTaskWorktree(target, 'thread_resolution_reconflict', storage);
  const store = new TaskStore(storage);
  const coordinator = new MergeCoordinator(store, storage);
  t.after(() => { store.dispose(); try { fs.rmSync(root, { recursive: true, force: true }); } catch {} });
  const item = thread('thread_resolution_reconflict', worktree); item.status = 'reviewing'; item.worktree!.approvedCommit = undefined;
  store.upsertTask(item); fs.writeFileSync(path.join(worktree.path, 'shared.txt'), 'worker\nmiddle\nbeta\n');
  storeApprovedGitSnapshot(store, item);
  fs.writeFileSync(path.join(repository, 'shared.txt'), 'target\nmiddle\nbeta\n'); git(repository, 'add', 'shared.txt'); git(repository, 'commit', '-m', 'target');
  assert.equal((await coordinator.mergeApproved(item.threadId)).status, 'conflict');
  const resolution = store.getTask(item.threadId)!.worktree!.mergeResolutionPath!;
  fs.writeFileSync(path.join(resolution, 'shared.txt'), 'A first fix\nmiddle\nbeta\n'); git(resolution, 'add', 'shared.txt');
  storeQueuedGitResolution(store, item.threadId);
  fs.writeFileSync(path.join(repository, 'shared.txt'), 'target again\nmiddle\nbeta\n'); git(repository, 'add', 'shared.txt'); git(repository, 'commit', '-m', 'target again');
  assert.equal((await coordinator.mergeApproved(item.threadId)).status, 'conflict');
  assert.equal(store.getTask(item.threadId)!.worktree!.mergeResolutionPath, resolution);
  assert.match(fs.readFileSync(path.join(resolution, 'shared.txt'), 'utf8'), /<<<<<<< /);
  fs.writeFileSync(path.join(resolution, 'shared.txt'), 'A final fix\nmiddle\nbeta\n'); git(resolution, 'add', 'shared.txt');
  storeQueuedGitResolution(store, item.threadId);
  const merged = await coordinator.mergeApproved(item.threadId);
  assert.equal(merged.status, 'merged', merged.message);
  assert.equal(git(repository, 'show', `${target.targetRef}:shared.txt`), 'A final fix\nmiddle\nbeta');
});

test('two tasks edit the same file in independent worktrees and integrate serially from the lock-protected latest target', { skip: process.platform === 'win32' }, async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-git-merge-'));
  const repository = path.join(root, 'repo');
  const storage = path.join(root, 'ledger');
  const signals = path.join(root, 'signals');
  fs.mkdirSync(signals);
  initRepo(repository);
  const linked = path.join(root, 'linked-checkout');
  git(repository, 'worktree', 'add', '-b', 'mesh-lock-alias-checkout', linked, 'HEAD');
  const target = resolveGitRepository(repository, storage);
  const base = target.baseCommit;
  const a = createTaskWorktree(target, 'thread_merge_A', storage);
  const b = createTaskWorktree(target, 'thread_merge_B', storage);
  a.deliveryTarget!.repositoryPath = path.join(repository, '..', path.basename(repository));
  b.deliveryTarget!.repositoryPath = linked;
  assert.notStrictEqual(a.path, b.path);
  assert.notStrictEqual(a.taskBranch, b.taskBranch);
  assert.strictEqual(a.targetRef, b.targetRef);
  assert.strictEqual(a.baseCommit, base);
  assert.strictEqual(b.baseCommit, base);
  assert.strictEqual(fs.readFileSync(path.join(a.path, 'shared.txt'), 'utf8').replace(/\r\n/g, '\n'), 'alpha\nmiddle\nbeta\n');

  fs.writeFileSync(path.join(a.path, 'shared.txt'), 'A\nmiddle\nbeta\n', 'utf8');
  fs.writeFileSync(path.join(b.path, 'shared.txt'), 'alpha\nmiddle\nB\n', 'utf8');
  a.headCommit = commitTaskChanges(a, 'approved A');
  b.headCommit = commitTaskChanges(b, 'approved B');
  assert.notStrictEqual(a.headCommit, b.headCommit);

  const store = new TaskStore(storage);
  let mergeA: Promise<any> | undefined;
  t.after(() => {
    // Always release the test-owned validation child, including when dispatch
    // fails before reaching the normal release point below.
    try { fs.writeFileSync(path.join(signals, 'thread_merge_A.release'), 'cleanup'); } catch {}
    return Promise.race([
      mergeA?.catch(() => undefined) || Promise.resolve(),
      new Promise((resolve) => setTimeout(resolve, 5_000)),
    ]).finally(() => { store.dispose(); fs.rmSync(root, { recursive: true, force: true }); });
  });
  store.upsertTask(thread('thread_merge_A', a));
  store.upsertTask(thread('thread_merge_B', b));
  const coordinator = new MergeCoordinator(store, storage, new MeshFileLock(path.join(root, 'merge.lock')));
  const previousProtocol = process.env.MESH_MERGE_LOCK_PROTOCOL;
  enableMergeLockProtocol({ storageDir: storage, explicitEnable: true, expectedVersion: 'test',
    components: [{ component: 'extension-host', version: 'test' }, { component: 'standalone-mcp', version: 'test' }],
    shutdownPreflight: { ready: true, checkedAt: new Date().toISOString(), expectedVersion: 'test', components: [{ component: 'extension-host', version: 'test' }, { component: 'standalone-mcp', version: 'test' }], blockers: [] },
    runtimeActivation: { ready: true, checkedAt: new Date().toISOString(), inventoryPath: path.join(storage, 'v2-runtime-components.json'), components: [{ component: 'extension-host', version: 'test' }, { component: 'standalone-mcp', version: 'test' }], blockers: [] } });
  process.env.MESH_MERGE_LOCK_PROTOCOL = 'repo-ref-v1';
  const previousSignalDir = process.env.MESH_VALIDATION_SIGNAL_DIR;
  const previousHoldThread = process.env.MESH_VALIDATION_HOLD_THREAD;
  process.env.MESH_VALIDATION_SIGNAL_DIR = signals;
  process.env.MESH_VALIDATION_HOLD_THREAD = 'thread_merge_A';
  const mergePromiseA = coordinator.mergeApproved('thread_merge_A');
  mergeA = mergePromiseA;
  let mergeB: ReturnType<typeof coordinator.mergeApproved> | undefined;
  const releaseA = () => fs.writeFileSync(path.join(signals, 'thread_merge_A.release'), 'go');
  try {
  await waitForValidationStart(path.join(signals, 'thread_merge_A.entered'), mergePromiseA);

  // A is inside its real combined verification while holding the mesh mutex.
  // A third task must still be admitted and receive its own worktree.
  const detector = new AgentDetector();
  const dispatcher = new AsyncDispatcher(store, new ActiveAgentResolver(detector));
  const originalCreateTaskWorktree = gitWorktree.createTaskWorktree;
  let announceWorktreeStart!: () => void;
  const worktreeStart = new Promise<void>((resolve) => { announceWorktreeStart = resolve; });
  (gitWorktree as any).createTaskWorktree = (...args: Parameters<typeof createTaskWorktree>) => {
    announceWorktreeStart();
    return originalCreateTaskWorktree(...args);
  };
  let dispatchResult;
  try {
    const dispatch = dispatcher.dispatchTask({ targetAgent: 'claude_code', title: 'dispatch during validation', prompt: 'independent task', workspaceRoot: repository });
    await worktreeStart;
    dispatchResult = await dispatch;
  } finally {
    (gitWorktree as any).createTaskWorktree = originalCreateTaskWorktree;
  }
  const admitted = store.getTask(dispatchResult.threadId)!;
  assert.notEqual(path.resolve(admitted.worktree!.path), path.resolve(a.path));
  assert.notEqual(path.resolve(admitted.worktree!.path), path.resolve(b.path));

  mergeB = coordinator.mergeApproved('thread_merge_B');
  await new Promise((resolve) => setTimeout(resolve, 250));
  assert.equal(store.getTask('thread_merge_A')?.status, 'merging');
  assert.equal(store.getTask('thread_merge_B')?.status, 'queued');
  assert.equal(store.getTask('thread_merge_B')?.queuePhase, 'merge');
  assert.strictEqual(fs.existsSync(path.join(signals, 'thread_merge_B.entered')), false, 'B must not reach combined validation while A owns the global lock');
  assert.strictEqual(fs.existsSync(path.join(storage, 'merge-transactions', 'thread_merge_B.json')), false, 'B must not read/persist the target before acquiring the lock');
  releaseA();
  const resultA = await mergeA;
  assert.strictEqual(resultA.status, 'merged');
  const commitA = resultA.commit!;

  await waitForValidationStart(path.join(signals, 'thread_merge_B.entered'), mergeB);
  assert.equal(store.getTask('thread_merge_B')?.status, 'merging');
  process.env.MESH_VALIDATION_HOLD_THREAD = '';
  const resultB = await mergeB;
  assert.strictEqual(resultB.status, 'merged', resultB.message);
  assert.strictEqual(store.getTask('thread_merge_B')!.worktree!.integration!.targetOldCommit, commitA);
  const finalRef = gitOutput(repository, ['rev-parse', target.targetRef]);
  assert.strictEqual(finalRef, resultB.commit);
  const combined = git(repository, 'show', `${target.targetRef}:shared.txt`);
  assert.strictEqual(combined, 'A\nmiddle\nB');
  assert.strictEqual(git(repository, 'rev-parse', 'feature/caller'), resultB.commit, 'the pinned real delivery branch advances');
  assert.strictEqual(fs.readFileSync(path.join(repository, 'shared.txt'), 'utf8').replace(/\r\n/g, '\n'), 'A\nmiddle\nB\n');
  assert.equal(git(repository, 'status', '--porcelain'), '', 'the checked-out target directory is synchronized and clean');
  assertSameExistingPath(
    store.getTask('thread_merge_B')!.worktree!.integration!.targetPath!,
    repository,
  );
  assert.equal(store.getTask('thread_merge_B')!.finalSummary?.gitDelivery?.targetBranch, 'feature/caller');
  assert.equal(store.getTask('thread_merge_B')!.finalSummary?.gitDelivery?.validationStatus, 'cleaned');
  const validationCommit = store.getTask('thread_merge_B')!.worktree!.validation!.commit!;
  assert.equal(validationCommit, resultB.commit);
  assert.equal(git(repository, 'show', `${validationCommit}:shared.txt`), 'A\nmiddle\nB');
  assert.equal(fs.existsSync(store.getTask('thread_merge_B')!.worktree!.validation!.path), false);
  } finally {
    releaseA();
    process.env.MESH_VALIDATION_HOLD_THREAD = '';
    const mergesSettled = Promise.allSettled([mergeA, ...(mergeB ? [mergeB] : [])]);
    let cleanupTimer: NodeJS.Timeout | undefined;
    try {
      await Promise.race([mergesSettled, new Promise<void>((resolve) => { cleanupTimer = setTimeout(resolve, 60_000); })]);
    } finally { if (cleanupTimer) clearTimeout(cleanupTimer); }
    if (previousSignalDir === undefined) delete process.env.MESH_VALIDATION_SIGNAL_DIR;
    else process.env.MESH_VALIDATION_SIGNAL_DIR = previousSignalDir;
    if (previousHoldThread === undefined) delete process.env.MESH_VALIDATION_HOLD_THREAD;
    else process.env.MESH_VALIDATION_HOLD_THREAD = previousHoldThread;
    if (previousProtocol === undefined) delete process.env.MESH_MERGE_LOCK_PROTOCOL;
    else process.env.MESH_MERGE_LOCK_PROTOCOL = previousProtocol;
  }
});

test('target advancement before preflight restarts merge and validation', { skip: process.platform === 'win32' }, async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-preflight-advance-'));
  const repository = path.join(root, 'repo'); const storage = path.join(root, 'ledger'); initRepo(repository);
  const target = resolveGitRepository(repository, storage); const worktree = createTaskWorktree(target, 'thread_preflight_advance', storage);
  fs.writeFileSync(path.join(worktree.path, 'shared.txt'), 'A task\nmiddle\nbeta\n');
  worktree.headCommit = commitTaskChanges(worktree, 'task');
  const store = new TaskStore(storage); store.upsertTask(thread('thread_preflight_advance', worktree));
  t.after(() => { store.dispose(); try { fs.rmSync(root, { recursive: true, force: true }); } catch {} });
  let wakes = 0; const coordinator = new MergeCoordinator(store, storage, new MeshFileLock(path.join(root, 'merge.lock')), () => { wakes++; });
  const sync = (coordinator as any).syncCheckedOutTarget.bind(coordinator); let advanced = false;
  (coordinator as any).syncCheckedOutTarget = async (...args: any[]) => {
    if (args[3] && !advanced) { advanced = true; fs.writeFileSync(path.join(repository, 'advance.txt'), 'advance'); git(repository, 'add', 'advance.txt'); git(repository, 'commit', '-m', 'advance'); }
    return sync(...args);
  };
  const result = await coordinator.mergeApproved('thread_preflight_advance');
  assert.equal(result.status, 'merged', result.message);
  assert.equal(git(repository, 'show', `${result.commit}:advance.txt`), 'advance');
  assert.equal(wakes, 0);
  assert.ok(store.getTask('thread_preflight_advance')!.mergeHistory!.filter((e) => e.phase === 'validation' && e.result === 'passed').length >= 2);
});

test('delivery remains pinned after the user checks out a different branch', { skip: process.platform === 'win32' }, async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-pinned-target-'));
  const repository = path.join(root, 'repo'); const storage = path.join(root, 'ledger'); initRepo(repository);
  git(repository, 'branch', 'other');
  const target = resolveGitRepository(repository, storage, 'feature/caller'); const base = target.baseCommit;
  const worktree = createTaskWorktree(target, 'thread_pinned_target', storage);
  fs.writeFileSync(path.join(worktree.path, 'shared.txt'), 'A\nmiddle\nbeta\n', 'utf8');
  worktree.headCommit = commitTaskChanges(worktree, 'approved pinned change');
  const store = new TaskStore(storage); store.upsertTask(thread('thread_pinned_target', worktree));
  t.after(() => { store.dispose(); removeTaskWorktree(worktree); fs.rmSync(root, { recursive: true, force: true, maxRetries: 10, retryDelay: 100 }); });
  git(repository, 'checkout', 'other');
  const result = await new MergeCoordinator(store, storage, new MeshFileLock(path.join(root, 'merge.lock'))).mergeApproved('thread_pinned_target');
  assert.equal(result.status, 'merged');
  assert.equal(git(repository, 'rev-parse', 'feature/caller'), result.commit);
  assert.equal(git(repository, 'rev-parse', 'other'), base);
  assert.equal(store.getTask('thread_pinned_target')!.worktree!.integration!.targetPath, undefined);
  assert.equal(store.getTask('thread_pinned_target')!.worktree!.deliveryTarget!.checkoutPath, undefined);
});

test('Windows merge admission rejects a case alias and preserves a dirty checked-out target and ledger', { skip: process.platform !== 'win32' }, async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-windows-ref-case-merge-'));
  const repository = path.join(root, 'repo'); const storage = path.join(root, 'ledger'); initRepo(repository);
  const target = resolveGitRepository(repository, storage, 'feature/caller');
  const initialRef = git(repository, 'rev-parse', target.targetRef);
  const worktree = createTaskWorktree(target, 'thread_windows_ref_case_merge', storage);
  fs.writeFileSync(path.join(worktree.path, 'shared.txt'), 'approved candidate\nmiddle\nbeta\n', 'utf8');
  worktree.headCommit = commitTaskChanges(worktree, 'approved candidate for case alias test');
  const store = new TaskStore(storage);
  store.upsertTask(thread('thread_windows_ref_case_merge', worktree));
  t.after(() => { store.dispose(); removeTaskWorktree(worktree); fs.rmSync(root, { recursive: true, force: true, maxRetries: 20, retryDelay: 50 }); });

  const before = store.getTask('thread_windows_ref_case_merge')!;
  const alias = structuredClone(before);
  alias.worktree!.targetRef = 'refs/heads/FEATURE/CALLER';
  alias.worktree!.deliveryTarget = { ...alias.worktree!.deliveryTarget!, branch: 'FEATURE/CALLER',
    ref: 'refs/heads/FEATURE/CALLER', checkoutPath: undefined };
  store.upsertTask(alias);
  const pinnedBeforeAttempt = structuredClone(store.getTask('thread_windows_ref_case_merge')!.worktree!.deliveryTarget);
  const userFile = path.join(repository, 'tracked.txt');
  fs.writeFileSync(userFile, 'user data in the real target checkout\n');
  const coordinator = new MergeCoordinator(store, storage);

  await assert.rejects(coordinator.mergeApproved('thread_windows_ref_case_merge'), /case alias|exact stored spelling/i);
  const after = store.getTask('thread_windows_ref_case_merge')!;
  assert.equal(after.status, 'queued', 'rejected alias leaves the original merge admission state unchanged');
  assert.deepEqual(after.worktree!.deliveryTarget, pinnedBeforeAttempt, 'the rejected fixed target fields remain intact for review');
  assert.equal(fs.readFileSync(userFile, 'utf8'), 'user data in the real target checkout\n', 'dirty checkout data is untouched');
  assert.equal(git(repository, 'for-each-ref', '--format=%(refname)', 'refs/heads').split(/\r?\n/).includes('refs/heads/feature/caller'), true);
  assert.equal(git(repository, 'rev-parse', 'refs/heads/feature/caller'), initialRef, 'the physical lowercase target ref was not changed');
  assert.equal(fs.existsSync(worktree.path), true, 'the approved task worktree remains available');
});

test('Windows merge admission rejects packed and loose case-equivalent refs before validation or CAS', { skip: process.platform !== 'win32' }, async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-windows-packed-loose-ref-merge-'));
  const repository = path.join(root, 'repo'); const storage = path.join(root, 'ledger'); initRepo(repository);
  const target = resolveGitRepository(repository, storage, 'feature/caller');
  const targetSha = git(repository, 'rev-parse', target.targetRef);
  const worktree = createTaskWorktree(target, 'thread_windows_packed_loose_ref_merge', storage);
  fs.writeFileSync(path.join(worktree.path, 'shared.txt'), 'approved candidate\nmiddle\nbeta\n', 'utf8');
  worktree.headCommit = commitTaskChanges(worktree, 'approved candidate before ref collision');
  const store = new TaskStore(storage);
  store.upsertTask(thread('thread_windows_packed_loose_ref_merge', worktree));
  t.after(() => { store.dispose(); removeTaskWorktree(worktree); fs.rmSync(root, { recursive: true, force: true, maxRetries: 20, retryDelay: 50 }); });

  git(repository, 'pack-refs', '--all');
  git(repository, 'branch', 'FEATURE/CALLER', 'feature/caller');
  const refs = git(repository, 'for-each-ref', '--format=%(refname)', 'refs/heads').split(/\r?\n/);
  assert.ok(refs.includes('refs/heads/feature/caller'));
  assert.ok(refs.includes('refs/heads/FEATURE/CALLER'));
  const uppercaseSha = git(repository, 'rev-parse', 'refs/heads/FEATURE/CALLER');
  const userFile = path.join(repository, 'tracked.txt');
  fs.writeFileSync(userFile, 'dirty checked-out user data must survive\n');
  const before = store.getTask('thread_windows_packed_loose_ref_merge')!;
  const beforeHistoryLength = before.mergeHistory?.length || 0;

  await assert.rejects(new MergeCoordinator(store, storage).mergeApproved('thread_windows_packed_loose_ref_merge'), /ambiguous.*packed\/loose|shared write path/i);
  const after = store.getTask('thread_windows_packed_loose_ref_merge')!;
  assert.equal(after.status, 'queued');
  assert.equal(after.mergeHistory?.length || 0, beforeHistoryLength, 'conflicting refs are rejected before validation starts');
  assert.equal(after.worktree!.deliveryTarget!.ref, 'refs/heads/feature/caller', 'the existing fixed target remains unchanged');
  assert.equal(fs.readFileSync(userFile, 'utf8'), 'dirty checked-out user data must survive\n');
  assert.equal(git(repository, 'rev-parse', 'refs/heads/feature/caller'), targetSha, 'packed lower ref SHA is unchanged');
  assert.equal(git(repository, 'rev-parse', 'refs/heads/FEATURE/CALLER'), uppercaseSha, 'loose upper ref SHA is unchanged');
  assert.equal(fs.existsSync(worktree.path), true, 'existing task worktree remains available for a safe retry');
});

test('historical records without deliveryTarget refuse Git execution', async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-legacy-target-'));
  const repository = path.join(root, 'repo'); const storage = path.join(root, 'ledger'); initRepo(repository);
  const base = git(repository, 'rev-parse', 'HEAD'); const legacyRef = 'refs/heads/mesh/integration/legacy';
  git(repository, 'update-ref', legacyRef, base);
  const worktree = createTaskWorktree(resolveGitRepository(repository, storage), 'thread_legacy_target', storage);
  worktree.targetRef = legacyRef; worktree.deliveryTarget = undefined;
  fs.writeFileSync(path.join(worktree.path, 'shared.txt'), 'A legacy result\nmiddle\nbeta\n', 'utf8');
  worktree.headCommit = commitTaskChanges(worktree, 'approved legacy change');
  const store = new TaskStore(storage); store.upsertTask(thread('thread_legacy_target', worktree));
  t.after(() => { store.dispose(); removeTaskWorktree(worktree); fs.rmSync(root, { recursive: true, force: true, maxRetries: 10, retryDelay: 100 }); });
  await assert.rejects(new MergeCoordinator(store, storage, new MeshFileLock(path.join(root, 'merge.lock'))).mergeApproved('thread_legacy_target'), /MISSING_DELIVERY_TARGET/);
  assert.equal(git(repository, 'rev-parse', legacyRef), base);
  assert.equal(git(repository, 'rev-parse', 'feature/caller'), base);
});

test('dirty approved work and failed combined validation never update the target ref', { skip: process.platform === 'win32' }, async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-merge-failure-'));
  const repository = path.join(root, 'repo');
  const storage = path.join(root, 'ledger');
  const signals = path.join(root, 'signals');
  fs.mkdirSync(signals);
  initRepo(repository);
  const target = resolveGitRepository(repository, storage);
  const store = new TaskStore(storage);
  t.after(() => {
    for (const id of ['thread_validation_fail', 'thread_dirty_approval']) {
      const saved = store.getTask(id)?.worktree;
      for (const candidate of [saved?.mergeResolutionPath, saved?.path]) {
        if (candidate && path.resolve(candidate).startsWith(path.resolve(root) + path.sep) && fs.existsSync(candidate)) {
          try { git(repository, 'worktree', 'remove', '--force', candidate); } catch {}
        }
      }
    }
    store.dispose(); fs.rmSync(root, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
  });
  const coordinator = new MergeCoordinator(store, storage, new MeshFileLock(path.join(root, 'merge.lock')));

  const failedWorktree = createTaskWorktree(target, 'thread_validation_fail', storage);
  fs.writeFileSync(path.join(failedWorktree.path, 'shared.txt'), 'failed validation\nmiddle\nbeta\n', 'utf8');
  failedWorktree.headCommit = commitTaskChanges(failedWorktree, 'approved');
  store.upsertTask(thread('thread_validation_fail', failedWorktree));
  process.env.MESH_VALIDATION_SIGNAL_DIR = signals;
  process.env.MESH_VALIDATION_FAIL = '1';
  const failed = await coordinator.mergeApproved('thread_validation_fail');
  delete process.env.MESH_VALIDATION_FAIL;
  assert.strictEqual(failed.status, 'validation_failed');
  assert.strictEqual(gitOutput(repository, ['rev-parse', target.targetRef]), target.baseCommit);
  const failedValidation = store.getTask('thread_validation_fail')!.worktree!.validation!;
  assert.equal(failedValidation.result, 'failed');
  assert.equal(failedValidation.commit, undefined, 'a failed validation must not claim the old HEAD as verified');
  assert.equal(failedValidation.status === 'cleaned', !fs.existsSync(failedValidation.path));

  const dirtyWorktree = createTaskWorktree(target, 'thread_dirty_approval', storage);
  fs.writeFileSync(path.join(dirtyWorktree.path, 'shared.txt'), 'approved\nmiddle\nbeta\n', 'utf8');
  dirtyWorktree.headCommit = commitTaskChanges(dirtyWorktree, 'approved clean candidate');
  store.upsertTask(thread('thread_dirty_approval', dirtyWorktree));
  fs.writeFileSync(path.join(dirtyWorktree.path, 'shared.txt'), 'changed after approval\n', 'utf8');
  const dirty = await coordinator.mergeApproved('thread_dirty_approval');
  assert.strictEqual(dirty.status, 'stale');
  assert.strictEqual(gitOutput(repository, ['rev-parse', target.targetRef]), target.baseCommit);
});

test('delete protects running dirty output, force waits and cleans, and clean merged output deletes without force', async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-delete-worktree-'));
  const repository = path.join(root, 'repo'); const storage = path.join(root, 'ledger');
  initRepo(repository);
  const target = resolveGitRepository(repository, storage);
  const store = new TaskStore(storage);
  t.after(() => { store.dispose(); fs.rmSync(root, { recursive: true, force: true }); });
  const control = new TaskControlService(store, undefined, undefined, storage, undefined, new MeshFileLock(path.join(root, 'merge.lock')));
  const running = createTaskWorktree(target, 'thread_delete_running_dirty', storage);
  fs.writeFileSync(path.join(running.path, 'shared.txt'), 'dirty running output\n');
  store.upsertTask({ ...thread('thread_delete_running_dirty', running), status: 'running' });
  const retained = await control.deleteTask('thread_delete_running_dirty', 'delete', 'test', false);
  assert.equal(retained.status, 'DELETED');
  assert.match(retained.message, /retained/i);
  assert.equal(store.getTask('thread_delete_running_dirty'), undefined);
  assert.equal(fs.readFileSync(path.join(running.path, 'shared.txt'), 'utf8'), 'dirty running output\n');
  const forced = await control.deleteTask('thread_delete_running_dirty', 'force discard', 'test', true);
  assert.equal(forced.status, 'DELETED');
  assert.equal(fs.existsSync(running.path), false, forced.message);

  const merged = createTaskWorktree(target, 'thread_delete_merged_clean', storage);
  fs.writeFileSync(path.join(merged.path, 'shared.txt'), 'integrated output\n');
  merged.headCommit = commitTaskChanges(merged, 'integrated source');
  merged.approvedCommit = merged.headCommit;
  gitOutput(repository, ['update-ref', target.targetRef, merged.headCommit, target.baseCommit]);
  merged.integration = { phase: 'merged', mergedCommit: merged.headCommit, updatedAt: new Date().toISOString() };
  store.upsertTask({ ...thread('thread_delete_merged_clean', merged), status: 'completed', worktree: { ...merged, integration: { phase: 'merged', mergedCommit: merged.headCommit, updatedAt: new Date().toISOString() }, mergePending: false } });
  const dirtyAfterMerge = path.join(merged.path, 'shared.txt');
  fs.writeFileSync(dirtyAfterMerge, 'new unmerged change\n');
  const dirty = await control.deleteTask('thread_delete_merged_clean', 'delete', 'test', false);
  assert.equal(dirty.status, 'DELETED');
  assert.match(dirty.message, /retained/i);
  assert.equal(fs.readFileSync(dirtyAfterMerge, 'utf8'), 'new unmerged change\n');
  gitOutput(merged.path, ['checkout', '--', 'shared.txt']);
  const result = await control.deleteTask('thread_delete_merged_clean', 'delete merged', 'test', false);
  assert.equal(result.status, 'DELETED');
});

test('combined validation resolves node even when the bridge environment has no node on PATH', { skip: process.platform === 'win32' }, async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-node-path-'));
  const repository = path.join(root, 'repo');
  const storage = path.join(root, 'ledger');
  initRepo(repository);
  const repo = resolveGitRepository(repository, storage);
  const worktree = createTaskWorktree(repo, 'thread_node_path', storage);

  fs.writeFileSync(
    path.join(worktree.path, 'package.json'),
    JSON.stringify({ scripts: { compile: 'node validate.js', test: 'node validate.js' } }),
    'utf8',
  );
  fs.writeFileSync(path.join(worktree.path, 'readme.txt'), 'changed\n', 'utf8');
  worktree.headCommit = commitTaskChanges(worktree, 'approved change');

  const store = new TaskStore(storage);
  const pathKey = Object.keys(process.env).find((key) => key.toLowerCase() === 'path') || 'PATH';
  const previousPath = process.env[pathKey];
  const previousNode = process.env.DSH_BRIDGE_NODE;
  t.after(() => {
    if (previousPath === undefined) delete process.env[pathKey];
    else process.env[pathKey] = previousPath;
    if (previousNode === undefined) delete process.env.DSH_BRIDGE_NODE;
    else process.env.DSH_BRIDGE_NODE = previousNode;
    store.dispose();
    fs.rmSync(root, { recursive: true, force: true, maxRetries: 10, retryDelay: 100 });
  });

  // Pin the runtime, then drop every node directory from PATH: a bare `node`
  // lookup in the validation child can only succeed if the merge gate exposes
  // the resolved runtime itself.
  process.env.DSH_BRIDGE_NODE = process.execPath;
  const nodeDir = path.dirname(process.execPath);
  process.env[pathKey] = (previousPath || '')
    .split(path.delimiter)
    .filter((entry) => !!entry && path.resolve(entry) !== path.resolve(nodeDir))
    .join(path.delimiter);
  assert.deepEqual(validationNodeDirs(), [nodeDir]);

  store.upsertTask(thread('thread_node_path', worktree));
  const coordinator = new MergeCoordinator(store, storage, new MeshFileLock(path.join(root, 'merge.lock')));
  const result = await coordinator.mergeApproved('thread_node_path');

  assert.equal(result.status, 'merged', result.message);
  assert.equal(gitOutput(repository, ['show', `${worktree.targetRef!}:readme.txt`]).replace(/\r\n/g, '\n'), 'changed');
});

test('different refs in one repo validate concurrently and wait for the shared landing lock', async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-ref-parallel-'));
  const repository = path.join(root, 'repo'); const storage = path.join(root, 'ledger'); const signals = path.join(root, 'signals');
  fs.mkdirSync(signals); initRepo(repository); git(repository, 'branch', 'releaseA'); git(repository, 'branch', 'releaseB');
  const baseTarget = resolveGitRepository(repository, storage);
  const a = createTaskWorktree(baseTarget, 'thread_merge_A', storage);
  const b = createTaskWorktree(baseTarget, 'thread_merge_B', storage);
  a.deliveryTarget = { branch: 'releaseA', ref: 'refs/heads/releaseA', repositoryPath: repository };
  b.deliveryTarget = { branch: 'releaseB', ref: 'refs/heads/releaseB', repositoryPath: repository };
  a.targetRef = a.deliveryTarget.ref; b.targetRef = b.deliveryTarget.ref;
  fs.writeFileSync(path.join(a.path, 'shared.txt'), 'A on releaseA\nmiddle\nbeta\n');
  fs.writeFileSync(path.join(b.path, 'shared.txt'), 'B on releaseB\nmiddle\nbeta\n');
  a.headCommit = commitTaskChanges(a, 'release A'); b.headCommit = commitTaskChanges(b, 'release B');
  const store = new TaskStore(storage); const itemA = thread('thread_merge_A', a); const itemB = thread('thread_merge_B', b);
  storeApprovedGitSnapshot(store, itemA); storeApprovedGitSnapshot(store, itemB);
  const coordinator = new MergeCoordinator(store, storage, new MeshFileLock(path.join(root, 'legacy-merge.lock')));
  const previousProtocol = process.env.MESH_MERGE_LOCK_PROTOCOL;
  enableMergeLockProtocol({ storageDir: storage, explicitEnable: true, expectedVersion: 'test',
    components: [{ component: 'extension-host', version: 'test' }, { component: 'standalone-mcp', version: 'test' }],
    shutdownPreflight: { ready: true, checkedAt: new Date().toISOString(), expectedVersion: 'test', components: [{ component: 'extension-host', version: 'test' }, { component: 'standalone-mcp', version: 'test' }], blockers: [] },
    runtimeActivation: { ready: true, checkedAt: new Date().toISOString(), inventoryPath: path.join(storage, 'v2-runtime-components.json'), components: [{ component: 'extension-host', version: 'test' }, { component: 'standalone-mcp', version: 'test' }], blockers: [] } });
  process.env.MESH_MERGE_LOCK_PROTOCOL = 'repo-ref-v1';
  const previousSignalDir = process.env.MESH_VALIDATION_SIGNAL_DIR; process.env.MESH_VALIDATION_SIGNAL_DIR = signals;
  const repositoryIdentity = resolveGitMergeLockIdentity(repository, baseTarget.commonDir, storage);
  const landingLock = new MeshFileLock(meshRepositoryMergeLockPath(storage, repositoryIdentity.commonDir));
  const landingRelease = await landingLock.acquire(); assert.ok(landingRelease);
  let mergeA: Promise<any> | undefined; let mergeB: Promise<any> | undefined;
  t.after(async () => {
    try { await landingLock.releaseAndConfirm(landingRelease); } catch {}
    await Promise.allSettled([mergeA, mergeB].filter(Boolean) as Promise<any>[]);
    store.dispose();
    if (previousProtocol === undefined) delete process.env.MESH_MERGE_LOCK_PROTOCOL; else process.env.MESH_MERGE_LOCK_PROTOCOL = previousProtocol;
    if (previousSignalDir === undefined) delete process.env.MESH_VALIDATION_SIGNAL_DIR; else process.env.MESH_VALIDATION_SIGNAL_DIR = previousSignalDir;
    fs.rmSync(root, { recursive: true, force: true, maxRetries: 10, retryDelay: 100 });
  });
  mergeA = coordinator.mergeApproved('thread_merge_A'); mergeB = coordinator.mergeApproved('thread_merge_B');
  await waitForValidationStart(path.join(signals, 'thread_merge_A.entered'), mergeA);
  try { await waitForValidationStart(path.join(signals, 'thread_merge_B.entered'), mergeB, 15_000); }
  catch (error) {
    const item = store.getTask('thread_merge_B');
    throw new Error(`${String(error)}; status=${item?.status}; history=${JSON.stringify(item?.mergeHistory)}; ` +
      `locks=${JSON.stringify(fs.existsSync(path.join(storage, 'merge-locks')) ? fs.readdirSync(path.join(storage, 'merge-locks'), { recursive: true }) : [])}`);
  }
  assert.equal(store.getTask('thread_merge_A')?.status, 'merging');
  assert.equal(store.getTask('thread_merge_B')?.status, 'merging');
  assert.equal(git(repository, 'rev-parse', 'refs/heads/releaseA'), baseTarget.baseCommit);
  assert.equal(git(repository, 'rev-parse', 'refs/heads/releaseB'), baseTarget.baseCommit);
  const oldHostScript = `const {TaskStore}=require(process.argv[1]),{MergeCoordinator}=require(process.argv[2]);const s=new TaskStore(process.argv[3]);new MergeCoordinator(s,process.argv[3]).mergeApproved(process.argv[4]).then(()=>{console.error('unexpected merge');process.exitCode=2},e=>{console.log(e.message);s.dispose()})`;
  const oldHostEnv = { ...process.env }; delete oldHostEnv.MESH_MERGE_LOCK_PROTOCOL;
  const oldHostAttempt = require('child_process').spawnSync(process.execPath, ['-e', oldHostScript,
    path.resolve(__dirname, '../bridge/task-store.js'), path.resolve(__dirname, '../bridge/merge-coordinator.js'), storage, itemA.threadId],
  { encoding: 'utf8', windowsHide: true, timeout: 30_000, env: oldHostEnv });
  assert.equal(oldHostAttempt.status, 0, oldHostAttempt.stderr || oldHostAttempt.error?.message);
  assert.match(oldHostAttempt.stdout, /gate exists but is invalid|did not explicitly opt in/);
  assert.equal(git(repository, 'rev-parse', 'refs/heads/releaseA'), baseTarget.baseCommit,
    'a host with old protocol settings cannot mutate a repository while split-protocol validation is active');
  await landingLock.releaseAndConfirm(landingRelease);
  const [resultA, resultB] = await Promise.all([mergeA, mergeB]);
  assert.equal(resultA.status, 'merged', resultA.message); assert.equal(resultB.status, 'merged', resultB.message);
  assert.match(git(repository, 'show', 'refs/heads/releaseA:shared.txt'), /A on releaseA/);
  assert.match(git(repository, 'show', 'refs/heads/releaseB:shared.txt'), /B on releaseB/);
});

test('direct v1 entry waits for a cross-process legacy helper holding merge.lock', async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-old-lock-fence-'));
  const repository = path.join(root, 'repo'); const storage = path.join(root, 'ledger'); initRepo(repository);
  const target = resolveGitRepository(repository, storage); const worktree = createTaskWorktree(target, 'thread_old_lock_fence', storage);
  fs.writeFileSync(path.join(worktree.path, 'shared.txt'), 'A fenced delivery\n');
  const store = new TaskStore(storage); const approved = thread('thread_old_lock_fence', worktree);
  storeApprovedGitSnapshot(store, approved);
  const previousProtocol = process.env.MESH_MERGE_LOCK_PROTOCOL; delete process.env.MESH_MERGE_LOCK_PROTOCOL;
  const releaseFile = path.join(root, 'release-old-helper'); const heldFile = path.join(root, 'old-helper-held');
  const modulePath = path.resolve(__dirname, '../bridge/mesh-file-lock.js');
  const code = `const fs=require('fs'),{MeshFileLock}=require(process.argv[1]);(async()=>{const l=new MeshFileLock(process.argv[2]);const r=await l.acquire(undefined,undefined,15000);if(!r)throw Error('old helper acquire returned no lease');const evidence=l.getActiveHelperEvidence();const owner=JSON.parse(fs.readFileSync(l.lockPath+'.owner.json','utf8'));fs.writeFileSync(process.argv[3],JSON.stringify({token:owner.token,helperPid:evidence&&evidence.pid,helperBirthId:evidence&&evidence.birthId}));while(!fs.existsSync(process.argv[4]))await new Promise(x=>setTimeout(x,20));r();process.exit(0)})().catch(e=>{console.error(e&&e.stack||e);process.exitCode=3})`;
  const { spawn } = require('child_process') as typeof import('child_process');
  const helper = spawn(process.execPath, ['-e', code, modulePath, path.join(storage, 'merge.lock'), heldFile, releaseFile], { stdio: ['ignore', 'pipe', 'pipe'], windowsHide: true, env: { ...process.env, MESH_MERGE_LOCK_PROTOCOL: '' } });
  let helperStdout = ''; let helperStderr = '';
  helper.stdout.on('data', (chunk: Buffer) => { helperStdout += chunk.toString(); });
  helper.stderr.on('data', (chunk: Buffer) => { helperStderr += chunk.toString(); });
  const helperClosed = new Promise<{ code: number | null; signal: NodeJS.Signals | null }>((resolve) =>
    helper.once('close', (code, signal) => resolve({ code, signal })));
  t.after(async () => { if (helper.exitCode === null && helper.signalCode === null) { fs.writeFileSync(releaseFile, 'release'); await helperClosed; } store.dispose(); if (previousProtocol !== undefined) process.env.MESH_MERGE_LOCK_PROTOCOL = previousProtocol; fs.rmSync(root, { recursive: true, force: true, maxRetries: 10, retryDelay: 100 }); });
  const readyDeadline = Date.now() + 20_000;
  while (!fs.existsSync(heldFile) && Date.now() < readyDeadline && helper.exitCode === null && helper.signalCode === null) await new Promise((resolve) => setTimeout(resolve, 20));
  assert.ok(fs.existsSync(heldFile), `real old helper did not publish its post-acquire ready proof; exit=${helper.exitCode}/${helper.signalCode}; stderr=${helperStderr}; stdout=${helperStdout}`);
  const heldProof = JSON.parse(fs.readFileSync(heldFile, 'utf8'));
  assert.ok(heldProof.token && heldProof.helperPid && heldProof.helperBirthId, 'helper readiness includes exact owner and helper process identity');
  assert.equal(JSON.parse(fs.readFileSync(path.join(storage, 'merge.lock.owner.json'), 'utf8')).token, heldProof.token);
  const before = git(repository, 'rev-parse', target.targetRef);
  const pending = new MergeCoordinator(store, storage).mergeApproved('thread_old_lock_fence');
  await new Promise((resolve) => setTimeout(resolve, 300));
  assert.equal(git(repository, 'rev-parse', target.targetRef), before, 'merge did not enter the new scoped protocol while the old helper held its lock');
  fs.writeFileSync(releaseFile, 'release');
  const result = await pending;
  assert.equal(result.status, 'merged', result.message);
  assert.equal(helper.exitCode, 0);
});

test('cross-process v1 waiter revalidates the protocol after a late cutover gate is published', async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-late-cutover-waiter-'));
  const repository = path.join(root, 'repo'); const storage = path.join(root, 'ledger'); initRepo(repository);
  const target = resolveGitRepository(repository, storage); const worktree = createTaskWorktree(target, 'thread_late_cutover', storage);
  fs.writeFileSync(path.join(worktree.path, 'shared.txt'), 'approved late delivery\n');
  const store = new TaskStore(storage); const approved = thread('thread_late_cutover', worktree); storeApprovedGitSnapshot(store, approved);
  const previousProtocol = process.env.MESH_MERGE_LOCK_PROTOCOL; delete process.env.MESH_MERGE_LOCK_PROTOCOL;
  const pauseFile = path.join(root, 'allow-old-entry'); const waitingFile = path.join(root, 'old-waiter-ready');
  t.after(() => {
    store.dispose(); if (previousProtocol === undefined) delete process.env.MESH_MERGE_LOCK_PROTOCOL; else process.env.MESH_MERGE_LOCK_PROTOCOL = previousProtocol;
    try { fs.rmSync(root, { recursive: true, force: true }); } catch {}
  });
  const moduleStore = require.resolve('../bridge/task-store'); const moduleCoordinator = require.resolve('../bridge/merge-coordinator');
  const script = `const fs=require('node:fs'),{TaskStore}=require(${JSON.stringify(moduleStore)}),{MergeCoordinator}=require(${JSON.stringify(moduleCoordinator)});\n` +
    `const s=new TaskStore(process.argv[1]),c=new MergeCoordinator(s,process.argv[1]);const l=c.lock;const acquire=l.acquire.bind(l);\n` +
    `l.acquire=async(...args)=>{fs.writeFileSync(process.argv[2],'ready');while(!fs.existsSync(process.argv[3]))await new Promise(r=>setTimeout(r,10));return acquire(...args)};\n` +
    `c.mergeApproved(process.argv[4]).then(r=>{console.log(JSON.stringify(r));s.dispose()},e=>{console.error(e);s.dispose();process.exitCode=3});`;
  const child = require('node:child_process').spawn(process.execPath, ['-e', script, storage, waitingFile, pauseFile, approved.threadId], {
    stdio: ['ignore', 'pipe', 'pipe'], windowsHide: true, env: { ...process.env, MESH_MERGE_LOCK_PROTOCOL: '' },
  });
  let stdout = ''; let stderr = ''; child.stdout.on('data', (chunk: Buffer) => { stdout += chunk.toString(); }); child.stderr.on('data', (chunk: Buffer) => { stderr += chunk.toString(); });
  const deadline = Date.now() + 10_000;
  while (!fs.existsSync(waitingFile) && Date.now() < deadline) await new Promise((resolve) => setTimeout(resolve, 20));
  assert.equal(fs.existsSync(waitingFile), true, `old v1 process did not reach its pre-lock wait: ${stderr}`);
  const components = [{ component: 'extension-host', version: 'test' }, { component: 'standalone-mcp', version: 'test' }];
  enableMergeLockProtocol({ storageDir: storage, explicitEnable: true, expectedVersion: 'test', components,
    shutdownPreflight: { ready: true, checkedAt: new Date().toISOString(), expectedVersion: 'test', components, blockers: [] },
    runtimeActivation: { ready: true, checkedAt: new Date().toISOString(), inventoryPath: path.join(storage, 'v2-runtime-components.json'), components, blockers: [] } });
  fs.writeFileSync(pauseFile, 'continue');
  const code = await new Promise<number>((resolve) => child.once('close', (value: number | null) => resolve(value ?? -1)));
  assert.equal(code, 0, stderr);
  assert.match(stdout, /protocol changed while waiting for the legacy fence/);
  assert.equal(git(repository, 'rev-parse', target.targetRef), target.baseCommit, 'the late v1 waiter releases the fence without touching the delivery ref');
});

test('public deletion of a split-mode historical task takes only the verified repository lock and is retryable', async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-historical-delete-repo-lock-'));
  const repository = path.join(root, 'repo'); const storage = path.join(root, 'ledger');
  initRepo(repository);
  const target = resolveGitRepository(repository, storage);
  const worktree = createTaskWorktree(target, 'thread_historical_repo_delete', storage);
  const store = new TaskStore(storage);
  const item = thread('thread_historical_repo_delete', worktree);
  item.status = 'completed'; item.queuePhase = undefined;
  delete item.worktree!.deliveryTarget;
  item.worktree!.integration = { phase: 'merged', updatedAt: new Date().toISOString() };
  store.upsertTask(item);
  const previousProtocol = process.env.MESH_MERGE_LOCK_PROTOCOL;
  const components = [{ component: 'extension-host', version: 'test' }, { component: 'standalone-mcp', version: 'test' }];
  enableMergeLockProtocol({ storageDir: storage, explicitEnable: true, expectedVersion: 'test', components,
    shutdownPreflight: { ready: true, checkedAt: new Date().toISOString(), expectedVersion: 'test', components, blockers: [] },
    runtimeActivation: { ready: true, checkedAt: new Date().toISOString(), inventoryPath: path.join(storage, 'v2-runtime-components.json'), components, blockers: [] } });
  process.env.MESH_MERGE_LOCK_PROTOCOL = 'repo-ref-v1';
  const identity = resolveGitMergeLockIdentity(repository, worktree.commonDir, storage);
  const repoLock = new MeshFileLock(meshRepositoryMergeLockPath(storage, identity.commonDir));
  const release = await repoLock.acquire(); assert.ok(release);
  t.after(async () => {
    if (release) await repoLock.releaseAndConfirm(release).catch(() => false);
    store.dispose(); repoLock.dispose();
    if (previousProtocol === undefined) delete process.env.MESH_MERGE_LOCK_PROTOCOL; else process.env.MESH_MERGE_LOCK_PROTOCOL = previousProtocol;
    try { fs.rmSync(root, { recursive: true, force: true }); } catch {}
  });

  const control = new TaskControlService(store, undefined, undefined, storage, undefined, new MeshFileLock(path.join(storage, 'merge.lock')));
  const first = await control.deleteTask(item.threadId, 'remove historical task', 'test', true);
  assert.equal(first.status, 'DELETED');
  assert.equal(fs.existsSync(worktree.path), true, 'the public delete entry retains the worktree while a real repo lock is held');
  assert.equal(git(repository, 'show-ref', '--verify', `refs/heads/${worktree.taskBranch}`) !== '', true, 'the task branch remains while repo landing is active');
  assert.equal(store.isTaskTombstoned(item.threadId), true);

  assert.equal(await repoLock.releaseAndConfirm(release), true);
  const originalReleaseAndConfirm = MeshFileLock.prototype.releaseAndConfirm;
  let unconfirmedReleases = 0;
  MeshFileLock.prototype.releaseAndConfirm = async function(lease, timeoutMs) {
    const confirmed = await originalReleaseAndConfirm.call(this, lease, timeoutMs);
    if (path.resolve(this.lockPath) === path.resolve(repoLock.lockPath)) {
      unconfirmedReleases++;
      return false;
    }
    return confirmed;
  };
  try {
    const pending = await (control as any).resumeTombstonedCleanup(item.threadId, true);
    assert.equal(pending.status, 'DELETED');
    assert.equal(unconfirmedReleases, 2, 'both repository release attempts lack confirmation');
    assert.match(pending.message, /release was not confirmed/i);
    const tombstone = fs.readFileSync(path.join(storage, 'deleted_tasks.log'), 'utf8').split(/\r?\n/).filter(Boolean)
      .map((line) => JSON.parse(line)).filter((entry: any) => entry.threadId === item.threadId).slice(-1)[0];
    assert.equal(tombstone.cleanupManifest.stage, 'pending');
    assert.equal(tombstone.cleanupManifest.retainResources, true);
  } finally { MeshFileLock.prototype.releaseAndConfirm = originalReleaseAndConfirm; }
  const retried = await control.deleteTask(item.threadId, 'retry cleanup', 'test', true);
  assert.equal(retried.status, 'DELETED');
  assert.equal(fs.existsSync(worktree.path), false, retried.message);
  assert.throws(() => git(repository, 'show-ref', '--verify', `refs/heads/${worktree.taskBranch}`));

  const targetTask = { ...item, worktree: { ...item.worktree!, deliveryTarget: target.deliveryTarget } };
  const originalAcquire = MeshFileLock.prototype.acquire;
  let targetLeaseReleased = false;
  MeshFileLock.prototype.acquire = async function() {
    if (path.resolve(this.lockPath) === path.resolve(meshTargetMergeLockPath(storage, identity.commonDir, target.deliveryTarget!.ref))) return () => {};
    if (path.resolve(this.lockPath) === path.resolve(repoLock.lockPath)) throw new Error('injected repository lock acquisition failure');
    throw new Error(`unexpected lock path ${this.lockPath}`);
  };
  MeshFileLock.prototype.releaseAndConfirm = async function(release) {
    release?.(); targetLeaseReleased = true; return true;
  };
  try {
    await assert.rejects((control as any).tryGitCleanupLease(targetTask), /injected repository lock acquisition failure/);
    assert.equal(targetLeaseReleased, true, 'repository admission failure releases the earlier target lock');
  } finally {
    MeshFileLock.prototype.acquire = originalAcquire;
    MeshFileLock.prototype.releaseAndConfirm = originalReleaseAndConfirm;
  }

  const unverifiableWorktree = createTaskWorktree(target, 'thread_historical_repo_identity_unverified', storage);
  const unverifiable = thread('thread_historical_repo_identity_unverified', unverifiableWorktree);
  unverifiable.status = 'completed'; delete unverifiable.worktree!.deliveryTarget;
  unverifiable.worktree!.commonDir = path.join(root, 'not-the-git-common-dir');
  store.upsertTask(unverifiable);
  const retained = await control.deleteTask(unverifiable.threadId, 'unverified repo identity', 'test', true);
  assert.equal(retained.status, 'DELETED');
  assert.equal(fs.existsSync(unverifiableWorktree.path), true, 'unverifiable common-dir identity retains the task worktree');
  assert.equal(git(repository, 'show-ref', '--verify', `refs/heads/${unverifiableWorktree.taskBranch}`) !== '', true,
    'unverifiable common-dir identity retains the task branch');
});

test('a host without explicit cutover opt-in cannot enter the old lock protocol after split activation', (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-old-host-fence-'));
  const repository = path.join(root, 'repo'); const storage = path.join(root, 'ledger'); initRepo(repository);
  const target = resolveGitRepository(repository, storage); const worktree = createTaskWorktree(target, 'thread_old_host_fence', storage);
  fs.writeFileSync(path.join(worktree.path, 'shared.txt'), 'A remains unchanged\n');
  const store = new TaskStore(storage); const approved = thread('thread_old_host_fence', worktree);
  storeApprovedGitSnapshot(store, approved);
  const previousProtocol = process.env.MESH_MERGE_LOCK_PROTOCOL;
  enableMergeLockProtocol({ storageDir: storage, explicitEnable: true, expectedVersion: 'test',
    components: [{ component: 'extension-host', version: 'test' }, { component: 'standalone-mcp', version: 'test' }],
    shutdownPreflight: { ready: true, checkedAt: new Date().toISOString(), expectedVersion: 'test', components: [{ component: 'extension-host', version: 'test' }, { component: 'standalone-mcp', version: 'test' }], blockers: [] },
    runtimeActivation: { ready: true, checkedAt: new Date().toISOString(), inventoryPath: path.join(storage, 'v2-runtime-components.json'), components: [{ component: 'extension-host', version: 'test' }, { component: 'standalone-mcp', version: 'test' }], blockers: [] } });
  process.env.MESH_MERGE_LOCK_PROTOCOL = 'repo-ref-v1';
  t.after(() => { store.dispose(); if (previousProtocol === undefined) delete process.env.MESH_MERGE_LOCK_PROTOCOL; else process.env.MESH_MERGE_LOCK_PROTOCOL = previousProtocol; fs.rmSync(root, { recursive: true, force: true }); });
  const script = `const {TaskStore}=require(process.argv[1]),{MergeCoordinator}=require(process.argv[2]);const s=new TaskStore(process.argv[3]);new MergeCoordinator(s,process.argv[3]).mergeApproved(process.argv[4]).then(()=>{console.error('unexpected merge');process.exitCode=2},e=>{console.log(e.message);s.dispose()})`;
  const env = { ...process.env }; delete env.MESH_MERGE_LOCK_PROTOCOL;
  const result = require('child_process').spawnSync(process.execPath, ['-e', script,
    path.resolve(__dirname, '../bridge/task-store.js'), path.resolve(__dirname, '../bridge/merge-coordinator.js'), storage, approved.threadId],
  { encoding: 'utf8', windowsHide: true, timeout: 30_000, env });
  assert.equal(result.status, 0, result.stderr || result.error?.message);
  assert.match(result.stdout, /gate exists but is invalid|did not explicitly opt in/);
  assert.equal(git(repository, 'rev-parse', target.targetRef), target.baseCommit, 'old host attempt left the target ref untouched');
});
