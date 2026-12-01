import { createHash, randomUUID } from 'crypto';
import { test } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { spawnSync } from 'child_process';
import { resolveGitRepository, createTaskWorktree, commitTaskChanges, removeTaskWorktree, type GitRepository } from '../bridge/git-worktree';
import { MergeCoordinator, MeshFileLock } from '../bridge/merge-coordinator';
import { TaskStore } from '../bridge/task-store';
import { git, initRepo, initMultiStashRepo, thread } from './git-worktree-fixture';

// A publication can reach disk before the journal records it.
const stashCleanupStates = {
  stash_cleanup_started: { journal: 'stash_cleanup_started', published: 'none' },
  stash_cleanup_prepared: { journal: 'stash_cleanup_prepared', published: 'none' },
  before_stash_reflog_published: { journal: 'stash_cleanup_prepared', published: 'reflog' },
  stash_reflog_published: { journal: 'stash_reflog_published', published: 'reflog' },
  before_stash_ref_published: { journal: 'stash_reflog_published', published: 'ref' },
  stash_ref_published: { journal: 'stash_ref_published', published: 'ref' },
} as const;

type StashCleanupPhase = keyof typeof stashCleanupStates;
type HardStashCleanupPhase = `hard_${'stash_cleanup_prepared' | 'stash_reflog_published' | 'stash_ref_published'}`;

function isHardStashCleanupCrash(phase: StashCleanupPhase | HardStashCleanupPhase): phase is HardStashCleanupPhase {
  return phase.startsWith('hard_');
}

function prepareLandedStash(target: GitRepository, storage: string, threadId: string, sourceCommit: string) {
  const { repositoryPath, targetRef, baseCommit } = target;
  const stashToken = `mesh-landing-${threadId}-${randomUUID()}`;
  git(repositoryPath, '-c', 'core.autocrlf=false', 'stash', 'push', '--include-untracked', '-m', stashToken);
  const stashSha = git(repositoryPath, 'rev-parse', 'refs/stash');

  const scratchRoot = path.join(storage, 'merge-worktrees');
  const validationPath = path.join(scratchRoot, `${threadId}-${randomUUID()}`);
  fs.mkdirSync(scratchRoot, { recursive: true });
  git(repositoryPath, 'worktree', 'add', '--detach', validationPath, baseCommit);
  git(validationPath, 'merge', '--no-commit', '--no-ff', sourceCommit);
  const tree = git(validationPath, 'write-tree');
  const candidateCommit = git(validationPath, 'commit-tree', tree, '-p', baseCommit, '-p', sourceCommit, '-m', `Merge ${threadId}`);
  git(repositoryPath, 'update-ref', targetRef, candidateCommit, baseCommit);
  git(repositoryPath, 'read-tree', '-u', '-m', baseCommit, candidateCommit);
  git(repositoryPath, '-c', 'core.autocrlf=false', 'stash', 'apply', '--index', stashSha);
  return {
    threadId, sourceCommit, targetOldCommit: baseCommit, candidateCommit, checkoutPath: repositoryPath,
    validationPath, validationCommit: candidateCommit, validationResult: 'passed', stashSha, stashToken,
    at: new Date().toISOString(),
  };
}

function writeRecoveryJournal(storage: string, entry: { threadId: string; phase: string; [field: string]: unknown }): void {
  const journal = path.join(storage, 'merge-transactions');
  fs.mkdirSync(journal, { recursive: true });
  fs.writeFileSync(path.join(journal, `${entry.threadId}.json`), JSON.stringify(entry));
}

function prepareStashCleanupJournal(target: GitRepository, storage: string, threadId: string, sourceCommit: string, oldStash: string, phase: StashCleanupPhase): string {
  const state = stashCleanupStates[phase];
  const common = fs.realpathSync(target.commonDir);
  const reflog = path.join(common, 'logs', 'refs', 'stash');
  const afterLog = fs.readFileSync(reflog);
  const landed = prepareLandedStash(target, storage, threadId, sourceCommit);
  const beforeLog = fs.readFileSync(reflog);

  if (state.published !== 'none') fs.writeFileSync(reflog, afterLog);
  if (state.published === 'ref') fs.writeFileSync(path.join(common, 'refs', 'stash'), `${oldStash}\n`);

  let cleanupEvidence;
  if (state.journal !== 'stash_cleanup_started') {
    // A graceful exit removes the lock and marker but leaves the prior owner in the journal.
    const owner = spawnSync(process.execPath, ['-e', ''], { stdio: 'ignore', windowsHide: true, timeout: 10_000 });
    assert.equal(owner.status, 0, owner.error?.message);
    const token = randomUUID();
    cleanupEvidence = {
      stashCleanup: { common, beforeRef: landed.stashSha, afterRef: oldStash, beforeLog: beforeLog.toString('base64'), afterLog: afterLog.toString('base64') },
      stashCleanupLock: { token, markerPath: path.join(common, 'agent-mesh-bridge', 'stash-locks', token), ownerPid: owner.pid },
    };
  }
  writeRecoveryJournal(storage, { ...landed, phase: state.journal, stashBefore: oldStash, ...cleanupEvidence });
  return landed.validationPath;
}

export function testMultiStashRecovery(phase: StashCleanupPhase | HardStashCleanupPhase, addConcurrent: boolean): void {
  test(`multi-stash cleanup recovers ${phase}, concurrent=${addConcurrent}`, { skip: process.platform === 'win32' }, async (t) => {
    const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-stash-multi-crash-'));
    const repository = path.join(root, 'repo'); const storage = path.join(root, 'ledger'); const { old, extra } = initMultiStashRepo(repository);
    // Match dispatched ID lengths so Windows Git metadata stays within its path limit.
    const id = `thread_20261120_000000_${createHash('sha256').update(phase + addConcurrent).digest('hex').slice(0, 4)}`;
    const target = resolveGitRepository(repository, storage); const worktree = createTaskWorktree(target, id, storage);
    fs.writeFileSync(path.join(worktree.path, 'shared.txt'), 'A task\nmiddle\nbeta\n');
    const sourceCommit = commitTaskChanges(worktree, 'task');
    worktree.headCommit = sourceCommit;
    fs.writeFileSync(path.join(repository, 'mine.txt'), 'mine');
    const store = new TaskStore(storage); store.upsertTask(thread(id, worktree));
    t.after(() => { store.dispose(); removeTaskWorktree(worktree); try { fs.rmSync(root, { recursive: true, force: true }); } catch {} });
    let validationPath: string | undefined;
    if (isHardStashCleanupCrash(phase)) {
      const script = `const {TaskStore}=require(process.argv[1]),{MergeCoordinator,MeshFileLock}=require(process.argv[2]);
        const s=new TaskStore(process.argv[3]), c=new MergeCoordinator(s,process.argv[3],new MeshFileLock(process.argv[4]));
        const write=c.writeTransaction.bind(c);c.writeTransaction=(file,tx)=>{write(file,tx);if(tx.phase===process.argv[5])process.kill(process.pid,'SIGKILL')};
        c.mergeApproved('${id}').then(r=>console.log(JSON.stringify(r))).catch(e=>{console.error(e);process.exit(2)});`;
      const journalPhase = phase.slice('hard_'.length);
      const child = spawnSync(process.execPath, ['-e', script, require.resolve('../bridge/task-store'), require.resolve('../bridge/merge-coordinator'), storage, path.join(root, 'merge.lock'), journalPhase], { encoding: 'utf8', timeout: 60000, windowsHide: true });
      assert.ifError(child.error);
      assert.notEqual(child.status, 0, child.stderr);
      const journal = JSON.parse(fs.readFileSync(path.join(storage, 'merge-transactions', `${id}.json`), 'utf8'));
      assert.equal(journal.phase, journalPhase, 'the child was killed after persisting the expected phase');
      assert.ok(fs.existsSync(path.join(target.commonDir, 'refs', 'stash.lock')), 'a forced exit leaves the stash lock for recovery');
    } else {
      validationPath = prepareStashCleanupJournal(target, storage, id, sourceCommit, old, phase);
    }
    const landed = git(repository, 'rev-parse', target.targetRef);
    if (addConcurrent) {
      let stored = false;
      for (let n = 0; n < 100 && !stored; n++) { try { git(repository, 'stash', 'store', '-m', 'late', extra); stored = true; } catch { await new Promise((resolve) => setTimeout(resolve, 50)); } }
      assert.equal(stored, true);
    }
    const result = await new MergeCoordinator(store, storage, new MeshFileLock(path.join(root, 'merge.lock'))).mergeApproved(id);
    assert.equal(result.status, 'merged', result.message);
    if (validationPath) {
      assert.equal(result.message, 'Recovered completed merge transaction.');
      assert.equal(store.getTask(id)!.worktree!.validation!.status, 'cleaned');
      assert.equal(fs.existsSync(validationPath), false);
    }
    assert.equal(git(repository, 'rev-parse', target.targetRef), landed);
    assert.deepEqual(git(repository, 'stash', 'list', '--format=%H').split(/\r?\n/), addConcurrent ? [extra, old] : [old]);
    assert.equal(fs.readFileSync(path.join(repository, 'mine.txt'), 'utf8'), 'mine');
    assert.equal(store.getTask(id)!.worktree!.integration!.stashRestore!.status, 'stash_restored');
    assert.equal(fs.existsSync(path.join(repository, '.git', 'refs', 'stash.lock')), false);
    const markers = path.join(repository, '.git', 'agent-mesh-bridge', 'stash-locks');
    if (fs.existsSync(markers)) assert.deepEqual(fs.readdirSync(markers), []);
  });
}

export function testStashCrashRecovery(crashPhase: string): void {
  const fromPreparedCleanup = crashPhase === 'after_reflog_deleted' || crashPhase === 'before_stash_restored_concurrent';
  const title = fromPreparedCleanup ? `stash recovery from ${crashPhase}` : `a process crash after ${crashPhase} recovers local files and landing`;
  test(title, { skip: process.platform === 'win32' }, async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-ref-crash-stash-'));
  const repository = path.join(root, 'repo'); const storage = path.join(root, 'ledger'); initRepo(repository);
  const id = `thread_20261120_000000_${createHash('sha256').update(crashPhase).digest('hex').slice(0, 4)}`;
  const target = resolveGitRepository(repository, storage); const worktree = createTaskWorktree(target, id, storage);
  fs.writeFileSync(path.join(worktree.path, 'shared.txt'), 'A task\nmiddle\nbeta\n');
  const sourceCommit = commitTaskChanges(worktree, 'task');
  worktree.headCommit = sourceCommit;
  let concurrentStash = '';
  if (crashPhase === 'before_stash_restored_concurrent') {
    fs.writeFileSync(path.join(repository, 'other.txt'), 'other'); git(repository, 'stash', 'push', '-u', '-m', 'other');
    concurrentStash = git(repository, 'rev-parse', 'refs/stash'); git(repository, 'stash', 'drop');
  }
  fs.writeFileSync(path.join(repository, 'mine.txt'), 'mine');
  const store = new TaskStore(storage); store.upsertTask(thread(id, worktree));
  t.after(() => { store.dispose(); removeTaskWorktree(worktree); try { fs.rmSync(root, { recursive: true, force: true }); } catch {} });
  if (fromPreparedCleanup) {
    const landed = prepareLandedStash(target, storage, id, sourceCommit);
    if (crashPhase === 'after_reflog_deleted') {
      fs.unlinkSync(path.join(target.commonDir, 'logs', 'refs', 'stash'));
    } else {
      git(repository, 'stash', 'drop');
    }
    writeRecoveryJournal(storage, { ...landed, phase: 'stash_cleanup_started', stashBefore: null });
  } else {
    const script = `const {TaskStore}=require(process.argv[1]),{MergeCoordinator,MeshFileLock}=require(process.argv[2]);
      const s=new TaskStore(process.argv[3]), c=new MergeCoordinator(s,process.argv[3],new MeshFileLock(process.argv[4]));
      const write=c.writeTransaction.bind(c);c.writeTransaction=(file,tx)=>{if((process.argv[5]==='before_stash_restored'&&tx.phase==='stash_restored')||(process.argv[5]==='before_stash_applied'&&tx.phase==='stash_applied'))process.exit(71);write(file,tx);if(tx.phase===process.argv[5])process.exit(71)};
      c.mergeApproved('${id}').then(r=>console.log(JSON.stringify(r))).catch(e=>{console.error(e);process.exit(2)});`;
    const child = spawnSync(process.execPath, ['-e', script, require.resolve('../bridge/task-store'), require.resolve('../bridge/merge-coordinator'), storage, path.join(root, 'merge.lock'), crashPhase], { encoding: 'utf8', timeout: 60000, windowsHide: true });
    assert.equal(child.status, 71, child.stderr || child.stdout);
  }
  const landed = git(repository, 'rev-parse', target.targetRef);
  if (concurrentStash) git(repository, 'stash', 'store', '-m', 'concurrent', concurrentStash);
  const coordinator = new MergeCoordinator(store, storage, new MeshFileLock(path.join(root, 'merge.lock')));
  const result = await coordinator.mergeApproved(id);
  assert.equal(result.status, 'merged', result.message);
  if (crashPhase !== 'stash_created') assert.equal(git(repository, 'rev-parse', target.targetRef), landed);
  else assert.notEqual(git(repository, 'rev-parse', target.targetRef), landed);
  assert.equal(fs.readFileSync(path.join(repository, 'mine.txt'), 'utf8'), 'mine');
  if (crashPhase === 'before_stash_applied') {
    assert.equal(store.getTask(id)!.worktree!.integration!.stashRestore!.status, 'stash_restore_conflict');
    assert.match(git(repository, 'stash', 'list'), new RegExp(`mesh-landing-${id}`));
  } else if (concurrentStash) {
    assert.equal(store.getTask(id)!.worktree!.integration!.stashRestore!.status, 'stash_cleanup_uncertain');
    assert.equal(git(repository, 'rev-parse', 'refs/stash'), concurrentStash);
  } else {
    assert.equal(store.getTask(id)!.worktree!.integration!.stashRestore!.status, 'stash_restored');
    assert.equal(git(repository, 'stash', 'list'), '');
    assert.equal(git(repository, 'for-each-ref', '--format=%(objectname)', 'refs/stash'), '');
  }
});
}
