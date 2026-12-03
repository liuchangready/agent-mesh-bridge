import { testWorkspace } from './workspace-fixture';
import { test } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { spawnSync } from 'child_process';
import { TaskStore } from '../bridge/task-store';
import { TaskControlService } from '../bridge/task-control';
import { AgentDetector } from '../bridge/agent-detector';
import { ActiveAgentResolver } from '../bridge/active-agent-resolver';
import { AsyncDispatcher } from '../bridge/async-dispatcher';
import { MeshFileLock } from '../bridge/merge-coordinator';
import { meshMergeLockPath } from '../bridge/mesh-file-lock';
import { DelegationThread, pendingMerges } from '../bridge/types';
import { createTaskWorktree, resolveGitRepository } from '../bridge/git-worktree';
import { WorkspaceRegistry } from '../bridge/workspace';

const isolatedHome = fs.mkdtempSync(path.join(os.tmpdir(), 'agent-bridge-wt-home-'));
process.env.USERPROFILE = isolatedHome;
process.env.HOME = isolatedHome;
const gitExe = process.env.MESH_GIT_PATH || (process.platform === 'win32' ? 'D:\\Git\\cmd\\git.exe' : 'git');
process.env.MESH_GIT_PATH = gitExe;

function git(cwd: string, ...args: string[]): string {
  const result = spawnSync(gitExe, args, { cwd, encoding: 'utf8', windowsHide: true });
  if (result.status !== 0) throw new Error(result.stderr || `git ${args.join(' ')} failed`);
  return result.stdout.trim();
}

function initRepo(root: string): void {
  fs.mkdirSync(root, { recursive: true });
  git(root, 'init', '-b', 'feature/caller');
  git(root, 'config', 'user.name', 'Mesh Test');
  git(root, 'config', 'user.email', 'mesh-test@example.test');
  fs.writeFileSync(path.join(root, 'tracked.txt'), 'committed input\n');
  git(root, 'add', '-A');
  git(root, 'commit', '-m', 'base');
}

function makeThread(overrides: Partial<DelegationThread> = {}): DelegationThread {
  const now = new Date().toISOString();
  return {
    reviewFlow: 'dedicated',
    reviewBootstrap: { phase: 'confirmed', attempts: 1 },
    reviewerSessionCaptured: true,
    reviewerSessionId: ('reviewer-' + ('thread_merge_gate')),
    callerSessionId: ('reviewer-' + ('thread_merge_gate')),
    threadId: 'thread_merge_gate', title: 'Merge gate', initiatorAgent: 'codex', targetAgent: 'claude_code',
    status: 'completed', currentRound: 1, createdAt: now, updatedAt: now, receiverSessionId: 'session-1',
    workspace: testWorkspace(os.tmpdir()), summary: { lastPromptSnippet: 'p', lastOutputSnippet: 'o', totalDurationMs: 1 }, rounds: [],
    ...overrides,
  };
}

test('dispatch creates a separate task branch from committed target state and ignores caller dirt', async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'agent-bridge-worktree-dispatch-'));
  const repository = path.join(root, 'repo');
  const storage = path.join(root, 'ledger');
  initRepo(repository);
  const base = git(repository, 'rev-parse', 'HEAD');
  fs.writeFileSync(path.join(repository, 'tracked.txt'), 'uncommitted caller edit\n');
  const store = new TaskStore(storage);
  const detector = new AgentDetector();
  const dispatcher = new AsyncDispatcher(store, new ActiveAgentResolver(detector));
  t.after(() => { store.dispose(); fs.rmSync(root, { recursive: true, force: true }); });

  const result = await dispatcher.dispatchTask({ targetAgent: 'claude_code', title: 'Isolated task', prompt: 'inspect the committed file', workspaceRoot: repository });
  const task = store.getTask(result.threadId)!;
  assert.equal(task.workspace.executionPath, task.worktree?.path);
  assert.equal(task.workspace.rootPath, fs.realpathSync.native(repository));
  assert.notStrictEqual(path.resolve(task.workspace.executionPath), path.resolve(repository));
  assert.strictEqual(task.worktree?.baseCommit, base);
  assert.strictEqual(task.worktree?.headCommit, base);
  assert.equal(task.worktree?.targetRef, 'refs/heads/feature/caller');
  assert.equal(task.worktree?.deliveryTarget?.branch, 'feature/caller');
  assert.strictEqual(fs.readFileSync(path.join(task.workspace.executionPath, 'tracked.txt'), 'utf8').replace(/\r\n/g, '\n'), 'committed input\n');
  assert.strictEqual(git(repository, 'rev-parse', 'feature/caller'), base);
  assert.strictEqual(fs.readFileSync(path.join(repository, 'tracked.txt'), 'utf8').replace(/\r\n/g, '\n'), 'uncommitted caller edit\n');
});

test('dispatch ledger failure retains the registered Git worktree, task branch, and artifact directory', async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'agent-bridge-dispatch-ledger-failure-'));
  const repository = path.join(root, 'repo');
  const storage = path.join(root, 'ledger');
  initRepo(repository);
  const store = new TaskStore(storage);
  const dispatcher = new AsyncDispatcher(store, new ActiveAgentResolver(new AgentDetector()));
  const originalUpsert = store.upsertTask.bind(store);
  store.upsertTask = (() => { throw new Error('injected initial ledger failure'); }) as typeof store.upsertTask;
  t.after(() => { store.upsertTask = originalUpsert; store.dispose(); fs.rmSync(root, { recursive: true, force: true, maxRetries: 20, retryDelay: 50 }); });

  await assert.rejects(dispatcher.dispatchTask({ targetAgent: 'claude_code', initiatorAgent: 'codex',
    title: 'retain worktree on ledger error', prompt: 'test durable dispatch failure cleanup', workspaceRoot: repository }), /injected initial ledger failure/);
  const taskRoot = path.join(storage, 'tasks');
  const artifactDirs = fs.readdirSync(taskRoot).map((name) => path.join(taskRoot, name));
  assert.equal(artifactDirs.length, 1, 'failed dispatch leaves one recoverable task directory');
  const artifactDir = artifactDirs[0];
  const threadId = path.basename(artifactDir);
  const worktreePath = path.join(artifactDir, 'worktree');
  const taskBranch = `mesh/task/${threadId}`;
  assert.equal(fs.existsSync(artifactDir), true);
  assert.equal(fs.existsSync(worktreePath), true, 'worktree directory is retained');
  const registeredWorktrees = git(repository, 'worktree', 'list', '--porcelain').split(/\r?\n/)
    .filter((line) => line.startsWith('worktree ')).map((line) => path.resolve(line.slice('worktree '.length)).toLowerCase());
  assert.ok(registeredWorktrees.includes(path.resolve(worktreePath).toLowerCase()),
    `Git continues to register the retained worktree; registered=${registeredWorktrees.join(', ')}, expected=${worktreePath}`);
  assert.equal(git(repository, 'show-ref', '--verify', '--quiet', `refs/heads/${taskBranch}`), '', 'task branch ref remains present');
  assert.deepEqual(store.getAllTasks(), [], 'failed initial write did not create a ledger record');
});

test('explicit delivery branch is pinned and task worktrees pass it to child tasks', (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'agent-bridge-target-inherit-'));
  const repository = path.join(root, 'repo'); const storage = path.join(root, 'ledger'); initRepo(repository);
  git(repository, 'branch', 'release');
  const releaseHead = git(repository, 'rev-parse', 'release');
  const first = createTaskWorktree(resolveGitRepository(repository, storage, 'release'), 'thread_target_parent', storage);
  const childRepo = resolveGitRepository(first.path, storage, 'feature/caller');
  const child = createTaskWorktree(childRepo, 'thread_target_child', storage);
  t.after(() => fs.rmSync(root, { recursive: true, force: true }));
  assert.equal(first.deliveryTarget?.branch, 'release');
  assert.equal(first.baseCommit, releaseHead);
  assert.equal(child.deliveryTarget?.branch, 'release', 'marker inheritance takes precedence over a later caller target');
  assert.equal(child.targetRef, 'refs/heads/release');
  assert.equal(child.baseCommit, releaseHead);
});

test('ordinary linked checkouts group with their main workspace without changing the delivery branch', async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-linked-workspace-'));
  const repository = path.join(root, 'repo'); const linked = path.join(root, 'linked');
  const alias = path.join(root, 'alias'); const clone = path.join(root, 'clone'); const clone2 = path.join(root, 'clone2');
  const storage = path.join(root, 'ledger'); initRepo(repository);
  git(repository, 'worktree', 'add', '-b', 'linked-branch', linked);
  fs.writeFileSync(path.join(linked, 'tracked.txt'), 'linked branch commit\n');
  git(linked, 'add', 'tracked.txt'); git(linked, 'commit', '-m', 'linked branch change');
  const linkedHead = git(linked, 'rev-parse', 'HEAD');
  const mainHead = git(repository, 'rev-parse', 'HEAD');
  assert.notEqual(linkedHead, mainHead);
  fs.mkdirSync(path.join(linked, 'subdir'));
  fs.symlinkSync(linked, alias, process.platform === 'win32' ? 'junction' : 'dir');
  git(root, 'clone', repository, clone);
  git(root, 'clone', repository, clone2);
  const store = new TaskStore(storage); const detector = new AgentDetector();
  const dispatcher = new AsyncDispatcher(store, new ActiveAgentResolver(detector));
  t.after(() => { store.dispose(); fs.rmSync(root, { recursive: true, force: true, maxRetries: 20, retryDelay: 50 }); });
  const workspaces = new WorkspaceRegistry(storage);
  const mainId = workspaces.register(repository).id;
  const send = (workspaceRoot: string, targetBranch?: string) => dispatcher.dispatchTask({
    workspaceRoot, targetBranch, targetAgent: 'claude_code', initiatorAgent: 'codex',
    title: 'Linked workspace', prompt: 'run', reviewFlow: 'dedicated',
  });
  for (const input of [linked, alias, path.join(alias, 'subdir')]) {
    const result = await send(input);
    const task = store.getTask(result.threadId)!;
    assert.equal(result.workspace.id, mainId);
    assert.equal(result.workspace.rootPath, fs.realpathSync.native(repository));
    assert.equal(task.worktree?.deliveryTarget?.branch, 'linked-branch');
    assert.equal(task.worktree?.targetRef, 'refs/heads/linked-branch');
    assert.equal(task.worktree?.baseCommit, linkedHead);
    assert.equal(task.workspace.executionPath, task.worktree?.path);
    assert.notEqual(task.worktree?.path, fs.realpathSync.native(linked));
  }
  const explicit = await send(linked, 'feature/caller');
  assert.equal(store.getTask(explicit.threadId)!.worktree?.deliveryTarget?.branch, 'feature/caller');
  assert.equal(store.getTask(explicit.threadId)!.worktree?.baseCommit, mainHead);
  assert.equal(explicit.workspace.id, mainId);
  const both = await dispatcher.dispatchTask({ workspaceRoot: linked, workspaceId: mainId,
    targetAgent: 'claude_code', initiatorAgent: 'codex', title: 'Linked id and root', prompt: 'run', reviewFlow: 'dedicated' });
  assert.equal(both.workspace.id, mainId);
  assert.equal(store.getTask(both.threadId)!.worktree?.deliveryTarget?.branch, 'linked-branch');
  const independent = await send(clone);
  assert.notEqual(independent.workspace.id, mainId);
  assert.equal(independent.workspace.rootPath, fs.realpathSync.native(clone));
  const independent2 = await send(clone2);
  assert.notEqual(independent2.workspace.id, independent.workspace.id);
  assert.notEqual(independent2.workspace.id, mainId);
  assert.equal(independent2.workspace.rootPath, fs.realpathSync.native(clone2));
  assert.equal(workspaces.list().length, 3, 'linked checkouts do not create separate workspace records');
});

test('Windows dispatch rejects case aliases of the exact stored target ref before creating a task worktree', { skip: process.platform !== 'win32' }, async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'agent-bridge-windows-ref-case-dispatch-'));
  const repository = path.join(root, 'repo'); const storage = path.join(root, 'ledger'); initRepo(repository);
  const store = new TaskStore(storage);
  const dispatcher = new AsyncDispatcher(store, new ActiveAgentResolver(new AgentDetector()));
  t.after(() => { store.dispose(); fs.rmSync(root, { recursive: true, force: true, maxRetries: 20, retryDelay: 50 }); });

  const exact = await dispatcher.dispatchTask({ workspaceRoot: repository, targetAgent: 'claude_code', initiatorAgent: 'codex',
    title: 'exact ref spelling', prompt: 'run against the exact stored branch', targetBranch: 'feature/caller' });
  const task = store.getTask(exact.threadId)!;
  assert.equal(task.worktree?.deliveryTarget?.ref, 'refs/heads/feature/caller');
  assert.equal(task.worktree?.deliveryTarget?.checkoutPath && path.resolve(task.worktree.deliveryTarget.checkoutPath), path.resolve(repository));
  await assert.rejects(dispatcher.dispatchTask({ workspaceRoot: repository, targetAgent: 'claude_code', initiatorAgent: 'codex',
    title: 'case alias ref spelling', prompt: 'must be rejected before locking', targetBranch: 'FEATURE/CALLER' }), /case alias|exact stored spelling/i);
  assert.deepEqual(store.getAllTasks().map((item) => item.threadId), [exact.threadId]);
  const taskDirs = fs.readdirSync(path.join(storage, 'tasks'));
  assert.deepEqual(taskDirs, [exact.threadId], 'the rejected alias leaves no artifact or worktree behind');
  const refs = git(repository, 'for-each-ref', '--format=%(refname)', 'refs/heads').split(/\r?\n/);
  assert.ok(refs.includes('refs/heads/feature/caller'));
  assert.deepEqual(refs.filter((ref) => ref.toLowerCase() === 'refs/heads/feature/caller'), ['refs/heads/feature/caller'],
    'only the one exact physical branch spelling exists; no uppercase alias branch was created');
});

test('Windows dispatch rejects packed and loose case-equivalent refs before selecting a lock domain', { skip: process.platform !== 'win32' }, async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'agent-bridge-windows-packed-loose-ref-'));
  const repository = path.join(root, 'repo'); const storage = path.join(root, 'ledger'); initRepo(repository);
  git(repository, 'pack-refs', '--all');
  git(repository, 'branch', 'FEATURE/CALLER', 'feature/caller');
  const refs = git(repository, 'for-each-ref', '--format=%(refname)', 'refs/heads').split(/\r?\n/);
  assert.ok(refs.includes('refs/heads/feature/caller'));
  assert.ok(refs.includes('refs/heads/FEATURE/CALLER'));
  const lowercaseSha = git(repository, 'rev-parse', 'refs/heads/feature/caller');
  const uppercaseSha = git(repository, 'rev-parse', 'refs/heads/FEATURE/CALLER');
  const store = new TaskStore(storage);
  const dispatcher = new AsyncDispatcher(store, new ActiveAgentResolver(new AgentDetector()));
  t.after(() => { store.dispose(); fs.rmSync(root, { recursive: true, force: true, maxRetries: 20, retryDelay: 50 }); });

  await assert.rejects(dispatcher.dispatchTask({ workspaceRoot: repository, targetAgent: 'claude_code', initiatorAgent: 'codex',
    title: 'packed lower ref', prompt: 'reject the ambiguous loose path', targetBranch: 'feature/caller' }), /ambiguous.*packed\/loose|shared write path/i);
  await assert.rejects(dispatcher.dispatchTask({ workspaceRoot: repository, targetAgent: 'claude_code', initiatorAgent: 'codex',
    title: 'loose upper ref', prompt: 'reject the ambiguous loose path', targetBranch: 'FEATURE/CALLER' }), /ambiguous.*packed\/loose|shared write path/i);
  assert.deepEqual(store.getAllTasks(), [], 'neither spelling can create an independently locked task');
  assert.equal(fs.existsSync(path.join(storage, 'tasks')), false, 'rejection occurs before task artifact creation');
  assert.equal(git(repository, 'rev-parse', 'refs/heads/feature/caller'), lowercaseSha);
  assert.equal(git(repository, 'rev-parse', 'refs/heads/FEATURE/CALLER'), uppercaseSha);
});

test('detached source requires an explicit existing local delivery branch', (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'agent-bridge-detached-target-'));
  const repository = path.join(root, 'repo'); const storage = path.join(root, 'ledger'); initRepo(repository);
  git(repository, 'checkout', '--detach', 'HEAD');
  t.after(() => fs.rmSync(root, { recursive: true, force: true }));
  assert.throws(() => resolveGitRepository(repository, storage), /detached HEAD|targetBranch/i);
  assert.equal(resolveGitRepository(repository, storage, 'feature/caller').deliveryTarget?.branch, 'feature/caller');
  assert.throws(() => resolveGitRepository(repository, storage, 'missing'), /does not exist/i);
});

test('new dispatch creates its worktree while final integration validation holds the mesh lock', { skip: process.platform === 'win32' }, async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'agent-bridge-dispatch-during-merge-'));
  const repository = path.join(root, 'repo'); const storage = path.join(root, 'ledger'); initRepo(repository);
  const store = new TaskStore(storage);
  const detector = new AgentDetector();
  const dispatcher = new AsyncDispatcher(store, new ActiveAgentResolver(detector));
  const lock = new MeshFileLock(meshMergeLockPath(storage)); const release = await lock.acquire(); assert.ok(release);
  t.after(() => { release(); store.dispose(); fs.rmSync(root, { recursive: true, force: true }); });
  const result = await Promise.race([
    dispatcher.dispatchTask({ targetAgent: 'claude_code', title: 'parallel dispatch', prompt: 'start independent task', workspaceRoot: repository }),
    new Promise<never>((_, reject) => { const timer = setTimeout(() => reject(new Error('dispatch blocked on integration lock')), 3_000); timer.unref(); }),
  ]);
  const created = store.getTask(result.threadId)!;
  assert.ok(created.worktree?.path);
  assert.notEqual(path.resolve(created.worktree!.path), path.resolve(repository));
  assert.equal(fs.existsSync(created.worktree!.path), true);
  release();
});

test('non-Git source paths fail instead of dispatching in a shared directory', async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'agent-bridge-no-git-'));
  fs.writeFileSync(path.join(root, '.git'), 'invalid git directory marker');
  const store = new TaskStore(path.join(root, 'ledger'));
  const detector = new AgentDetector();
  const dispatcher = new AsyncDispatcher(store, new ActiveAgentResolver(detector));
  t.after(() => { store.dispose(); fs.rmSync(root, { recursive: true, force: true }); });
  await assert.rejects(dispatcher.dispatchTask({ targetAgent: 'claude_code', title: 'Must fail', prompt: 'do work', workspaceRoot: root }), /Git|repository|HEAD/i);
  await assert.rejects(dispatcher.dispatchTask({ targetAgent: 'claude_code', title: 'Old API', prompt: 'do work', workspacePath: root } as any), /workspacePath is not supported/);
  await assert.rejects(dispatcher.dispatchTask({ targetAgent: 'claude_code', title: 'Missing', prompt: 'do work' }), /WORKSPACE_REQUIRED/);
  assert.strictEqual(store.getAllTasks().length, 0);
});

test('local merge state, not MR metadata, controls preservation and deletion', async () => {
  const storage = fs.mkdtempSync(path.join(os.tmpdir(), 'agent-bridge-merge-gate-'));
  const store = new TaskStore(storage);
  const control = new TaskControlService(store);
  try {
    const thread = makeThread({ worktree: {
      path: path.join(storage, 'worktree'), mainPath: path.join(storage, 'repo'), repositoryPath: path.join(storage, 'repo'),
      commonDir: path.join(storage, 'repo', '.git'), targetRef: 'refs/heads/mesh/integration/test', taskBranch: 'mesh/task/thread_merge_gate',
      branch: 'mesh/task/thread_merge_gate', baseCommit: 'base', headCommit: 'approved', approvedCommit: 'approved',
      integration: { phase: 'ready', updatedAt: new Date().toISOString() }, mergePending: true,
    } });
    thread.workspace.executionPath = thread.worktree!.path;
    fs.mkdirSync(thread.worktree!.path);
    const output = path.join(thread.worktree!.path, 'unmerged.txt');
    fs.writeFileSync(output, 'retained output');
    store.upsertTask(thread);
    assert.deepStrictEqual(pendingMerges(store.getAllTasks()).map((task) => task.threadId), ['thread_merge_gate']);
    store.recordMergeRequest('thread_merge_gate', {
      url: 'https://example.test/mr/1', branch: 'mesh/integration/test', commit: 'approved', remote: 'origin',
      status: 'synced', summary: 'remote record only', updatedAt: new Date().toISOString(), by: 'codex',
    });
    assert.strictEqual(pendingMerges(store.getAllTasks()).length, 1, 'an MR URL cannot claim that local integration succeeded');
    const deleted = await control.deleteTask('thread_merge_gate', 'cleanup', 'test', false);
    assert.strictEqual(deleted.status, 'DELETED');
    assert.match(deleted.message, /retained/i);
    assert.strictEqual(fs.readFileSync(output, 'utf8'), 'retained output');
    assert.strictEqual(store.getTask('thread_merge_gate'), undefined);
  } finally {
    store.dispose();
    fs.rmSync(storage, { recursive: true, force: true });
  }
});

test('plan dispatch reserves one attempt, fixes its target, and ordinary dispatch ignores planRef', async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-plan-dispatch-'));
  const repository = path.join(root, 'repo'); const storage = path.join(root, 'ledger'); initRepo(repository);
  const store = new TaskStore(storage); const dispatcher = new AsyncDispatcher(store, new ActiveAgentResolver(new AgentDetector()));
  t.after(() => { store.dispose(); fs.rmSync(root, { recursive: true, force: true, maxRetries: 20, retryDelay: 50 }); });
  const ref = { planId: 'p', nodeId: 'n', attemptNo: 1, intentId: 'i' };
  const params = { targetAgent: 'claude_code' as const, initiatorAgent: 'codex' as const, title: 'plan', prompt: 'work', workspaceRoot: repository };
  assert.equal(dispatcher.reconcilePlanDispatch(ref).state, 'no_side_effects');
  const first = await dispatcher.dispatchPlanTask(params, ref);
  assert.equal(first.state, 'created');
  const again = await dispatcher.dispatchPlanTask(params, ref);
  assert.equal(again.state, 'created');
  if (first.state !== 'created' || again.state !== 'created') throw new Error('missing task');
  assert.equal(again.threadId, first.threadId);
  assert.deepEqual(first.task.planRef, ref);
  assert.equal(first.task.worktree?.deliveryTarget?.ref, 'refs/heads/feature/caller');
  assert.equal(dispatcher.reconcilePlanDispatch({ ...ref, intentId: 'other' }).state, 'unknown');
  const ordinary = await dispatcher.dispatchTask({ ...params, planRef: ref } as typeof params);
  assert.equal(store.getTask(ordinary.threadId)?.planRef, undefined);
  assert.equal(store.getTask(ordinary.threadId)?.reviewFlow, 'dedicated');
});

test('plan dispatch reconciliation keeps evidence across worktree, ledger and bootstrap failure windows', async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-plan-faults-'));
  const repository = path.join(root, 'repo'); const storage = path.join(root, 'ledger'); initRepo(repository);
  const store = new TaskStore(storage); const dispatcher = new AsyncDispatcher(store, new ActiveAgentResolver(new AgentDetector()));
  const upsert = store.upsertTask.bind(store);
  t.after(() => { store.upsertTask = upsert; store.dispose(); fs.rmSync(root, { recursive: true, force: true, maxRetries: 20, retryDelay: 50 }); });
  const params = { targetAgent: 'claude_code' as const, initiatorAgent: 'codex' as const, title: 'plan', prompt: 'work', workspaceRoot: repository };
  const ref = (nodeId: string) => ({ planId: 'p', nodeId, attemptNo: 1, intentId: 'i' });
  store.upsertTask = (() => { throw new Error('before ledger'); }) as typeof store.upsertTask;
  await assert.rejects(dispatcher.dispatchPlanTask(params, ref('worktree')), /before ledger/);
  const orphan = dispatcher.reconcilePlanDispatch(ref('worktree'));
  assert.equal(orphan.state, 'unknown');
  const replay = await dispatcher.dispatchPlanTask(params, ref('worktree'));
  assert.deepEqual(replay, orphan);
  store.upsertTask = ((task) => { upsert(task); throw new Error('after ledger'); }) as typeof store.upsertTask;
  await assert.rejects(dispatcher.dispatchPlanTask(params, ref('ledger')), /after ledger/);
  assert.equal(dispatcher.reconcilePlanDispatch(ref('ledger')).state, 'created');
  store.upsertTask = ((task) => { upsert(task); fs.mkdirSync(path.join(task.artifactDir!, 'bootstrap', `${task.threadId}.json`)); }) as typeof store.upsertTask;
  await assert.rejects(dispatcher.dispatchPlanTask(params, ref('bootstrap')), /bootstrap token/);
  const failed = dispatcher.reconcilePlanDispatch(ref('bootstrap'));
  assert.equal(failed.state, 'created');
  if (failed.state === 'created') { assert.equal(failed.task.status, 'failed'); assert.equal(failed.task.failure?.stage, 'bootstrap'); }
});

test('plan reservation reports active ownership and fails closed after owner loss or corrupted evidence', (t) => {
  const { PlanDispatchJournal } = require('../bridge/plan-dispatch-journal') as typeof import('../bridge/plan-dispatch-journal');
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-plan-journal-'));
  const store = new TaskStore(path.join(root, 'ledger')); const journal = new PlanDispatchJournal(path.join(root, 'ledger'), store);
  t.after(() => { store.dispose(); fs.rmSync(root, { recursive: true, force: true }); });
  const planRef = { planId: 'p', nodeId: 'n', attemptNo: 1, intentId: 'i' };
  assert.equal(journal.reserve({ version: 1, planRef, threadId: 'thread_reserved', workspaceRoot: root, commonDir: root, deliveryRef: 'refs/heads/main', deliveryRepositoryPath: root }), true);
  assert.equal(journal.reconcile(planRef).state, 'in_progress');
  assert.equal(journal.reserve({ version: 1, planRef, threadId: 'thread_other', workspaceRoot: root, commonDir: root, deliveryRef: 'refs/heads/main', deliveryRepositoryPath: root }), false);
  journal.end(planRef);
  assert.equal(journal.reconcile(planRef).state, 'unknown');
});

test('plan replay bypasses new-task capacity and model approval while retaining binding checks', async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-plan-replay-'));
  const repository = path.join(root, 'repo'); const storage = path.join(root, 'ledger'); initRepo(repository);
  git(repository, 'branch', 'other');
  const store = new TaskStore(storage); const dispatcher = new AsyncDispatcher(store, new ActiveAgentResolver(new AgentDetector()));
  const originalCapacity = store.canAcceptTask.bind(store);
  t.after(() => { store.canAcceptTask = originalCapacity; store.dispose(); fs.rmSync(root, { recursive: true, force: true, maxRetries: 20, retryDelay: 50 }); });
  let approvals = 0;
  dispatcher.setModelApprovalHandler(async request => { approvals++; return { id: request.id, status: 'approved', at: new Date().toISOString(), by: 'user' }; });
  const ref = { planId: 'p', nodeId: 'replay', attemptNo: 1, intentId: 'i' };
  const params = { targetAgent: 'claude_code' as const, initiatorAgent: 'codex' as const, title: 'plan', prompt: 'work', workspaceRoot: repository, model: 'explicit-test-model', modelRequestedByUser: true };
  const first = await dispatcher.dispatchPlanTask(params, ref);
  assert.equal(first.state, 'created'); assert.equal(approvals, 1);
  store.canAcceptTask = () => false;
  const replay = await dispatcher.dispatchPlanTask(params, ref);
  assert.equal(replay.state, 'created');
  if (first.state === 'created' && replay.state === 'created') assert.equal(replay.threadId, first.threadId);
  assert.equal(approvals, 1); assert.equal(store.getAllTasks().length, 1);
  await assert.rejects(dispatcher.dispatchPlanTask({ ...params, targetBranch: 'other' }, ref), /workspace or delivery target/);
  await assert.rejects(dispatcher.dispatchPlanTask({ ...params, model: undefined }, { ...ref, nodeId: 'new' }), /ledger is full/);
});

test('plan pre-Git failure persists a no-side-effects proof, but uncertain Git writes remain unknown', async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-plan-prewrite-'));
  const repository = path.join(root, 'repo'); const storage = path.join(root, 'ledger'); initRepo(repository);
  const store = new TaskStore(storage); const dispatcher = new AsyncDispatcher(store, new ActiveAgentResolver(new AgentDetector()));
  const gitModule = require('../bridge/git-worktree') as typeof import('../bridge/git-worktree');
  const originalCreate = gitModule.createTaskWorktree;
  t.after(() => { gitModule.createTaskWorktree = originalCreate; store.dispose(); fs.rmSync(root, { recursive: true, force: true, maxRetries: 20, retryDelay: 50 }); });
  const params = { targetAgent: 'claude_code' as const, initiatorAgent: 'codex' as const, title: 'plan', prompt: 'work', workspaceRoot: repository };
  const ref = { planId: 'p', nodeId: 'prewrite', attemptNo: 1, intentId: 'i' };
  const beforeWorktrees = git(repository, 'worktree', 'list', '--porcelain');
  const beforeRefs = git(repository, 'for-each-ref', '--format=%(refname)', 'refs/heads/mesh/task');
  gitModule.createTaskWorktree = (() => { throw new Error('injected before Git'); }) as typeof originalCreate;
  await assert.rejects(dispatcher.dispatchPlanTask(params, ref), /injected before Git/);
  assert.equal(dispatcher.reconcilePlanDispatch(ref).state, 'no_side_effects');
  assert.equal(fs.readdirSync(path.join(storage, 'tasks')).length, 0);
  assert.equal(git(repository, 'worktree', 'list', '--porcelain'), beforeWorktrees);
  assert.equal(git(repository, 'for-each-ref', '--format=%(refname)', 'refs/heads/mesh/task'), beforeRefs);
  assert.equal(store.getAllTasks().length, 0);
  const reopened = new TaskStore(storage);
  try { assert.equal(new AsyncDispatcher(reopened, new ActiveAgentResolver(new AgentDetector())).reconcilePlanDispatch(ref).state, 'no_side_effects'); }
  finally { reopened.dispose(); }
  const journalDir = path.join(storage, 'plan-dispatches');
  const journalName = fs.readdirSync(journalDir).find(name => name.endsWith('.no-side-effects'))!;
  const interrupted = path.join(journalDir, `${journalName}.incomplete.tmp`);
  fs.writeFileSync(interrupted, 'partial');
  assert.equal(dispatcher.reconcilePlanDispatch(ref).state, 'unknown');
  fs.unlinkSync(interrupted);
  const replay = await dispatcher.dispatchPlanTask(params, ref);
  assert.equal(replay.state, 'no_side_effects');
  let leftoverBranch = '';
  gitModule.createTaskWorktree = ((_repo, threadId) => {
    leftoverBranch = `mesh/task/${threadId}`;
    git(repository, 'branch', leftoverBranch);
    throw new Error('injected residual ref');
  }) as typeof originalCreate;
  const residual = { ...ref, nodeId: 'residual' };
  await assert.rejects(dispatcher.dispatchPlanTask(params, residual), /injected residual ref/);
  assert.equal(dispatcher.reconcilePlanDispatch(residual).state, 'unknown');
  assert.equal(git(repository, 'show-ref', '--verify', '--quiet', `refs/heads/${leftoverBranch}`), '');
  gitModule.createTaskWorktree = ((_repo, _thread, _storage, artifact) => {
    fs.writeFileSync(path.join(artifact!, 'unexpected'), 'retain');
    throw new Error('injected uncleanable artifact');
  }) as typeof originalCreate;
  const uncleanable = { ...ref, nodeId: 'uncleanable' };
  await assert.rejects(dispatcher.dispatchPlanTask(params, uncleanable), /injected uncleanable artifact/);
  assert.equal(dispatcher.reconcilePlanDispatch(uncleanable).state, 'unknown');
  gitModule.createTaskWorktree = ((_repo, _thread, _storage, _artifact, beforeGitWrite) => { beforeGitWrite?.(); throw new Error('unknown Git exit'); }) as typeof originalCreate;
  const uncertain = { ...ref, nodeId: 'uncertain' };
  await assert.rejects(dispatcher.dispatchPlanTask(params, uncertain), /unknown Git exit/);
  assert.equal(dispatcher.reconcilePlanDispatch(uncertain).state, 'unknown');
});

test('plan reconciliation rejects duplicate or mismatched ledger filenames without breaking legacy rows', async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-plan-duplicate-'));
  const repository = path.join(root, 'repo'); const storage = path.join(root, 'ledger'); initRepo(repository);
  const store = new TaskStore(storage); const dispatcher = new AsyncDispatcher(store, new ActiveAgentResolver(new AgentDetector()));
  t.after(() => { store.dispose(); fs.rmSync(root, { recursive: true, force: true, maxRetries: 20, retryDelay: 50 }); });
  const params = { targetAgent: 'claude_code' as const, initiatorAgent: 'codex' as const, title: 'plan', prompt: 'work', workspaceRoot: repository };
  await dispatcher.dispatchTask(params); // A valid pre-plan row has no planRef.
  const ref = { planId: 'p', nodeId: 'duplicate', attemptNo: 1, intentId: 'i' };
  const result = await dispatcher.dispatchPlanTask(params, ref);
  assert.equal(result.state, 'created');
  if (result.state !== 'created') throw new Error('missing task');
  const dir = path.join(storage, 'threads'); const duplicate = path.join(dir, 'duplicate.json');
  fs.copyFileSync(path.join(dir, `${result.threadId}.json`), duplicate);
  assert.equal(dispatcher.reconcilePlanDispatch(ref).state, 'unknown');
  fs.unlinkSync(duplicate);
  assert.equal(dispatcher.reconcilePlanDispatch(ref).state, 'created');
});

test('missing plan reservation cannot replay an existing task or incomplete ledger as a new dispatch', async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-plan-missing-reservation-'));
  const repository = path.join(root, 'repo'); const storage = path.join(root, 'ledger'); initRepo(repository);
  const store = new TaskStore(storage);
  const dispatcher = new AsyncDispatcher(store, new ActiveAgentResolver(new AgentDetector()));
  let reopened: TaskStore | undefined;
  t.after(() => { reopened?.dispose(); store.dispose(); fs.rmSync(root, { recursive: true, force: true, maxRetries: 20, retryDelay: 50 }); });
  const ref = { planId: 'p', nodeId: 'missing-reservation', attemptNo: 1, intentId: 'i' };
  const params = { targetAgent: 'claude_code' as const, initiatorAgent: 'codex' as const, title: 'plan', prompt: 'work', workspaceRoot: repository, model: 'explicit-test-model', modelRequestedByUser: true };
  let approvals = 0;
  const approval = async (request: import('../bridge/model-approval').ModelApprovalRequest) => {
    approvals++; return { id: request.id, status: 'approved' as const, at: new Date().toISOString(), by: 'user' };
  };
  dispatcher.setModelApprovalHandler(approval);
  const first = await dispatcher.dispatchPlanTask(params, ref);
  assert.equal(first.state, 'created');
  if (first.state !== 'created') throw new Error('missing task');
  const journalDir = path.join(storage, 'plan-dispatches');
  const reservation = fs.readdirSync(journalDir).find(name => name.endsWith('.json'))!;
  fs.unlinkSync(path.join(journalDir, reservation));
  store.dispose();
  reopened = new TaskStore(storage);
  const fresh = new AsyncDispatcher(reopened, new ActiveAgentResolver(new AgentDetector()));
  fresh.setModelApprovalHandler(approval);
  const rows = fs.readdirSync(path.join(storage, 'threads')).sort();
  const refs = git(repository, 'for-each-ref', '--format=%(refname)', 'refs/heads/mesh/task');
  const worktrees = git(repository, 'worktree', 'list', '--porcelain');
  const tasks = fs.readdirSync(path.join(storage, 'tasks')).sort();
  const bootstrapDir = path.join(first.task.artifactDir!, 'bootstrap');
  const credentials = fs.readdirSync(bootstrapDir).sort().map(name => [name, fs.readFileSync(path.join(bootstrapDir, name), 'utf8')]);
  assert.deepEqual(fresh.reconcilePlanDispatch(ref), { state: 'unknown', reason: 'Task exists without its reservation' });
  const result = await fresh.dispatchPlanTask(params, ref);
  assert.deepEqual(result, { state: 'unknown', reason: 'Task exists without its reservation' });
  assert.equal(approvals, 1);
  assert.deepEqual(fs.readdirSync(path.join(storage, 'threads')).sort(), rows);
  assert.deepEqual(fs.readdirSync(path.join(storage, 'tasks')).sort(), tasks);
  assert.equal(git(repository, 'for-each-ref', '--format=%(refname)', 'refs/heads/mesh/task'), refs);
  assert.equal(git(repository, 'worktree', 'list', '--porcelain'), worktrees);
  assert.deepEqual(fs.readdirSync(bootstrapDir).sort().map(name => [name, fs.readFileSync(path.join(bootstrapDir, name), 'utf8')]), credentials);
  assert.equal(fs.existsSync(path.join(journalDir, reservation)), false);

  // An unreadable row is not proof that any other attempt is absent, even
  // though TaskStore's ordinary view deliberately skips corrupt files.
  const broken = path.join(storage, 'threads', 'broken.json');
  fs.writeFileSync(broken, '{');
  const unrelated = { ...ref, nodeId: 'other' };
  assert.equal((await fresh.dispatchPlanTask(params, unrelated)).state, 'unknown');
  assert.equal(approvals, 1);
  assert.equal(fs.readdirSync(path.join(storage, 'threads')).length, rows.length + 1);
  assert.equal(git(repository, 'for-each-ref', '--format=%(refname)', 'refs/heads/mesh/task'), refs);
  assert.equal(git(repository, 'worktree', 'list', '--porcelain'), worktrees);
});

test('concurrent new plan dispatches retain exclusive reservation', async (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-plan-concurrent-'));
  const repository = path.join(root, 'repo'); const storage = path.join(root, 'ledger'); initRepo(repository);
  const store = new TaskStore(storage); const dispatcher = new AsyncDispatcher(store, new ActiveAgentResolver(new AgentDetector()));
  t.after(() => { store.dispose(); fs.rmSync(root, { recursive: true, force: true, maxRetries: 20, retryDelay: 50 }); });
  let entered = 0; let release!: () => void; let both!: () => void;
  const gate = new Promise<void>(resolve => { release = resolve; });
  const bothEntered = new Promise<void>(resolve => { both = resolve; });
  dispatcher.setModelApprovalHandler(async request => {
    if (++entered === 2) both();
    await gate;
    return { id: request.id, status: 'approved', at: new Date().toISOString(), by: 'user' };
  });
  const ref = { planId: 'p', nodeId: 'concurrent', attemptNo: 1, intentId: 'i' };
  const params = { targetAgent: 'claude_code' as const, initiatorAgent: 'codex' as const, title: 'plan', prompt: 'work', workspaceRoot: repository, model: 'explicit-test-model', modelRequestedByUser: true };
  const first = dispatcher.dispatchPlanTask(params, ref); const second = dispatcher.dispatchPlanTask(params, ref);
  await bothEntered; release();
  const results = await Promise.all([first, second]);
  assert.ok(results.every(result => result.state === 'created' || result.state === 'in_progress'));
  const final = dispatcher.reconcilePlanDispatch(ref);
  assert.equal(final.state, 'created'); assert.equal(store.getAllTasks().length, 1);
  assert.equal(git(repository, 'for-each-ref', '--format=%(refname)', 'refs/heads/mesh/task').split(/\r?\n/).length, 1);
});
