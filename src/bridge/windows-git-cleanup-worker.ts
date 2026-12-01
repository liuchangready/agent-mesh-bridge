import * as fs from 'fs';
import * as path from 'path';
import { gitOutput } from './git-worktree';
import { taskValidationDir } from './round-log';
import { isIsolatedTaskWorktree, type WorktreeInfo } from './types';

interface CleanupRequest {
  threadId: string;
  storageDir: string;
  artifactDir?: string;
  worktree: WorktreeInfo;
  resolutions: string[];
}

function samePath(left: string, right: string): boolean {
  const a = path.resolve(left); const b = path.resolve(right);
  return process.platform === 'win32' ? a.toLowerCase() === b.toLowerCase() : a === b;
}

function removeResolution(request: CleanupRequest, repo: string, resolution: string): void {
  const resolved = path.resolve(resolution);
  const roots = [
    ...(request.artifactDir ? [path.resolve(taskValidationDir(request.artifactDir))] : []),
    path.resolve(request.storageDir, 'merge-worktrees'),
  ];
  const root = roots.find(candidate => samePath(path.dirname(resolved), candidate) && path.basename(resolved).startsWith(`${request.threadId}-`));
  if (!path.isAbsolute(resolution) || !root || samePath(resolved, root) ||
      (fs.existsSync(resolved) && fs.lstatSync(resolved).isSymbolicLink())) {
    throw new Error(`Merge resolution path is not a verified task-owned child: ${resolved}`);
  }
  if (fs.existsSync(root) && fs.existsSync(resolved) && !samePath(fs.realpathSync(path.dirname(resolved)), fs.realpathSync(root))) {
    throw new Error(`Merge resolution path escapes its task-owned directory: ${resolved}`);
  }
  const registered = gitOutput(repo, ['worktree', 'list', '--porcelain']).split(/\r?\n/)
    .some(line => line.startsWith('worktree ') && samePath(line.slice(9), resolved));
  if (registered) gitOutput(repo, ['worktree', 'remove', '--force', resolved]);
  if (fs.existsSync(resolved)) throw new Error(`Could not remove merge resolution workspace ${resolved}.`);
}

function ensureRefAbsent(repo: string, ref: string): void {
  const value = gitOutput(repo, ['for-each-ref', '--format=%(refname)', ref]).trim();
  if (value) throw new Error(`Cleanup left task-owned Git ref ${value}.`);
}

function main(): void {
  const request = JSON.parse(process.argv[2] || '') as CleanupRequest;
  const worktree = request?.worktree;
  if (!request?.threadId || !request.storageDir || !worktree || !isIsolatedTaskWorktree(worktree) ||
      !worktree.taskBranch || worktree.taskBranch !== `mesh/task/${request.threadId}` ||
      (worktree.repositoryPath || worktree.mainPath) !== worktree.mainPath || !Array.isArray(request.resolutions)) {
    throw new Error('Protected Git cleanup worker refused an incomplete or mismatched task worktree identity.');
  }
  const repo = worktree.repositoryPath || worktree.mainPath;
  for (const resolution of request.resolutions) removeResolution(request, repo, resolution);

  const taskId = request.threadId;
  for (const namespace of ['candidates', 'resolutions']) gitOutput(repo, ['update-ref', '-d', `refs/mesh/${namespace}/${taskId}`]);
  const registered = gitOutput(repo, ['worktree', 'list', '--porcelain']).split(/\r?\n/)
    .some(line => line.startsWith('worktree ') && samePath(line.slice(9), worktree.path));
  if (registered || fs.existsSync(worktree.path)) gitOutput(repo, ['worktree', 'remove', '--force', worktree.path]);
  const branch = gitOutput(repo, ['for-each-ref', '--format=%(refname)', `refs/heads/${worktree.taskBranch}`]).trim();
  if (branch) gitOutput(repo, ['branch', '-D', worktree.taskBranch]);

  if (fs.existsSync(worktree.path)) throw new Error('The Git task worktree still exists after protected cleanup.');
  const remainingWorktree = gitOutput(repo, ['worktree', 'list', '--porcelain']).split(/\r?\n/)
    .some(line => line.startsWith('worktree ') && samePath(line.slice(9), worktree.path));
  if (remainingWorktree) throw new Error('Git still registers the task worktree after protected cleanup.');
  ensureRefAbsent(repo, `refs/heads/${worktree.taskBranch}`);
  ensureRefAbsent(repo, `refs/mesh/candidates/${taskId}`);
  ensureRefAbsent(repo, `refs/mesh/resolutions/${taskId}`);
  process.stdout.write(JSON.stringify({ threadId: request.threadId, removedWorktree: worktree.path, removedBranch: worktree.taskBranch }) + '\n');
}

try { main(); }
catch (error) { console.error((error as Error)?.stack || String(error)); process.exitCode = 1; }
