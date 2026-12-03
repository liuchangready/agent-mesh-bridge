import { gitExecutable, spawnGitSync, verifyExactLocalBranchRef } from '../git-worktree';
import { DelegationThread } from '../types';
import { PlanRecord } from './types';

/** Verify the recorded delivery against the current pinned local target. */
export function verifyPlanDelivery(task: DelegationThread, plan: PlanRecord): boolean {
  const worktree = task.worktree; const target = worktree?.deliveryTarget; const integration = worktree?.integration;
  if (task.status !== 'completed' || !worktree || !target || target.ref !== plan.deliveryTarget || task.workspace.id !== plan.workspaceId || !['merged', 'no_changes'].includes(integration?.phase || '')) return false;
  verifyExactLocalBranchRef(target.repositoryPath, target.ref);
  const run = (args: string[]): string => { const result = spawnGitSync(gitExecutable(), target.repositoryPath, args); if (result.error || result.status !== 0) throw new Error('Git delivery proof unavailable'); return String(result.stdout).trim(); };
  const sha = /^[a-f0-9]{40,64}$/i;
  const targetCommit = run(['rev-parse', '--verify', `${target.ref}^{commit}`]); if (!sha.test(targetCommit)) return false;
  if (integration!.phase === 'merged') {
    const commit = integration!.mergedCommit;
    if (!commit || !sha.test(commit) || !worktree.approvedCommit || !sha.test(worktree.approvedCommit)) return false;
    run(['merge-base', '--is-ancestor', worktree.approvedCommit, commit]);
    run(['merge-base', '--is-ancestor', commit, targetCommit]);
    return true;
  }
  if (!worktree.baseCommit || !integration!.sourceCommit || !sha.test(worktree.baseCommit) || !sha.test(integration!.sourceCommit)) return false;
  run(['merge-base', '--is-ancestor', worktree.baseCommit, targetCommit]);
  return run(['rev-parse', `${worktree.baseCommit}^{tree}`]) === run(['rev-parse', `${integration!.sourceCommit}^{tree}`]);
}
