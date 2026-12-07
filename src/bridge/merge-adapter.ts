import * as crypto from 'crypto';
import type { ChildProcess } from 'child_process';
import { DelegationThread, FailureStage } from './types';
import { TaskStore } from './task-store';
import { MergeCoordinator, MergeFailureReview, RepositoryReleaseUnconfirmed } from './merge-coordinator';
import { MeshFileLock } from './mesh-file-lock';

export type LandedRunEvidence = NonNullable<Awaited<ReturnType<MergeCoordinator['getLandedRunEvidence']>>>;

export type MergePhaseResult =
  | { ok: true; recoveryPending?: 'stash_metadata' | 'landing_transaction'; landedEvidence?: LandedRunEvidence }
  | { ok: false; code: string; reason: string; stage?: FailureStage; transient?: boolean; mergeReview?: MergeFailureReview; repositoryReleaseUnconfirmed?: RepositoryReleaseUnconfirmed };

/** Invokes Git delivery and captures its result; run ownership and settlement stay with the controller. */
export class MergeAdapter {
  constructor(
    private readonly taskStore: TaskStore,
    private readonly mergeCoordinator: MergeCoordinator,
    private readonly transitionTask: (id: string, change: (thread: DelegationThread) => void) => Promise<DelegationThread>,
  ) {}

  /**
   * Adapter for phase: merge
   */
  public async executeMergeAdapter(
    threadId: string,
    runId: string,
    purpose?: 'bootstrap' | 'merge_resolution',
    onChildPid?: (pid: number | undefined, childProcess?: ChildProcess, childBirthId?: string) => void | Promise<void>,
    mergeRelease?: () => void,
    identity?: { operationId?: string; generation?: number; round?: number },
    runMergeLock?: MeshFileLock,
  ): Promise<MergePhaseResult> {
    this.taskStore.ensureUpToDate();
    const thread = this.taskStore.getTask(threadId);
    if (!thread) return { ok: false, code: 'NOT_FOUND', reason: 'Task not found' };

    // Pre-spawn invalidation check
    if (thread.execution?.version === 2 && identity) {
      if (
        !thread.execution?.run ||
        thread.execution.run.id !== runId ||
        thread.execution.run.state === 'stopping' ||
        thread.execution.run.unconfirmed ||
        thread.status === 'paused' ||
        thread.status === 'completed' ||
        thread.status === 'failed' ||
        Boolean(thread.cleanup) ||
        (identity?.generation !== undefined && thread.execution.generation !== identity.generation) ||
        (identity?.operationId !== undefined && thread.execution.operationId !== identity.operationId) ||
        (identity?.round !== undefined && thread.execution.round !== identity.round)
      ) {
        return {
          ok: false,
          code: 'INVALIDATED_BEFORE_SPAWN',
          reason: thread.cleanup
            ? `Task reserved for cleanup (${thread.cleanup.action})`
            : thread.status === 'paused'
              ? 'Task was paused before spawn'
              : 'Execution identity invalidated before spawn',
        };
      }
    }

    try {
      const mergeResult = await this.mergeCoordinator.mergeApprovedAttempt(threadId, onChildPid, mergeRelease, false, runMergeLock);
      if (mergeResult.repositoryReleaseUnconfirmed) {
        return { ok: false, code: 'REPOSITORY_LOCK_RELEASE_UNCONFIRMED', reason: mergeResult.message, stage: 'merge',
          repositoryReleaseUnconfirmed: mergeResult.repositoryReleaseUnconfirmed };
      }
      if (mergeResult.status === 'merged' || mergeResult.status === 'no_changes') {
        if (this.taskStore.getTask(threadId)?.worktree?.integration?.stashRecoveryPending) {
          return { ok: true, recoveryPending: 'stash_metadata' };
        }
        return { ok: true };
      }

      if (mergeResult.review) {
        return { ok: false, code: mergeResult.status.toUpperCase(), reason: mergeResult.message, stage: 'merge', mergeReview: mergeResult.review };
      }
      if (mergeResult.status === 'stale' || mergeResult.status === 'conflict') {
        return {
          ok: false,
          code: 'CAS_CONFLICT',
          reason: mergeResult.message || 'Target advanced or conflict detected',
          stage: 'merge',
          transient: true,
        };
      }

      return {
        ok: false,
        code: mergeResult.status.toUpperCase(),
        reason: mergeResult.message || `Merge failed with status ${mergeResult.status}`,
        stage: 'merge',
        transient: false,
      };
    } catch (err: any) {
      const pending = this.mergeCoordinator.pendingRepositoryRelease?.(threadId);
      if (pending?.identity?.runId === runId &&
          pending.identity.operationId === (identity?.operationId || thread.execution?.operationId) &&
          pending.identity.generation === (identity?.generation ?? thread.execution?.generation) &&
          pending.identity.round === (identity?.round ?? thread.execution?.round)) {
        return { ok: false, code: 'REPOSITORY_LOCK_RELEASE_UNCONFIRMED', reason: pending.reason, stage: 'merge',
          repositoryReleaseUnconfirmed: pending };
      }
      const hasPendingStashJournal = this.mergeCoordinator.hasPendingStashCleanupJournal(threadId);
      const stashRecovery = hasPendingStashJournal
        ? this.mergeCoordinator.getLandedPendingStashRecovery(threadId)
        : undefined;
      if (hasPendingStashJournal && !stashRecovery) {
        return {
          ok: false, code: 'STASH_RECOVERY_JOURNAL_UNVERIFIED',
          reason: `A durable stash cleanup journal remains pending, but its landed commit and pinned target could not be verified. Cause: ${err?.message || String(err)}`,
          stage: 'merge', transient: false,
        };
      }
      if (stashRecovery) {
        const expectedOperationId = identity?.operationId || thread.execution?.operationId;
        const expectedGeneration = identity?.generation ?? thread.execution?.generation;
        const expectedRound = identity?.round ?? thread.execution?.round;
        const pinnedTarget = thread.worktree?.deliveryTarget;
        const transactionIdentity = stashRecovery.executionIdentity;
        const transactionMatchesRun = thread.execution?.version !== 2 || Boolean(
          transactionIdentity && transactionIdentity.runId === runId &&
          transactionIdentity.operationId === expectedOperationId &&
          transactionIdentity.generation === expectedGeneration &&
          transactionIdentity.round === expectedRound,
        );
        if (thread.execution?.version === 2 && expectedOperationId && expectedGeneration !== undefined &&
            expectedRound !== undefined && pinnedTarget?.ref === stashRecovery.targetRef && transactionMatchesRun) {
          const hasLandingStash = Boolean(stashRecovery.stashSha);
          const latest = this.taskStore.reloadTask(threadId);
          const interrupted = Boolean(latest && (
            latest.status === 'paused' || latest.cleanup || latest.execution?.run?.id !== runId ||
            latest.execution.run.state === 'stopping' || latest.execution.run.unconfirmed
          ));
          if (interrupted) {
            // A pause/delete owns the state transition now. Record the exact
            // landed/stash recovery facts without changing its status, cleanup
            // intent, or run identity; the matching native Job exit receipt is
            // still required before a later resume may recover the worktree.
            if (latest && latest.status === 'paused' && !latest.cleanup &&
                latest.execution?.run?.id === runId && latest.execution.operationId === expectedOperationId &&
                latest.execution.generation === expectedGeneration && latest.execution.round === expectedRound) {
              try {
                await this.transitionTask(threadId, (current) => {
                  const control = current.execution;
                  if (control?.version !== 2 || control.run?.id !== runId ||
                      control.operationId !== expectedOperationId || control.generation !== expectedGeneration ||
                      control.round !== expectedRound || current.status !== 'paused' || current.cleanup) {
                    throw new Error('Pause identity changed while preserving landed stash recovery evidence.');
                  }
                  const pendingMessage = `Stash metadata cleanup remains pending (${stashRecovery.phase}): ${stashRecovery.error}`;
                  current.worktree!.integration = {
                    ...current.worktree!.integration, phase: 'blocked', sourceCommit: stashRecovery.sourceCommit,
                    candidateCommit: stashRecovery.candidateCommit, targetOldCommit: stashRecovery.targetOldCommit,
                    targetCommit: stashRecovery.targetCommit, targetPath: stashRecovery.checkoutPath,
                    mergedCommit: stashRecovery.candidateCommit, stashRecoveryPending: true,
                    stashRecoveryLockHeld: stashRecovery.stashRecoveryLockHeld,
                    stashRestore: { status: 'stash_cleanup_uncertain', sha: stashRecovery.stashSha, error: pendingMessage },
                    error: pendingMessage, updatedAt: new Date().toISOString(),
                  };
                  current.summary.lastOutputSnippet = pendingMessage;
                });
              } catch (recordError) {
                return { ok: false, code: 'STASH_RECOVERY_LEDGER_PENDING',
                  reason: `Pause intent was preserved, but landed stash recovery evidence remains only in its transaction journal: ${(recordError as Error).message}`,
                  stage: 'merge', transient: false };
              }
            }
            return { ok: false, code: 'MERGE_INTERRUPTED_STASH_RECOVERY_PENDING',
              reason: 'The merge was interrupted by pause, deletion, or run invalidation. Its landed target and stash transaction are retained for exact-identity recovery after Job exit confirmation.',
              stage: 'merge', transient: false };
          }
          try {
            await this.transitionTask(threadId, (current) => {
              const control = current.execution;
              if (control?.version !== 2 || control.phase !== 'merge' || control.operationId !== expectedOperationId ||
                  control.generation !== expectedGeneration || control.round !== expectedRound || control.run?.id !== runId ||
                  control.run.state === 'stopping' || control.run.unconfirmed || current.status !== 'merging' || current.cleanup ||
                  current.worktree?.approvedCommit !== stashRecovery.sourceCommit ||
                  current.worktree.deliveryTarget?.ref !== pinnedTarget.ref ||
                  current.worktree.deliveryTarget.branch !== pinnedTarget.branch ||
                  current.worktree.deliveryTarget.repositoryPath !== pinnedTarget.repositoryPath ||
                  current.worktree.deliveryTarget.ref !== stashRecovery.targetRef) {
                throw new Error('The V2 merge identity or pinned delivery target changed before stash recovery was recorded.');
              }
              const pendingMessage = `${hasLandingStash ? 'Stash metadata cleanup' : 'Landed merge transaction'} remains pending (${stashRecovery.phase}): ${stashRecovery.error}`;
              current.worktree.integration = {
                ...current.worktree.integration, phase: 'blocked', sourceCommit: stashRecovery.sourceCommit,
                candidateCommit: stashRecovery.candidateCommit, targetOldCommit: stashRecovery.targetOldCommit,
                targetCommit: stashRecovery.targetCommit, targetPath: stashRecovery.checkoutPath,
                mergedCommit: stashRecovery.candidateCommit, stashRecoveryPending: hasLandingStash, landingRecoveryPending: !hasLandingStash,
                stashRecoveryLockHeld: stashRecovery.stashRecoveryLockHeld,
                stashRestore: { status: 'stash_cleanup_uncertain', sha: stashRecovery.stashSha, error: pendingMessage },
                error: pendingMessage, updatedAt: new Date().toISOString(),
              };
              const hasPendingEntry = (current.mergeHistory || []).some((entry) =>
                entry.phase === 'stash_cleanup' && entry.result === 'pending' && entry.candidateCommit === stashRecovery.candidateCommit);
              if (!hasPendingEntry) {
                current.mergeHistory = [...(current.mergeHistory || []), {
                  id: crypto.randomUUID(), number: (current.mergeHistory?.length || 0) + 1,
                  at: new Date().toISOString(), phase: 'stash_cleanup', result: 'pending',
                  error: pendingMessage, errorCode: 'STASH_CLEANUP_PENDING',
                }];
              }
              current.summary.lastOutputSnippet = pendingMessage;
            });
            return { ok: true, recoveryPending: hasLandingStash ? 'stash_metadata' : 'landing_transaction' };
          } catch (recordError: any) {
            return {
              ok: false, code: 'STASH_RECOVERY_LEDGER_PENDING',
              reason: `The landed commit is preserved, but stash recovery evidence could not be committed: ${(recordError as Error)?.message || recordError}`,
              stage: 'merge', transient: false,
            };
          }
        }
        return {
          ok: false, code: 'STASH_RECOVERY_IDENTITY_MISMATCH',
          reason: 'The durable stash cleanup journal is pending, but its V2 run or pinned delivery target could not be verified.',
          stage: 'merge', transient: false,
        };
      }
      const currentBeforeFallback = this.taskStore.reloadTask(threadId);
      const fallbackIdentityMatches = Boolean(currentBeforeFallback && currentBeforeFallback.execution?.version === 2 &&
        currentBeforeFallback.execution.run?.id === runId &&
        currentBeforeFallback.execution.operationId === (identity?.operationId || thread.execution?.operationId) &&
        currentBeforeFallback.execution.generation === (identity?.generation ?? thread.execution?.generation) &&
        currentBeforeFallback.execution.round === (identity?.round ?? thread.execution?.round) &&
        currentBeforeFallback.execution.phase === 'merge' && currentBeforeFallback.status === 'merging' &&
        currentBeforeFallback.execution.run.state !== 'stopping' && !currentBeforeFallback.execution.run.unconfirmed &&
        !currentBeforeFallback.cleanup);
      if (fallbackIdentityMatches) {
        const landedEvidence = await this.mergeCoordinator.getLandedRunEvidence(threadId, {
          runId, operationId: identity?.operationId || thread.execution?.operationId,
          generation: identity?.generation ?? thread.execution?.generation,
          round: identity?.round ?? thread.execution?.round,
        });
        if (landedEvidence) return { ok: true, landedEvidence };
      }
      return {
        ok: false,
        code: 'MERGE_ERROR',
        reason: (err as Error)?.message || String(err),
        stage: 'merge',
        transient: false,
      };
    }
  }

}
