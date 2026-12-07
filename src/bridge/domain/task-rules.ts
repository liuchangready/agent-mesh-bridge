import type { DelegationRound, DelegationThread } from '../types';

/**
 * Validates whether a given string is a genuine session ID/UUID rather than an agent identifier or dummy value.
 */
export function isValidSessionId(sessionId?: string | null): boolean {
  if (!sessionId || typeof sessionId !== 'string') return false;
  const trimmed = sessionId.trim().toLowerCase();
  const invalidLiterals = [
    'claude',
    'claude_code',
    'antigravity',
    'agy',
    'codex',
    'deepseek_harness',
    'deepseek-harness',
    'deepseek',
    'dsh',
    'harness',
    'default',
    'null',
    'undefined',
    'none',
    'unknown',
  ];
  if (invalidLiterals.includes(trimmed)) {
    return false;
  }
  // Session IDs across Claude, Antigravity, and Codex are UUIDs or alphanumeric hashes of at least 8 characters
  if (trimmed.length < 8) {
    return false;
  }
  return true;
}

/**
 * Single-round-in-flight invariant.
 *
 * A delegation thread may have AT MOST ONE round in flight (`status: 'running'`)
 * at any time: the next round must never start before the previous one has been
 * finalized. Overlapping rounds used to make two agent processes drive the same
 * workspace concurrently (two Gradle builds corrupting each other's class files
 * and test results) and left duplicate round numbers in the ledger.
 */

/** Every round currently in flight, in ledger order. */
export function getInFlightRounds(thread: DelegationThread): DelegationRound[] {
  return (thread.rounds || []).filter((r) => r.status === 'running');
}

/**
 * The one round allowed to be in flight, or `undefined` when the thread is idle.
 *
 * Legacy ledgers may already hold several `running` rounds; the highest-numbered
 * one is the live round, so later rounds win deterministically.
 */
export function findInFlightRound(thread: DelegationThread): DelegationRound | undefined {
  const running = getInFlightRounds(thread);
  if (running.length === 0) return undefined;
  // `>=` keeps the most recently appended entry when numbers tie.
  return running.reduce((a, b) => ((b.round || 0) >= (a.round || 0) ? b : a));
}

export function isPendingReworkHandoff(thread: DelegationThread): boolean {
  const execution = thread.execution;
  return thread.status === 'running' && execution?.version === 2 &&
    execution.phase === 'review' && execution.next?.phase === 'develop';
}

/** A pause during review exit can leave the accepted rework as the next round. */
export function findPausedReworkHandoff(thread: DelegationThread): DelegationRound | undefined {
  const execution = thread.execution;
  const rework = thread.rounds.at(-1);
  const pause = thread.interruption;
  if (thread.status === 'paused' && execution?.version === 2 && execution.phase === 'review' &&
      !execution.purpose && !thread.reviewBlocked && pause?.kind === 'paused' &&
      rework?.type === 'rework' && rework.status === 'paused' && rework.round === thread.currentRound &&
      rework.round > execution.round && rework.durationMs === 0 &&
      rework.interruption?.kind === 'paused' && rework.interruption.at === pause.at &&
      rework.interruption.by === pause.by &&
      thread.rounds.some(round => round.round === execution.round && round.status === 'completed')) return rework;
  return undefined;
}

/**
 * Next round number for a thread.
 *
 * Derived from the highest existing round rather than `currentRound + 1`, so a
 * retry that rewinds `currentRound` can never mint a duplicate round number.
 */
export function nextRoundNumber(thread: DelegationThread): number {
  const highest = (thread.rounds || []).reduce((max, r) => Math.max(max, r.round || 0), 0);
  return Math.max(highest, thread.currentRound || 0) + 1;
}

/**
 * Whether a round must continue in the receiver's existing native session.
 *
 * Rework rounds always resume. A paused/retried *initial* round resumes only
 * when the native session was already captured; otherwise it must be launched
 * as a fresh initial run (Codex/DSH cannot adopt an unknown id).
 *
 * The exception is an explicit executor switch: when the last `retarget` reset
 * the session (different agent), there is nothing to resume — even for a rework
 * round, because a native session belongs to the CLI that created it.
 */
export function shouldResumeNativeSession(
  thread: DelegationThread,
  round: DelegationRound,
): boolean {
  const retargets = thread.retargets || [];
  const latestRetarget = retargets.length > 0 ? retargets[retargets.length - 1] : undefined;
  if (latestRetarget?.sessionReset) {
    // A reset only blocks resuming until the NEW executor has opened its own
    // session. Once that first post-switch round captured the native id, every
    // later round must resume it: reserving the id again (`--session-id`) makes
    // Claude Code refuse with "Session ID <id> is already in use." and the round
    // dies in one second, forever.
    const openedAfterReset =
      thread.receiverSessionCaptured === true &&
      !!thread.receiverSessionId &&
      thread.receiverSessionId !== latestRetarget.previousReceiverSessionId;
    if (!openedAfterReset) return false;
  }
  if (round.type !== 'initial') return true;
  return !!thread.receiverSessionCaptured;
}

/**
 * The newest completed work round (never an `approval` bookkeeping round).
 *
 * This is the only round a reviewer should inspect or log against: approval
 * rounds carry no deliverable, and a stalled wake may name an older round than
 * the one that was actually delivered last.
 */
export function latestCompletedWorkRound(
  thread: DelegationThread,
): DelegationRound | undefined {
  return (thread.rounds || [])
    .filter((round) => round.type !== 'approval' && round.status === 'completed')
    .sort((a, b) => b.round - a.round)[0];
}

/**
 * A dedicated task may not execute its developer round until its reviewer
 * bootstrap has dispatched. Legacy tasks never have a bootstrap state.
 *
 * Pending/launching are not ready. A confirmed bootstrap also remains pending
 * until the reviewer session id is durably captured for the developer handoff.
 * A failed bootstrap is terminal: its one-shot token is gone and it is never
 * selected as an executable developer candidate.
 */
export function isReviewerBootstrapPending(thread: DelegationThread): boolean {
  if (!thread || thread.reviewFlow !== 'dedicated') return false;
  const phase = thread.reviewBootstrap?.phase;
  // Any state other than a captured, canonical handoff must block developer
  // admission, including terminal bootstrap failure.
  if (phase !== 'confirmed') return true;
  return !(
    thread.reviewerSessionCaptured === true &&
    isValidSessionId(thread.reviewerSessionId) &&
    isValidSessionId(thread.callerSessionId) &&
    thread.callerSessionId === thread.reviewerSessionId
  );
}

/**
 * The task ran in a temporary worktree whose output is not on the main line yet.
 *
 * This is the merge gate: as long as it holds, the worktree's changes exist only
 * in a throwaway directory, so the task must not be deleted as if it were noise.
 */
export function isMergePending(thread: DelegationThread): boolean {
  const state = thread?.worktree?.integration?.phase;
  if (!thread?.worktree || state === 'merged' || state === 'no_changes') return false;
  return true;
}

/**
 * Tasks waiting to be merged back into the main checkout.
 *
 * Sorted by `createdAt` ascending: the merge ORDER is deterministic, so a batch
 * of worktree tasks is merged oldest-first.
 */
export function pendingMerges(tasks: DelegationThread[]): DelegationThread[] {
  return (tasks || [])
    .filter((task) => !!task && isMergePending(task) &&
      !(task.status === 'running' && !task.worktree?.integration && !task.worktree?.approvedCommit))
    .sort((a, b) => new Date(a.createdAt).getTime() - new Date(b.createdAt).getTime());
}

