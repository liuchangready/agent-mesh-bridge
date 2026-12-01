import {
  DelegationThread,
  ReviewFailure,
  ReviewWakeState,
  clearTaskFailure,
  enterTaskFailure,
} from './types';

export const REVIEW_VERDICT_TOOLS: ReadonlySet<string> = new Set([
  'request_rework', 'approve_task', 'request_merge_decision', 'request_task_decision', 'submit_merge_resolution',
]);

/** Read only failed Bridge verdict calls from Codex's structured tool events. */
export function readCodexReviewStartupBlock(output: string | undefined): string | undefined {
  let reason: string | undefined;
  for (const line of output?.split(/\r?\n/) || []) {
    if (!line.includes('V2_STARTUP_BLOCKED')) continue;
    try {
      const { type, item } = JSON.parse(line);
      if (type === 'item.completed' && item?.type === 'mcp_tool_call' && item.server === 'agent-mesh-bridge' &&
          item.status === 'failed' && REVIEW_VERDICT_TOOLS.has(item.tool) && typeof item.error?.message === 'string') {
        const block = /(?:^|Mcp error: -32000:\s+)(V2_STARTUP_BLOCKED:[^\r\n]*)/.exec(item.error.message);
        if (block) reason = block[1].slice(0, 1_200);
      }
    } catch { /* Non-JSON CLI output carries no tool status. */ }
  }
  return reason;
}

/** Human-readable one-liner used by the task tree and the detail panel. */
export function describeReviewWake(state: ReviewWakeState): string {
  const parts: string[] = [];
  if (state.quotaExhausted) {
    parts.push(
      state.quotaResetsAtFormatted
        ? `配额不足，预计 ${state.quotaResetsAtFormatted} 恢复`
        : '配额不足',
    );
  } else if (state.kind === 'pending') {
    parts.push('Review wake is pending');
  } else if (state.kind === 'timeout') {
    parts.push('检视卡住（无活跃检视进程）');
  } else {
    parts.push('检视唤醒失败');
  }
  if (state.exitCode !== undefined) parts.push(`退出码 ${state.exitCode}`);
  if (state.lastError) parts.push(state.lastError);
  if (state.gaveUp) {
    parts.push('自动重试已停止，请手动重新检视');
  } else if (state.autoRetryAt) {
    const at = new Date(state.autoRetryAt);
    parts.push(`历史调度计划时间 ${at.toLocaleTimeString()}（旧记录，不会自动唤醒）`);
  }
  return parts.join(' · ');
}

/**
 * The sibling task a blocked review is parked on, when the caller named one.
 *
 * `request_rework(..., blocked: true)` without `waitingForThreadId` means
 * "parked on an external dependency" — nothing in the mesh can ever release
 * that park, so it must not be treated as a healthy wait (see the scheduler's
 * watchdog, which converts such a deadlock into a visible, manually releasable
 * stall). A present but blank id is the same unresolvable case.
 */
export function reviewBlockDependencyId(thread: DelegationThread): string | undefined {
  const id = thread.reviewBlocked?.waitingForThreadId;
  return typeof id === 'string' && id.trim() ? id.trim() : undefined;
}

export function reviewDependencyIssue(
  threadId: string,
  dependencyId: string | undefined,
  getTask: (id: string) => DelegationThread | undefined,
): string | undefined {
  const visited = new Set([threadId]);
  for (let id = dependencyId; id;) {
    if (visited.has(id)) return `Review dependency ${id} would create a cycle.`;
    visited.add(id);
    const dependency = getTask(id);
    if (!dependency) return `Review dependency ${id} was not found.`;
    if (dependency.status === 'completed' || dependency.status === 'failed') return undefined;
    id = reviewBlockDependencyId(dependency);
  }
  return undefined;
}

export interface ReviewFailureInput {
  kind: ReviewFailure['kind'];
  reason: string;
  /** Round whose review never happened; defaults to the current round. */
  round?: number;
  by?: string;
  /** The wake plan that preceded the failure (kept for diagnostics). */
  wake?: ReviewWakeState;
}

/**
 * Record that this task's review failed, and make it terminal.
 *
 * Store the failure reason for the UI and preserve the delivered work and its
 * rounds for a later re-review, rework, or approval.
 *
 * A task is only marked failed while it is actually waiting for a review. A
 * completed task is never downgraded (a late failure report must not undo an
 * approval), and a task that has since been reworked / paused / resumed is not
 * waiting for a reviewer either — a stale wake failure must not overwrite that.
 */
export function applyReviewFailure(thread: DelegationThread, input: ReviewFailureInput): boolean {
  if (thread.status !== 'reviewing') return false;
  const now = new Date().toISOString();
  const reason =
    String(input.reason || '')
      .replace(/\s+/g, ' ')
      .trim()
      .slice(0, 500) || 'review ended without a verdict';
  enterTaskFailure(thread, { stage: 'review', reason, at: now, round: input.round ?? (thread.currentRound || 1), by: input.by });
  thread.reviewFailure = {
    kind: input.kind,
    reason,
    at: now,
    round: input.round ?? (thread.currentRound || 1),
    ...(input.by ? { by: input.by } : {}),
    agent: thread.initiatorAgent,
    ...(input.wake ? { wake: input.wake } : {}),
  };
  if (input.wake) thread.reviewWake = input.wake;
  thread.updatedAt = now;
  // The summary line is what MCP callers see first; keep the cause there.
  thread.summary.lastOutputSnippet = `[Review failed] ${reason}`.slice(0, 150);
  return true;
}

/**
 * Re-open a failed review so a reviewer can be woken again.
 *
 * Used by the explicit re-review path (manual wake / queued wake replay) and by
 * `request_rework`-style recovery: the task goes back to `reviewing` (thus
 * re-occupies its queue slot) and the failed wake plan is dropped. The failure
 * record is deliberately KEPT as audit history.
 */
export function reopenFailedReview(thread: DelegationThread): boolean {
  if (thread.status !== 'failed' || thread.failure?.stage !== 'review' || thread.archivedAt) return false;
  clearTaskFailure(thread);
  thread.status = 'reviewing';
  thread.reviewWake = undefined;
  thread.updatedAt = new Date().toISOString();
  return true;
}

/** Human-readable review-failure line for the tree/detail panel. */
export function describeReviewFailure(thread: DelegationThread): string | undefined {
  const failure = thread.reviewFailure;
  if (!failure) return undefined;
  const kind = failure.kind === 'unresolvable_park'
    ? '审阅依赖不可观测，无法自动恢复'
    : failure.kind === 'owner_exited'
      ? '审阅进程已退出且未持久化裁决'
      : '审阅自动重试预算已耗尽';
  return `${kind}：${failure.reason}`;
}
