import { DelegationThread } from '../bridge/types';

export function renderStashRecoveryAction(thread: DelegationThread, historical: boolean): string {
  if (historical || thread.execution?.version !== 2 || !thread.worktree?.integration?.stashRecoveryPending) return '';
  return '<div class="action-bar"><button onclick="retryMerge()">重试恢复 stash 元数据</button></div>';
}

export function canRetryFailedTask(thread: DelegationThread): boolean {
  return thread.status === 'failed' && thread.reviewFlow === 'dedicated' &&
    thread.execution?.version === 2 && !thread.archivedAt;
}

export function renderFailedTaskRetryAction(thread: DelegationThread): string {
  if (!canRetryFailedTask(thread)) return '';
  const label = {
    bootstrap: '重试审阅初始化',
    execution: '重试开发',
    review: '重试审阅',
    merge: '重试合并',
  }[thread.failure?.stage ?? 'execution'];
  return `<button onclick="retryFailedRound()">${label}</button>`;
}
