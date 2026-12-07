import { TaskQueryService } from '../bridge/application/task-query';
import * as vscode from 'vscode';
import { TaskStore } from '../bridge/task-store';
import { DelegationThread, describeModelRouting, getModelRouting, findInFlightRound } from '../bridge/types';
import { formatTaskTreeStatus } from './task-status-formatter';
import { canRetryFailedTask } from './detail-actions';
import { formatTokenCount } from '../bridge/token-usage-collector';
import { groupWorkspaceTasks } from '../bridge/workspace';

export class TaskTreeProvider implements vscode.TreeDataProvider<TaskTreeItem> {
  private _onDidChangeTreeData: vscode.EventEmitter<TaskTreeItem | undefined | void> =
    new vscode.EventEmitter<TaskTreeItem | undefined | void>();
  readonly onDidChangeTreeData: vscode.Event<TaskTreeItem | undefined | void> =
    this._onDidChangeTreeData.event;

  private readonly queries: TaskQueryService;
  private mode: 'active' | 'all';
  private readonly selectedWorkspace: () => string | undefined;
  /**
   * Token totals per thread, keyed by the ledger execution revision.
   *
   * The tree rebuilds on every ledger change and each row aggregates its rounds.
   * A revision only advances on a protected write, so an unchanged revision
   * means the rounds (and therefore the totals) are unchanged too.
   */
  private readonly tokenCache = new Map<string, { revision: number; total: number; partial: boolean }>();

  constructor(taskStore: TaskStore, mode: 'active' | 'all', selectedWorkspace: () => string | undefined = () => undefined) {
    this.queries = new TaskQueryService(taskStore);
    this.mode = mode;
    this.selectedWorkspace = selectedWorkspace;

    // Repaint only the rows the store reports as changed; a ledger write that
    // touches one task must not rebuild the whole tree.
    this.queries.onChanged((_tasks: DelegationThread[], changedIds?: string[]) => {
      if (!changedIds || changedIds.length === 0) {
        this.refresh();
        return;
      }
      for (const threadId of changedIds) {
        const task = this.queries.getTask(threadId);
        if (task?.planRef) { this.refresh(); return; }
        if (task) this._onDidChangeTreeData.fire(this.taskItemFor(task));
      }
    });
  }

  public refresh(): void {
    this.tokenCache.clear();
    this._onDidChangeTreeData.fire();
  }

  /**
   * Build a throwaway item for a single thread so VS Code can repaint just it.
   *
   * The identity of the element is the thread, so a fresh item with the same
   * thread repaints the existing row rather than adding one.
   */
  private taskItemFor(thread: DelegationThread): TaskTreeItem {
    return this.createTaskTreeItem(thread);
  }

  /** Aggregated token totals for a thread, recomputed only when its revision moves. */
  private tokenTotals(thread: DelegationThread): { total: number; partial: boolean } {
    const revision = thread.execution?.revision ?? 0;
    const cached = this.tokenCache.get(thread.threadId);
    if (cached && cached.revision === revision) return cached;

    const summary = this.queries.tokenUsage(thread);
    const entry = { revision, total: summary.totalTokens, partial: summary.isPartialOrEstimated };
    this.tokenCache.set(thread.threadId, entry);
    return entry;
  }

  getTreeItem(element: TaskTreeItem): vscode.TreeItem {
    return element;
  }

  getChildren(element?: TaskTreeItem): Thenable<TaskTreeItem[]> {
    if (element) {
      // Sub-items: details / summary lines
      return Promise.resolve(element.subItems || []);
    }

    const tasks = this.queries.listTasks(1000, this.mode === 'active' ? 'active' : 'all', this.selectedWorkspace());

    return Promise.resolve(groupWorkspaceTasks(tasks).map((threads) => {
      const group = new TaskTreeItem(threads[0].workspace.nameAtDispatch, vscode.TreeItemCollapsibleState.Expanded);
      // Stable ids are required once any row uses one; key the group by its
      // workspace so it never collides with a thread id.
      group.id = `workspace:${threads[0].workspace.id}:${this.mode}`;
      group.workspaceId = threads[0].workspace.id;
      group.tooltip = threads[0].workspace.rootPath;
      group.iconPath = new vscode.ThemeIcon('folder');
      group.contextValue = 'workspace_group';
      const ordinary = threads.filter(thread => !thread.planRef);
      const plans = new Map<string, DelegationThread[]>();
      for (const thread of threads) if (thread.planRef) {
        const items = plans.get(thread.planRef.planId) || []; items.push(thread); plans.set(thread.planRef.planId, items);
      }
      group.subItems = ordinary.map(thread => this.createTaskTreeItem(thread));
      for (const [id, entries] of plans) {
        const item = new TaskTreeItem(`Plan: ${id}`, vscode.TreeItemCollapsibleState.Expanded);
        item.id = `plan:${this.mode}:${threads[0].workspace.id}:${id}`;
        item.contextValue = 'plan_group'; item.iconPath = new vscode.ThemeIcon('project');
        item.command = { command: 'agent-mesh-bridge.openPlan', title: 'Open plan', arguments: [id] };
        item.subItems = entries.map(thread => this.createTaskTreeItem(thread));
        group.subItems.push(item);
      }
      return group;
    }));
  }

  private createTaskTreeItem(thread: DelegationThread): TaskTreeItem {
    const fromAbbr = this.formatAgentAbbr(thread.initiatorAgent);
    const toAbbr = this.formatAgentAbbr(thread.targetAgent);
    const label = `[${fromAbbr} ➔ ${toAbbr}] ${thread.title}`;

    const roundText = `Round ${thread.currentRound || 1}`;
    let { iconName, statusLabel } = formatTaskTreeStatus(thread);

    const durationSec = Math.round((thread.summary.totalDurationMs || 0) / 1000);
    const durationText =
      durationSec > 60 ? `${Math.floor(durationSec / 60)}m${durationSec % 60}s` : `${durationSec}s`;

    // Both ends of the model routing are always visible: which model the sender
    // dispatched from (↑) and which model the receiver executes with (↓).
    const routing = getModelRouting(thread);
    const modelBadge = ` · ↑${routing.initiatorModel || '默认'} → ↓${routing.targetModel || '默认'}`;
    const flowBadge =
      thread.reviewFlow === 'dedicated'
        ? thread.reviewBootstrap && thread.reviewBootstrap.phase !== 'confirmed'
          ? ' · 🧭审阅会话启动中'
          : ' · 🧭专用审阅'
        : '';
    const archiveBadge = thread.archivedAt ? ' · 📦已归档' : '';

    // Surface a round that merely repeats an earlier instruction: it is a
    // re-send of the same prompt, not a second task.
    const latestRound =
      thread.rounds && thread.rounds.length > 0 ? thread.rounds[thread.rounds.length - 1] : undefined;
    const repeatBadge =
      latestRound?.repeatOfRound !== undefined ? ` · ↻重复R${latestRound.repeatOfRound}` : '';
    // A stalled review is actionable: the caller was woken but never reviewed
    // (429 / expired session), and nothing else can move this task. The record is
    // per-round, so a rework that is still being reviewed shows nothing.
    const reviewWake =
      thread.status === 'reviewing' &&
      thread.reviewWake &&
      thread.reviewWake.round === (thread.currentRound || 1)
        ? thread.reviewWake
        : undefined;
    const reviewBadge = reviewWake
      ? reviewWake.kind === 'pending'
        ? ' · Review wake pending'
        : reviewWake.gaveUp
        ? ' · ⚠️检视唤醒失败(需手动)'
        : reviewWake.quotaExhausted
          ? ` · ⚠️配额不足${
              reviewWake.autoRetryAt
                ? `(历史计划时间 ${new Date(reviewWake.autoRetryAt).toLocaleTimeString()}；旧记录不会自动唤醒)`
                : ''
            }`
          : reviewWake.kind === 'timeout'
            ? ' · ⚠️检视卡住'
            : ' · ⚠️检视唤醒失败'
      : '';

    // A review the caller parked with `blocked: true` is NOT a review still in
    // progress: the verdict was "hold until a dependency lands". Keep that
    // state visible while allowing unrelated tasks to run; only explicitly configured limits
    // or an explicitly configured concurrency limit can delay them.
    const reviewBlocked =
      thread.status === 'reviewing' && thread.reviewBlocked ? thread.reviewBlocked : undefined;
    if (reviewBlocked) {
      statusLabel = `Parked Review · 已挂起 (${roundText})`;
    }
    const blockedBadge = reviewBlocked
      ? reviewBlocked.waitingForThreadId
        ? ` · ⏸等 ${reviewBlocked.waitingForThreadId.replace(/^thread_/, '').slice(0, 20)}`
        : ' · ⏸挂起(外部依赖)'
      : '';

    // A failed review is terminal (it released the queue slot). Show WHY on the
    // row: without the reason the user only sees that nobody reviewed.
    const reviewFailureBadge =
      thread.status === 'failed' && thread.failure?.stage === 'review'
        ? ` · 🚫${(thread.failure?.reason || '未记录原因').slice(0, 60)}`
        : '';

    // Derived from the rounds (never a stored aggregate): cheap, and cannot go
    // stale after another process finalizes a round. Cached per revision so an
    // unrelated ledger write does not re-sum every round of every task.
    const tokenTotals = this.tokenTotals(thread);
    const tokenBadge =
      tokenTotals.total > 0
        ? ` · ${tokenTotals.partial ? '~' : ''}${formatTokenCount(tokenTotals.total)} tok`
        : '';

    const description = `${statusLabel} · ${durationText}${modelBadge}${flowBadge}${archiveBadge}${tokenBadge}${repeatBadge}${reviewBadge}${blockedBadge}${reviewFailureBadge}`;

    const item = new TaskTreeItem(label, vscode.TreeItemCollapsibleState.Collapsed, thread);
    // A stable id lets a targeted `fire(item)` repaint this row in place; without
    // one VS Code compares object identity and a rebuilt item never matches.
    item.id = thread.threadId;
    item.description = description;
    item.iconPath = new vscode.ThemeIcon(iconName);
    item.contextValue = thread.reviewFlow !== 'dedicated' || (thread.status === 'failed' && !canRetryFailedTask(thread))
      ? 'historical_task' :
      thread.status === 'failed' && thread.failure?.stage === 'merge'
        ? 'failed_merge'
        : thread.status === 'wait_decision'
        ? 'wait_decision'
        : thread.status === 'merging'
        ? 'merging'
        : thread.status === 'reviewing'
        ? // A healthy review needs no manual wake: only a recorded wake failure
          // exposes the "re-review" action (see the menu `when` clause). A
          // parked review gets its own value so the user can release the park.
          reviewWake && reviewWake.kind !== 'pending'
          ? 'reviewing_stalled'
          : reviewBlocked
            ? 'reviewing_blocked'
            : 'reviewing'
        : thread.status === 'paused'
          ? 'paused_task'
          : thread.status === 'failed' && thread.failure?.stage === 'review'
            ? 'failed_review'
            : thread.status === 'failed'
              ? (thread.failure?.stage === 'bootstrap' ? 'failed_bootstrap' : 'failed_execution')
              : 'task_item';

    // Click command
    item.command = {
      command: 'agent-mesh-bridge.openTaskDetail',
      title: 'Open Task Details',
      arguments: [thread.threadId],
    };

    // Sub items (Prompt snippet & Output snippet)
    const subItems: TaskTreeItem[] = [];

    const promptSnippet = thread.summary.lastPromptSnippet
      ? `A: "${thread.summary.lastPromptSnippet.replace(/[\r\n]+/g, ' ')}"`
      : 'No prompt snippet';
    const promptItem = new TaskTreeItem(promptSnippet, vscode.TreeItemCollapsibleState.None);
    promptItem.iconPath = new vscode.ThemeIcon('comment');
    subItems.push(promptItem);

    const outputSnippet = thread.summary.lastOutputSnippet
      ? `B: "${thread.summary.lastOutputSnippet.replace(/[\r\n]+/g, ' ')}"`
      : 'No output snippet';
    if (thread.interruption?.reason) {
      subItems.push(
        new TaskTreeItem(
          `Interrupted: ${thread.interruption.reason}`,
          vscode.TreeItemCollapsibleState.None,
        ),
      );
      const interruptionItem = subItems[subItems.length - 1];
      interruptionItem.iconPath = new vscode.ThemeIcon('stop-circle');
    }
    if (thread.mergeRequest) {
      const label = thread.mergeRequest.url
        ? `MR: ${thread.mergeRequest.url}`
        : thread.mergeRequest.commit
          ? `MR commit: ${thread.mergeRequest.commit}`
          : `MR: ${thread.mergeRequest.status}`;
      subItems.push(new TaskTreeItem(label, vscode.TreeItemCollapsibleState.None));
      const mrItem = subItems[subItems.length - 1];
      mrItem.iconPath = new vscode.ThemeIcon('git-pull-request');
    }
    const outputItem = new TaskTreeItem(outputSnippet, vscode.TreeItemCollapsibleState.None);
    outputItem.iconPath = new vscode.ThemeIcon('output');
    subItems.push(outputItem);

    const modelItem = new TaskTreeItem(
      `模型: ${describeModelRouting(thread)}`,
      vscode.TreeItemCollapsibleState.None,
    );
    modelItem.iconPath = new vscode.ThemeIcon('chip');
    subItems.push(modelItem);

    item.subItems = subItems;
    return item;
  }

  private formatAgentAbbr(agent: string): string {
    switch (agent) {
      case 'antigravity':
        return 'Anti';
      case 'claude_code':
        return 'Claude';
      case 'codex':
        return 'Codex';
      case 'deepseek_harness':
        return 'DSH';
      default:
        return agent;
    }
  }
}

export class TaskTreeItem extends vscode.TreeItem {
  public workspaceId?: string;
  public subItems?: TaskTreeItem[];
  public thread?: DelegationThread;

  constructor(
    label: string,
    collapsibleState: vscode.TreeItemCollapsibleState,
    thread?: DelegationThread,
  ) {
    super(label, collapsibleState);
    this.thread = thread;
  }
}
