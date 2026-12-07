import type * as vscode from 'vscode';
import type { TaskStore } from '../bridge/task-store';
import type { TaskOperations, TaskOperationContext } from '../bridge/application/task-operations';
import { ModelCatalog, normalizeModelId, resolveConfiguredModel } from '../bridge/model-catalog';
import type { AgentId } from '../bridge/types';
import type { TaskTreeItem } from './task-tree-provider';
import type { ModelApprovalRequest } from '../bridge/model-approval';

export function createRetargetCommand(deps: {
  vscode: typeof vscode; taskStore: TaskStore; operations: TaskOperations; operationContext: TaskOperationContext;
  modelCatalog: ModelCatalog; labels: Record<AgentId, string>; refresh: (threadId: string) => void;
}) {
  const { vscode, taskStore, operations, operationContext, modelCatalog, labels: AGENT_LABELS, refresh } = deps;
  return async (itemOrThreadId?: TaskTreeItem | string) => {
        let threadId =
          typeof itemOrThreadId === 'string' ? itemOrThreadId : itemOrThreadId?.thread?.threadId;

        if (!threadId) {
          const input = await vscode.window.showInputBox({
            prompt: '输入要切换执行者的 Thread ID:',
          });
          if (!input) return;
          threadId = input.trim();
        }

        taskStore.loadFromDisk();
        const thread = taskStore.getTask(threadId);
        if (!thread) {
          vscode.window.showErrorMessage(`未找到任务: ${threadId}`);
          return;
        }

        // 1) Which agent should run it from now on.
        const agentItems = (['antigravity', 'codex', 'claude_code', 'deepseek_harness'] as AgentId[]).map(
          (agent) => ({
            label: `${AGENT_LABELS[agent]}${agent === thread.targetAgent ? '（当前）' : ''}`,
            description: agent,
            agent,
          }),
        );
        const agentPick = await vscode.window.showQuickPick(agentItems, {
          placeHolder: `当前执行者：${AGENT_LABELS[thread.targetAgent]} · 选择新的接收 Agent`,
          matchOnDescription: true,
        });
        if (!agentPick) return;
        const targetAgent = agentPick.agent;
        const agentChanged = targetAgent !== thread.targetAgent;

        // 2) Which model of that agent (its configured default shown first).
        let catalog;
        try {
          catalog = await vscode.window.withProgress(
            {
              location: vscode.ProgressLocation.Notification,
              title: `Agent Bridge: 正在探测 ${AGENT_LABELS[targetAgent]} 可用模型...`,
            },
            () => modelCatalog.get(targetAgent, true),
          );
        } catch {
          catalog = { models: [] as { id: string; hint?: string }[] };
        }
        const defaultModel = resolveConfiguredModel(targetAgent);

        const modelItems: Array<{
          label: string;
          description?: string;
          action: 'keep' | 'default' | 'model' | 'manual';
          model?: string;
        }> = [];
        if (!agentChanged && thread.targetModel) {
          modelItems.push({
            label: `保持当前模型 ${thread.targetModel}`,
            description: 'keep',
            action: 'keep',
          });
        }
        if (defaultModel) {
          modelItems.push({
            label: `${defaultModel}`,
            description: '该 Agent 的配置默认',
            action: 'default',
            model: defaultModel,
          });
        }
        for (const option of catalog.models) {
          if (option.id === defaultModel) continue;
          modelItems.push({ label: option.id, description: option.hint, action: 'model', model: option.id });
        }
        modelItems.push({ label: '$(edit) 手动输入模型 ID...', action: 'manual' });

        const modelPick = await vscode.window.showQuickPick(modelItems, {
          placeHolder: `为 ${AGENT_LABELS[targetAgent]} 选择模型（当前任务：${
            thread.targetModel || 'Agent 默认'
          }）`,
          matchOnDescription: true,
        });
        if (!modelPick) return;

        let model: string | undefined;
        if (modelPick.action === 'keep') {
          model = undefined;
        } else if (modelPick.action === 'manual') {
          const input = await vscode.window.showInputBox({
            prompt: `输入 ${AGENT_LABELS[targetAgent]} 要使用的模型 ID`,
            value: thread.targetModel || '',
            placeHolder: '例如 gpt-6.1-sol / sonnet / deepseek/deepseek-v4.1-flash',
          });
          if (input === undefined) return;
          model = normalizeModelId(input);
          if (!model) {
            vscode.window.showWarningMessage('模型 ID 不能为空。');
            return;
          }
        } else if (modelPick.action === 'default') {
          // Selecting the configured default explicitly must replace a prior model pin.
          model = defaultModel;
        } else {
          model = modelPick.model;
        }

        // The user is picking here, so this click IS the model-switch consent:
        // answer the approval gate inline instead of asking again.
        const approveSelection = async (request: ModelApprovalRequest) => ({
          id: request.id,
          status: 'approved',
          at: new Date().toISOString(),
          by: 'user',
          note: 'Confirmed from the VS Code task action',
        } as const);

        try {
          const result = await operations.retarget(operationContext, threadId, { targetAgent, model, modelRequestedByUser: true },
            'Switched from the VS Code executor picker', approveSelection);
          vscode.window.showInformationMessage(result.message);
          refresh(threadId);
        } catch (e: any) {
          vscode.window.showErrorMessage(`切换执行者失败: ${e.message}`);
        }
      };
}

