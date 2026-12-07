import * as vscode from 'vscode';
import * as path from 'path';
import { PlanAgent, PlanImportOptions, PlanStore, importPlan } from '../bridge/planning';
import { WorkspaceRegistry } from '../bridge/workspace';
import { AgentDetector } from '../bridge/agent-detector';
import { resolveGitRepository } from '../bridge/git-worktree';
import { resolveConfiguredModel } from '../bridge/model-catalog';
import { resolveTaskTemplate } from '../bridge/task-templates';

/** Preview with the same parser and validation used for the committed snapshot. */
export function registerPlanImport(context: vscode.ExtensionContext, registry: WorkspaceRegistry, detector: AgentDetector, storage: string): void {
  context.subscriptions.push(vscode.commands.registerCommand('agent-mesh-bridge.importPlan', async () => {
    try {
      const workspace = await vscode.window.showQuickPick(registry.list().map(w => ({ label: w.name, description: w.rootPath, workspace: w })), { placeHolder: '选择计划工作区' });
      if (!workspace) return;
      const files = await vscode.window.showOpenDialog({ defaultUri: vscode.Uri.file(path.join(workspace.workspace.rootPath, '.mesh', 'plans')), canSelectMany: false, filters: { 'Plan YAML': ['yaml'] } });
      if (!files?.length || files[0].scheme !== 'file') return;
      const agent = await vscode.window.showQuickPick(['codex', 'claude_code', 'antigravity', 'deepseek_harness'] as PlanAgent[], { placeHolder: '选择未指定节点执行者时的默认 Agent' });
      if (!agent) return;
      const config = vscode.workspace.getConfiguration('agentMeshBridge'); const root = workspace.workspace.rootPath;
      const options: PlanImportOptions = { workspaceRoot: root, workspaceId: workspace.workspace.id,
        resolveTarget: branch => resolveGitRepository(root, storage, branch).targetRef,
        validateAgent: a => !!detector.resolveExecutable(a),
        validateTemplate: id => { try { resolveTaskTemplate(root, id); return true; } catch { return false; } },
        validateRouting: (worker, reviewer) => { if (worker !== reviewer) return true; const a = resolveConfiguredModel(worker, storage, 'receiver'); const b = resolveConfiguredModel(reviewer, storage, 'initiator'); return !!a && !!b && a !== b; },
        defaultAgent: agent as PlanAgent, maxActiveTasks: config.get<number>('plan.maxActiveTasksCap', 6), defaultMaxActiveTasks: config.get<number>('plan.defaultMaxActiveTasks', 2), maxRetriesPerNode: config.get<number>('plan.maxRetriesPerNode', 2), countWaitingAsActive: config.get<boolean>('plan.countWaitingAsActive', true),
      };
      const preview = importPlan(files[0].fsPath, options);
      preview.pm.model = resolveConfiguredModel(preview.pm.agent, storage, 'initiator');
      const doc = await vscode.workspace.openTextDocument({ language: 'markdown', content: `# ${preview.title}\n\nTarget: ${preview.deliveryTarget}\n\nMax active tasks: ${preview.policy.maxActiveTasks}\n\n${preview.nodes.map(n => `- ${n.id}: ${n.title} (${n.agent} → ${n.reviewer}); depends on: ${n.dependsOn.join(', ') || 'none'}`).join('\n')}` });
      await vscode.window.showTextDocument(doc, { preview: true });
      if (await vscode.window.showInformationMessage(`导入 ${preview.title}？${preview.nodes.length} 个节点，目标 ${preview.deliveryTarget}`, { modal: true }, '导入') !== '导入') return;
      const checked = importPlan(files[0].fsPath, options);
      if (checked.source.sha256 !== preview.source.sha256 || checked.deliveryTarget !== preview.deliveryTarget) throw new Error('Plan source or target changed after preview; retry import');
      const store = new PlanStore(path.join(storage, 'plans')); await store.create(preview);
      await vscode.commands.executeCommand('agent-mesh-bridge.openPlan', preview.planId);
    } catch (error) { void vscode.window.showErrorMessage(`计划导入失败：${String(error)}`); }
  }));
}
