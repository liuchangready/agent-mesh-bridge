import { AgentDetector } from '../agent-detector';
import { loadInitiatorModelDefaults, loadModelDefaults } from '../model-catalog';
import { resolveExistingTaskTemplate } from '../task-templates';
import { WorkspaceRegistry, WorkspaceResolver } from '../workspace';
import { PlanAgent, PlanRecord } from './types';

export interface PlanNodeRoute { agent: PlanAgent; reviewer: PlanAgent; templateId?: string }
export type PlanNodeRouteValidator = (plan: PlanRecord, node: PlanNodeRoute) => void;

/** Compatible with the importer callbacks and the amendment validator. */
export function createPlanNodeRouteChecks(storageDir: string, detector: Pick<AgentDetector, 'resolveExecutable'>, workspaceId: string) {
  const workspace = new WorkspaceResolver(new WorkspaceRegistry(storageDir, true)).resolve(workspaceId);
  return {
    validateAgent: (agent: PlanAgent) => !!detector.resolveExecutable(agent),
    validateTemplate: (id: string) => { try { resolveExistingTaskTemplate(workspace.rootPath, id); return true; } catch { return false; } },
    validateRouting: (agent: PlanAgent, reviewer: PlanAgent) => {
      if (agent !== reviewer) return true;
      const worker = loadModelDefaults(storageDir)[agent]; const reviewModel = loadInitiatorModelDefaults(storageDir)[reviewer];
      return !!worker && !!reviewModel && worker !== reviewModel;
    },
  };
}
/** Read current workspace, executable, model and template evidence on each use. */
export function createPlanNodeRouteValidator(storageDir: string, detector: Pick<AgentDetector, 'resolveExecutable'>): PlanNodeRouteValidator {
  return (plan, node) => {
    const checks = createPlanNodeRouteChecks(storageDir, detector, plan.workspaceId);
    if (!checks.validateAgent(node.agent) || !checks.validateAgent(node.reviewer)) throw new Error('Plan agent unavailable');
    if (!checks.validateRouting(node.agent, node.reviewer)) throw new Error('Invalid same-agent reviewer model');
    if (node.templateId && !checks.validateTemplate(node.templateId)) throw new Error('TASK_TEMPLATE_INVALID_OR_NOT_FOUND');
  };
}
