import { PlanIntentInput, PlanRecord, PlanStore } from '../bridge/planning';
import { TaskQueryService } from '../bridge/application/task-query';
import { DelegationThread } from '../bridge/types';

export type PlanControl = 'start' | 'pause' | 'resume' | 'cancel' | 'resetPm' | 'wakePm' | 'revoke';
export interface PlanActionResult { intentId?: string; state: string; message?: string }
/** The application layer owns all writes and must supply durable IDs/results. */
export interface PlanPanelActions {
  submit(planId: string, intent: PlanIntentInput, actor: 'user'): Promise<PlanActionResult>;
  control(planId: string, action: PlanControl, actor: 'user', intentId?: string): Promise<PlanActionResult>;
  chat(planId: string, message: string): Promise<{ answer: string; intentIds?: string[]; persisted?: boolean }>;
}
export const unavailablePlanActions: PlanPanelActions = {
  async submit() { throw new Error('Plan control service is not available (work package 13)'); },
  async control() { throw new Error('Plan control service is not available (work package 13)'); },
  async chat() { throw new Error('Plan chat service is not available'); },
};
export interface PlanPanelSnapshot { plan: PlanRecord; tasks: Record<string, DelegationThread | undefined>; slots?: number; }
export class PlanPanelQuery {
  constructor(private readonly plans: PlanStore, private readonly tasks: TaskQueryService, private readonly schedulingView: (plan: PlanRecord) => { slots: number } | undefined = () => undefined) {}
  list(): PlanRecord[] { return this.plans.list(); }
  get(id: string): PlanPanelSnapshot | undefined {
    const plan = this.plans.get(id); if (!plan) return undefined;
    const tasks: Record<string, DelegationThread | undefined> = Object.create(null);
    for (const node of plan.nodes) if (node.threadId) {
      const task = this.tasks.getFreshTask(node.threadId);
      if (task?.planRef?.planId === id && task.planRef.nodeId === node.id) tasks[node.id] = task;
    }
    return { plan, tasks, slots: this.schedulingView(plan)?.slots };
  }
}
