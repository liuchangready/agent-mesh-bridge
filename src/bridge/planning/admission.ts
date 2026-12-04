import { PlanNode, PlanRecord, derivePlanState } from './types';

/** Facts must be freshly queried by the caller; an absent status is unknown. */
export interface PlanAdmissionFacts {
  taskStatus: ReadonlyMap<string, string>;
  /** Other accepted dispatches which have not yet become dispatching nodes. */
  acceptedNodeIds: ReadonlySet<string>;
  maxActiveTasksCap: number;
}

export type PlanAdmissionResult =
  | { allowed: true }
  | { allowed: false; reason: 'PLAN_NOT_RUNNING' | 'UNKNOWN_NODE' | 'ALREADY_PENDING' | 'NOT_READY' | 'NO_SLOT' | 'EXCLUSIVE_GROUP' };

export function planSchedulingView(plan: PlanRecord, facts: PlanAdmissionFacts) {
  const active = plan.nodes.filter(n => n.state === 'dispatching' || n.state === 'active' || !!plan.replaceIntents?.some(i => i.intentId === n.pendingIntentId && i.state === 'executing') || facts.acceptedNodeIds.has(n.id));
  const counted = active.filter(n => plan.policy.countWaitingAsActive || n.state !== 'active' || !n.threadId || !['paused', 'wait_decision'].includes(facts.taskStatus.get(n.threadId) || ''));
  return { slots: Math.max(0, Math.min(plan.policy.maxActiveTasks, facts.maxActiveTasksCap) - counted.length),
    dispatchable: plan.nodes.filter(n => checkPlanDispatchAdmission(plan, n.id, facts).allowed).map(n => n.id),
    waiting: plan.nodes.filter(n => n.threadId && ['paused', 'wait_decision'].includes(facts.taskStatus.get(n.threadId) || '')).map(n => n.id) };
}

/** Pure admission check. The caller must repeat it inside the revision-checked
 * plan mutation; this result alone never authorizes a dispatch side effect. */
export function checkPlanDispatchAdmission(plan: PlanRecord, nodeId: string, facts: PlanAdmissionFacts): PlanAdmissionResult {
  if (plan.status !== 'running') return { allowed: false, reason: 'PLAN_NOT_RUNNING' };
  const current = derivePlanState(plan);
  const node = current.nodes.find(item => item.id === nodeId);
  if (!node) return { allowed: false, reason: 'UNKNOWN_NODE' };
  if (node.pendingIntentId || facts.acceptedNodeIds.has(nodeId)) return { allowed: false, reason: 'ALREADY_PENDING' };
  if (node.state !== 'ready') return { allowed: false, reason: 'NOT_READY' };
  if (!Number.isSafeInteger(facts.maxActiveTasksCap) || facts.maxActiveTasksCap < 1 ||
      !Number.isSafeInteger(plan.policy.maxActiveTasks) || plan.policy.maxActiveTasks < 1) throw new Error('Invalid plan concurrency limit');

  const occupied = (item: PlanNode): boolean => item.state === 'dispatching' || item.state === 'active' || !!plan.replaceIntents?.some(i => i.intentId === item.pendingIntentId && i.state === 'executing') || facts.acceptedNodeIds.has(item.id);
  const active = current.nodes.filter(occupied);
  if (node.exclusiveGroup && active.some(item => item.exclusiveGroup === node.exclusiveGroup)) {
    return { allowed: false, reason: 'EXCLUSIVE_GROUP' };
  }
  const counted = active.filter(item => {
    if (plan.policy.countWaitingAsActive || item.state !== 'active' || !item.threadId) return true;
    const status = facts.taskStatus.get(item.threadId);
    return status !== 'paused' && status !== 'wait_decision';
  });
  if (counted.length >= Math.min(plan.policy.maxActiveTasks, facts.maxActiveTasksCap)) return { allowed: false, reason: 'NO_SLOT' };
  return { allowed: true };
}
