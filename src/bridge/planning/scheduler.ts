import { randomUUID } from 'crypto';
import { createHash } from 'crypto';
import { DelegationThread, DispatchTaskParams, PlanRef } from '../types';
import { PlanDispatchReconciliation } from '../plan-dispatch-journal';
import { checkPlanDispatchAdmission } from './admission';
import { PlanRevisionConflict, PlanStore } from './store';
import { PlanDispatchIntent, PlanRecord, derivePlanState } from './types';

/** The task-side reconciliation has verified the reservation against `saved`.
 * Compare only its immutable binding with the subsequent fresh task query. */
function matchesReservedTask(ref: PlanRef, threadId: string, saved: DelegationThread, fresh: DelegationThread): boolean {
  const matchesRef = (task: DelegationThread) => task.planRef?.planId === ref.planId && task.planRef.nodeId === ref.nodeId &&
    task.planRef.attemptNo === ref.attemptNo && task.planRef.intentId === ref.intentId;
  const target = saved.worktree?.deliveryTarget; const freshTarget = fresh.worktree?.deliveryTarget;
  return saved.threadId === threadId && fresh.threadId === threadId && matchesRef(saved) && matchesRef(fresh) &&
    !!saved.workspace?.id && saved.workspace.id === fresh.workspace?.id &&
    !!saved.workspace.rootPath && saved.workspace.rootPath === fresh.workspace.rootPath &&
    !!saved.workspace.executionPath && saved.workspace.executionPath === fresh.workspace.executionPath &&
    !!saved.worktree?.path && saved.worktree.path === fresh.worktree?.path &&
    saved.worktree.path === saved.workspace.executionPath && fresh.worktree.path === fresh.workspace.executionPath &&
    !!saved.worktree.commonDir && saved.worktree.commonDir === fresh.worktree.commonDir &&
    !!target?.ref && target.ref === freshTarget?.ref && !!target.repositoryPath && target.repositoryPath === freshTarget.repositoryPath;
}

export interface PlanSchedulerDependencies {
  store: PlanStore;
  dispatch(params: DispatchTaskParams, ref: PlanRef): Promise<PlanDispatchReconciliation>;
  reconcile(ref: PlanRef): PlanDispatchReconciliation;
  getTask(threadId: string): DelegationThread | undefined;
  /** Verify actual Git delivery against the pinned target, including no-change results. */
  delivered(task: Extract<PlanDispatchReconciliation, { state: 'created' }>['task'], plan: PlanRecord): boolean;
  maxActiveTasksCap(): number;
  onEvents?(plan: PlanRecord): void;
}

/** Internal host API. Public protocol authentication is a separate work package. */
export class PlanScheduler {
  private readonly running = new Map<string, Promise<void>>();
  private readonly dirty = new Set<string>();
  private disposed = false;
  constructor(private readonly deps: PlanSchedulerDependencies) {}

  async acceptDispatch(planId: string, nodeId: string, by: 'pm' | 'user', briefAddendum?: string, intentId: string = randomUUID()): Promise<PlanDispatchIntent> {
    if (!intentId || (briefAddendum && Buffer.byteLength(briefAddendum, 'utf8') > 8192)) throw new Error('Invalid dispatch intent');
    for (;;) {
      const plan = await this.deps.store.sync(planId);
      const existing = plan.dispatchIntents?.find(i => i.intentId === intentId);
      if (existing) { if (existing.nodeId !== nodeId || existing.by !== by || existing.briefAddendum !== briefAddendum) throw new Error('Intent identity conflict'); return existing; }
      const statuses = this.statuses(plan);
      const reservations = new Set((plan.dispatchIntents || []).filter(i => i.state === 'accepted').map(i => i.nodeId));
      const result = checkPlanDispatchAdmission(plan, nodeId, { taskStatus: statuses, acceptedNodeIds: reservations, maxActiveTasksCap: this.deps.maxActiveTasksCap() });
      if (!result.allowed) throw new Error(result.reason);
      const intent: PlanDispatchIntent = { intentId, nodeId, by, briefAddendum, acceptedAt: new Date().toISOString(), state: 'accepted' };
      try { await this.deps.store.update(planId, plan.revision, p => { (p.dispatchIntents ??= []).push(intent); }); this.trigger(planId); return intent; }
      catch (error) { if (!(error instanceof PlanRevisionConflict)) throw error; }
    }
  }
  private statuses(plan: PlanRecord): Map<string, string> {
    const result = new Map<string, string>();
    for (const node of plan.nodes) {
      const attempt = node.attempts.find(a => a.intentId === node.pendingIntentId) || node.attempts.at(-1);
      if (!attempt || !node.threadId) continue;
      try { const ref = { planId: plan.planId, nodeId: node.id, attemptNo: attempt.attemptNo, intentId: attempt.intentId }; const evidence = this.deps.reconcile(ref);
        if (evidence.state === 'created' && evidence.threadId === node.threadId) { const fresh = this.deps.getTask(node.threadId); if (fresh && matchesReservedTask(ref, evidence.threadId, evidence.task, fresh)) result.set(node.threadId, fresh.status); }
      } catch { /* Unknown status remains occupied. */ }
    }
    return result;
  }
  hasEligibleNode(plan: PlanRecord): boolean {
    const accepted = new Set((plan.dispatchIntents || []).filter(i => i.state === 'accepted').map(i => i.nodeId));
    const facts = { taskStatus: this.statuses(plan), acceptedNodeIds: accepted, maxActiveTasksCap: this.deps.maxActiveTasksCap() };
    return plan.nodes.some(node => checkPlanDispatchAdmission(plan, node.id, facts).allowed);
  }
  schedulingView(plan: PlanRecord): { slots: number; dispatchable: string[]; waiting: string[] } {
    const statuses = this.statuses(plan); const accepted = new Set((plan.dispatchIntents || []).filter(i => i.state === 'accepted').map(i => i.nodeId));
    const active = plan.nodes.filter(n => n.state === 'dispatching' || n.state === 'active' || accepted.has(n.id));
    const counted = active.filter(n => plan.policy.countWaitingAsActive || n.state !== 'active' || !n.threadId || !['paused', 'wait_decision'].includes(statuses.get(n.threadId) || ''));
    const facts = { taskStatus: statuses, acceptedNodeIds: accepted, maxActiveTasksCap: this.deps.maxActiveTasksCap() };
    return { slots: Math.max(0, Math.min(plan.policy.maxActiveTasks, facts.maxActiveTasksCap) - counted.length), dispatchable: plan.nodes.filter(n => checkPlanDispatchAdmission(plan, n.id, facts).allowed).map(n => n.id), waiting: plan.nodes.filter(n => n.threadId && ['paused', 'wait_decision'].includes(statuses.get(n.threadId) || '')).map(n => n.id) };
  }
  readyWakeKey(plan: PlanRecord): string | undefined {
    if (!this.hasEligibleNode(plan)) return undefined;
    return createHash('sha256').update(JSON.stringify({ nodes: plan.nodes, intents: plan.dispatchIntents, policy: plan.policy,
      statuses: [...this.statuses(plan).entries()].sort(), cap: this.deps.maxActiveTasksCap() })).digest('hex');
  }
  trigger(id: string): void {
    if (this.disposed) return;
    if (this.running.has(id)) { this.dirty.add(id); return; }
    const promise = this.reconcile(id).catch(e => console.error('[PlanScheduler]', id, e)).finally(() => { this.running.delete(id); if (this.dirty.delete(id)) this.trigger(id); });
    this.running.set(id, promise);
  }
  async scan(): Promise<void> { for (const plan of this.deps.store.list()) this.trigger(plan.planId); }
  dispose(): void { this.disposed = true; }

  async reconcile(id: string): Promise<void> {
    await this.deps.store.withSchedulerLock(id, async () => {
      await this.deps.store.sync(id);
      for (;;) {
        const plan = this.deps.store.get(id); if (!plan) return;
        let changed = false;
        for (const node of plan.nodes.filter(n => n.state === 'dispatching' || n.state === 'active')) {
          const attempt = node.attempts.find(a => a.intentId === node.pendingIntentId) || node.attempts.at(-1);
          if (!attempt) { await this.attention(plan, 'Missing dispatch attempt'); return; }
          const ref = { planId: id, nodeId: node.id, attemptNo: attempt.attemptNo, intentId: attempt.intentId };
          let evidence: PlanDispatchReconciliation;
          try { evidence = this.deps.reconcile(ref); } catch (error) { evidence = { state: 'unknown', reason: String(error) }; }
          if (evidence.state === 'in_progress') {
            if (attempt.threadId && attempt.threadId !== evidence.threadId) { await this.attention(plan, 'In-progress task identity conflicts with the recorded attempt'); return; }
            if (!attempt.threadId) { await this.change(plan, p => { p.nodes.find(x => x.id === node.id)!.attempts.find(x => x.intentId === attempt.intentId)!.threadId = evidence.threadId; }); changed = true; break; }
            continue;
          }
          if (evidence.state === 'unknown' || (evidence.state === 'created' && ((node.threadId && node.threadId !== evidence.threadId) || (attempt.threadId && attempt.threadId !== evidence.threadId)))) {
            await this.attention(plan, evidence.state === 'unknown' ? evidence.reason : 'Task identity conflicts with the recorded attempt'); return;
          }
          if (evidence.state === 'no_side_effects') {
            if (node.threadId || node.state === 'active') { await this.attention(plan, 'A bound task lacks matching dispatch evidence'); return; }
            if (plan.status === 'paused') return;
            await this.change(plan, p => { const n = p.nodes.find(x => x.id === node.id)!; const a = n.attempts.find(x => x.intentId === attempt.intentId)!; a.result = 'execution_failed'; a.error = 'Dispatch produced no side effects'; n.state = 'ready'; delete n.pendingIntentId; const i = p.dispatchIntents?.find(x => x.intentId === attempt.intentId); if (i) { i.state = 'execution_failed'; i.error = a.error; } this.event(p, 'intent_failed', n.id, attempt.intentId, a.error); }); changed = true; break;
          }
          let task: DelegationThread | undefined;
          try { task = this.deps.getTask(evidence.threadId); } catch { /* Fail closed below. */ }
          if (!task || !matchesReservedTask(ref, evidence.threadId, evidence.task, task)) { await this.attention(plan, 'Task query and dispatch evidence disagree'); return; }
          let delivered = false;
          if (task.status === 'completed') { try { delivered = this.deps.delivered(task, plan); } catch { delivered = false; } if (!delivered) { await this.attention(plan, 'Completed task delivery cannot be verified'); return; } }
          if (node.state === 'dispatching' || (delivered && node.state !== 'completed')) {
            await this.change(plan, p => { const n = p.nodes.find(x => x.id === node.id)!; const a = n.attempts.find(x => x.intentId === attempt.intentId)!; n.threadId = evidence.threadId; a.threadId = evidence.threadId; a.result = 'executed'; n.state = delivered ? 'completed' : 'active'; delete n.pendingIntentId; const i = p.dispatchIntents?.find(x => x.intentId === attempt.intentId); if (i) i.state = 'executed'; if (delivered) this.event(p, 'node_completed', n.id); const derived = derivePlanState(p); p.nodes = derived.nodes; p.status = derived.status; }); changed = true; break;
          }
        }
        if (changed) continue;
        if (plan.status !== 'running') return;
        const intent = plan.dispatchIntents?.find(i => i.state === 'accepted'); if (!intent) return;
        const other = new Set((plan.dispatchIntents || []).filter(i => i.state === 'accepted' && i.intentId !== intent.intentId).map(i => i.nodeId));
        const admission = checkPlanDispatchAdmission(plan, intent.nodeId, { taskStatus: this.statuses(plan), acceptedNodeIds: other, maxActiveTasksCap: this.deps.maxActiveTasksCap() });
        if (!admission.allowed) { await this.change(plan, p => { const i = p.dispatchIntents!.find(x => x.intentId === intent.intentId)!; i.state = 'rejected_at_execution'; i.error = admission.reason; this.event(p, 'intent_failed', i.nodeId, i.intentId, i.error); }); continue; }
        const node = plan.nodes.find(n => n.id === intent.nodeId)!;
        const attemptNo = Math.max(0, ...node.attempts.map(a => a.attemptNo)) + 1;
        const ref: PlanRef = { planId: id, nodeId: node.id, attemptNo, intentId: intent.intentId };
        const updated = await this.change(plan, p => { const n = p.nodes.find(x => x.id === node.id)!; n.pendingIntentId = intent.intentId; n.state = 'dispatching'; n.attempts.push({ attemptNo, action: 'dispatch', by: intent.by, intentId: intent.intentId, briefAddendum: intent.briefAddendum, at: new Date().toISOString(), result: 'accepted' }); p.dispatchIntents!.find(x => x.intentId === intent.intentId)!.state = 'executing'; });
        const prompt = [`[计划] ${updated.title} (${id}, 节点 ${node.id}, 第 ${attemptNo} 次尝试)`, updated.context, node.prompt, node.acceptance?.join('\n'), intent.briefAddendum].filter(Boolean).join('\n\n');
        const fresh = this.deps.store.get(id);
        if (!fresh) return;
        const currentNode = fresh.nodes.find(n => n.id === node.id);
        const currentIntent = fresh.dispatchIntents?.find(i => i.intentId === intent.intentId);
        const currentAttempt = currentNode?.attempts.find(a => a.intentId === intent.intentId && a.attemptNo === attemptNo);
        if (!currentNode || currentNode.state !== 'dispatching' || currentNode.pendingIntentId !== intent.intentId || !currentAttempt || currentIntent?.state !== 'executing') return;
        if (fresh.status !== 'running') return;
        const check = structuredClone(fresh); const candidate = check.nodes.find(n => n.id === node.id)!;
        candidate.state = 'ready'; delete candidate.pendingIntentId;
        const pending = new Set((check.dispatchIntents || []).filter(i => i.state === 'accepted' && i.intentId !== intent.intentId).map(i => i.nodeId));
        const verified = checkPlanDispatchAdmission(check, node.id, { taskStatus: this.statuses(check), acceptedNodeIds: pending, maxActiveTasksCap: this.deps.maxActiveTasksCap() });
        if (!verified.allowed) {
          let evidence: PlanDispatchReconciliation;
          try { evidence = this.deps.reconcile(ref); } catch { return; }
          if (evidence.state !== 'no_side_effects') continue;
          try { await this.change(fresh, p => { const n = p.nodes.find(x => x.id === node.id)!; const a = n.attempts.find(x => x.intentId === intent.intentId && x.attemptNo === attemptNo)!; a.result = 'rejected'; a.error = verified.reason; n.state = 'pending'; delete n.pendingIntentId; const i = p.dispatchIntents!.find(x => x.intentId === intent.intentId)!; i.state = 'rejected_at_execution'; i.error = verified.reason; this.event(p, 'intent_failed', n.id, i.intentId, verified.reason); p.nodes = derivePlanState(p).nodes; }); }
          catch (error) { if (!(error instanceof PlanRevisionConflict)) throw error; }
          continue;
        }
        try { await this.deps.dispatch({ title: node.title, prompt, targetAgent: node.agent, initiatorAgent: node.reviewer, workspaceId: updated.workspaceId, targetBranch: updated.deliveryTarget.replace(/^refs\/heads\//, ''), templateId: node.templateId }, ref); } catch { /* Reconcile durable evidence; exceptions do not establish absence of side effects. */ }
      }
    });
  }
  private async change(plan: PlanRecord, fn: (p: PlanRecord) => void): Promise<PlanRecord> { const next = await this.deps.store.update(plan.planId, plan.revision, fn); this.deps.onEvents?.(next); return next; }
  private async attention(plan: PlanRecord, reason: string): Promise<void> { if (plan.status === 'needs_attention' && plan.statusReason === reason) return; await this.change(plan, p => { p.status = 'needs_attention'; p.statusReason = reason; }); }
  private event(plan: PlanRecord, type: 'node_completed' | 'intent_failed', nodeId: string, intentId?: string, message?: string): void { (plan.events ??= []).push({ seq: plan.nextEventSeq++, type, nodeId, intentId, message, at: new Date().toISOString() }); }
}
