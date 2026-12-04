import { randomUUID } from 'crypto';
import { createHash } from 'crypto';
import { DelegationThread, DispatchTaskParams, PlanRef, PlanRetargetReceipt, PlanRetryGuard, planRetryRetargetIsCurrent, samePlanRetryRetarget } from '../types';
import { PlanDispatchReconciliation } from '../plan-dispatch-journal';
import { checkPlanDispatchAdmission, planSchedulingView } from './admission';
import { PlanRevisionConflict, PlanStore } from './store';
import { PlanControlIntent, PlanDispatchIntent, PlanLocalAction, PlanLocalActionInput, PlanRecord, PlanReplaceIntent, PlanRetryIntent, PmTaskBinding, derivePlanState } from './types';
import { decodePmRequest, validatePmAmend } from './mcp';
import { PlanNodeRouteValidator } from './node-route';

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
function assertPmTaskBinding(plan: PlanRecord, nodeId: string, binding: PmTaskBinding): void {
  const node = plan.nodes.find(n => n.id === nodeId);
  const attempt = node?.attempts.slice().reverse().find(a => a.threadId === binding.threadId);
  if (!node || node.state !== binding.state || node.threadId !== binding.threadId || !attempt || attempt.attemptNo !== binding.attemptNo || attempt.intentId !== binding.intentId) throw new Error('PM_CONTROL_STALE_BINDING');
  if (binding.state === 'failed') {
    const failure = node.observedFailures?.slice().reverse().find(f => f.threadId === binding.threadId);
    if (!failure || failure.failureRevision !== binding.failureRevision) throw new Error('PM_CONTROL_STALE_BINDING');
  }
}

function sameLocalAction(a: PlanLocalActionInput, b: PlanLocalActionInput): boolean {
  if (a.type === 'skip' && b.type === 'skip') return a.nodeId === b.nodeId && a.reason === b.reason;
  if (a.type === 'escalate' && b.type === 'escalate') return a.message === b.message;
  if (a.type === 'revoke' && b.type === 'revoke') return a.targetIntentId === b.targetIntentId;
  return false;
}

function retargetBinding(receipt: PlanRetargetReceipt): NonNullable<PlanRetryGuard['retarget']> {
  return { targetAgent: receipt.targetAgent, targetModel: receipt.targetModel, receiverSessionId: receipt.receiverSessionId, reason: receipt.reason, acceptedAt: receipt.acceptedAt };
}
function retargetReceiptFor(task: DelegationThread, intent: PlanRetryIntent): PlanRetargetReceipt | undefined {
  return task.planRetargetReceipts?.find(r => r.intentId === intent.intentId && r.targetAgent === intent.targetAgent && r.reason === intent.retargetReason && r.failureRevision === intent.guard.failureRevision && (r.stage || 'execution') === (intent.guard.stage || 'execution') && r.planRef.planId === intent.guard.planRef.planId && r.planRef.nodeId === intent.guard.planRef.nodeId && r.planRef.attemptNo === intent.guard.planRef.attemptNo && r.planRef.intentId === intent.guard.planRef.intentId);
}

export interface PlanSchedulerDependencies {
  store: PlanStore;
  dispatch(params: DispatchTaskParams, ref: PlanRef, source?: import('../types').PlanReplacementGuard): Promise<PlanDispatchReconciliation>;
  settleReplacement?(source: import('../types').PlanReplacementGuard, expected: 'created' | 'no_side_effects', proof?: import('../types').PlanReplacementCreatedProof): Promise<void>;
  hasDispatchReservation?(ref: PlanRef): boolean;
  reconcile(ref: PlanRef): PlanDispatchReconciliation;
  getTask(threadId: string): DelegationThread | undefined;
  /** Only true is deletion proof; missing, unreadable or absent evidence is false. */
  isTaskDeleted?(threadId: string): boolean;
  getDeletedTaskEvidence?(threadId: string): import('../types').PlanDeletedDispatchEvidence | undefined;
  pauseTask?(threadId: string, guard: import('../types').PlanPauseGuard): Promise<unknown>;
  retryTask?(threadId: string, guard: import('../types').PlanRetryGuard): Promise<unknown>;
  retargetTask?(threadId: string, guard: import('../types').PlanRetargetGuard, reason: string): Promise<unknown>;
  /** Verify actual Git delivery against the pinned target, including no-change results. */
  delivered(task: Extract<PlanDispatchReconciliation, { state: 'created' }>['task'], plan: PlanRecord): boolean;
  maxActiveTasksCap(): number;
  onEvents?(plan: PlanRecord): void;
  validateNodeRoute?: PlanNodeRouteValidator;
}

/** Read task status only after the reservation and the fresh row agree. */
export function verifiedPlanTaskStatuses(plan: PlanRecord, deps: Pick<PlanSchedulerDependencies, 'reconcile' | 'getTask'>): Map<string, string> {
  const result = new Map<string, string>();
  for (const node of plan.nodes) {
    const attempt = node.attempts.find(a => a.intentId === node.pendingIntentId) || (node.threadId ? node.attempts.slice().reverse().find(a => a.threadId === node.threadId) : node.attempts.at(-1));
    if (!attempt || !node.threadId) continue;
    try { const ref = { planId: plan.planId, nodeId: node.id, attemptNo: attempt.attemptNo, intentId: attempt.intentId }; const evidence = deps.reconcile(ref);
      if (evidence.state === 'created' && evidence.threadId === node.threadId) { const fresh = deps.getTask(node.threadId); if (fresh && matchesReservedTask(ref, evidence.threadId, evidence.task, fresh)) result.set(node.threadId, fresh.status); }
    } catch { /* Unknown status remains occupied. */ }
  }
  return result;
}

/** Internal host API. Public protocol authentication is a separate work package. */
export class PlanScheduler {
  private readonly running = new Map<string, Promise<void>>();
  private readonly dirty = new Set<string>();
  private disposed = false;
  constructor(private readonly deps: PlanSchedulerDependencies) {}

  /** Fresh durable snapshot and the host's current scheduling view. */
  async query(planId: string): Promise<{ plan: PlanRecord; scheduling: ReturnType<PlanScheduler['schedulingView']> }> {
    const plan = await this.deps.store.sync(planId);
    return { plan, scheduling: this.schedulingView(plan) };
  }

  async acceptRetry(planId: string, nodeId: string, threadId: string, expectedFailureRevision: number, by: 'pm' | 'user', intentId: string, targetAgent?: import('./types').PlanAgent, retargetReason?: string, binding?: PmTaskBinding): Promise<PlanRetryIntent> {
    if (!/^[A-Za-z0-9_-]{1,128}$/.test(intentId) || !Number.isSafeInteger(expectedFailureRevision) || expectedFailureRevision < 1 || !['pm', 'user'].includes(by) || !threadId || !nodeId) throw new Error('Invalid retry intent');
    const result = await this.deps.store.withSchedulerLock(planId, async () => {
      for (;;) {
        const plan = await this.deps.store.sync(planId); const prior = plan.retryIntents?.find(i => i.intentId === intentId);
        if (prior) { if (prior.nodeId !== nodeId || prior.threadId !== threadId || prior.by !== by || prior.guard.failureRevision !== expectedFailureRevision || prior.targetAgent !== targetAgent || prior.retargetReason !== retargetReason) throw new Error('Intent identity conflict'); return prior; }
        if (binding) assertPmTaskBinding(plan, nodeId, binding);
        if (plan.dispatchIntents?.some(i => i.intentId === intentId) || plan.replaceIntents?.some(i => i.intentId === intentId) || plan.controlIntents?.some(i => i.intentId === intentId) || plan.localActions?.some(i => i.intentId === intentId)) throw new Error('Intent identity conflict');
        if (plan.status !== 'running' || !this.deps.retryTask) throw new Error('Plan retry is unavailable');
        const node = plan.nodes.find(n => n.id === nodeId); if (!node || node.state !== 'failed' || node.threadId !== threadId || node.pendingIntentId) throw new Error('Node is not eligible for retry');
        if (node.retriesUsed >= plan.policy.maxRetriesPerNode) throw new Error('Node retry budget exhausted');
        const attempt = node.attempts.slice().reverse().find(a => a.threadId === threadId); const ref = attempt && { planId, nodeId, attemptNo: attempt.attemptNo, intentId: attempt.intentId };
        let task: DelegationThread | undefined; let evidence: PlanDispatchReconciliation | undefined; try { task = this.deps.getTask(threadId); if (ref) evidence = this.deps.reconcile(ref); } catch { /* Fail closed. */ }
        if (!ref || !task || evidence?.state !== 'created' || evidence.threadId !== threadId || !matchesReservedTask(ref, threadId, evidence.task, task) || task.status !== 'failed' || !task.failure || task.failureRevision !== expectedFailureRevision || task.execution?.version !== 2 || !this.supportedRetry(task) || task.execution.run || task.execution.next || task.execution.queue || !node.observedFailures?.some(f => f.threadId === threadId && f.failureRevision === expectedFailureRevision)) throw new Error('Stable retryable failure is not confirmed');
        if (targetAgent && (!['codex', 'claude_code', 'antigravity', 'deepseek_harness'].includes(targetAgent) || !this.deps.retargetTask || task.targetAgent === targetAgent || task.failure.stage === 'merge' || typeof retargetReason !== 'string' || !retargetReason.trim() || Buffer.byteLength(retargetReason, 'utf8') > 8192)) throw new Error('Plan retarget is unavailable');
        const intent: PlanRetryIntent = { intentId, nodeId, threadId, by, guard: { intentId, planRef: ref, failureRevision: expectedFailureRevision, stage: task.failure.stage }, ...(targetAgent ? { targetAgent, retargetReason } : {}), acceptedAt: new Date().toISOString(), state: 'accepted' };
        try { await this.deps.store.update(planId, plan.revision, p => { const n = p.nodes.find(n => n.id === nodeId)!; n.retriesUsed++; n.pendingIntentId = intentId; (p.retryIntents ??= []).push(intent); }); return intent; } catch (e) { if (!(e instanceof PlanRevisionConflict)) throw e; }
      }
    }); this.trigger(planId); return result;
  }
  async acceptRetarget(planId: string, nodeId: string, threadId: string, failureRevision: number, targetAgent: import('./types').PlanAgent, reason: string, by: 'pm' | 'user', intentId: string, binding?: PmTaskBinding): Promise<PlanRetryIntent> {
    if (!['codex', 'claude_code', 'antigravity', 'deepseek_harness'].includes(targetAgent) || typeof reason !== 'string' || !reason.trim() || Buffer.byteLength(reason, 'utf8') > 8192) throw new Error('Invalid plan retarget intent');
    return this.acceptRetry(planId, nodeId, threadId, failureRevision, by, intentId, targetAgent, reason, binding);
  }
  private supportedRetry(task: DelegationThread): boolean {
    const stage = task.failure?.stage; const phase = task.execution?.phase;
    if (task.reviewBlocked || (task.decision && !task.decision.answer)) return false;
    return (stage === 'execution' && phase === 'develop') || ((stage === 'review' || stage === 'bootstrap') && phase === 'review') || (stage === 'merge' && phase === 'merge' && task.failure?.code === 'VALIDATION_FAILED');
  }

  async acceptReplace(planId: string, nodeId: string, by: 'pm' | 'user', reason: string, briefAddendum: string, intentId: string, expected: number | { threadId: string; attemptNo: number; intentId: string }, binding?: PmTaskBinding): Promise<PlanReplaceIntent> {
    const validExpected = typeof expected === 'number' ? Number.isSafeInteger(expected) && expected > 0 : !!expected && typeof expected.threadId === 'string' && !!expected.threadId && Number.isSafeInteger(expected.attemptNo) && expected.attemptNo > 0 && typeof expected.intentId === 'string' && !!expected.intentId;
    if (!/^[A-Za-z0-9_-]{1,128}$/.test(intentId) || !validExpected || !['pm', 'user'].includes(by) || typeof reason !== 'string' || !reason.trim() || typeof briefAddendum !== 'string' || !briefAddendum.trim() || Buffer.byteLength(reason, 'utf8') > 8192 || Buffer.byteLength(briefAddendum, 'utf8') > 8192) throw new Error('Invalid replacement intent');
    const intent = await this.deps.store.withSchedulerLock(planId, async () => {
      for (;;) {
        const plan = await this.deps.store.sync(planId);
        const existing = plan.replaceIntents?.find(i => i.intentId === intentId);
        if (existing) { const same = typeof expected === 'number' ? existing.failureRevision === expected && !existing.detachedAttempt : existing.failureRevision === undefined && existing.oldThreadId === expected.threadId && existing.detachedAttempt?.attemptNo === expected.attemptNo && existing.detachedAttempt.intentId === expected.intentId; if (existing.nodeId !== nodeId || existing.by !== by || existing.reason !== reason || existing.briefAddendum !== briefAddendum || !same) throw new Error('Intent identity conflict'); return existing; }
        if (binding) assertPmTaskBinding(plan, nodeId, binding);
        if (plan.dispatchIntents?.some(i => i.intentId === intentId) || plan.controlIntents?.some(i => i.intentId === intentId) || plan.localActions?.some(i => i.intentId === intentId) || plan.retryIntents?.some(i => i.intentId === intentId)) throw new Error('Intent identity conflict');
        if (plan.status !== 'running') throw new Error('Plan is not running');
        const node = plan.nodes.find(n => n.id === nodeId);
        if (!node || !['failed', 'detached'].includes(node.state) || !node.threadId || node.pendingIntentId) throw new Error('Node is not eligible for replacement');
        if (node.retriesUsed >= plan.policy.maxRetriesPerNode) throw new Error('Node retry budget exhausted');
        const attempt = node.attempts.slice().reverse().find(a => a.threadId === node.threadId); let task: DelegationThread | undefined; try { task = this.deps.getTask(node.threadId); } catch { /* fail closed */ }
        const ref = attempt && { planId, nodeId, attemptNo: attempt.attemptNo, intentId: attempt.intentId };
        let evidence: PlanDispatchReconciliation | undefined; try { if (ref) evidence = this.deps.reconcile(ref); } catch { /* fail closed */ }
        if (node.state === 'detached') {
          let deleted = false; try { deleted = this.deps.isTaskDeleted?.(node.threadId) === true; } catch { /* fail closed */ }
          if (typeof expected === 'number' || !deleted || !attempt || attempt.result !== 'executed' || expected.threadId !== node.threadId || expected.attemptNo !== attempt.attemptNo || expected.intentId !== attempt.intentId) throw new Error('Detached task deletion is not confirmed');
        } else if (typeof expected !== 'number' || !ref || !task || attempt?.threadId !== node.threadId || evidence?.state !== 'created' || evidence.threadId !== node.threadId || !matchesReservedTask(ref, evidence.threadId, evidence.task, task) || task.status !== 'failed' || !task.failure || task.failureRevision !== expected || task.execution?.run || task.execution?.next || task.execution?.queue || !node.observedFailures?.some(f => f.threadId === task.threadId && f.failureRevision === task.failureRevision)) throw new Error('Stable task failure is not confirmed');
        const next: PlanReplaceIntent = { intentId, nodeId, by, reason, briefAddendum, oldThreadId: node.threadId, ...(typeof expected === 'number' ? { failureRevision: expected } : { detachedAttempt: { attemptNo: expected.attemptNo, intentId: expected.intentId } }), attemptNo: Math.max(0, ...node.attempts.map(a => a.attemptNo)) + 1, acceptedAt: new Date().toISOString(), state: 'accepted' };
        try { await this.deps.store.update(planId, plan.revision, p => { const n = p.nodes.find(n => n.id === nodeId)!; n.retriesUsed++; n.pendingIntentId = intentId; n.attempts.push({ attemptNo: next.attemptNo, action: 'replace', by, intentId, briefAddendum, at: next.acceptedAt, result: 'accepted' }); (p.replaceIntents ??= []).push(next); }); return next; }
        catch (error) { if (!(error instanceof PlanRevisionConflict)) throw error; }
      }
    });
    this.trigger(planId); return intent;
  }

  /** Plan-only controls serialize with dispatch admission. In-flight tasks remain untouched. */
  async control(planId: string, type: PlanControlIntent['type'], intentId: string, options?: { pauseInFlight?: boolean }): Promise<PlanControlIntent> {
    if (!/^[A-Za-z0-9_-]{1,128}$/.test(intentId) || !['start', 'pause', 'resume', 'cancel'].includes(type)) throw new Error('Invalid control intent');
    if (options?.pauseInFlight && (type !== 'pause' || !this.deps.pauseTask)) throw new Error('Plan task pause is unavailable');
    const result = await this.deps.store.withSchedulerLock(planId, async () => {
      for (;;) {
        const plan = await this.deps.store.sync(planId);
        const prior = plan.controlIntents?.find(i => i.intentId === intentId);
        if (prior) { if (prior.type !== type || !!prior.pauseInFlight !== !!options?.pauseInFlight) throw new Error('Intent identity conflict'); return prior; }
        if (plan.dispatchIntents?.some(i => i.intentId === intentId) || plan.localActions?.some(i => i.intentId === intentId) || plan.replaceIntents?.some(i => i.intentId === intentId) || plan.retryIntents?.some(i => i.intentId === intentId)) throw new Error('Intent identity conflict');
        if (type === 'start' && (plan.status !== 'draft' || plan.pm.turn || plan.nodes.some(n => n.threadId || n.pendingIntentId || n.attempts.length || !['pending', 'ready', 'blocked'].includes(n.state)) || (plan.dispatchIntents?.length || 0) > 0 || (plan.retryIntents?.length || 0) > 0 || (plan.replaceIntents?.length || 0) > 0)) throw new Error('Plan is not a clean draft');
        if (type === 'pause' && plan.status !== 'running') throw new Error('Plan is not running');
        if (type === 'resume' && plan.status !== 'paused' && !(plan.status === 'needs_attention' && plan.attentionOrigin === 'reconciliation' && this.reconciliationResolved(plan))) throw new Error('Plan is not paused or reconciliation evidence remains unresolved');
        if (type === 'cancel' && ['cancelled', 'completed', 'failed'].includes(plan.status)) throw new Error('Plan is terminal');
        const intent: PlanControlIntent = { intentId, type, by: 'user', state: 'executed', acceptedAt: new Date().toISOString() };
        if (options?.pauseInFlight) {
          intent.pauseInFlight = true; intent.pauseTargets = [];
          for (const node of plan.nodes.filter(n => n.state === 'active' && n.threadId)) {
            const attempt = node.attempts.slice().reverse().find(a => a.threadId === node.threadId); const ref = attempt && { planId, nodeId: node.id, attemptNo: attempt.attemptNo, intentId: attempt.intentId };
            let task: DelegationThread | undefined; let evidence: PlanDispatchReconciliation | undefined; try { if (ref) evidence = this.deps.reconcile(ref); task = this.deps.getTask(node.threadId!); } catch { /* Unknown is retained. */ }
            if (task?.status === 'wait_decision' || task?.status === 'completed' || task?.status === 'failed' || task?.status === 'paused') continue;
            if (!ref || !task || evidence?.state !== 'created' || evidence.threadId !== node.threadId || !matchesReservedTask(ref, evidence.threadId, evidence.task, task) || task.execution?.version !== 2) { intent.pauseTargets.push({ threadId: node.threadId!, state: 'unknown' }); continue; }
            intent.pauseTargets.push({ threadId: node.threadId!, state: 'pending', guard: { intentId: `${intentId}_${node.id}`, planRef: ref, generation: task.execution.generation, operationId: task.execution.operationId, runId: task.execution.run?.id } });
          }
        }
        try {
          const updated = await this.deps.store.update(planId, plan.revision, p => {
            (p.controlIntents ??= []).push(intent);
            p.status = type === 'pause' ? 'paused' : type === 'cancel' ? 'cancelled' : 'running';
            if (type === 'resume' || type === 'cancel') for (const control of p.controlIntents) for (const target of control.pauseTargets || []) if (target.state === 'pending') { target.state = 'revoked'; target.error = type === 'resume' ? 'Plan resumed' : 'Plan cancelled'; }
            if (type === 'resume' || type === 'start') { delete p.attentionOrigin; delete p.statusReason; (p.events ??= []).push({ seq: p.nextEventSeq++, type: 'plan_started', at: intent.acceptedAt }); const derived = derivePlanState(p); p.nodes = derived.nodes; p.status = derived.status; }
            if (type === 'cancel') {
              if (p.pm.turn) p.pm.turn.tokenValid = false;
              for (const i of p.dispatchIntents || []) if (i.state === 'accepted') { i.state = 'rejected_at_execution'; i.error = 'Plan cancelled'; }
              for (const i of p.retryIntents || []) if (i.state === 'accepted') { i.state = 'execution_failed'; i.error = 'Plan cancelled'; const n = p.nodes.find(n => n.id === i.nodeId); if (n?.pendingIntentId === i.intentId) { delete n.pendingIntentId; n.retriesUsed = Math.max(0, n.retriesUsed - 1); } }
              for (const i of p.replaceIntents || []) if (i.state === 'accepted') { i.state = 'execution_failed'; i.error = 'Plan cancelled'; const n = p.nodes.find(n => n.id === i.nodeId); if (n?.pendingIntentId === i.intentId) { delete n.pendingIntentId; n.retriesUsed = Math.max(0, n.retriesUsed - 1); const a = n.attempts.find(a => a.intentId === i.intentId); if (a) { a.result = 'rejected'; a.error = i.error; } } }
            }
          });
          this.deps.onEvents?.(updated);
          return intent;
        } catch (error) { if (!(error instanceof PlanRevisionConflict)) throw error; }
      }
    });
    this.trigger(planId); return result;
  }

  /** Execute a plan-local action atomically, serialized against dispatch. */
  async localAction(planId: string, intentId: string, by: 'pm' | 'user', input: PlanLocalActionInput, binding?: PmTaskBinding): Promise<PlanLocalAction> {
    if (!/^[A-Za-z0-9_-]{1,128}$/.test(intentId) || !['pm', 'user'].includes(by) || !input || !['skip', 'escalate', 'revoke'].includes(input.type)) throw new Error('Invalid local action');
    const text = input.type === 'skip' ? input.reason : input.type === 'escalate' ? input.message : input.targetIntentId;
    if (typeof text !== 'string' || !text.trim() || Buffer.byteLength(text, 'utf8') > 8192 || (input.type === 'skip' && (typeof input.nodeId !== 'string' || !input.nodeId))) throw new Error('Invalid local action parameters');
    if (input.type === 'revoke' && by !== 'user') throw new Error('Only users may revoke intents');
    const result = await this.deps.store.withSchedulerLock(planId, async () => {
      for (;;) {
        const plan = await this.deps.store.sync(planId);
        const previous = plan.localActions?.find(i => i.intentId === intentId);
        if (previous) { if (previous.by !== by || !sameLocalAction(previous.input, input) || (binding && JSON.stringify(previous.binding) !== JSON.stringify(binding))) throw new Error('Intent identity conflict'); return previous; }
        if (binding && input.type === 'skip') assertPmTaskBinding(plan, input.nodeId, binding);
        if (plan.dispatchIntents?.some(i => i.intentId === intentId) || plan.controlIntents?.some(i => i.intentId === intentId) || plan.replaceIntents?.some(i => i.intentId === intentId) || plan.retryIntents?.some(i => i.intentId === intentId)) throw new Error('Intent identity conflict');
        if (['cancelled', 'completed', 'failed'].includes(plan.status)) throw new Error('Plan is terminal');
        if (input.type === 'skip') {
          const node = plan.nodes.find(n => n.id === input.nodeId);
          if (!node || !['failed', 'detached'].includes(node.state) || node.pendingIntentId) throw new Error('Node cannot be skipped');
          if (binding?.state === 'detached' && this.deps.isTaskDeleted?.(binding.threadId) !== true) throw new Error('Detached task deletion is not confirmed');
          if (node.state === 'failed') {
            const attempt = node.attempts.slice().reverse().find(a => a.threadId === node.threadId);
            const ref = attempt && { planId, nodeId: node.id, attemptNo: attempt.attemptNo, intentId: attempt.intentId };
            const task = node.threadId && this.deps.getTask(node.threadId);
            let evidence: PlanDispatchReconciliation | undefined;
            try { if (ref) evidence = this.deps.reconcile(ref); } catch { /* Unknown evidence fails closed. */ }
            if (!ref || !task || attempt?.threadId !== node.threadId || evidence?.state !== 'created' || evidence.threadId !== node.threadId || !matchesReservedTask(ref, evidence.threadId, evidence.task, task) || task.status !== 'failed' || !task.failure || task.execution?.run || task.execution?.next || task.execution?.queue || !node.observedFailures?.some(f => f.threadId === task.threadId && f.failureRevision === task.failureRevision)) throw new Error('Stable task failure is not confirmed');
            if (binding && task.failureRevision !== binding.failureRevision) throw new Error('PM_CONTROL_STALE_BINDING');
          }
        }
        if (input.type === 'revoke' && !plan.dispatchIntents?.some(i => i.intentId === input.targetIntentId && i.state === 'accepted') && !plan.replaceIntents?.some(i => i.intentId === input.targetIntentId && i.state === 'accepted') && !plan.retryIntents?.some(i => i.intentId === input.targetIntentId && i.state === 'accepted')) throw new Error('Intent is not pending');
        const action: PlanLocalAction = { intentId, by, input: structuredClone(input), state: 'executed', acceptedAt: new Date().toISOString(), ...(binding ? { binding: structuredClone(binding) } : {}) };
        try {
          const updated = await this.deps.store.update(planId, plan.revision, p => {
            (p.localActions ??= []).push(action);
            if (input.type === 'skip') { const n = p.nodes.find(n => n.id === input.nodeId)!; n.state = 'skipped'; n.skippedReason = input.reason; const derived = derivePlanState(p); p.nodes = derived.nodes; p.status = derived.status; }
            if (input.type === 'escalate') { p.status = 'needs_attention'; p.statusReason = input.message; p.attentionOrigin = 'user'; }
            if (input.type === 'revoke') { const i = p.dispatchIntents?.find(i => i.intentId === input.targetIntentId); if (i) { i.state = 'rejected_at_execution'; i.error = 'Revoked by user'; } const replacement = p.replaceIntents?.find(i => i.intentId === input.targetIntentId); if (replacement) { const n = p.nodes.find(n => n.id === replacement.nodeId); if (!n || n.pendingIntentId !== replacement.intentId || n.retriesUsed < 1) throw new Error('Replacement reservation is inconsistent'); replacement.state = 'execution_failed'; replacement.error = 'Revoked by user'; delete n.pendingIntentId; n.retriesUsed--; const a = n.attempts.find(a => a.intentId === replacement.intentId); if (!a) throw new Error('Replacement attempt is missing'); a.result = 'rejected'; a.error = replacement.error; } }
            if (input.type === 'revoke') { const retry = p.retryIntents?.find(i => i.intentId === input.targetIntentId); if (retry) { const n = p.nodes.find(n => n.id === retry.nodeId); if (!n || n.pendingIntentId !== retry.intentId || n.retriesUsed < 1) throw new Error('Retry reservation is inconsistent'); retry.state = 'execution_failed'; retry.error = 'Revoked by user'; delete n.pendingIntentId; n.retriesUsed--; } }
          }); this.deps.onEvents?.(updated); return action;
        } catch (e) { if (!(e instanceof PlanRevisionConflict)) throw e; }
      }
    });
    this.trigger(planId); return result;
  }

  async acceptDispatch(planId: string, nodeId: string, by: 'pm' | 'user', briefAddendum?: string, intentId: string = randomUUID()): Promise<PlanDispatchIntent> {
    if (!intentId || (briefAddendum && Buffer.byteLength(briefAddendum, 'utf8') > 8192)) throw new Error('Invalid dispatch intent');
    for (;;) {
      const plan = await this.deps.store.sync(planId);
      if (plan.controlIntents?.some(i => i.intentId === intentId) || plan.localActions?.some(i => i.intentId === intentId) || plan.replaceIntents?.some(i => i.intentId === intentId) || plan.retryIntents?.some(i => i.intentId === intentId)) throw new Error('Intent identity conflict');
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
    return verifiedPlanTaskStatuses(plan, this.deps);
  }
  hasEligibleNode(plan: PlanRecord): boolean {
    const accepted = new Set((plan.dispatchIntents || []).filter(i => i.state === 'accepted').map(i => i.nodeId));
    const facts = { taskStatus: this.statuses(plan), acceptedNodeIds: accepted, maxActiveTasksCap: this.deps.maxActiveTasksCap() };
    return plan.nodes.some(node => checkPlanDispatchAdmission(plan, node.id, facts).allowed);
  }
  schedulingView(plan: PlanRecord): { slots: number; dispatchable: string[]; waiting: string[] } {
    const statuses = this.statuses(plan); const accepted = new Set((plan.dispatchIntents || []).filter(i => i.state === 'accepted').map(i => i.nodeId));
    const facts = { taskStatus: statuses, acceptedNodeIds: accepted, maxActiveTasksCap: this.deps.maxActiveTasksCap() };
    return planSchedulingView(plan, facts);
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
    for (const request of this.deps.store.listPmTaskControls(id)) {
      const plan = this.deps.store.get(id); if (!plan) return;
      if (plan.pmControlReceipts?.[request.intentId]) continue;
      const { action, binding, intentId } = request;
      const local = plan.localActions?.find(i => i.intentId === intentId);
      const retry = plan.retryIntents?.find(i => i.intentId === intentId);
      const replacement = plan.replaceIntents?.find(i => i.intentId === intentId);
      if (local || retry || replacement) {
        const matches = local ? action.type === 'skip' && local.by === 'pm' && local.input.type === 'skip' && local.input.nodeId === action.nodeId && local.input.reason === action.reason && JSON.stringify(local.binding) === JSON.stringify(binding) :
          retry ? (action.type === 'retry' || action.type === 'retarget') && retry.by === 'pm' && retry.nodeId === action.nodeId && retry.threadId === binding.threadId && retry.guard.failureRevision === binding.failureRevision && retry.guard.planRef.attemptNo === binding.attemptNo && retry.guard.planRef.intentId === binding.intentId && (action.type === 'retry' ? !retry.targetAgent : retry.targetAgent === action.targetAgent && retry.retargetReason === action.reason) :
          action.type === 'replace' && replacement!.by === 'pm' && replacement!.nodeId === action.nodeId && replacement!.oldThreadId === binding.threadId && replacement!.reason === action.reason && replacement!.briefAddendum === action.briefAddendum && (binding.state === 'failed' ? replacement!.failureRevision === binding.failureRevision && !replacement!.detachedAttempt : replacement!.detachedAttempt?.attemptNo === binding.attemptNo && replacement!.detachedAttempt?.intentId === binding.intentId);
        if (!matches) throw new Error('PM control intent identity conflict');
        continue;
      }
      let rejection: string | undefined;
      if (['cancelled', 'completed', 'failed'].includes(plan.status)) rejection = 'PLAN_TERMINAL';
      if (!rejection) try {
        const { type, ...args } = action;
        decodePmRequest(`plan_${type}`, { planId: id, turnToken: 'host-validation', ...args });
        if (type === 'skip' && action.type === 'skip') await this.localAction(id, intentId, 'pm', { type, nodeId: action.nodeId, reason: action.reason }, binding);
        else if (type === 'retry' && action.type === 'retry') await this.acceptRetry(id, action.nodeId, binding.threadId, binding.failureRevision!, 'pm', intentId, undefined, undefined, binding);
        else if (type === 'retarget' && action.type === 'retarget') await this.acceptRetarget(id, action.nodeId, binding.threadId, binding.failureRevision!, action.targetAgent, action.reason, 'pm', intentId, binding);
        else if (type === 'replace' && action.type === 'replace') await this.acceptReplace(id, action.nodeId, 'pm', action.reason, action.briefAddendum, intentId, binding.state === 'failed' ? binding.failureRevision! : { threadId: binding.threadId, attemptNo: binding.attemptNo, intentId: binding.intentId }, binding);
        else throw new Error('Invalid PM control request');
      } catch (error) {
        const message = error instanceof Error ? error.message : '';
        const fresh = this.deps.store.get(id);
        if (fresh?.localActions?.some(i => i.intentId === intentId) || fresh?.retryIntents?.some(i => i.intentId === intentId) || fresh?.replaceIntents?.some(i => i.intentId === intentId)) continue;
        if (fresh && ['cancelled', 'completed', 'failed'].includes(fresh.status)) rejection = 'PLAN_TERMINAL';
        else if (/PM_CONTROL_STALE_BINDING|not eligible|budget exhausted|not confirmed|unavailable|cannot be skipped|Invalid PM|Invalid plan|Plan is not running|Plan is terminal/i.test(message)) rejection = message;
        else throw error;
      }
      if (rejection) {
        for (;;) {
          const fresh = this.deps.store.get(id); if (!fresh || fresh.pmControlReceipts?.[intentId]) break;
          if (fresh.localActions?.some(i => i.intentId === intentId) || fresh.retryIntents?.some(i => i.intentId === intentId) || fresh.replaceIntents?.some(i => i.intentId === intentId)) break;
          try { await this.deps.store.update(id, fresh.revision, p => { (p.pmControlReceipts ??= {})[intentId] = { state: 'rejected', reason: rejection! }; (p.events ??= []).push({ seq: p.nextEventSeq++, type: 'intent_failed', intentId, nodeId: action.nodeId, message: rejection, at: new Date().toISOString() }); }); break; }
          catch (error) { if (!(error instanceof PlanRevisionConflict)) throw error; }
        }
      }
    }
    // WP13 localAction acquires the scheduler lock itself; never call it from
    // inside the lock held by the reconciliation loop below.
    for (const intent of this.deps.store.listPmEscalations(id)) {
      const plan = this.deps.store.get(id); if (!plan) return;
      if (plan.pmControlReceipts?.[intent.intentId]) continue;
      const prior = plan.localActions?.find(action => action.intentId === intent.intentId);
      if (prior) {
        if (prior.by !== 'pm' || prior.input.type !== 'escalate' || prior.input.message !== intent.message) throw new Error('PM control intent identity conflict');
        continue;
      }
      if (['cancelled', 'completed', 'failed'].includes(plan.status)) {
        try {
          await this.deps.store.update(id, plan.revision, p => {
            if (!['cancelled', 'completed', 'failed'].includes(p.status)) throw new Error('Plan terminal state changed');
            if (p.localActions?.some(a => a.intentId === intent.intentId)) return;
            if (p.pmControlReceipts?.[intent.intentId]) return;
            (p.pmControlReceipts ??= {})[intent.intentId] = { state: 'rejected', reason: 'PLAN_TERMINAL' };
            (p.events ??= []).push({ seq: p.nextEventSeq++, type: 'intent_failed', intentId: intent.intentId, message: 'PLAN_TERMINAL', at: new Date().toISOString() });
          });
        } catch (e) { if (e instanceof PlanRevisionConflict) continue; throw e; }
        continue;
      }
      try { await this.localAction(id, intent.intentId, 'pm', { type: 'escalate', message: intent.message }); }
      catch (error) {
        const fresh = this.deps.store.get(id);
        if (fresh && ['cancelled', 'completed', 'failed'].includes(fresh.status)) return this.reconcile(id);
        throw error;
      }
    }
    await this.deps.store.withSchedulerLock(id, async () => {
      await this.deps.store.sync(id);
      reconcileLoop: for (;;) {
        const plan = this.deps.store.get(id); if (!plan) return;
        let changed = false;
        let releaseError: string | undefined;
        const release = plan.replaceIntents?.find(i => (i.state === 'executed' || i.state === 'execution_failed') && i.sourceReleasePending);
        if (release) {
          const node = plan.nodes.find(n => n.id === release.nodeId); const old = node?.attempts.slice().reverse().find(a => a.threadId === release.oldThreadId && a.intentId !== release.intentId);
          if (!node || !old || !release.oldThreadId || release.failureRevision === undefined || !this.deps.settleReplacement) releaseError = 'Replacement source settlement is unavailable';
          else {
            const source = { sourceThreadId: release.oldThreadId, sourceRef: { planId: id, nodeId: node.id, attemptNo: old.attemptNo, intentId: old.intentId }, failureRevision: release.failureRevision, replacementRef: { planId: id, nodeId: node.id, attemptNo: release.attemptNo, intentId: release.intentId } };
            let deleted = false; try { deleted = this.deps.isTaskDeleted?.(release.oldThreadId) === true; } catch { /* Unknown is not deletion. */ }
            const proof = release.createdProof; const newAttempt = node.attempts.find(a => a.intentId === release.intentId && a.attemptNo === release.attemptNo);
            if (proof && (!newAttempt || newAttempt.threadId !== proof.threadId || newAttempt.result !== 'executed')) releaseError = 'Replacement creation evidence conflicts';
            if (!deleted && !releaseError) { try { await this.deps.settleReplacement(source, release.sourceReleaseResult || 'created', proof); } catch { releaseError = 'Replacement source settlement is unconfirmed'; } }
            if (!releaseError) { await this.change(plan, p => { p.replaceIntents!.find(i => i.intentId === release.intentId)!.sourceReleasePending = false; }); continue; }
          }
        }
        {
          const targets = (plan.controlIntents || []).flatMap(c => (c.pauseTargets || []).map(t => ({ controlId: c.intentId, target: t })));
          const currentPause = plan.status === 'paused' ? plan.controlIntents?.at(-1) : undefined;
          const target = targets.find(x => x.target.state === 'executing' || (x.target.state === 'pending' && currentPause?.type === 'pause' && x.controlId === currentPause.intentId)) || targets.find(x => x.target.state === 'stopping') || targets.find(x => {
            if (x.target.state !== 'unknown' || !x.target.guard) return false;
            try { return !!this.deps.getTask(x.target.threadId)?.planPauseReceipts?.some(r => r.intentId === x.target.guard!.intentId); } catch { return false; }
          });
          if (target) {
            const g = target.target.guard; let task: DelegationThread | undefined; try { task = this.deps.getTask(target.target.threadId); } catch { /* Unknown is retained. */ }
            const receipt = task?.planPauseReceipts?.find(r => r.intentId === g?.intentId && r.planRef.planId === g.planRef.planId && r.planRef.nodeId === g.planRef.nodeId && r.planRef.attemptNo === g.planRef.attemptNo && r.planRef.intentId === g.planRef.intentId && r.operationId === g.operationId && r.generation === g.generation && r.runId === g.runId);
            let state: import('./types').PlanPauseTarget['state'] | undefined;
            const bound = g && plan.nodes.some(n => n.id === g.planRef.nodeId && n.threadId === target.target.threadId && n.attempts.some(a => a.threadId === target.target.threadId && a.attemptNo === g.planRef.attemptNo && a.intentId === g.planRef.intentId));
            if (g && !bound) state = 'binding_changed';
            else if (receipt) state = task && g && task.status === 'paused' && task.execution && task.execution.operationId === g.operationId && task.execution.generation === g.generation && (!task.execution.run || task.execution.run.id === g.runId) ? (task.execution.run ? 'stopping' : 'paused') : 'binding_changed';
            else if (target.target.state === 'executing') state = 'unknown';
            else if (!g || !task) state = 'unknown';
            else if (task.planRef?.planId !== g.planRef.planId || task.planRef.nodeId !== g.planRef.nodeId || task.planRef.attemptNo !== g.planRef.attemptNo || task.planRef.intentId !== g.planRef.intentId || task.execution?.operationId !== g.operationId || task.execution?.generation !== g.generation || task.execution?.run?.id !== g.runId || !['queued', 'running', 'reviewing', 'merging'].includes(task.status)) state = 'binding_changed';
            if (state && state !== target.target.state) { await this.change(plan, p => { p.controlIntents!.find(c => c.intentId === target.controlId)!.pauseTargets!.find(t => t.threadId === target.target.threadId)!.state = state!; }); continue; }
            if (state === 'stopping') { /* Other targets may still be paused independently. */ }
            else if (target.target.state === 'pending' && currentPause?.type === 'pause' && target.controlId === currentPause.intentId && g && this.deps.pauseTask) {
              await this.change(plan, p => { p.controlIntents!.find(c => c.intentId === target.controlId)!.pauseTargets!.find(t => t.threadId === target.target.threadId)!.state = 'executing'; });
              try { await this.deps.pauseTask(target.target.threadId, g); } catch { /* Receipt or unknown state decides recovery. */ }
              continue;
            }
          }
        }
        // Settle committed task receipts before considering whether any new action may start.
        for (const pending of (plan.retryIntents || []).filter(i => i.state === 'accepted' || i.state === 'executing')) {
          let task: DelegationThread | undefined; try { task = this.deps.getTask(pending.threadId); } catch { continue; }
          const r = task?.planRetryReceipts?.find(r => r.intentId === pending.intentId && r.failureRevision === pending.guard.failureRevision && (r.stage || 'execution') === (pending.guard.stage || 'execution') && r.planRef.planId === pending.guard.planRef.planId && r.planRef.nodeId === pending.guard.planRef.nodeId && r.planRef.attemptNo === pending.guard.planRef.attemptNo && r.planRef.intentId === pending.guard.planRef.intentId);
          const retargetReceipt = pending.targetAgent && task ? retargetReceiptFor(task, pending) : undefined;
          const retarget = pending.targetAgent ? !!retargetReceipt && !!r && samePlanRetryRetarget(r.retarget, retargetBinding(retargetReceipt)) : !!r && !r.retarget;
          const node = plan.nodes.find(n => n.id === pending.nodeId);
          if (r && retarget && node?.threadId === pending.threadId && node.pendingIntentId === pending.intentId) { await this.change(plan, p => { const n = p.nodes.find(n => n.id === pending.nodeId)!; n.state = 'active'; if (pending.targetAgent) n.agent = pending.targetAgent; delete n.pendingIntentId; p.retryIntents!.find(i => i.intentId === pending.intentId)!.state = 'executed'; }); continue reconcileLoop; }
        }
        for (const node of plan.nodes.filter(n => (n.state === 'dispatching' || n.state === 'active' || n.state === 'failed') && !plan.replaceIntents?.some(i => i.intentId === n.pendingIntentId && (i.state === 'accepted' || i.state === 'executing')) && !plan.retryIntents?.some(i => i.intentId === n.pendingIntentId && (i.state === 'accepted' || i.state === 'executing')))) {
          const attempt = node.attempts.find(a => a.intentId === node.pendingIntentId) || (node.threadId ? node.attempts.slice().reverse().find(a => a.threadId === node.threadId) : node.attempts.at(-1));
          if (!attempt) { await this.attention(plan, 'Missing dispatch attempt'); return; }
          let deleted = false; try {
            deleted = !!node.threadId && !node.pendingIntentId && attempt.threadId === node.threadId && attempt.result === 'executed' && this.deps.isTaskDeleted?.(node.threadId) === true;
            if (deleted && node.threadId && this.deps.getDeletedTaskEvidence) { const proof = this.deps.getDeletedTaskEvidence(node.threadId); if (proof && (proof.planRef.planId !== id || proof.planRef.nodeId !== node.id || proof.planRef.attemptNo !== attempt.attemptNo || proof.planRef.intentId !== attempt.intentId || proof.workspaceId !== plan.workspaceId || proof.deliveryRef !== plan.deliveryTarget)) { await this.attention(plan, 'Deleted task evidence conflicts'); return; } }
          } catch { deleted = false; }
          if (deleted) { await this.change(plan, p => { const n = p.nodes.find(n => n.id === node.id)!; n.state = 'detached'; (p.events ??= []).push({ seq: p.nextEventSeq++, type: 'node_detached', nodeId: n.id, at: new Date().toISOString() }); p.nodes = derivePlanState(p).nodes; }); changed = true; break; }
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
          if (evidence.state === 'deleted') {
            if (!node.threadId || node.threadId !== evidence.threadId || attempt.threadId !== evidence.threadId || attempt.result !== 'executed' || evidence.evidence.workspaceId !== plan.workspaceId || evidence.evidence.deliveryRef !== plan.deliveryTarget) { await this.attention(plan, 'Deleted task binding conflicts'); return; }
            await this.change(plan, p => { const n = p.nodes.find(n => n.id === node.id)!; n.state = 'detached'; (p.events ??= []).push({ seq: p.nextEventSeq++, type: 'node_detached', nodeId: n.id, at: new Date().toISOString() }); p.nodes = derivePlanState(p).nodes; }); changed = true; break;
          }
          let task: DelegationThread | undefined;
          try { task = this.deps.getTask(evidence.threadId); } catch { /* Fail closed below. */ }
          if (!task || !matchesReservedTask(ref, evidence.threadId, evidence.task, task)) { await this.attention(plan, 'Task query and dispatch evidence disagree'); return; }
          let delivered = false;
          if (task.status === 'completed') { try { delivered = this.deps.delivered(task, plan); } catch { delivered = false; } if (!delivered) { await this.attention(plan, 'Completed task delivery cannot be verified'); return; } }
          if (node.state === 'failed' && task.status !== 'failed' && !delivered) {
            await this.change(plan, p => { p.nodes.find(x => x.id === node.id)!.state = 'active'; p.nodes = derivePlanState(p).nodes; }); changed = true; break;
          }
          // A failed status with a run, handoff or queue is not a settled failure.
          // The controller writes a terminal failed state only after classifying
          // L0 retries and confirming the run's exit.
          if ((node.state === 'active' || node.state === 'failed') && task.status === 'failed' && task.failure && Number.isSafeInteger(task.failureRevision) && (task.failureRevision || 0) > 0 && !task.execution?.run && !task.execution?.next && !task.execution?.queue && !node.observedFailures?.some(f => f.threadId === task!.threadId && f.failureRevision === task!.failureRevision)) {
            await this.change(plan, p => { const n = p.nodes.find(x => x.id === node.id)!; n.state = 'failed'; (n.observedFailures ??= []).push({ threadId: task!.threadId, failureRevision: task!.failureRevision! }); (p.events ??= []).push({ seq: p.nextEventSeq++, type: 'node_failed', nodeId: n.id, at: new Date().toISOString() }); p.nodes = derivePlanState(p).nodes; }); changed = true; break;
          }
          if (node.state === 'active' && task.status === 'wait_decision') {
            const key = `${task.threadId}:${task.decision?.id || 'unknown'}`;
            if (node.observedWaitingDecision !== key) { await this.change(plan, p => { const n = p.nodes.find(x => x.id === node.id)!; n.observedWaitingDecision = key; (p.events ??= []).push({ seq: p.nextEventSeq++, type: 'node_waiting_decision', nodeId: n.id, at: new Date().toISOString() }); }); changed = true; break; }
          }
          if (node.state === 'dispatching' || (delivered && node.state !== 'completed')) {
            await this.change(plan, p => { const n = p.nodes.find(x => x.id === node.id)!; const a = n.attempts.find(x => x.intentId === attempt.intentId)!; n.threadId = evidence.threadId; a.threadId = evidence.threadId; a.result = 'executed'; n.state = delivered ? 'completed' : 'active'; delete n.pendingIntentId; const i = p.dispatchIntents?.find(x => x.intentId === attempt.intentId); if (i) i.state = 'executed'; if (delivered) this.event(p, 'node_completed', n.id); const derived = derivePlanState(p); p.nodes = derived.nodes; p.status = derived.status; }); changed = true; break;
          }
        }
        if (changed) continue;
        if (releaseError) { await this.attention(plan, releaseError); return; }
        for (const retry of (plan.retryIntents || []).filter(i => i.state === 'accepted' || i.state === 'executing')) {
          if (retry.state === 'accepted' && plan.status !== 'running') continue;
          const node = plan.nodes.find(n => n.id === retry.nodeId); let task: DelegationThread | undefined; try { task = this.deps.getTask(retry.threadId); } catch { /* Unknown remains isolated. */ }
          if (!node || node.threadId !== retry.threadId || node.pendingIntentId !== retry.intentId || !task) { await this.attention(plan, 'Plan retry task evidence is unavailable'); return; }
          const receipt = task.planRetryReceipts?.find(r => r.intentId === retry.intentId && r.failureRevision === retry.guard.failureRevision && (r.stage || 'execution') === (retry.guard.stage || 'execution') && r.planRef.planId === retry.guard.planRef.planId && r.planRef.nodeId === retry.guard.planRef.nodeId && r.planRef.attemptNo === retry.guard.planRef.attemptNo && r.planRef.intentId === retry.guard.planRef.intentId);
          if (receipt) { await this.attention(plan, 'Plan retry receipt lacks matching retarget evidence'); return; }
          let evidence: PlanDispatchReconciliation | undefined; try { evidence = this.deps.reconcile(retry.guard.planRef); } catch { /* fail closed */ }
          if (evidence?.state !== 'created' || evidence.threadId !== retry.threadId || !matchesReservedTask(retry.guard.planRef, retry.threadId, evidence.task, task)) { await this.attention(plan, 'Plan retry binding is unconfirmed'); return; }
          if (task.status !== 'failed' || task.failureRevision !== retry.guard.failureRevision || task.failure?.stage !== (retry.guard.stage || 'execution') || !this.supportedRetry(task) || task.execution?.run || task.execution?.next || task.execution?.queue) {
            if (retry.state === 'executing') { await this.attention(plan, 'Plan retry outcome is unconfirmed'); return; }
            await this.change(plan, p => { const n = p.nodes.find(n => n.id === retry.nodeId)!; const i = p.retryIntents!.find(i => i.intentId === retry.intentId)!; i.state = 'execution_failed'; i.error = 'Task failure changed before retry'; delete n.pendingIntentId; n.retriesUsed = Math.max(0, n.retriesUsed - 1); this.event(p, 'intent_failed', n.id, i.intentId, i.error); }); continue reconcileLoop;
          }
          if (plan.status !== 'running' || !this.deps.retryTask) return;
          const candidate = structuredClone(plan); const candidateNode = candidate.nodes.find(n => n.id === retry.nodeId)!; candidateNode.state = 'ready'; delete candidateNode.pendingIntentId;
          const admission = checkPlanDispatchAdmission(candidate, retry.nodeId, { taskStatus: this.statuses(candidate), acceptedNodeIds: new Set((candidate.dispatchIntents || []).filter(i => i.state === 'accepted').map(i => i.nodeId)), maxActiveTasksCap: this.deps.maxActiveTasksCap() });
          if (!admission.allowed) continue;
          if (retry.state === 'accepted') await this.change(plan, p => { p.retryIntents!.find(i => i.intentId === retry.intentId)!.state = 'executing'; });
          if (retry.targetAgent) {
            const committed = task.planRetargetReceipts?.find(r => r.intentId === retry.intentId);
            if (committed && !retargetReceiptFor(task, retry)) { await this.attention(await this.deps.store.sync(id), 'Plan retarget evidence conflicts'); return; }
            if (committed && !planRetryRetargetIsCurrent(task, { ...retry.guard, retarget: retargetBinding(committed) })) { await this.expireRetarget(await this.deps.store.sync(id), retry, task); continue reconcileLoop; }
            if (!committed) {
              if (!this.deps.retargetTask || task.targetAgent === retry.targetAgent) { await this.attention(await this.deps.store.sync(id), 'Plan retarget outcome is unconfirmed'); return; }
              try { await this.deps.retargetTask(retry.threadId, { ...retry.guard, targetAgent: retry.targetAgent, reason: retry.retargetReason! }, retry.retargetReason!); } catch { await this.attention(await this.deps.store.sync(id), 'Plan retarget outcome requires reconciliation'); return; }
              continue reconcileLoop;
            }
          }
          const committedRetarget = retry.targetAgent ? retargetReceiptFor(task, retry) : undefined;
          const guardedRetry = committedRetarget ? { ...retry.guard, retarget: retargetBinding(committedRetarget) } : retry.guard;
          try { await this.deps.retryTask(retry.threadId, guardedRetry); } catch {
            let current: DelegationThread | undefined; try { current = this.deps.getTask(retry.threadId); } catch { /* Unknown remains isolated. */ }
            const confirmed = current && retry.targetAgent ? retargetReceiptFor(current, retry) : undefined;
            if (current && confirmed && !current.planRetryReceipts?.some(r => r.intentId === retry.intentId) && !planRetryRetargetIsCurrent(current, { ...retry.guard, retarget: retargetBinding(confirmed) })) { await this.expireRetarget(await this.deps.store.sync(id), retry, current); continue reconcileLoop; }
            await this.attention((await this.deps.store.sync(id)), 'Plan retry outcome requires reconciliation'); return;
          }
          continue reconcileLoop;
        }
        for (const replacement of (plan.replaceIntents || []).filter(i => i.state === 'accepted' || i.state === 'executing')) {
          const node = plan.nodes.find(n => n.id === replacement.nodeId);
          const attempt = node?.attempts.find(a => a.intentId === replacement.intentId && a.attemptNo === replacement.attemptNo && a.action === 'replace');
          if (!node || !attempt || node.pendingIntentId !== replacement.intentId || node.threadId !== replacement.oldThreadId) { await this.attention(plan, 'Replacement binding evidence changed'); return; }
          const ref = { planId: id, nodeId: node.id, attemptNo: attempt.attemptNo, intentId: attempt.intentId };
          if (replacement.state === 'accepted') {
            const old = node.attempts.slice().reverse().find(a => a.threadId === replacement.oldThreadId && a.intentId !== replacement.intentId);
            const oldRef = old && { planId: id, nodeId: node.id, attemptNo: old.attemptNo, intentId: old.intentId };
            let oldTask: DelegationThread | undefined; try { if (replacement.oldThreadId) oldTask = this.deps.getTask(replacement.oldThreadId); } catch { /* Unknown task state cannot prove failure. */ }
            let oldEvidence: PlanDispatchReconciliation | undefined; try { if (oldRef) oldEvidence = this.deps.reconcile(oldRef); } catch { /* fail closed */ }
            let deleted = false; try { deleted = !!replacement.oldThreadId && this.deps.isTaskDeleted?.(replacement.oldThreadId) === true; } catch { /* fail closed */ }
            const detached = replacement.detachedAttempt && deleted && old?.result === 'executed' && old.attemptNo === replacement.detachedAttempt.attemptNo && old.intentId === replacement.detachedAttempt.intentId && node.state === 'detached';
            const bound = !!oldRef && !!oldTask && oldEvidence?.state === 'created' && oldEvidence.threadId === replacement.oldThreadId && matchesReservedTask(oldRef, oldEvidence.threadId, oldEvidence.task, oldTask);
            if (!replacement.detachedAttempt && bound && oldTask!.status === 'failed' && Number.isSafeInteger(oldTask!.failureRevision) && oldTask!.failureRevision !== replacement.failureRevision && !oldTask!.execution?.run && !oldTask!.execution?.next && !oldTask!.execution?.queue) {
              await this.change(plan, p => { const n = p.nodes.find(n => n.id === node.id)!; const a = n.attempts.find(a => a.intentId === replacement.intentId)!; const i = p.replaceIntents!.find(i => i.intentId === replacement.intentId)!; i.state = 'execution_failed'; i.error = 'Replacement failure revision is stale'; a.result = 'rejected'; a.error = i.error; delete n.pendingIntentId; n.retriesUsed = Math.max(0, n.retriesUsed - 1); this.event(p, 'intent_failed', n.id, i.intentId, i.error); }); continue reconcileLoop;
            }
            if (replacement.detachedAttempt ? !detached : (!oldRef || !oldTask || oldEvidence?.state !== 'created' || oldEvidence.threadId !== replacement.oldThreadId || !matchesReservedTask(oldRef, oldEvidence.threadId, oldEvidence.task, oldTask) || oldTask.status !== 'failed' || oldTask.failureRevision !== replacement.failureRevision || oldTask.execution?.run || oldTask.execution?.next || oldTask.execution?.queue)) { await this.attention(plan, 'Replacement source failure is no longer confirmed'); return; }
            if (plan.status !== 'running') return;
            const candidate = structuredClone(plan); const candidateNode = candidate.nodes.find(n => n.id === node.id)!; candidateNode.state = 'ready'; delete candidateNode.pendingIntentId;
            const admission = checkPlanDispatchAdmission(candidate, node.id, { taskStatus: this.statuses(candidate), acceptedNodeIds: new Set((candidate.dispatchIntents || []).filter(i => i.state === 'accepted').map(i => i.nodeId)), maxActiveTasksCap: this.deps.maxActiveTasksCap() });
            if (!admission.allowed) continue;
            const updated = await this.change(plan, p => { p.replaceIntents!.find(i => i.intentId === replacement.intentId)!.state = 'executing'; });
            const prompt = [`[计划] ${updated.title} (${id}, 节点 ${node.id}, 第 ${attempt.attemptNo} 次尝试)`, updated.context, node.prompt, node.acceptance?.join('\n'), replacement.briefAddendum].filter(Boolean).join('\n\n');
            const source = replacement.detachedAttempt ? undefined : oldRef && replacement.oldThreadId && replacement.failureRevision !== undefined ? { sourceThreadId: replacement.oldThreadId, sourceRef: oldRef, failureRevision: replacement.failureRevision, replacementRef: ref } : undefined;
            if (!replacement.detachedAttempt && (!source || !this.deps.settleReplacement)) { await this.attention(updated, 'Replacement source admission is unavailable'); return; }
            try { const outcome = await this.deps.dispatch({ title: node.title, prompt, targetAgent: node.agent, initiatorAgent: node.reviewer, workspaceId: updated.workspaceId, targetBranch: updated.deliveryTarget.replace(/^refs\/heads\//, ''), templateId: node.templateId }, ref, source); if (outcome.state === 'no_side_effects' && this.deps.reconcile(ref).state === 'no_side_effects') { await this.rejectReplacementNoEffects(await this.deps.store.sync(id), replacement); continue reconcileLoop; } } catch {
              let outcome: PlanDispatchReconciliation; try { outcome = this.deps.reconcile(ref); } catch { outcome = { state: 'unknown', reason: 'Replacement journal is unreadable' }; }
              if (outcome.state === 'no_side_effects') { await this.rejectReplacementNoEffects(await this.deps.store.sync(id), replacement); continue reconcileLoop; }
              if (outcome.state !== 'created') { await this.attention(await this.deps.store.sync(id), 'Replacement dispatch outcome is unconfirmed'); return; }
            }
            continue reconcileLoop;
          }
          let evidence: PlanDispatchReconciliation; try { evidence = this.deps.reconcile(ref); } catch (error) { evidence = { state: 'unknown', reason: String(error) }; }
          if (evidence.state === 'in_progress') continue;
          if (evidence.state === 'no_side_effects' && !replacement.detachedAttempt && replacement.oldThreadId && replacement.failureRevision !== undefined && plan.status === 'running') {
            const old = node.attempts.slice().reverse().find(a => a.threadId === replacement.oldThreadId && a.intentId !== replacement.intentId);
            let sourceTask: DelegationThread | undefined; try { sourceTask = this.deps.getTask(replacement.oldThreadId); } catch { /* unknown is retained */ }
            const sourceRef = old && { planId: id, nodeId: node.id, attemptNo: old.attemptNo, intentId: old.intentId };
            const reservation = sourceTask?.planReplacementReceipts?.find(r => r.state === 'reserved' && r.sourceThreadId === replacement.oldThreadId && r.failureRevision === replacement.failureRevision && r.replacementRef.planId === ref.planId && r.replacementRef.nodeId === ref.nodeId && r.replacementRef.attemptNo === ref.attemptNo && r.replacementRef.intentId === ref.intentId && sourceRef && r.sourceRef.planId === sourceRef.planId && r.sourceRef.nodeId === sourceRef.nodeId && r.sourceRef.attemptNo === sourceRef.attemptNo && r.sourceRef.intentId === sourceRef.intentId);
            let hasJournal: boolean | undefined; try { hasJournal = this.deps.hasDispatchReservation?.(ref); } catch { /* Unknown is not absence. */ }
            if (reservation && sourceRef && this.deps.settleReplacement && hasJournal === undefined) { await this.attention(plan, 'Replacement journal reservation is unconfirmed'); return; }
            if (reservation && sourceRef && this.deps.settleReplacement && hasJournal === false) {
              const prompt = [`[计划] ${plan.title} (${id}, 节点 ${node.id}, 第 ${attempt.attemptNo} 次尝试)`, plan.context, node.prompt, node.acceptance?.join('\n'), replacement.briefAddendum].filter(Boolean).join('\n\n');
              try { const outcome = await this.deps.dispatch({ title: node.title, prompt, targetAgent: node.agent, initiatorAgent: node.reviewer, workspaceId: plan.workspaceId, targetBranch: plan.deliveryTarget.replace(/^refs\/heads\//, ''), templateId: node.templateId }, ref, { sourceThreadId: replacement.oldThreadId, sourceRef, failureRevision: replacement.failureRevision, replacementRef: ref }); if (outcome.state === 'no_side_effects' && this.deps.reconcile(ref).state === 'no_side_effects') { await this.rejectReplacementNoEffects(await this.deps.store.sync(id), replacement); continue reconcileLoop; } } catch {
                let outcome: PlanDispatchReconciliation; try { outcome = this.deps.reconcile(ref); } catch { outcome = { state: 'unknown', reason: 'Replacement journal is unreadable' }; }
                if (outcome.state === 'no_side_effects') { await this.rejectReplacementNoEffects(await this.deps.store.sync(id), replacement); continue reconcileLoop; }
                if (outcome.state !== 'created') { await this.attention(await this.deps.store.sync(id), 'Replacement dispatch recovery is unconfirmed'); return; }
              }
              continue reconcileLoop;
            }
          }
          if (evidence.state === 'no_side_effects') { await this.rejectReplacementNoEffects(plan, replacement); continue reconcileLoop; }
          if (evidence.state === 'unknown') { await this.attention(plan, evidence.reason); return; }
          if (evidence.state === 'deleted') {
            if ((attempt.threadId && attempt.threadId !== evidence.threadId) || evidence.evidence.workspaceId !== plan.workspaceId || evidence.evidence.deliveryRef !== plan.deliveryTarget) { await this.attention(plan, 'Deleted replacement evidence conflicts'); return; }
            await this.change(plan, p => { const n = p.nodes.find(n => n.id === node.id)!; const a = n.attempts.find(a => a.intentId === replacement.intentId)!; const i = p.replaceIntents!.find(i => i.intentId === replacement.intentId)!; n.threadId = evidence.threadId; n.state = 'detached'; delete n.pendingIntentId; a.threadId = evidence.threadId; a.result = 'executed'; i.state = 'executed'; if (!i.detachedAttempt) { const old = n.attempts.slice().reverse().find(x => x.threadId === i.oldThreadId && x.intentId !== i.intentId); if (!old || !i.oldThreadId || i.failureRevision === undefined) throw new Error('Replacement source identity is missing'); i.sourceReleasePending = true; i.sourceReleaseResult = 'created'; i.createdProof = { threadId: evidence.threadId, source: { sourceThreadId: i.oldThreadId, sourceRef: { planId: id, nodeId: n.id, attemptNo: old.attemptNo, intentId: old.intentId }, failureRevision: i.failureRevision, replacementRef: ref } }; } (p.events ??= []).push({ seq: p.nextEventSeq++, type: 'node_detached', nodeId: n.id, at: new Date().toISOString() }); p.nodes = derivePlanState(p).nodes; });
            continue reconcileLoop;
          }
          const task = this.deps.getTask(evidence.threadId);
          if (!task || (attempt.threadId && attempt.threadId !== evidence.threadId) || !matchesReservedTask(ref, evidence.threadId, evidence.task, task)) { await this.attention(plan, 'Replacement task evidence conflicts'); return; }
          await this.change(plan, p => { const n = p.nodes.find(n => n.id === node.id)!; const a = n.attempts.find(a => a.intentId === replacement.intentId)!; n.threadId = evidence.threadId; n.state = 'active'; delete n.pendingIntentId; a.threadId = evidence.threadId; a.result = 'executed'; const i = p.replaceIntents!.find(i => i.intentId === replacement.intentId)!; i.state = 'executed'; if (!i.detachedAttempt) { const old = n.attempts.slice().reverse().find(x => x.threadId === i.oldThreadId && x.intentId !== i.intentId); if (!old || !i.oldThreadId || i.failureRevision === undefined) throw new Error('Replacement source identity is missing'); i.sourceReleasePending = true; i.sourceReleaseResult = 'created'; i.createdProof = { threadId: evidence.threadId, source: { sourceThreadId: i.oldThreadId, sourceRef: { planId: id, nodeId: n.id, attemptNo: old.attemptNo, intentId: old.intentId }, failureRevision: i.failureRevision, replacementRef: ref } }; } });
          continue reconcileLoop;
        }
        if (plan.status !== 'running') return;
        const amendment = this.deps.store.listAmendIntents(id).find(item => !plan.amendReceipts?.[item.intentId]);
        if (amendment) {
          try {
            const decoded = decodePmRequest('plan_amend', { planId: id, turnToken: 'host-validation', ops: amendment.ops });
            const nodes = validatePmAmend(plan, decoded.ops, this.deps.store.historicalNodeIds(plan), this.deps.validateNodeRoute);
            const retained = new Set(nodes.map(n => n.id)); const retired = plan.nodes.filter(n => !retained.has(n.id)).map(n => n.id);
            await this.change(plan, p => { p.retiredNodeIds = [...new Set([...(p.retiredNodeIds || []), ...retired])]; p.nodes = derivePlanState({ ...p, nodes }).nodes; (p.amendReceipts ??= {})[amendment.intentId] = { state: 'executed' }; (p.events ??= []).push({ seq: p.nextEventSeq++, type: 'plan_amended', intentId: amendment.intentId, at: new Date().toISOString() }); });
          } catch (error) {
            if (error instanceof PlanRevisionConflict) continue;
            const reason = error instanceof Error ? error.message : 'Invalid amendment';
            await this.change(plan, p => { (p.amendReceipts ??= {})[amendment.intentId] = { state: 'rejected', error: reason }; this.event(p, 'intent_failed', '', amendment.intentId, reason); });
          }
          continue;
        }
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
  private async rejectReplacementNoEffects(plan: PlanRecord, replacement: PlanReplaceIntent): Promise<void> {
    await this.change(plan, p => { const n = p.nodes.find(n => n.id === replacement.nodeId); const i = p.replaceIntents?.find(i => i.intentId === replacement.intentId); const a = n?.attempts.find(a => a.intentId === replacement.intentId); if (!n || !i || !a || n.pendingIntentId !== i.intentId || i.state !== 'executing') throw new Error('Replacement intent changed'); i.state = 'execution_failed'; i.error = 'Replacement produced no side effects'; if (!i.detachedAttempt) { i.sourceReleasePending = true; i.sourceReleaseResult = 'no_side_effects'; } a.result = 'execution_failed'; a.error = i.error; delete n.pendingIntentId; n.retriesUsed = Math.max(0, n.retriesUsed - 1); this.event(p, 'intent_failed', n.id, i.intentId, i.error); });
  }
  private async expireRetarget(plan: PlanRecord, retry: PlanRetryIntent, task: DelegationThread): Promise<void> {
    await this.change(plan, p => { const n = p.nodes.find(n => n.id === retry.nodeId); const i = p.retryIntents?.find(i => i.intentId === retry.intentId); if (!n || !i || n.threadId !== retry.threadId || n.pendingIntentId !== retry.intentId || !['accepted', 'executing'].includes(i.state)) throw new Error('Plan retarget intent changed'); i.state = 'execution_failed'; i.error = 'Plan retarget superseded by a later executor or session change'; n.agent = task.targetAgent; delete n.pendingIntentId; this.event(p, 'intent_failed', n.id, i.intentId, i.error); });
  }
  private async attention(plan: PlanRecord, reason: string): Promise<void> { if (plan.status === 'needs_attention' && plan.attentionOrigin !== 'reconciliation') return; if (plan.statusReason === reason && ['needs_attention', 'paused', 'cancelled'].includes(plan.status)) return; await this.change(plan, p => { if (p.status !== 'paused' && p.status !== 'cancelled') { p.status = 'needs_attention'; p.attentionOrigin = 'reconciliation'; } p.statusReason = reason; }); }
  private reconciliationResolved(plan: PlanRecord): boolean {
    try {
      if (plan.replaceIntents?.some(i => i.state === 'executing')) return false;
      for (const node of plan.nodes) {
        if (node.state === 'detached') { if (!node.threadId || this.deps.isTaskDeleted?.(node.threadId) !== true) return false; continue; }
        if (!['active', 'failed', 'dispatching'].includes(node.state)) continue;
        if (!node.threadId) return false;
        const attempt = node.attempts.slice().reverse().find(a => a.threadId === node.threadId);
        if (!attempt) return false;
        const ref = { planId: plan.planId, nodeId: node.id, attemptNo: attempt.attemptNo, intentId: attempt.intentId };
        const evidence = this.deps.reconcile(ref); const task = this.deps.getTask(node.threadId);
        if (evidence.state !== 'created' || evidence.threadId !== node.threadId || !task || !matchesReservedTask(ref, evidence.threadId, evidence.task, task)) return false;
        const pending = plan.replaceIntents?.find(i => i.intentId === node.pendingIntentId && i.state === 'accepted');
        if (pending && (!task.failure || task.status !== 'failed' || task.failureRevision !== pending.failureRevision || task.execution?.run || task.execution?.next || task.execution?.queue)) return false;
        if (task.status === 'completed' && !this.deps.delivered(task, plan)) return false;
      }
      return true;
    } catch { return false; }
  }
  private event(plan: PlanRecord, type: 'node_completed' | 'intent_failed', nodeId: string, intentId?: string, message?: string): void { (plan.events ??= []).push({ seq: plan.nextEventSeq++, type, nodeId, intentId, message, at: new Date().toISOString() }); }
}
