import type { ModelApprovalHandler } from '../model-approval';
import { AsyncDispatcher } from '../async-dispatcher';
import { ReworkController } from '../rework-controller';
import { TaskControlService } from '../task-control';
import { ExecutionController } from '../execution-controller';
import { TaskStore } from '../task-store';
import { assertCanExecute } from '../agent-capabilities';
import { assertCurrentReviewerRun, requireV2ExecutionEligibility, ReviewerRunEvidence } from '../execution-gate';
import { assertDedicatedTask, ApproveTaskParams, DispatchTaskParams, ExecutorOverride, RequestReworkParams, PlanRef } from '../types';

/** Built by the trusted host from verified process/session identity, never from tool arguments.
 * A receiver with an unknown thread must use threadId: undefined. */
export type TaskActor =
  | { kind: 'user'; by: string }
  | { kind: 'caller'; by: string }
  | { kind: 'reviewer'; by: string; sessionId: string; runId: string }
  | { kind: 'receiver'; by: string; threadId?: string; reviewer?: { sessionId: string; runId: string } };

/** The host must run its startup preflight before constructing this context.
 * `settle-review` is reserved for the already-admitted reviewer exception after
 * the host has verified that every startup blocker permits that exception. */
export interface TaskOperationContext {
  actor: TaskActor;
  admission: 'ready' | 'blocked' | 'settle-review';
}

type DecisionInput = Parameters<ExecutionController['requestTaskDecision']>[1];
type BlockInput = Parameters<ReworkController['blockReview']>[0];

/** Internal use cases. Host adapters remain responsible for deriving the actor,
 * resolving workspace/bootstrap credentials, and establishing startup admission.
 * Controller errors and result types are deliberately preserved. */
export class TaskOperations {
  constructor(private readonly services: {
    store: TaskStore;
    dispatcher: Pick<AsyncDispatcher, 'dispatchTask'> & Partial<Pick<AsyncDispatcher, 'dispatchPlanTask' | 'reconcilePlanDispatch' | 'hasPlanDispatchReservation' | 'getPlanDispatchReservation'>>;
    rework: Pick<ReworkController, 'requestRework' | 'blockReview' | 'approveTask' | 'requestMergeDecision' | 'submitMergeDecision' | 'submitMergeResolution' | 'retryMerge' | 'resumeTask' | 'retryTask' | 'retargetTask'>;
    control: Pick<TaskControlService, 'pauseTask'>;
    execution: Pick<ExecutionController, 'requestTaskDecision' | 'submitTaskDecision'>;
  }) {}

  private admit(ctx: TaskOperationContext, threadId: string | undefined, action: 'dispatch' | 'control' | 'review' | 'decision-request', override = false): ReviewerRunEvidence | undefined {
    const actor = ctx.actor;
    if (actor.kind === 'receiver') {
      if (action === 'dispatch' || (action !== 'decision-request' && (!actor.threadId || actor.threadId === threadId))) {
        throw new Error('A task receiver cannot forward work or control its own task.');
      }
      if (action === 'decision-request' && (!actor.threadId || actor.threadId !== threadId)) {
        throw new Error('A task receiver can request a decision only for its own task.');
      }
    }
    let reviewerRunId: ReviewerRunEvidence | undefined;
    if (action === 'review' || (action === 'decision-request' && actor.kind !== 'receiver')) {
      const reviewer = actor.kind === 'reviewer' ? actor : actor.kind === 'receiver' ? actor.reviewer : undefined;
      if (reviewer) {
        const thread = this.services.store.getTask(threadId!);
        if (thread) { assertDedicatedTask(thread); assertCanExecute(thread.initiatorAgent, 'review or approve tasks', 'initiator'); }
        requireV2ExecutionEligibility(thread, 'submit a review action');
        const run = thread.execution.run;
        if (!reviewer.sessionId || reviewer.sessionId !== thread.reviewerSessionId || !thread.reviewerSessionCaptured ||
            !run || run.id !== reviewer.runId || run.role !== 'reviewer' || !['starting', 'active'].includes(run.state) || run.unconfirmed) {
          throw new Error('The current reviewer run and fixed reviewer session do not match.');
        }
        if (ctx.admission === 'settle-review') assertCurrentReviewerRun(thread, reviewer.runId);
        reviewerRunId = { id: reviewer.runId, sessionId: reviewer.sessionId, ...(ctx.admission === 'settle-review' ? { strict: true as const } : {}) };
      } else if (actor.kind !== 'user' || action === 'decision-request') {
        throw new Error(action === 'decision-request'
          ? 'A decision request requires the dedicated reviewer or the task receiver.'
          : 'A review action requires the dedicated reviewer or an authenticated user.');
      }
    }
    if (ctx.admission !== 'ready' && !(ctx.admission === 'settle-review' && actor.kind !== 'receiver' && reviewerRunId && !override)) {
      throw new Error('V2_STARTUP_BLOCKED: runtime component preflight has not passed.');
    }
    return reviewerRunId;
  }

  dispatch(ctx: TaskOperationContext, params: DispatchTaskParams) {
    this.admit(ctx, undefined, 'dispatch');
    return this.services.dispatcher.dispatchTask(params);
  }
  /** For resident host plan orchestration only; never map MCP arguments here. */
  async dispatchPlan(ctx: TaskOperationContext, params: DispatchTaskParams, ref: PlanRef, source?: import('../types').PlanReplacementGuard) {
    this.admit(ctx, undefined, 'dispatch');
    if (!this.services.dispatcher.dispatchPlanTask) throw new Error('Plan dispatch is unavailable');
    if (source) {
      if (source.replacementRef.planId !== ref.planId || source.replacementRef.nodeId !== ref.nodeId || source.replacementRef.attemptNo !== ref.attemptNo || source.replacementRef.intentId !== ref.intentId) throw new Error('PLAN_REPLACEMENT_IDENTITY_CONFLICT');
      const state = await this.services.store.claimPlanReplacement(source);
      if (state !== 'reserved') { const evidence = this.reconcilePlanDispatch(ref); if (evidence.state !== state) throw new Error('PLAN_REPLACEMENT_RESULT_CONFLICT'); return evidence; }
    }
    return this.services.dispatcher.dispatchPlanTask(params, ref);
  }
  async settlePlanReplacement(source: import('../types').PlanReplacementGuard, expected: 'created' | 'no_side_effects', proof?: import('../types').PlanReplacementCreatedProof): Promise<void> {
    if (!this.services.dispatcher.reconcilePlanDispatch) throw new Error('Plan dispatch reconciliation is unavailable');
    const sameRef = (a: PlanRef, b: PlanRef) => a.planId === b.planId && a.nodeId === b.nodeId && a.attemptNo === b.attemptNo && a.intentId === b.intentId;
    if (proof && (!sameRef(proof.source.sourceRef, source.sourceRef) || !sameRef(proof.source.replacementRef, source.replacementRef) || proof.source.sourceThreadId !== source.sourceThreadId || proof.source.failureRevision !== source.failureRevision)) throw new Error('PLAN_REPLACEMENT_IDENTITY_CONFLICT');
    const evidence = this.services.dispatcher.reconcilePlanDispatch(source.replacementRef);
    if (evidence.state !== expected) {
      const reservation = proof && this.services.dispatcher.getPlanDispatchReservation?.(source.replacementRef);
      const confirmedDeletion = evidence.state === 'deleted' && evidence.threadId === proof?.threadId;
      const historicalDeletion = evidence.state === 'unknown' && evidence.reason === 'Reservation has no task; side effects or owner exit cannot be proved' && evidence.threadId === proof?.threadId && !!proof && this.services.store.isTaskTombstoned(proof.threadId);
      if (expected !== 'created' || !proof || !reservation || reservation.threadId !== proof.threadId || !sameRef(reservation.planRef, source.replacementRef) || (!confirmedDeletion && !historicalDeletion)) throw new Error('PLAN_REPLACEMENT_OUTCOME_UNKNOWN');
    } else if (expected === 'created' && proof && evidence.state === 'created' && evidence.threadId !== proof.threadId) throw new Error('PLAN_REPLACEMENT_IDENTITY_CONFLICT');
    await this.services.store.settlePlanReplacement(source, expected);
  }
  reconcilePlanDispatch(ref: PlanRef) {
    if (!this.services.dispatcher.reconcilePlanDispatch) throw new Error('Plan dispatch reconciliation is unavailable');
    return this.services.dispatcher.reconcilePlanDispatch(ref);
  }
  hasPlanDispatchReservation(ref: PlanRef): boolean {
    if (!this.services.dispatcher.hasPlanDispatchReservation) throw new Error('Plan dispatch reservation query is unavailable');
    return this.services.dispatcher.hasPlanDispatchReservation(ref);
  }
  rework(ctx: TaskOperationContext, params: RequestReworkParams) {
    const run = this.admit(ctx, params.threadId, 'review', !!(params.targetAgent || params.model));
    return this.services.rework.requestRework(params, run);
  }
  blockReview(ctx: TaskOperationContext, params: BlockInput) {
    const run = this.admit(ctx, params.threadId, 'review');
    return this.services.rework.blockReview({ ...params, by: ctx.actor.by }, run);
  }
  approve(ctx: TaskOperationContext, params: ApproveTaskParams) {
    return this.services.rework.approveTask(params, this.admit(ctx, params.threadId, 'review'));
  }
  requestMergeDecision(ctx: TaskOperationContext, input: { threadId: string; question: string; background: string; suggestion: string; conflictFiles?: string[]; logPath?: string }) {
    const run = this.admit(ctx, input.threadId, 'review');
    return this.services.rework.requestMergeDecision(input.threadId, input.question, input.background, input.suggestion, input.conflictFiles, input.logPath, run);
  }
  submitMergeResolution(ctx: TaskOperationContext, threadId: string) {
    return this.services.rework.submitMergeResolution(threadId, this.admit(ctx, threadId, 'review'));
  }
  requestDecision(ctx: TaskOperationContext, threadId: string, input: DecisionInput) {
    const run = this.admit(ctx, threadId, 'decision-request', !['continue_review', 'retry_merge', 'continue_merge_resolution'].includes(input.resumePoint));
    return this.services.execution.requestTaskDecision(threadId, input, run);
  }
  submitDecision(ctx: TaskOperationContext, threadId: string, decisionId: string, answer: string) {
    this.admit(ctx, threadId, 'control');
    return this.services.execution.submitTaskDecision(threadId, decisionId, answer, ctx.actor.by);
  }
  submitMergeDecision(ctx: TaskOperationContext, threadId: string, answer: string) {
    this.admit(ctx, threadId, 'control');
    return this.services.rework.submitMergeDecision(threadId, answer, ctx.actor.by);
  }
  pause(ctx: TaskOperationContext, threadId: string, reason: string, planPause?: import('../types').PlanPauseGuard) {
    // Stopping an existing process remains available even when startup is blocked.
    this.admit({ ...ctx, admission: 'ready' }, threadId, 'control');
    return planPause ? this.services.control.pauseTask(threadId, reason, ctx.actor.by, planPause) : this.services.control.pauseTask(threadId, reason, ctx.actor.by);
  }
  resume(ctx: TaskOperationContext, threadId: string, overrides: ExecutorOverride = {}) {
    this.admit(ctx, threadId, 'control');
    return this.services.rework.resumeTask(threadId, overrides);
  }
  retry(ctx: TaskOperationContext, threadId: string, overrides: ExecutorOverride = {}, planRetry?: import('../types').PlanRetryGuard) {
    this.admit(ctx, threadId, 'control');
    const thread = this.services.store.getTask(threadId);
    if (thread?.status === 'failed' && thread.failure?.stage === 'merge') {
      throw new Error('A failed merge only permits retry_merge, pause_task, or delete_task.');
    }
    return planRetry ? this.services.rework.retryTask(threadId, overrides, planRetry) : this.services.rework.retryTask(threadId, overrides);
  }
  retryMerge(ctx: TaskOperationContext, threadId: string, planRetry?: import('../types').PlanRetryGuard) {
    this.admit(ctx, threadId, 'control');
    return planRetry ? this.services.rework.retryMerge(threadId, planRetry) : this.services.rework.retryMerge(threadId);
  }
  retarget(ctx: TaskOperationContext, threadId: string, overrides: ExecutorOverride, reason: string, approvalHandler?: ModelApprovalHandler, planRetarget?: import('../types').PlanRetargetGuard) {
    this.admit(ctx, threadId, 'control');
    if (approvalHandler && ctx.actor.kind !== 'user') throw new Error('Only an authenticated user may supply a model approval.');
    return planRetarget ? this.services.rework.retargetTask(threadId, overrides, reason, ctx.actor.by, approvalHandler, planRetarget) : this.services.rework.retargetTask(threadId, overrides, reason, ctx.actor.by, approvalHandler);
  }
}
