import { assertDedicatedTask } from './types';
/**
 * Move an existing task to another executor: another agent and/or another model.
 *
 * Dispatch pins `targetAgent` + `targetModel` once and every rework/retry round
 * reuses them. That is the right default (one task, one model, no silent drift),
 * but it left no supported way to hand a parked task to a different agent — e.g.
 * a queued task whose default model is unavailable, or a paused task the user
 * wants a cheaper/stronger agent to finish.
 *
 * This service owns that switch and its invariants:
 *
 *  - never while a round is in flight (AGENTS.md §7: one running round per task);
 *  - the configured default model still wins unless the user explicitly named
 *    another one, and a non-default model still needs the click consent from
 *    `model-approval` (AGENTS.md §18);
 *  - changing the agent drops the native session (`receiverSessionId`), because a
 *    session belongs to the CLI that created it — Claude cannot resume a Codex
 *    rollout, and DSH rejects unknown session ids. A model-only switch keeps the
 *    session so rework continuity survives;
 *  - every switch is recorded on the thread (`retargets[]`) and flows into the
 *    ledger, so the task tree shows who actually executed which round.
 */

import * as crypto from 'crypto';
import {
  AgentId,
  DelegationThread,
  ExecutorOverride,
  RetargetTaskResult,
  TaskRetargetRecord,
  describeRoundInFlight,
  findInFlightRound,
  getModelRouting,
} from './types';
import { TaskStore } from './task-store';
import {
  ModelApprovalHandler,
  resolveDispatchModel,
} from './model-approval';
import { normalizeModelId, resolveConfiguredModel } from './model-catalog';
import { assertCanExecute } from './agent-capabilities';
import { requireV2ExecutionEligibility } from './execution-gate';
import { nativeSessionNamespace } from './session-ownership';

export interface RetargetTaskParams extends ExecutorOverride {
  threadId: string;
  /** Recorded in the audit trail; shown in the task detail panel. */
  reason?: string;
  by?: string;
}

export class TaskRetargetService {
  private readonly taskStore: TaskStore;
  private readonly requireV2Execution: boolean;
  private readonly executionAdmission: boolean;
  private modelApprovalHandler?: ModelApprovalHandler;

  constructor(taskStore: TaskStore, requireV2Execution = false, executionAdmission = true) {
    this.taskStore = taskStore;
    this.requireV2Execution = requireV2Execution;
    this.executionAdmission = executionAdmission;
  }

  /** Answer model-switch confirmations; defaults to the cross-process channel. */
  public setModelApprovalHandler(handler: ModelApprovalHandler | undefined): void {
    this.modelApprovalHandler = handler;
  }

  /**
   * Switch the executor of an existing task.
   *
   * @throws when the task is gone, already completed, or still has a round in
   * flight; also when the user declines the model switch.
   */
  public async retargetTask(params: RetargetTaskParams, approvalHandler?: ModelApprovalHandler, planRetarget?: import('./types').PlanRetargetGuard): Promise<RetargetTaskResult> {
    if (!this.executionAdmission) throw new Error('V2_STARTUP_BLOCKED: runtime component preflight has not passed; cannot retarget this task.');
    this.taskStore.loadFromDisk();
    let thread = this.taskStore.getTask(params.threadId);
    if (thread) assertDedicatedTask(thread);
    if (!thread) {
      throw new Error(`Task thread not found: ${params.threadId}`);
    }
    if (this.requireV2Execution) requireV2ExecutionEligibility(thread, 'retarget this task');
    if (planRetarget && (params.model || params.targetAgent !== planRetarget.targetAgent || params.reason !== planRetarget.reason || !planRetarget.reason.trim() || thread.targetAgent === planRetarget.targetAgent || thread.status !== 'failed' || thread.failureRevision !== planRetarget.failureRevision || thread.failure?.stage !== (planRetarget.stage || 'execution') || thread.execution?.version !== 2 || thread.planRetargetReceipts?.some(r => r.intentId === planRetarget.intentId))) throw new Error('PLAN_RETARGET_STALE_OR_INELIGIBLE');

    const inFlight = findInFlightRound(thread);
    if (inFlight) {
      throw new Error(
        `Cannot switch the executor of ${params.threadId}: ${describeRoundInFlight(thread, inFlight)} ` +
          `Pause the task first, switch, then resume.`,
      );
    }
    if ((thread.status === 'failed' && thread.failure?.stage === 'merge') || thread.status === 'wait_decision' || thread.status === 'merging' || (thread.status === 'queued' && thread.queuePhase === 'merge')) throw new Error(`Cannot change the executor while task is ${thread.status}.`);
    if (thread.status === 'completed') {
      throw new Error(
        `Cannot switch the executor of ${params.threadId}: the task is already completed. ` +
          `Dispatch a new task for new work.`,
      );
    }

    const initialStatus = thread.status;
    const initialCurrentRound = thread.currentRound;
    const initialTargetAgent = thread.targetAgent;
    const initialTargetModel = thread.targetModel;
    const initialReceiverSessionId = thread.receiverSessionId;
    const initialReviewFlow = thread.reviewFlow;
    const initialBootstrapPhase = thread.reviewBootstrap?.phase;
    const initialReviewerSessionId = thread.reviewerSessionId;
    const initialReviewerSessionCaptured = thread.reviewerSessionCaptured;
    const initialCallerSessionId = thread.callerSessionId;
    const initialCurrentRoundEntry = (thread.rounds || [])
      .filter((round) => round.round === initialCurrentRound)
      .slice(-1)[0];

    const nextAgent: AgentId = params.targetAgent || initialTargetAgent;
    assertCanExecute(nextAgent, 'be selected as a task receiver');

    const agentChanged = nextAgent !== initialTargetAgent;
    const requested = normalizeModelId(params.model);

    // Resolve the model BEFORE touching the thread: a declined switch must leave
    // the task exactly as it was.
    const resolution = await resolveDispatchModel({
      targetAgent: nextAgent, requestedModel: requested,
      requestedByUser: params.modelRequestedByUser === true,
      initiatorAgent: thread.initiatorAgent, title: thread.title,
      handler: approvalHandler ?? this.modelApprovalHandler,
    });
    // Model approval is an async boundary. Re-read before writing so an approve,
    // pause, retry, or other executor change during the dialog cannot be replaced
    // by this stale snapshot.
    this.taskStore.loadFromDisk();
    const fresh = this.taskStore.getTask(params.threadId);
    if (!fresh) throw new Error(`Cannot switch executor: task ${params.threadId} disappeared during model approval.`);
    const freshCurrentRoundEntry = (fresh.rounds || [])
      .filter((round) => round.round === fresh.currentRound)
      .slice(-1)[0];
    if (
      fresh.archivedAt || fresh.status === 'completed' || (fresh.status === 'failed' && fresh.failure?.stage === 'merge') || fresh.status === 'wait_decision' || fresh.status === 'merging' || (fresh.status === 'queued' && fresh.queuePhase === 'merge') || findInFlightRound(fresh) ||
      fresh.status !== initialStatus || fresh.currentRound !== initialCurrentRound ||
      fresh.targetAgent !== initialTargetAgent || fresh.targetModel !== initialTargetModel ||
      fresh.receiverSessionId !== initialReceiverSessionId ||
      fresh.reviewFlow !== initialReviewFlow ||
      fresh.reviewBootstrap?.phase !== initialBootstrapPhase ||
      fresh.reviewerSessionId !== initialReviewerSessionId ||
      fresh.reviewerSessionCaptured !== initialReviewerSessionCaptured ||
      fresh.callerSessionId !== initialCallerSessionId ||
      freshCurrentRoundEntry?.round !== initialCurrentRoundEntry?.round ||
      freshCurrentRoundEntry?.type !== initialCurrentRoundEntry?.type ||
      freshCurrentRoundEntry?.status !== initialCurrentRoundEntry?.status ||
      freshCurrentRoundEntry?.prompt !== initialCurrentRoundEntry?.prompt
    ) {
      throw new Error(
        `Cannot switch executor of ${params.threadId}: task state changed while model approval was pending. ` +
          `No executor change was applied.`,
      );
    }
    thread = fresh;

    const previousAgent = thread.targetAgent;
    const previousModel = thread.targetModel;

    // Same-agent execution is allowed only for a dedicated-review task, and only
    // when the reviewer model differs from the executor model. A model must never
    // review its own output.
    if (nextAgent === thread.initiatorAgent) {
      const reviewerModel = thread.reviewerModel || resolveConfiguredModel(thread.initiatorAgent, undefined, 'initiator');
      const nextModel = resolution.model;
      if (!reviewerModel || !nextModel) {
        throw new Error(
          `Cannot retarget ${thread.threadId} to its own agent ${nextAgent}: both the reviewer model and ` +
            `the executor model must be configured so they can be proven different.`,
        );
      }
      const samePinnedModel = reviewerModel === nextModel;
      if (samePinnedModel) {
        throw new Error(
          `Cannot retarget ${thread.threadId} to ${nextAgent}(${nextModel}): reviewer and executor would ` +
            `be the same model. Configure a different sender-side model for the reviewer first.`,
        );
      }
    }

    let nextModel: string | undefined;
    if (!requested) {
      // No model named: a new agent starts on its configured default, while an
      // unchanged agent keeps whatever the task is already pinned to.
      nextModel = agentChanged ? resolution.model : previousModel;
    } else if (resolution.notice && !resolution.approval && !agentChanged) {
      // The model request was ignored (not declared as a user request): keep the
      // task's current model instead of resetting it to the configured default.
      nextModel = previousModel;
    } else {
      nextModel = resolution.model;
    }

    const modelChanged = nextModel !== previousModel;
    const notice = requested ? resolution.notice : undefined;

    if (!agentChanged && !modelChanged) {
      return {
        threadId: thread.threadId,
        status: 'UNCHANGED',
        targetAgent: previousAgent,
        targetModel: previousModel,
        previousAgent,
        previousModel,
        sessionReset: false,
        modelNotice: notice,
        modelApproval: resolution.approval,
        modelRouting: getModelRouting(thread),
        message:
          `Task ${thread.threadId} already runs on ${previousAgent}` +
          `${previousModel ? ` (${previousModel})` : ''}; nothing to switch.` +
          (notice ? ` ${notice}` : ''),
      };
    }

    const nowIso = new Date().toISOString();
    const sessionReset = agentChanged;
    const previousReceiverSessionId = sessionReset ? thread.receiverSessionId : undefined;

    if (sessionReset) {
      // A native session cannot cross agents, so the next round starts one: a
      // fresh preallocated id (never resumed) keeps the runner contract intact.
      thread.receiverSessionId = crypto.randomUUID();
      thread.receiverSessionCaptured = false;
      const oldAssignment = thread.nativeSessionAssignments?.developer;
      thread.nativeSessionAssignments = {
        ...(thread.nativeSessionAssignments || {}),
        developer: { namespace: nativeSessionNamespace(nextAgent), sessionEpoch: (oldAssignment?.sessionEpoch || 0) + 1 },
      };
    }

    thread.targetAgent = nextAgent;
    thread.targetModel = nextModel;
    thread.modelNotice = notice;
    if (resolution.approval) thread.modelApproval = resolution.approval;
    thread.updatedAt = nowIso;

    const record: TaskRetargetRecord = {
      at: nowIso,
      by: params.by || 'caller',
      reason: (params.reason || '').trim() || undefined,
      fromAgent: previousAgent,
      toAgent: nextAgent,
      fromModel: previousModel,
      toModel: nextModel,
      previousReceiverSessionId,
      sessionReset,
    };
    thread.retargets = [...(thread.retargets || []), record];

    const direction = [
      previousAgent !== nextAgent ? `${previousAgent} -> ${nextAgent}` : undefined,
      previousModel !== nextModel
        ? `${previousModel || 'agent default'} -> ${nextModel || 'agent default'}`
        : undefined,
    ]
      .filter(Boolean)
      .join(', ');
    thread.summary.lastOutputSnippet = `Executor switched: ${direction}`;

    if (thread.execution?.version === 2) {
      await this.taskStore.transitionExecution(thread.threadId, thread.execution.revision, (fresh) => {
        if (fresh.execution?.version !== 2 || fresh.execution.run || fresh.execution.next || fresh.cleanup ||
            fresh.status !== thread.status || fresh.targetAgent !== previousAgent || fresh.targetModel !== previousModel ||
            fresh.receiverSessionId !== (sessionReset ? previousReceiverSessionId : thread.receiverSessionId)) {
          throw new Error(`Task ${thread.threadId} changed while retargeting; retry against its latest state.`);
        }
        if (planRetarget && (!planRetarget.intentId || fresh.status !== 'failed' || fresh.failureRevision !== planRetarget.failureRevision || fresh.failure?.stage !== (planRetarget.stage || 'execution') || fresh.reviewBlocked || (fresh.decision && !fresh.decision.answer) || fresh.planRef?.planId !== planRetarget.planRef.planId || fresh.planRef.nodeId !== planRetarget.planRef.nodeId || fresh.planRef.attemptNo !== planRetarget.planRef.attemptNo || fresh.planRef.intentId !== planRetarget.planRef.intentId || fresh.planRetargetReceipts?.some(r => r.intentId === planRetarget.intentId))) throw new Error('PLAN_RETARGET_STALE_OR_INELIGIBLE');
        fresh.targetAgent = nextAgent;
        fresh.targetModel = nextModel;
        fresh.modelNotice = notice;
        if (resolution.approval) fresh.modelApproval = resolution.approval;
        if (sessionReset) {
          fresh.receiverSessionId = thread.receiverSessionId;
          fresh.receiverSessionCaptured = false;
          fresh.nativeSessionAssignments = thread.nativeSessionAssignments;
        }
        fresh.retargets = [...(fresh.retargets || []), record];
        if (planRetarget) (fresh.planRetargetReceipts ??= []).push({ ...structuredClone(planRetarget), acceptedAt: nowIso, receiverSessionId: thread.receiverSessionId, targetModel: nextModel });
        fresh.summary.lastOutputSnippet = thread.summary.lastOutputSnippet;
        fresh.updatedAt = nowIso;
      });
    } else {
      this.taskStore.upsertTask(thread);
    }

    return {
      threadId: thread.threadId,
      status: 'RETARGETED',
      targetAgent: nextAgent,
      targetModel: nextModel,
      previousAgent,
      previousModel,
      sessionReset,
      modelNotice: notice,
      modelApproval: resolution.approval,
      modelRouting: getModelRouting(thread),
      message:
        `Task ${thread.threadId} now runs on ${nextAgent}${nextModel ? ` (${nextModel})` : ''}` +
        `${direction ? ` — ${direction}` : ''}.` +
        (sessionReset
          ? ' The previous native session cannot be resumed by another agent, so the next round starts a new one.'
          : ' The native session is preserved.') +
        (notice ? ` ${notice}` : ''),
    };
  }

  /** Convenience: apply an override only when the caller actually asked for one. */
  public hasOverride(params: ExecutorOverride): boolean {
    return !!params.targetAgent || !!normalizeModelId(params.model);
  }
}

/** Read the latest executor switch recorded on a task, if any. */
export function latestRetarget(thread: DelegationThread): TaskRetargetRecord | undefined {
  const list = thread.retargets || [];
  return list.length > 0 ? list[list.length - 1] : undefined;
}
