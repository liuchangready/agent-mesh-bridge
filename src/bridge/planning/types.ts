import { PlanPauseGuard, PlanRetryGuard, TokenUsageMetrics } from '../types';
import { ProcessScopeRef } from '../process-scope';
import { PosixPmScope } from './posix-pm-scope';

export type PlanAgent = 'codex' | 'claude_code' | 'antigravity' | 'deepseek_harness';
export type PlanStatus = 'draft' | 'running' | 'paused' | 'needs_attention' | 'completed' | 'failed' | 'cancelled';
export type PlanNodeState = 'pending' | 'ready' | 'dispatching' | 'active' | 'completed' | 'failed' | 'blocked' | 'detached' | 'skipped';
export interface PlanNodeAttempt { attemptNo: number; action: 'dispatch' | 'retry' | 'retry_merge' | 'retarget' | 'replace'; threadId?: string; briefAddendum?: string; by: 'pm' | 'user'; intentId: string; at: string; result?: 'accepted' | 'rejected' | 'executed' | 'execution_failed'; error?: string }
export interface PmTurnRef { planId: string; turnId: string; turnNumber: number }
export interface PlanDispatchIntent { pmTurn?: PmTurnRef; intentId: string; nodeId: string; by: 'pm' | 'user'; briefAddendum?: string; acceptedAt: string; state: 'accepted' | 'executing' | 'executed' | 'execution_failed' | 'rejected_at_execution'; error?: string }
export interface PlanReplaceIntent { intentId: string; nodeId: string; by: 'pm' | 'user'; reason: string; briefAddendum: string; oldThreadId?: string; failureRevision?: number; detachedAttempt?: { attemptNo: number; intentId: string }; attemptNo: number; acceptedAt: string; state: 'accepted' | 'executing' | 'executed' | 'execution_failed'; sourceReleasePending?: boolean; sourceReleaseResult?: 'created' | 'no_side_effects'; createdProof?: import('../types').PlanReplacementCreatedProof; error?: string }
export interface PlanRetryIntent { intentId: string; nodeId: string; threadId: string; by: 'pm' | 'user'; guard: PlanRetryGuard; targetAgent?: PlanAgent; retargetReason?: string; acceptedAt: string; state: 'accepted' | 'executing' | 'executed' | 'execution_failed'; error?: string }
export interface PlanEvent { seq: number; type: 'plan_started' | 'node_completed' | 'node_failed' | 'node_waiting_decision' | 'node_detached' | 'intent_failed' | 'plan_amended' | 'plan_completed'; nodeId?: string; intentId?: string; at: string; message?: string }
export interface PlanPmMessage { id: string; text: string; at: string; state: 'queued' | 'running' | 'completed' | 'failed' | 'interrupted'; owner?: { pid: number; birthId: string }; turnId?: string; turnNumber?: number; answer?: string; error?: string; intentIds?: string[] }
export interface PlanFailureObservation { threadId: string; failureRevision: number }
export interface PlanPauseTarget { threadId: string; guard?: PlanPauseGuard; state: 'pending' | 'executing' | 'stopping' | 'paused' | 'binding_changed' | 'unknown' | 'revoked'; error?: string }
export interface PlanControlIntent { intentId: string; type: 'start' | 'pause' | 'resume' | 'cancel'; by: 'user'; state: 'executed'; acceptedAt: string; pauseInFlight?: boolean; pauseTargets?: PlanPauseTarget[] }
export type PlanLocalActionInput =
  | { type: 'skip'; nodeId: string; reason: string }
  | { type: 'escalate'; message: string }
  | { type: 'revoke'; targetIntentId: string };
export interface PmTaskBinding { threadId: string; attemptNo: number; intentId: string; state: 'failed' | 'detached'; failureRevision?: number }
export interface PlanLocalAction { intentId: string; by: 'pm' | 'user'; input: PlanLocalActionInput; state: 'executed'; acceptedAt: string; binding?: PmTaskBinding }
export interface PlanNode { id: string; title: string; prompt: string; acceptance?: string[]; dependsOn: string[]; exclusiveGroup?: string; agent: PlanAgent; reviewer: PlanAgent; templateId?: string; origin: 'file' | 'pm_amend' | 'user'; state: PlanNodeState; threadId?: string; pendingIntentId?: string; attempts: PlanNodeAttempt[]; retriesUsed: number; skippedReason?: string; observedFailures?: PlanFailureObservation[]; observedWaitingDecision?: string }
export interface PlanRecord {
  schema: 'mesh-plan/v1'; planId: string; revision: number; title: string; workspaceId: string; deliveryTarget: string;
  source: { path: string; sha256: string; importedAt: string; id: string }; context?: string; status: PlanStatus; statusReason?: string; attentionOrigin?: 'reconciliation' | 'user' | 'pm';
  policy: { maxActiveTasks: number; maxRetriesPerNode: number; countWaitingAsActive: boolean };
  pm: { agent: PlanAgent; model?: string; sessionId?: string; sessionCaptured: boolean; consecutiveFailures: number; turn?: PlanPmTurn; nextTurn?: number; retryAt?: string; readyWakeKey?: string; tokenUsage?: TokenUsageMetrics; lastTurn?: { n: number; kind: 'event' | 'chat'; result: 'ok' | 'no_action' | 'failed'; at: string; error?: string } };
  nodes: PlanNode[]; eventCursor: number; nextEventSeq: number; createdAt: string; updatedAt: string;
  pmMessages?: PlanPmMessage[];
  dispatchIntents?: PlanDispatchIntent[]; replaceIntents?: PlanReplaceIntent[]; retryIntents?: PlanRetryIntent[]; controlIntents?: PlanControlIntent[]; localActions?: PlanLocalAction[]; events?: PlanEvent[];
  amendReceipts?: Record<string, { state: 'executed' | 'rejected'; error?: string }>;
  retiredNodeIds?: string[];
  pmControlReceipts?: Record<string, { state: 'rejected'; reason: string }>;
}
/** Inputs only: validation, persistence and execution of intents belong to later work packages. */
export type PlanIntentInput =
  | { type: 'dispatch'; nodeIds: string[]; briefAddendum?: string }
  | { type: 'retry'; nodeId: string; note?: string }
  | { type: 'retarget'; nodeId: string; targetAgent: PlanAgent; reason: string }
  | { type: 'replace'; nodeId: string; briefAddendum: string; reason: string }
  | { type: 'skip'; nodeId: string; reason: string }
  | { type: 'amend'; ops: unknown[] }
  | { type: 'escalate'; message: string }
  | { type: 'ack'; summary: string };
export interface PlanQuery { planId: string }

/** Derive only unbound dependency states; task state is owned by future reconciliation. */
export function derivePlanState(plan: PlanRecord): PlanRecord {
  const copy: PlanRecord = JSON.parse(JSON.stringify(plan));
  const byId = new Map(copy.nodes.map(n => [n.id, n]));
  let changed = true;
  while (changed) { changed = false; for (const node of copy.nodes) {
    if (!['pending', 'ready', 'blocked'].includes(node.state)) continue;
    const deps = node.dependsOn.map(id => byId.get(id));
    const next: PlanNodeState = deps.some(d => !d || ['failed', 'blocked', 'detached'].includes(d.state)) ? 'blocked' : deps.every(d => d && ['completed', 'skipped'].includes(d.state)) ? 'ready' : 'pending';
    if (node.state !== next) { node.state = next; changed = true; }
  } }
  if (!['cancelled', 'failed', 'paused'].includes(copy.status) && copy.nodes.length > 0 && copy.nodes.every(n => n.state === 'completed' || n.state === 'skipped')) copy.status = 'completed';
  return copy;
}


/** Durable PM turn reservation. Absence of process identity is deliberately unresolved. */
export interface PlanPmTurn {
  id: string; n: number; kind: 'event' | 'chat'; token: string; tokenValid: boolean;
  startedAt: string; expiresAt: string; eventThrough: number; ack?: string; chatMessageId?: string; intentIds?: string[];
  pid?: number; birthId?: string; processGroupId?: number; scope?: ProcessScopeRef | PosixPmScope; launchPhase?: 'preparing' | 'reserved';
}
