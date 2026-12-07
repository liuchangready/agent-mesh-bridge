import * as fs from 'node:fs';
import * as path from 'node:path';
import { CancellationRegistry } from './cancellation-registry';
import { requireV2ExecutionEligibility } from './execution-gate';
import { probeProcessIdentityAsync } from './platform';
import { windowsScopeLauncherMatchesSubtree } from './process-binding';
import { applyReviewFailure } from './review-wake';
import { WORKER_LOG_DIRNAME } from './round-log';
import { nativeSessionNamespace, SessionOwnershipStore } from './session-ownership';
import type { TaskStore } from './task-store';
import { appendInterruption, clearTaskFailure, isReviewerBootstrapPending, isUserInterruption, planRetryRetargetIsCurrent, type DelegationThread, type ExecutionControl } from './types';
import { readWindowsBootEvidence } from './windows-boot-evidence';
import { inspectWindowsProcessScopeEvidence } from './windows-job';

function timedOutReviewHandoff(task: DelegationThread | undefined, round: number) {
  requireV2ExecutionEligibility(task, 'recover the reviewer handoff');
  const { execution, failure } = task;
  const next = execution.next;
  const pendingRound = task.rounds.at(-1);
  if (task.reviewFlow !== 'dedicated' || isReviewerBootstrapPending(task) || task.status !== 'failed' ||
      failure?.stage !== 'review' || failure.code !== 'TIMEOUT' || failure.round !== round ||
      execution.lastOutcome?.code !== 'TIMEOUT' || execution.lastOutcome.at !== failure.at ||
      execution.phase !== 'review' || execution.purpose || execution.run || execution.queue ||
      next?.phase !== 'develop' || next.purpose || !next.sourceRunId || next.round !== round ||
      execution.round >= round || task.currentRound !== round ||
      task.reviewBlocked || (task.decision && !task.decision.answer) || isUserInterruption(task.interruption) ||
      pendingRound?.round !== round || pendingRound.type !== 'rework' || pendingRound.status !== 'running' ||
      pendingRound.durationMs !== 0 || pendingRound.output || pendingRound.error || pendingRound.assessment ||
      pendingRound.executorAgent || pendingRound.tokenUsage ||
      task.rounds.slice(0, -1).some((entry) => entry.round >= round || entry.status === 'running') ||
      !task.rounds.some((entry) => entry.round === execution.round && entry.status === 'completed')) {
    throw new Error('The task has no unstarted rework handoff from a settled reviewer timeout for that round.');
  }
  return { task, execution, failure, next };
}

function readReceipt(file: string) {
  const stat = fs.lstatSync(file);
  if (!stat.isFile() || stat.size > 16_384) throw new Error(`Invalid reviewer receipt: ${file}`);
  return JSON.parse(fs.readFileSync(file, 'utf8'));
}

function reviewerScopeDirectory(task: DelegationThread): string {
  if (!task.artifactDir || !path.isAbsolute(task.artifactDir)) throw new Error('The task has no pinned artifact directory.');
  const directory = path.join(fs.realpathSync(task.artifactDir), WORKER_LOG_DIRNAME);
  if (!fs.lstatSync(directory).isDirectory()) throw new Error('The pinned task log directory is invalid.');
  return directory;
}

function verifyReviewExit(task: DelegationThread, execution: ExecutionControl, scopeId: string, expectedRunId?: string) {
  const prefix = path.join(reviewerScopeDirectory(task), `bridge-job-${scopeId}`);
  const bound = readReceipt(`${prefix}.bound`);
  const exit = readReceipt(`${prefix}.done`);
  const completedAt = Date.parse(exit?.completedAt);
  if (typeof bound?.launchId !== 'string' || !bound.launchId || typeof bound.runId !== 'string' || !bound.runId ||
      exit?.receiptSource !== 'windows-job-helper-v1' || !Number.isFinite(completedAt) ||
      bound.backend !== 'windows-job' || bound.id !== scopeId || bound.prefix !== prefix ||
      exit.backend !== 'windows-job' || exit.id !== scopeId || exit.prefix !== prefix) {
    throw new Error('The reviewer scope lacks a matching Windows Job launcher binding and exit receipt.');
  }
  const evidence = inspectWindowsProcessScopeEvidence({
    backend: 'windows-job', id: scopeId, scopeId, prefix, launchId: bound.launchId,
    threadId: task.threadId, runId: expectedRunId ?? bound.runId, operationId: execution.operationId, generation: execution.generation,
  });
  if (evidence.state !== 'exited' || evidence.result !== 'exited' || !evidence.launcher) {
    throw new Error('The Windows Job receipt does not prove that the original reviewer run exited.');
  }
  return { launcher: evidence.launcher, launchId: bound.launchId, runId: bound.runId,
    completedAt, receiptPath: `${prefix}.done` };
}

const validScopeId = (id: string): boolean => /^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/.test(id);

function rebootedReview(task: DelegationThread | undefined, scopeId: string) {
  requireV2ExecutionEligibility(task, 'recover a reviewer after a Windows reboot');
  const { execution } = task;
  const { run } = execution;
  if (task.status !== 'reviewing' || task.reviewFlow !== 'dedicated' || isReviewerBootstrapPending(task) ||
      task.reviewBlocked || task.reviewWake || task.failure || (task.decision && !task.decision.answer) ||
      isUserInterruption(task.interruption) || execution.phase !== 'review' || execution.purpose ||
      execution.next || execution.queue || execution.round !== task.currentRound ||
      run?.role !== 'reviewer' || run.state !== 'active' || run.step !== 'executing' || run.purpose ||
      run.mergeLockHelper || run.repositoryLockHelper || run.settlementPending ||
      run.threadId !== task.threadId || run.operationId !== execution.operationId || run.generation !== execution.generation ||
      !task.rounds.some(round => round.round === execution.round && round.status === 'completed') ||
      task.rounds.some(round => round.status === 'running')) {
    throw new Error('The task has no abandoned, standalone reviewer run eligible for reboot recovery.');
  }

  const scope = run.processScopes?.[0];
  const tree = run.subtrees?.[0];
  const prefix = path.join(reviewerScopeDirectory(task), 'bridge-job-' + scopeId);
  if (run.processScopes?.length !== 1 || run.subtrees?.length !== 1 || !scope || !tree ||
      scope.id !== scopeId || scope.scopeId !== scopeId || scope.prefix !== prefix ||
      scope.sharedJobName || scope.purpose || tree.windowsJob?.sharedJobName ||
      !run.child || run.child.pid !== tree.root.pid || run.child.birthId !== tree.root.birthId ||
      fs.existsSync(prefix + '.done') || !windowsScopeLauncherMatchesSubtree(run, tree)) {
    throw new Error('The task lacks one matching standalone reviewer Job with a missing exit receipt.');
  }
  const bound = readReceipt(prefix + '.bound');
  if (bound.pid !== run.child.pid || bound.birthId !== run.child.birthId ||
      inspectWindowsProcessScopeEvidence(scope).state !== 'active') {
    throw new Error('The original reviewer launch was not durably bound and allowed to start.');
  }

  const identities = [run.owner, run.child, ...tree.descendants].map(({ pid, birthId }) => {
    if (!Number.isSafeInteger(pid) || pid <= 0 || !birthId || !/^\d{17,19}$/.test(birthId)) {
      throw new Error('The reviewer run has missing or invalid Windows process creation times.');
    }
    return { pid, birthId };
  });
  return { task, execution, run, bound, identities };
}

/** Retire an old reviewer using independently observed reboot evidence, without producing a Job receipt. */
export async function recoverRebootedReview(
  store: TaskStore, threadId: string, scopeId: string, checkOnly = false, readBoot = readWindowsBootEvidence,
): Promise<DelegationThread> {
  if (!/^[A-Za-z0-9_-]+$/.test(threadId) || !validScopeId(scopeId)) {
    throw new Error('A valid task ID and reviewer Windows Job scope ID are required.');
  }
  const storageDir = path.dirname(store.getStoragePath());
  const cancellations = new CancellationRegistry(storageDir);
  const ownership = new SessionOwnershipStore(storageDir);
  const readRun = (task: DelegationThread | undefined) => {
    const current = rebootedReview(task, scopeId);
    const { reviewerSessionId, callerSessionId, nativeSessionAssignments, initiatorAgent } = current.task;
    const assignment = nativeSessionAssignments?.reviewer;
    if (current.task.reviewerSessionCaptured !== true || !reviewerSessionId || reviewerSessionId !== callerSessionId ||
        !assignment || assignment.namespace !== nativeSessionNamespace(initiatorAgent)) {
      throw new Error('The reviewer has no matching pinned native-session assignment.');
    }
    const binding = ownership.verify({
      agent: initiatorAgent, namespace: assignment.namespace, sessionId: reviewerSessionId,
      threadId, role: 'reviewer', sessionEpoch: assignment.sessionEpoch,
    });
    if (!binding.ok) throw new Error(binding.reason);
    if (cancellations.peek(threadId)) throw new Error('There is a pending cancellation for this reviewer run.');
    return { ...current, session: binding.record };
  };
  const original = readRun(store.reloadTask(threadId));
  const boot = await readBoot();
  if (original.identities.some(identity => BigInt(identity.birthId) >= BigInt(boot.earliestFileTime))) {
    throw new Error('Windows boot evidence does not postdate every recorded reviewer process.');
  }
  const probes = await Promise.all(original.identities.map(({ pid, birthId }) => probeProcessIdentityAsync(pid, birthId)));
  if (probes.some(state => state !== 'exited')) {
    throw new Error('The original reviewer process identities have not all been confirmed exited.');
  }

  const revalidate = (task: DelegationThread | undefined) => {
    const fresh = readRun(task);
    if (fresh.execution.revision !== original.execution.revision || JSON.stringify(fresh.run) !== JSON.stringify(original.run) ||
        JSON.stringify(fresh.bound) !== JSON.stringify(original.bound) ||
        JSON.stringify(fresh.session) !== JSON.stringify(original.session)) {
      throw new Error('The reviewer run, binding or session changed during reboot recovery.');
    }
    return fresh;
  };
  if (checkOnly) return revalidate(store.reloadTask(threadId)).task;

  const reason = 'The reviewer host exited without a verdict. Windows startup event ' + boot.bootRecordId +
    ' (FILETIME ' + boot.bootFileTime + ', earliest ' + boot.earliestFileTime + ') postdates the recorded processes for run ' +
    original.run.id + ', Job ' + scopeId + '. Re-review is available.';
  return store.transitionExecution(threadId, original.execution.revision, fresh => {
    const { execution } = revalidate(fresh);
    const at = new Date().toISOString();
    execution.run = undefined;
    execution.lastOutcome = { code: 'REVIEW_OWNER_EXITED', reason, at };
    appendInterruption(fresh, { kind: 'error', reason, at, by: 'execution_controller' });
    applyReviewFailure(fresh, { kind: 'owner_exited', reason, round: execution.round, by: 'execution_controller' });
  });
}

export function isConfirmedBootstrapHandoffFailure(task: DelegationThread): boolean {
  return task.status === 'failed' && task.reviewFlow === 'dedicated' && task.execution?.version === 2 &&
    task.execution.phase === 'review' && task.execution.purpose === 'bootstrap' &&
    task.reviewBootstrap?.phase === 'confirmed';
}

function confirmedBootstrapHandoff(task: DelegationThread | undefined) {
  requireV2ExecutionEligibility(task, 'recover the confirmed reviewer bootstrap');
  const { execution, failure } = task;
  const round = task.rounds[0];
  if (!isConfirmedBootstrapHandoffFailure(task) || isReviewerBootstrapPending(task) ||
      failure?.stage !== 'review' || failure.code !== 'EXECUTION_ERROR' || failure.round !== 1 ||
      execution.lastOutcome?.code !== failure.code || execution.lastOutcome.at !== failure.at ||
      !(failure.reason.startsWith(`Execution revision mismatch for task ${task.threadId}:`) ||
        failure.reason === 'V2 native preparation run/operation/generation/role/phase/round/status identity is stale or invalid.') ||
      execution.run || execution.next || execution.queue ||
      execution.round !== 1 || task.currentRound !== 1 || task.workspace?.dispatchAccepted !== true ||
      !task.worktree?.deliveryTarget || task.worktree.approvedCommit || task.receiverSessionCaptured ||
      task.reviewBlocked || (task.decision && !task.decision.answer) || isUserInterruption(task.interruption) ||
      task.rounds.length !== 1 || round.round !== 1 || round.type !== 'initial' ||
      round.status !== 'running' || round.durationMs !== 0 || round.output || round.error ||
      round.assessment || round.executorAgent || round.tokenUsage || round.interruption) {
    throw new Error('The task has no unstarted initial round from a settled, confirmed reviewer bootstrap.');
  }
  return { task, execution, failure };
}

/** Queue the original initial round after confirming its only reviewer launch has exited. */
export async function recoverConfirmedBootstrapHandoff(
  store: TaskStore, threadId: string, scopeId?: string, checkOnly = false, planRetry?: import('./types').PlanRetryGuard,
): Promise<DelegationThread> {
  if (!/^[A-Za-z0-9_-]+$/.test(threadId) || (scopeId !== undefined && !validScopeId(scopeId))) {
    throw new Error('A valid task ID and, if supplied, reviewer Windows Job scope ID are required.');
  }
  const storageDir = path.dirname(store.getStoragePath());
  const cancellations = new CancellationRegistry(storageDir);
  const ownership = new SessionOwnershipStore(storageDir);
  const original = confirmedBootstrapHandoff(store.reloadTask(threadId));
  const readProof = ({ task, execution, failure }: ReturnType<typeof confirmedBootstrapHandoff>) => {
    const directory = reviewerScopeDirectory(task);
    const scopeFiles = fs.readdirSync(directory).filter(name => name.startsWith('bridge-job-'));
    const boundFiles = scopeFiles.filter(name => name.endsWith('.bound'));
    if (boundFiles.length > 1) {
      throw new Error('The task has more than one process scope. Cannot identify its only reviewer launch.');
    }
    const boundName = boundFiles[0];
    const recordedScope = boundName?.slice('bridge-job-'.length, -'.bound'.length);
    if (!recordedScope || !validScopeId(recordedScope) || (scopeId !== undefined && scopeId !== recordedScope)) {
      throw new Error('The task has no matching original reviewer Windows Job binding.');
    }
    if (scopeFiles.some(name => !name.startsWith(`bridge-job-${recordedScope}.`))) {
      throw new Error('The task has more than one process scope. Cannot identify its only reviewer launch.');
    }
    const bound = readReceipt(path.join(directory, boundName));
    if (!Number.isSafeInteger(bound.generation) || bound.generation < 1 || bound.generation > execution.generation) {
      throw new Error('The reviewer scope has an invalid generation for this operation.');
    }
    const proof = verifyReviewExit(task, { ...execution, generation: bound.generation }, recordedScope);
    const assignment = task.nativeSessionAssignments?.reviewer;
    if (!assignment || assignment.namespace !== nativeSessionNamespace(task.initiatorAgent)) {
      throw new Error('The reviewer has no matching pinned native-session assignment.');
    }
    const binding = ownership.verify({
      agent: task.initiatorAgent, namespace: assignment.namespace, sessionId: task.reviewerSessionId!,
      threadId, role: 'reviewer', sessionEpoch: assignment.sessionEpoch,
    });
    if (!binding.ok) throw new Error(`${binding.code}: ${binding.reason}`);
    if (!(Date.parse(task.createdAt) <= Date.parse(binding.record.createdAt) &&
        Date.parse(binding.record.createdAt) <= proof.completedAt && proof.completedAt <= Date.parse(failure.at))) {
      throw new Error('The reviewer session and exit evidence do not match the order of the bootstrap handoff.');
    }
    return { ...proof, generation: bound.generation, binding: binding.record };
  };
  const proof = readProof(original);
  if (cancellations.peek(threadId) ||
      await probeProcessIdentityAsync(proof.launcher.pid, proof.launcher.birthId) !== 'exited') {
    throw new Error('There is a pending cancellation or the original reviewer launcher has not been confirmed exited.');
  }
  const revalidate = (fresh: DelegationThread | undefined) => {
    const current = confirmedBootstrapHandoff(fresh);
    if (current.execution.revision !== original.execution.revision ||
        current.execution.operationId !== original.execution.operationId ||
        current.execution.generation !== original.execution.generation ||
        cancellations.peek(threadId) || JSON.stringify(readProof(current)) !== JSON.stringify(proof)) {
      throw new Error('The bootstrap handoff, cancellation or reviewer exit evidence changed during recovery.');
    }
    return current;
  };
  if (checkOnly) return revalidate(store.reloadTask(threadId)).task;

  return store.transitionExecution(threadId, original.execution.revision, fresh => {
    const { execution } = revalidate(fresh);
    if (planRetry) {
      if (!planRetryRetargetIsCurrent(fresh, planRetry)) throw new Error('PLAN_RETARGET_SUPERSEDED');
      if (!planRetry.intentId || (planRetry.stage || 'execution') !== 'review' || fresh.failureRevision !== planRetry.failureRevision || fresh.planRef?.planId !== planRetry.planRef.planId || fresh.planRef.nodeId !== planRetry.planRef.nodeId || fresh.planRef.attemptNo !== planRetry.planRef.attemptNo || fresh.planRef.intentId !== planRetry.planRef.intentId || fresh.planRetryReceipts?.some(r => r.intentId === planRetry.intentId)) throw new Error('PLAN_RETRY_STALE_OR_INELIGIBLE');
      (fresh.planRetryReceipts ??= []).push({ ...structuredClone(planRetry), generation: execution.generation, acceptedAt: new Date().toISOString() });
    }
    clearTaskFailure(fresh);
    fresh.status = 'queued';
    fresh.queuePhase = 'development';
    fresh.summary.lastOutputSnippet = 'Reviewer bootstrap already confirmed. Queued the original developer round.';
    execution.phase = 'develop';
    execution.purpose = undefined;
    execution.next = { phase: 'develop', round: 1, sourceRunId: proof.runId };
    execution.attempt = 0;
    execution.autoRetriesUsed = 0;
    execution.budget.spentActiveMs = 0;
    execution.lastOutcome = {
      code: 'BOOTSTRAP_HANDOFF_RECOVERED', reason: 'Confirmed reviewer exit and queued the original developer round.',
      at: new Date().toISOString(), evidencePath: proof.receiptPath,
    };
  });
}

/** Finish an already accepted review-to-rework transition without creating a round or a run. */
export async function recoverTimedOutReviewHandoff(store: TaskStore, threadId: string, round: number, scopeId: string): Promise<DelegationThread> {
  if (!/^[A-Za-z0-9_-]+$/.test(threadId) || !Number.isSafeInteger(round) || round < 2 ||
      !validScopeId(scopeId)) {
    throw new Error('A task ID, existing rework round and Windows Job scope ID are required.');
  }
  const original = timedOutReviewHandoff(store.reloadTask(threadId), round);
  const proof = verifyReviewExit(original.task, original.execution, scopeId, original.next.sourceRunId);
  const { pid, birthId } = proof.launcher;
  if (await probeProcessIdentityAsync(pid, birthId) !== 'exited') {
    throw new Error('The original Windows Job launcher has not been confirmed exited.');
  }

  return store.transitionExecution(threadId, original.execution.revision, (fresh) => {
    const current = timedOutReviewHandoff(fresh, round);
    const { execution, failure, next } = current;
    if (execution.operationId !== original.execution.operationId || execution.generation !== original.execution.generation ||
        next.sourceRunId !== original.next.sourceRunId) throw new Error('The reviewer handoff changed during recovery.');
    const currentProof = verifyReviewExit(current.task, execution, scopeId, next.sourceRunId);
    if (currentProof.launcher.pid !== pid || currentProof.launcher.birthId !== birthId ||
        currentProof.launchId !== proof.launchId || currentProof.receiptPath !== proof.receiptPath) {
      throw new Error('The reviewer exit evidence changed during recovery.');
    }

    const interruption = fresh.interruption;
    appendInterruption(fresh, { kind: 'timeout', reason: failure.reason, at: failure.at, by: 'execution_controller' });
    fresh.interruption = interruption;
    clearTaskFailure(fresh);
    fresh.status = 'queued';
    fresh.queuePhase = 'development';
    execution.phase = next.phase;
    execution.round = next.round;
    execution.attempt = 0;
    execution.autoRetriesUsed = 0;
    execution.budget.spentActiveMs = 0;
    execution.lastOutcome = {
      code: 'REVIEW_HANDOFF_RECOVERED', reason: `Confirmed reviewer exit and queued existing rework round ${round}.`,
      at: new Date().toISOString(), evidencePath: proof.receiptPath,
    };
  });
}

function parkedPausedRework(task: DelegationThread | undefined, round: number) {
  requireV2ExecutionEligibility(task, 'resume the parked rework');
  const { execution, reviewBlocked } = task;
  const rework = task.rounds.at(-1);
  if (task.reviewFlow !== 'dedicated' || isReviewerBootstrapPending(task) || task.status !== 'reviewing' ||
      !reviewBlocked || reviewBlocked.by !== 'caller' || reviewBlocked.waitingForThreadId || task.reviewWake || task.failure ||
      (task.decision && !task.decision.answer) || execution.phase !== 'review' || execution.purpose ||
      execution.run || execution.next || execution.attempt !== 2 || execution.queue?.reason !== 'dependency' ||
      execution.queue.enteredAt !== reviewBlocked.at || execution.queue.notBefore ||
      task.currentRound !== round || execution.round >= round ||
      rework?.round !== round || rework.type !== 'rework' || rework.status !== 'paused' ||
      rework.interruption?.kind !== 'paused' || rework.interruption.by !== 'user' ||
      (task.interruption && (task.interruption.kind !== 'paused' || task.interruption.at !== rework.interruption.at ||
        task.interruption.by !== 'user')) ||
      rework.durationMs !== 0 || rework.output || rework.error || rework.assessment || rework.executorAgent || rework.tokenUsage ||
      task.rounds.slice(0, -1).some(entry => entry.round >= round || entry.status === 'running') ||
      !task.rounds.some(entry => entry.round === execution.round && entry.status === 'completed')) {
    throw new Error('The task has no unstarted user-paused rework hidden by a parked review.');
  }
  const requestedAt = Date.parse(rework.timestamp);
  const pausedAt = Date.parse(rework.interruption.at);
  const parkedAt = Date.parse(reviewBlocked.at);
  if (!(requestedAt < pausedAt && pausedAt < parkedAt)) throw new Error('The recorded pause and review park are not in order.');
  return { task, execution, rework, requestedAt, pausedAt, parkedAt };
}

/** Explicitly resume an existing paused rework after a second reviewer parked it. */
export async function resumeParkedPausedRework(
  store: TaskStore, threadId: string, round: number, sourceScopeId: string, parkedScopeId: string,
): Promise<DelegationThread> {
  if (!/^[A-Za-z0-9_-]+$/.test(threadId) || !Number.isSafeInteger(round) || round < 2 ||
      !validScopeId(sourceScopeId) || !validScopeId(parkedScopeId) || sourceScopeId === parkedScopeId) {
    throw new Error('A task ID, existing rework round and two distinct reviewer scope IDs are required.');
  }
  const cancellations = new CancellationRegistry(path.dirname(store.getStoragePath()));
  const original = parkedPausedRework(store.reloadTask(threadId), round);
  const readProofs = (record: ReturnType<typeof parkedPausedRework>) => {
    const source = verifyReviewExit(record.task, record.execution, sourceScopeId);
    const park = verifyReviewExit(record.task, record.execution, parkedScopeId);
    if (source.runId === park.runId || source.launchId === park.launchId ||
        source.completedAt < record.requestedAt || source.completedAt > record.parkedAt ||
        park.completedAt < record.parkedAt) {
      throw new Error('The original reviewer and parked reviewer receipts do not match the handoff order.');
    }
    return { source, park };
  };
  const proof = readProofs(original);
  for (const { launcher } of [proof.source, proof.park]) {
    if (await probeProcessIdentityAsync(launcher.pid, launcher.birthId) !== 'exited') {
      throw new Error('A Windows Job launcher has not been confirmed exited.');
    }
  }
  return store.transitionExecution(threadId, original.execution.revision, fresh => {
    const current = parkedPausedRework(fresh, round);
    const { execution, rework } = current;
    if (execution.operationId !== original.execution.operationId || execution.generation !== original.execution.generation ||
        current.pausedAt !== original.pausedAt || current.parkedAt !== original.parkedAt ||
        JSON.stringify(readProofs(current)) !== JSON.stringify(proof) || cancellations.peek(threadId)) {
      throw new Error('The parked rework, cancellation or reviewer exit evidence changed during recovery.');
    }
    rework.status = 'running';
    rework.interruption = undefined;
    fresh.interruption = undefined;
    fresh.reviewBlocked = undefined;
    fresh.status = 'queued';
    fresh.queuePhase = 'development';
    fresh.summary.lastOutputSnippet = `Resuming rework in the same session (Round ${round})...`;
    execution.phase = 'develop';
    execution.round = round;
    execution.queue = undefined;
    execution.next = { phase: 'develop', round, sourceRunId: proof.source.runId };
    execution.attempt = 0;
    execution.autoRetriesUsed = 0;
    execution.budget.spentActiveMs = 0;
    execution.lastOutcome = {
      code: 'PARKED_REWORK_RESUMED', reason: `Confirmed both reviewers exited and resumed existing rework round ${round}.`,
      at: new Date().toISOString(), evidencePath: proof.park.receiptPath,
    };
  });
}
