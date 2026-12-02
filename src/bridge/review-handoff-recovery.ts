import * as fs from 'node:fs';
import * as path from 'node:path';
import { CancellationRegistry } from './cancellation-registry';
import { requireV2ExecutionEligibility } from './execution-gate';
import { probeProcessIdentityAsync } from './platform';
import { WORKER_LOG_DIRNAME } from './round-log';
import type { TaskStore } from './task-store';
import { appendInterruption, clearTaskFailure, isReviewerBootstrapPending, isUserInterruption, type DelegationThread, type ExecutionControl } from './types';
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

function verifyReviewExit(task: DelegationThread, execution: ExecutionControl, scopeId: string, expectedRunId?: string) {
  if (!task.artifactDir || !path.isAbsolute(task.artifactDir)) throw new Error('The task has no pinned artifact directory.');
  const directory = path.join(fs.realpathSync(task.artifactDir), WORKER_LOG_DIRNAME);
  if (!fs.lstatSync(directory).isDirectory()) throw new Error('The pinned task log directory is invalid.');
  const prefix = path.join(directory, `bridge-job-${scopeId}`);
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
