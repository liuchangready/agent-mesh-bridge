import * as fs from 'fs';
import * as path from 'path';
import type { ChildProcess } from 'child_process';
import { AgentId, DelegationThread, FailureStage, findInFlightRound, shouldResumeNativeSession } from './types';
import { TaskStore } from './task-store';
import { AutonomousRunner } from './autonomous-runner';
import { CallbackManager } from './callback-manager';
import { ProcessScopeRef } from './process-scope';
import { readCodexReviewStartupBlock } from './review-wake';
import { roundExecutionLogPath } from './round-log';

/** Phase invocation and result capture; the controller owns runs and settlement. */
export class DevelopReviewAdapters {
  constructor(
    private readonly taskStore: TaskStore,
    private readonly runner: AutonomousRunner,
    private readonly callbackManager: CallbackManager,
    private readonly defaultBudgetLimitMs: number,
    private readonly transitionTask: (id: string, change: (thread: DelegationThread) => void) => Promise<DelegationThread>,
    private readonly claimSessionForRun: (thread: DelegationThread, role: 'developer' | 'reviewer', agent: AgentId, sessionId: string) => Promise<{ ok: true } | { ok: false; code: 'SESSION_OWNERSHIP_CONFLICT' | 'SESSION_OWNERSHIP_UNVERIFIED'; reason: string }>,
    private readonly reserveProcessScope: (scope: ProcessScopeRef, expected: { phase: 'develop' | 'review'; round: number; purpose?: 'bootstrap' | 'merge_resolution' }) => Promise<void>,
  ) {}

  public async executeDevelopAdapter(
    threadId: string,
    runId: string,
    onChildPid: (pid: number | undefined, childProcess?: ChildProcess, childBirthId?: string) => void | Promise<void>,
    identity?: { runId?: string; operationId?: string; generation?: number; round?: number },
  ): Promise<
    | { ok: true }
    | { ok: false; code: string; reason: string; stage?: FailureStage; quotaResetsAt?: string; transient?: boolean }
  > {
    this.taskStore.ensureUpToDate();
    const thread = this.taskStore.getTask(threadId);
    if (!thread) return { ok: false, code: 'NOT_FOUND', reason: 'Task not found' };

    // Pre-spawn invalidation check: pause, cleanup, cancellation, stopping, or identity replacement
    if (thread.execution?.version === 2 && identity) {
      if (
        !thread.execution?.run ||
        thread.execution.run.id !== runId ||
        thread.execution.run.state === 'stopping' ||
        thread.execution.run.unconfirmed ||
        thread.status === 'paused' ||
        thread.status === 'completed' ||
        thread.status === 'failed' ||
        Boolean(thread.cleanup) ||
        (identity?.generation !== undefined && thread.execution.generation !== identity.generation) ||
        (identity?.operationId !== undefined && thread.execution.operationId !== identity.operationId) ||
        (identity?.round !== undefined && thread.execution.round !== identity.round)
      ) {
        return {
          ok: false,
          code: 'INVALIDATED_BEFORE_SPAWN',
          reason: thread.cleanup
            ? `Task reserved for cleanup (${thread.cleanup.action})`
            : thread.status === 'paused'
              ? 'Task was paused before spawn'
              : 'Execution identity invalidated before spawn',
        };
      }
    }

    const round = findInFlightRound(thread) || thread.rounds[thread.rounds.length - 1];
    if (!round) return { ok: false, code: 'NO_ROUND', reason: 'No round to execute' };

    const isRework = shouldResumeNativeSession(thread, round);
    const promptText = round.prompt;

    const limitMs = thread.execution?.budget?.limitMs ?? this.defaultBudgetLimitMs;
    const spentActiveMs = thread.execution?.budget?.spentActiveMs ?? 0;
    const remainingMs = Math.max(1000, limitMs - spentActiveMs);

    const logPath = roundExecutionLogPath(threadId, round.round, path.dirname(this.taskStore.getStoragePath()), thread.artifactDir);
    try {
      fs.mkdirSync(path.dirname(logPath), { recursive: true });
    } catch {}
    const appendLog = (chunk: string) => {
      try {
        fs.appendFileSync(logPath, chunk, 'utf8');
      } catch {}
    };

    // Run execution with runner maxRetries = 0 (controller owns retries)
    const result = await this.runner.execute({
      taskThreadId: threadId,
      agent: thread.targetAgent,
      prompt: promptText,
      receiverSessionId: thread.receiverSessionId || '',
      isRework,
      cwd: thread.workspace?.executionPath,
      artifactDir: thread.artifactDir,
      model: thread.targetModel,
      taskRound: round.round,
      executionIdentity: thread.execution?.version === 2 ? {
        runId,
        operationId: identity?.operationId || thread.execution.operationId,
        generation: identity?.generation ?? thread.execution.generation,
        phase: 'develop',
        round: identity?.round ?? round.round,
        role: 'developer',
      } : undefined,
      timeoutMs: remainingMs,
      previousTokenUsage: round.tokenUsage,
      maxRetries: 0,
      onStdoutChunk: appendLog,
      onStderrChunk: appendLog,
      onChildPid: (pid, childProc, childBirthId) => {
        return onChildPid(pid, childProc, childBirthId);
      },
      onProcessScopeReserved: async (scope: ProcessScopeRef) => {
        await this.reserveProcessScope(scope, { phase: 'develop', round: identity?.round ?? round.round });
      },
      preSpawnGuard: () => {
        this.taskStore.ensureUpToDate();
        const t = this.taskStore.getTask(threadId);
        if (!t || !t.execution?.run || t.execution.run.id !== runId) {
          return { ok: false, reason: 'Execution run invalidated before spawn' };
        }
        if (
          t.status !== 'running' ||
          Boolean(t.cleanup) ||
          t.execution.run.state === 'stopping' ||
          t.execution.run.unconfirmed ||
          (identity?.generation !== undefined && t.execution.generation !== identity.generation) ||
          (identity?.operationId !== undefined && t.execution.operationId !== identity.operationId) ||
          (identity?.round !== undefined && t.execution.round !== identity.round)
        ) {
          return {
            ok: false,
            reason: t.cleanup
              ? `Task reserved for cleanup (${t.cleanup.action})`
              : t.status === 'paused'
                ? 'Task was paused before spawn'
                : t.status === 'wait_decision'
                  ? 'Task entered wait_decision before spawn'
                  : 'Execution identity invalidated before spawn',
          };
        }
        return { ok: true };
      },
    });

    let ownershipFailure: { code: 'SESSION_OWNERSHIP_CONFLICT' | 'SESSION_OWNERSHIP_UNVERIFIED'; reason: string } | undefined;
    // Static session ownership only applies to v2 tasks. Legacy dedicated/v1
    // tasks must keep their historical first-turn ID capture semantics.
    if (thread.execution?.version === 2 && result.actualSessionId && result.actualSessionId !== thread.receiverSessionId) {
      const ownership = await this.claimSessionForRun(thread, 'developer', thread.targetAgent, result.actualSessionId);
      if (!ownership.ok) {
        ownershipFailure = ownership;
        result.actualSessionId = undefined;
      }
    }

    // Check assessment
    const assessment = result.assessment;
    const actualOutput = result.extractedOutput || '';
    const success = !ownershipFailure && Boolean(assessment?.success && assessment.stream?.hasActualOutput);

    // Save outputs on task
    await this.transitionTask(threadId, (t) => {
      if (!t.execution?.run || t.execution.run.id !== runId) {
        throw new Error(`Stale develop run write rejected: expected run ${t.execution?.run?.id}, got ${runId}`);
      }
      if (t.execution.run.state === 'stopping' || t.execution.run.unconfirmed) {
        throw new Error(`Stopping develop run write rejected for ${runId}`);
      }
      if (identity?.generation !== undefined && t.execution.generation !== identity.generation) {
        throw new Error(`Stale develop generation write rejected: expected ${t.execution.generation}, got ${identity.generation}`);
      }
      if (identity?.operationId !== undefined && t.execution.operationId !== identity.operationId) {
        throw new Error(`Stale develop operationId write rejected: expected ${t.execution.operationId}, got ${identity.operationId}`);
      }
      if (identity?.round !== undefined && t.execution.round !== identity.round) {
        throw new Error(`Stale develop round write rejected: expected ${t.execution.round}, got ${identity.round}`);
      }
      const activeRound = t.rounds.find((r) => r.round === round.round) || t.rounds[t.rounds.length - 1];
      if (activeRound) {
        activeRound.output = actualOutput;
        activeRound.durationMs = result.durationMs || 0;
        activeRound.status = success ? 'completed' : 'failed';
        if (ownershipFailure) activeRound.error = `${ownershipFailure.code}: ${ownershipFailure.reason}`;
        activeRound.assessment = assessment;
        activeRound.tokenUsage = result.tokenUsage;
        activeRound.executorAgent = t.targetAgent;
        activeRound.executorModel = t.targetModel;
      }
      if (result.actualSessionId) {
        t.receiverSessionId = result.actualSessionId;
        t.receiverSessionCaptured = true;
      }
      if (t.execution?.run?.id === runId) {
        t.execution.lastOutcome = {
          code: ownershipFailure?.code || assessment?.errorCode || (success ? 'OK' : 'EXECUTION_FAILED'),
          reason: ownershipFailure?.reason || result.error || (success ? 'Success' : 'Execution failed'),
          at: new Date().toISOString(),
        };
      }
    });

    if (success) {
      return { ok: true };
    }

    const errorText = `${result.error || ''}\n${result.stderr || ''}`;
    let quotaResetsAt: string | undefined;
    const isRateLimit =
      (typeof this.runner.isRateLimitOrQuotaError === 'function' && this.runner.isRateLimitOrQuotaError(errorText)) ||
      assessment?.errorCode === 'RATE_LIMITED';
    if (isRateLimit) {
      const info = (this.runner as any).detector?.getRateLimitTracker?.()?.getRateLimit?.(thread.targetAgent);
      if (info?.resetsAt) {
        quotaResetsAt = info.resetsAt;
      }
    }

    const errorCode = ownershipFailure?.code || assessment?.errorCode || (result.exitCode !== 0 ? 'NONZERO_EXIT' : 'EMPTY_OUTPUT');
    const isTransient = !ownershipFailure && (typeof this.runner.isTransientError === 'function' ? this.runner.isTransientError(result) : false);
    const nonTransientCodes = new Set(['EMPTY_OUTPUT', 'TIMEOUT', 'UNKNOWN']);

    return {
      ok: false,
      code: errorCode,
      reason: ownershipFailure?.reason || result.error || `Execution failed with ${errorCode}`,
      stage: 'execution',
      quotaResetsAt,
      transient: isTransient && !nonTransientCodes.has(errorCode),
    };
  }

  private async executeBootstrapAdapter(
    thread: DelegationThread,
    runId: string,
    onChildPid?: (pid: number | undefined, childProcess?: ChildProcess, childBirthId?: string) => void | Promise<void>,
    identity?: { runId?: string; operationId?: string; generation?: number; round?: number },
  ): Promise<{ ok: true; verdict: 'bootstrap' } | { ok: false; code: string; reason: string; stage: FailureStage; transient?: boolean }> {
    const bootstrapOutcome = await this.callbackManager.launchReviewerBootstrap(thread, onChildPid,
      thread.execution?.version === 2 ? {
        runId: identity?.runId || thread.execution.run?.id || runId,
        operationId: identity?.operationId || thread.execution.operationId,
        generation: identity?.generation ?? thread.execution.generation,
        phase: 'review',
        round: identity?.round ?? thread.execution.round,
        role: 'reviewer',
      } : undefined);
    if (bootstrapOutcome.confirmed) {
      return { ok: true, verdict: 'bootstrap' };
    }
    return {
      ok: false,
      code: 'BOOTSTRAP_FAILED',
      reason: bootstrapOutcome.error || 'Reviewer bootstrap failed to confirm dispatch_task',
      stage: 'bootstrap',
      transient: bootstrapOutcome.transient,
    };
  }

  /**
   * Adapter for phase: review
   */
  public async executeReviewAdapter(
    threadId: string,
    runId: string,
    purpose?: 'bootstrap' | 'merge_resolution',
    onChildPid?: (pid: number | undefined, childProcess?: ChildProcess, childBirthId?: string) => void | Promise<void>,
    identity?: { runId?: string; operationId?: string; generation?: number; round?: number },
  ): Promise<
    | { ok: true; verdict?: 'bootstrap' | 'approve' | 'rework' | 'wait_decision' | 'completed' }
    | { ok: false; code: string; reason: string; stage?: FailureStage; quotaResetsAt?: string; transient?: boolean }
  > {
    this.taskStore.ensureUpToDate();
    const thread = this.taskStore.getTask(threadId);
    if (!thread) return { ok: false, code: 'NOT_FOUND', reason: 'Task not found' };

    // Pre-spawn invalidation check
    if (thread.execution?.version === 2 && identity) {
      if (
        !thread.execution?.run ||
        thread.execution.run.id !== runId ||
        thread.execution.run.state === 'stopping' ||
        thread.execution.run.unconfirmed ||
        thread.status === 'paused' ||
        thread.status === 'completed' ||
        thread.status === 'failed' ||
        Boolean(thread.cleanup) ||
        (identity?.generation !== undefined && thread.execution.generation !== identity.generation) ||
        (identity?.operationId !== undefined && thread.execution.operationId !== identity.operationId) ||
        (identity?.round !== undefined && thread.execution.round !== identity.round)
      ) {
        return {
          ok: false,
          code: 'INVALIDATED_BEFORE_SPAWN',
          reason: thread.cleanup
            ? `Task reserved for cleanup (${thread.cleanup.action})`
            : thread.status === 'paused'
              ? 'Task was paused before spawn'
              : 'Execution identity invalidated before spawn',
        };
      }
    }

    // Check if dedicated reviewer bootstrap
    if (purpose === 'bootstrap' || (thread.reviewFlow === 'dedicated' && thread.reviewBootstrap?.phase !== 'confirmed')) {
      return this.executeBootstrapAdapter(thread, runId, onChildPid, identity);
    }

    // Normal review turn
    const baselineApprovedCommit = thread.worktree?.approvedCommit;
    const baselineRoundsCount = thread.rounds.length;
    const baselineDecisionsCount = thread.decisions?.length || 0;

    const reviewRound = [...(thread.rounds || [])].reverse().find((r) => r.type !== 'approval') || thread.rounds[0];
    const reviewerIdentity = thread.execution?.version === 2 ? {
      runId,
      operationId: identity?.operationId || thread.execution.operationId,
      generation: identity?.generation ?? thread.execution.generation,
      phase: 'review' as const,
      round: identity?.round ?? thread.execution.round,
      role: 'reviewer' as const,
    } : undefined;
    const wakeResult = await this.callbackManager.launchReviewer(thread, reviewRound, onChildPid, reviewerIdentity);

    // Re-read task to observe durable verdict
    const freshThread = this.taskStore.getTask(threadId);
    if (!freshThread) return { ok: false, code: 'NOT_FOUND', reason: 'Task disappeared' };

    if (freshThread.worktree?.approvedCommit && freshThread.worktree.approvedCommit !== baselineApprovedCommit) {
      return { ok: true, verdict: 'approve' };
    }
    if (freshThread.rounds.length > baselineRoundsCount || freshThread.status === 'running') {
      return { ok: true, verdict: 'rework' };
    }
    if ((freshThread.decisions?.length || 0) > baselineDecisionsCount || freshThread.status === 'wait_decision') {
      return { ok: true, verdict: 'wait_decision' };
    }
    if (freshThread.status === 'merging' || (freshThread.status === 'queued' && freshThread.queuePhase === 'merge')) {
      return { ok: true, verdict: 'approve' };
    }
    if (freshThread.status === 'completed') {
      return { ok: true, verdict: 'completed' };
    }
    if (freshThread.reviewBlocked !== undefined) {
      return {
        ok: false,
        code: 'REVIEW_BLOCKED',
        reason: 'Reviewer blocked task',
        stage: 'review',
        transient: false,
      };
    }

    // A rejected MCP call can leave no durable verdict even after a clean CLI exit.
    if (thread.initiatorAgent === 'codex' && wakeResult.exitCode === 0 && wakeResult.assessment?.success !== false) {
      const startupBlock = readCodexReviewStartupBlock(wakeResult.output);
      if (startupBlock) return { ok: false, code: 'V2_STARTUP_BLOCKED', reason: startupBlock, stage: 'review' };
    }
    return {
      ok: false,
      code: wakeResult.assessment && !wakeResult.assessment.success
        ? wakeResult.assessment.errorCode || 'REVIEW_FAILED'
        : wakeResult.exitCode !== undefined && wakeResult.exitCode !== 0 ? 'NONZERO_EXIT' : 'NO_VERDICT',
      reason:
        wakeResult.error ||
        'Reviewer turn ended without recording a review verdict',
      stage: 'review',
      quotaResetsAt: wakeResult.quotaResetsAt,
      transient: wakeResult.assessment?.errorCode !== 'RATE_LIMITED' && wakeResult.transient === true &&
        wakeResult.assessment?.errorCode !== 'EMPTY_OUTPUT' &&
        wakeResult.assessment?.errorCode !== 'TIMEOUT' && wakeResult.assessment?.errorCode !== 'UNKNOWN',
    };
  }

}
