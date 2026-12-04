import { PlanDispatchJournal, PlanDispatchReconciliation } from './plan-dispatch-journal';
import { PlanRef } from './types';
import { resolveTaskTemplate } from './task-templates';
import * as crypto from 'crypto';
import * as fs from 'fs';
import * as path from 'path';
import {
  AgentId,
  DelegationThread,
  DelegationRound,
  DispatchTaskParams,
  DispatchResult,
  WorktreeInfo,
  getModelRouting,
  ExecutionPhase,
} from './types';
import { ExecutionController } from './execution-controller';
import { ensureTaskDataDir, removeTaskDataDir } from './task-data-dir';
import { resolveReviewFlow, writeReviewerBootstrapToken } from './reviewer-bootstrap';
import { TaskStore } from './task-store';
import { ActiveAgentResolver } from './active-agent-resolver';
import { resolveGitRepository, resolveMainWorkspaceRoot, createTaskWorktree, gitOutput, GitRepository } from './git-worktree';
import { resolveConfiguredModel, resolveInitiatorModel } from './model-catalog';
import { ModelApprovalHandler, resolveDispatchModel } from './model-approval';
import { assertCanExecute } from './agent-capabilities';
import { WorkspaceRegistry, WorkspaceResolver, physicalDirectory, findUniqueWindow, readWindow, hasResidentExecutionHost } from './workspace';

class ExistingPlanDispatch extends Error {
  constructor(readonly result?: PlanDispatchReconciliation) { super(); }
}

/** Only read Git state; failure to inspect any part of it means unknown. */
function noTaskGitResources(repo: GitRepository, threadId: string, artifactDir: string, storageDir: string): boolean {
  try {
    const worktreePath = path.resolve(artifactDir, 'worktree');
    try { fs.lstatSync(worktreePath); return false; }
    catch (error) { if ((error as NodeJS.ErrnoException).code !== 'ENOENT') return false; }
    const comparable = (p: string) => process.platform === 'win32' ? path.resolve(p).toLowerCase() : path.resolve(p);
    const worktrees = gitOutput(repo.repositoryPath, ['worktree', 'list', '--porcelain', '-z'], storageDir).split('\0');
    if (worktrees.some(line => line.startsWith('worktree ') && comparable(line.slice(9)) === comparable(worktreePath))) return false;
    const branch = `refs/heads/mesh/task/${threadId}`;
    return !gitOutput(repo.repositoryPath, ['for-each-ref', '--format=%(refname)', branch], storageDir).split(/\r?\n/).includes(branch);
  } catch { return false; }
}

export class AsyncDispatcher {
  private taskStore: TaskStore;
  private resolver: ActiveAgentResolver;
  private readonly storageDir: string;
  /** Answers model-switch confirmations; the file channel unless overridden. */
  private modelApprovalHandler?: ModelApprovalHandler;

  constructor(
    taskStore: TaskStore,
    resolver: ActiveAgentResolver,
    private readonly v2?: { admitted: boolean },
  ) {
    this.taskStore = taskStore;
    this.resolver = resolver;
    this.storageDir = path.dirname(taskStore.getStoragePath());
  }

  /**
   * Replace how a non-default receiver model is confirmed. Production uses the
   * cross-process file channel (the VS Code extension host answers it); tests
   * inject a decision directly.
   */
  public setModelApprovalHandler(handler: ModelApprovalHandler | undefined): void {
    this.modelApprovalHandler = handler;
  }

  /**
   * Dispatches a new task asynchronously and non-blockingly.
   */
  public async dispatchTask(params: DispatchTaskParams): Promise<DispatchResult> {
    return this.dispatchTaskInternal(params);
  }

  /** Host-only use case. Tool arguments never supply this separate parameter. */
  public async dispatchPlanTask(params: DispatchTaskParams, planRef: PlanRef): Promise<PlanDispatchReconciliation> {
    try { await this.dispatchTaskInternal(params, planRef); }
    catch (error) {
      if (!(error instanceof ExistingPlanDispatch)) throw error;
      if (error.result) return error.result;
    }
    return this.reconcilePlanDispatch(planRef);
  }
  public reconcilePlanDispatch(planRef: PlanRef): PlanDispatchReconciliation {
    return new PlanDispatchJournal(this.storageDir, this.taskStore).reconcile(planRef);
  }
  /** Read-only distinction between an unstarted reservation and a terminal journal receipt. */
  public hasPlanDispatchReservation(planRef: PlanRef): boolean { return !!new PlanDispatchJournal(this.storageDir, this.taskStore).read(planRef); }
  public getPlanDispatchReservation(planRef: PlanRef) { return new PlanDispatchJournal(this.storageDir, this.taskStore).read(planRef); }
  private async dispatchTaskInternal(params: DispatchTaskParams, planRef?: PlanRef): Promise<DispatchResult> {
    if (this.v2 && !this.v2.admitted) throw new Error('V2_STARTUP_BLOCKED: runtime component preflight has not passed.');
    const submitOnly = Boolean(this.v2);
    if (submitOnly && !await hasResidentExecutionHost(this.storageDir)) {
      throw new Error('RESIDENT_EXECUTION_REQUIRED: Open the Agent Bridge extension host and wait for its runtime preflight before dispatching.');
    }
    if (Object.prototype.hasOwnProperty.call(params, 'workspacePath')) throw new Error('workspacePath is not supported; use workspaceRoot or workspaceId');
    if (!params.title?.trim() || !params.prompt?.trim()) {
      throw new Error('A task title and prompt are required for a normal dispatch.');
    }
    const journal = planRef ? new PlanDispatchJournal(this.storageDir, this.taskStore) : undefined;
    const checkMissingReservation = () => {
      if (!planRef || !journal) return;
      try { if (journal.read(planRef)) return; }
      catch { throw new ExistingPlanDispatch(journal.reconcile(planRef)); }
      const evidence = journal.reconcile(planRef);
      if (evidence.state !== 'no_side_effects') {
        // A concurrent registration must still pass the usual workspace/ref
        // comparison at the existing-reservation or exclusive-create branch.
        try { if (journal.read(planRef)) return; } catch { /* retain the uncertain result */ }
        throw new ExistingPlanDispatch(evidence.state === 'unknown' ? evidence : { state: 'unknown', reason: 'Reservation changed during reconciliation' });
      }
    };
    // A missing reservation is not evidence that a prior task does not exist.
    // Inspect authoritative files before approvals, workspace publication or Git writes.
    checkMissingReservation();
    let targetAgent: AgentId;

    if (!params.targetAgent || params.targetAgent === 'default') {
      const resolved = await this.resolver.resolveActiveAgent();
      targetAgent = resolved.agent;
    } else {
      targetAgent = params.targetAgent;
    }
    assertCanExecute(targetAgent, 'receive delegated work');

    const callerFromEnv = (process.env.MESH_CALLER_AGENT as AgentId) || undefined;
    // Who is speaking for itself here. `undefined` means the caller identity is
    // genuinely unknown (legacy in-process callers); the historical
    // "antigravity" fallback below must not turn that into a self-dispatch hit.
    const knownInitiator: AgentId | undefined = params.initiatorAgent || callerFromEnv;

    const reviewFlow = resolveReviewFlow(params.reviewFlow);
    const initiatorAgent: AgentId = knownInitiator || 'antigravity';
    assertCanExecute(initiatorAgent, 'review delegated tasks', 'initiator');
    const now = new Date();
    const threadId = this.generateThreadId(now);
    const receiverSessionId = crypto.randomUUID();
    const nowIso = now.toISOString();
    const registry = new WorkspaceRegistry(this.storageDir);
    const resolver = new WorkspaceResolver(registry);
    const requestedWorkspace = params.workspaceId ? resolver.resolve(params.workspaceId) : undefined;
    if (!params.workspaceRoot && !requestedWorkspace) throw new Error('WORKSPACE_REQUIRED');
    const repositoryPath = physicalDirectory(params.workspaceRoot || requestedWorkspace!.rootPath);
    const repository = resolveGitRepository(repositoryPath, this.storageDir, params.targetBranch);
    const mainRoot = resolveMainWorkspaceRoot(repositoryPath, repository.commonDir, this.storageDir);
    const selected = registry.register(mainRoot || repositoryPath);
    if (requestedWorkspace && requestedWorkspace.id !== selected.id &&
        physicalDirectory(requestedWorkspace.rootPath) !== repositoryPath) {
      throw new Error('WORKSPACE_MISMATCH');
    }
    const checkExistingReservation = () => {
      if (!planRef || !journal) return;
      let prior: ReturnType<PlanDispatchJournal['read']>;
      try { prior = journal.read(planRef); }
      catch { throw new ExistingPlanDispatch(journal.reconcile(planRef)); }
      if (prior) {
        if (!repository.deliveryTarget || prior.workspaceRoot !== selected.rootPath || prior.commonDir !== repository.commonDir ||
            prior.deliveryRef !== repository.deliveryTarget.ref || prior.deliveryRepositoryPath !== repository.deliveryTarget.repositoryPath)
          throw new Error('Plan dispatch workspace or delivery target conflicts with the existing attempt');
        throw new ExistingPlanDispatch();
      }
    };
    checkExistingReservation();
    const taskTemplate = params.templateId !== undefined ? resolveTaskTemplate(selected.rootPath, params.templateId) : undefined;
    const windowContext = params.workspaceOrigin
      ? readWindow(this.storageDir, params.workspaceOrigin)
      : params.suppressWorkspaceOriginInference ? undefined : findUniqueWindow(this.storageDir, selected.rootPath);

    const round1: DelegationRound = {
      round: 1,
      type: 'initial',
      prompt: params.prompt,
      status: 'running',
      durationMs: 0,
      timestamp: nowIso,
    };

    this.taskStore.loadFromDisk();

    // Record both ends of the model routing: the model the sender is on (best
    // effort) and the model the receiver will execute with. Pinning the receiver
    // model here keeps rework/retry rounds on one model and makes the task list
    // show exactly what will run.
    //
    // The configured default wins unless the caller declares an explicit user
    // request AND the user confirms the switch in VS Code (see model-approval).
    const initiatorModel = resolveInitiatorModel(initiatorAgent, params.initiatorModel);
    const modelResolution = await resolveDispatchModel({
      targetAgent, requestedModel: params.model,
      requestedByUser: params.modelRequestedByUser === true,
      initiatorAgent, title: params.title, handler: this.modelApprovalHandler,
    });
    const targetModel = modelResolution.model;
    const modelNotice = modelResolution.notice;

    // Dedicated reviewer model: the sender-side default, pinned for the whole
    // task. It must never fall back to the receiver default, or a same-agent task
    // would trivially review itself with the execution model.
    const reviewerModel = resolveConfiguredModel(initiatorAgent, undefined, 'initiator');
    if (initiatorAgent === targetAgent) {
      if (!reviewerModel) {
        throw new Error(
          `Refusing same-agent task "${params.title}": configure a sender-side reviewer model for ` +
            `${initiatorAgent} (agentMeshBridge.initiatorModels.*) that differs from the receiver model.`,
        );
      }
      if (!targetModel) {
        throw new Error(
          `Refusing same-agent task "${params.title}": configure a receiver-side model for ` +
            `${initiatorAgent} (agentMeshBridge.models.*) so the reviewer and the executor cannot be the same model.`,
        );
      }
      const samePinnedModel = reviewerModel === targetModel;
      if (samePinnedModel) {
        throw new Error(
          `Refusing same-agent task "${params.title}": reviewer and receiver both run ${reviewerModel}. ` +
            `A model must not review its own output; configure a different sender-side model for ${initiatorAgent}.`,
        );
      }
    }

    checkMissingReservation();
    checkExistingReservation();
    this.taskStore.loadFromDisk();
    if (!this.taskStore.canAcceptTask()) {
      throw new Error('The task ledger is full and every stored task contains active, unmerged, or otherwise non-evictable work. Merge or explicitly delete retained tasks before dispatching another.');
    }
    // One bridge-side directory owns every file this task will produce. Create
    // it before the ledger row and worktree so a failed dispatch can be cleaned
    // as a unit, and persist the absolute path immediately (never re-resolve the
    // global policy for this task later).
    let reservation: import('./plan-dispatch-journal').PlanDispatchReservation | undefined;
    if (planRef && journal) {
      // Recheck after asynchronous model approval; reserve still arbitrates
      // concurrent creators atomically if another one has just registered.
      checkMissingReservation();
      if (!repository.deliveryTarget) throw new Error('MISSING_DELIVERY_TARGET');
      reservation = { version: 1 as const, planRef: { ...planRef }, threadId, workspaceRoot: selected.rootPath,
        commonDir: repository.commonDir, deliveryRef: repository.deliveryTarget.ref, deliveryRepositoryPath: repository.deliveryTarget.repositoryPath };
      if (!journal.reserve(reservation)) {
        let prior: ReturnType<PlanDispatchJournal['read']>;
        try { prior = journal.read(planRef); }
        catch { throw new ExistingPlanDispatch(journal.reconcile(planRef)); }
        if (!prior) throw new ExistingPlanDispatch({ state: 'unknown', reason: 'Reservation disappeared during dispatch' });
        if (prior.workspaceRoot !== reservation.workspaceRoot || prior.commonDir !== reservation.commonDir || prior.deliveryRef !== reservation.deliveryRef || prior.deliveryRepositoryPath !== reservation.deliveryRepositoryPath)
          throw new Error('Plan dispatch workspace or delivery target conflicts with the existing attempt');
        throw new ExistingPlanDispatch();
      }
    }
    try {
    const taskDirs = ensureTaskDataDir(threadId, this.storageDir);
    let worktree: WorktreeInfo;
    let gitWriteStarted = false;
    try {
      worktree = createTaskWorktree(
        repository,
        threadId,
        this.storageDir,
        taskDirs.artifactDir,
        () => { gitWriteStarted = true; },
      );
    } catch (error) {
      if (planRef && journal && reservation) {
        // Only an explicit pre-launch failure proves that no Git process was
        // started. Never delete a possible worktree or infer process exit.
        if (!gitWriteStarted &&
            noTaskGitResources(repository, threadId, taskDirs.artifactDir, this.storageDir) &&
            !this.taskStore.getTask(threadId) &&
            removeTaskDataDir(taskDirs.artifactDir, true, threadId) &&
            !fs.existsSync(taskDirs.artifactDir) &&
            noTaskGitResources(repository, threadId, taskDirs.artifactDir, this.storageDir)) {
          try { journal.recordNoSideEffects(reservation); } catch { /* Keep uncertain evidence. */ }
        }
      } else {
        removeTaskDataDir(taskDirs.artifactDir, true);
      }
      throw error;
    }
    const tempCandidate: DelegationThread = {
      taskTemplate,
      ...(planRef ? { planRef: { ...planRef } } : {}),
      threadId,
      title: params.title || 'Untitled Delegation Task',
      initiatorAgent,
      targetAgent,
      status: 'queued',
      currentRound: 1,
      createdAt: nowIso,
      updatedAt: nowIso,
      receiverSessionId,
      reviewFlow,
      reviewerModel,
      reviewerModelSource: reviewerModel ? 'sender-configured' : 'none',
      reviewBootstrap: { phase: 'pending', attempts: 0 },
      workspace: { id: selected.id, environmentId: selected.environmentId, rootPath: selected.rootPath,
        canonicalRootKey: selected.canonicalRootKey, nameAtDispatch: selected.name,
        source: params.workspaceSource || 'explicit', executionPath: worktree.path,
        ...(this.v2 ? { dispatchAccepted: false } : {}),
        ...(windowContext ? { origin: { hostInstanceId: windowContext.hostInstanceId, generation: windowContext.generation } } : {}) },
      artifactDir: taskDirs.artifactDir,
      artifactRoot: taskDirs.artifactRoot,
      taskDataDir: taskDirs.artifactDir,
      ...(worktree ? { worktree } : {}),
      initiatorModel: initiatorModel.model,
      initiatorModelSource: initiatorModel.source,
      targetModel,
      modelNotice,
      modelApproval: modelResolution.approval,
      summary: {
        lastPromptSnippet: (params.prompt || '').slice(0, 100),
        lastOutputSnippet: submitOnly ? 'Waiting for the resident Bridge to start the dedicated reviewer.' : 'Starting the dedicated reviewer conversation...',
        totalDurationMs: 0,
      },
      rounds: [round1],
    };

    const initialPhase: ExecutionPhase = 'review';
    const initialPurpose = 'bootstrap' as const;
    tempCandidate.execution = {
      version: 2,
      revision: 1,
      operationId: `${initialPhase}_1_${Date.now()}`,
      phase: initialPhase,
      round: 1,
      purpose: initialPurpose,
      generation: 1,
      attempt: 0,
      autoRetriesUsed: 0,
      budget: {
        limitMs: 120 * 60 * 1000,
        spentActiveMs: 0,
        maxAutoRetries: 2,
      },
      queue: undefined,
    };

    const thread = tempCandidate;

    // Commit initial state to TaskStore
    try {
      this.taskStore.upsertTask(thread);
    } catch (error) {
      // The ledger row is the durable entry point; without it the worktree and
      // task directory are orphans. Keep the Git worktree and refs here: this
      // path has no durable cleanup owner, so it cannot safely perform common
      // dir writes without acquiring and recording the repository tree lease.
      throw error;
    }

    // Dedicated review: the developer must NOT start yet. A fresh reviewer
    // conversation is launched by the extension-host bootstrap service; its
    // `dispatch_task` call (with the one-time token) is what releases the task.
    const token = crypto.randomUUID();
    const tokenWritten = writeReviewerBootstrapToken({
      threadId,
      token,
      agent: initiatorAgent,
      createdAt: nowIso,
    }, this.storageDir, taskDirs.artifactDir);
    if (!tokenWritten) {
      await this.taskStore.transitionExecution(threadId, thread.execution!.revision, (fresh) => {
        fresh.status = 'failed';
        fresh.failureRevision = (fresh.failureRevision || 0) + 1;
        fresh.failure = { stage: 'bootstrap', reason: 'token write failed', at: nowIso, round: fresh.currentRound };
        const placeholder = fresh.rounds.find(r => r.round === fresh.currentRound);
        if (placeholder) { placeholder.status = 'failed'; placeholder.error = 'token write failed'; }
        fresh.reviewBootstrap = { phase: 'failed', attempts: 0, lastError: 'token write failed' };
        fresh.summary.lastOutputSnippet = '[Reviewer bootstrap failed] could not write the dispatch token';
      });
      throw new Error(
        `Could not start the dedicated reviewer for ${threadId}: the bootstrap token could not be written.`,
      );
    }
    await this.taskStore.transitionExecution(threadId, this.taskStore.getTask(threadId)?.execution?.revision ?? thread.execution!.revision, (fresh) => {
      if (fresh.workspace) fresh.workspace.dispatchAccepted = true;
    });
    if (!submitOnly) void ExecutionController.getInstance()?.startExecution(threadId, 'review', { purpose: 'bootstrap' });
    const routing = getModelRouting(thread);
    const reviewerLine =
      `Dedicated reviewer ${initiatorAgent}` +
      `${reviewerModel ? `(${reviewerModel})` : ''} will dispatch this task to ${targetAgent}` +
      `${targetModel ? `(${targetModel})` : ''}.`;
    const stopInstruction = submitOnly
      ? 'End your turn now. The resident Bridge will start the dedicated reviewer and publish the result in the task summary.'
      : 'STOP NOW — a dedicated reviewer conversation is starting and will dispatch this task. ' +
      'End your turn immediately: you are NOT the reviewer and the bridge will not wake you for review. ' +
      'The reviewer reports the result into the task summary; use get_task_summary or the task tree.';
    return {
      threadId,
      receiverSessionId,
      targetAgent,
      status: submitOnly ? 'QUEUED' : 'REVIEWER_STARTING',
      message:
        `nextAction=END_TURN_AND_WAIT_FOR_CALLBACK. ${stopInstruction} ` +
        `Task ${threadId} created. ${reviewerLine} Model routing: ${routing.text}.${modelNotice ? ` ${modelNotice}` : ''}`,
      modelRouting: routing,
      modelNotice,
      modelApproval: modelResolution.approval,
      workspace: thread.workspace,
      nextAction: 'END_TURN_AND_WAIT_FOR_CALLBACK',
      stopInstruction,
    };
    } finally { if (planRef && journal) journal.end(planRef); }
  }

  private generateThreadId(d: Date): string {
    const pad = (n: number) => String(n).padStart(2, '0');
    const ymd = `${d.getFullYear()}${pad(d.getMonth() + 1)}${pad(d.getDate())}`;
    const hms = `${pad(d.getHours())}${pad(d.getMinutes())}${pad(d.getSeconds())}`;
    const rand = crypto.randomBytes(2).toString('hex');
    return `thread_${ymd}_${hms}_${rand}`;
  }
}
