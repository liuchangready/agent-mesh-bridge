import * as fs from 'fs';
import * as path from 'path';
import { randomUUID, randomBytes, timingSafeEqual } from 'crypto';
import { assertPlanPmAgent, isPlanPmAgent } from '../agent-capabilities';
import { AuxiliaryRunOptions, AuxiliaryRunResult } from '../autonomous-runner';
import { isValidSessionId } from '../types';
import { accumulateTokenUsage } from '../token-usage-collector';
import { PlanRecord, PlanPmTurn } from './types';
import { PlanRevisionConflict, PlanStore } from './store';
import { windowsJobProcessScope } from '../process-scope';
import { inspectWindowsProcessScopeEvidence, waitWindowsProcessScopeBound } from '../windows-job';
import { openPosixGate, posixPmExited, reservePosixPmScope, waitPosixPmBound } from './posix-pm-scope';
import { getProcessBirthId, probeProcessIdentityAsync } from '../platform';
import { sealUncreatedPmScope } from './pm-launch-fence';

export interface PlanPmDependencies {
  store: PlanStore;
  /** Absolute, private directory dedicated to this plan, supplied by the host. */
  planDirectory(planId: string): string;
  executeAuxiliary(options: AuxiliaryRunOptions): Promise<AuxiliaryRunResult>;
  /** Must prove the entire original process tree has exited; unknown returns false. */
  confirmExit?(turn: Readonly<PlanPmTurn>): Promise<boolean>;
  now?(): number;
  timeoutMs?: number;
  failureThreshold?: number;
}
export interface PlanPmWake { kind: 'event' | 'chat'; prompt: string; eventThrough: number; chatMessageId?: string }
interface QueuedWake { wake: PlanPmWake; waiters: Array<{ resolve: () => void; reject: (error: unknown) => void }> }

/** Host-owned service. Scheduling, intent validation, and MCP routing are separate layers. */
export class PlanPmService {
  private readonly active = new Map<string, Promise<void>>();
  private readonly resetting = new Set<string>();
  private readonly queues = new Map<string, { chats: QueuedWake[]; event?: QueuedWake }>();
  constructor(private readonly deps: PlanPmDependencies) {}
  private now(): number { return this.deps.now?.() ?? Date.now(); }
  private async exited(id: string, turn: PlanPmTurn): Promise<boolean> {
    if (this.deps.confirmExit) return this.deps.confirmExit(turn);
    const scope = turn.scope;
    if (!scope || scope.purpose !== 'plan_pm' || scope.threadId !== id || scope.runId !== turn.id || scope.operationId !== turn.id || scope.generation !== turn.n) return false;
    if (scope.backend === 'posix-process-group') {
      if (turn.pid === undefined ? turn.processGroupId !== undefined : turn.processGroupId !== turn.pid) return false;
      return posixPmExited(scope, turn.pid, turn.birthId);
    }
    const evidence = inspectWindowsProcessScopeEvidence(scope, { threadId: id, runId: turn.id, operationId: turn.id, generation: turn.n, launchId: scope.launchId! });
    if (evidence.state !== 'exited') return false;
    if (turn.pid !== undefined && (evidence.launcher?.pid !== turn.pid || evidence.launcher.birthId !== turn.birthId)) return false;
    return evidence.result === 'not_started' || (!!turn.pid && !!turn.birthId && !!evidence.launcher);
  }
  private async change(id: string, fn: (p: PlanRecord) => void): Promise<PlanRecord> {
    for (;;) {
      const p = this.deps.store.get(id); if (!p) throw new Error('Plan not found');
      try { return await this.deps.store.update(id, p.revision, fn); }
      catch (e) { if (!(e instanceof PlanRevisionConflict)) throw e; }
    }
  }
  private matches(turn: PlanPmTurn | undefined, token: string): boolean {
    if (!turn?.tokenValid || this.now() >= Date.parse(turn.expiresAt)) return false;
    const a = Buffer.from(turn.token); const b = Buffer.from(token);
    return a.length === b.length && timingSafeEqual(a, b);
  }
  /** For the future MCP layer: validation and mutation must share the plan lock. */
  async withCurrentTurn(id: string, token: string, action: (p: PlanRecord, turn: PlanPmTurn) => void): Promise<void> {
    await this.change(id, p => {
      if (!this.matches(p.pm.turn, token)) throw new Error('Invalid or expired PM turn token');
      assertPlanPmAgent(p.pm.agent);
      action(p, p.pm.turn!);
    });
  }
  async ack(id: string, token: string, summary: string): Promise<void> {
    await this.withCurrentTurn(id, token, (_p, turn) => { if (turn.kind !== 'event') throw new Error('Only event turns acknowledge events'); turn.ack = summary; turn.tokenValid = false; });
  }
  /** Invalidate old credentials immediately; only settle after independently confirmed exit. */
  async recover(id: string): Promise<boolean> {
    const p = await this.change(id, plan => { if (plan.pm.turn) plan.pm.turn.tokenValid = false; });
    const turn = p.pm.turn; if (!turn) return true;
    if (turn.launchPhase === 'preparing' && !turn.scope && !turn.pid && !this.deps.confirmExit) { await this.settle(id, turn.id, undefined, 'Host restarted before PM launch reservation'); return true; }
    if (!this.deps.confirmExit && turn.launchPhase === 'reserved' && !turn.pid && turn.scope &&
        turn.scope.threadId === id && turn.scope.runId === turn.id && turn.scope.operationId === turn.id && turn.scope.generation === turn.n) {
      sealUncreatedPmScope(turn.scope);
    }
    if (!await this.exited(id, turn)) return false;
    await this.settle(id, turn.id, undefined, 'Host restarted during PM turn');
    return true;
  }
  /** Atomically bind a newly created, durable PM intent to its authenticated turn.
   * WP15 supplies the validation and actual intent insertion in this callback. */
  async withCurrentTurnIntent(id: string, token: string, insert: (plan: PlanRecord) => string): Promise<void> {
    await this.withCurrentTurn(id, token, (plan, turn) => {
      const all = () => [...(plan.dispatchIntents || []), ...(plan.retryIntents || []), ...(plan.replaceIntents || []), ...(plan.localActions || [])];
      const before = new Set(all().map(i => i.intentId));
      const intentId = insert(plan);
      const receipts = all().filter(i => i.intentId === intentId);
      if (typeof intentId !== 'string' || !/^[A-Za-z0-9_-]{1,128}$/.test(intentId) || before.has(intentId) || receipts.length !== 1 || receipts[0].by !== 'pm') throw new Error('New durable PM intent receipt required');
      (turn.intentIds ??= []).push(intentId);
    });
  }
  /** Reject reset until the shared queue is empty and no unproved turn remains. */
  async resetSession(id: string): Promise<void> {
    if (this.resetting.has(id) || this.active.has(id) || this.queues.has(id)) throw new Error('PM queue is active');
    this.resetting.add(id);
    try { await this.deps.store.withPmLock(id, async () => {
      if (this.active.has(id) || this.queues.has(id)) throw new Error('PM queue is active');
      const current = await this.deps.store.sync(id);
      if (current.pm.turn) throw new Error('PM turn exit is not confirmed');
      await this.change(id, plan => { if (plan.pm.turn) throw new Error('PM turn exit is not confirmed'); delete plan.pm.sessionId; plan.pm.sessionCaptured = false; });
    }); } finally { this.resetting.delete(id); }
  }
  /** Persist the user's input and enqueue it on the same single-flight queue. */
  async chat(id: string, text: string): Promise<{ answer: string; intentIds?: string[] }> {
    if (typeof text !== 'string' || !text.trim() || Buffer.byteLength(text, 'utf8') > 64000) throw new Error('Invalid PM chat message');
    if (this.resetting.has(id)) throw new Error('PM session reset is active');
    const messageId = randomUUID();
    const birthId = getProcessBirthId(process.pid); if (!birthId) throw new Error('PM chat host identity unavailable');
    await this.change(id, plan => {
      if (plan.status !== 'running') throw new Error('Plan is not running');
      assertPlanPmAgent(plan.pm.agent);
      (plan.pmMessages ??= []).push({ id: messageId, text: text.trim(), at: new Date(this.now()).toISOString(), state: 'queued', owner: { pid: process.pid, birthId } });
    });
    const enqueue = async () => {
      if (this.resetting.has(id)) throw new Error('PM session reset is active');
      const plan = this.deps.store.get(id); if (!plan) throw new Error('Plan not found');
      await this.wake(id, { kind: 'chat', prompt: '', eventThrough: plan.eventCursor, chatMessageId: messageId });
    };
    try {
      if (this.active.has(id)) await enqueue();
      else await this.deps.store.withPmLock(id, async () => { try { await enqueue(); } finally { await this.drain(id); } });
      const message = this.deps.store.get(id)?.pmMessages?.find(m => m.id === messageId);
      if (message?.state !== 'completed' || !message.answer) throw new Error('PM chat did not produce an accepted answer');
      return { answer: message.answer, intentIds: message.intentIds };
    } catch (error) {
      await this.change(id, plan => { const message = plan.pmMessages?.find(m => m.id === messageId); if (message && message.state === 'queued') { message.state = 'failed'; message.error = String(error); } });
      throw error;
    }
  }
  /** Caller holds the plan's PM host lock. Never replay an orphaned input: a
   * proven unstarted message is left visible for an explicit user retry. */
  async reconcileQueuedChatsLocked(id: string): Promise<PlanRecord> {
    const snapshot = await this.deps.store.sync(id);
    if (snapshot.pm.turn) return snapshot;
    const candidates = (snapshot.pmMessages || []).filter(m => m.state === 'queued' && !m.turnId && m.turnNumber === undefined && m.answer === undefined && m.intentIds === undefined && m.error === undefined && Number.isSafeInteger(m.owner?.pid) && m.owner!.pid > 0 && typeof m.owner?.birthId === 'string' && !!m.owner.birthId);
    const exited = new Map<string, { pid: number; birthId: string }>();
    for (const message of candidates) {
      const owner = message.owner!;
      if (await probeProcessIdentityAsync(owner.pid, owner.birthId) === 'exited') exited.set(message.id, owner);
    }
    if (!exited.size) return snapshot;
    for (;;) {
      const current = this.deps.store.get(id); if (!current) throw new Error('Plan not found');
      if (current.pm.turn) return current;
      const matches = (m: import('./types').PlanPmMessage) => { const owner = exited.get(m.id); return !!owner && m.state === 'queued' && m.owner?.pid === owner.pid && m.owner.birthId === owner.birthId && !m.turnId && m.turnNumber === undefined && m.answer === undefined && m.intentIds === undefined && m.error === undefined; };
      if (!(current.pmMessages || []).some(matches)) return current;
      try { return await this.deps.store.update(id, current.revision, p => {
        if (p.pm.turn) throw new Error('PM turn appeared while reconciling chat');
        for (const message of p.pmMessages || []) if (matches(message)) { message.state = 'interrupted'; message.error = 'The accepting host exited before a PM turn was recorded. The message was not run; you may send it again.'; }
      }); } catch (e) { if (!(e instanceof PlanRevisionConflict)) throw e; }
    }
  }
  /** Host timer calls this on startup and at the returned retry deadlines.
   * Rebuilds the event snapshot from durable state rather than retaining stale prompts. */
  async runDueRetries(buildWake: (plan: PlanRecord) => Promise<PlanPmWake>): Promise<void> {
    for (const plan of this.deps.store.list()) {
      if (plan.status !== 'running') continue;
      if (this.active.has(plan.planId)) continue;
      if (plan.pm.turn && !await this.recover(plan.planId)) continue;
      const current = this.deps.store.get(plan.planId);
      if (!current || current.status !== 'running' || !isPlanPmAgent(current.pm.agent) ||
          !current.pm.retryAt || Date.parse(current.pm.retryAt) > this.now()) continue;
      await this.wake(current.planId, await buildWake(current));
    }
  }
  nextRetryAt(): number | undefined {
    const deadlines = this.deps.store.list().filter(p => p.status === 'running' && isPlanPmAgent(p.pm.agent) && !p.pm.turn && p.pm.retryAt)
      .map(p => Date.parse(p.pm.retryAt!)).filter(Number.isFinite);
    return deadlines.length ? Math.min(...deadlines) : undefined;
  }
  /** Host lock owners retain their lock until all already queued work settles. */
  async drain(id: string): Promise<void> { await this.active.get(id); }
  async wake(id: string, wake: PlanPmWake): Promise<void> {
    if (this.resetting.has(id)) throw new Error('PM session reset is active');
    const current = this.deps.store.get(id);
    if (current) assertPlanPmAgent(current.pm.agent);
    if (!this.active.has(id) && current?.pm.retryAt && Date.parse(current.pm.retryAt) > this.now()) {
      if (wake.kind === 'chat') throw new Error('PM retry backoff active');
      return;
    }
    let queue = this.queues.get(id);
    if (!queue) { queue = { chats: [] }; this.queues.set(id, queue); }
    const promise = new Promise<void>((resolve, reject) => {
      if (wake.kind === 'chat') queue!.chats.push({ wake, waiters: [{ resolve, reject }] });
      else if (queue!.event) {
        if (wake.eventThrough >= queue!.event.wake.eventThrough) queue!.event.wake = wake;
        queue!.event.waiters.push({ resolve, reject });
      } else queue!.event = { wake, waiters: [{ resolve, reject }] };
    });
    if (!this.active.has(id)) {
      const work = this.run(id);
      this.active.set(id, work);
    }
    return promise;
  }
  private async run(id: string): Promise<void> {
    const queue = this.queues.get(id)!;
    for (;;) {
      const item = queue.chats.shift() || queue.event;
      if (!item) { this.active.delete(id); this.queues.delete(id); return; }
      if (item === queue.event) delete queue.event;
      try {
        const previousTurn = this.deps.store.get(id)?.pm.nextTurn ?? 0;
        await this.runOne(id, item.wake);
        const current = this.deps.store.get(id);
        if (current?.pm.turn) throw new Error('PM turn exit is not confirmed');
        if (item.wake.kind === 'chat' && (current?.pm.lastTurn?.kind !== 'chat' || current.pm.lastTurn.n <= previousTurn || current.pm.lastTurn.result !== 'ok')) throw new Error('PM chat turn failed');
        if (current?.status !== 'running' || (current.pm.retryAt && Date.parse(current.pm.retryAt) > this.now())) {
          const error = new Error('PM is unavailable or in retry backoff');
          this.active.delete(id); this.queues.delete(id);
          for (const waiter of item.waiters) waiter.resolve();
          for (const pending of [...queue.chats, ...(queue.event ? [queue.event] : [])]) for (const waiter of pending.waiters) waiter.reject(error);
          return;
        }
        if (!queue.chats.length && !queue.event) { this.active.delete(id); this.queues.delete(id); for (const waiter of item.waiters) waiter.resolve(); return; }
        for (const waiter of item.waiters) waiter.resolve();
      } catch (error) {
        this.active.delete(id); this.queues.delete(id);
        for (const waiter of item.waiters) waiter.reject(error);
        for (const pending of [...queue.chats, ...(queue.event ? [queue.event] : [])]) for (const waiter of pending.waiters) waiter.reject(error);
        queue.chats.length = 0; delete queue.event; return;
      }
    }
  }
  private async runOne(id: string, wake: PlanPmWake): Promise<void> {
    const now = this.now(); const timeout = this.deps.timeoutMs ?? 20 * 60_000;
    const token = randomBytes(32).toString('hex'); const executionId = randomUUID();
    let turn!: PlanPmTurn;
    const plan = await this.change(id, p => {
      if (p.status !== 'running') throw new Error('Plan is not running');
      assertPlanPmAgent(p.pm.agent);
      if (p.pm.turn) throw new Error('Previous PM turn has not been settled');
      if (p.pm.retryAt && Date.parse(p.pm.retryAt) > now) throw new Error('PM retry backoff active');
      const eventThrough = wake.kind === 'chat' ? Math.max(wake.eventThrough, p.eventCursor) : wake.eventThrough;
      if (!Number.isSafeInteger(eventThrough) || eventThrough < p.eventCursor || eventThrough >= p.nextEventSeq) throw new Error('Invalid event boundary');
      turn = { id: executionId, n: (p.pm.nextTurn ?? 0) + 1, kind: wake.kind, token, tokenValid: true, startedAt: new Date(now).toISOString(), expiresAt: new Date(now + timeout).toISOString(), eventThrough, launchPhase: 'preparing', ...(wake.chatMessageId ? { chatMessageId: wake.chatMessageId } : {}) };
      if (wake.chatMessageId) { const message = p.pmMessages?.find(m => m.id === wake.chatMessageId); if (!message || message.state !== 'queued' || wake.kind !== 'chat') throw new Error('Invalid queued PM message'); message.state = 'running'; message.turnId = executionId; message.turnNumber = turn.n; }
      p.pm.turn = turn; p.pm.nextTurn = turn.n;
      if (!p.pm.sessionId) p.pm.sessionId = randomUUID();
    });
    let prompt = wake.prompt;
    if (wake.chatMessageId) {
      const message = plan.pmMessages?.find(m => m.id === wake.chatMessageId);
      const snapshot = JSON.stringify({ planId: id, revision: plan.revision, status: plan.status, nodes: plan.nodes.map(n => ({ id: n.id, state: n.state, dependsOn: n.dependsOn, threadId: n.threadId })) });
      if (!message || Buffer.byteLength(snapshot, 'utf8') > 24 * 1024) { await this.settle(id, executionId, undefined, 'PM chat snapshot unavailable or too large'); return; }
      prompt = 'Respond to the user using this plan snapshot.\nPlan: ' + snapshot + '\nUser message: ' + message.text;
    }
    let dir: string;
    try {
      dir = this.deps.planDirectory(id); if (!path.isAbsolute(dir)) throw new Error('Plan directory must be absolute');
      fs.mkdirSync(path.join(dir, 'pm'), { recursive: true });
      if (!this.deps.confirmExit) {
        const scope = process.platform === 'win32'
          ? windowsJobProcessScope.reserve(path.join(dir, 'pm'), { threadId: id, runId: executionId, operationId: executionId, generation: turn.n, launchId: randomUUID() })
          : reservePosixPmScope(path.join(dir, 'pm'), id, executionId, turn.n);
        scope.purpose = 'plan_pm';
        if (scope.backend === 'windows-job') {
          scope.ownerPid = process.pid; scope.ownerBirthId = getProcessBirthId(process.pid);
          scope.launchFence = 'pm-create-v1';
          if (!scope.ownerBirthId) throw new Error('Cannot identify the Windows PM launch owner');
        }
        await this.change(id, p => { if (p.pm.turn?.id !== executionId || !p.pm.turn.tokenValid) throw new Error('Stale PM scope'); p.pm.turn.scope = scope; p.pm.turn.launchPhase = 'reserved'; });
        turn.scope = scope;
      }
    } catch (e) {
      await this.settle(id, executionId, undefined, String(e)); return;
    }
    let capture = Promise.resolve(); let captureError: unknown; let result: AuxiliaryRunResult | undefined; let error: string | undefined;
    try {
      result = await this.deps.executeAuxiliary({ ownerKind: 'plan_pm', ownerId: id, executionId, agent: plan.pm.agent,
        prompt: `${prompt}\n\nplanId: ${id}\nturnToken: ${token}`, cwd: dir, logPath: path.join(dir, 'pm', `turn_${turn.n}.log`),
        receiverSessionId: plan.pm.sessionId!, isRework: plan.pm.sessionCaptured, model: plan.pm.model, timeoutMs: timeout,
        extraEnv: { MESH_PLAN_PM: '1', MESH_PLAN_ID: id }, redactStrings: [token],
        processScope: turn.scope,
        onChildPid: async (pid, child, birthId) => {
          if (pid === undefined) return; if (!birthId) throw new Error('PM child birth identity unavailable');
          if (turn.scope?.backend === 'windows-job' && !await waitWindowsProcessScopeBound(turn.scope, pid, birthId)) throw new Error('PM launcher scope identity mismatch');
          if (turn.scope?.backend === 'posix-process-group' && !await waitPosixPmBound(turn.scope, pid, birthId)) throw new Error('PM launcher process group identity mismatch');
          await this.change(id, p => {
            if (p.pm.turn?.id !== executionId || !p.pm.turn.tokenValid || (turn.scope && p.pm.turn.scope?.scopeId !== turn.scope.scopeId)) throw new Error('Stale PM child');
            p.pm.turn.pid = pid; p.pm.turn.birthId = birthId;
            if (turn.scope?.backend === 'posix-process-group') p.pm.turn.processGroupId = pid;
          });
          if (turn.scope) await this.change(id, p => {
            if (p.pm.turn?.id !== executionId || !p.pm.turn.tokenValid || p.pm.turn.scope?.scopeId !== turn.scope!.scopeId || p.pm.turn.pid !== pid || p.pm.turn.birthId !== birthId) throw new Error('Stale PM start gate');
            if (turn.scope!.backend === 'windows-job') windowsJobProcessScope.allowStart(child!);
            else openPosixGate(turn.scope!);
          });
        },
        onNativeSessionId: session => { capture = capture.then(async () => { if (!isValidSessionId(session)) throw new Error('Invalid PM session'); await this.change(id, p => { if (p.pm.turn?.id !== executionId) throw new Error('Stale PM session'); if (p.pm.sessionCaptured && p.pm.sessionId !== session) throw new Error('PM session changed'); p.pm.sessionId = session; p.pm.sessionCaptured = true; }); }).catch(e => { captureError = e; }); },
      });
      await capture; if (captureError) throw captureError;
    } catch (e) { error = String(e); try { await capture; } catch (captureError) { error += `; ${String(captureError)}`; } }
    const current = await this.change(id, p => { if (p.pm.turn?.id === executionId) p.pm.turn.tokenValid = false; });
    const active = current.pm.turn;
    if (!active || active.id !== executionId) return;
    if (!await this.exited(id, active)) return;
    await this.settle(id, executionId, result, error);
  }
  private async settle(id: string, executionId: string, result?: AuxiliaryRunResult, error?: string): Promise<void> {
    await this.change(id, p => {
      const t = p.pm.turn; if (!t || t.id !== executionId) return;
      if (p.status === 'cancelled') {
        const message = t.chatMessageId && p.pmMessages?.find(m => m.id === t.chatMessageId && m.turnId === t.id); if (message) { message.state = 'failed'; message.error = 'Plan cancelled'; }
        p.pm.tokenUsage = accumulateTokenUsage(p.pm.tokenUsage, result?.result.tokenUsage);
        delete p.pm.retryAt; delete p.pm.turn; return;
      }
      const success = !error && result?.result.assessment?.success === true && p.pm.sessionCaptured;
      const answer = t.chatMessageId && typeof result?.result.extractedOutput === 'string' ? result.result.extractedOutput.split(t.token).join('[redacted]').trim() : undefined;
      const validAnswer = !t.chatMessageId || (result?.result.exitCode === 0 && result.result.assessment?.stream?.hasActualOutput === true && !!answer && Buffer.byteLength(answer, 'utf8') <= 256 * 1024);
      const ok = success && validAnswer && (t.kind === 'chat' || t.ack !== undefined);
      const message = t.chatMessageId ? p.pmMessages?.find(m => m.id === t.chatMessageId && m.turnId === t.id) : undefined;
      if (message) { message.state = ok ? 'completed' : 'failed'; if (ok) { message.answer = answer; message.intentIds = [...new Set([...(t.intentIds || []), ...this.deps.store.pmTurnReceiptIdsLocked(p, t)])].sort(); } else message.error = error || 'PM turn did not return an accepted answer'; }
      const outcome = ok ? 'ok' : success && validAnswer ? 'no_action' : 'failed';
      if (ok && t.kind === 'event') p.eventCursor = Math.max(p.eventCursor, t.eventThrough);
      p.pm.tokenUsage = accumulateTokenUsage(p.pm.tokenUsage, result?.result.tokenUsage);
      p.pm.consecutiveFailures = ok ? 0 : p.pm.consecutiveFailures + 1;
      p.pm.lastTurn = { n: t.n, kind: t.kind, result: outcome, at: new Date(this.now()).toISOString(), error };
      if (ok) delete p.pm.retryAt;
      else if (p.pm.consecutiveFailures >= (this.deps.failureThreshold ?? 3)) { if (p.status !== 'paused' && p.attentionOrigin !== 'user') { p.status = 'needs_attention'; p.attentionOrigin = 'pm'; p.statusReason = 'PM consecutive failure threshold reached'; } delete p.pm.retryAt; }
      else p.pm.retryAt = new Date(this.now() + [30_000, 120_000, 600_000][Math.min(p.pm.consecutiveFailures - 1, 2)]).toISOString();
      delete p.pm.turn;
    });
  }
}
