import { isPlanPmAgent } from '../agent-capabilities';
import { PlanPmService, PlanPmWake } from './pm-service';
import { PlanStore } from './store';
import { PlanRecord } from './types';

/** Resident adapter: events and snapshots are always rebuilt after acquiring the
 * host PM lock. The PM service owns credentials, acknowledgement and backoff. */
export class PlanPmEventPump {
  private readonly active = new Map<string, Promise<void>>();
  private readonly dirty = new Set<string>();
  private disposed = false;
  constructor(private readonly store: PlanStore, private readonly pm: PlanPmService, private readonly readyWakeKey: (plan: PlanRecord) => string | undefined = () => undefined, private readonly view: (plan: PlanRecord) => { slots: number; dispatchable: string[]; waiting: string[] } = () => ({ slots: 0, dispatchable: [], waiting: [] }), private readonly admitLaunch: (plan: PlanRecord) => boolean = () => true) {}

  trigger(id: string): void {
    if (this.disposed) return;
    if (this.active.has(id)) { this.dirty.add(id); return; }
    const task = this.run(id).catch(error => console.error('[PlanPmEventPump]', id, error)).finally(() => { this.active.delete(id); if (this.dirty.delete(id)) this.trigger(id); });
    this.active.set(id, task);
  }
  scan(): void { for (const plan of this.store.list()) if (plan.status === 'running' || plan.pmMessages?.some(m => m.state === 'queued')) this.trigger(plan.planId); }
  dispose(): void { this.disposed = true; }

  async run(id: string): Promise<void> {
    await this.store.withPmLock(id, async () => {
      let plan: PlanRecord | undefined = await this.pm.reconcileQueuedChatsLocked(id); if (plan.status !== 'running') return;
      if (plan.pm.turn) { if (!await this.pm.recover(id)) return; plan = await this.pm.reconcileQueuedChatsLocked(id); if (plan.status !== 'running') return; }
      if (!isPlanPmAgent(plan.pm.agent) || !this.admitLaunch(plan)) return;
      if (plan.pm.retryAt && Date.parse(plan.pm.retryAt) > Date.now()) return;
      const wake = this.buildWake(plan); if (!wake) return;
      const key = this.readyWakeKey(plan); const previousTurn = plan.pm.nextTurn ?? 0;
      try {
      await this.pm.wake(id, wake);
      if (key) {
        const current = this.store.get(id);
        if (current?.pm.lastTurn?.result === 'ok' && current.pm.lastTurn.n > previousTurn && current.pm.readyWakeKey !== key && this.readyWakeKey(current) === key) {
          try { await this.store.update(id, current.revision, p => { p.pm.readyWakeKey = key; }); } catch { /* Retry from fresh state on the next trigger. */ }
        }
      }
      } finally { await this.pm.drain(id); }
    });
  }
  private buildWake(plan: PlanRecord): PlanPmWake | undefined {
    const events = (plan.events || []).filter(e => e.seq > plan.eventCursor).sort((a, b) => a.seq - b.seq);
    if (events.some((event, index) => event.seq !== plan.eventCursor + index + 1) || (events.length > 0 && events.at(-1)!.seq >= plan.nextEventSeq)) return undefined;
    const key = this.readyWakeKey(plan);
    const actionable = events.some(e => ['node_failed', 'node_detached', 'intent_failed', 'plan_amended'].includes(e.type)) || (!!key && (events.length > 0 || key !== plan.pm.readyWakeKey));
    if (!actionable) return undefined;
    const snapshot = JSON.stringify(buildPmSnapshot(plan, this.view(plan)));
    const batch: typeof events = [];
    for (const event of events) { const item = { ...event, message: event.message?.slice(0, 512) }; if (Buffer.byteLength(JSON.stringify([...batch, item]), 'utf8') > 8 * 1024) break; batch.push(item); }
    if (events.length && !batch.length) throw new Error('Plan event cannot fit in PM input');
    return { kind: 'event', eventThrough: batch.at(-1)?.seq ?? plan.eventCursor,
      prompt: `计划事件和当前快照。处理后使用当前 turnToken 确认事件。\n事件：\n${JSON.stringify(batch)}\n计划：\n${snapshot}` };
  }
}

export function buildPmSnapshot(plan: PlanRecord, view: { slots: number; dispatchable: string[]; waiting: string[] }): any {
    const terminal = new Set(['completed', 'skipped']);
    const completedSeq = new Map<string, number>(); for (const event of plan.events || []) if (event.type === 'node_completed' && event.nodeId) completedSeq.set(event.nodeId, event.seq);
    const terminalNodes = plan.nodes.filter(n => terminal.has(n.state)).sort((a, b) => (completedSeq.get(a.id) || 0) - (completedSeq.get(b.id) || 0));
    const selected = plan.nodes.length > 60 ? [...plan.nodes.filter(n => !terminal.has(n.state)), ...terminalNodes.slice(-20)] : plan.nodes;
    const counts: Record<string, number> = {}; for (const node of plan.nodes) counts[node.state] = (counts[node.state] || 0) + 1;
    const base = { planId: plan.planId, title: plan.title.slice(0, 256), status: plan.status, revision: plan.revision, counts, slots: view.slots, dispatchable: view.dispatchable, waiting: view.waiting, nodes: selected.map(n => ({ id: n.id, state: n.state, dependsOn: n.dependsOn, agent: n.agent, reviewer: n.reviewer, threadId: n.threadId, retriesUsed: n.retriesUsed, retryLimit: plan.policy.maxRetriesPerNode, exclusiveGroup: n.exclusiveGroup })) };
    let snapshot = JSON.stringify(base);
    if (Buffer.byteLength(snapshot, 'utf8') > 24 * 1024) snapshot = JSON.stringify({ ...base, nodes: selected.map(n => ({ id: n.id, state: n.state, threadId: n.threadId })) });
    if (Buffer.byteLength(snapshot, 'utf8') > 24 * 1024) {
      const indexes = (ids: string[]) => ids.map(id => selected.findIndex(node => node.id === id)).filter(index => index >= 0);
      snapshot = JSON.stringify({ planId: plan.planId, status: plan.status, counts, slots: view.slots,
        nodeFormat: '[id,state]; dispatchableIndexes and waitingIndexes refer to nodes',
        nodes: selected.map(n => [n.id, n.state]), dispatchableIndexes: indexes(view.dispatchable), waitingIndexes: indexes(view.waiting) });
    }
    if (Buffer.byteLength(snapshot, 'utf8') > 24 * 1024) throw new Error('Plan snapshot exceeds 24 KB');
    return JSON.parse(snapshot);
}
