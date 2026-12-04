import { PlanStore } from './store';
import { PlanPmService } from './pm-service';
import { PlanScheduler } from './scheduler';

/** Serialize manual wakes with the resident event pump and retain its exit proof. */
export async function wakePlanPm(store: PlanStore, pm: PlanPmService, scheduler: PlanScheduler, id: string): Promise<void> {
  await store.withPmLock(id, async () => {
    const plan = await store.sync(id);
    if (plan.status !== 'running' || plan.pm.turn) throw new Error('PM is not available for manual wake');
    if (plan.pm.retryAt && Date.parse(plan.pm.retryAt) > Date.now()) throw new Error('PM retry backoff active');
    const view = scheduler.schedulingView(plan);
    const snapshot = { planId: plan.planId, status: plan.status, revision: plan.revision, slots: view.slots, dispatchable: view.dispatchable, nodes: plan.nodes.map(n => ({ id: n.id, state: n.state, dependsOn: n.dependsOn, threadId: n.threadId })) };
    const encoded = JSON.stringify(snapshot);
    if (Buffer.byteLength(encoded, 'utf8') > 24 * 1024) throw new Error('Plan snapshot exceeds PM wake limit');
    const previousTurn = plan.pm.nextTurn ?? 0;
    try {
    await pm.wake(id, { kind: 'event', eventThrough: plan.eventCursor, prompt: 'User requested a plan review. Review the current snapshot and acknowledge the turn.\n' + encoded });
    const settled = store.get(id);
    if (!settled || settled.pm.turn || !settled.pm.lastTurn || settled.pm.lastTurn.n <= previousTurn || settled.pm.lastTurn.result !== 'ok') throw new Error('PM wake did not complete successfully');
    } finally { await pm.drain(id); }
  });
}
