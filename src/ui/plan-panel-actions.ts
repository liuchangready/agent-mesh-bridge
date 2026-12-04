import { randomUUID } from 'crypto';
import { PlanPmService, PlanScheduler } from '../bridge/planning';
import { PlanPanelActions } from './plan-panel-query';

/** Uses only the host-owned, admission-gated application services. */
export function createPlanPanelActions(getScheduler: () => PlanScheduler | undefined, wakePm?: (id: string) => Promise<void>, getPm?: () => PlanPmService | undefined, admitPm: () => boolean = () => false): PlanPanelActions {
  const scheduler = (): PlanScheduler => {
    const service = getScheduler();
    if (!service) throw new Error('Plan controls are unavailable: runtime admission is blocked');
    return service;
  };
  return {
    async submit(id, input, actor) {
      if (actor !== 'user' || input.type !== 'skip') throw new Error('Unsupported plan action');
      const result = await scheduler().localAction(id, randomUUID(), actor, input);
      return { intentId: result.intentId, state: result.state };
    },
    async control(id, action, actor, targetIntentId) {
      if (actor !== 'user') throw new Error('Unsupported actor');
      if (action === 'revoke') {
        if (!targetIntentId) throw new Error('Missing intent id');
        const result = await scheduler().localAction(id, randomUUID(), actor, { type: 'revoke', targetIntentId });
        return { intentId: result.intentId, state: result.state };
      }
      if (action === 'wakePm') {
        scheduler(); if (!admitPm()) throw new Error('Native PM launch is not admitted');
        if (!wakePm) throw new Error('PM wake service unavailable');
        await wakePm(id); return { state: 'completed' };
      }
      if (action === 'resetPm') { scheduler(); const pm = getPm?.(); if (!pm) throw new Error('PM service unavailable'); await pm.resetSession(id); return { state: 'completed' }; }
      const result = await scheduler().control(id, action, randomUUID());
      return { intentId: result.intentId, state: result.state };
    },
    async chat(id, text) { scheduler(); if (!admitPm()) throw new Error('Native PM launch is not admitted'); const pm = getPm?.(); if (!pm) throw new Error('PM service unavailable'); return { ...await pm.chat(id, text), persisted: true }; },
  };
}
