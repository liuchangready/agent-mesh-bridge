import { PlanPanelActions, PlanPanelQuery, PlanControl } from './plan-panel-query';

export interface ChatLine { role: 'user' | 'pm' | 'system'; text: string; intentIds?: string[]; }
/** Validate every webview request again in the host. No webview argument supplies a plan id. */
export class PlanPanelController {
  readonly chat: ChatLine[] = [];
  queued = 0;
  constructor(readonly id: string, private readonly query: PlanPanelQuery, private readonly actions: PlanPanelActions, private readonly openTask: (id: string) => Promise<unknown>, private readonly changed: () => void) {}
  async receive(input: unknown): Promise<void> {
    if (!input || typeof input !== 'object' || Array.isArray(input)) return;
    const m = input as Record<string, unknown>;
    if (m.command === 'refresh') { this.changed(); return; }
    if (m.command === 'openTask') {
      if (typeof m.nodeId !== 'string') return;
      const snapshot = this.query.get(this.id); const node = snapshot?.plan.nodes.find(n => n.id === m.nodeId);
      if (node?.threadId && snapshot?.tasks[node.id]) await this.openTask(node.threadId);
      return;
    }
    if (!this.query.get(this.id)) throw new Error('Plan not found');
    if (m.command === 'control') {
      if (typeof m.action !== 'string' || !['start','pause','resume','cancel','resetPm','wakePm','revoke'].includes(m.action)) return;
      if (m.action === 'revoke') {
        if (typeof m.intentId !== 'string' || !/^[A-Za-z0-9_-]{1,128}$/.test(m.intentId)) return;
        const plan = this.query.get(this.id)?.plan;
        const item = [...(plan?.dispatchIntents || []), ...(plan?.retryIntents || []), ...(plan?.replaceIntents || [])].find(i => i.intentId === m.intentId);
        if (!item || item.state !== 'accepted') throw new Error('Intent is no longer pending');
      } else if (m.intentId !== undefined) return;
      const result = await this.actions.control(this.id, m.action as PlanControl, 'user', m.intentId as string | undefined);
      this.chat.push({ role: 'system', text: `${result.intentId || ''} ${result.state} ${result.message || ''}`.trim() }); this.changed(); return;
    }
    if (m.command === 'skip') {
      if (typeof m.nodeId !== 'string' || typeof m.reason !== 'string' || !m.reason.trim() || m.reason.length > 4096) return;
      if (!this.query.get(this.id)?.plan.nodes.some(n => n.id === m.nodeId)) return;
      const result = await this.actions.submit(this.id, { type: 'skip', nodeId: m.nodeId, reason: m.reason.trim() }, 'user');
      this.chat.push({ role: 'system', text: `${result.intentId || ''} ${result.state} ${result.message || ''}`.trim() }); this.changed(); return;
    }
    if (m.command === 'chat') {
      if (typeof m.text !== 'string' || !m.text.trim() || m.text.length > 16000) return;
      const text = m.text.trim(); const pending: ChatLine = { role: 'user', text }; this.chat.push(pending); this.queued++; this.changed();
      try { const response = await this.actions.chat(this.id, text); if (response.persisted) { const index = this.chat.indexOf(pending); if (index >= 0) this.chat.splice(index, 1); } else this.chat.push({ role: 'pm', text: response.answer, intentIds: response.intentIds }); }
      catch (error) { const index = this.chat.indexOf(pending); if (index >= 0) this.chat.splice(index, 1); this.chat.push({ role: 'system', text: String(error) }); }
      finally { this.queued--; this.changed(); }
    }
  }
}
