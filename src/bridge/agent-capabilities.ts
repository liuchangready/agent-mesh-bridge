import { AgentId } from './types';

const CLI_AGENTS = new Set<string>(['antigravity', 'codex', 'claude_code', 'deepseek_harness']);
const PLAN_PM_AGENTS = new Set<string>(['codex', 'antigravity']);

export function assertCanExecute(agent: AgentId | string, action: string, _role?: string): asserts agent is AgentId {
  if (!CLI_AGENTS.has(agent)) throw new Error(`Agent "${agent}" is no longer supported and cannot ${action}.`);
}

export function isPlanPmAgent(agent: string): boolean {
  return PLAN_PM_AGENTS.has(agent);
}

export function assertPlanPmAgent(agent: string): void {
  if (!isPlanPmAgent(agent)) throw new Error(`PLAN_PM_AGENT_UNSUPPORTED: Agent "${agent}" cannot act as Plan PM. Choose Codex or Antigravity.`);
}
