import { timingSafeEqual, randomUUID } from 'crypto';
import { PlanRecord, PlanNode, PlanAgent } from './types';
import { assertPlanPmAgent } from '../agent-capabilities';
import { PlanRevisionConflict, PlanStore } from './store';
import { checkPlanDispatchAdmission, planSchedulingView, PlanAdmissionFacts } from './admission';
import { buildPmSnapshot } from './pm-event-pump';
import { PlanNodeRouteValidator } from './node-route';

const fields: Record<string, { required: string[]; optional?: string[] }> = {
  plan_get_status: { required: [] }, plan_dispatch: { required: ['nodeIds'], optional: ['briefAddendum'] },
  plan_retry: { required: ['nodeId'], optional: ['note'] }, plan_retarget: { required: ['nodeId', 'targetAgent', 'reason'] },
  plan_replace: { required: ['nodeId', 'briefAddendum', 'reason'] }, plan_skip: { required: ['nodeId', 'reason'] },
  plan_amend: { required: ['ops'] }, plan_escalate: { required: ['message'] }, plan_ack: { required: ['summary'] },
};
export interface AmendNodeInput { id: string; title: string; prompt: string; dependsOn: string[]; agent: PlanAgent; reviewer: PlanAgent; templateId?: string; acceptance?: string[]; exclusiveGroup?: string }
export type AmendOperation = { type: 'add_dependency' | 'remove_dependency'; nodeId: string; dependencyId: string } | { type: 'add_node'; node: AmendNodeInput } | { type: 'split_node'; nodeId: string; nodes: AmendNodeInput[] };
export type PmControlIntent =
  | { type: 'retry'; nodeId: string; note?: string }
  | { type: 'retarget'; nodeId: string; targetAgent: PlanAgent; reason: string }
  | { type: 'replace'; nodeId: string; briefAddendum: string; reason: string }
  | { type: 'skip'; nodeId: string; reason: string }
  | { type: 'escalate'; message: string };
/** Implementations must revalidate the current credential inside their plan
 * short-write transaction and publish an intent, without task side effects. */
export interface PmControlIntentSubmitter { submit(planId: string, turnToken: string, intent: PmControlIntent): Promise<unknown> }
export function pmControlIntent(name: string, args: Record<string, any>): PmControlIntent {
  switch (name) {
    case 'plan_retry': return { type: 'retry', nodeId: args.nodeId, ...(args.note === undefined ? {} : { note: args.note }) };
    case 'plan_retarget': return { type: 'retarget', nodeId: args.nodeId, targetAgent: args.targetAgent, reason: args.reason };
    case 'plan_replace': return { type: 'replace', nodeId: args.nodeId, briefAddendum: args.briefAddendum, reason: args.reason };
    case 'plan_skip': return { type: 'skip', nodeId: args.nodeId, reason: args.reason };
    case 'plan_escalate': return { type: 'escalate', message: args.message };
    default: throw new Error('Unsupported PM control intent');
  }
}
const amendmentNodeSchema = { type: 'object', additionalProperties: false, required: ['id', 'title', 'prompt', 'dependsOn', 'agent', 'reviewer'], properties: {
  id: { type: 'string', pattern: '^[a-z0-9][a-z0-9-]{0,63}$' }, title: { type: 'string', minLength: 1 }, prompt: { type: 'string', minLength: 1 },
  dependsOn: { type: 'array', uniqueItems: true, items: { type: 'string', minLength: 1 } }, agent: { type: 'string', enum: ['codex', 'claude_code', 'antigravity', 'deepseek_harness'] }, reviewer: { type: 'string', enum: ['codex', 'claude_code', 'antigravity', 'deepseek_harness'] },
  templateId: { type: 'string', minLength: 1 }, exclusiveGroup: { type: 'string', minLength: 1 }, acceptance: { type: 'array', items: { type: 'string', minLength: 1 } },
} };
const amendmentOperationSchema = { oneOf: [
  { type: 'object', additionalProperties: false, required: ['type', 'nodeId', 'dependencyId'], properties: { type: { enum: ['add_dependency', 'remove_dependency'] }, nodeId: { type: 'string', minLength: 1 }, dependencyId: { type: 'string', minLength: 1 } } },
  { type: 'object', additionalProperties: false, required: ['type', 'node'], properties: { type: { const: 'add_node' }, node: amendmentNodeSchema } },
  { type: 'object', additionalProperties: false, required: ['type', 'nodeId', 'nodes'], properties: { type: { const: 'split_node' }, nodeId: { type: 'string', minLength: 1 }, nodes: { type: 'array', minItems: 2, maxItems: 200, items: amendmentNodeSchema } } },
] };
function decodeAmendNode(input: unknown): asserts input is AmendNodeInput {
  if (!input || typeof input !== 'object' || Array.isArray(input)) throw new Error('Invalid amendment node');
  const node = input as Record<string, unknown>;
  if (Object.keys(node).some(k => !['id', 'title', 'prompt', 'dependsOn', 'agent', 'reviewer', 'templateId', 'acceptance', 'exclusiveGroup'].includes(k))) throw new Error('Unknown amendment node field');
  if (typeof node.id !== 'string' || !/^[a-z0-9][a-z0-9-]{0,63}$/.test(node.id) || typeof node.title !== 'string' || !node.title.trim() || typeof node.prompt !== 'string' || !node.prompt.trim() || Buffer.byteLength(node.prompt, 'utf8') > 32768) throw new Error('Invalid amendment node');
  if (!Array.isArray(node.dependsOn) || node.dependsOn.some(x => typeof x !== 'string' || !x.trim()) || new Set(node.dependsOn).size !== node.dependsOn.length) throw new Error('Invalid amendment dependencies');
  if (!['codex', 'claude_code', 'antigravity', 'deepseek_harness'].includes(String(node.agent)) || typeof node.agent !== 'string' || typeof node.reviewer !== 'string' || !['codex', 'claude_code', 'antigravity', 'deepseek_harness'].includes(node.reviewer)) throw new Error('Invalid amendment agent');
  for (const key of ['templateId', 'exclusiveGroup']) if (node[key] !== undefined && (typeof node[key] !== 'string' || !(node[key] as string).trim())) throw new Error('Invalid amendment node field');
  if (node.acceptance !== undefined && (!Array.isArray(node.acceptance) || node.acceptance.some(x => typeof x !== 'string' || !x.trim()))) throw new Error('Invalid amendment acceptance');
}
export const pmToolNames = Object.keys(fields);
export function pmToolDefinitions() {
  return pmToolNames.map(name => {
    const spec = fields[name]; const properties: Record<string, unknown> = {};
    for (const key of ['planId', 'turnToken', ...spec.required, ...(spec.optional || [])]) {
      properties[key] = key === 'nodeIds' ? { type: 'array', minItems: 1, uniqueItems: true, items: { type: 'string', minLength: 1 } } :
        key === 'ops' ? { type: 'array', minItems: 1, maxItems: 200, items: amendmentOperationSchema } :
        key === 'targetAgent' ? { type: 'string', enum: ['codex', 'claude_code', 'antigravity', 'deepseek_harness'] } : { type: 'string', minLength: 1 };
    }
    return { name, description: 'Plan PM operation; requires the current plan turn credential.', inputSchema: { type: 'object', properties, required: ['planId', 'turnToken', ...spec.required], additionalProperties: false } };
  });
}
export function decodePmRequest(name: string, input: unknown): Record<string, any> {
  const spec = fields[name]; if (!spec || !input || typeof input !== 'object' || Array.isArray(input)) throw new Error('Invalid PM request');
  const args = input as Record<string, unknown>; const allowed = ['planId', 'turnToken', ...spec.required, ...(spec.optional || [])];
  for (const key of Object.keys(args)) if (!allowed.includes(key)) throw new Error(`Unexpected PM argument: ${key}`);
  for (const key of ['planId', 'turnToken', ...spec.required, ...(spec.optional || []).filter(k => args[k] !== undefined)]) {
    const value = args[key];
    if (key === 'nodeIds') { if (!Array.isArray(value) || !value.length || value.length > 200 || value.some(v => typeof v !== 'string' || !v.trim()) || new Set(value).size !== value.length) throw new Error('Invalid nodeIds'); }
    else if (key === 'ops') { if (!Array.isArray(value) || !value.length || value.length > 200 || value.some(v => !v || typeof v !== 'object' || Array.isArray(v))) throw new Error('Invalid ops'); }
    else if (typeof value !== 'string' || !value.trim() || Buffer.byteLength(value, 'utf8') > 8192) throw new Error(`Invalid PM argument: ${key}`);
  }
  if (args.targetAgent !== undefined && !['codex', 'claude_code', 'antigravity', 'deepseek_harness'].includes(args.targetAgent as string)) throw new Error('Invalid targetAgent');
  if (name === 'plan_amend') for (const op of args.ops as Array<Record<string, unknown>>) {
    if (op.type === 'add_node') {
      if (Object.keys(op).some(k => !['type', 'node'].includes(k))) throw new Error('Invalid amendment operation');
      decodeAmendNode(op.node);
    } else if (op.type === 'split_node') {
      if (Object.keys(op).some(k => !['type', 'nodeId', 'nodes'].includes(k)) || typeof op.nodeId !== 'string' || !op.nodeId.trim() || !Array.isArray(op.nodes) || op.nodes.length < 2 || op.nodes.length > 200) throw new Error('Invalid split operation');
      for (const node of op.nodes) decodeAmendNode(node);
    } else if (op.type === 'add_dependency' || op.type === 'remove_dependency') {
      if (Object.keys(op).some(k => !['type', 'nodeId', 'dependencyId'].includes(k)) || typeof op.nodeId !== 'string' || !op.nodeId.trim() || typeof op.dependencyId !== 'string' || !op.dependencyId.trim()) throw new Error('Invalid amendment operation');
    } else throw new Error('Unsupported amendment operation');
  }
  return args;
}

/** Authentication is always checked against the current durable turn. */
export function assertPmTurn(plan: PlanRecord | undefined, token: unknown): asserts plan is PlanRecord {
  const turn = plan?.pm.turn;
  if (!plan || typeof token !== 'string' || !turn?.tokenValid || !Number.isFinite(Date.parse(turn.expiresAt)) || Date.now() >= Date.parse(turn.expiresAt)) throw new Error('Invalid or expired PM turn token');
  const a = Buffer.from(turn.token); const b = Buffer.from(token);
  if (a.length !== b.length || !timingSafeEqual(a, b)) throw new Error('Invalid or expired PM turn token');
  assertPlanPmAgent(plan.pm.agent);
}

export function validatePmAmend(plan: PlanRecord, ops: AmendOperation[], historicalIds: ReadonlySet<string> = new Set(plan.retiredNodeIds || []), validateRoute?: PlanNodeRouteValidator): PlanRecord['nodes'] {
  const graph = new Map(plan.nodes.map(n => [n.id, { state: n.state, deps: [...n.dependsOn] }]));
  const added: PlanNode[] = [];
  const removed = new Set<string>();
  const protect = (id: string) => {
    const node = [...plan.nodes, ...added].find(n => n.id === id); if (!node || removed.has(id)) throw new Error('Unknown amendment node');
    if (!['pending', 'ready', 'blocked'].includes(node.state)) throw new Error('Node cannot be amended in its current state');
    if (node.threadId || node.pendingIntentId || (node.attempts || []).some(a => !!a.threadId) || (plan.dispatchIntents || []).some(i => i.nodeId === id && ['accepted', 'executing'].includes(i.state))) throw new Error('Node has a bound task or pending dispatch');
  };
  const addNode = (value: AmendNodeInput) => {
    decodeAmendNode(value);
    if (graph.has(value.id) || plan.nodes.some(n => n.id === value.id) || historicalIds.has(value.id) || graph.size >= 200) throw new Error('Duplicate node, retired node, or plan node limit exceeded');
    if (!validateRoute) throw new Error('Plan node route validation unavailable');
    validateRoute(plan, value);
    const node: PlanNode = { ...value, origin: 'pm_amend', state: 'pending', attempts: [], retriesUsed: 0 };
    added.push(node); graph.set(node.id, { state: node.state, deps: [...node.dependsOn] });
  };
  for (const op of ops) {
    if (op.type === 'add_node') {
      addNode(op.node); continue;
    }
    if (op.type === 'split_node') {
      protect(op.nodeId); const prior = graph.get(op.nodeId)!;
      const successors = [...graph.entries()].filter(([, n]) => n.deps.includes(op.nodeId));
      for (const [id] of successors) protect(id);
      graph.delete(op.nodeId); removed.add(op.nodeId);
      for (const node of op.nodes) addNode({ ...node, dependsOn: [...new Set([...prior.deps, ...node.dependsOn])] });
      for (const [, node] of successors) node.deps = [...new Set(node.deps.flatMap(id => id === op.nodeId ? op.nodes.map(n => n.id) : [id]))];
      continue;
    }
    const node = graph.get(op.nodeId); const dependency = graph.get(op.dependencyId);
    if (!node || !dependency) throw new Error('Unknown amendment node');
    protect(op.nodeId);
    if (op.type === 'add_dependency') {
      if (['failed', 'blocked', 'detached'].includes(dependency.state)) throw new Error('Cannot add a failed dependency');
      if (node.deps.includes(op.dependencyId)) throw new Error('Dependency already exists');
      node.deps.push(op.dependencyId);
    } else if (op.type === 'remove_dependency') {
      if (!node.deps.includes(op.dependencyId)) throw new Error('Dependency does not exist');
      node.deps = node.deps.filter(id => id !== op.dependencyId);
    } else throw new Error('Unsupported amendment operation');
  }
  const visiting = new Set<string>(); const visited = new Set<string>();
  const visit = (id: string): void => {
    if (visiting.has(id)) throw new Error('Dependency cycle');
    if (visited.has(id)) return;
    const node = graph.get(id); if (!node) throw new Error('Unknown dependency');
    visiting.add(id); for (const dep of node.deps) visit(dep); visiting.delete(id); visited.add(id);
  };
  for (const node of added.filter(n => !removed.has(n.id))) for (const dep of graph.get(node.id)!.deps) {
    const item = graph.get(dep); if (!item) throw new Error('Unknown dependency');
    if (['failed', 'blocked', 'detached'].includes(item.state)) throw new Error('Cannot add a failed dependency');
  }
  for (const id of graph.keys()) visit(id);
  return [...plan.nodes, ...added].filter(node => !removed.has(node.id)).map(node => ({ ...node, dependsOn: graph.get(node.id)!.deps }));
}

export async function acceptPmAmend(store: PlanStore, id: string, token: string, ops: AmendOperation[], validateRoute?: PlanNodeRouteValidator) {
  return store.submitAmend(id, plan => {
    assertPmTurn(plan, token); if (plan.status !== 'running') throw new Error('PLAN_NOT_RUNNING');
    const decoded = decodePmRequest('plan_amend', { planId: id, turnToken: token, ops });
    validatePmAmend(plan, decoded.ops, store.historicalNodeIds(plan), validateRoute); const intentId = randomUUID();
    return { intentId, ops, result: { status: 'ACCEPTED', intentId } };
  });
}

/** The ACK and token check share the same revision-checked plan write lock. */
export async function acknowledgePmTurn(store: PlanStore, id: string, token: string, summary: string): Promise<void> {
  for (;;) {
    const plan = store.get(id); assertPmTurn(plan, token);
    try {
      await store.update(id, plan.revision, p => {
        assertPmTurn(p, token);
        if (p.pm.turn!.kind !== 'event') throw new Error('Only event turns acknowledge events');
        p.pm.turn!.ack = summary; p.pm.turn!.tokenValid = false;
      });
      return;
    } catch (e) { if (!(e instanceof PlanRevisionConflict)) throw e; }
  }
}

export type PlanFactsReader = (plan: PlanRecord) => Pick<PlanAdmissionFacts, 'taskStatus' | 'maxActiveTasksCap'>;
function admissionFacts(plan: PlanRecord, read: PlanFactsReader): PlanAdmissionFacts & { acceptedNodeIds: Set<string> } {
  return { ...read(plan), acceptedNodeIds: new Set((plan.dispatchIntents || []).filter(i => i.state === 'accepted').map(i => i.nodeId)) };
}
export async function acceptPmDispatch(store: PlanStore, id: string, token: string, nodeIds: string[], briefAddendum: string | undefined, read: PlanFactsReader) {
  return store.submitDispatchIntents(id, current => {
    assertPmTurn(current, token);
    const results: Array<{ nodeId: string; status: string; intentId?: string }> = [];
    const intents: import('./types').PlanDispatchIntent[] = [];
        const facts = admissionFacts(current, read);
        for (const nodeId of nodeIds) {
          const decision = checkPlanDispatchAdmission(current, nodeId, facts);
          if (!decision.allowed) { results.push({ nodeId, status: decision.reason }); continue; }
          const intentId = randomUUID();
          intents.push({ intentId, nodeId, by: 'pm', briefAddendum, acceptedAt: new Date().toISOString(), state: 'accepted' });
          facts.acceptedNodeIds.add(nodeId); results.push({ nodeId, status: 'ACCEPTED', intentId });
        }
    return { intents, result: { results } };
  });
}

/** Only public scheduling information is returned; never serialize PM credentials. */
export function pmSnapshot(plan: PlanRecord, read: PlanFactsReader = () => ({ taskStatus: new Map(), maxActiveTasksCap: 6 })) {
  return buildPmSnapshot(plan, planSchedulingView(plan, admissionFacts(plan, read)));
}
