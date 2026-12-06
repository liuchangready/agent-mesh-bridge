import * as fs from 'fs';
import * as path from 'path';
import { createHash, randomBytes } from 'crypto';
import { isPlanPmAgent } from '../agent-capabilities';
import { PlanAgent, PlanNode, PlanRecord, derivePlanState } from './types';
import { parsePlanYaml, PlanImportError } from './yaml';

export interface PlanImportOptions {
  workspaceRoot: string; workspaceId: string;
  /** Caller must verify Git HEAD, exact local target ref, agent availability and template resolution. */
  resolveTarget: (branch: string | undefined) => string;
  validateAgent: (agent: PlanAgent) => boolean;
  validateTemplate: (id: string) => boolean;
  /** Verify dedicated reviewer/worker routing, including same-agent model restrictions. */
  validateRouting: (agent: PlanAgent, reviewer: PlanAgent) => boolean;
  defaultAgent: PlanAgent; pmModel?: string;
  /** Upper bound; also the historical default when defaultMaxActiveTasks is omitted. */
  maxActiveTasks: number;
  /** Default for plans that omit policy.maxActiveTasks. */
  defaultMaxActiveTasks?: number;
  maxRetriesPerNode: number; countWaitingAsActive: boolean;
}
const agents = ['codex', 'claude_code', 'antigravity', 'deepseek_harness'];
const idPattern = /^[a-z0-9][a-z0-9-]{0,63}$/;
function bad(field: string, message: string): never { throw new PlanImportError('INVALID_PLAN', message, undefined, undefined, field); }
function object(value: unknown, field: string, keys: string[]): Record<string, unknown> {
  if (!value || typeof value !== 'object' || Array.isArray(value)) return bad(field, 'Expected mapping');
  const obj = value as Record<string, unknown>; for (const key of Object.keys(obj)) if (!keys.includes(key)) bad(`${field}.${key}`, 'Unknown field'); return obj;
}
function str(value: unknown, field: string): string { if (typeof value !== 'string' || !value.trim()) return bad(field, 'Expected non-empty string'); return value; }
function optionalString(value: unknown, field: string): string | undefined { return value === undefined ? undefined : str(value, field); }
function agent(value: unknown, field: string, options: PlanImportOptions): PlanAgent { const a = str(value, field); if (!agents.includes(a) || !options.validateAgent(a as PlanAgent)) return bad(field, 'Unknown or unavailable agent'); return a as PlanAgent; }
function arrayStrings(value: unknown, field: string): string[] { if (!Array.isArray(value)) return bad(field, 'Expected string array'); return value.map((v, i) => str(v, `${field}[${i}]`)); }
function integer(value: unknown, field: string, min: number, cap: number): number { if (!Number.isSafeInteger(value) || (value as number) < min || (value as number) > cap) return bad(field, `Expected integer between ${min} and ${cap}`); return value as number; }

export function importPlan(filePath: string, options: PlanImportOptions): PlanRecord {
  const selectedRoot = path.resolve(options.workspaceRoot);
  let root: string; let expectedDir: string; let source: string; let fd: number;
  const samePath = (a: string, b: string): boolean => process.platform === 'win32' ? path.resolve(a).toLowerCase() === path.resolve(b).toLowerCase() : path.resolve(a) === path.resolve(b);
  const input = path.resolve(filePath);
  if (!samePath(path.dirname(input), path.join(selectedRoot, '.mesh', 'plans')) || !path.basename(input).endsWith('.plan.yaml')) return bad('source', 'Expected a file directly under workspace .mesh/plans');
  try {
    root = fs.realpathSync(selectedRoot); expectedDir = path.join(root, '.mesh', 'plans');
    if (!samePath(fs.realpathSync(expectedDir), expectedDir)) return bad('source', 'Plan directory resolves outside workspace .mesh/plans');
    source = fs.realpathSync(input);
    if (!samePath(path.dirname(source), expectedDir) || !path.basename(source).endsWith('.plan.yaml')) return bad('source', 'Plan source resolves outside workspace .mesh/plans');
    fd = fs.openSync(source, 'r');
  } catch (error) {
    if (error instanceof PlanImportError) throw error;
    const code = (error as NodeJS.ErrnoException).code;
    throw new PlanImportError(code === 'ENOENT' ? 'SOURCE_NOT_FOUND' : 'SOURCE_UNREADABLE', `Cannot read plan source: ${code || 'unknown error'}`, undefined, undefined, 'source');
  }
  const limit = 256 * 1024;
  let data: Buffer;
  try {
    const stat = fs.fstatSync(fd);
    if (!stat.isFile()) return bad('source', 'Plan source must be a regular file');
    if (stat.size > limit) throw new PlanImportError('SIZE_LIMIT', 'Plan exceeds 256 KiB');
    const buffer = Buffer.alloc(limit + 1); let count = 0;
    while (count < buffer.length) { const read = fs.readSync(fd, buffer, count, buffer.length - count, null); if (!read) break; count += read; }
    if (count > limit) throw new PlanImportError('SIZE_LIMIT', 'Plan exceeds 256 KiB');
    data = buffer.subarray(0, count);
  } catch (error) {
    if (error instanceof PlanImportError) throw error;
    throw new PlanImportError('SOURCE_UNREADABLE', `Cannot read plan source: ${(error as NodeJS.ErrnoException).code || 'unknown error'}`, undefined, undefined, 'source');
  } finally { fs.closeSync(fd); }
  const raw = object(parsePlanYaml(data.toString('utf8')), '$', ['schema','id','title','pm','targetBranch','defaults','policy','context','tasks']);
  if (raw.schema !== 'mesh-plan/v1') bad('schema', 'Expected mesh-plan/v1');
  const sourceId = str(raw.id, 'id'); if (!idPattern.test(sourceId)) bad('id', 'Invalid id');
  const title = str(raw.title, 'title');
  const pm = object(raw.pm, 'pm', ['agent']); const pmAgent = agent(pm.agent, 'pm.agent', options);
  if (!isPlanPmAgent(pmAgent)) bad('pm.agent', 'Plan PM supports only codex and antigravity');
  const defaults = raw.defaults === undefined ? {} : object(raw.defaults, 'defaults', ['agent','reviewer','templateId']);
  const defaultAgent = agent(defaults.agent ?? options.defaultAgent, 'defaults.agent', options);
  const defaultReviewer = agent(defaults.reviewer ?? pmAgent, 'defaults.reviewer', options);
  const template = optionalString(defaults.templateId, 'defaults.templateId'); if (template && !options.validateTemplate(template)) bad('defaults.templateId', 'Unknown template');
  const policy = raw.policy === undefined ? {} : object(raw.policy, 'policy', ['maxActiveTasks','maxRetriesPerNode']);
  const maxActiveTasks = integer(policy.maxActiveTasks ?? options.defaultMaxActiveTasks ?? options.maxActiveTasks, 'policy.maxActiveTasks', 1, options.maxActiveTasks);
  const maxRetriesPerNode = integer(policy.maxRetriesPerNode ?? options.maxRetriesPerNode, 'policy.maxRetriesPerNode', 0, options.maxRetriesPerNode);
  if (!Array.isArray(raw.tasks) || !raw.tasks.length || raw.tasks.length > 200) bad('tasks', 'Expected 1 to 200 tasks');
  const ids = new Set<string>();
  const nodes: PlanNode[] = (raw.tasks as unknown[]).map((value, index) => {
    const field = `tasks[${index}]`; const task = object(value, field, ['id','title','prompt','acceptance','dependsOn','agent','reviewer','templateId','exclusiveGroup']);
    const id = str(task.id, `${field}.id`); if (!idPattern.test(id) || ids.has(id)) bad(`${field}.id`, 'Invalid or duplicate node id'); ids.add(id);
    const prompt = str(task.prompt, `${field}.prompt`); if (Buffer.byteLength(prompt, 'utf8') > 32 * 1024) bad(`${field}.prompt`, 'Prompt exceeds 32 KiB');
    const templateId = optionalString(task.templateId, `${field}.templateId`) ?? template; if (templateId && !options.validateTemplate(templateId)) bad(`${field}.templateId`, 'Unknown template');
    return { id, title: str(task.title, `${field}.title`), prompt, acceptance: task.acceptance === undefined ? undefined : arrayStrings(task.acceptance, `${field}.acceptance`), dependsOn: task.dependsOn === undefined ? [] : arrayStrings(task.dependsOn, `${field}.dependsOn`), exclusiveGroup: optionalString(task.exclusiveGroup, `${field}.exclusiveGroup`), agent: task.agent === undefined ? defaultAgent : agent(task.agent, `${field}.agent`, options), reviewer: task.reviewer === undefined ? defaultReviewer : agent(task.reviewer, `${field}.reviewer`, options), templateId, origin: 'file', state: 'pending', attempts: [], retriesUsed: 0 };
  });
  const byId = new Map(nodes.map(n => [n.id, n]));
  for (const node of nodes) if (!options.validateRouting(node.agent, node.reviewer)) bad(`tasks.${node.id}`, 'Invalid worker/reviewer routing');
  for (const node of nodes) for (const dep of node.dependsOn) if (!byId.has(dep)) bad(`tasks.${node.id}.dependsOn`, `Unknown dependency: ${dep}`);
  const marks = new Map<string, number>(); const stack: string[] = [];
  const visit = (id: string): void => { if (marks.get(id) === 1) bad(`tasks.${id}.dependsOn`, `Dependency cycle: ${[...stack.slice(stack.indexOf(id)), id].join(' -> ')}`); if (marks.get(id) === 2) return; marks.set(id, 1); stack.push(id); for (const d of byId.get(id)!.dependsOn) visit(d); stack.pop(); marks.set(id, 2); };
  for (const node of nodes) visit(node.id);
  const target = options.resolveTarget(optionalString(raw.targetBranch, 'targetBranch')); if (!target) bad('targetBranch', 'No verified delivery target');
  const now = new Date().toISOString(); const planId = `plan_${now.replace(/[-:]/g, '').slice(0, 8)}_${now.slice(11, 19).replace(/:/g, '')}_${randomBytes(4).toString('hex')}`;
  return derivePlanState({ schema: 'mesh-plan/v1', planId, revision: 0, title, workspaceId: str(options.workspaceId, 'workspaceId'), deliveryTarget: target, source: { path: source, sha256: createHash('sha256').update(data).digest('hex'), importedAt: now, id: sourceId }, context: optionalString(raw.context, 'context'), status: 'draft', policy: { maxActiveTasks, maxRetriesPerNode, countWaitingAsActive: options.countWaitingAsActive }, pm: { agent: pmAgent, model: options.pmModel, sessionCaptured: false, consecutiveFailures: 0 }, nodes, eventCursor: 0, nextEventSeq: 1, createdAt: now, updatedAt: now });
}
