import { test } from 'node:test';
import * as assert from 'node:assert/strict';
import { checkPlanDispatchAdmission, PlanNode, PlanRecord } from '../bridge/planning';

function node(id: string, extra: Partial<PlanNode> = {}): PlanNode {
  return { id, title: id, prompt: id, dependsOn: [], agent: 'codex', reviewer: 'claude_code', origin: 'file', state: 'ready', attempts: [], retriesUsed: 0, ...extra };
}
function plan(nodes: PlanNode[]): PlanRecord {
  return { schema: 'mesh-plan/v1', planId: 'plan_20261203_120000_12345678', revision: 0, title: 'test', workspaceId: 'workspace', deliveryTarget: 'refs/heads/master', source: { path: '', sha256: '', importedAt: '', id: 'test' }, status: 'running', policy: { maxActiveTasks: 2, maxRetriesPerNode: 0, countWaitingAsActive: true }, pm: { agent: 'codex', sessionCaptured: false, consecutiveFailures: 0 }, nodes, eventCursor: 0, nextEventSeq: 1, createdAt: '', updatedAt: '' };
}
const facts = (acceptedNodeIds: string[] = [], taskStatus: Array<[string, string]> = [], maxActiveTasksCap = 2) => ({ acceptedNodeIds: new Set(acceptedNodeIds), taskStatus: new Map(taskStatus), maxActiveTasksCap });

test('admission checks fresh dependencies, reservations, watermarks and exclusive groups', () => {
  const p = plan([node('upstream', { state: 'active', threadId: 'task', exclusiveGroup: 'group' }), node('dependent', { dependsOn: ['upstream'] }), node('peer', { exclusiveGroup: 'group' }), node('free')]);
  assert.deepEqual(checkPlanDispatchAdmission(p, 'dependent', facts()), { allowed: false, reason: 'NOT_READY' });
  assert.deepEqual(checkPlanDispatchAdmission(p, 'peer', facts()), { allowed: false, reason: 'EXCLUSIVE_GROUP' });
  assert.deepEqual(checkPlanDispatchAdmission(p, 'free', facts(['peer'])), { allowed: false, reason: 'NO_SLOT' });
  assert.deepEqual(checkPlanDispatchAdmission(p, 'peer', facts(['peer'])), { allowed: false, reason: 'ALREADY_PENDING' });
  assert.deepEqual(checkPlanDispatchAdmission(p, 'free', facts([], [], 1)), { allowed: false, reason: 'NO_SLOT' });
  p.nodes[0].state = 'completed';
  assert.deepEqual(checkPlanDispatchAdmission(p, 'dependent', facts()), { allowed: true });
});

test('waiting tasks only free a slot when their status is known, while retaining group exclusion', () => {
  const p = plan([node('busy', { state: 'active', threadId: 'task', exclusiveGroup: 'group' }), node('peer', { exclusiveGroup: 'group' }), node('free')]);
  p.policy.maxActiveTasks = 1; p.policy.countWaitingAsActive = false;
  assert.deepEqual(checkPlanDispatchAdmission(p, 'free', facts()), { allowed: false, reason: 'NO_SLOT' });
  assert.deepEqual(checkPlanDispatchAdmission(p, 'free', facts([], [['task', 'paused']])), { allowed: true });
  assert.deepEqual(checkPlanDispatchAdmission(p, 'peer', facts([], [['task', 'paused']])), { allowed: false, reason: 'EXCLUSIVE_GROUP' });
});
