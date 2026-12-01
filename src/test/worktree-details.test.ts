import { test } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { WorktreeInfo } from '../bridge/types';
import { renderWorktreeDetails } from '../ui/worktree-details';
import { canRetryFailedTask, renderFailedTaskRetryAction } from '../ui/detail-actions';
import { createThread } from './unified-execution-fixture';

test('task detail shows separate escaped task, delivery and cleaned validation locations', (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-detail-repo-'));
  const taskPath = path.join(root, 'task'); const targetPath = path.join(root, 'target');
  fs.mkdirSync(taskPath); fs.mkdirSync(targetPath);
  t.after(() => fs.rmSync(root, { recursive: true, force: true }));
  const worktree: WorktreeInfo = {
    path: taskPath, mainPath: root, repositoryPath: root, targetRef: 'refs/heads/release<&',
    taskBranch: 'mesh/task/detail', baseCommit: 'base', headCommit: 'head', approvedCommit: 'approved',
    deliveryTarget: { branch: 'release<&', ref: 'refs/heads/release<&', repositoryPath: root, checkoutPath: targetPath },
    integration: { phase: 'merged', targetCommit: 'merged-sha', targetPath, updatedAt: new Date().toISOString() },
    validation: { path: path.join(root, 'temporary-validation'), commit: 'validated-sha', status: 'cleaned', updatedAt: new Date().toISOString() },
  };
  const html = renderWorktreeDetails(worktree);
  assert.match(html, /Task development and verification Git/);
  assert.match(html, /Git delivery target/);
  assert.match(html, /release&lt;&amp;/);
  assert.match(html, /validated-sha/);
  assert.match(html, /State: cleaned/);
  assert.match(html, /temporary-validation \(missing\)/);
  assert.doesNotMatch(html, /<repo>/);
});

test('legacy worktree detail labels the target checkout as unknown', () => {
  const html = renderWorktreeDetails({ path: 'missing-worker-path', mainPath: 'repo', targetRef: 'refs/heads/mesh/integration/old' });
  assert.match(html, /Historical record/);
  assert.match(html, /Git execution is disabled/);
  assert.match(html, /missing-worker-path \(missing\)/);
});

test('failed task details offer in-place retry for every execution phase', () => {
  const task = createThread('thread_detail_retry', 'develop');
  task.status = 'failed';
  for (const [stage, label] of [
    ['bootstrap', '重试审阅初始化'],
    ['execution', '重试开发'],
    ['review', '重试审阅'],
    ['merge', '重试合并'],
  ] as const) {
    task.failure = { stage, code: 'TEST_FAILURE', reason: 'test', at: task.updatedAt };
    assert.equal(canRetryFailedTask(task), true, stage);
    const action = renderFailedTaskRetryAction(task);
    assert.match(action, /onclick="retryFailedRound\(\)"/);
    assert.ok(action.includes(label), stage);
  }

  for (const unavailable of [
    { ...task, archivedAt: task.updatedAt },
    { ...task, reviewFlow: 'legacy' as const },
    { ...task, execution: undefined },
    { ...task, status: 'paused' as const },
  ]) {
    assert.equal(canRetryFailedTask(unavailable), false);
    assert.equal(renderFailedTaskRetryAction(unavailable), '');
  }
});

test('extension contributes a retry command in both task trees for all failure stages', () => {
  const manifest = JSON.parse(fs.readFileSync(path.resolve(__dirname, '../../package.json'), 'utf8'));
  const retryCommand = 'agent-mesh-bridge.retryFailedRound';
  assert.ok(manifest.contributes.commands.some((entry: { command: string }) => entry.command === retryCommand));
  const context = manifest.contributes.menus['view/item/context'].find((entry: { command: string }) => entry.command === retryCommand);
  assert.ok(context);
  for (const view of ['active-tasks', 'recent-tasks']) assert.ok(context.when.includes(`view == agent-mesh-bridge.${view}`));
  for (const stage of ['bootstrap', 'execution', 'review', 'merge']) assert.ok(context.when.includes(`viewItem == failed_${stage}`));
});
