import { test } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { roundExecutionLogPath, roundOutputArchivePath, findExistingExecutionLog, findExistingOutputArchive, listRoundArtifacts } from '../bridge/round-log';
import { createReviewerLogWriter, findExistingReviewerLog, listReviewerLogRounds, reviewerLogPath } from '../bridge/reviewer-log';
import { ensureTaskDataDir } from '../bridge/task-data-dir';
import { saveBridgePolicy } from '../bridge/bridge-policy';

function fixture(t: any) {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-unified-logs-'));
  t.after(() => fs.rmSync(root, { recursive: true, force: true }));
  const threadId = 'thread_unified_logs';
  return { root, threadId };
}

test('recorded task roots stay pinned after a global root change', t => {
  const {root, threadId} = fixture(t);
  const dirs = ensureTaskDataDir(threadId, root, path.join(root, 'pinned'));
  assert.ok(path.resolve(dirs.artifactDir).startsWith(`${path.resolve(root)}${path.sep}`), 'test artifacts stay under the temporary fixture');
  const execution = roundExecutionLogPath(threadId, 12, root, dirs.artifactDir);
  const output = roundOutputArchivePath(threadId, 12, root, dirs.artifactDir);
  fs.writeFileSync(execution, 'execution'); fs.writeFileSync(output, 'answer');
  saveBridgePolicy({ taskDataRoot: path.join(root, 'other') }, root);
  assert.equal(findExistingExecutionLog(threadId, 12, { root }), undefined);
  assert.equal(findExistingExecutionLog(threadId, 12, { root, artifactDir: dirs.artifactDir }), execution);
  assert.equal(findExistingOutputArchive(threadId, 12, { root, artifactDir: dirs.artifactDir }), output);
  assert.deepEqual(listRoundArtifacts(threadId, root, dirs.artifactDir).map(a => a.round), [12,12]);
  const writer = createReviewerLogWriter(threadId, 12, {agent: 'codex'}, {root, artifactDir: dirs.artifactDir});
  writer.write('review'); writer.close();
  assert.equal(findExistingReviewerLog(threadId, 12, {root, artifactDir: dirs.artifactDir}), reviewerLogPath(threadId, 12, root, dirs.artifactDir));
  assert.deepEqual(listReviewerLogRounds(threadId, root, dirs.artifactDir), [12]);
});

test('old policy and global log directories are never searched', t => {
  const {root, threadId} = fixture(t);
  const dirs = ensureTaskDataDir(threadId, root);
  const old = path.join(root, 'old'); fs.mkdirSync(old);
  fs.writeFileSync(path.join(root, 'bridge-policy.json'), JSON.stringify({reviewFlow: 'legacy', logDirectories: {default: old}}));
  for (const name of [threadId+'_round_1.log', threadId+'_round_1.output.md', threadId+'_round_1.reviewer.log']) fs.writeFileSync(path.join(old,name),'old');
  assert.equal(findExistingExecutionLog(threadId,1,{root}),undefined);
  assert.equal(findExistingOutputArchive(threadId,1,{root}),undefined);
  assert.equal(findExistingReviewerLog(threadId,1,{root}),undefined);
  assert.deepEqual(listRoundArtifacts(threadId,root),[]);
  const policy = saveBridgePolicy({},root);
  assert.equal('reviewFlow' in policy, false);
  assert.equal('reviewFlow' in JSON.parse(fs.readFileSync(path.join(root, 'bridge-policy.json'), 'utf8')), false);
  assert.equal((policy as any).logDirectories,undefined);
  assert.equal(roundExecutionLogPath(threadId,1,root),path.join(dirs.workerLogDir,threadId+'_round_1.log'));
});
