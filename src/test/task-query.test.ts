import { test } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { EventEmitter } from 'events';
import { TaskQueryService } from '../bridge/application/task-query';
import { TaskStore } from '../bridge/task-store';
import { DelegationThread } from '../bridge/types';
import { roundOutputArchivePath } from '../bridge/round-log';

test('query projects history, pages artifacts and forwards workspace and notifications', () => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-query-'));
  try {
    const thread = { threadId: 'thread_query', status: 'running', artifactDir: path.join(root, 'task'), rounds: [
      { round: 1, output: 'a'.repeat(4100) }, { round: 2, output: 'latest' },
    ] } as DelegationThread;
    const store = new EventEmitter() as TaskStore;
    store.getStoragePath = () => path.join(root, 'tasks.json');
    store.ensureUpToDate = () => [];
    store.getTask = id => id === thread.threadId ? thread : undefined;
    let selected: unknown[] = [];
    store.listTasks = (...args) => { selected = args; return [thread]; };
    const query = new TaskQueryService(store);
    assert.equal(query.listTasks(9, 'active', 'workspace')[0], thread);
    assert.deepEqual(selected, [9, 'active', 'workspace']);
    let changes = 0;
    const unsubscribe = query.onChanged((_tasks, ids) => { assert.deepEqual(ids, [thread.threadId]); changes++; });
    store.emit('changed', [thread], [thread.threadId]); unsubscribe(); store.emit('changed', [], []);
    assert.equal(changes, 1);
    const rounds = query.rounds(thread);
    assert.equal((rounds[0] as any).outputTruncated, true);
    assert.equal(rounds[1].output, 'latest');
    assert.equal(query.rounds(thread, true)[0].output?.length, 4100);
    assert.equal(query.summary(thread), undefined);
    const file = roundOutputArchivePath(thread.threadId, 1, root, thread.artifactDir);
    fs.mkdirSync(path.dirname(file), { recursive: true }); fs.writeFileSync(file, 'abcdefghij');
    const page = query.readRoundRawLog(thread.threadId, 1, { offsetBytes: 2, maxBytes: 3 });
    assert.equal(page.content, 'cde'); assert.equal(page.nextOffset, 5);
  } finally { fs.rmSync(root, { recursive: true, force: true }); }
});
import { createThread } from './unified-execution-fixture';
import { roundExecutionLogPath } from '../bridge/round-log';

test('round artifact resolution prefers recorded and archived output before execution log', () => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-query-path-'));
  try {
    const thread = createThread('thread_path');
    thread.artifactDir = path.join(root, 'task');
    const store = new EventEmitter() as TaskStore;
    store.getStoragePath = () => path.join(root, 'tasks.json');
    store.ensureUpToDate = () => [];
    store.getTask = () => thread;
    const query = new TaskQueryService(store);
    const execution = roundExecutionLogPath(thread.threadId, 1, root, thread.artifactDir);
    const archive = roundOutputArchivePath(thread.threadId, 1, root, thread.artifactDir);
    const recorded = path.join(root, 'recorded.output.md');
    thread.rounds[0].rawOutputFilePath = recorded;
    fs.mkdirSync(path.dirname(execution), { recursive: true });
    assert.equal(query.resolveRoundRawLogPath(thread.threadId, 1), undefined);
    fs.writeFileSync(execution, 'execution');
    assert.equal(query.resolveRoundRawLogPath(thread.threadId, 1), execution);
    fs.writeFileSync(archive, 'archive');
    assert.equal(query.resolveRoundRawLogPath(thread.threadId, 1), archive);
    fs.writeFileSync(recorded, 'recorded');
    assert.equal(query.resolveRoundRawLogPath(thread.threadId, 1), recorded);
  } finally { fs.rmSync(root, { recursive: true, force: true }); }
});

test('detail panel renders query projections and opens the resolved artifact', async () => {
  const moduleLoader = require('module') as any;
  const originalLoad = moduleLoader._load;
  const opened: string[] = [];
  const vscode = {
    Uri: { file: (file: string) => file },
    workspace: { openTextDocument: async (file: string) => { opened.push(file); return file; } },
    window: { showTextDocument: async () => {}, showWarningMessage: () => {}, showErrorMessage: () => {} },
  };
  let Panel: any;
  try {
    moduleLoader._load = function(request: string, ...args: any[]) {
      return request === 'vscode' ? vscode : originalLoad.call(this, request, ...args);
    };
    Panel = require('../ui/detail-panel').TaskDetailPanel;
  } finally { moduleLoader._load = originalLoad; }

  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-query-panel-'));
  try {
    const thread = createThread('thread_panel');
    thread.status = 'completed';
    thread.artifactDir = path.join(root, 'task');
    thread.rounds[0].output = 'OLD' + 'x'.repeat(5000) + 'HIDDEN_SUFFIX';
    const compacted = { ...thread.rounds[0], round: 2, output: 'COMPACT_CARD', isCompacted: true,
      compactSummary: { metrics: { originalChars: 100, compactedChars: 12, compressionRatio: .12, source: 'test' } } };
    const latest = { ...thread.rounds[0], round: 3, output: 'LATEST' + 'y'.repeat(5000) + 'LATEST_END' };
    thread.rounds = [thread.rounds[0], compacted as any, latest];
    thread.currentRound = 3;
    const store = new EventEmitter() as TaskStore;
    store.getStoragePath = () => path.join(root, 'tasks.json');
    store.ensureUpToDate = () => [];
    store.getTask = () => thread;
    const query = new TaskQueryService(store);
    const panel = Object.create(Panel.prototype);
    panel.queries = query;
    panel.currentThreadId = thread.threadId;
    panel.readReviewerOutput = () => undefined;
    panel.reviewerLogExists = () => false;
    panel.resolveReviewerLog = () => undefined;
    const html = panel.getHtmlForWebview(thread);
    assert.ok(html.includes('COMPACT_CARD'));
    assert.ok(html.includes('LATEST_END'));
    assert.ok(!html.includes('HIDDEN_SUFFIX'));
    assert.match(html, /<button[^>]*onclick="openRoundRawLog\(1\)"[^>]*>\s*\u{1f4c4} \u67e5\u770b\u539f\u59cb\u5168\u6587<\/button>/u);
    assert.match(html, /openRoundRawLog\(2\)/);
    thread.archivedAt = new Date().toISOString();
    thread.rounds = [];
    thread.finalSummary = { summary: 'ARCHIVED_DIGEST' } as any;
    assert.match(panel.getHtmlForWebview(thread), /ARCHIVED_DIGEST/);

    const file = roundExecutionLogPath(thread.threadId, 2, root, thread.artifactDir);
    fs.mkdirSync(path.dirname(file), { recursive: true }); fs.writeFileSync(file, 'execution');
    await panel.handleOpenRoundRawLog(2);
    assert.deepEqual(opened, [file]);
  } finally { fs.rmSync(root, { recursive: true, force: true }); }
});
