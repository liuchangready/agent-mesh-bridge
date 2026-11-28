import { test } from 'node:test';
import * as assert from 'node:assert';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { findLatestExecutionLog, readTextFilePaged, roundExecutionLogPath } from '../bridge/round-log';

test('latest execution log is chosen numerically, not lexicographically', () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'agent-bridge-roundlog-'));
  try {
    const threadId = 'thread_numeric';
    fs.mkdirSync(path.dirname(roundExecutionLogPath(threadId, 1, dir)), { recursive: true });
    for (const round of [1, 9, 10, 11]) {
      fs.writeFileSync(roundExecutionLogPath(threadId, round, dir), `round ${round}`, 'utf8');
    }
    assert.strictEqual(findLatestExecutionLog(threadId, dir)?.round, 11);
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test('paged reads honor offsets and clamp the window', () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'agent-bridge-roundlog-'));
  try {
    const file = path.join(dir, 'payload.txt');
    const payload = '0123456789'.repeat(50);
    fs.writeFileSync(file, payload, 'utf8');

    const page = readTextFilePaged(file, { offsetBytes: 10, maxBytes: 20 });
    assert.strictEqual(page.content, payload.slice(10, 30));
    assert.strictEqual(page.startOffset, 10);
    assert.strictEqual(page.nextOffset, 30);
    assert.strictEqual(page.truncated, true);

    const tail = readTextFilePaged(file, { offsetBytes: payload.length - 5, maxBytes: 100 });
    assert.strictEqual(tail.content, payload.slice(-5));
    assert.strictEqual(tail.truncated, true);

    const all = readTextFilePaged(file, { maxBytes: 100_000 });
    assert.strictEqual(all.content, payload);
    assert.strictEqual(all.truncated, false);
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});
