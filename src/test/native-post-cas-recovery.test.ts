import { spawnSync } from 'node:child_process';
import { test } from 'node:test';
import * as path from 'node:path';
import * as assert from 'node:assert/strict';

for (const kind of ['clean', 'dirty'] as const) test(`Windows native post-CAS worker exit recovers ${kind} checkout without republishing target`, { skip: process.platform !== 'win32', timeout: 240_000 }, () => {
  const fixture = path.resolve(process.cwd(), 'src', 'test', 'fixtures', `native-post-cas-${kind}.cjs`);
  const result = spawnSync(process.execPath, [fixture], { encoding: 'utf8', timeout: 210_000, windowsHide: true });
  assert.equal(result.error, undefined, result.error?.message);
  assert.equal(result.signal, null, result.stderr);
  assert.equal(result.status, 0, `${result.stdout}\n${result.stderr}`);
  assert.match(result.stdout, /"event":"settled"[^\r\n]*"taskStatus":"reviewing"/);
  if (kind === 'clean') assert.match(result.stdout, /"event":"retry-result"[^\r\n]*"transactionPhase":"ledger_written"[^\r\n]*"targetPublications":1[^\r\n]*"sameWorktree":true[^\r\n]*"landingRecoveryPending":false/);
  else assert.match(result.stdout, /"event":"recovered"[^\r\n]*"phase":"ledger_written"[^\r\n]*"targetRefUpdates":1[^\r\n]*"callerFilePresent":true/);
});
