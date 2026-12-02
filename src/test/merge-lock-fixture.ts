import * as crypto from 'node:crypto';
import * as path from 'node:path';
import { enableMergeLockProtocol, type MergeLockProtocolGate } from '../bridge/merge-lock-protocol';

/** Explicit, structurally complete release receipt for isolated test ledgers.
 * Production activation always uses the real CLI and real helper receipt. */
export function enableTestMergeLockProtocol(input: {
  storageDir: string;
  explicitEnable: boolean;
  expectedVersion: string;
  components: Array<{ component: string; version: string }>;
  shutdownPreflight: { ready: boolean; checkedAt: string; expectedVersion: string; components: Array<{ component: string; version: string }>; blockers: unknown[] };
  runtimeActivation: { ready: boolean; checkedAt: string; inventoryPath: string; components: Array<{ component: string; version: string }>; blockers: unknown[] };
}): MergeLockProtocolGate {
  const cutoverId = crypto.randomUUID();
  const ownerToken = crypto.randomUUID();
  const lockPath = path.join(path.resolve(input.storageDir), 'merge.lock');
  return enableMergeLockProtocol({ ...input, cutoverId, legacyFenceRelease: {
    cutoverId, lockPath, ownerToken, helperPid: process.pid, helperBirthId: `test-helper-${crypto.randomUUID()}`,
    channelPath: `${lockPath}.${ownerToken}`, confirmedAt: new Date().toISOString(),
  } });
}
