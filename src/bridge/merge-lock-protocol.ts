import * as fs from 'fs';
import * as path from 'path';
import type { PreservedMergeHandoff, PreservedPausedRework } from './shutdown-preflight';

export const MERGE_LOCK_PROTOCOL = 'repo-ref-v1';
const GATE_FILE = 'merge-lock-protocol.json';
const TRANSITION_FILE = 'merge-lock-protocol.transition.json';

export interface MergeLockProtocolGate {
  schemaVersion: 1;
  protocol: typeof MERGE_LOCK_PROTOCOL;
  enabledAt: string;
  cutoverId: string;
  legacyFenceRelease: { cutoverId: string; lockPath: string; ownerToken: string; helperPid: number; helperBirthId: string; channelPath: string; confirmedAt: string };
  expectedVersion: string;
  components: Array<{ component: string; version: string }>;
  shutdownPreflight: { ready: true; checkedAt: string; expectedVersion: string; components: Array<{ component: string; version: string }>; blockers: []; preservedMergeHandoffs?: PreservedMergeHandoff[]; preservedPausedReworks?: PreservedPausedRework[] };
  runtimeActivation: { ready: true; checkedAt: string; inventoryPath: string; components: Array<{ component: string; version: string }>; blockers: []; mergeBlockers?: []; scopedMergeBlockers?: [] };
  legacyDrain: { ownersHelpersSubtrees: 'drained'; transactionsAndStash: 'drained' };
}

export function mergeLockProtocolTransitionPath(storageDir: string): string {
  return path.join(storageDir, TRANSITION_FILE);
}

export function createMergeLockProtocolGate(input: {
  storageDir: string;
  explicitEnable: boolean;
  expectedVersion: string;
  components: Array<{ component: string; version: string }>;
  shutdownPreflight: { ready: boolean; checkedAt: string; expectedVersion: string; components: Array<{ component: string; version: string }>; blockers: unknown[]; preservedMergeHandoffs?: PreservedMergeHandoff[]; preservedPausedReworks?: PreservedPausedRework[] };
  runtimeActivation: { ready: boolean; checkedAt: string; inventoryPath: string; components: Array<{ component: string; version: string }>; blockers: unknown[]; mergeBlockers?: unknown[]; scopedMergeBlockers?: unknown[] };
  cutoverId: string;
  legacyFenceRelease: MergeLockProtocolGate['legacyFenceRelease'];
}): MergeLockProtocolGate {
  validateEnableInput(input);
  return {
    schemaVersion: 1, protocol: MERGE_LOCK_PROTOCOL, enabledAt: new Date().toISOString(), cutoverId: input.cutoverId,
    legacyFenceRelease: structuredClone(input.legacyFenceRelease),
    expectedVersion: input.expectedVersion,
    components: input.components.map((item) => ({ ...item })),
    shutdownPreflight: structuredClone(input.shutdownPreflight) as MergeLockProtocolGate['shutdownPreflight'],
    runtimeActivation: structuredClone(input.runtimeActivation) as MergeLockProtocolGate['runtimeActivation'],
    legacyDrain: { ownersHelpersSubtrees: 'drained', transactionsAndStash: 'drained' },
  };
}

export function writeMergeLockProtocolGate(storageDir: string, gate: MergeLockProtocolGate): void {
  fs.mkdirSync(storageDir, { recursive: true });
  const target = path.join(storageDir, GATE_FILE);
  const temp = `${target}.${process.pid}.${Date.now()}.${Math.random().toString(16).slice(2)}.tmp`;
  fs.writeFileSync(temp, `${JSON.stringify(gate, null, 2)}\n`, { flag: 'wx' });
  fs.renameSync(temp, target);
}

export function mergeLockProtocolStatus(storageDir: string): 'legacy' | 'split' | 'blocked' {
  try { if (fs.existsSync(mergeLockProtocolTransitionPath(storageDir))) return 'blocked'; } catch { return 'blocked'; }
  let exists = false;
  try { exists = fs.existsSync(path.join(storageDir, GATE_FILE)); } catch { return 'blocked'; }
  if (!exists) return 'legacy';
  return isMergeLockProtocolEnabled(storageDir) ? 'split' : 'blocked';
}

/** The split lock protocol is opt-in. A marker alone is insufficient: each
 * process must also opt in, so an old host remains on the old lock path. */
export function isMergeLockProtocolEnabled(storageDir: string): boolean {
  if (process.env.MESH_MERGE_LOCK_PROTOCOL !== MERGE_LOCK_PROTOCOL) return false;
  try {
    if (fs.existsSync(mergeLockProtocolTransitionPath(storageDir))) return false;
    const gate = JSON.parse(fs.readFileSync(path.join(storageDir, GATE_FILE), 'utf8')) as MergeLockProtocolGate;
    return gate.schemaVersion === 1 && gate.protocol === MERGE_LOCK_PROTOCOL &&
      !!gate.enabledAt && !!gate.expectedVersion && gate.shutdownPreflight?.ready === true &&
      gate.runtimeActivation?.ready === true && !gate.runtimeActivation.mergeBlockers?.length && !gate.runtimeActivation.scopedMergeBlockers?.length &&
      !!gate.shutdownPreflight?.checkedAt && !!gate.runtimeActivation?.checkedAt &&
      gate.shutdownPreflight.expectedVersion === gate.expectedVersion && Array.isArray(gate.shutdownPreflight.components) &&
      Array.isArray(gate.runtimeActivation.components) && !!gate.runtimeActivation.inventoryPath &&
      gate.legacyDrain?.ownersHelpersSubtrees === 'drained' &&
      gate.legacyDrain?.transactionsAndStash === 'drained' && Array.isArray(gate.components) &&
      hasValidLegacyFenceRelease(storageDir, gate) &&
      gate.components.length >= 2 && gate.components.every((item) => item.version === gate.expectedVersion) &&
      gate.shutdownPreflight.components.length === gate.components.length &&
      gate.shutdownPreflight.components.every((item, index) => item.component === gate.components[index].component && item.version === gate.expectedVersion) &&
      gate.runtimeActivation.components.length === gate.components.length &&
      gate.runtimeActivation.components.every((item, index) => item.component === gate.components[index].component && item.version === gate.expectedVersion);
  } catch { return false; }
}

export function hasValidLegacyFenceRelease(storageDir: string, gate: Partial<MergeLockProtocolGate>): boolean {
  const proof = gate.legacyFenceRelease;
  if (!gate.cutoverId || !proof || proof.cutoverId !== gate.cutoverId || !proof.ownerToken ||
      !/^[A-Za-z0-9-]{8,128}$/.test(proof.ownerToken) || !Number.isSafeInteger(proof.helperPid) || proof.helperPid <= 0 ||
      typeof proof.helperBirthId !== 'string' || !proof.helperBirthId || typeof proof.confirmedAt !== 'string' ||
      !Number.isFinite(Date.parse(proof.confirmedAt))) return false;
  const expectedLockPath = path.join(path.resolve(storageDir), 'merge.lock');
  const expectedChannel = `${expectedLockPath}.${proof.ownerToken}`;
  return path.resolve(proof.lockPath || '') === expectedLockPath && path.resolve(proof.channelPath || '') === expectedChannel;
}

/** Persist the cutover gate only from successful read-only reports. Callers
 * must gather both reports immediately before explicitly enabling the mode. */
export function enableMergeLockProtocol(input: {
  storageDir: string;
  explicitEnable: boolean;
  expectedVersion: string;
  components: Array<{ component: string; version: string }>;
  shutdownPreflight: { ready: boolean; checkedAt: string; expectedVersion: string; components: Array<{ component: string; version: string }>; blockers: unknown[] };
  runtimeActivation: { ready: boolean; checkedAt: string; inventoryPath: string; components: Array<{ component: string; version: string }>; blockers: unknown[]; mergeBlockers?: unknown[]; scopedMergeBlockers?: unknown[] };
  cutoverId: string;
  legacyFenceRelease: MergeLockProtocolGate['legacyFenceRelease'];
}): MergeLockProtocolGate {
  const gate = createMergeLockProtocolGate(input);
  const target = path.join(input.storageDir, GATE_FILE);
  if (fs.existsSync(target) || fs.existsSync(mergeLockProtocolTransitionPath(input.storageDir))) {
    throw new Error('Merge lock protocol gate or transition already exists; refusing to replace cutover evidence.');
  }
  writeMergeLockProtocolGate(input.storageDir, gate);
  return gate;
}

function validateEnableInput(input: {
  storageDir: string;
  explicitEnable: boolean;
  expectedVersion: string;
  components: Array<{ component: string; version: string }>;
  shutdownPreflight: { ready: boolean; checkedAt: string; expectedVersion: string; components: Array<{ component: string; version: string }>; blockers: unknown[] };
  runtimeActivation: { ready: boolean; checkedAt: string; inventoryPath: string; components: Array<{ component: string; version: string }>; blockers: unknown[]; mergeBlockers?: unknown[]; scopedMergeBlockers?: unknown[] };
  cutoverId: string;
  legacyFenceRelease: MergeLockProtocolGate['legacyFenceRelease'];
}): void {
  if (!input.explicitEnable) throw new Error('Merge lock protocol requires explicit enablement.');
  if (!input.shutdownPreflight.ready || input.shutdownPreflight.blockers.length ||
      !input.runtimeActivation.ready || input.runtimeActivation.blockers.length || input.runtimeActivation.mergeBlockers?.length ||
      input.runtimeActivation.scopedMergeBlockers?.length) {
    throw new Error('Merge lock protocol cannot be enabled until full shutdown preflight and runtime component verification are clear.');
  }
  if (!input.expectedVersion || input.components.length < 2 || input.components.some((item) => !item.component || item.version !== input.expectedVersion) ||
      new Set(input.components.map((item) => item.component)).size !== input.components.length) {
    throw new Error('Merge lock protocol requires a complete, consistent component version inventory.');
  }
  if (!hasValidLegacyFenceRelease(input.storageDir, { cutoverId: input.cutoverId, legacyFenceRelease: input.legacyFenceRelease })) {
    throw new Error('Merge lock protocol requires matching, complete legacy lock release evidence.');
  }
}
