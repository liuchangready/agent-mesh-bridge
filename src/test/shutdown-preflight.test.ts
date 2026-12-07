import { test } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { spawn, spawnSync, execFileSync } from 'node:child_process';
import { createMergeRecoveryCheck, inspectShutdownPreflight, inspectV2RuntimeActivation, loadShutdownPreflightSnapshot, prepareRuntimePreflightSnapshot } from '../bridge/shutdown-preflight';
import { writeReviewerBootstrapToken } from '../bridge/reviewer-bootstrap';
import { getProcessBirthId, probeProcessIdentity, setProcessBirthIdProvider } from '../bridge/platform';
import { MeshFileLock, meshRepositoryMergeLockPath, meshTargetMergeLockPath, resolveGitMergeLockIdentity } from '../bridge/mesh-file-lock';
import { windowsMeshMutexName } from '../bridge/windows-process-helper';
import { waitForWindowsMergeHostExit } from '../bridge/windows-merge-host';
import { enableMergeLockProtocol, isMergeLockProtocolEnabled, mergeLockProtocolStatus, mergeLockProtocolTransitionPath } from '../bridge/merge-lock-protocol';
import { enableTestMergeLockProtocol } from './merge-lock-fixture';
import { gitOutput, snapshotTaskWorktree } from '../bridge/git-worktree';
import type { DelegationThread } from '../bridge/types';
import { testWorkspace } from './workspace-fixture';
import { SessionOwnershipStore, nativeSessionNamespace } from '../bridge/session-ownership';
import { reserveWindowsProcessScope } from '../bridge/windows-job';

const mutableFs = require('node:fs') as typeof fs;
const cliPackageVersion: string = require('../../package.json').version;

const matchingVersions = [
  { component: 'extension-host', version: '1.2.36', source: 'test inventory' },
  { component: 'standalone-mcp', version: '1.2.36', source: 'test inventory' },
];

test('split lock protocol requires explicit enablement and both clear preflight reports', (t) => {
  const storage = fs.mkdtempSync(path.join(os.tmpdir(), 'merge-protocol-gate-'));
  const previous = process.env.MESH_MERGE_LOCK_PROTOCOL;
  t.after(() => { if (previous === undefined) delete process.env.MESH_MERGE_LOCK_PROTOCOL; else process.env.MESH_MERGE_LOCK_PROTOCOL = previous; fs.rmSync(storage, { recursive: true, force: true }); });
  const components = [{ component: 'extension-host', version: '1.2.37' }, { component: 'standalone-mcp', version: '1.2.37' }];
  const ready = { ready: true, checkedAt: new Date().toISOString(), blockers: [] as unknown[] };
  const shutdownReady = { ...ready, expectedVersion: '1.2.37', components };
  const runtimeReady = { ...ready, inventoryPath: path.join(storage, 'v2-runtime-components.json'), components };
  assert.throws(() => enableMergeLockProtocol({ storageDir: storage, explicitEnable: true, expectedVersion: '1.2.37', components,
    shutdownPreflight: { ...shutdownReady, ready: false }, runtimeActivation: runtimeReady } as any), /full shutdown preflight/);
  assert.throws(() => enableMergeLockProtocol({ storageDir: storage, explicitEnable: false, expectedVersion: '1.2.37', components,
    shutdownPreflight: shutdownReady, runtimeActivation: runtimeReady } as any), /explicit enablement/);
  assert.throws(() => enableMergeLockProtocol({ storageDir: storage, explicitEnable: true, expectedVersion: '1.2.37', components,
    shutdownPreflight: shutdownReady, runtimeActivation: { ...runtimeReady, scopedMergeBlockers: [{ code: 'REPOSITORY_LOCK_DOMAIN_QUARANTINED' }] } } as any), /full shutdown.*runtime/);
  assert.throws(() => enableMergeLockProtocol({ storageDir: storage, explicitEnable: true, expectedVersion: '1.2.37', components,
    shutdownPreflight: shutdownReady, runtimeActivation: runtimeReady } as any), /legacy lock release evidence/,
  'a test or other caller cannot manufacture a usable gate from ready reports alone');
  enableTestMergeLockProtocol({ storageDir: storage, explicitEnable: true, expectedVersion: '1.2.37', components,
    shutdownPreflight: shutdownReady, runtimeActivation: runtimeReady });
  delete process.env.MESH_MERGE_LOCK_PROTOCOL;
  assert.equal(mergeLockProtocolStatus(storage), 'blocked', 'a host without explicit opt-in is fenced after cutover');
  process.env.MESH_MERGE_LOCK_PROTOCOL = 'repo-ref-v1';
  assert.equal(mergeLockProtocolStatus(storage), 'split');
});

test('runtime split admission rejects legacy gates without a matching cutover release receipt', (t) => {
  const storage = fs.mkdtempSync(path.join(os.tmpdir(), 'merge-protocol-release-proof-'));
  const previous = process.env.MESH_MERGE_LOCK_PROTOCOL;
  process.env.MESH_MERGE_LOCK_PROTOCOL = 'repo-ref-v1';
  t.after(() => { if (previous === undefined) delete process.env.MESH_MERGE_LOCK_PROTOCOL; else process.env.MESH_MERGE_LOCK_PROTOCOL = previous; fs.rmSync(storage, { recursive: true, force: true }); });
  const components = [
    { component: 'extension-host', version: '1.2.37' }, { component: 'standalone-mcp', version: '1.2.37' },
  ];
  const base: any = {
    schemaVersion: 1, protocol: 'repo-ref-v1', enabledAt: new Date().toISOString(), expectedVersion: '1.2.37', components,
    shutdownPreflight: { ready: true, checkedAt: new Date().toISOString(), expectedVersion: '1.2.37', components, blockers: [] },
    runtimeActivation: { ready: true, checkedAt: new Date().toISOString(), inventoryPath: path.join(storage, 'v2-runtime-components.json'), components, blockers: [] },
    legacyDrain: { ownersHelpersSubtrees: 'drained', transactionsAndStash: 'drained' },
  };
  const lockPath = path.join(storage, 'merge.lock'); const ownerToken = '01234567-89ab-4cde-8123-456789abcdef';
  const validProof = { cutoverId: 'cutover-current', lockPath, ownerToken, helperPid: 12345, helperBirthId: 'exact-birth',
    channelPath: `${lockPath}.${ownerToken}`, confirmedAt: new Date().toISOString() };
  const invalidGates = [
    { ...base }, // Previous release may have written this ready-looking legacy gate.
    { ...base, cutoverId: 'cutover-current' }, // Missing release receipt.
    { ...base, cutoverId: 'cutover-current', legacyFenceRelease: { ...validProof, cutoverId: 'other-cutover' } },
    { ...base, cutoverId: 'cutover-current', legacyFenceRelease: { ...validProof, lockPath: path.join(storage, 'other.lock') } },
    { ...base, cutoverId: 'cutover-current', legacyFenceRelease: { ...validProof, channelPath: `${lockPath}.different-token` } },
    { ...base, cutoverId: 'cutover-current', legacyFenceRelease: { ...validProof, helperPid: undefined } },
  ];
  for (const gate of invalidGates) {
    fs.writeFileSync(path.join(storage, 'merge-lock-protocol.json'), JSON.stringify(gate));
    assert.equal(isMergeLockProtocolEnabled(storage), false, `invalid release receipt was accepted: ${JSON.stringify(gate.legacyFenceRelease)}`);
    assert.equal(mergeLockProtocolStatus(storage), 'blocked');
  }
});

function snapshotTree(root: string): Map<string, string> {
  const result = new Map<string, string>();
  const visit = (dir: string) => {
    for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
      const file = path.join(dir, entry.name);
      const relative = path.relative(root, file).replace(/\\/g, '/');
      result.set(relative, entry.isDirectory() ? '<dir>' : fs.readFileSync(file).toString('base64'));
      if (entry.isDirectory()) visit(file);
    }
  };
  visit(root);
  return result;
}

function startHeldNode(): ReturnType<typeof import('node:child_process').spawn> {
  const { spawn } = require('node:child_process');
  return spawn(process.execPath, ['-e', 'setInterval(()=>{}, 1000)'], { stdio: 'ignore', windowsHide: true });
}

async function stopChild(child: ReturnType<typeof startHeldNode>): Promise<void> {
  if (!child.pid || child.exitCode !== null || child.signalCode !== null) return;
  const closed = new Promise<void>((resolve) => child.once('close', () => resolve()));
  try { child.kill(); } catch {}
  await Promise.race([closed, new Promise<void>((resolve) => setTimeout(resolve, 5000))]);
}

function runPreflightCli(home: string, version = cliPackageVersion) {
  const entry = path.resolve(__dirname, '../../bin/agent-bridge-preflight.cjs');
  return spawnSync(process.execPath, [entry, '--component', `extension-host=${version}`], {
    encoding: 'utf8', windowsHide: true,
    env: { ...process.env, USERPROFILE: home, HOME: home },
  });
}

function runCutoverPreflightCli(home: string, version = cliPackageVersion) {
  const entry = path.resolve(__dirname, '../../bin/agent-bridge-preflight.cjs');
  return spawnSync(process.execPath, [entry, '--enable-merge-lock-protocol', '--component', `extension-host=${version}`], {
    encoding: 'utf8', windowsHide: true,
    env: { ...process.env, USERPROFILE: home, HOME: home },
  });
}

function runStartupPreflightCli(home: string) {
  const entry = path.resolve(__dirname, '../../bin/agent-bridge-preflight.cjs');
  return spawnSync(process.execPath, [entry, '--startup-admission'], {
    encoding: 'utf8', windowsHide: true,
    env: { ...process.env, USERPROFILE: home, HOME: home },
  });
}

test('shutdown preflight is read-only and reports paused, decisions, pending wake, unfinished work, and mixed hosts', () => {
  const storage = fs.mkdtempSync(path.join(os.tmpdir(), 'bridge-shutdown-preflight-'));
  try {
    const threadsDir = path.join(storage, 'threads');
    fs.mkdirSync(threadsDir);
    fs.writeFileSync(path.join(threadsDir, 'fixture.json'), JSON.stringify({ threadId: 'fixture', status: 'paused', execution: { version: 1 } }));
    const before = fs.readFileSync(path.join(threadsDir, 'fixture.json'));
    const snapshot = loadShutdownPreflightSnapshot(storage);
    const report = inspectShutdownPreflight({
      ...snapshot,
      expectedVersion: '1.2.36',
      components: [matchingVersions[0], { ...matchingVersions[1], version: '1.2.35' }],
    });
    assert.equal(report.ready, false);
    assert.ok(report.blockers.some((item) => item.code === 'PAUSED_TASK' && item.threadId === 'fixture'));
    assert.ok(report.blockers.some((item) => item.code === 'UNDELIVERED_TASK' && item.threadId === 'fixture'));
    assert.ok(report.blockers.some((item) => item.code === 'MIXED_HOST_VERSIONS'));
    assert.deepEqual(fs.readFileSync(path.join(threadsDir, 'fixture.json')), before);
    assert.deepEqual(fs.readdirSync(storage), ['threads'], 'inspection must not create coordination or registry directories');
  } finally { fs.rmSync(storage, { recursive: true, force: true }); }
});

test('shutdown preflight treats an active native merge-host receipt as an owner and validates its delivery identity', () => {
  const storage = fs.mkdtempSync(path.join(os.tmpdir(), 'bridge-native-merge-preflight-'));
  try {
    const lockPath = path.join(storage, 'merge.lock');
    const receiptPath = `${lockPath}.native-host.json`;
    const receipt = {
      version: 2,
      mutexName: windowsMeshMutexName(lockPath),
      token: 'lease-token',
      state: 'active',
      hostPid: 4242,
      hostBirthId: 'host-birth',
      jobName: 'Local\\AgentMeshMergeJob_fixture',
      updatedAt: new Date().toISOString(),
      run: {
        threadId: 'merge-fixture', runId: 'run-1', operationId: 'operation-1', generation: 3,
        deliveryTarget: { branch: 'main', ref: 'refs/heads/main', repositoryPath: path.resolve(storage, 'repo') },
      },
    };
    fs.writeFileSync(receiptPath, JSON.stringify(receipt));
    const snapshot = loadShutdownPreflightSnapshot(storage);
    const report = inspectShutdownPreflight({
      ...snapshot,
      expectedVersion: '1.2.36', components: matchingVersions,
      probe: (pid, birthId) => pid === 4242 && birthId === 'host-birth' ? 'alive' : 'unknown',
    });
    assert.ok(report.blockers.some((item) => item.code === 'PROCESS_STILL_ALIVE' && item.threadId === 'merge-fixture'));
    assert.deepEqual(JSON.parse(fs.readFileSync(receiptPath, 'utf8')), receipt, 'preflight must not mutate native host evidence');

    fs.writeFileSync(receiptPath, JSON.stringify({ ...receipt, run: { ...receipt.run, deliveryTarget: undefined } }));
    const invalid = loadShutdownPreflightSnapshot(storage);
    assert.ok(invalid.readErrors.some((error) => error.includes('native merge host receipt schema')));
  } finally { fs.rmSync(storage, { recursive: true, force: true }); }
});

test('Windows shutdown preflight accepts only the exact released native cleanup receipt and tombstone', { skip: process.platform !== 'win32' }, async (t) => {
  const storage = fs.mkdtempSync(path.join(os.tmpdir(), 'bridge-native-cleanup-preflight-'));
  const lockPath = path.join(storage, 'merge.lock');
  const lock = new MeshFileLock(lockPath);
  const threadId = 'preflight-cleanup-task'; const cleanupToken = 'preflight-cleanup-token';
  const identity = { threadId, cleanupToken, ownerPid: process.pid, ownerBirthId: getProcessBirthId(process.pid)!,
    storageDir: storage, tombstonePath: path.join(storage, 'deleted_tasks.log') };
  const manifest = { token: cleanupToken, stage: 'pending', retainResources: true, execution: { version: 2, operationId: 'cleanup-op', generation: 1 },
    thread: { threadId, worktree: { path: path.join(storage, 'worktree'), taskBranch: `mesh/task/${threadId}` } } };
  const putTombstone = (token = cleanupToken) => fs.writeFileSync(identity.tombstonePath,
    JSON.stringify({ threadId, cleanupToken: token, cleanupManifest: { ...manifest, token } }) + '\n');
  t.after(() => { lock.dispose(); fs.rmSync(storage, { recursive: true, force: true, maxRetries: 10, retryDelay: 100 }); });
  fs.mkdirSync(path.join(storage, 'threads'), { recursive: true });
  fs.writeFileSync(path.join(storage, 'delegation_threads.json'), '[]'); putTombstone();
  const release = await lock.acquireWindowsCleanupLock(identity); assert.ok(release);
  await lock.runWindowsCleanupChild(identity, process.execPath, ['-e', 'require("child_process").execFileSync(process.env.MESH_GIT_PATH || "git", ["--version"], {stdio:"ignore"})'],
    storage, path.join(storage, 'cleanup-launchers'));
  await release();
  const statePath = `${lockPath}.native-host.json`;
  const released = JSON.parse(fs.readFileSync(statePath, 'utf8'));
  const valid = loadShutdownPreflightSnapshot(storage);
  assert.equal(valid.readErrors.some(error => error.includes('native merge host')), false, JSON.stringify(valid.readErrors));
  assert.equal(valid.owners.some(owner => owner.source.includes('native cleanup host')), false);
  const packageRoot = path.resolve(__dirname, '../..');
  const version = cliPackageVersion;
  fs.writeFileSync(path.join(storage, 'v2-runtime-components.json'), JSON.stringify(runtimeInventory(packageRoot, version)));
  const components = [
    { component: 'extension-host', version, packageRoot, path: path.join(packageRoot, 'out', 'extension.js') },
    { component: 'standalone-mcp', version, packageRoot, path: path.join(packageRoot, 'bin', 'agent-bridge-mcp.cjs') },
  ];
  const releasedActivation = inspectV2RuntimeActivation({ ...valid, storageDir: storage, components });
  assert.equal(releasedActivation.ready, true, JSON.stringify(releasedActivation.blockers));

  const immutablePath = released.receiptPath as string;
  const immutableBytes = fs.readFileSync(immutablePath, 'utf8');
  const indexBytes = fs.readFileSync(statePath, 'utf8');
  const immutable = JSON.parse(immutableBytes);
  const indexedRelease = JSON.parse(indexBytes);
  const mergeIdentity = { threadId: 'cleanup-receipt-successor', runId: 'cleanup-receipt-successor-run', operationId: 'cleanup-receipt-successor-op', generation: 1,
    deliveryTarget: { branch: 'main', ref: 'refs/heads/main', repositoryPath: storage, checkoutPath: storage, baseCommit: 'c'.repeat(40) } };
  const expectNativeRefusal = async (acquire: (candidate: MeshFileLock) => Promise<unknown>) => {
    const candidate = new MeshFileLock(lockPath);
    try { await assert.rejects(acquire(candidate), /prior_(?:cleanup|merge)_host_receipt_unresolved|prior_cleanup_or_merge_receipt_unresolved|unconfirmed/i); }
    finally { candidate.dispose(); }
  };
  const missingIndexActive = { ...indexedRelease }; delete missingIndexActive.activeProcesses;
  const missingReceiptActive = { ...immutable }; delete missingReceiptActive.activeProcesses;
  const missingIndexProofActive = { ...indexedRelease, releaseProof: { ...indexedRelease.releaseProof } }; delete missingIndexProofActive.releaseProof.activeProcesses;
  const missingReceiptProofActive = { ...immutable, releaseProof: { ...immutable.releaseProof } }; delete missingReceiptProofActive.releaseProof.activeProcesses;
  const badReceiptPairs = [
    { index: indexedRelease, receipt: { ...immutable, mutexName: `${immutable.mutexName}-wrong` } },
    { index: indexedRelease, receipt: { ...immutable, activeProcesses: 1 } },
    { index: { ...indexedRelease, activeProcesses: 1 }, receipt: immutable },
    { index: missingIndexActive, receipt: immutable },
    { index: indexedRelease, receipt: missingReceiptActive },
    { index: missingIndexProofActive, receipt: immutable },
    { index: indexedRelease, receipt: missingReceiptProofActive },
    { index: indexedRelease, receipt: { ...immutable, releaseProof: { ...immutable.releaseProof, activeProcesses: 1 } } },
    { index: indexedRelease, receipt: { ...immutable, releaseProof: { ...immutable.releaseProof, launchers: [{ state: 'active' }] } } },
    { index: indexedRelease, receipt: { ...immutable, releaseProof: { ...immutable.releaseProof, launchers: immutable.releaseProof.launchers.map((launcher: any) => ({ ...launcher, state: 'active' })) } } },
    { index: indexedRelease, receipt: { ...immutable, releaseProof: { ...immutable.releaseProof, launchers: immutable.releaseProof.launchers.map((launcher: any) => ({ ...launcher, birthId: `${launcher.birthId}-mismatch` })) } } },
  ];
  for (const damaged of badReceiptPairs) {
    fs.writeFileSync(statePath, JSON.stringify(damaged.index));
    fs.writeFileSync(immutablePath, JSON.stringify(damaged.receipt));
    const damagedSnapshot = loadShutdownPreflightSnapshot(storage);
    assert.ok(damagedSnapshot.readErrors.some(error => error.includes('does not prove the matching host')),
      'read-only shutdown preflight rejects incomplete or mismatched launcher proof');
    const damagedActivation = inspectV2RuntimeActivation({ ...damagedSnapshot, storageDir: storage, components });
    assert.equal(damagedActivation.ready, false, JSON.stringify(damagedActivation.blockers));
    const damagedShutdown = inspectShutdownPreflight({ ...damagedSnapshot, expectedVersion: version, components: matchingVersions });
    assert.equal(damagedShutdown.ready, false, JSON.stringify(damagedShutdown.blockers));
    await expectNativeRefusal(candidate => candidate.acquire(undefined, undefined, 5_000, true, true, mergeIdentity));
    await expectNativeRefusal(candidate => candidate.acquireWindowsCleanupLock(identity));
  }
  fs.writeFileSync(immutablePath, immutableBytes);
  fs.writeFileSync(statePath, indexBytes);

  const legacyStorage = path.join(storage, 'legacy-receipt-fixture');
  fs.mkdirSync(path.join(legacyStorage, 'threads'), { recursive: true });
  fs.writeFileSync(path.join(legacyStorage, 'delegation_threads.json'), '[]');
  fs.writeFileSync(path.join(legacyStorage, 'v2-runtime-components.json'), JSON.stringify(runtimeInventory(packageRoot, version)));
  const legacyMergeLock = new MeshFileLock(path.join(legacyStorage, 'merge.lock'));
  const legacyIdentity = { threadId: 'preflight-legacy-merge', runId: 'legacy-run', operationId: 'legacy-op', generation: 1,
    deliveryTarget: { branch: 'main', ref: 'refs/heads/main', repositoryPath: legacyStorage, checkoutPath: legacyStorage, baseCommit: 'b'.repeat(40) } };
  const legacyRelease = await legacyMergeLock.acquire(undefined, undefined, 5_000, true, true, legacyIdentity); assert.ok(legacyRelease);
  assert.equal(await legacyMergeLock.releaseAndConfirm(legacyRelease), true);
  const legacyIndexPath = `${legacyMergeLock.lockPath}.native-host.json`;
  const legacyIndex = JSON.parse(fs.readFileSync(legacyIndexPath, 'utf8'));
  const legacyReceipt = JSON.parse(fs.readFileSync(legacyIndex.receiptPath, 'utf8'));
  delete legacyIndex.activeProcesses; delete legacyReceipt.activeProcesses;
  delete legacyIndex.releaseProof.launchers; delete legacyReceipt.releaseProof.launchers;
  fs.writeFileSync(legacyIndexPath, JSON.stringify(legacyIndex));
  fs.writeFileSync(legacyIndex.receiptPath, JSON.stringify(legacyReceipt));
  const oldReceiptSnapshot = loadShutdownPreflightSnapshot(legacyStorage);
  assert.equal(oldReceiptSnapshot.readErrors.length, 0, JSON.stringify(oldReceiptSnapshot.readErrors));
  assert.equal(fs.readFileSync(legacyIndex.receiptPath, 'utf8'), JSON.stringify(legacyReceipt), 'preflight reads old receipts without rewriting them');
  const oldReceiptActivation = inspectV2RuntimeActivation({ ...oldReceiptSnapshot, storageDir: legacyStorage, components });
  assert.equal(oldReceiptActivation.ready, true, JSON.stringify(oldReceiptActivation.blockers));
  const oldReceiptShutdown = inspectShutdownPreflight({ ...oldReceiptSnapshot, expectedVersion: version, components });
  assert.equal(oldReceiptShutdown.ready, true, JSON.stringify(oldReceiptShutdown.blockers));
  assert.equal(fs.readFileSync(legacyIndex.receiptPath, 'utf8'), JSON.stringify(legacyReceipt), 'preflight leaves the deployed receipt bytes unchanged');
  const successorIdentity = { ...legacyIdentity, threadId: 'preflight-legacy-merge-successor', runId: 'legacy-run-successor', operationId: 'legacy-op-successor' };
  const successorRelease = await legacyMergeLock.acquire(undefined, undefined, 5_000, true, true, successorIdentity);
  assert.ok(successorRelease, 'the current native merge host accepts the complete deployed v2 receipt as predecessor proof');
  assert.equal(await legacyMergeLock.releaseAndConfirm(successorRelease), true);
  assert.equal(fs.readFileSync(legacyIndex.receiptPath, 'utf8'), JSON.stringify(legacyReceipt), 'successor admission never rewrites the old immutable receipt');
  legacyMergeLock.dispose();

  fs.writeFileSync(statePath, JSON.stringify({ ...released, state: 'active', releaseProof: undefined }));
  const active = loadShutdownPreflightSnapshot(storage);
  assert.ok(active.owners.some(owner => owner.source.includes('native cleanup host')));

  fs.writeFileSync(statePath, JSON.stringify(released)); putTombstone('wrong-cleanup-token');
  const mismatch = loadShutdownPreflightSnapshot(storage);
  assert.ok(mismatch.readErrors.some(error => error.includes('exact durable tombstone')));

  putTombstone();
  fs.unlinkSync(path.join(`${lockPath}.native-receipts`, `${released.token}.json`));
  const missing = loadShutdownPreflightSnapshot(storage);
  assert.ok(missing.readErrors.some(error => error.includes('receipt is missing')));
});

test('Windows startup admission blocks a real cleanup host crash until exact cleanup release proof exists', { skip: process.platform !== 'win32' }, async (t) => {
  const storage = fs.mkdtempSync(path.join(os.tmpdir(), 'bridge-runtime-cleanup-host-loss-'));
  const lockPath = path.join(storage, 'merge.lock');
  const lock = new MeshFileLock(lockPath);
  const threadId = 'runtime-cleanup-host-loss'; const cleanupToken = 'runtime-cleanup-host-loss-token';
  const identity = { threadId, cleanupToken, ownerPid: process.pid, ownerBirthId: getProcessBirthId(process.pid)!,
    storageDir: storage, tombstonePath: path.join(storage, 'deleted_tasks.log') };
  const thread = { threadId, worktree: { path: path.join(storage, 'worktrees', threadId), taskBranch: `mesh/task/${threadId}` } };
  fs.mkdirSync(path.join(storage, 'threads'), { recursive: true });
  fs.writeFileSync(path.join(storage, 'delegation_threads.json'), '[]');
  fs.writeFileSync(path.join(storage, 'v2-runtime-components.json'), JSON.stringify(runtimeInventory(path.resolve(__dirname, '../..'), cliPackageVersion)));
  fs.writeFileSync(identity.tombstonePath, JSON.stringify({ threadId, cleanupToken, cleanupManifest: {
    token: cleanupToken, stage: 'pending', retainResources: true, execution: { version: 2, operationId: 'cleanup-op', generation: 1 }, thread,
  } }) + '\n');
  t.after(() => { lock.dispose(); fs.rmSync(storage, { recursive: true, force: true, maxRetries: 10, retryDelay: 100 }); });
  const release = await lock.acquireWindowsCleanupLock(identity); assert.ok(release);
  const activeLease = JSON.parse(fs.readFileSync(`${lockPath}.native-host.json`, 'utf8'));
  fs.unlinkSync(identity.tombstonePath);
  const killed = spawnSync('taskkill', ['/PID', String(activeLease.hostPid), '/F'], { windowsHide: true, encoding: 'utf8' });
  assert.equal(killed.status, 0, killed.stderr || killed.stdout);
  await waitForWindowsMergeHostExit(activeLease.hostPid, activeLease.hostBirthId, 10_000);
  const snapshot = loadShutdownPreflightSnapshot(storage);
  assert.equal(snapshot.readErrors.length, 0, JSON.stringify(snapshot.readErrors));
  assert.ok(snapshot.owners.some(owner => owner.source.includes('native cleanup host')));
  const packageRoot = path.resolve(__dirname, '../..');
  const components = [
    { component: 'extension-host', version: cliPackageVersion, packageRoot, path: path.join(packageRoot, 'out', 'extension.js') },
    { component: 'standalone-mcp', version: cliPackageVersion, packageRoot, path: path.join(packageRoot, 'bin', 'agent-bridge-mcp.cjs') },
  ];
  const activation = inspectV2RuntimeActivation({ ...snapshot, storageDir: storage, components });
  assert.equal(activation.ready, false);
  assert.ok(activation.blockers.some(item => item.code === 'NATIVE_CLEANUP_LEASE_UNCONFIRMED' && item.threadId === threadId),
    JSON.stringify(activation.blockers));
  const shutdown = inspectShutdownPreflight({ ...snapshot, expectedVersion: cliPackageVersion, components: matchingVersions });
  assert.equal(shutdown.ready, false);
  assert.ok(shutdown.blockers.some(item => item.code === 'NATIVE_CLEANUP_LEASE_UNCONFIRMED' && item.threadId === threadId),
    JSON.stringify(shutdown.blockers));
  assert.equal(fs.existsSync(identity.tombstonePath), false, 'this regression removes the tombstone to isolate native lease blocking');
  assert.equal(JSON.parse(fs.readFileSync(`${lockPath}.native-host.json`, 'utf8')).state, 'active');
  lock.dispose();
});

test('shutdown preflight discovers scoped repo/ref lock owners and blocks an unconfirmed helper', () => {
  const storage = fs.mkdtempSync(path.join(os.tmpdir(), 'bridge-scoped-merge-preflight-'));
  try {
    const lockPath = path.join(storage, 'merge-locks', 'target', 'repo-ref.lock');
    fs.mkdirSync(path.dirname(lockPath), { recursive: true });
    const token = 'scoped-lock-token';
    const channel = `${lockPath}.${token}`;
    fs.writeFileSync(`${lockPath}.owner.json`, JSON.stringify({ token, pid: 4242, birthId: 'owner-birth', helperPid: 4343, helperBirthId: 'helper-birth', threadId: 'scoped-task' }));
    fs.writeFileSync(`${channel}.helper-pid`, '4343');
    fs.writeFileSync(`${channel}.helper-birth`, 'helper-birth');
    const snapshot = loadShutdownPreflightSnapshot(storage);
    const report = inspectShutdownPreflight({ ...snapshot, storageDir: storage, tasks: [], expectedVersion: cliPackageVersion,
      components: matchingVersions, probe: (pid) => pid === 4343 ? 'alive' : 'exited' });
    assert.ok(report.blockers.some((item) => item.code === 'MERGE_HELPER_STILL_ALIVE' && item.threadId === 'scoped-task'));
    assert.ok(snapshot.owners.some((owner) => owner.helperChannelPath === channel));
  } finally { fs.rmSync(storage, { recursive: true, force: true }); }
});

test('shutdown preflight identifies wait decision, pending wake, live terminal subtree, and unknown process identity', () => {
  const base = { threadId: 'sample', status: 'completed', createdAt: '', updatedAt: '', rounds: [], summary: {} } as any;
  const tasks = [
    { ...base, threadId: 'decision', status: 'wait_decision' },
    { ...base, threadId: 'wake', reviewWake: { round: 1, attempts: 1, lastAttemptAt: '', lastError: '', autoRetryAt: new Date().toISOString() } },
    { ...base, threadId: 'live', execution: { version: 2, run: {
      id: 'run-live', state: 'stopping', step: 'merge', owner: { pid: 10, birthId: 'owner' },
      child: { pid: 11, birthId: 'child' }, subtrees: [{ root: { pid: 11, birthId: 'child' }, descendants: [{ pid: 12, birthId: 'grandchild' }] }],
    } } },
    { ...base, threadId: 'unknown', execution: { version: 2, run: { id: 'run-unknown', state: 'stopping', step: 'develop', owner: { pid: 13 } } } },
  ];
  const report = inspectShutdownPreflight({
    tasks,
    expectedVersion: '1.2.36',
    components: matchingVersions,
    probe: (pid) => pid === 10 || pid === 11 || pid === 12 ? 'alive' : 'unknown',
  });
  assert.ok(report.blockers.some((item) => item.code === 'WAITING_FOR_DECISION'));
  assert.ok(report.blockers.some((item) => item.code === 'PENDING_WAKE'));
  assert.ok(report.blockers.some((item) => item.code === 'PROCESS_STILL_ALIVE' && item.threadId === 'live'));
  assert.ok(report.blockers.some((item) => item.code === 'PROCESS_IDENTITY_UNVERIFIED' && item.threadId === 'unknown'));
  assert.ok(report.blockers.some((item) => item.code === 'RUN_RECORD_REMAINS' && item.threadId === 'live'));
});

test('shutdown preflight consumes tombstones and blocks unknown deleted spawn/run evidence', () => {
  const storage = fs.mkdtempSync(path.join(os.tmpdir(), 'bridge-shutdown-tombstone-'));
  try {
    const threadId = 'deleted_unknown_spawn';
    const threadsDir = path.join(storage, 'threads');
    fs.mkdirSync(threadsDir, { recursive: true });
    const stale = { threadId, status: 'queued', execution: { version: 2, next: { phase: 'develop', round: 1 } } };
    fs.writeFileSync(path.join(threadsDir, `${threadId}.json`), JSON.stringify(stale));
    fs.writeFileSync(path.join(storage, 'delegation_threads.json'), JSON.stringify([stale]));
    fs.writeFileSync(path.join(storage, 'deleted_tasks.log'), JSON.stringify({
      threadId, cleanupToken: 'delete-token', cleanupManifest: {
        token: 'delete-token', stage: 'pending', retainResources: true,
        execution: { version: 2, operationId: 'unknown-op', generation: 4, run: {
          id: 'unknown-spawn-run', owner: { pid: 99_999_991 }, state: 'stopping', step: 'spawning',
          spawnIntentAt: new Date().toISOString(), unconfirmed: true,
        } },
      },
    }) + '\n');
    const snapshot = loadShutdownPreflightSnapshot(storage);
    assert.deepEqual(snapshot.tasks, [], 'a tombstoned task cannot reenter active task inspection');
    const report = inspectShutdownPreflight({ ...snapshot, expectedVersion: '1.2.36', components: matchingVersions });
    assert.equal(report.ready, false);
    assert.ok(report.blockers.some((item) => item.code === 'DELETED_RUN_PROTECTED' && item.threadId === threadId));
    assert.ok(report.blockers.some((item) => item.code === 'DELETED_RESOURCES_RETAINED' && item.threadId === threadId));
    assert.ok(!report.blockers.some((item) => item.code === 'PREFLIGHT_READ_ERROR'));
  } finally { fs.rmSync(storage, { recursive: true, force: true }); }
});

test('startup preflight does not treat a scoped run receipt as deleted-run cleanup proof', () => {
  const storage = fs.mkdtempSync(path.join(os.tmpdir(), 'bridge-scoped-preflight-'));
  try {
    const threadId = 'deleted_scoped_run';
    fs.mkdirSync(path.join(storage, 'threads'), { recursive: true });
    const scope = { backend: 'windows-job', id: 'bridge-job-00000000-0000-4000-8000-000000000001',
      prefix: path.join(storage, 'bridge-job-00000000-0000-4000-8000-000000000001'),
      threadId, runId: 'scoped-run', operationId: 'scoped-op', generation: 3,
      launchId: 'launch-1', scopeId: 'bridge-job-00000000-0000-4000-8000-000000000001' };
    const tombstone = { threadId, cleanupToken: 'scoped-delete-token', cleanupManifest: {
      token: 'scoped-delete-token', stage: 'pending', retainResources: true,
      execution: { version: 2, operationId: 'scoped-op', generation: 3, run: {
        id: 'scoped-run', owner: { pid: 424242, birthId: 'owner-birth' }, state: 'stopping',
        step: 'spawning', processScopes: [scope],
      } },
    } };
    fs.writeFileSync(path.join(storage, 'deleted_tasks.log'), JSON.stringify(tombstone) + '\n');
    const before = snapshotTree(storage);
    const snapshot = loadShutdownPreflightSnapshot(storage);
    const report = inspectShutdownPreflight({ ...snapshot, storageDir: storage, expectedVersion: '1.2.36', components: matchingVersions, probe: () => 'exited' });
    assert.equal(report.ready, false);
    assert.ok(report.blockers.some(item => item.code === 'DELETED_RUN_PROTECTED' && item.threadId === threadId));
    assert.deepEqual(snapshotTree(storage), before, 'startup admission remains read-only');
  } finally { fs.rmSync(storage, { recursive: true, force: true }); }
});

test('shutdown preflight fails closed when component version evidence is missing', () => {
  const report = inspectShutdownPreflight({ tasks: [], expectedVersion: '1.2.36', components: [] });
  assert.equal(report.ready, false);
  assert.deepEqual(report.blockers.map((item) => item.evidence).sort(), [
    'extension-host version is missing or ambiguous.',
    'standalone-mcp version is missing or ambiguous.',
  ]);
});

test('shutdown preflight reports old pending wake, bootstrap credential, and Bridge lease files', () => {
  const storage = fs.mkdtempSync(path.join(os.tmpdir(), 'bridge-shutdown-coordination-'));
  try {
    fs.mkdirSync(path.join(storage, 'threads'));
    fs.writeFileSync(path.join(storage, 'delegation_threads.json'), '[]');
    const pending = path.join(storage, 'wakes', 'caller', 'pending'); fs.mkdirSync(pending, { recursive: true });
    fs.writeFileSync(path.join(pending, 'review.json'), '{}');
    fs.mkdirSync(path.join(storage, 'bootstrap'));
    fs.writeFileSync(path.join(storage, 'bootstrap', 'thread.json'), '{}');
    fs.mkdirSync(path.join(storage, 'native-sessions'));
    fs.writeFileSync(path.join(storage, 'native-sessions', 'session.json'), JSON.stringify({ pid: 23 }));
    const report = inspectShutdownPreflight({
      ...loadShutdownPreflightSnapshot(storage), expectedVersion: '1.2.36', components: matchingVersions,
      probe: () => 'unknown',
    });
    assert.ok(report.blockers.some((item) => item.code === 'LEGACY_COORDINATION_REMAINS' && item.evidence.includes('wakes/caller/pending/review.json')));
    assert.ok(report.blockers.some((item) => item.code === 'LEGACY_COORDINATION_REMAINS' && item.evidence.includes('bootstrap/thread.json')));
    assert.ok(!report.blockers.some((item) => item.evidence.includes('native-sessions/session.json')),
      'startup preflight no longer scans native session files');
  } finally { fs.rmSync(storage, { recursive: true, force: true }); }
});

test('standalone shutdown preflight accepts a fresh ledger and still requires host version evidence', () => {
  const isolatedHome = fs.mkdtempSync(path.join(os.tmpdir(), 'bridge-preflight-cli-'));
  const entry = path.resolve(__dirname, '../../bin/agent-bridge-preflight.cjs');
  try {
    const result = spawnSync(process.execPath, [entry], {
      encoding: 'utf8', windowsHide: true,
      env: { ...process.env, USERPROFILE: isolatedHome, HOME: isolatedHome },
    });
    assert.equal(result.status, 2, result.stdout || result.stderr);
    const report = JSON.parse(result.stdout);
    assert.deepEqual(report.blockers.map((item: any) => item.evidence), ['extension-host version is missing or ambiguous.']);
    const verified = runPreflightCli(isolatedHome);
    assert.equal(verified.status, 0, verified.stdout || verified.stderr);
    assert.equal(fs.readdirSync(isolatedHome).length, 0, 'preflight must not create Bridge state under the inspected home');
  } finally { fs.rmSync(isolatedHome, { recursive: true, force: true }); }
});

test('preflight still reports a missing or damaged ledger when task evidence exists', (t) => {
  const storage = fs.mkdtempSync(path.join(os.tmpdir(), 'bridge-preflight-ledger-evidence-'));
  t.after(() => fs.rmSync(storage, { recursive: true, force: true }));
  const threads = path.join(storage, 'threads');
  const aggregate = path.join(storage, 'delegation_threads.json');
  fs.writeFileSync(aggregate, JSON.stringify([{ threadId: 'retained' }]));
  const incompleteLedger = loadShutdownPreflightSnapshot(storage).readErrors;
  assert.ok(incompleteLedger.some(error => error.startsWith('threads/: ENOENT')));
  assert.ok(incompleteLedger.some(error => error.includes('retained has no matching per-thread record')));

  fs.unlinkSync(aggregate);
  fs.mkdirSync(threads);
  const task = path.join(threads, 'retained.json');
  fs.writeFileSync(task, JSON.stringify({ threadId: 'retained' }));
  assert.ok(prepareRuntimePreflightSnapshot(storage).readErrors.some(error => error.startsWith('delegation_threads.json: ENOENT')));
  assert.equal(fs.existsSync(aggregate), false);

  fs.unlinkSync(task);
  fs.writeFileSync(aggregate, '{');
  assert.ok(prepareRuntimePreflightSnapshot(storage).readErrors.some(error => error.startsWith('delegation_threads.json:')));
  assert.equal(fs.readFileSync(aggregate, 'utf8'), '{');

  fs.unlinkSync(aggregate);
  fs.mkdirSync(path.join(storage, 'tasks', 'thread_20261127_000000_aaaa'), { recursive: true });
  assert.ok(prepareRuntimePreflightSnapshot(storage).readErrors.some(error => error.startsWith('delegation_threads.json: ENOENT')));
  assert.equal(fs.existsSync(aggregate), false);
});

test('runtime startup initializes an empty ledger when the configured task root contains another installation’s artifacts', (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'bridge-startup-shared-task-root-'));
  t.after(() => fs.rmSync(root, { recursive: true, force: true }));
  const storage = path.join(root, 'bridge-home');
  const sharedRoot = path.join(root, 'shared-tasks');
  const oldTask = path.join(sharedRoot, 'thread_20261126_000000_aaaa');
  fs.mkdirSync(oldTask, { recursive: true });
  fs.writeFileSync(path.join(oldTask, 'worker.log'), 'previous installation');
  const before = snapshotTree(sharedRoot);
  fs.mkdirSync(storage);
  fs.writeFileSync(path.join(storage, 'bridge-policy.json'), JSON.stringify({ taskDataRoot: sharedRoot }));

  assert.deepEqual(loadShutdownPreflightSnapshot(storage).readErrors, []);
  assert.deepEqual(fs.readdirSync(storage), ['bridge-policy.json']);
  const initialized = prepareRuntimePreflightSnapshot(storage);
  assert.deepEqual(initialized.readErrors, []);
  assert.deepEqual(initialized.tasks, []);
  assert.equal(initialized.emptyLedgerNeedsInitialization, false);
  assert.equal(fs.readFileSync(path.join(storage, 'delegation_threads.json'), 'utf8'), '[]');
  assert.deepEqual(fs.readdirSync(path.join(storage, 'threads')), []);
  assert.deepEqual(snapshotTree(sharedRoot), before);

  const afterInitialization = snapshotTree(storage);
  assert.deepEqual(prepareRuntimePreflightSnapshot(storage), initialized);
  assert.deepEqual(snapshotTree(storage), afterInitialization);
});

test('standalone preflight CLI blocks an exited lock owner while its exact merge helper is alive', async () => {
  const home = fs.mkdtempSync(path.join(os.tmpdir(), 'bridge-preflight-merge-helper-'));
  const storage = path.join(home, '.agent-mesh-bridge');
  fs.mkdirSync(path.join(storage, 'threads'), { recursive: true });
  fs.writeFileSync(path.join(storage, 'delegation_threads.json'), '[]');
  const ownerProcess = startHeldNode();
  const ownerPid = ownerProcess.pid!;
  const ownerBirthId = getProcessBirthId(ownerPid)!;
  await stopChild(ownerProcess);
  const helper = startHeldNode();
  const helperPid = helper.pid!;
  const helperBirthId = getProcessBirthId(helperPid)!;
  const token = '12345678-1234-4123-8123-123456789abc';
  const channel = path.join(storage, `merge.lock.${token}`);
  fs.writeFileSync(`${channel}.helper-pid`, String(helperPid));
  fs.writeFileSync(`${channel}.helper-birth`, helperBirthId);
  fs.writeFileSync(path.join(storage, 'merge.lock.owner.json'), JSON.stringify({
    token, pid: ownerPid, birthId: ownerBirthId, helperPid, helperBirthId, acquiredAt: Date.now(),
  }));
  try {
    const before = snapshotTree(storage);
    const result = runPreflightCli(home);
    assert.equal(result.status, 2, result.stdout || result.stderr);
    const report = JSON.parse(result.stdout);
    assert.equal(report.ready, false);
    assert.ok(report.blockers.some((item: any) => item.code === 'MERGE_HELPER_STILL_ALIVE' &&
      item.evidence.includes(`${helperPid}/${helperBirthId}`)));
    assert.deepEqual(snapshotTree(storage), before, 'preflight must not alter lock evidence or bridge files');
  } finally {
    await stopChild(helper);
    fs.rmSync(home, { recursive: true, force: true });
  }
});

test('standalone preflight blocks unpublished helper channels, missing helper birth IDs and retained validation child ACKs', async () => {
  const home = fs.mkdtempSync(path.join(os.tmpdir(), 'bridge-preflight-orphan-helper-'));
  const storage = path.join(home, '.agent-mesh-bridge');
  fs.mkdirSync(path.join(storage, 'threads'), { recursive: true });
  fs.writeFileSync(path.join(storage, 'delegation_threads.json'), '[]');
  const helper = startHeldNode();
  const child = startHeldNode();
  const helperPid = helper.pid!;
  const helperBirthId = getProcessBirthId(helperPid)!;
  const childPid = child.pid!;
  const token = 'abcdefab-cdef-4abc-8def-abcdefabcdef';
  const channel = path.join(storage, `merge.lock.${token}`);
  // The helper channel has no published owner. A child ACK remains after a
  // helper crash; because the ACK schema has no birthId, it is a blocker even
  // when a separate process currently proves the PID is alive.
  fs.writeFileSync(`${channel}.helper-pid`, String(helperPid));
  fs.writeFileSync(`${channel}.helper-birth`, helperBirthId);
  fs.writeFileSync(`${channel}.child.${childPid}`, 'tracked');
  const secondToken = 'bbbbbbbb-cccc-4ddd-8eee-ffffffffffff';
  const secondChannel = path.join(storage, `merge.lock.${secondToken}`);
  fs.writeFileSync(`${secondChannel}.helper-pid`, String(helperPid));
  fs.writeFileSync(path.join(storage, `merge.lock.${secondToken}.mutex-helper.ps1`), '# unpublished launch helper');
  const thirdToken = 'cccccccc-dddd-4eee-8fff-000000000001';
  fs.writeFileSync(path.join(storage, `merge.lock.owner.json.${process.pid}.${thirdToken}.tmp`), '{"incomplete":');
  try {
    const result = runPreflightCli(home);
    assert.equal(result.status, 2, result.stdout || result.stderr);
    const report = JSON.parse(result.stdout);
    assert.equal(report.ready, false);
    assert.ok(report.blockers.some((item: any) => item.code === 'MERGE_LOCK_CHILD_UNVERIFIED' && item.evidence.includes(String(childPid))));
    assert.ok(report.blockers.some((item: any) => item.code === 'MERGE_HELPER_STILL_ALIVE'));
    assert.ok(report.blockers.some((item: any) => item.code === 'MERGE_HELPER_IDENTITY_UNVERIFIED'),
      'helper channel without a birth ID must fail closed');
  } finally {
    await Promise.all([stopChild(helper), stopChild(child)]);
    fs.rmSync(home, { recursive: true, force: true });
  }
});

test('standalone preflight blocks the real MeshFileLock helper before owner publication', { skip: process.platform === 'win32' }, async () => {
  const home = fs.mkdtempSync(path.join(os.tmpdir(), 'bridge-preflight-real-helper-'));
  const storage = path.join(home, '.agent-mesh-bridge');
  fs.mkdirSync(path.join(storage, 'threads'), { recursive: true });
  fs.writeFileSync(path.join(storage, 'delegation_threads.json'), '[]');
  const lock = new MeshFileLock(path.join(storage, 'merge.lock'));
  const originalRename = mutableFs.renameSync;
  const ownerFile = `${lock.lockPath}.owner.json`;
  let reportResult: ReturnType<typeof runPreflightCli> | undefined;
  mutableFs.renameSync = function (source: fs.PathLike, destination: fs.PathLike, ...args: any[]) {
    if (!reportResult && String(destination) === ownerFile) {
      // The real helper already owns the OS lock, but the atomic owner rename
      // has not happened. Run the production CLI inside that exact window.
      reportResult = runPreflightCli(home);
    }
    return (originalRename as any).call(mutableFs, source, destination, ...args);
  };
  let release: (() => void) | undefined;
  try {
    release = await lock.acquire();
    assert.ok(release);
    assert.ok(reportResult, 'hook observed the real owner-publication window');
    assert.equal(reportResult!.status, 2, reportResult!.stdout || reportResult!.stderr);
    const report = JSON.parse(reportResult!.stdout);
    assert.equal(report.ready, false);
    assert.ok(report.blockers.some((item: any) => item.code === 'MERGE_HELPER_STILL_ALIVE'));
  } finally {
    mutableFs.renameSync = originalRename;
    if (release) await lock.releaseAndConfirm(release);
    fs.rmSync(home, { recursive: true, force: true });
  }
});

test('standalone preflight blocks a released helper channel that still records a validation child', async () => {
  const home = fs.mkdtempSync(path.join(os.tmpdir(), 'bridge-preflight-helper-child-'));
  const storage = path.join(home, '.agent-mesh-bridge');
  fs.mkdirSync(path.join(storage, 'threads'), { recursive: true });
  fs.writeFileSync(path.join(storage, 'delegation_threads.json'), '[]');
  const owner = startHeldNode();
  const helper = startHeldNode();
  const child = startHeldNode();
  const ownerPid = owner.pid!; const ownerBirthId = getProcessBirthId(ownerPid)!;
  const helperPid = helper.pid!; const helperBirthId = getProcessBirthId(helperPid)!;
  const childPid = child.pid!;
  await Promise.all([stopChild(owner), stopChild(helper)]);
  const token = 'dddddddd-eeee-4fff-8000-111111111111';
  const channel = path.join(storage, `merge.lock.${token}`);
  fs.writeFileSync(`${channel}.helper-pid`, String(helperPid));
  fs.writeFileSync(`${channel}.helper-birth`, helperBirthId);
  fs.writeFileSync(`${channel}.released`, `${helperPid}:${helperBirthId}`);
  fs.writeFileSync(`${channel}.child.${childPid}`, 'tracked');
  fs.writeFileSync(path.join(storage, 'merge.lock.owner.json'), JSON.stringify({ token, pid: ownerPid, birthId: ownerBirthId,
    helperPid, helperBirthId, acquiredAt: Date.now() }));
  try {
    const result = runPreflightCli(home);
    assert.equal(result.status, 2, result.stdout || result.stderr);
    const report = JSON.parse(result.stdout);
    assert.equal(report.ready, false);
    assert.ok(report.blockers.some((item: any) => item.code === 'MERGE_LOCK_CHILD_UNVERIFIED' && item.evidence.includes(String(childPid))));
  } finally {
    await stopChild(child);
    fs.rmSync(home, { recursive: true, force: true });
  }
});

test('preflight treats a reused PID as the exited recorded helper only with its exact release acknowledgement', async () => {
  const home = fs.mkdtempSync(path.join(os.tmpdir(), 'bridge-preflight-pid-reuse-'));
  const storage = path.join(home, '.agent-mesh-bridge');
  fs.mkdirSync(path.join(storage, 'threads'), { recursive: true });
  fs.writeFileSync(path.join(storage, 'delegation_threads.json'), '[]');
  const oldOwner = startHeldNode();
  const oldOwnerPid = oldOwner.pid!;
  const oldOwnerBirthId = getProcessBirthId(oldOwnerPid)!;
  await stopChild(oldOwner);
  const reusedPid = process.pid;
  const actualBirthId = getProcessBirthId(reusedPid)!;
  const oldHelperBirthId = `${actualBirthId}0`;
  assert.notEqual(oldHelperBirthId, actualBirthId);
  assert.equal(probeProcessIdentity(reusedPid, oldHelperBirthId), 'exited', 'the PID is live but belongs to another process instance');
  const token = 'eeeeeeee-ffff-4000-8111-222222222222';
  const channel = path.join(storage, `merge.lock.${token}`);
  fs.writeFileSync(`${channel}.helper-pid`, String(reusedPid));
  fs.writeFileSync(`${channel}.helper-birth`, oldHelperBirthId);
  fs.writeFileSync(`${channel}.released`, `${reusedPid}:${oldHelperBirthId}`);
  fs.writeFileSync(path.join(storage, 'merge.lock.owner.json'), JSON.stringify({ token, pid: oldOwnerPid, birthId: oldOwnerBirthId,
    helperPid: reusedPid, helperBirthId: oldHelperBirthId, acquiredAt: Date.now() }));
  try {
    const result = runPreflightCli(home);
    assert.equal(result.status, 0, result.stdout || result.stderr);
    const report = JSON.parse(result.stdout);
    assert.equal(report.ready, true);
    assert.deepEqual(report.blockers, []);
  } finally { fs.rmSync(home, { recursive: true, force: true }); }
});

test('standalone preflight sees a real task-local bootstrap credential on terminal v1 history and is byte-read-only', () => {
  const home = fs.mkdtempSync(path.join(os.tmpdir(), 'bridge-preflight-task-bootstrap-'));
  const storage = path.join(home, '.agent-mesh-bridge');
  const threads = path.join(storage, 'threads');
  const artifactDir = path.join(storage, 'tasks', 'terminal-v1');
  fs.mkdirSync(threads, { recursive: true });
  fs.writeFileSync(path.join(storage, 'delegation_threads.json'), '[]');
  const task = {
    threadId: 'terminal-v1', status: 'completed', reviewFlow: 'dedicated', artifactDir,
    createdAt: new Date().toISOString(), updatedAt: new Date().toISOString(), execution: { version: 1 },
    rounds: [], summary: {},
  };
  fs.writeFileSync(path.join(threads, `${task.threadId}.json`), JSON.stringify(task));
  assert.equal(writeReviewerBootstrapToken({ threadId: task.threadId, token: 'fresh-bootstrap-token', agent: 'codex', createdAt: new Date().toISOString() }, storage, artifactDir), true);
  try {
    const before = snapshotTree(storage);
    const result = runPreflightCli(home);
    assert.equal(result.status, 2, result.stdout || result.stderr);
    const report = JSON.parse(result.stdout);
    assert.equal(report.ready, false);
    assert.ok(report.blockers.some((item: any) => item.code === 'LEGACY_COORDINATION_REMAINS' &&
      item.evidence.includes('tasks/terminal-v1/bootstrap/terminal-v1.json')));
    assert.deepEqual(snapshotTree(storage), before, 'preflight must preserve bytes, paths, and token files');
  } finally { fs.rmSync(home, { recursive: true, force: true }); }
});

test('preflight blocks terminal rows that retain in-flight rounds, unanswered decisions, or Git recovery transactions', () => {
  const storage = fs.mkdtempSync(path.join(os.tmpdir(), 'bridge-preflight-recovery-'));
  try {
    fs.mkdirSync(path.join(storage, 'threads'), { recursive: true });
    fs.mkdirSync(path.join(storage, 'merge-transactions'));
    fs.writeFileSync(path.join(storage, 'delegation_threads.json'), JSON.stringify([{ threadId: 'terminal-live-round' }]));
    fs.writeFileSync(path.join(storage, 'merge-transactions', 'terminal-live-round.json'), JSON.stringify({
      threadId: 'terminal-live-round', phase: 'stash_cleanup_started', stashCleanupPending: true,
    }));
    fs.writeFileSync(path.join(storage, 'threads', 'terminal-live-round.json'), JSON.stringify({
      threadId: 'terminal-live-round', status: 'completed', rounds: [{ round: 4, type: 'review', status: 'running' }],
      decision: { id: 'decision-live', phase: 'review' }, execution: { version: 1 }, summary: {},
    }));
    const snapshot = loadShutdownPreflightSnapshot(storage);
    const report = inspectShutdownPreflight({ ...snapshot, expectedVersion: '1.2.36', components: matchingVersions });
    assert.ok(report.blockers.some((item) => item.code === 'IN_FLIGHT_ROUND'));
    assert.ok(report.blockers.some((item) => item.code === 'PENDING_DECISION'));
    assert.ok(report.blockers.some((item) => item.code === 'GIT_RECOVERY_PENDING'));
  } finally { fs.rmSync(storage, { recursive: true, force: true }); }
});

test('standalone preflight has a green, read-only CLI path when all required evidence is clean', () => {
  const home = fs.mkdtempSync(path.join(os.tmpdir(), 'bridge-preflight-green-'));
  const storage = path.join(home, '.agent-mesh-bridge');
  fs.mkdirSync(path.join(storage, 'threads'), { recursive: true });
  fs.writeFileSync(path.join(storage, 'delegation_threads.json'), '[]');
  try {
    const before = snapshotTree(storage);
    const result = runPreflightCli(home);
    assert.equal(result.status, 0, result.stdout || result.stderr);
    const report = JSON.parse(result.stdout);
    assert.equal(report.ready, true);
    assert.deepEqual(report.blockers, []);
    assert.deepEqual(snapshotTree(storage), before, 'green preflight is also read-only');
  } finally { fs.rmSync(home, { recursive: true, force: true }); }
});

function makeQueuedMergeHandoffs(home: string, storage: string) {
  const repo = path.join(home, 'repo');
  fs.mkdirSync(repo);
  const git = (...args: string[]) => gitOutput(repo, args, storage);
  git('init', '-b', 'main');
  git('-c', 'user.name=Cutover Test', '-c', 'user.email=cutover@example.test', 'commit', '--allow-empty', '-m', 'Base');
  const baseCommit = git('rev-parse', 'HEAD');
  const commonDir = path.join(repo, '.git');
  const targetRef = 'refs/heads/main';
  const at = new Date().toISOString();
  const createTask = (threadId: string): DelegationThread => {
    const taskBranch = `mesh/task/${threadId}`;
    const checkout = path.join(home, threadId);
    git('worktree', 'add', '-b', taskBranch, checkout, baseCommit);
    fs.writeFileSync(path.join(checkout, `${threadId}.txt`), 'Reviewed change\n');
    const worktree = {
      path: checkout, mainPath: repo, repositoryPath: repo, commonDir, targetRef, taskBranch, baseCommit, mergePending: true,
      deliveryTarget: { branch: 'main', ref: targetRef, repositoryPath: repo, baseCommit },
    };
    const approvedSnapshot = snapshotTaskWorktree(worktree);
    git('update-ref', `refs/mesh/candidates/${threadId}`, approvedSnapshot.commit);
    const reviewerSessionId = `reviewer-${threadId}`;
    return {
      threadId, title: threadId, initiatorAgent: 'codex', targetAgent: 'claude_code', status: 'queued', queuePhase: 'merge',
      currentRound: 2, createdAt: at, updatedAt: at, reviewFlow: 'dedicated', receiverSessionId: `worker-${threadId}`,
      reviewBootstrap: { phase: 'confirmed', attempts: 1 }, reviewerSessionId, callerSessionId: reviewerSessionId, reviewerSessionCaptured: true,
      workspace: testWorkspace(checkout),
      rounds: [
        { round: 1, type: 'initial', prompt: 'Develop', status: 'completed', timestamp: at, durationMs: 1 },
        { round: 2, type: 'approval', prompt: 'Approved', status: 'completed', timestamp: at, durationMs: 0 },
      ],
      summary: { lastPromptSnippet: 'Approved', lastOutputSnippet: 'Approved', totalDurationMs: 1 },
      execution: {
        version: 2, phase: 'merge', revision: 10, operationId: `merge_${threadId}`, round: 1, generation: 3,
        attempt: 0, autoRetriesUsed: 0, budget: { limitMs: 7_200_000, spentActiveMs: 0, maxAutoRetries: 2 },
        queue: { reason: 'merge_lock', enteredAt: at }, next: { phase: 'merge', round: 1, sourceRunId: `review-run-${threadId}` },
      },
      worktree: { ...worktree, approvedSnapshot, approvedCommit: approvedSnapshot.commit,
        integration: { phase: 'waiting', sourceCommit: approvedSnapshot.commit, updatedAt: at } },
    };
  };
  const tasks = ['thread_queued_merge_a', 'thread_queued_merge_b'].map(createTask);
  for (const task of tasks) {
    fs.writeFileSync(path.join(storage, 'threads', `${task.threadId}.json`), JSON.stringify(task));
  }
  return { tasks, git, baseCommit, targetRef };
}

test('actual cutover CLI rechecks under the legacy lock and preserves two approved handoffs for the same target', async () => {
  const { home, storage, version, entry } = makeCutoverHome('bridge-preflight-cutover-cli-');
  const { tasks, git, baseCommit, targetRef } = makeQueuedMergeHandoffs(home, storage);
  const oldThreads = snapshotTree(path.join(storage, 'threads'));
  const regularPreflight = runPreflightCli(home);
  assert.equal(regularPreflight.status, 2);
  assert.ok(JSON.parse(regularPreflight.stdout).blockers.some((item: any) => item.code === 'UNDELIVERED_APPROVAL'));
  const oldLock = new MeshFileLock(path.join(storage, 'merge.lock'));
  const release = await oldLock.acquire();
  assert.ok(release);
  try {
    const child = require('node:child_process').spawn(process.execPath,
      [entry, '--enable-merge-lock-protocol', '--component', `extension-host=${version}`], {
        stdio: ['ignore', 'pipe', 'pipe'], windowsHide: true,
        env: { ...process.env, USERPROFILE: home, HOME: home },
      });
    let stdout = ''; let stderr = '';
    child.stdout.on('data', (chunk: Buffer) => { stdout += chunk.toString(); });
    child.stderr.on('data', (chunk: Buffer) => { stderr += chunk.toString(); });
    const deadline = Date.now() + 15_000;
    while (Date.now() < deadline && !fs.readdirSync(storage).some((name) => /^merge\.lock\.[A-Za-z0-9-]+\.started$/.test(name))) {
      await new Promise((resolve) => setTimeout(resolve, 20));
    }
    assert.ok(fs.readdirSync(storage).some((name) => /^merge\.lock\.[A-Za-z0-9-]+\.started$/.test(name)), 'CLI entered the old lock helper and is serialized behind the held v1 lock');
    assert.equal(fs.existsSync(path.join(storage, 'merge-lock-protocol.json')), false, 'gate cannot appear from a pre-lock snapshot');
    assert.equal(await oldLock.releaseAndConfirm(release), true);
    const exitCode = await new Promise<number>((resolve, reject) => {
      child.once('error', reject); child.once('close', (code: number | null) => resolve(code ?? -1));
    });
    assert.equal(exitCode, 0, stderr || stdout);
    const gate = JSON.parse(fs.readFileSync(path.join(storage, 'merge-lock-protocol.json'), 'utf8'));
    assert.equal(gate.shutdownPreflight.ready, true);
    assert.equal(gate.runtimeActivation.ready, true);
    assert.ok(gate.shutdownPreflight.checkedAt);
    assert.ok(gate.runtimeActivation.checkedAt);
    assert.equal(gate.shutdownPreflight.expectedVersion, version);
    assert.equal(gate.runtimeActivation.inventoryPath, path.join(storage, 'v2-runtime-components.json'));
    assert.deepEqual(gate.components, [
      { component: 'standalone-mcp', version }, { component: 'extension-host', version },
    ]);
    assert.equal(gate.shutdownPreflight.components.length, 2);
    const { preservedMergeHandoffs } = gate.shutdownPreflight;
    assert.equal(preservedMergeHandoffs.length, 2);
    for (const task of tasks) {
      const handoff = preservedMergeHandoffs.find((item: any) => item.threadId === task.threadId);
      assert.equal(handoff.approvedCommit, task.worktree!.approvedCommit);
      assert.equal(handoff.operationId, task.execution!.operationId);
      assert.equal(handoff.generation, task.execution!.generation);
      assert.equal(handoff.round, task.execution!.next!.round);
      assert.equal(handoff.sourceRunId, task.execution!.next!.sourceRunId);
      assert.equal(handoff.targetRef, targetRef);
      assert.equal(git('show-ref', '--verify', '--hash', `refs/mesh/candidates/${task.threadId}`), handoff.approvedCommit);
    }
    assert.deepEqual(snapshotTree(path.join(storage, 'threads')), oldThreads);
    assert.equal(git('show-ref', '--verify', '--hash', targetRef), baseCommit, 'the cutover does not land approved commits');
    assert.equal(gate.runtimeActivation.components.length, 2);
    assert.equal(gate.legacyDrain.ownersHelpersSubtrees, 'drained');
    assert.equal(gate.legacyDrain.transactionsAndStash, 'drained');
    assert.ok(gate.legacyFenceRelease?.helperPid && gate.legacyFenceRelease?.helperBirthId);
    assert.equal(fs.existsSync(mergeLockProtocolTransitionPath(storage)), false, 'the blocked transition marker is removed only after a confirmed old-helper release');
  } finally {
    if (release) await oldLock.releaseAndConfirm(release).catch(() => false);
    oldLock.dispose();
    fs.rmSync(home, { recursive: true, force: true });
  }
});

function makeCutoverHome(prefix: string) {
  const home = fs.mkdtempSync(path.join(os.tmpdir(), prefix));
  const storage = path.join(home, '.agent-mesh-bridge');
  const packageRoot = path.resolve(__dirname, '../..');
  const version = JSON.parse(fs.readFileSync(path.join(packageRoot, 'package.json'), 'utf8')).version;
  fs.mkdirSync(path.join(storage, 'threads'), { recursive: true });
  fs.writeFileSync(path.join(storage, 'delegation_threads.json'), '[]');
  fs.writeFileSync(path.join(storage, 'v2-runtime-components.json'), JSON.stringify(runtimeInventory(packageRoot, version)));
  return { home, storage, packageRoot, version, entry: path.resolve(__dirname, '../../bin/agent-bridge-preflight.cjs') };
}

test('lock cutover preserves the paused accepted rework only with its exact reviewer exit and session bindings', (t) => {
  const { home, storage, version } = makeCutoverHome('bridge-cutover-paused-rework-');
  t.after(() => fs.rmSync(home, { recursive: true, force: true }));
  const { tasks: [task] } = makeQueuedMergeHandoffs(home, storage);
  const pausedAt = new Date().toISOString();
  const interruption = { kind: 'paused' as const, at: pausedAt, reason: 'Operator pause', by: 'user' };
  task.status = 'paused';
  task.queuePhase = undefined;
  task.interruption = interruption;
  task.artifactDir = path.join(home, 'artifacts');
  task.receiverSessionCaptured = true;
  task.rounds[1] = { ...task.rounds[1], type: 'rework', status: 'paused', interruption };
  Object.assign(task.execution!, { phase: 'review', next: undefined, queue: undefined, operationId: 'review-before-pause' });
  for (const name of ['approvedCommit', 'approvedSnapshot', 'integration'] as const) delete task.worktree![name];
  const ownership = new SessionOwnershipStore(storage);
  for (const role of ['developer', 'reviewer'] as const) {
    const agent = role === 'developer' ? task.targetAgent : task.initiatorAgent;
    const sessionId = role === 'developer' ? task.receiverSessionId! : task.reviewerSessionId!;
    const assignment = { namespace: nativeSessionNamespace(agent), sessionEpoch: 1 };
    task.nativeSessionAssignments = { ...task.nativeSessionAssignments, [role]: assignment };
    assert.equal(ownership.claim({ ...assignment, agent, sessionId, role, threadId: task.threadId }).ok, true);
  }
  const scope = reserveWindowsProcessScope(path.join(task.artifactDir, 'worker_log'), {
    threadId: task.threadId, operationId: task.execution!.operationId, generation: task.execution!.generation,
    runId: 'reviewer-run', launchId: 'launch',
  });
  const pid = 45678;
  const birthId = '123456';
  fs.writeFileSync(scope.prefix + '.bound', JSON.stringify({ ...scope, pid, birthId }));
  fs.writeFileSync(scope.prefix + '.gate', 'allow');
  const receipt = { ...scope, gate: 'closed', activeProcesses: 0, result: 'exited', receiptSource: 'windows-job-helper-v1',
    completedAt: pausedAt, launcherPid: pid, launcherBirthId: birthId };
  const file = scope.prefix + '.done';
  fs.writeFileSync(file, JSON.stringify(receipt));
  const before = structuredClone(task);
  const components = ['extension-host', 'standalone-mcp'].map(component => ({ component, version }));
  const inspect = (probe: () => 'exited' | 'alive', mergeLockCutover = true) =>
    inspectShutdownPreflight({ tasks: [task], storageDir: storage, expectedVersion: version, components, mergeLockCutover, probe });
  const report = inspect(() => 'exited');
  assert.equal(report.ready, true, JSON.stringify(report.blockers));
  assert.equal(report.preservedPausedReworks?.[0]?.round, 2);
  assert.equal(report.preservedPausedReworks?.[0]?.reviewerRunId, 'reviewer-run');
  assert.deepEqual(task, before);
  assert.equal(inspect(() => 'alive').ready, false);
  assert.equal(inspect(() => 'exited', false).ready, false);
  fs.writeFileSync(file, JSON.stringify({ ...receipt, runId: 'other-run' }));
  assert.ok(inspect(() => 'exited').blockers.some(b => b.code === 'PAUSED_REWORK_UNVERIFIED'));
});

test('merge lock cutover rejects unproven or already-started queued merges', (t) => {
  const { home, storage, version } = makeCutoverHome('bridge-preflight-queued-merge-');
  t.after(() => fs.rmSync(home, { recursive: true, force: true }));
  const { tasks: [task], git, baseCommit } = makeQueuedMergeHandoffs(home, storage);
  const inspect = (candidate: DelegationThread, extra: Partial<Parameters<typeof inspectShutdownPreflight>[0]> = {}) =>
    inspectShutdownPreflight({ tasks: [candidate], storageDir: storage, expectedVersion: version,
      components: matchingVersions.map((component) => ({ ...component, version })), mergeLockCutover: true, ...extra });

  assert.equal(inspect(task).ready, true);
  const assertBlocked = (candidate: DelegationThread, code: string, extra?: Partial<Parameters<typeof inspectShutdownPreflight>[0]>) => {
    const report = inspect(candidate, extra);
    assert.equal(report.ready, false, code);
    assert.deepEqual(report.preservedMergeHandoffs, []);
    assert.ok(report.blockers.some((item) => item.threadId === task.threadId && item.code === code), JSON.stringify(report.blockers));
  };
  const changed = (mutate: (candidate: DelegationThread) => void) => {
    const candidate = structuredClone(task);
    mutate(candidate);
    return candidate;
  };
  assertBlocked(changed((candidate) => { candidate.execution!.version = 1; }), 'LEGACY_TASK_NOT_DRAINED');
  assertBlocked(changed((candidate) => { candidate.execution!.attempt = 1; }), 'PENDING_RETRY_OR_QUEUE');
  assertBlocked(changed((candidate) => { candidate.execution!.next!.round++; }), 'PENDING_HANDOFF');
  assertBlocked(changed((candidate) => { candidate.worktree!.integration!.landingRecoveryPending = true; }), 'UNDELIVERED_APPROVAL');
  assertBlocked(changed((candidate) => { candidate.worktree!.deliveryTarget = undefined; }), 'QUEUED_MERGE_HANDOFF_UNVERIFIED');
  assertBlocked(changed((candidate) => {
    const target = candidate.worktree!.deliveryTarget!;
    target.branch = 'Main';
    target.ref = 'refs/heads/Main';
  }), 'QUEUED_MERGE_HANDOFF_UNVERIFIED');
  assertBlocked(changed((candidate) => { candidate.worktree!.approvedSnapshot!.tree = 'a'.repeat(40); }), 'QUEUED_MERGE_HANDOFF_UNVERIFIED');
  assertBlocked(task, 'PROCESS_STILL_ALIVE', {
    owners: [{ source: `executions/${task.threadId}.json`, threadId: task.threadId, pid: 1234, birthId: 'alive-owner' }],
    probe: () => 'alive',
  });
  assertBlocked(task, 'GIT_RECOVERY_PENDING', {
    pendingMergeTransactions: [{ threadId: task.threadId, path: `merge-transactions/${task.threadId}.json`, phase: 'stash_created' }],
  });
  git('update-ref', `refs/mesh/candidates/${task.threadId}`, baseCommit);
  assertBlocked(task, 'QUEUED_MERGE_HANDOFF_UNVERIFIED');
});

function spawnCutover(home: string, hookFile?: string) {
  const { spawn } = require('node:child_process') as typeof import('node:child_process');
  const fixture = path.join(home, '.agent-mesh-bridge');
  const version = JSON.parse(fs.readFileSync(path.resolve(__dirname, '../../package.json'), 'utf8')).version;
  const entry = path.resolve(__dirname, '../../bin/agent-bridge-preflight.cjs');
  const env: NodeJS.ProcessEnv = { ...process.env, USERPROFILE: home, HOME: home };
  if (hookFile) env.NODE_OPTIONS = `${env.NODE_OPTIONS || ''} --require="${hookFile.replace(/\\/g, '/')}"`.trim();
  const child = spawn(process.execPath, [entry, '--enable-merge-lock-protocol', '--component', `extension-host=${version}`], {
    stdio: ['ignore', 'pipe', 'pipe'], windowsHide: true, env,
  });
  let stdout = ''; let stderr = '';
  child.stdout.on('data', (chunk: Buffer) => { stdout += chunk.toString(); });
  child.stderr.on('data', (chunk: Buffer) => { stderr += chunk.toString(); });
  const closed = new Promise<{ code: number | null; signal: NodeJS.Signals | null }>((resolve) =>
    child.once('close', (code, signal) => resolve({ code, signal })));
  return { child, closed, stdout: () => stdout, stderr: () => stderr, storage: fixture };
}

function writeReleaseConfirmHook(home: string, mode: 'false' | 'interrupt' | 'pause-confirmed'): { hookFile: string; entered: string; proceed: string } {
  const hookFile = path.join(home, 'release-hook.cjs');
  const entered = path.join(home, 'release-hook-entered');
  const proceed = path.join(home, 'release-hook-proceed');
  const lockModule = path.resolve(__dirname, '../bridge/mesh-file-lock.js');
  const script = `const fs=require('node:fs');const{MeshFileLock}=require(${JSON.stringify(lockModule)});const original=MeshFileLock.prototype.releaseAndConfirm;` +
    `MeshFileLock.prototype.releaseAndConfirm=async function(release,timeout){if(!this.lockPath.endsWith('merge.lock'))return original.call(this,release,timeout);` +
    (mode === 'false'
      ? `const evidence=this.getActiveHelperEvidence();release();const probe=require(${JSON.stringify(path.resolve(__dirname, '../bridge/platform.js'))}).probeProcessIdentity;const deadline=Date.now()+10000;while(evidence&&probe(evidence.pid,evidence.birthId)==='alive'&&Date.now()<deadline)await new Promise(r=>setTimeout(r,20));if(!evidence||probe(evidence.pid,evidence.birthId)!=='exited')throw Error('test helper did not exit exactly');fs.writeFileSync(evidence.channelPath+'.helper-pid',String(evidence.pid));fs.writeFileSync(evidence.channelPath+'.helper-birth',String(evidence.birthId));const prefix=require('node:path').basename(evidence.channelPath)+'.';for(const name of fs.readdirSync(require('node:path').dirname(evidence.channelPath))){if(name.startsWith(prefix)&&name!==prefix+'helper-pid'&&name!==prefix+'helper-birth')fs.unlinkSync(require('node:path').join(require('node:path').dirname(evidence.channelPath),name));}fs.writeFileSync(${JSON.stringify(entered)},JSON.stringify(evidence));return false;`
      : mode === 'interrupt'
        ? `fs.writeFileSync(${JSON.stringify(entered)},'before-release');await new Promise(()=>{});`
        : `const result=await original.call(this,release,timeout);fs.writeFileSync(${JSON.stringify(entered)},'confirmed');while(!fs.existsSync(${JSON.stringify(proceed)}))await new Promise(r=>setTimeout(r,10));return result;`) +
    `};`;
  fs.writeFileSync(hookFile, script);
  return { hookFile, entered, proceed };
}

async function waitForFile(file: string, child?: ReturnType<typeof import('node:child_process').spawn>, timeoutMs = 20_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!fs.existsSync(file) && Date.now() < deadline && (!child || child.exitCode === null && child.signalCode === null)) {
    await new Promise((resolve) => setTimeout(resolve, 20));
  }
  assert.equal(fs.existsSync(file), true, `timed out waiting for ${file}${child ? `; child exit=${child.exitCode}/${child.signalCode}` : ''}`);
}

test('cutover CLI release acknowledgement loss leaves a blocked transition and can recover after exact helper exit', async (t) => {
  const { home, storage } = makeCutoverHome('bridge-cutover-release-loss-');
  const hook = writeReleaseConfirmHook(home, 'false');
  const first = spawnCutover(home, hook.hookFile);
  t.after(() => { fs.rmSync(home, { recursive: true, force: true }); });
  const firstExit = await first.closed;
  assert.equal(firstExit.code, 2, first.stderr() || first.stdout());
  assert.match(first.stderr(), /blocked transition record was preserved/);
  assert.equal(fs.existsSync(path.join(storage, 'merge-lock-protocol.json')), false);
  const transition = JSON.parse(fs.readFileSync(mergeLockProtocolTransitionPath(storage), 'utf8'));
  assert.equal(transition.phase, 'fence_held');
  const firstHelper = transition.legacyFenceHelpers[0];
  assert.ok(firstHelper.pid && firstHelper.birthId && firstHelper.channelPath);
  assert.equal(mergeLockProtocolStatus(storage), 'blocked');
  process.env.MESH_MERGE_LOCK_PROTOCOL = 'repo-ref-v1';
  assert.equal(isMergeLockProtocolEnabled(storage), false, 'an opt-in process cannot treat a pending cutover as enabled');
  delete process.env.MESH_MERGE_LOCK_PROTOCOL;

  const recovery = spawnCutover(home);
  const recoveryExit = await recovery.closed;
  assert.equal(recoveryExit.code, 0, recovery.stderr() || recovery.stdout());
  const gate = JSON.parse(fs.readFileSync(path.join(storage, 'merge-lock-protocol.json'), 'utf8'));
  assert.equal(gate.cutoverId, transition.cutoverId);
  assert.ok(gate.legacyFenceRelease.confirmedAt);
  assert.equal(fs.existsSync(mergeLockProtocolTransitionPath(storage)), false);
});

test('two consecutive lost release acknowledgements retain both exact helper proofs and the third CLI recovers', async (t) => {
  const { home, storage } = makeCutoverHome('bridge-cutover-two-release-losses-');
  const hook = writeReleaseConfirmHook(home, 'false');
  t.after(() => { fs.rmSync(home, { recursive: true, force: true }); });
  const channels: string[] = [];
  for (let attempt = 0; attempt < 2; attempt++) {
    try { fs.unlinkSync(hook.entered); } catch {}
    const cli = spawnCutover(home, hook.hookFile);
    const exit = await cli.closed;
    assert.equal(exit.code, 2, cli.stderr() || cli.stdout());
    const evidence = JSON.parse(fs.readFileSync(hook.entered, 'utf8'));
    const channelPath = evidence.channelPath;
    channels.push(channelPath);
    assert.equal(fs.existsSync(`${channelPath}.helper-pid`), true);
    assert.equal(fs.existsSync(`${channelPath}.helper-birth`), true);
    assert.equal(fs.existsSync(`${channelPath}.released`), false, 'fault injection leaves no release acknowledgement');
    assert.equal(fs.readdirSync(path.dirname(channelPath)).some((name) => name.startsWith(`${path.basename(channelPath)}.child.`)), false);
    const transition = JSON.parse(fs.readFileSync(mergeLockProtocolTransitionPath(storage), 'utf8'));
    assert.equal(transition.legacyFenceHelpers.length, attempt + 1, 'each failed process preserves all predecessor helper identities');
    if (attempt === 1) {
      assert.equal(fs.existsSync(`${channels[0]}.helper-pid`), false, 'the second recovery removes only the exact exited first helper channel');
      assert.equal(fs.existsSync(`${channels[0]}.helper-birth`), false);
      assert.equal(fs.existsSync(`${channels[1]}.helper-pid`), true, 'the current helper channel remains for the next recovery');
    }
  }
  const recovery = spawnCutover(home);
  const exit = await recovery.closed;
  assert.equal(exit.code, 0, recovery.stderr() || recovery.stdout());
  assert.equal(fs.existsSync(mergeLockProtocolTransitionPath(storage)), false);
  assert.equal(fs.existsSync(path.join(storage, 'merge-lock-protocol.json')), true);
  for (const channel of channels) {
    assert.equal(fs.existsSync(`${channel}.helper-pid`), false);
    assert.equal(fs.existsSync(`${channel}.helper-birth`), false);
  }
});

test('interrupted cutover remains fail-closed and a later process recovers it', async (t) => {
  const { home, storage } = makeCutoverHome('bridge-cutover-interrupted-');
  const hook = writeReleaseConfirmHook(home, 'interrupt');
  const first = spawnCutover(home, hook.hookFile);
  t.after(() => { fs.rmSync(home, { recursive: true, force: true }); });
  await waitForFile(hook.entered, first.child);
  const transition = JSON.parse(fs.readFileSync(mergeLockProtocolTransitionPath(storage), 'utf8'));
  assert.equal(transition.phase, 'fence_held');
  first.child.kill();
  await first.closed;
  assert.equal(fs.existsSync(path.join(storage, 'merge-lock-protocol.json')), false);
  assert.equal(mergeLockProtocolStatus(storage), 'blocked');
  const recovery = spawnCutover(home);
  const recovered = await recovery.closed;
  assert.equal(recovered.code, 0, recovery.stderr() || recovery.stdout());
  assert.equal(fs.existsSync(mergeLockProtocolTransitionPath(storage)), false);
  assert.ok(JSON.parse(fs.readFileSync(path.join(storage, 'merge-lock-protocol.json'), 'utf8')).legacyFenceRelease.confirmedAt);
});

test('concurrent cutover enablement cannot replace or activate another process transition evidence', async (t) => {
  const { home, storage } = makeCutoverHome('bridge-cutover-concurrent-');
  const hook = writeReleaseConfirmHook(home, 'pause-confirmed');
  const first = spawnCutover(home, hook.hookFile);
  t.after(() => { fs.writeFileSync(hook.proceed, 'cleanup'); fs.rmSync(home, { recursive: true, force: true }); });
  await waitForFile(hook.entered, first.child);
  const transitionPath = mergeLockProtocolTransitionPath(storage);
  const before = fs.readFileSync(transitionPath, 'utf8');
  const second = spawnCutover(home);
  const secondExit = await second.closed;
  assert.equal(secondExit.code, 2);
  assert.match(second.stderr(), /already in progress or unresolved/);
  assert.equal(fs.readFileSync(transitionPath, 'utf8'), before, 'the contender cannot replace first-process cutover evidence');
  assert.equal(fs.existsSync(path.join(storage, 'merge-lock-protocol.json')), false, 'gate stays unavailable until the original transition completes');
  fs.writeFileSync(hook.proceed, 'continue');
  const firstExit = await first.closed;
  assert.equal(firstExit.code, 0, first.stderr() || first.stdout());
  assert.equal(fs.existsSync(transitionPath), false);
  const gate = JSON.parse(fs.readFileSync(path.join(storage, 'merge-lock-protocol.json'), 'utf8'));
  assert.equal(gate.cutoverId, JSON.parse(before).cutoverId);
});

function runtimeInventory(packageRoot: string, version: string): any {
  return {
    schemaVersion: 1,
    cutoverApproved: true,
    components: [
      { component: 'extension-host', version, packageRoot,
        path: path.join(packageRoot, 'out', 'extension.js'), completeProcessInventory: true, previousProcesses: [] },
      { component: 'standalone-mcp', version, packageRoot,
        path: path.join(packageRoot, 'bin', 'agent-bridge-mcp.cjs'), completeProcessInventory: true, previousProcesses: [] },
    ],
  };
}

test('Windows startup admission rechecks failed process probes without ignoring an unverified old host', { skip: process.platform !== 'win32' }, (t) => {
  const storage = fs.mkdtempSync(path.join(os.tmpdir(), 'bridge-startup-probe-'));
  const packageRoot = path.resolve(__dirname, '../..');
  const inventory = runtimeInventory(packageRoot, cliPackageVersion);
  const pid = 21920;
  const birthId = '134399779291972241';
  inventory.components[0].previousProcesses.push({ pid, birthId, version: cliPackageVersion, path: inventory.components[0].path });
  fs.mkdirSync(path.join(storage, 'threads'));
  fs.writeFileSync(path.join(storage, 'delegation_threads.json'), '[]');
  fs.writeFileSync(path.join(storage, 'v2-runtime-components.json'), JSON.stringify(inventory));
  const snapshot = loadShutdownPreflightSnapshot(storage);
  const originalKill = process.kill.bind(process);
  let signalErrors: Array<string | undefined> = [];
  let observedBirthId: string | undefined;
  t.mock.method(process, 'kill', (candidate: number, signal?: NodeJS.Signals | number) => {
    if (candidate !== pid || signal !== 0) return originalKill(candidate, signal);
    const code = signalErrors.shift();
    if (code) throw Object.assign(new Error(code), { code });
    return true;
  });
  setProcessBirthIdProvider(candidate => candidate === pid ? observedBirthId : undefined);
  try {
    const cases = [
      { name: 'exits before creation time can be read', signals: [undefined, 'ESRCH'] },
      { name: 'PID is reused and signal access is denied', signals: ['EPERM'], observedBirthId: '134400000000000000' },
      { name: 'same host is alive and signal access is denied', signals: ['EPERM'], observedBirthId: birthId, blocker: 'RUNTIME_OLD_PROCESS_ALIVE' },
      { name: 'signal access and identity are both unavailable', signals: ['EPERM', 'EPERM'], blocker: 'RUNTIME_PROCESS_IDENTITY_UNVERIFIED' },
      { name: 'PID is still present and identity cannot be read', signals: [undefined, undefined], blocker: 'RUNTIME_PROCESS_IDENTITY_UNVERIFIED' },
    ];
    for (const scenario of cases) {
      signalErrors = [...scenario.signals];
      observedBirthId = scenario.observedBirthId;
      const report = inspectV2RuntimeActivation({ ...snapshot, storageDir: storage, components: inventory.components });
      assert.deepEqual(report.blockers.map(item => item.code), scenario.blocker ? [scenario.blocker] : [], scenario.name);
      assert.equal(report.ready, !scenario.blocker, scenario.name);
    }
  } finally {
    setProcessBirthIdProvider(undefined);
    fs.rmSync(storage, { recursive: true, force: true });
  }
});

test('runtime activation admits valid v2 recovery but requires exact component path/version and exited old process evidence', async () => {
  const home = fs.mkdtempSync(path.join(os.tmpdir(), 'bridge-runtime-activation-'));
  const storage = path.join(home, '.agent-mesh-bridge');
  const packageRoot = path.resolve(__dirname, '../..');
  const version = JSON.parse(fs.readFileSync(path.join(packageRoot, 'package.json'), 'utf8')).version;
  fs.mkdirSync(path.join(storage, 'threads'), { recursive: true });
  fs.writeFileSync(path.join(storage, 'delegation_threads.json'), '[]');
  const components = [
    { component: 'extension-host', version, packageRoot, path: path.join(packageRoot, 'out', 'extension.js') },
    { component: 'standalone-mcp', version, packageRoot, path: path.join(packageRoot, 'bin', 'agent-bridge-mcp.cjs') },
  ];
  const writeInventory = (value: unknown) => fs.writeFileSync(path.join(storage, 'v2-runtime-components.json'), JSON.stringify(value));
  try {
    const missing = inspectV2RuntimeActivation({ ...loadShutdownPreflightSnapshot(storage), storageDir: storage, components });
    assert.equal(missing.ready, false);
    assert.ok(missing.blockers.some((item) => item.code === 'RUNTIME_COMPONENT_INVENTORY_UNVERIFIED'));

    writeInventory(runtimeInventory(packageRoot, version));
    const mergeLockPath = path.join(storage, 'merge.lock');
    fs.writeFileSync(`${mergeLockPath}.native-host.json`, JSON.stringify({
      version: 2,
      mutexName: windowsMeshMutexName(mergeLockPath),
      token: 'unresolved-native-token',
      state: 'active',
      hostPid: 4242,
      hostBirthId: 'exited-native-host-birth',
      jobName: 'Local\\AgentMeshMergeJob_orphan',
      updatedAt: new Date().toISOString(),
      run: {
        threadId: 'orphaned-native-merge', runId: 'run-native-merge', operationId: 'operation-native-merge', generation: 2,
        deliveryTarget: { branch: 'main', ref: 'refs/heads/main', repositoryPath: packageRoot },
      },
    }));
    const unresolvedNativeLease = inspectV2RuntimeActivation({
      ...loadShutdownPreflightSnapshot(storage), storageDir: storage, components,
      probe: (pid, birthId) => pid === 4242 && birthId === 'exited-native-host-birth' ? 'exited' : 'unknown',
    });
    assert.equal(unresolvedNativeLease.ready, true, 'the native lease alone does not block general v2 startup');
    assert.deepEqual(unresolvedNativeLease.blockers, []);
    assert.ok(unresolvedNativeLease.mergeBlockers.some((item) => item.code === 'NATIVE_MERGE_LEASE_UNCONFIRMED' && item.threadId === 'orphaned-native-merge'));
    const checkMergeRecovery = createMergeRecoveryCheck(storage, unresolvedNativeLease.mergeBlockers);
    assert.equal(checkMergeRecovery('unrelated-task', 'review'), false);
    assert.equal(checkMergeRecovery('unrelated-task', 'develop'), false);
    assert.equal(checkMergeRecovery('unrelated-task', 'merge'), true, 'merge stays blocked after the native host exits without a receipt');
    assert.equal(checkMergeRecovery('orphaned-native-merge', 'review'), true, 'protect the lease owner from conflicting work');
    const startup = spawnSync(process.execPath, [path.join(packageRoot, 'bin', 'agent-bridge-preflight.cjs'), '--startup-admission'], {
      encoding: 'utf8', windowsHide: true, env: { ...process.env, USERPROFILE: home, HOME: home },
    });
    assert.equal(startup.status, 2, 'the operator preflight continues to require all evidence');
    assert.equal(JSON.parse(startup.stdout).startupAdmission.mergeBlockers[0].code, 'NATIVE_MERGE_LEASE_UNCONFIRMED');
    const unresolvedReceipt = JSON.parse(fs.readFileSync(`${mergeLockPath}.native-host.json`, 'utf8'));
    fs.writeFileSync(`${mergeLockPath}.native-host.json`, JSON.stringify({ ...unresolvedReceipt, state: 'released', launchers: [], releaseProof: { token: unresolvedReceipt.token } }));
    const missingReceiptProof = inspectV2RuntimeActivation({
      ...loadShutdownPreflightSnapshot(storage), storageDir: storage, components,
      probe: () => 'exited',
    });
    assert.equal(missingReceiptProof.ready, false, 'a released label without a matching subtree proof cannot enable V2');
    assert.ok(missingReceiptProof.blockers.some((item) => item.code === 'PREFLIGHT_READ_ERROR' && item.evidence.includes('native merge release receipt')));
    fs.unlinkSync(`${mergeLockPath}.native-host.json`);
    assert.equal(checkMergeRecovery('unrelated-task', 'merge'), true, 'a missing index is not release proof');

    const v2Task = { threadId: 'v2-daily-recovery', status: 'running', execution: { version: 2, run: {
      id: 'run-survives-v2-restart', owner: { pid: process.pid, birthId: getProcessBirthId(process.pid) }, state: 'active', step: 'develop',
    }, next: { phase: 'review', round: 1, sourceRunId: 'run-survives-v2-restart' } }, rounds: [], summary: {} } as any;
    const valid = inspectV2RuntimeActivation({ tasks: [v2Task], owners: [], readErrors: [], pendingCoordination: [],
      pendingMergeTransactions: [{ threadId: v2Task.threadId, path: 'merge-transactions/v2-daily-recovery.json', phase: 'stash_created' }],
      storageDir: storage, components });
    assert.equal(valid.ready, true, JSON.stringify(valid.blockers));

    const oldV1 = inspectV2RuntimeActivation({ tasks: [{ threadId: 'active-v1', status: 'running', execution: { version: 1 }, rounds: [], summary: {} } as any],
      owners: [], readErrors: [], pendingCoordination: [], pendingMergeTransactions: [], storageDir: storage, components });
    assert.ok(oldV1.blockers.some((item) => item.code === 'HISTORICAL_TASK_NOT_DRAINED'));

    const mismatch = runtimeInventory(packageRoot, version);
    mismatch.components[1].path = path.join(packageRoot, 'bin', 'different-mcp.cjs');
    writeInventory(mismatch);
    const pathBlocked = inspectV2RuntimeActivation({ tasks: [], owners: [], readErrors: [], pendingCoordination: [],
      pendingMergeTransactions: [], storageDir: storage, components });
    assert.ok(pathBlocked.blockers.some((item) => item.code === 'RUNTIME_COMPONENT_PATH_MISMATCH'));

    const old = startHeldNode();
    const previous = { pid: old.pid!, birthId: getProcessBirthId(old.pid!)!, version: '1.2.35', path: 'C:\\old-agent-bridge\\out\\extension.js' };
    const liveInventory = runtimeInventory(packageRoot, version);
    liveInventory.components[0].previousProcesses = [previous];
    writeInventory(liveInventory);
    const liveBlocked = inspectV2RuntimeActivation({ tasks: [], owners: [], readErrors: [], pendingCoordination: [],
      pendingMergeTransactions: [], storageDir: storage, components });
    assert.ok(liveBlocked.blockers.some((item) => item.code === 'RUNTIME_OLD_PROCESS_ALIVE'));
    await stopChild(old);
    const exited = inspectV2RuntimeActivation({ tasks: [], owners: [], readErrors: [], pendingCoordination: [],
      pendingMergeTransactions: [], storageDir: storage, components });
    assert.equal(exited.ready, true, JSON.stringify(exited.blockers));
  } finally { fs.rmSync(home, { recursive: true, force: true }); }
});

test('runtime activation confines a v2 merge validation registration to merge and its owning task', () => {
  const storage = fs.mkdtempSync(path.join(os.tmpdir(), 'bridge-merge-registration-'));
  const packageRoot = path.resolve(__dirname, '../..');
  const inventory = runtimeInventory(packageRoot, cliPackageVersion);
  const mergeOwner = {
    threadId: 'merge-owner', status: 'paused', reviewFlow: 'dedicated',
    execution: { version: 2, phase: 'merge' }, rounds: [], summary: {},
  };
  const record = path.join(storage, 'executions', 'merge-owner.json');
  fs.mkdirSync(path.dirname(record));
  fs.mkdirSync(path.join(storage, 'threads'));
  fs.writeFileSync(path.join(storage, 'threads', 'merge-owner.json'), JSON.stringify(mergeOwner));
  fs.writeFileSync(path.join(storage, 'delegation_threads.json'), JSON.stringify([mergeOwner]));
  fs.writeFileSync(path.join(storage, 'v2-runtime-components.json'), JSON.stringify(inventory));
  const report = () => inspectV2RuntimeActivation({
    ...loadShutdownPreflightSnapshot(storage), storageDir: storage, components: inventory.components,
  });
  const registration = { threadId: mergeOwner.threadId, pid: 4141, childPid: 4242 };

  try {
    fs.writeFileSync(record, JSON.stringify({ ...registration, agent: 'merge-validation' }));
    const current = report();
    assert.equal(current.ready, true);
    assert.deepEqual(current.mergeBlockers.map(item => item.code), [
      'RUNTIME_PROCESS_IDENTITY_UNVERIFIED', 'RUNTIME_PROCESS_IDENTITY_UNVERIFIED',
    ]);
    const pending = createMergeRecoveryCheck(storage, current.mergeBlockers);
    assert.equal(pending('other', 'review'), false);
    assert.equal(pending('other', 'develop'), false);
    assert.equal(pending('other', 'merge'), true);
    assert.equal(pending(mergeOwner.threadId, 'review'), true);

    fs.writeFileSync(record, JSON.stringify({ ...registration, agent: 'codex' }));
    const unverified = report();
    assert.equal(unverified.ready, false, 'unverified non-merge execution evidence still blocks startup');
    assert.deepEqual(unverified.mergeBlockers, []);

    fs.writeFileSync(record, '{}');
    assert.equal(pending('other', 'merge'), true, 'invalid replacement cannot prove registration exit');
    fs.unlinkSync(record);
    assert.equal(pending('other', 'merge'), false, 'ended registration no longer blocks the next merge');
  } finally { fs.rmSync(storage, { recursive: true, force: true }); }
});

test('runtime startup reports an unresolved repository tree without blocking unrelated work, while cutover stays blocked', { skip: process.platform !== 'win32' }, async (t) => {
  const home = fs.mkdtempSync(path.join(os.tmpdir(), 'bridge-repository-receipt-preflight-'));
  const storage = path.join(home, '.agent-mesh-bridge');
  const repo = path.join(home, 'repo');
  const packageRoot = path.resolve(__dirname, '../..');
  const version = cliPackageVersion;
  const git = process.env.MESH_GIT_PATH || 'git';
  const runGit = (...args: string[]) => {
    const result = spawnSync(git, args, { cwd: repo, encoding: 'utf8', windowsHide: true });
    if (result.status !== 0) throw new Error(result.stderr || `git ${args.join(' ')} failed`);
    return result.stdout.trim();
  };
  fs.mkdirSync(repo, { recursive: true });
  const initialized = spawnSync(git, ['init', '-b', 'main'], { cwd: repo, encoding: 'utf8', windowsHide: true });
  assert.equal(initialized.status, 0, initialized.stderr);
  const commonDir = resolveGitMergeLockIdentity(repo, undefined, storage).commonDir;
  const domain = { kind: 'repository' as const, commonDir };
  const lockPath = meshRepositoryMergeLockPath(storage, commonDir);
  const target = { branch: 'main', ref: 'refs/heads/main', repositoryPath: repo, checkoutPath: repo, baseCommit: 'test-base' };
  const identity = { threadId: 'thread_preflight_repo_receipt', runId: 'run_preflight_repo_receipt', operationId: 'op_preflight_repo_receipt',
    generation: 1, deliveryTarget: target, lockDomain: domain };
  const context = { threadId: identity.threadId, runId: identity.runId, operationId: identity.operationId, generation: 1,
    deliveryTarget: target, purpose: 'cleanup' as const };
  const components = [
    { component: 'extension-host', version, packageRoot, path: path.join(packageRoot, 'out', 'extension.js') },
    { component: 'standalone-mcp', version, packageRoot, path: path.join(packageRoot, 'bin', 'agent-bridge-mcp.cjs') },
  ];
  fs.mkdirSync(path.join(storage, 'threads'), { recursive: true });
  fs.writeFileSync(path.join(storage, 'delegation_threads.json'), '[]');
  fs.writeFileSync(path.join(storage, 'v2-runtime-components.json'), JSON.stringify(runtimeInventory(packageRoot, version)));
  const lock = new MeshFileLock(lockPath, domain);
  const release = await lock.acquire(undefined, undefined, undefined, true, false, identity, context);
  assert.ok(release);
  assert.equal(await lock.releaseAndConfirm(release), true);
  assert.equal(probeProcessIdentity(process.pid, getProcessBirthId(process.pid)), 'alive', 'the calling process remains alive after lock release');
  const successor = new MeshFileLock(lockPath, domain);
  const successorIdentity = { ...identity, runId: 'run_preflight_repo_receipt_successor', operationId: 'op_preflight_repo_receipt_successor', generation: 2 };
  const successorRelease = await successor.acquire(undefined, undefined, undefined, true, false, successorIdentity,
    { ...context, runId: successorIdentity.runId, operationId: successorIdentity.operationId, generation: successorIdentity.generation });
  assert.ok(successorRelease, 'a new owner may take over after the exact prior tree receipt is confirmed');
  assert.ok(JSON.parse(fs.readFileSync(`${lockPath}.owner.json`, 'utf8')).predecessorReceipt,
    'the successor preserves its exact predecessor receipt');
  assert.equal(await successor.releaseAndConfirm(successorRelease), true);
  const safeSnapshot = loadShutdownPreflightSnapshot(storage);
  const safeReport = inspectV2RuntimeActivation({ ...safeSnapshot, storageDir: storage, components });
  assert.equal(safeReport.ready, true, JSON.stringify({ blockers: safeReport.blockers, owners: safeSnapshot.owners }));
  assert.deepEqual(safeReport.scopedMergeBlockers, []);
  assert.equal(safeSnapshot.owners.find((owner: any) => owner.scopedRepositoryReceipt)?.scopedRepositoryReceipt, 'confirmed');

  const heldChild = spawn(process.execPath, ['-e', 'setInterval(()=>{},1000)'], { stdio: 'ignore', windowsHide: true });
  const childBirthId = heldChild.pid ? getProcessBirthId(heldChild.pid) : undefined;
  const liveLock = new MeshFileLock(lockPath, domain);
  let liveRelease: (() => void) | undefined;
  t.after(async () => {
    if (heldChild.exitCode === null && heldChild.signalCode === null) heldChild.kill();
    if (liveRelease) await liveLock.releaseAndConfirm(liveRelease, 1_000).catch(() => false);
    fs.rmSync(home, { recursive: true, force: true, maxRetries: 20, retryDelay: 50 });
  });
  liveRelease = await liveLock.acquire(undefined, undefined, undefined, true, false,
    { ...identity, runId: 'run_preflight_repo_live', operationId: 'op_preflight_repo_live', generation: 2 },
    { ...context, runId: 'run_preflight_repo_live', operationId: 'op_preflight_repo_live', generation: 2 });
  assert.ok(liveRelease); assert.ok(heldChild.pid && childBirthId);
  assert.equal(await liveLock.attachChildPid(heldChild.pid, undefined, childBirthId), childBirthId);
  const liveSnapshot = loadShutdownPreflightSnapshot(storage);
  const liveReport = inspectV2RuntimeActivation({ ...liveSnapshot, storageDir: storage, components });
  assert.equal(liveReport.ready, true, JSON.stringify(liveReport.blockers));
  assert.deepEqual(liveReport.mergeBlockers, [], 'a repository tree does not block Git validation at run admission');
  assert.deepEqual(liveReport.scopedMergeBlockers.map(({ code, lockPath: blockedPath }) => [code, blockedPath]),
    [['REPOSITORY_LOCK_DOMAIN_QUARANTINED', lockPath]]);
  const startup = runStartupPreflightCli(home);
  assert.equal(startup.status, 0, startup.stderr || startup.stdout);
  assert.deepEqual(JSON.parse(startup.stdout).startupAdmission.scopedMergeBlockers, liveReport.scopedMergeBlockers);
  const shutdown = inspectShutdownPreflight({ ...liveSnapshot, storageDir: storage, expectedVersion: version,
    components, requiredComponents: ['extension-host', 'standalone-mcp'], mergeLockCutover: true });
  assert.equal(shutdown.ready, false);
  assert.ok(shutdown.blockers.some(({ code }) => code === 'REPOSITORY_LOCK_DOMAIN_QUARANTINED'));

  heldChild.kill();
  await new Promise<void>((resolve) => heldChild.once('exit', () => resolve()));
  assert.equal(await liveLock.releaseAndConfirm(liveRelease), true);
  liveRelease = undefined;
  const released = inspectV2RuntimeActivation({ ...loadShutdownPreflightSnapshot(storage), storageDir: storage, components });
  assert.deepEqual(released.scopedMergeBlockers, []);
  assert.equal(runGit('rev-parse', '--git-common-dir') !== '', true);
});

test('runtime startup scopes an active native merge lease only when its index matches the exact target lock', (t) => {
  const storage = fs.mkdtempSync(path.join(os.tmpdir(), 'bridge-runtime-target-lease-'));
  t.after(() => fs.rmSync(storage, { recursive: true, force: true }));
  const packageRoot = path.resolve(__dirname, '../..');
  const version = cliPackageVersion;
  const components = [
    { component: 'extension-host', version, packageRoot, path: path.join(packageRoot, 'out', 'extension.js') },
    { component: 'standalone-mcp', version, packageRoot, path: path.join(packageRoot, 'bin', 'agent-bridge-mcp.cjs') },
  ];
  fs.mkdirSync(path.join(storage, 'threads'), { recursive: true });
  fs.writeFileSync(path.join(storage, 'delegation_threads.json'), '[]');
  fs.writeFileSync(path.join(storage, 'v2-runtime-components.json'), JSON.stringify(runtimeInventory(packageRoot, version)));
  const repositoryPath = path.join(storage, 'repo');
  const commonDir = path.join(repositoryPath, '.git');
  const ref = 'refs/heads/main';
  const lockPath = meshTargetMergeLockPath(storage, commonDir, ref);
  const statePath = `${lockPath}.native-host.json`;
  const run = { threadId: 'test-merge', runId: 'test-run', operationId: 'test-op', generation: 1,
    deliveryTarget: { branch: 'main', ref, repositoryPath }, lockDomain: { kind: 'target', commonDir, ref } };
  const state = { version: 2, mutexName: windowsMeshMutexName(lockPath), token: 'merge-token', state: 'active',
    hostPid: 12345, hostBirthId: 'host-birth', run };
  const readReport = () => inspectV2RuntimeActivation({ ...loadShutdownPreflightSnapshot(storage), storageDir: storage, components });
  fs.mkdirSync(path.dirname(lockPath), { recursive: true });
  fs.writeFileSync(statePath, JSON.stringify(state));
  const report = readReport();
  assert.equal(report.ready, true, JSON.stringify(report.blockers));
  assert.deepEqual(report.scopedMergeBlockers.map(({ code, lockPath: blockedPath }) => [code, blockedPath]),
    [['NATIVE_MERGE_LEASE_UNCONFIRMED', lockPath]]);

  fs.writeFileSync(statePath, JSON.stringify({ ...state, run: { ...run, lockDomain: { ...run.lockDomain, commonDir: path.join(storage, 'wrong') } } }));
  const mismatched = readReport();
  assert.equal(mismatched.ready, false);
  assert.ok(mismatched.blockers.some(({ code }) => code === 'PREFLIGHT_READ_ERROR'));
  assert.deepEqual(mismatched.scopedMergeBlockers, []);
});

test('retained v2 deletion artifacts do not block ordinary recovery when run exit is settled', () => {
  const storage = fs.mkdtempSync(path.join(os.tmpdir(), 'bridge-runtime-deleted-artifacts-'));
  const inventory = runtimeInventory(path.resolve(__dirname, '../..'), cliPackageVersion);
  const threadId = 'deleted_duplicate';
  const token = 'delete-duplicate';
  const manifest = {
    token, stage: 'pending', retainResources: true,
    execution: { version: 2, operationId: 'develop_1', generation: 1 },
    thread: { threadId, worktree: { mergePending: true } },
  };
  const tombstone = { threadId, cleanupToken: token, cleanupManifest: manifest };
  try {
    fs.mkdirSync(path.join(storage, 'threads'));
    fs.writeFileSync(path.join(storage, 'delegation_threads.json'), '[]');
    fs.writeFileSync(path.join(storage, 'v2-runtime-components.json'), JSON.stringify(inventory));
    fs.writeFileSync(path.join(storage, 'deleted_tasks.log'), JSON.stringify(tombstone) + '\n');
    const before = snapshotTree(storage);
    const snapshot = loadShutdownPreflightSnapshot(storage);
    const input = { ...snapshot, storageDir: storage, components: inventory.components };
    const activation = inspectV2RuntimeActivation(input);
    assert.equal(activation.ready, true, JSON.stringify(activation.blockers));
    const cutover = inspectShutdownPreflight({ ...snapshot, expectedVersion: '1.2.36', components: matchingVersions });
    assert.ok(cutover.blockers.some(item => item.code === 'DELETED_CLEANUP_PENDING'));
    assert.ok(cutover.blockers.some(item => item.code === 'DELETED_RESOURCES_RETAINED'));

    const inspect = (cleanupManifest: object) => inspectV2RuntimeActivation({ ...input,
      tombstones: [{ ...tombstone, cleanupManifest }], probe: () => 'exited',
    });
    const execution = { ...manifest.execution, run: { id: 'run-1', owner: { pid: 1234, birthId: 'birth-1' } } };
    const runExitProof = { runId: 'run-1', operationId: 'develop_1', generation: 1, confirmedAt: new Date().toISOString() };
    assert.equal(inspect({ ...manifest, execution, runExitProof }).ready, true);
    assert.ok(inspect({ ...manifest, execution }).blockers.some(item => item.code === 'DELETED_RUN_PROTECTED'));
    assert.ok(inspect({ ...manifest, execution, runExitProof: { ...runExitProof, generation: 2 } })
      .blockers.some(item => item.code === 'DELETED_RUN_PROTECTED'));
    assert.equal(inspect({ ...manifest, stage: 'running' }).ready, false);
    assert.equal(inspect({ ...manifest, execution: { ...manifest.execution, version: 1 } }).ready, false);
    assert.equal(inspect({ ...manifest, legacyStopPending: true }).ready, false);
    assert.equal(inspect({ ...manifest, previousCleanup: { owner: { pid: 1234 } } }).ready, false);
    assert.equal(inspect({ ...manifest, thread: { threadId, worktree: { integration: { stashRecoveryPending: true } } } }).ready, false);
    assert.equal(inspect({ ...manifest, token: 'wrong-token' }).ready, false);
    const withMerge = inspectV2RuntimeActivation({ ...input,
      pendingMergeTransactions: [{ threadId, path: 'merge-transactions/deleted_duplicate.json', phase: 'stash_created' }],
    });
    assert.ok(withMerge.blockers.some(item => item.code === 'GIT_RECOVERY_PENDING'));
    assert.deepEqual(snapshotTree(storage), before);
  } finally { fs.rmSync(storage, { recursive: true, force: true }); }
});

test('runtime admission inspects terminal legacy run identities, next and cleanup even without registry files', () => {
  const home = fs.mkdtempSync(path.join(os.tmpdir(), 'bridge-runtime-legacy-run-'));
  const storage = path.join(home, '.agent-mesh-bridge');
  const packageRoot = path.resolve(__dirname, '../..');
  const version = JSON.parse(fs.readFileSync(path.join(packageRoot, 'package.json'), 'utf8')).version;
  const components = [
    { component: 'extension-host', version, packageRoot, path: path.join(packageRoot, 'out', 'extension.js') },
    { component: 'standalone-mcp', version, packageRoot, path: path.join(packageRoot, 'bin', 'agent-bridge-mcp.cjs') },
  ];
  const owner = startHeldNode();
  const child = startHeldNode();
  const token = 'legacy-live-run';
  fs.mkdirSync(storage, { recursive: true });
  fs.writeFileSync(path.join(storage, 'v2-runtime-components.json'), JSON.stringify(runtimeInventory(packageRoot, version)));
  try {
    const task = { threadId: 'completed-v1-still-live', status: 'completed', execution: {
      version: 1, next: { phase: 'review', round: 2, sourceRunId: 'old-run' },
      run: { id: 'old-run', owner: { pid: owner.pid, birthId: getProcessBirthId(owner.pid!) },
        child: { pid: child.pid, birthId: getProcessBirthId(child.pid!) },
        subtrees: [{ root: { pid: child.pid, birthId: getProcessBirthId(child.pid!) }, descendants: [] }], state: 'stopping', step: 'review' },
    }, cleanup: { token, action: 'delete', owner: { pid: owner.pid, birthId: getProcessBirthId(owner.pid!) }, startedAt: new Date().toISOString() },
    rounds: [], summary: {} } as any;
    const report = inspectV2RuntimeActivation({ tasks: [task], owners: [], readErrors: [], pendingCoordination: [],
      pendingMergeTransactions: [], storageDir: storage, components });
    assert.equal(report.ready, false);
    assert.ok(report.blockers.some((item) => item.code === 'RUNTIME_OLD_PROCESS_ALIVE' && item.threadId === task.threadId));
    assert.ok(report.blockers.some((item) => item.code === 'RUN_RECORD_REMAINS' && item.threadId === task.threadId));
    assert.ok(report.blockers.some((item) => item.code === 'PENDING_HANDOFF' && item.threadId === task.threadId));
    assert.ok(report.blockers.some((item) => item.code === 'CLEANUP_IN_PROGRESS' && item.threadId === task.threadId));
    const unknown = structuredClone(task);
    unknown.execution.run.owner.birthId = 'not-the-current-birth-id';
    const unknownReport = inspectV2RuntimeActivation({ tasks: [unknown], owners: [], readErrors: [], pendingCoordination: [],
      pendingMergeTransactions: [], storageDir: storage, components, probe: (pid) => pid === owner.pid ? 'unknown' : probeProcessIdentity(pid) });
    assert.ok(unknownReport.blockers.some((item) => item.code === 'RUNTIME_PROCESS_IDENTITY_UNVERIFIED'));
  } finally { void Promise.all([stopChild(owner), stopChild(child)]); fs.rmSync(home, { recursive: true, force: true }); }
});

test('runtime admission recognizes a completed legacy merge only when its fixed ref contains the approved commit', () => {
  const home = fs.mkdtempSync(path.join(os.tmpdir(), 'bridge-runtime-legacy-merge-'));
  const storage = path.join(home, '.agent-mesh-bridge');
  const repository = path.join(home, 'repo');
  const packageRoot = path.resolve(__dirname, '../..');
  const version = JSON.parse(fs.readFileSync(path.join(packageRoot, 'package.json'), 'utf8')).version;
  const git = process.env.MESH_GIT_PATH || (process.platform === 'win32' ? 'D:\\Git\\cmd\\git.exe' : 'git');
  const runGit = (...args: string[]) => execFileSync(git, ['-C', repository, ...args], { encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'], windowsHide: true }).trim();
  fs.mkdirSync(repository, { recursive: true });
  const previousGit = process.env.MESH_GIT_PATH;
  process.env.MESH_GIT_PATH = git;
  try {
    runGit('init', '-b', 'main');
    runGit('config', 'user.name', 'Preflight Test');
    runGit('config', 'user.email', 'preflight@example.test');
    fs.writeFileSync(path.join(repository, 'base.txt'), 'base\n');
    runGit('add', 'base.txt'); runGit('commit', '-m', 'base');
    const oldTarget = runGit('rev-parse', 'HEAD');
    runGit('checkout', '-b', 'mesh/task/legacy-delivered');
    fs.writeFileSync(path.join(repository, 'delivered.txt'), 'delivered\n');
    runGit('add', 'delivered.txt'); runGit('commit', '-m', 'approved candidate');
    const approved = runGit('rev-parse', 'HEAD');
    runGit('checkout', 'main'); runGit('merge', '--no-ff', 'mesh/task/legacy-delivered', '-m', 'merge approved candidate');
    const merged = runGit('rev-parse', 'HEAD');
    const storageThreads = path.join(storage, 'threads'); fs.mkdirSync(storageThreads, { recursive: true });
    fs.writeFileSync(path.join(storage, 'delegation_threads.json'), '[]');
    fs.writeFileSync(path.join(storage, 'v2-runtime-components.json'), JSON.stringify(runtimeInventory(packageRoot, version)));
    const task: any = { threadId: 'completed-v1-merged', status: 'completed', execution: { version: 1 }, rounds: [], summary: {},
      worktree: { path: repository, mainPath: repository, repositoryPath: repository, targetRef: 'refs/heads/main',
        taskBranch: 'mesh/task/legacy-delivered', baseCommit: oldTarget, approvedCommit: approved, mergePending: false,
        integration: { phase: 'merged', targetOldCommit: oldTarget, targetCommit: merged, mergedCommit: merged,
          stashRecoveryPending: false, stashRecoveryLockHeld: false, updatedAt: new Date().toISOString() } } };
    fs.writeFileSync(path.join(storageThreads, `${task.threadId}.json`), JSON.stringify(task));
    fs.writeFileSync(path.join(storage, 'delegation_threads.json'), JSON.stringify([task]));
    const before = snapshotTree(storage);
    const accepted = runStartupPreflightCli(home);
    assert.equal(accepted.status, 0, accepted.stdout || accepted.stderr);
    assert.equal(JSON.parse(accepted.stdout).startupAdmission.ready, true);
    assert.deepEqual(snapshotTree(storage), before, 'startup admission must be read-only after a verified real merge');

    runGit('branch', 'undelivered', oldTarget);
    const unrelated = runGit('commit-tree', `${oldTarget}^{tree}`, '-p', oldTarget, '-m', 'unrelated delivery');
    const unmerged = { ...task, threadId: 'completed-v1-unmerged-approval', worktree: { ...task.worktree,
      integration: { ...task.worktree.integration, phase: 'ready' } } };
    const wrongRef = { ...task, threadId: 'completed-v1-wrong-ref', worktree: { ...task.worktree, targetRef: 'refs/heads/undelivered' } };
    const wrongMerge = { ...task, threadId: 'completed-v1-wrong-merge', worktree: { ...task.worktree,
      integration: { ...task.worktree.integration, mergedCommit: unrelated } } };
    const records = [task, unmerged, wrongRef, wrongMerge];
    for (const record of records) fs.writeFileSync(path.join(storageThreads, `${record.threadId}.json`), JSON.stringify(record));
    fs.writeFileSync(path.join(storage, 'delegation_threads.json'), JSON.stringify(records));
    const blocked = runStartupPreflightCli(home);
    assert.equal(blocked.status, 2, blocked.stdout || blocked.stderr);
    const undelivered = JSON.parse(blocked.stdout).startupAdmission.blockers
      .filter((item: any) => item.code === 'HISTORICAL_TASK_NOT_DRAINED').map((item: any) => item.threadId);
    assert.deepEqual(new Set(undelivered), new Set([unmerged.threadId, wrongRef.threadId, wrongMerge.threadId]));
  } finally {
    if (previousGit === undefined) delete process.env.MESH_GIT_PATH; else process.env.MESH_GIT_PATH = previousGit;
    fs.rmSync(home, { recursive: true, force: true });
  }
});

test('runtime admission associates a live v2 merge owner and helper with its exact run and channel', async () => {
  const home = fs.mkdtempSync(path.join(os.tmpdir(), 'bridge-runtime-v2-helper-'));
  const storage = path.join(home, '.agent-mesh-bridge');
  const packageRoot = path.resolve(__dirname, '../..');
  const version = JSON.parse(fs.readFileSync(path.join(packageRoot, 'package.json'), 'utf8')).version;
  const ownerProcess = startHeldNode();
  const helperProcess = startHeldNode();
  const validationProcess = startHeldNode();
  const token = 'exact-v2-merge-token';
  const channelPath = path.join(storage, `merge.lock.${token}`);
  fs.mkdirSync(path.join(storage, 'threads'), { recursive: true });
  fs.writeFileSync(path.join(storage, 'v2-runtime-components.json'), JSON.stringify(runtimeInventory(packageRoot, version)));
  const writeTaskAndOwner = (helperPid: number, helperBirthId: string) => {
    const task = { threadId: 'v2-active-merge-helper', status: 'merging', execution: { version: 2, phase: 'merge',
      run: { id: 'v2-merge-run', owner: { pid: ownerProcess.pid, birthId: getProcessBirthId(ownerProcess.pid!) },
        child: { pid: validationProcess.pid, birthId: getProcessBirthId(validationProcess.pid!) },
        subtrees: [{ root: { pid: validationProcess.pid, birthId: getProcessBirthId(validationProcess.pid!) }, descendants: [] }],
        mergeLockHelper: { pid: helperPid, birthId: helperBirthId, channelPath, reason: 'test held lock', observedAt: new Date().toISOString() },
        state: 'active', step: 'merge' } }, rounds: [], summary: {} };
    fs.writeFileSync(path.join(storage, 'threads', `${task.threadId}.json`), JSON.stringify(task));
    fs.writeFileSync(path.join(storage, 'delegation_threads.json'), JSON.stringify([task]));
  };
  try {
    const helperBirthId = getProcessBirthId(helperProcess.pid!)!;
    fs.writeFileSync(`${channelPath}.helper-pid`, String(helperProcess.pid));
    fs.writeFileSync(`${channelPath}.helper-birth`, helperBirthId);
    fs.writeFileSync(`${channelPath}.child.${validationProcess.pid}`, 'tracked');
    fs.writeFileSync(path.join(storage, 'merge.lock.owner.json'), JSON.stringify({ token, pid: ownerProcess.pid,
      birthId: getProcessBirthId(ownerProcess.pid!), helperPid: helperProcess.pid, helperBirthId, acquiredAt: Date.now() }));
    writeTaskAndOwner(helperProcess.pid!, helperBirthId);
    const snapshot = loadShutdownPreflightSnapshot(storage);
    const components = [
      { component: 'extension-host', version, packageRoot, path: path.join(packageRoot, 'out', 'extension.js') },
      { component: 'standalone-mcp', version, packageRoot, path: path.join(packageRoot, 'bin', 'agent-bridge-mcp.cjs') },
    ];
    const liveV2 = inspectV2RuntimeActivation({ ...snapshot, storageDir: storage, components });
    assert.equal(liveV2.ready, true, JSON.stringify({ blockers: liveV2.blockers, owners: snapshot.owners, task: snapshot.tasks[0] }));
    const startupCli = runStartupPreflightCli(home);
    assert.equal(startupCli.status, 0, startupCli.stdout || startupCli.stderr);
    assert.equal(JSON.parse(startupCli.stdout).startupAdmission.ready, true);
    const mismatched = JSON.parse(fs.readFileSync(path.join(storage, 'threads', 'v2-active-merge-helper.json'), 'utf8'));
    mismatched.execution.run.mergeLockHelper.pid = helperProcess.pid! + 1000;
    fs.writeFileSync(path.join(storage, 'threads', `${mismatched.threadId}.json`), JSON.stringify(mismatched));
    const notAssociated = inspectV2RuntimeActivation({ ...loadShutdownPreflightSnapshot(storage), storageDir: storage, components });
    assert.equal(notAssociated.ready, false);
    assert.ok(notAssociated.blockers.some((item) => item.code === 'RUNTIME_OLD_PROCESS_ALIVE' || item.code === 'MERGE_HELPER_STILL_ALIVE'));
    const mismatchCli = runStartupPreflightCli(home);
    assert.equal(mismatchCli.status, 2, mismatchCli.stdout || mismatchCli.stderr);
  } finally {
    await Promise.all([stopChild(ownerProcess), stopChild(helperProcess), stopChild(validationProcess)]);
    fs.rmSync(home, { recursive: true, force: true });
  }
});

test('preflight CLI exposes runtime activation mode and requires inventory without modifying it', () => {
  const home = fs.mkdtempSync(path.join(os.tmpdir(), 'bridge-startup-preflight-cli-'));
  const storage = path.join(home, '.agent-mesh-bridge');
  const packageRoot = path.resolve(__dirname, '../..');
  const version = JSON.parse(fs.readFileSync(path.join(packageRoot, 'package.json'), 'utf8')).version;
  try {
    const uninitialized = runStartupPreflightCli(home);
    assert.equal(uninitialized.status, 2, uninitialized.stdout || uninitialized.stderr);
    const missingInventory = JSON.parse(uninitialized.stdout).startupAdmission;
    assert.deepEqual(missingInventory.blockers.map((item: any) => item.code), ['RUNTIME_COMPONENT_INVENTORY_UNVERIFIED']);
    assert.match(missingInventory.blockers[0].evidence, /v2-runtime-components\.json/);
    assert.deepEqual(fs.readdirSync(home), []);

    fs.mkdirSync(path.join(storage, 'threads'), { recursive: true });
    const initialized = runStartupPreflightCli(home);
    assert.equal(initialized.status, 2, initialized.stdout || initialized.stderr);
    assert.deepEqual(JSON.parse(initialized.stdout).startupAdmission.blockers, missingInventory.blockers);
    assert.deepEqual(fs.readdirSync(storage), ['threads']);

    fs.writeFileSync(path.join(storage, 'v2-runtime-components.json'), JSON.stringify(runtimeInventory(packageRoot, version)));
    const before = snapshotTree(storage);
    const result = runStartupPreflightCli(home);
    assert.equal(result.status, 0, result.stdout || result.stderr);
    const report = JSON.parse(result.stdout);
    assert.equal(report.startupAdmission.ready, true);
    assert.deepEqual(report.startupAdmission.blockers, []);
    assert.deepEqual(snapshotTree(storage), before, 'startup admission CLI must remain read-only');
  } finally { fs.rmSync(home, { recursive: true, force: true }); }
});
