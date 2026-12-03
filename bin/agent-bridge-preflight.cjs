#!/usr/bin/env node
/* Read-only cutover preflight. This command never constructs TaskStore or
 * TaskExecutionRegistry. Protocol activation is the sole write operation and
 * runs under the exact legacy merge.lock used by v1 hosts. */
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const bridgeDir = path.resolve(__dirname, '..', 'out', 'bridge');
if (!fs.existsSync(bridgeDir)) {
  process.stderr.write('[agent-bridge-preflight] Compiled bridge output is missing; run the package compile first.\n');
  process.exit(2);
}
const { inspectShutdownPreflight, inspectV2RuntimeActivation, loadShutdownPreflightSnapshot } = require(path.join(bridgeDir, 'shutdown-preflight'));
const { createMergeLockProtocolGate, mergeLockProtocolTransitionPath, writeMergeLockProtocolGate } = require(path.join(bridgeDir, 'merge-lock-protocol'));
const { MeshFileLock, meshMergeLockPath } = require(path.join(bridgeDir, 'mesh-file-lock'));
const { getProcessBirthId, probeProcessIdentity } = require(path.join(bridgeDir, 'platform'));
const packagePath = path.resolve(__dirname, '..', 'package.json');
const expectedVersion = JSON.parse(fs.readFileSync(packagePath, 'utf8')).version;
const storageDir = path.join(os.homedir(), '.agent-mesh-bridge');
const packageRoot = path.resolve(__dirname, '..');
const startupAdmission = process.argv.includes('--startup-admission');
const enableMergeLocks = process.argv.includes('--enable-merge-lock-protocol');

function componentInventory() {
  const components = [{ component: 'standalone-mcp', version: expectedVersion, source: 'this package' }];
  for (let index = 2; index < process.argv.length; index += 1) {
    if (process.argv[index] !== '--component' || !process.argv[index + 1]) continue;
    const [component, version] = process.argv[++index].split('=', 2);
    components.push({ component, version, source: 'operator supplied process inventory' });
  }
  return components;
}

function excludeActivationLock(snapshot, token, priorTransition) {
  const exactSource = `unpublished merge helper channel ${token}`;
  const priorHelpers = priorTransition?.legacyFenceHelpers || (priorTransition?.legacyFenceHelper ? [priorTransition.legacyFenceHelper] : []);
  const priorByChannel = new Map(priorHelpers.map((helper) => [helper.channelPath, helper]));
  snapshot.owners = snapshot.owners.filter((owner) => {
    if ((owner.source === 'merge.lock.owner.json' && owner.mergeToken === token) || owner.source === exactSource) return false;
    const priorHelper = owner.helperChannelPath && priorByChannel.get(owner.helperChannelPath);
    const priorToken = priorHelper?.ownerToken || (priorHelper?.channelPath && path.basename(priorHelper.channelPath).match(/^merge\.lock\.([A-Za-z0-9-]{8,128})$/)?.[1]);
    if (priorHelper && priorToken && !(owner.helperChildPids || []).length &&
        (owner.mergeToken === priorToken || owner.source === `unpublished merge helper channel ${priorToken}`)) return false;
    return true;
  });
  return snapshot;
}

function removeVerifiedPriorHelperChannel(storageDir, evidence) {
  if (!evidence?.pid || !evidence.birthId || probeProcessIdentity(evidence.pid, evidence.birthId) !== 'exited') return;
  const channelPath = path.resolve(evidence.channelPath || '');
  if (path.dirname(channelPath) !== path.resolve(storageDir) || !/^merge\.lock\.[A-Za-z0-9-]{8,128}$/.test(path.basename(channelPath))) return;
  const prefix = `${path.basename(channelPath)}.`;
  const recognized = /^(?:helper-pid|helper-birth|released|ready|busy|done|error|launch-error|command\.child\.\d+|command\.exit\.\d+|child\.\d+|mutex-helper\.ps1(?:\.launch\.ps1)?)$/;
  for (const name of fs.readdirSync(storageDir)) {
    if (!name.startsWith(prefix) || !recognized.test(name.slice(prefix.length))) continue;
    fs.unlinkSync(path.join(storageDir, name));
  }
  const ownerFile = `${path.join(storageDir, 'merge.lock')}.owner.json`;
  try {
    const owner = JSON.parse(fs.readFileSync(ownerFile, 'utf8'));
    const token = path.basename(channelPath).slice('merge.lock.'.length);
    if (owner.token === token) fs.unlinkSync(ownerFile);
  } catch (error) { if (error?.code !== 'ENOENT') throw error; }
}

function inspect(snapshot, components) {
  const report = inspectShutdownPreflight({
    ...snapshot, storageDir, expectedVersion, components,
    requiredComponents: ['extension-host', 'standalone-mcp'], mergeLockCutover: true,
  });
  const runtimeComponents = components.map(({ component, version }) => ({ component, version, packageRoot,
    path: component === 'extension-host' ? path.join(packageRoot, 'out', 'extension.js') : path.resolve(__dirname, 'agent-bridge-mcp.cjs') }));
  const runtimeActivation = inspectV2RuntimeActivation({ ...snapshot, storageDir, components: runtimeComponents });
  return { report, runtimeActivation };
}

function readJson(file) {
  try { return JSON.parse(fs.readFileSync(file, 'utf8')); }
  catch (error) { if (error?.code === 'ENOENT') return undefined; throw error; }
}

function atomicWriteJson(file, value) {
  const temp = `${file}.${process.pid}.${Date.now()}.${Math.random().toString(16).slice(2)}.tmp`;
  fs.writeFileSync(temp, `${JSON.stringify(value, null, 2)}\n`, { flag: 'wx' });
  fs.renameSync(temp, file);
}

async function waitForRecordedExit(identity, timeoutMs = 5_000) {
  if (!identity?.pid || !identity.birthId) return 'unknown';
  const deadline = Date.now() + timeoutMs;
  let state = probeProcessIdentity(identity.pid, identity.birthId);
  while (state === 'alive' && Date.now() < deadline) {
    await new Promise((resolve) => setTimeout(resolve, 25));
    state = probeProcessIdentity(identity.pid, identity.birthId);
  }
  return state;
}

function runtimeMergeReady(report) {
  return report.ready && report.mergeBlockers.length === 0;
}

function runtimeCutoverReady(report) {
  return runtimeMergeReady(report) && report.scopedMergeBlockers.length === 0;
}

async function main() {
  if (startupAdmission) {
    const snapshot = loadShutdownPreflightSnapshot(storageDir);
    const components = [
      { component: 'extension-host', version: expectedVersion, packageRoot, path: path.join(packageRoot, 'out', 'extension.js') },
      { component: 'standalone-mcp', version: expectedVersion, packageRoot, path: path.resolve(__dirname, 'agent-bridge-mcp.cjs') },
    ];
    const report = inspectV2RuntimeActivation({ ...snapshot, storageDir, components });
    process.stdout.write(`${JSON.stringify({ storageDir, taskCount: snapshot.tasks.length, processOwnerRecords: snapshot.owners.length, startupAdmission: report }, null, 2)}\n`);
    process.exitCode = runtimeMergeReady(report) ? 0 : 2;
    return;
  }

  const components = componentInventory();
  let snapshot;
  let report;
  let runtimeActivation;
  let protocolGate;
  if (enableMergeLocks) {
    fs.mkdirSync(storageDir, { recursive: true });
    const gatePath = path.join(storageDir, 'merge-lock-protocol.json');
    const transitionPath = mergeLockProtocolTransitionPath(storageDir);
    const initialGate = readJson(gatePath);
    let priorTransition = readJson(transitionPath);
    if (initialGate && !priorTransition) throw new Error('Merge lock protocol gate already exists; refusing to replace cutover evidence.');
    if (priorTransition) {
      const priorOwner = priorTransition.currentOwner || priorTransition.owner;
      const state = priorOwner?.pid && priorOwner.birthId ? probeProcessIdentity(priorOwner.pid, priorOwner.birthId) : 'unknown';
      if (state !== 'exited') throw new Error(`A cutover transition is already in progress or unresolved (owner=${state}); refusing concurrent enablement.`);
    }
    const oldLock = new MeshFileLock(meshMergeLockPath(storageDir));
    const release = await oldLock.acquire(undefined, undefined, 30_000);
    if (!release) throw new Error('Could not acquire the legacy merge.lock cutover fence.');
    let transitionPublished = false;
    let releaseConfirmed = false;
    let fenceEvidence;
    try {
      // This second read is serialized with every current v1 entry. The
      // transition marker blocks both old-lock participants (after their
      // post-acquire check) and split-protocol participants until release is
      // acknowledged and the ready gate is atomically published.
      const currentGate = readJson(gatePath);
      priorTransition = readJson(transitionPath);
      if (currentGate && !priorTransition) throw new Error('Merge lock protocol gate appeared while waiting for the legacy fence.');
      if (priorTransition) {
        const priorOwner = priorTransition.currentOwner || priorTransition.owner;
        const state = priorOwner?.pid && priorOwner.birthId ? probeProcessIdentity(priorOwner.pid, priorOwner.birthId) : 'unknown';
        if (state !== 'exited') throw new Error(`A cutover transition owner is not proven exited (owner=${state}); refusing to replace its evidence.`);
        if (JSON.stringify(priorTransition.components) !== JSON.stringify(components.map(({ component, version }) => ({ component, version })))) {
          throw new Error('Pending cutover inventory differs from the requested component protocol; refusing to overwrite evidence.');
        }
        const priorHelpers = priorTransition.legacyFenceHelpers || (priorTransition.legacyFenceHelper ? [priorTransition.legacyFenceHelper] : []);
        if (!priorHelpers.length) throw new Error('Pending cutover has no recorded legacy helper exit identity; refusing recovery.');
        for (const priorHelper of priorHelpers) {
          if (await waitForRecordedExit(priorHelper) !== 'exited') {
            throw new Error(`Pending cutover legacy helper/subtree exit is not proven (${priorHelper.channelPath || 'unknown channel'}); refusing recovery.`);
          }
        }
        if (currentGate && currentGate.cutoverId !== priorTransition.cutoverId) {
          throw new Error('Ready gate and pending cutover evidence have different identities; refusing recovery.');
        }
      }
      snapshot = loadShutdownPreflightSnapshot(storageDir);
      let token;
      try { token = JSON.parse(fs.readFileSync(`${oldLock.lockPath}.owner.json`, 'utf8')).token; } catch {}
      if (!token) throw new Error('Could not identify this process\'s exact merge.lock owner while publishing cutover evidence.');
      snapshot = excludeActivationLock(snapshot, token, priorTransition);
      ({ report, runtimeActivation } = inspect(snapshot, components));
      if (!report.ready || !runtimeCutoverReady(runtimeActivation)) {
        process.stdout.write(`${JSON.stringify({ storageDir, taskCount: snapshot.tasks.length, processOwnerRecords: snapshot.owners.length,
          ...report, runtimeActivation, protocolGate: null }, null, 2)}\n`);
        process.exitCode = 2;
        return;
      }
      const ownerBirthId = getProcessBirthId(process.pid);
      if (!ownerBirthId) throw new Error('Could not verify this cutover process identity.');
      const cutoverId = priorTransition?.cutoverId || currentGate?.cutoverId || require('node:crypto').randomUUID();
      const previousFenceHelpers = (priorTransition?.legacyFenceHelpers || (priorTransition?.legacyFenceHelper ? [priorTransition.legacyFenceHelper] : []))
        .map((item) => ({ ...item }));
      fenceEvidence = oldLock.getActiveHelperEvidence();
      if (!fenceEvidence?.pid || !fenceEvidence.birthId || !fenceEvidence.channelPath) {
        throw new Error('Could not capture exact legacy merge helper identity for the cutover transition.');
      }
      const transition = priorTransition || { schemaVersion: 1, cutoverId, createdAt: new Date().toISOString(),
        components: components.map(({ component, version }) => ({ component, version })), attempts: [] };
      transition.currentOwner = { pid: process.pid, birthId: ownerBirthId };
      transition.phase = 'fence_held';
      transition.lockPath = oldLock.lockPath;
      transition.ownerToken = token;
      transition.legacyFenceHelpers = [...previousFenceHelpers, { pid: fenceEvidence.pid, birthId: fenceEvidence.birthId,
        channelPath: fenceEvidence.channelPath, lockPath: oldLock.lockPath, ownerToken: token }];
      transition.shutdownPreflight = report;
      transition.runtimeActivation = runtimeActivation;
      transition.attempts = [...(transition.attempts || []), { pid: process.pid, birthId: ownerBirthId, at: new Date().toISOString(), ownerToken: token }];
      atomicWriteJson(transitionPath, transition);
      transitionPublished = true;
      for (const previousHelper of previousFenceHelpers) removeVerifiedPriorHelperChannel(storageDir, previousHelper);
    } finally {
      releaseConfirmed = await oldLock.releaseAndConfirm(release);
      oldLock.dispose();
    }
    if (transitionPublished && !releaseConfirmed) {
      throw new Error('The legacy merge.lock cutover fence release could not be confirmed; the blocked transition record was preserved for recovery.');
    }
    if (transitionPublished) {
      const transition = readJson(transitionPath);
      if (!transition || transition.currentOwner?.pid !== process.pid || transition.currentOwner?.birthId !== getProcessBirthId(process.pid)) {
        throw new Error('Cutover transition identity changed after the legacy fence release; writes remain blocked.');
      }
      const releaseProof = { cutoverId: transition.cutoverId, lockPath: oldLock.lockPath, ownerToken: transition.ownerToken,
        helperPid: fenceEvidence.pid, helperBirthId: fenceEvidence.birthId,
        channelPath: fenceEvidence.channelPath || `${oldLock.lockPath}.${transition.ownerToken}`, confirmedAt: new Date().toISOString() };
      protocolGate = createMergeLockProtocolGate({ storageDir, explicitEnable: true, expectedVersion,
        components: components.map(({ component, version }) => ({ component, version })),
        shutdownPreflight: report, runtimeActivation, cutoverId: transition.cutoverId, legacyFenceRelease: releaseProof });
      const currentGate = readJson(gatePath);
      if (currentGate) {
        if (currentGate.cutoverId !== transition.cutoverId) throw new Error('A different ready gate appeared during this cutover; blocked transition evidence was preserved.');
        protocolGate = currentGate;
      } else {
        writeMergeLockProtocolGate(storageDir, protocolGate);
      }
      // Gate publication is atomic. Removing the transition marker is the
      // final admission step; a crash before this unlink remains fail-closed.
      fs.unlinkSync(transitionPath);
    }
  } else {
    snapshot = loadShutdownPreflightSnapshot(storageDir);
    report = inspectShutdownPreflight({ ...snapshot, storageDir, expectedVersion, components,
      requiredComponents: ['extension-host', 'standalone-mcp'] });
  }

  process.stdout.write(`${JSON.stringify({ storageDir, taskCount: snapshot.tasks.length, processOwnerRecords: snapshot.owners.length,
    ...report, ...(enableMergeLocks ? { runtimeActivation, protocolGate: protocolGate ? { protocol: protocolGate.protocol, enabledAt: protocolGate.enabledAt } : null } : {}) }, null, 2)}\n`);
  process.exitCode = report.ready && (!enableMergeLocks || runtimeCutoverReady(runtimeActivation) && !!protocolGate) ? 0 : 2;
}

main().catch((error) => {
  process.stderr.write(`[agent-bridge-preflight] ${error?.message || error}\n`);
  process.exitCode = 2;
});
