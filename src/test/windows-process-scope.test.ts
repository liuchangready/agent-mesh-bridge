import assert from 'node:assert/strict';
import { spawn, spawnSync } from 'node:child_process';
import { mkdtempSync, existsSync, readFileSync, rmSync, unlinkSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { test } from 'node:test';
import { getProcessBirthId, killPidTree, probeProcessIdentity, releaseWindowsRepositorySnapshot, sampleWindowsDescendantIdentities, sampleWindowsRepositoryDescendantIdentities, stopWindowsProcessIdentity } from '../bridge/platform';
import { assessRunLaunchEvidence, hasAuthoritativeProcessScopeExit, registerRunChildV2, stopVerifiedChildTree } from '../bridge/process-binding';
import { reserveWindowsProcessScope, spawnWindowsJob, startWindowsJob, inspectWindowsProcessScope,
  stopWindowsJob, requestWindowsJobStop, recordWindowsScopeNotStarted, type WindowsJobBinding } from '../bridge/windows-job';
import { setupFixture, createThread } from './unified-execution-fixture';
import { confirmReviewerBootstrapTask, writeReviewerBootstrapToken } from '../bridge/reviewer-bootstrap';
import { TaskControlService } from '../bridge/task-control';
import { windowsJobProcessScope } from '../bridge/process-scope';

const enabled = process.platform === 'win32';

test('repository snapshot holds a short-lived descendant identity until guardian registration', { skip: !enabled }, async () => {
  const directory = mkdtempSync(join(tmpdir(), 'mesh-repo-snapshot-handle-'));
  const prefix = join(directory, 'guardian'); const gate = join(directory, 'spawn'); const childFile = join(directory, 'child.pid');
  const job = `Local\\MeshSnapshotHandle-${process.pid}-${Date.now()}`;
  const executable = resolve(__dirname, '../../bin/agent-bridge-windows-job.exe');
  const script = `const fs=require('fs'),{spawn}=require('child_process');const t=setInterval(()=>{if(!fs.existsSync(${JSON.stringify(gate)}))return;clearInterval(t);const c=spawn(process.execPath,['-e','setInterval(()=>{},1000)'],{stdio:'ignore',windowsHide:true});fs.writeFileSync(${JSON.stringify(childFile)},String(c.pid));},10);`;
  const root = spawn(process.execPath, ['-e', script], { stdio: 'ignore', windowsHide: true });
  assert.ok(root.pid); const rootBirth = getProcessBirthId(root.pid), ownerBirth = getProcessBirthId(process.pid); assert.ok(rootBirth && ownerBirth);
  const binding = Buffer.from(JSON.stringify({ rootPid: String(root.pid), rootBirthId: rootBirth, jobName: job, prefix,
    ownerPid: String(process.pid), ownerBirthId: ownerBirth })).toString('base64');
  const guardian = spawn(executable, ['--protect-tree-v2', job, String(root.pid), rootBirth, prefix, binding], { stdio: 'ignore', windowsHide: true });
  let childPid = 0; let childBirth: string | undefined; let snapshot: Awaited<ReturnType<typeof sampleWindowsRepositoryDescendantIdentities>> | undefined;
  try {
    await waitForFile(prefix + '.bound'); writeFileSync(gate, 'spawn'); await waitForFile(childFile);
    childPid = Number(readFileSync(childFile, 'utf8')); childBirth = getProcessBirthId(childPid); assert.ok(childBirth);
    snapshot = await sampleWindowsRepositoryDescendantIdentities(root.pid, rootBirth);
    assert.ok(snapshot.some(item => item.pid === childPid && item.birthId === childBirth));
    assert.equal(stopWindowsProcessIdentity(childPid, childBirth), true);
    const name = `${childPid}.${childBirth}`;
    writeFileSync(prefix + '.register.' + name, 'register'); await waitForFile(prefix + '.accepted.' + name);
    writeFileSync(prefix + '.committed.' + name, 'committed');
    releaseWindowsRepositorySnapshot(snapshot); snapshot = undefined;
    root.kill(); await waitForProcessExit(root.pid, rootBirth); await waitForFile(prefix + '.drained');
    const guardianBirth = getProcessBirthId(guardian.pid!); assert.ok(guardianBirth);
    const seal = JSON.stringify({ binding, guardianPid: String(guardian.pid), guardianBirthId: guardianBirth, children: [name], finalScan: 'complete' });
    writeFileSync(prefix + '.seal', seal); await waitForFile(prefix + '.proof');
    assert.equal(JSON.parse(readFileSync(prefix + '.proof', 'utf8')).seal, seal);
  } finally {
    if (snapshot) releaseWindowsRepositorySnapshot(snapshot);
    if (childPid && childBirth) stopWindowsProcessIdentity(childPid, childBirth);
    if (root.exitCode === null) root.kill();
    if (guardian.exitCode === null) guardian.kill();
    rmSync(directory, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
  }
});

test('repository guardian can seal an exact handle already observed exited', { skip: !enabled }, async () => {
  const directory = mkdtempSync(join(tmpdir(), 'mesh-guardian-signalled-'));
  const executable = resolve(__dirname, '../../bin/agent-bridge-windows-job.exe');
  const roots = [0, 1].map(() => spawn(process.execPath, ['-e', 'setInterval(()=>{},1000)'], { stdio: 'ignore', windowsHide: true }));
  const child = spawn(process.execPath, ['-e', 'setInterval(()=>{},1000)'], { stdio: 'ignore', windowsHide: true });
  assert.ok(child.pid && roots[0].pid && roots[1].pid);
  const childBirth = getProcessBirthId(child.pid), ownerBirth = getProcessBirthId(process.pid);
  const rootBirths = roots.map(item => getProcessBirthId(item.pid!));
  assert.ok(childBirth && ownerBirth && rootBirths[0] && rootBirths[1]);
  const entries = roots.map((item, index) => {
    const prefix = join(directory, 'guardian' + index), job = `Local\\MeshSignalled-${process.pid}-${Date.now()}-${index}`;
    const binding = Buffer.from(JSON.stringify({ rootPid: String(item.pid), rootBirthId: rootBirths[index], jobName: job, prefix,
      ownerPid: String(process.pid), ownerBirthId: ownerBirth })).toString('base64');
    const guardian = spawn(executable, ['--protect-tree-v2', job, String(item.pid), rootBirths[index]!, prefix, binding], { stdio: 'ignore', windowsHide: true });
    return { prefix, job, binding, guardian };
  });
  try {
    await Promise.all(entries.map(item => waitForFile(item.prefix + '.bound')));
    const name = `${child.pid}.${childBirth}`;
    writeFileSync(entries[0].prefix + '.register.' + name, 'register');
    await waitForFile(entries[0].prefix + '.accepted.' + name);
    writeFileSync(entries[0].prefix + '.committed.' + name, 'committed');
    assert.equal(stopWindowsProcessIdentity(child.pid, childBirth), true);
    writeFileSync(entries[1].prefix + '.register.' + name, 'register');
    await waitForFile(entries[1].prefix + '.accepted.' + name);
    writeFileSync(entries[1].prefix + '.committed.' + name, 'committed');
    roots[1].kill(); await waitForProcessExit(roots[1].pid!, rootBirths[1]!);
    await waitForFile(entries[1].prefix + '.drained');
    const guardianBirth = getProcessBirthId(entries[1].guardian.pid!); assert.ok(guardianBirth);
    const seal = JSON.stringify({ binding: entries[1].binding, guardianPid: String(entries[1].guardian.pid), guardianBirthId: guardianBirth, children: [name], finalScan: 'complete' });
    writeFileSync(entries[1].prefix + '.seal', seal);
    await waitForFile(entries[1].prefix + '.proof');
    assert.equal(JSON.parse(readFileSync(entries[1].prefix + '.proof', 'utf8')).seal, seal);
  } finally {
    for (const item of entries) if (item.guardian.exitCode === null) item.guardian.kill();
    for (const item of roots) if (item.exitCode === null) item.kill();
    if (child.exitCode === null) child.kill();
    rmSync(directory, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
  }
});

test('repository guardian preserves held handles when another candidate cannot be opened', { skip: !enabled }, async () => {
  const directory = mkdtempSync(join(tmpdir(), 'mesh-guardian-unconfirmed-'));
  const prefix = join(directory, 'guardian');
  const job = `Local\\AgentMeshUnconfirmedTest-${process.pid}-${Date.now()}`;
  const executable = resolve(__dirname, '../../bin/agent-bridge-windows-job.exe');
  const root = spawn(process.execPath, ['-e', 'setInterval(()=>{},1000)'], { stdio: 'ignore', windowsHide: true });
  const witnessed = spawn(process.execPath, ['-e', 'setInterval(()=>{},1000)'], { stdio: 'ignore', windowsHide: true });
  assert.ok(root.pid && witnessed.pid);
  const rootBirth = getProcessBirthId(root.pid), witnessBirth = getProcessBirthId(witnessed.pid), ownerBirth = getProcessBirthId(process.pid);
  assert.ok(rootBirth && witnessBirth && ownerBirth);
  const binding = Buffer.from(JSON.stringify({ rootPid: String(root.pid), rootBirthId: rootBirth, jobName: job, prefix,
    ownerPid: String(process.pid), ownerBirthId: ownerBirth })).toString('base64');
  const guardian = spawn(executable, ['--protect-tree-v2', job, String(root.pid), rootBirth, prefix, binding], { stdio: 'ignore', windowsHide: true });
  try {
    await waitForFile(prefix + '.bound');
    const known = `${witnessed.pid}.${witnessBirth}`;
    writeFileSync(prefix + '.register.' + known, 'register'); await waitForFile(prefix + '.accepted.' + known);
    writeFileSync(prefix + '.committed.' + known, 'committed');
    const missing = '2147483000.134400000000000001';
    writeFileSync(prefix + '.register.' + missing, 'register'); await waitForFile(prefix + '.unconfirmed.' + missing);
    assert.equal(guardian.exitCode, null, 'the original guardian retains its root and previously acknowledged handle');
    assert.equal(existsSync(prefix + '.accepted.' + missing), false);
    assert.match(readFileSync(prefix + '.unconfirmed.' + missing, 'utf8'), /unavailable|identity-mismatch/);
    root.kill(); await waitForProcessExit(root.pid, rootBirth);
    assert.equal(stopWindowsProcessIdentity(witnessed.pid, witnessBirth), true);
    await delay(150);
    assert.equal(guardian.exitCode, null);
    assert.equal(existsSync(prefix + '.drained'), false, 'an unresolved registration prevents closure');
    assert.equal(existsSync(prefix + '.proof'), false);
  } finally {
    if (root.exitCode === null) root.kill();
    if (witnessed.exitCode === null) witnessed.kill();
    if (guardian.exitCode === null) guardian.kill();
    rmSync(directory, { recursive: true, force: true, maxRetries: 20, retryDelay: 100 });
  }
});

test('sealed repository guardian does not publish while its registered out-of-Job process is alive', { skip: !enabled }, async () => {
  const directory = mkdtempSync(join(tmpdir(), 'mesh-sealed-guardian-outside-'));
  const prefix = join(directory, 'guardian');
  const job = `Local\\AgentMeshSealedTest-${process.pid}-${Date.now()}`;
  const executable = resolve(__dirname, '../../bin/agent-bridge-windows-job.exe');
  const root = spawn(process.execPath, ['-e', 'setInterval(()=>{},1000)'], { stdio: 'ignore', windowsHide: true });
  const outside = spawn(process.execPath, ['-e', 'setInterval(()=>{},1000)'], { stdio: 'ignore', windowsHide: true });
  assert.ok(root.pid && outside.pid);
  const rootBirth = getProcessBirthId(root.pid); const outsideBirth = getProcessBirthId(outside.pid); const ownerBirth = getProcessBirthId(process.pid);
  assert.ok(rootBirth && outsideBirth && ownerBirth);
  const binding = Buffer.from(JSON.stringify({ rootPid: String(root.pid), rootBirthId: rootBirth, jobName: job, prefix,
    ownerPid: String(process.pid), ownerBirthId: ownerBirth })).toString('base64');
  const guardian = spawn(executable, ['--protect-tree-v2', job, String(root.pid), rootBirth!, prefix, binding], { stdio: 'ignore', windowsHide: true });
  const exited = new Promise<number | null>(resolveExit => guardian.once('exit', resolveExit));
  try {
    await waitForFile(prefix + '.bound');
    assert.equal(spawnSync(executable, ['--query-tree-member', job, String(outside.pid), outsideBirth!], { windowsHide: true }).status, 3);
    const name = `${outside.pid}.${outsideBirth}`;
    writeFileSync(prefix + '.register.' + name, 'register'); await waitForFile(prefix + '.accepted.' + name);
    writeFileSync(prefix + '.committed.' + name, 'committed');
    const guardianBirth = getProcessBirthId(guardian.pid!); assert.ok(guardianBirth);
    const seal = JSON.stringify({ binding, guardianPid: String(guardian.pid), guardianBirthId: guardianBirth, children: [name], finalScan: 'complete' });
    root.kill(); await waitForProcessExit(root.pid!, rootBirth!);
    assert.equal(spawnSync(executable, ['--query-tree', job], { windowsHide: true }).status, 0);
    await delay(150);
    assert.equal(existsSync(prefix + '.proof'), false, 'an active out-of-Job handle blocks proof publication');
    assert.equal(stopWindowsProcessIdentity(outside.pid!, outsideBirth!), true);
    await waitForFile(prefix + '.drained');
    writeFileSync(prefix + '.seal', seal); await waitForFile(prefix + '.sealed');
    assert.equal(await exited, 0);
    const proof = JSON.parse(readFileSync(prefix + '.proof', 'utf8'));
    assert.equal(proof.seal, seal); assert.equal(proof.binding, binding); assert.equal(proof.result, 'exited'); assert.equal(proof.activeProcesses, 0);
  } finally {
    if (root.exitCode === null) root.kill();
    if (outside.exitCode === null) outside.kill();
    if (guardian.exitCode === null) guardian.kill();
    rmSync(directory, { recursive: true, force: true });
  }
});

test('repository guardian holds an acknowledged out-of-Job process until its exit', { skip: !enabled }, async () => {
  const directory = mkdtempSync(join(tmpdir(), 'mesh-repository-guardian-register-'));
  const prefix = join(directory, 'guardian');
  const job = `Local\\AgentMeshRepoGuardianTest-${process.pid}-${Date.now()}`;
  const executable = resolve(__dirname, '../../bin/agent-bridge-windows-job.exe');
  const root = spawn(process.execPath, ['-e', 'setInterval(()=>{},1000)'], { stdio: 'ignore', windowsHide: true });
  const outside = spawn(process.execPath, ['-e', 'setInterval(()=>{},1000)'], { stdio: 'ignore', windowsHide: true });
  assert.ok(root.pid && outside.pid);
  const rootBirth = getProcessBirthId(root.pid); const outsideBirth = getProcessBirthId(outside.pid);
  assert.ok(rootBirth && outsideBirth);
  const guardian = spawn(executable, ['--protect-tree', job, String(root.pid), rootBirth!, prefix], { stdio: ['ignore', 'ignore', 'pipe'], windowsHide: true });
  let error = ''; guardian.stderr!.on('data', data => { error += String(data); });
  const exited = new Promise<number | null>(resolveExit => guardian.once('exit', resolveExit));
  try {
    await waitForFile(prefix + '.bound');
    assert.equal(spawnSync(executable, ['--query-tree-member', job, String(outside.pid), outsideBirth!], { windowsHide: true }).status, 3);
    const requestName = `${outside.pid}.${outsideBirth}`;
    writeFileSync(prefix + '.register.' + requestName, 'register');
    await waitForFile(prefix + '.accepted.' + requestName);
    const guardianBirth = getProcessBirthId(guardian.pid!); assert.ok(guardianBirth);
    assert.equal(readFileSync(prefix + '.accepted.' + requestName, 'utf8'), `${outside.pid}:${outsideBirth}:${guardian.pid}:${guardianBirth}:${job}`);
    writeFileSync(prefix + '.committed.' + requestName, 'committed');
    root.kill(); await waitForProcessExit(root.pid!, rootBirth!);
    assert.equal(spawnSync(executable, ['--query-tree', job], { windowsHide: true }).status, 0);
    await delay(150); assert.equal(guardian.exitCode, null, 'the out-of-Job handle remains active');
    assert.equal(stopWindowsProcessIdentity(outside.pid!, outsideBirth!), true);
    assert.equal(await exited, 0, error);
  } finally {
    if (root.exitCode === null) root.kill();
    if (outside.exitCode === null) outside.kill();
    if (guardian.exitCode === null) guardian.kill();
    rmSync(directory, { recursive: true, force: true });
  }
});

test('experimental guardian retains a registered process outside its Job until its exact handle exits', { skip: !enabled }, async () => {
  const directory = mkdtempSync(join(tmpdir(), 'mesh-guardian-witness-'));
  const prefix = join(directory, 'guardian');
  const job = `Local\\AgentMeshWitnessTest-${process.pid}-${Date.now()}`;
  const executable = resolve(__dirname, '../../bin/agent-bridge-windows-job.exe');
  const root = spawn(process.execPath, ['-e', 'setInterval(() => {}, 1000)'], { windowsHide: true, stdio: 'ignore' });
  const outside = spawn(process.execPath, ['-e', 'setInterval(() => {}, 1000)'], { windowsHide: true, stdio: 'ignore' });
  assert.ok(root.pid && outside.pid);
  const rootBirth = getProcessBirthId(root.pid!); const outsideBirth = getProcessBirthId(outside.pid!);
  assert.ok(rootBirth && outsideBirth);
  const guardian = spawn(executable, ['--protect-tree-witness', job, String(root.pid), rootBirth!, prefix], { windowsHide: true, stdio: ['ignore', 'ignore', 'pipe'] });
  let guardianError = ''; guardian.stderr!.on('data', data => { guardianError += String(data); });
  const finished = new Promise<number | null>(resolveExit => guardian.once('exit', resolveExit));
  try {
    try { await waitForFile(prefix + '.bound'); } catch (error) { throw new Error(`${String(error)}; guardian: ${guardianError}`); }
    assert.equal(spawnSync(executable, ['--query-tree-member', job, String(root.pid), rootBirth!], { windowsHide: true }).status, 0);
    assert.equal(spawnSync(executable, ['--query-tree-member', job, String(outside.pid), outsideBirth!], { windowsHide: true }).status, 3);
    const name = `${outside.pid}.${outsideBirth}`;
    writeFileSync(prefix + '.register.' + name, '');
    await waitForFile(prefix + '.accepted.' + name);
    writeFileSync(prefix + '.close-registration', '');
    await waitForFile(prefix + '.registration-closed');
    root.kill(); await waitForProcessExit(root.pid!, rootBirth!);
    assert.equal(spawnSync(executable, ['--query-tree', job], { windowsHide: true }).status, 0);
    await delay(150);
    assert.equal(existsSync(prefix + '.all-handles-exited'), false, 'an active out-of-Job process prevents completion');
    assert.equal(stopWindowsProcessIdentity(outside.pid!, outsideBirth!), true);
    assert.equal(await finished, 0);
    assert.equal(existsSync(prefix + '.all-handles-exited'), true);
  } finally {
    if (root.exitCode === null) root.kill();
    if (outside.exitCode === null) outside.kill();
    if (guardian.exitCode === null) guardian.kill();
    rmSync(directory, { recursive: true, force: true });
  }
});

test('native exit witness retains the exact process handle until exit', { skip: !enabled }, async () => {
  const directory = mkdtempSync(join(tmpdir(), 'mesh-exit-witness-'));
  const prefix = join(directory, 'witness');
  const target = spawn(process.execPath, ['-e', 'setInterval(() => {}, 1000)'], { windowsHide: true, stdio: 'ignore' });
  assert.ok(target.pid);
  const birth = getProcessBirthId(target.pid!);
  assert.ok(birth);
  const witness = spawn(resolve(__dirname, '../../bin/agent-bridge-windows-job.exe'),
    ['--witness-process', String(target.pid), birth!, prefix], { windowsHide: true, stdio: 'ignore' });
  const finished = new Promise<number | null>(resolveExit => witness.once('exit', resolveExit));
  try {
    await waitForFile(prefix + '.bound');
    assert.equal(readFileSync(prefix + '.bound', 'utf8'), `${target.pid}:${birth}`);
    assert.equal(existsSync(prefix + '.exited'), false);
    target.kill();
    assert.equal(await finished, 0);
    assert.equal(readFileSync(prefix + '.exited', 'utf8'), `${target.pid}:${birth}`);
  } finally {
    if (target.exitCode === null) target.kill();
    if (witness.exitCode === null) witness.kill();
    rmSync(directory, { recursive: true, force: true });
  }
});

test('native witness publishes no exit marker for mismatched identity or witness crash', { skip: !enabled }, async () => {
  const directory = mkdtempSync(join(tmpdir(), 'mesh-exit-witness-fail-'));
  const target = spawn(process.execPath, ['-e', 'setInterval(() => {}, 1000)'], { windowsHide: true, stdio: 'ignore' });
  assert.ok(target.pid);
  const birth = getProcessBirthId(target.pid!);
  assert.ok(birth);
  const executable = resolve(__dirname, '../../bin/agent-bridge-windows-job.exe');
  const wrongPrefix = join(directory, 'wrong');
  const wrong = spawn(executable, ['--witness-process', String(target.pid), '1', wrongPrefix], { windowsHide: true, stdio: 'ignore' });
  const wrongExit = new Promise<number | null>(resolveExit => wrong.once('exit', resolveExit));
  const crashPrefix = join(directory, 'crash');
  const witness = spawn(executable, ['--witness-process', String(target.pid), birth!, crashPrefix], { windowsHide: true, stdio: 'ignore' });
  const witnessExit = new Promise<number | null>(resolveExit => witness.once('exit', resolveExit));
  try {
    assert.notEqual(await wrongExit, 0);
    assert.equal(existsSync(wrongPrefix + '.bound'), false);
    await waitForFile(crashPrefix + '.bound');
    witness.kill();
    await witnessExit;
    target.kill();
    assert.equal(existsSync(crashPrefix + '.exited'), false);
  } finally {
    if (target.exitCode === null) target.kill();
    if (witness.exitCode === null) witness.kill();
    rmSync(directory, { recursive: true, force: true });
  }
});

test('native Windows snapshot binds exact live parent and child identities for tree stop', { skip: !enabled }, async () => {
  const parent = spawn(process.execPath, ['-e', `const {spawn}=require('child_process');const c=spawn(process.execPath,['-e','setInterval(()=>{},1000)'],{stdio:'ignore'});console.log(c.pid);setInterval(()=>{},1000)`],
    { stdio: ['ignore', 'pipe', 'ignore'], windowsHide: true });
  assert.ok(parent.pid);
  const childPid = await new Promise<number>((resolve, reject) => {
    let output = '';
    parent.stdout!.on('data', chunk => { output += String(chunk); if (output.includes('\n')) resolve(Number(output.trim())); });
    parent.once('error', reject);
  });
  const parentBirth = getProcessBirthId(parent.pid!);
  const childBirth = getProcessBirthId(childPid);
  assert.ok(parentBirth && childBirth);
  try {
    const descendants = await sampleWindowsDescendantIdentities(parent.pid!, parentBirth);
    assert.ok(descendants.some(item => item.pid === childPid && item.birthId === childBirth));
    await assert.rejects(sampleWindowsDescendantIdentities(parent.pid!, '1'));
    assert.equal(await stopVerifiedChildTree(parent.pid!, true, parent, parentBirth, 10_000), true);
    await waitForProcessExit(childPid, childBirth);
  } finally {
    if (parent.exitCode === null) parent.kill();
    if (probeProcessIdentity(childPid, childBirth) === 'alive') stopWindowsProcessIdentity(childPid, childBirth);
  }
});

test('Windows single-process stop checks birth on the termination handle', { skip: !enabled }, async () => {
  const child = spawn(process.execPath, ['-e', 'setInterval(() => {}, 1000)'], { windowsHide: true, stdio: 'ignore' });
  assert.ok(child.pid);
  const birth = getProcessBirthId(child.pid);
  assert.ok(birth);
  try {
    killPidTree(child.pid);
    assert.equal(probeProcessIdentity(child.pid, birth), 'alive', 'a bare historical PID cannot stop a process');
    assert.equal(stopWindowsProcessIdentity(child.pid, '1'), true, 'a different birth is treated as the original already gone');
    assert.equal(probeProcessIdentity(child.pid, birth), 'alive', 'a replacement is not terminated');
    assert.equal(stopWindowsProcessIdentity(child.pid, birth), true);
    await waitForProcessExit(child.pid, birth);
  } finally {
    if (child.exitCode === null) child.kill();
  }
});

async function waitForFile(file: string, timeoutMs = 10_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (existsSync(file)) return;
    await delay(10);
  }
  throw new Error(`Timed out waiting for ${file}`);
}

async function waitForProcessExit(pid: number, birthId: string, timeoutMs = 10_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (probeProcessIdentity(pid, birthId) === 'exited') return;
    await delay(20);
  }
  throw new Error(`Timed out waiting for process ${pid}/${birthId} to exit`);
}

function scopeIn(directory: string): WindowsJobBinding {
  return reserveWindowsProcessScope(directory, {
    threadId: 'thread_scope_test', runId: 'run_scope_test', operationId: 'op_scope_test',
    generation: 7, launchId: `launch_${Date.now()}_${Math.random()}`,
  });
}

function launch(scope: WindowsJobBinding, command: string, args: string[],
  ownerBirthId = getProcessBirthId(process.pid) || '') {
  assert.ok(ownerBirthId, 'owner must have a Windows process birth identity');
  return spawnWindowsJob(command, args, { stdio: ['ignore', 'ignore', 'ignore'], windowsHide: true },
    join(scope.prefix, '..'), ownerBirthId, undefined, scope);
}

function launchOwnedScope(directory: string, identity: { threadId: string; runId: string; operationId: string; generation: number; launchId: string },
  command: string, args: string[]) {
  const modulePath = require.resolve('../bridge/windows-job');
  const source = [
    `const { reserveWindowsProcessScope, spawnWindowsJob } = require(${JSON.stringify(modulePath)});`,
    `const { getProcessBirthId } = require(${JSON.stringify(require.resolve('../bridge/platform'))});`,
    `const fs = require('fs');`,
    `const directory = ${JSON.stringify(directory)};`,
    `const scope = reserveWindowsProcessScope(directory, ${JSON.stringify(identity)});`,
    `const child = spawnWindowsJob(${JSON.stringify(command)}, ${JSON.stringify(args)}, { stdio: ['ignore','ignore','ignore'], windowsHide: true }, directory, getProcessBirthId(process.pid), undefined, scope);`,
    `const timer = setInterval(() => { if (fs.existsSync(scope.prefix + '.bound')) { clearInterval(timer); process.stdout.write(JSON.stringify(scope) + '\\n'); } }, 10);`,
    `child.once('close', () => process.exit(0));`,
  ].join('\n');
  const owner = spawn(process.execPath, ['-e', source], { stdio: ['ignore', 'pipe', 'ignore'], windowsHide: true });
  let output = '';
  const scope = new Promise<WindowsJobBinding>((resolve, reject) => {
    owner.stdout?.on('data', chunk => {
      output += String(chunk);
      const newline = output.indexOf('\n');
      if (newline >= 0) {
        try { resolve(JSON.parse(output.slice(0, newline))); }
        catch (error) { reject(error); }
      }
    });
    owner.once('error', reject);
    owner.once('close', code => { if (!output.includes('\n')) reject(new Error(`scope owner exited before binding (${code})`)); });
  });
  return { owner, scope };
}

test('ordinary Windows scope receipts are identity-bound and fail closed', { skip: !enabled }, async () => {
  const directory = mkdtempSync(join(tmpdir(), 'mesh-process-scope-proof-'));
  try {
    const scope = scopeIn(directory);
    assert.equal(inspectWindowsProcessScope(scope), 'pending');
    const bound = { ...scope, pid: 123, birthId: '123456789' };
    writeFileSync(scope.prefix + '.bound', JSON.stringify(bound));
    assert.equal(inspectWindowsProcessScope(scope), 'pending');
    writeFileSync(scope.prefix + '.gate', 'allow');
    assert.equal(inspectWindowsProcessScope(scope), 'active');
    writeFileSync(scope.prefix + '.done', JSON.stringify({ ...scope, gate: 'closed', activeProcesses: 0,
      result: 'exited', completedAt: new Date().toISOString(), launcherPid: bound.pid, launcherBirthId: bound.birthId }));
    assert.equal(inspectWindowsProcessScope(scope), 'exited');
    writeFileSync(scope.prefix + '.gate', 'allow');
    writeFileSync(scope.prefix + '.done', JSON.stringify({ ...scope, gate: 'closed', activeProcesses: 0,
      result: 'not_started', completedAt: new Date().toISOString() }));
    assert.equal(inspectWindowsProcessScope(scope), 'unknown', 'a no-start receipt conflicts with an allow gate and no bound launcher');
    writeFileSync(scope.prefix + '.gate', 'stop');
    writeFileSync(scope.prefix + '.bound', JSON.stringify({ ...scope, pid: 123, birthId: '123456789' }));
    assert.equal(inspectWindowsProcessScope(scope), 'unknown', 'a terminal receipt must agree with the bound launcher identity');
    assert.equal(inspectWindowsProcessScope(scope, { ...scope, generation: 6 } as any), 'unknown');
    writeFileSync(scope.prefix + '.done', '{damaged');
    assert.equal(inspectWindowsProcessScope(scope), 'unknown');
  } finally { rmSync(directory, { recursive: true, force: true }); }
});

test('a matching scope receipt is the exit authority without re-probing its PIDs', { skip: !enabled }, () => {
  const directory = mkdtempSync(join(tmpdir(), 'mesh-process-scope-authority-'));
  try {
    const scope = scopeIn(directory);
    const bound = { ...scope, pid: 345, birthId: '23456789' };
    writeFileSync(scope.prefix + '.bound', JSON.stringify(bound));
    writeFileSync(scope.prefix + '.gate', 'allow');
    writeFileSync(scope.prefix + '.done', JSON.stringify({ ...scope, gate: 'closed', activeProcesses: 0,
      result: 'exited', completedAt: new Date().toISOString(), launcherPid: bound.pid, launcherBirthId: bound.birthId }));
    const run = {
      id: scope.runId, threadId: scope.threadId, operationId: scope.operationId, generation: scope.generation,
      owner: { pid: 12, birthId: 'owner' }, child: { pid: 345, birthId: bound.birthId },
      state: 'active', step: 'executing', startedAt: new Date().toISOString(), registeredAt: new Date().toISOString(),
      subtrees: [{ root: { pid: 345, birthId: bound.birthId }, descendants: [{ pid: 456, birthId: 'descendant' }], windowsJob: scope }],
      processScopes: [scope],
    } as any;
    const probed: number[] = [];
    const result = assessRunLaunchEvidence(run, pid => { probed.push(pid); return 'exited'; });
    assert.equal(result.safeToClean, true);
    assert.deepEqual(probed, [12], 'the owner identity remains checked; scoped root and descendant PIDs are not re-probed');
    const unlinkedBoundLauncher = { ...run, child: undefined, subtrees: [] };
    assert.equal(hasAuthoritativeProcessScopeExit(unlinkedBoundLauncher), false,
      'a helper receipt whose bound launcher is absent from the ledger subtree is not authoritative');
    assert.equal(assessRunLaunchEvidence(unlinkedBoundLauncher, () => 'exited').safeToClean, false);
    const interrupted = { ...run, state: 'stopping', unconfirmed: true };
    assert.equal(hasAuthoritativeProcessScopeExit(interrupted), true);
    probed.length = 0;
    assert.equal(assessRunLaunchEvidence(interrupted, pid => { probed.push(pid); return 'exited'; }).safeToClean, true,
      'a complete exact scope receipt resolves stale subtree uncertainty after restart');
    assert.deepEqual(probed, [12]);

    const next = scopeIn(directory);
    next.runId = scope.runId;
    next.operationId = scope.operationId;
    next.generation = scope.generation;
    next.threadId = scope.threadId;
    writeFileSync(scope.prefix + '.bound', JSON.stringify({ ...scope, pid: 345, birthId: '23456789' }));
    writeFileSync(scope.prefix + '.gate', 'allow');
    writeFileSync(scope.prefix + '.done', JSON.stringify({ ...scope, gate: 'closed', activeProcesses: 0,
      result: 'exited', completedAt: new Date().toISOString(), launcherPid: 345, launcherBirthId: '23456789' }));
    const sequential = { ...run, state: 'stopping', unconfirmed: true,
      processScopes: [scope, next] };
    assert.equal(inspectWindowsProcessScope(next), 'pending');
    assert.equal(assessRunLaunchEvidence(sequential, () => 'exited').safeToClean, false,
      'an older launch receipt cannot settle a run with a later reserved launch still pending');
  } finally { rmSync(directory, { recursive: true, force: true }); }
});

test('launcher mismatch stays unknown in controller inspection and blocks the next child registration', { skip: !enabled }, async () => {
  const fixture = await setupFixture();
  const directory = mkdtempSync(join(tmpdir(), 'mesh-process-scope-ledger-mismatch-'));
  try {
    const thread = createThread('thread_scope_mismatch_admission');
    thread.status = 'running';
    const old = reserveWindowsProcessScope(directory, { threadId: thread.threadId, runId: 'mismatch-run',
      operationId: thread.execution!.operationId, generation: 1, launchId: 'old-launch' });
    writeFileSync(old.prefix + '.bound', JSON.stringify({ ...old, pid: 99, birthId: '991' }));
    writeFileSync(old.prefix + '.gate', 'allow');
    writeFileSync(old.prefix + '.done', JSON.stringify({ ...old, gate: 'closed', activeProcesses: 0,
      result: 'exited', completedAt: new Date().toISOString(), launcherPid: 99, launcherBirthId: '991' }));
    thread.execution!.run = { id: 'mismatch-run', threadId: thread.threadId,
      operationId: thread.execution!.operationId, generation: 1, role: 'developer',
      owner: { pid: process.pid, birthId: getProcessBirthId(process.pid) }, child: { pid: 12, birthId: '345' },
      state: 'active', step: 'executing', registeredAt: new Date().toISOString(), startedAt: new Date().toISOString(),
      processScopes: [old], subtrees: [{ root: { pid: 12, birthId: '345' }, descendants: [], windowsJob: old }] } as any;
    await fixture.addRunnableThread(thread);
    const inspected = fixture.controller.inspectRunProcesses(thread.execution!.run);
    assert.equal(inspected.childStatus, 'unknown');
    assert.equal(inspected.subtreeStatus, 'unknown');

    const next = reserveWindowsProcessScope(join(directory, 'next'), { threadId: thread.threadId, runId: 'mismatch-run',
      operationId: thread.execution!.operationId, generation: 1, launchId: 'next-launch' });
    await fixture.controller.reserveProcessScope(next as any, { phase: 'develop', round: 1 });
    const child = launch(next, process.execPath, ['-e', 'setInterval(() => {}, 30000)']);
    const childClosed = new Promise<void>(resolve => child.once('close', () => resolve()));
    await waitForFile(next.prefix + '.bound');
    const result = await registerRunChildV2({ taskStore: fixture.store, threadId: thread.threadId,
      identity: { runId: 'mismatch-run', operationId: thread.execution!.operationId, generation: 1,
        phase: 'develop', round: 1, role: 'developer' }, childPid: child.pid!,
      childBirthId: getProcessBirthId(child.pid!), childProcess: child, childDescendants: [], stopTimeoutMs: 2_000 });
    assert.equal(result.success, false);
    assert.equal(result.inProgress, true);
    assert.match(result.error || '', /already owns child/);
    assert.equal(await stopWindowsJob(next, 5_000), true);
    await childClosed;
  } finally {
    await fixture.cleanup();
    rmSync(directory, { recursive: true, force: true });
  }
});

test('a reserved scope can publish safe no-start evidence exactly once', { skip: !enabled }, () => {
  const directory = mkdtempSync(join(tmpdir(), 'mesh-process-scope-not-started-'));
  try {
    const scope = scopeIn(directory);
    assert.equal(recordWindowsScopeNotStarted(scope), true);
    assert.equal(inspectWindowsProcessScope(scope), 'exited');
    assert.equal(recordWindowsScopeNotStarted(scope), true, 'repeating the same terminal no-start publication is idempotent');
    assert.equal(inspectWindowsProcessScope(scope, { ...scope, generation: scope.generation! + 1 } as any), 'unknown');
  } finally { rmSync(directory, { recursive: true, force: true }); }
});

test('local pre-helper cancellation needs explicit no-helper knowledge to publish no-start', { skip: !enabled }, () => {
  const directory = mkdtempSync(join(tmpdir(), 'mesh-process-scope-pre-helper-stop-'));
  try {
    const scope = scopeIn(directory);
    assert.equal(requestWindowsJobStop(scope), true);
    assert.equal(inspectWindowsProcessScope(scope), 'pending');
    assert.equal(recordWindowsScopeNotStarted(scope), false, 'a stop gate alone is not recovery evidence');
    assert.equal(inspectWindowsProcessScope(scope), 'pending');
    assert.equal(recordWindowsScopeNotStarted(scope, true), true, 'the local creator may attest it never spawned the helper');
    assert.equal(inspectWindowsProcessScope(scope), 'exited');
    assert.equal(recordWindowsScopeNotStarted(scope, true), true, 'publishing the same no-start receipt is idempotent');
  } finally { rmSync(directory, { recursive: true, force: true }); }
});

test('local deletion settlement accepts exact no-start proof while the resident owner stays alive', { skip: !enabled }, async () => {
  const fixture = await setupFixture();
  const directory = mkdtempSync(join(tmpdir(), 'mesh-process-scope-local-delete-'));
  try {
    const scope = scopeIn(directory);
    assert.equal(recordWindowsScopeNotStarted(scope), true);
    const run = {
      id: scope.runId, threadId: scope.threadId, operationId: scope.operationId, generation: scope.generation,
      owner: { pid: process.pid, birthId: getProcessBirthId(process.pid) }, state: 'stopping', step: 'spawning',
      startedAt: new Date().toISOString(), processScopes: [scope],
    } as any;
    (fixture.controller as any).activeExecutions.set(scope.threadId, { abort() {}, settled: Promise.resolve() });
    assert.equal(await fixture.controller.stopDeletedRun(scope.threadId!, run), true,
      'local worker settlement plus matching no-start receipt is sufficient even though its controller owner is resident');
    writeFileSync(scope.prefix + '.done', '{damaged');
    assert.equal(await fixture.controller.stopDeletedRun(scope.threadId!, run), false,
      'a missing or damaged terminal receipt must retain task resources');
  } finally {
    (fixture.controller as any).activeExecutions.clear();
    await fixture.cleanup();
    rmSync(directory, { recursive: true, force: true });
  }
});

test('stop wins the blocked-start gate and a closed scope cannot be reopened', { skip: !enabled }, async () => {
  const directory = mkdtempSync(join(tmpdir(), 'mesh-process-scope-cancel-'));
  try {
    const scope = scopeIn(directory);
    const marker = join(directory, 'must-not-start.txt');
    const child = launch(scope, process.execPath, ['-e', `require('fs').writeFileSync(${JSON.stringify(marker)}, 'started')`]);
    const closed = new Promise<void>(resolve => child.once('close', () => resolve()));
    await waitForFile(scope.prefix + '.bound');
    assert.equal(await stopWindowsJob(scope, 10_000), true);
    assert.throws(() => startWindowsJob(child), /closed|no longer active/);
    await closed;
    assert.equal(inspectWindowsProcessScope(scope), 'exited');
    assert.equal(existsSync(marker), false);
  } finally { rmSync(directory, { recursive: true, force: true }); }
});

test('controller pause invalidates a durable reservation before release and retains an unreceipted run', { skip: !enabled }, async () => {
  const fixture = await setupFixture();
  try {
    const thread = createThread('thread_scope_pause_race', 'develop');
    thread.status = 'running';
    thread.artifactDir = join(fixture.dir, 'tasks', thread.threadId);
    thread.execution = {
      version: 2, revision: 1, operationId: 'scope-pause-operation', phase: 'develop', round: 1,
      generation: 1, attempt: 1, autoRetriesUsed: 0,
      budget: { limitMs: 120_000, spentActiveMs: 0, maxAutoRetries: 2 },
      run: { id: 'scope-pause-run', threadId: thread.threadId, operationId: 'scope-pause-operation',
        generation: 1, role: 'developer', owner: { pid: process.pid, birthId: getProcessBirthId(process.pid) },
        state: 'starting', step: 'spawning', spawnIntentAt: new Date().toISOString(), startedAt: new Date().toISOString() },
    };
    await fixture.addRunnableThread(thread);
    const scope = reserveWindowsProcessScope(join(thread.artifactDir, 'worker_log'), {
      threadId: thread.threadId, runId: 'scope-pause-run', operationId: 'scope-pause-operation', generation: 1, launchId: 'pause-race-launch',
    });
    await fixture.controller.reserveProcessScope(scope as any, { phase: 'develop', round: 1 });
    const marker = join(fixture.dir, 'pause-race-business-marker');
    const child = launch(scope, process.execPath, ['-e', `require('fs').writeFileSync(${JSON.stringify(marker)}, 'started')`]);
    const childClosed = new Promise<void>(resolve => child.once('close', () => resolve()));
    await waitForFile(scope.prefix + '.bound');

    await fixture.controller.pauseExecution(thread.threadId, 'race pause');
    assert.equal(readFileSync(scope.prefix + '.gate', 'utf8'), 'stop');
    await stopWindowsJob(scope, 10_000);
    assert.equal(inspectWindowsProcessScope(scope), 'exited');
    assert.equal(existsSync(marker), false, 'pause wins before the task code can pass the helper gate');
    const second = reserveWindowsProcessScope(join(thread.artifactDir, 'worker_log'), {
      threadId: thread.threadId, runId: 'scope-pause-run', operationId: 'scope-pause-operation', generation: 1, launchId: 'pause-race-launch-2',
    });
    await assert.rejects(fixture.controller.reserveProcessScope(second as any, { phase: 'develop', round: 1 }), /invalidated/);
    const current = fixture.store.getTask(thread.threadId)!;
    assert.equal(current.execution?.run?.state, 'stopping');
    assert.equal(current.execution?.run?.processScopes?.length, 1);
    await childClosed;
  } finally { await fixture.cleanup(); }
});

test('real helper stopped after .bound publishes not-started and lets the local worker settle pause', { skip: !enabled }, async () => {
  const fixture = await setupFixture();
  let release!: () => void;
  let signalBound!: () => void;
  const barrier = new Promise<void>(resolve => { release = resolve; });
  const helperBound = new Promise<void>(resolve => { signalBound = resolve; });
  let scope: WindowsJobBinding | undefined;
  try {
    const thread = createThread('thread_scope_helper_pause_race');
    thread.artifactDir = join(fixture.dir, 'tasks', thread.threadId);
    await fixture.addRunnableThread(thread);
    fixture.runner.setOnExecute(async options => {
      scope = reserveWindowsProcessScope(join(thread.artifactDir!, 'worker_log'), {
        threadId: thread.threadId, runId: options.executionIdentity.runId,
        operationId: options.executionIdentity.operationId, generation: options.executionIdentity.generation,
        launchId: 'helper-pause-race',
      });
      await options.onProcessScopeReserved(scope);
      const child = spawnWindowsJob(process.execPath, ['-e', `require('fs').writeFileSync(${JSON.stringify(join(fixture.dir, 'helper-pause-marker'))}, 'started')`],
        { stdio: ['ignore', 'ignore', 'ignore'], windowsHide: true }, join(thread.artifactDir!, 'worker_log'),
        getProcessBirthId(process.pid)!, undefined, scope);
      const closed = new Promise<void>(resolve => child.once('close', () => resolve()));
      await waitForFile(scope!.prefix + '.bound');
      signalBound();
      const binding = options.onChildPid(child.pid, child, getProcessBirthId(child.pid!));
      await barrier;
      await Promise.resolve(binding).catch(() => undefined);
      await options.onChildPid(undefined, child, getProcessBirthId(child.pid!));
      await closed;
      return { exitCode: -1, error: 'helper was stopped before business launch', assessment: { success: false, errorCode: 'EXECUTION_ERROR' } } as any;
    });

    const started = await fixture.controller.startExecution(thread.threadId, 'develop');
    assert.equal(started.started, true);
    await helperBound;
    assert.equal(inspectWindowsProcessScope(scope!), 'pending');
    const pause = fixture.controller.pauseExecution(thread.threadId, 'pause at bound helper barrier');
    const deadline = Date.now() + 5_000;
    while (fixture.store.reloadTask(thread.threadId)?.execution?.run?.state !== 'stopping' && Date.now() < deadline) await delay(10);
    assert.equal(fixture.store.reloadTask(thread.threadId)?.execution?.run?.state, 'stopping');
    release();
    await pause;
    await fixture.controller.waitForActiveExecutions(5_000);
    const receipt = JSON.parse(readFileSync(scope!.prefix + '.done', 'utf8'));
    const bound = JSON.parse(readFileSync(scope!.prefix + '.bound', 'utf8'));
    assert.equal(receipt.result, 'not_started');
    assert.equal(receipt.gate, 'closed');
    assert.equal(receipt.scopeId, scope!.scopeId);
    assert.equal(receipt.threadId, thread.threadId);
    assert.equal(receipt.runId, started.run!.id);
    assert.equal(receipt.operationId, started.run!.operationId);
    assert.equal(receipt.generation, started.run!.generation);
    assert.equal(receipt.launchId, scope!.launchId);
    assert.equal(receipt.launcherPid, bound.pid);
    assert.equal(receipt.launcherBirthId, bound.birthId);
    assert.equal(inspectWindowsProcessScope(scope!), 'exited');
    assert.equal(existsSync(join(fixture.dir, 'helper-pause-marker')), false);
    const settled = fixture.store.reloadTask(thread.threadId)!;
    assert.equal(settled.status, 'paused');
    assert.equal(settled.execution?.run, undefined);
  } finally {
    release();
    await fixture.controller.waitForActiveExecutions(5_000);
    await fixture.cleanup();
  }
});

test('real helper not-started proof requires its bound launcher and the gate it observed', { skip: !enabled }, async () => {
  const directory = mkdtempSync(join(tmpdir(), 'mesh-process-scope-receipt-tamper-'));
  const marker = join(directory, 'must-not-start');
  let stoppedHelper: ReturnType<typeof launch> | undefined;
  let allowedFailure: ReturnType<typeof launch> | undefined;
  try {
    const stopped = scopeIn(directory);
    stoppedHelper = launch(stopped,
      process.execPath, ['-e', `require('fs').writeFileSync(${JSON.stringify(marker)}, 'started')`]);
    const stoppedClosed = new Promise<void>(resolve => stoppedHelper!.once('close', () => resolve()));
    await waitForFile(stopped.prefix + '.bound');
    assert.equal(requestWindowsJobStop(stopped), true);
    await stoppedClosed;
    const boundText = readFileSync(stopped.prefix + '.bound', 'utf8');
    const receipt = JSON.parse(readFileSync(stopped.prefix + '.done', 'utf8'));
    assert.equal(receipt.result, 'not_started');
    assert.equal(receipt.notStartedPhase, 'stopped_before_allow');
    assert.equal(receipt.observedGate, 'stop');
    assert.equal(receipt.launcherPid, JSON.parse(boundText).pid);
    assert.equal(receipt.launcherBirthId, JSON.parse(boundText).birthId);
    assert.equal(inspectWindowsProcessScope(stopped), 'exited');
    const run = { id: stopped.runId, threadId: stopped.threadId, operationId: stopped.operationId,
      generation: stopped.generation, state: 'stopping', step: 'starting', unconfirmed: true,
      owner: { pid: process.pid, birthId: getProcessBirthId(process.pid) }, processScopes: [stopped],
      subtrees: [] } as any;
    assert.equal(hasAuthoritativeProcessScopeExit(run), true);
    assert.equal(assessRunLaunchEvidence(run, () => 'exited').safeToClean, true);

    unlinkSync(stopped.prefix + '.bound');
    assert.equal(inspectWindowsProcessScope(stopped), 'unknown', 'a helper receipt carrying launcher identity cannot become a no-helper proof when .bound is missing');
    assert.equal(hasAuthoritativeProcessScopeExit(run), false);
    assert.equal(assessRunLaunchEvidence(run, () => 'exited').safeToClean, false);

    writeFileSync(stopped.prefix + '.bound', boundText);
    writeFileSync(stopped.prefix + '.gate', 'allow');
    assert.equal(inspectWindowsProcessScope(stopped), 'unknown', 'the current gate must match the helper-observed stop');
    assert.equal(hasAuthoritativeProcessScopeExit(run), false);
    assert.equal(assessRunLaunchEvidence(run, () => 'exited').safeToClean, false);
    assert.equal(existsSync(marker), false);

    const allowed = scopeIn(directory);
    allowedFailure = launch(allowed, join(directory, 'missing-business-command.exe'), []);
    const allowedClosed = new Promise<void>(resolve => allowedFailure!.once('close', () => resolve()));
    await waitForFile(allowed.prefix + '.bound');
    startWindowsJob(allowedFailure);
    await allowedClosed;
    const allowedReceipt = JSON.parse(readFileSync(allowed.prefix + '.done', 'utf8'));
    assert.equal(allowedReceipt.result, 'not_started');
    assert.equal(allowedReceipt.notStartedPhase, 'launch_failed_after_allow');
    assert.equal(allowedReceipt.observedGate, 'allow');
    assert.equal(inspectWindowsProcessScope(allowed), 'exited', 'native evidence may prove a bound helper failed to create a business process after allow');
    const allowedRun = { ...run, id: allowed.runId, threadId: allowed.threadId, operationId: allowed.operationId,
      generation: allowed.generation, processScopes: [allowed] };
    assert.equal(hasAuthoritativeProcessScopeExit(allowedRun), true);
    assert.equal(assessRunLaunchEvidence(allowedRun, () => 'exited').safeToClean, true);
  } finally {
    for (const child of [stoppedHelper, allowedFailure]) {
      if (child && child.exitCode === null && child.signalCode === null) child.kill();
    }
    rmSync(directory, { recursive: true, force: true });
  }
});

test('real owner exit racing scope stop preserves not-started proof and repeated close is inert', { skip: !enabled }, async () => {
  const directory = mkdtempSync(join(tmpdir(), 'mesh-process-scope-owner-stop-race-'));
  const marker = join(directory, 'must-not-start');
  const owners: Array<ReturnType<typeof spawn>> = [];
  try {
    await Promise.all(Array.from({ length: 8 }, async (_, index) => {
      const threadId = `thread_scope_owner_race_${index}`;
      const ownerAndScope = launchOwnedScope(join(directory, `race-${index}`), {
        threadId, runId: `owner-race-${index}`, operationId: `owner-race-op-${index}`, generation: 1,
        launchId: `owner-race-launch-${index}`,
      }, process.execPath, ['-e', `require('fs').writeFileSync(${JSON.stringify(marker + '-' + index)}, 'started')`]);
      const { owner, scope: scopePromise } = ownerAndScope;
      owners.push(owner);
      assert.ok(owner.pid);
      const ownerClosed = new Promise<void>(resolve => owner.once('close', () => resolve()));
      const scope = await scopePromise;
      const ownerBirthId = getProcessBirthId(owner.pid!);
      assert.ok(ownerBirthId, 'spawned owner must have a stable birth identity');
      owner.kill();
      assert.equal(requestWindowsJobStop(scope), true);
      await Promise.all([ownerClosed, waitForFile(scope.prefix + '.done')]);
      const receipt = JSON.parse(readFileSync(scope.prefix + '.done', 'utf8'));
      await waitForProcessExit(receipt.launcherPid, receipt.launcherBirthId);
      assert.equal(receipt.result, 'not_started');
      assert.ok(['stopped_before_allow', 'owner_exit_before_gate'].includes(receipt.notStartedPhase));
      assert.equal(receipt.launcherPid, JSON.parse(readFileSync(scope.prefix + '.bound', 'utf8')).pid);
      assert.equal(inspectWindowsProcessScope(scope), 'exited', `race ${index} must preserve a consistent no-start receipt`);
      const run = { id: scope.runId, threadId: scope.threadId, operationId: scope.operationId,
        generation: scope.generation, state: 'stopping', step: 'starting', unconfirmed: true,
        owner: { pid: owner.pid, birthId: ownerBirthId }, processScopes: [scope], subtrees: [] } as any;
      assert.equal(hasAuthoritativeProcessScopeExit(run), true);
      assert.equal(assessRunLaunchEvidence(run, () => 'exited').safeToClean, true);
      assert.equal(existsSync(marker + '-' + index), false, 'the business process must remain gated');
    }));

    const ownerAndScope = launchOwnedScope(directory, {
      threadId: 'thread_scope_owner_close_first', runId: 'owner-close-first', operationId: 'owner-close-first-op',
      generation: 1, launchId: 'owner-close-first-launch',
    }, process.execPath, ['-e', `require('fs').writeFileSync(${JSON.stringify(marker + '-closed-first')}, 'started')`]);
    const { owner, scope: scopePromise } = ownerAndScope;
    owners.push(owner);
    assert.ok(owner.pid);
    const ownerClosed = new Promise<void>(resolve => owner.once('close', () => resolve()));
    const scope = await scopePromise;
    const ownerBirthId = getProcessBirthId(owner.pid!);
    assert.ok(ownerBirthId);
    owner.kill();
    await Promise.all([ownerClosed, waitForFile(scope.prefix + '.done')]);
    const receipt = JSON.parse(readFileSync(scope.prefix + '.done', 'utf8'));
    await waitForProcessExit(receipt.launcherPid, receipt.launcherBirthId);
    assert.equal(inspectWindowsProcessScope(scope), 'exited');
    assert.equal(existsSync(scope.prefix + '.gate'), false);
    assert.equal(requestWindowsJobStop(scope), true, 'a repeated stop after terminal publication is idempotent');
    assert.equal(existsSync(scope.prefix + '.gate'), false, 'late close must not mutate the completed evidence');
    assert.equal(inspectWindowsProcessScope(scope), 'exited');
    const run = { id: scope.runId, threadId: scope.threadId, operationId: scope.operationId,
      generation: scope.generation, state: 'stopping', step: 'starting', unconfirmed: true,
      owner: { pid: owner.pid, birthId: ownerBirthId }, processScopes: [scope], subtrees: [] } as any;
    assert.equal(hasAuthoritativeProcessScopeExit(run), true);
    assert.equal(assessRunLaunchEvidence(run, () => 'exited').safeToClean, true);
    assert.equal(existsSync(marker + '-closed-first'), false);
  } finally {
    for (const owner of owners) {
      if (owner.exitCode === null && owner.signalCode === null) owner.kill();
    }
    rmSync(directory, { recursive: true, force: true });
  }
});

test('real controller worker finally retains missing scopes, accepts proven no-start, and checks every serial reservation', { skip: !enabled }, async () => {
  for (const scenario of ['missing', 'no-start', 'serial-missing'] as const) {
    const fixture = await setupFixture();
    let release!: () => void;
    let signalReserved!: () => void;
    const barrier = new Promise<void>(resolve => { release = resolve; });
    const reserved = new Promise<void>(resolve => { signalReserved = resolve; });
    const scopes: WindowsJobBinding[] = [];
    try {
      const thread = createThread(`thread_scope_worker_${scenario}`);
      thread.artifactDir = join(fixture.dir, 'tasks', thread.threadId);
      await fixture.addRunnableThread(thread);
      fixture.runner.setOnExecute(async options => {
        const makeScope = (launchId: string) => reserveWindowsProcessScope(join(thread.artifactDir!, 'worker_log'), {
          threadId: thread.threadId, runId: options.executionIdentity.runId,
          operationId: options.executionIdentity.operationId, generation: options.executionIdentity.generation, launchId,
        });
        const first = makeScope('worker-launch-1');
        await options.onProcessScopeReserved(first);
        scopes.push(first);
        if (scenario === 'serial-missing') {
          assert.equal(recordWindowsScopeNotStarted(first), true);
          const second = makeScope('worker-launch-2');
          await options.onProcessScopeReserved(second);
          scopes.push(second);
        }
        signalReserved();
        await barrier;
        if (scenario === 'no-start') assert.equal(recordWindowsScopeNotStarted(first, true), true);
        return { exitCode: -1, error: 'synthetic spawn failure', assessment: { success: false, errorCode: 'EXECUTION_ERROR' } } as any;
      });

      const started = await fixture.controller.startExecution(thread.threadId, 'develop');
      assert.equal(started.started, true);
      await reserved;
      const pause = fixture.controller.pauseExecution(thread.threadId, 'pause during blocked runner');
      const stoppingDeadline = Date.now() + 5_000;
      while (fixture.store.reloadTask(thread.threadId)?.execution?.run?.state !== 'stopping' && Date.now() < stoppingDeadline) {
        await delay(10);
      }
      assert.equal(fixture.store.reloadTask(thread.threadId)?.execution?.run?.state, 'stopping');
      release();
      await pause;
      await fixture.controller.waitForActiveExecutions(5_000);

      const current = fixture.store.reloadTask(thread.threadId)!;
      if (scenario === 'no-start') {
        assert.equal(current.status, 'paused');
        assert.equal(current.execution?.run, undefined);
        assert.equal(inspectWindowsProcessScope(scopes[0]), 'exited');
      } else {
        assert.equal(current.status, 'paused');
        assert.equal(current.execution?.run?.state, 'stopping');
        assert.equal(current.execution?.run?.unconfirmed, true);
        assert.equal(current.execution?.run?.processScopes?.length, scopes.length);
        if (scenario === 'missing') assert.notEqual(inspectWindowsProcessScope(scopes[0]), 'exited');
        if (scenario === 'serial-missing') {
          assert.equal(inspectWindowsProcessScope(scopes[0]), 'exited');
          assert.notEqual(inspectWindowsProcessScope(scopes[1]), 'exited');
        }
      }
    } finally {
      release();
      await fixture.controller.waitForActiveExecutions(5_000);
      await fixture.cleanup();
    }
  }
});

test('review worker with a pending scope cannot consume or advance a wait-decision handoff', { skip: !enabled }, async () => {
  const fixture = await setupFixture();
  let release!: () => void;
  let signalReserved!: () => void;
  const barrier = new Promise<void>(resolve => { release = resolve; });
  const reserved = new Promise<void>(resolve => { signalReserved = resolve; });
  let scope: WindowsJobBinding | undefined;
  try {
    const thread = createThread('thread_scope_wait_decision', 'review');
    thread.status = 'reviewing';
    thread.artifactDir = join(fixture.dir, 'tasks', thread.threadId);
    await fixture.addRunnableThread(thread);
    fixture.runner.setOnExecute(async options => {
      scope = reserveWindowsProcessScope(join(thread.artifactDir!, 'worker_log'), {
        threadId: thread.threadId, runId: options.executionIdentity.runId,
        operationId: options.executionIdentity.operationId, generation: options.executionIdentity.generation,
        launchId: 'wait-decision-launch',
      });
      await options.onProcessScopeReserved(scope);
      signalReserved();
      await barrier;
      return { exitCode: 0, stdout: 'review output', extractedOutput: 'review output',
        assessment: { success: true, errorCode: 'OK', exitCode: 0 } } as any;
    });
    const started = await fixture.controller.startExecution(thread.threadId, 'review');
    assert.equal(started.started, true);
    await reserved;
    const current = fixture.store.reloadTask(thread.threadId)!;
    await fixture.store.transitionExecution(thread.threadId, current.execution!.revision, task => {
      task.status = 'wait_decision';
      task.execution!.run!.state = 'stopping';
      task.execution!.next = { phase: 'review', round: 1, sourceRunId: current.execution!.run!.id };
      task.decision = { id: 'scope-decision', question: 'wait?', status: 'pending', sourceRunId: current.execution!.run!.id } as any;
    });
    release();
    await fixture.controller.waitForActiveExecutions(5_000);
    const settled = fixture.store.reloadTask(thread.threadId)!;
    assert.equal(inspectWindowsProcessScope(scope!), 'pending');
    assert.equal(settled.status, 'wait_decision');
    assert.equal(settled.execution?.run?.id, started.run?.id);
    assert.equal(settled.execution?.run?.state, 'stopping');
    assert.equal(settled.execution?.run?.unconfirmed, true);
    assert.equal(settled.execution?.next?.sourceRunId, started.run?.id);
    assert.equal(settled.execution?.phase, 'review');
  } finally {
    release();
    await fixture.controller.waitForActiveExecutions(5_000);
    await fixture.cleanup();
  }
});

test('delete race closes a bound blocked scope and records run proof only after local settlement', { skip: !enabled }, async () => {
  const fixture = await setupFixture();
  try {
    const thread = createThread('thread_scope_delete_race', 'develop');
    thread.status = 'running';
    thread.artifactDir = join(fixture.dir, 'tasks', thread.threadId);
    thread.execution = {
      version: 2, revision: 1, operationId: 'scope-delete-operation', phase: 'develop', round: 1,
      generation: 1, attempt: 1, autoRetriesUsed: 0,
      budget: { limitMs: 120_000, spentActiveMs: 0, maxAutoRetries: 2 },
      run: { id: 'scope-delete-run', threadId: thread.threadId, operationId: 'scope-delete-operation',
        generation: 1, role: 'developer', owner: { pid: process.pid, birthId: getProcessBirthId(process.pid) },
        state: 'starting', step: 'spawning', spawnIntentAt: new Date().toISOString(), startedAt: new Date().toISOString() },
    };
    await fixture.addRunnableThread(thread);
    const scope = reserveWindowsProcessScope(join(thread.artifactDir, 'worker_log'), {
      threadId: thread.threadId, runId: 'scope-delete-run', operationId: 'scope-delete-operation', generation: 1, launchId: 'delete-race-launch',
    });
    await fixture.controller.reserveProcessScope(scope as any, { phase: 'develop', round: 1 });
    const marker = join(fixture.dir, 'delete-race-business-marker');
    const child = launch(scope, process.execPath, ['-e', `require('fs').writeFileSync(${JSON.stringify(marker)}, 'started')`]);
    const childClosed = new Promise<void>(resolve => child.once('close', () => resolve()));
    await waitForFile(scope.prefix + '.bound');
    const launcherBirthId = child.pid ? getProcessBirthId(child.pid) : undefined;
    assert.ok(child.pid && launcherBirthId);
    let current = fixture.store.getTask(thread.threadId)!;
    await fixture.store.transitionExecution(thread.threadId, current.execution!.revision, task => {
      const run = task.execution!.run!;
      run.child = { pid: child.pid!, birthId: launcherBirthId! };
      run.state = 'active';
      run.step = 'executing';
      run.registeredAt = new Date().toISOString();
      run.subtrees = [{ root: { pid: child.pid!, birthId: launcherBirthId! }, descendants: [], windowsJob: scope as any }];
    });

    let settle!: () => void;
    const settled = new Promise<void>(resolve => { settle = resolve; });
    (fixture.controller as any).activeExecutions.set(thread.threadId, {
      settled,
      abort() { void windowsJobProcessScope.settle(scope as any, 'stop', 10_000).then(() => settle()); },
    });
    const control = new TaskControlService(fixture.store, fixture.runner as any, undefined, fixture.dir,
      () => ({ success: true, entries: [] } as any));
    const deleted = await control.deleteTask(thread.threadId, 'delete scope race');
    await childClosed;
    assert.equal(deleted.status, 'DELETED');
    assert.equal(existsSync(marker), false, 'deletion wins before blocked business code is released');
    const tombstones = readFileSync(join(fixture.dir, 'deleted_tasks.log'), 'utf8');
    assert.match(tombstones, /"runExitProof"\s*:/, 'only a locally settled, exact scope receipt may publish run exit proof');
  } finally {
    (fixture.controller as any).activeExecutions.clear();
    await fixture.cleanup();
  }
});

test('valid Job exit receipt covers descendants after the launcher root exits', { skip: !enabled }, async () => {
  const directory = mkdtempSync(join(tmpdir(), 'mesh-process-scope-tree-'));
  try {
    const scope = scopeIn(directory);
    const marker = join(directory, 'late-descendant.txt');
    const childScript = `setTimeout(() => require('fs').writeFileSync(${JSON.stringify(marker)}, 'survived'), 3500)`;
    const rootScript = `const {spawn}=require('child_process');const c=spawn(process.execPath,['-e',${JSON.stringify(childScript)}],{stdio:'ignore',detached:true});c.unref();process.exit(0)`;
    const child = launch(scope, process.execPath, ['-e', rootScript]);
    await waitForFile(scope.prefix + '.bound');
    assert.equal(inspectWindowsProcessScope(scope), 'pending');
    startWindowsJob(child);
    await new Promise<void>((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error('Job launcher did not settle')), 10_000);
      child.once('close', () => { clearTimeout(timer); resolve(); });
    });
    const receipt = JSON.parse(readFileSync(scope.prefix + '.done', 'utf8'));
    assert.equal(receipt.scopeId, scope.scopeId);
    assert.equal(receipt.runId, scope.runId);
    assert.equal(receipt.generation, scope.generation);
    assert.equal(receipt.gate, 'closed');
    assert.equal(receipt.activeProcesses, 0);
    assert.equal(inspectWindowsProcessScope(scope), 'exited');
    await delay(4000);
    assert.equal(existsSync(marker), false, 'the detached Job descendant must not outlive the scope receipt');
  } finally { rmSync(directory, { recursive: true, force: true }); }
});

test('a crashed launcher without a terminal receipt remains protected', { skip: !enabled }, async () => {
  const directory = mkdtempSync(join(tmpdir(), 'mesh-process-scope-crash-'));
  try {
    const scope = scopeIn(directory);
    const child = launch(scope, process.execPath, ['-e', 'setTimeout(() => {}, 30000)']);
    await waitForFile(scope.prefix + '.bound');
    assert.equal(inspectWindowsProcessScope(scope), 'pending');
    const closed = new Promise<void>(resolve => child.once('close', () => resolve()));
    child.kill();
    await closed;
    assert.notEqual(inspectWindowsProcessScope(scope), 'exited');
  } finally { rmSync(directory, { recursive: true, force: true }); }
});

test('v2 bootstrap, developer and reviewer runner paths all durably reserve their Windows scope', { skip: !enabled }, async () => {
  const fixture = await setupFixture();
  try {
    const thread = createThread('thread_scope_phase_paths', 'review');
    thread.initiatorAgent = 'claude_code';
    thread.status = 'queued';
    thread.artifactDir = join(fixture.dir, 'tasks', thread.threadId);
    thread.reviewBootstrap = { phase: 'pending', attempts: 0 };
    thread.execution = {
      version: 2, revision: 1, operationId: 'scope-bootstrap-operation', phase: 'review', round: 1,
      purpose: 'bootstrap', generation: 1, attempt: 1, autoRetriesUsed: 0,
      budget: { limitMs: 120_000, spentActiveMs: 0, maxAutoRetries: 2 },
      run: { id: 'scope-bootstrap-run', threadId: thread.threadId, operationId: 'scope-bootstrap-operation',
        generation: 1, role: 'reviewer', owner: { pid: process.pid, birthId: getProcessBirthId(process.pid) },
        state: 'starting', step: 'spawning', startedAt: new Date().toISOString() },
    };
    await fixture.addRunnableThread(thread);
    assert.equal(writeReviewerBootstrapToken({ threadId: thread.threadId, token: 'scope-bootstrap-token',
      agent: thread.initiatorAgent, createdAt: new Date().toISOString() }, fixture.dir, thread.artifactDir), true);

    const reservations: Array<{ phase: string; purpose?: string; scope: WindowsJobBinding }> = [];
    fixture.runner.setOnExecute(async (options) => {
      assert.equal(typeof options.onProcessScopeReserved, 'function', `missing scope callback for ${options.role}`);
      const identity = options.executionIdentity;
      const scope = reserveWindowsProcessScope(join(thread.artifactDir!, 'worker_log'), {
        threadId: thread.threadId, runId: identity.runId, operationId: identity.operationId,
        generation: identity.generation, launchId: `phase-${reservations.length}`,
      });
      await options.onProcessScopeReserved(scope);
      reservations.push({ phase: identity.phase, purpose: fixture.store.getTask(thread.threadId)?.execution?.purpose, scope });
      if (options.role === 'bootstrap') {
        await confirmReviewerBootstrapTask(fixture.store, thread.threadId,
          { token: 'scope-bootstrap-token' }, fixture.dir);
      } else if (options.role === 'reviewer') {
        const current = fixture.store.getTask(thread.threadId)!;
        current.status = 'completed';
        fixture.store.upsertTask(current);
      }
      return { exitCode: 0, stdout: 'scope phase output', extractedOutput: 'scope phase output', actualSessionId: options.receiverSessionId,
        assessment: { success: true, errorCode: 'OK', exitCode: 0 } } as any;
    });

    const bootstrapIdentity = { runId: 'scope-bootstrap-run', operationId: 'scope-bootstrap-operation',
      generation: 1, phase: 'review' as const, round: 1, role: 'reviewer' as const };
    const bootstrap = await fixture.callbackManager.launchReviewerBootstrap(thread, undefined, bootstrapIdentity as any);
    assert.equal(bootstrap.confirmed, true, bootstrap.error || 'bootstrap did not confirm');
    assert.equal(reservations.length, 1);
    assert.equal(reservations[0].purpose, 'bootstrap');

    let current = fixture.store.getTask(thread.threadId)!;
    await fixture.store.transitionExecution(thread.threadId, current.execution!.revision, task => {
      task.status = 'running';
      task.execution!.phase = 'develop';
      task.execution!.purpose = undefined;
      task.execution!.operationId = 'scope-develop-operation';
      task.execution!.run = { id: 'scope-develop-run', threadId: task.threadId, operationId: 'scope-develop-operation',
        generation: 1, role: 'developer', owner: { pid: process.pid, birthId: getProcessBirthId(process.pid) },
        state: 'starting', step: 'spawning', startedAt: new Date().toISOString() };
      task.execution!.run!.processScopes = [];
    });
    current = fixture.store.getTask(thread.threadId)!;
    const developScope = reserveWindowsProcessScope(join(thread.artifactDir, 'worker_log'), {
      threadId: thread.threadId, runId: 'scope-develop-run', operationId: 'scope-develop-operation', generation: 1, launchId: 'phase-develop',
    });
    await fixture.controller.reserveProcessScope(developScope as any, { phase: 'develop', round: 1 });
    reservations.push({ phase: 'develop', scope: developScope });
    assert.equal(fixture.store.getTask(thread.threadId)?.execution?.run?.processScopes?.[0].scopeId, developScope.scopeId);

    current = fixture.store.getTask(thread.threadId)!;
    await fixture.store.transitionExecution(thread.threadId, current.execution!.revision, task => {
      task.status = 'reviewing';
      task.execution!.phase = 'review';
      task.execution!.operationId = 'scope-review-operation';
      task.execution!.run = { id: 'scope-review-run', threadId: task.threadId, operationId: 'scope-review-operation',
        generation: 1, role: 'reviewer', owner: { pid: process.pid, birthId: getProcessBirthId(process.pid) },
        state: 'starting', step: 'spawning', startedAt: new Date().toISOString() };
      task.execution!.run!.processScopes = [];
    });
    current = fixture.store.getTask(thread.threadId)!;
    const review = await fixture.callbackManager.launchReviewer(current, current.rounds[0], undefined, {
      runId: 'scope-review-run', operationId: 'scope-review-operation', generation: 1, phase: 'review', round: 1, role: 'reviewer',
    });
    assert.equal(review.success, true);
    assert.equal(reservations.length, 3);
    assert.equal(reservations[1].phase, 'develop');
    assert.equal(reservations[2].purpose, undefined);
  } finally { await fixture.cleanup(); }
});
