import { ChildProcess, spawn, SpawnOptions } from 'child_process';
import { randomUUID } from 'crypto';
import { closeSync, existsSync, fsyncSync, linkSync, mkdirSync, readFileSync, renameSync, unlinkSync, writeFileSync, openSync, writeSync } from 'fs';
import { basename, isAbsolute, join, resolve } from 'path';
import { requestWindowsMergeHost } from './windows-merge-host';
import type { NativeMergeRunIdentity } from './mesh-file-lock';

export interface WindowsJobBinding {
  backend?: 'windows-job';
  id: string;
  scopeId?: string;
  prefix: string;
  threadId?: string;
  runId?: string;
  operationId?: string;
  generation?: number;
  launchId?: string;
  sharedJobName?: string;
  purpose?: 'plan_pm';
  ownerPid?: number;
  ownerBirthId?: string;
  launchFence?: 'pm-create-v1';
}

export type ProcessScopeState = 'pending' | 'active' | 'exited' | 'unknown';
export interface ProcessScopeInspection {
  state: ProcessScopeState;
  result?: 'not_started' | 'exited';
  launcher?: { pid: number; birthId: string };
}

export interface WindowsJobScopeIdentity {
  threadId: string;
  runId: string;
  operationId: string;
  generation: number;
  launchId: string;
}

/** Reserves a serializable reference before a launcher or business process is created. */
export function reserveWindowsProcessScope(directory: string, identity: WindowsJobScopeIdentity): WindowsJobBinding {
  if (!identity.threadId || !identity.runId || !identity.operationId || !Number.isSafeInteger(identity.generation) ||
      identity.generation < 1 || !identity.launchId) throw new Error('Cannot reserve a Windows process scope without a complete run and launch identity.');
  const id = randomUUID();
  mkdirSync(directory, { recursive: true });
  return { backend: 'windows-job', id, scopeId: id, prefix: resolve(join(directory, 'bridge-job-' + id)), ...identity };
}

export function inspectWindowsProcessScope(scope: WindowsJobBinding, expected?: WindowsJobScopeIdentity): ProcessScopeState {
  return inspectWindowsProcessScopeEvidence(scope, expected).state;
}

export function windowsProcessScopeBoundMatches(scope: WindowsJobBinding, pid: number, birthId: string): boolean {
  if (!Number.isSafeInteger(pid) || pid <= 0 || !/^\d+$/.test(birthId)) return false;
  const evidence = inspectWindowsProcessScopeEvidence(scope);
  return evidence.launcher?.pid === pid && evidence.launcher.birthId === birthId;
}

/** Waits outside the task write lock for the helper's atomic launcher binding receipt. */
export async function waitWindowsProcessScopeBound(
  scope: WindowsJobBinding,
  pid: number,
  birthId: string,
  timeoutMs = 10_000,
): Promise<boolean> {
  const deadline = Date.now() + Math.max(0, Math.min(timeoutMs, 30_000));
  do {
    if (windowsProcessScopeBoundMatches(scope, pid, birthId)) return true;
    if (existsSync(scope.prefix + '.done') && !existsSync(scope.prefix + '.bound.tmp')) return false;
    await new Promise(resolve => setTimeout(resolve, 20));
  } while (Date.now() < deadline);
  return windowsProcessScopeBoundMatches(scope, pid, birthId);
}

/** Publishes terminal no-start evidence only when this process never created a launcher. */
export function recordWindowsScopeNotStarted(scope: WindowsJobBinding, helperDefinitelyNotCreated = false): boolean {
  if (validJob(scope) && scope.backend === 'windows-job' && existsSync(scope.prefix + '.done')) {
    const existing = inspectWindowsProcessScopeEvidence(scope);
    if (existing.state === 'exited' && existing.result === 'not_started' && !existing.launcher) return true;
  }
  let gate: string | undefined;
  try { if (existsSync(scope.prefix + '.gate')) gate = readFileSync(scope.prefix + '.gate', 'utf8'); } catch { return false; }
  if (!validJob(scope) || scope.backend !== 'windows-job' || !scope.scopeId || scope.scopeId !== scope.id ||
      !scope.threadId || !scope.runId || !scope.operationId || !Number.isSafeInteger(scope.generation) || scope.generation! < 1 || !scope.launchId ||
      existsSync(scope.prefix + '.bound') || existsSync(scope.prefix + '.bound.tmp') ||
      (gate !== undefined && !(helperDefinitelyNotCreated && gate === 'stop')) || existsSync(scope.prefix + '.gate.allow.tmp') ||
      existsSync(scope.prefix + '.gate.stop.tmp') || existsSync(scope.prefix + '.done')) return false;
  const receipt = {
    receiptSource: 'bridge-no-helper-v1', helperCreated: false,
    threadId: scope.threadId, runId: scope.runId, operationId: scope.operationId, generation: scope.generation,
    launchId: scope.launchId, scopeId: scope.scopeId, gate: 'closed', activeProcesses: 0, result: 'not_started',
    completedAt: new Date().toISOString(),
  };
  const temporary = scope.prefix + '.done.tmp';
  try {
    writeFileSync(temporary, JSON.stringify(receipt), { flag: 'wx' });
    const fd = openSync(temporary, 'r+');
    try { fsyncSync(fd); } finally { closeSync(fd); }
    renameSync(temporary, scope.prefix + '.done');
    return true;
  } catch { return false; }
}

export function inspectWindowsProcessScopeEvidence(scope: WindowsJobBinding, expected?: WindowsJobScopeIdentity): ProcessScopeInspection {
  if (!validJob(scope) || scope.backend !== 'windows-job' || !scope.scopeId || scope.scopeId !== scope.id ||
      !scope.threadId || !scope.runId || !scope.operationId || !Number.isSafeInteger(scope.generation) || scope.generation! < 1 || !scope.launchId ||
      (expected && !sameScopeIdentity(scope, expected))) return { state: 'unknown' };
  try {
    if (existsSync(scope.prefix + '.done.tmp') || existsSync(scope.prefix + '.bound.tmp') ||
        existsSync(scope.prefix + '.gate.allow.tmp') || existsSync(scope.prefix + '.gate.stop.tmp')) return { state: 'unknown' };
    if (existsSync(scope.prefix + '.done')) {
      const receipt = JSON.parse(readFileSync(scope.prefix + '.done', 'utf8'));
      if (!sameScopeIdentity(receipt, scope) || receipt.scopeId !== scope.scopeId ||
          receipt.gate !== 'closed' || receipt.activeProcesses !== 0 ||
          !['not_started', 'exited'].includes(receipt.result) || typeof receipt.completedAt !== 'string' ||
          !Number.isFinite(Date.parse(receipt.completedAt))) return { state: 'unknown' };
      const hasLauncherPid = Object.prototype.hasOwnProperty.call(receipt, 'launcherPid');
      const hasLauncherBirthId = Object.prototype.hasOwnProperty.call(receipt, 'launcherBirthId');
      if (hasLauncherPid !== hasLauncherBirthId) return { state: 'unknown' };
      if (receipt.result === 'not_started') {
        const gateExists = existsSync(scope.prefix + '.gate');
        const currentGate = gateExists ? readFileSync(scope.prefix + '.gate', 'utf8') : undefined;
        if (receipt.receiptSource === 'bridge-no-helper-v1') {
          if (receipt.helperCreated !== false || hasLauncherPid || existsSync(scope.prefix + '.bound') ||
              (gateExists && currentGate !== 'stop')) return { state: 'unknown' };
          return { state: 'exited', result: 'not_started' };
        }
        if (receipt.receiptSource === 'windows-job-helper-v1') {
          if (!hasLauncherPid || !Number.isSafeInteger(receipt.launcherPid) || receipt.launcherPid <= 0 ||
              !/^\d+$/.test(String(receipt.launcherBirthId || ''))) return { state: 'unknown' };
          const phase = receipt.notStartedPhase;
          const observedGate = receipt.observedGate;
          if (phase === 'before_bound_failure') {
            if (existsSync(scope.prefix + '.bound') || (gateExists && currentGate !== 'stop') || observedGate !== 'absent') return { state: 'unknown' };
            return { state: 'exited', result: 'not_started', launcher: { pid: receipt.launcherPid, birthId: receipt.launcherBirthId } };
          }
          if (!existsSync(scope.prefix + '.bound')) return { state: 'unknown' };
          const bound = JSON.parse(readFileSync(scope.prefix + '.bound', 'utf8'));
          if (!sameScopeIdentity(bound, scope) || bound.scopeId !== scope.scopeId ||
              !Number.isSafeInteger(bound.pid) || bound.pid <= 0 || !/^\d+$/.test(String(bound.birthId || '')) ||
              receipt.launcherPid !== bound.pid || receipt.launcherBirthId !== bound.birthId) return { state: 'unknown' };
          const allowedPhase = (phase === 'stopped_before_allow' && observedGate === 'stop' && currentGate === 'stop') ||
            ((phase === 'cancelled_after_allow' || phase === 'launch_failed_after_allow') && observedGate === 'allow' && currentGate === 'allow') ||
            ((phase === 'gate_wait_ended' || phase === 'owner_exit_before_gate') && observedGate === 'absent' &&
              (!gateExists || currentGate === 'stop'));
          if (!allowedPhase) return { state: 'unknown' };
          return { state: 'exited', result: 'not_started', launcher: { pid: bound.pid, birthId: bound.birthId } };
        }
        return { state: 'unknown' };
      }
      if (existsSync(scope.prefix + '.bound')) {
        const bound = JSON.parse(readFileSync(scope.prefix + '.bound', 'utf8'));
        if (!sameScopeIdentity(bound, scope) || bound.scopeId !== scope.scopeId ||
            !Number.isSafeInteger(bound.pid) || bound.pid <= 0 || !/^\d+$/.test(String(bound.birthId || '')) ||
            receipt.launcherPid !== bound.pid || receipt.launcherBirthId !== bound.birthId) return { state: 'unknown' };
        if (receipt.result === 'exited' && (!existsSync(scope.prefix + '.gate') || readFileSync(scope.prefix + '.gate', 'utf8') !== 'allow')) {
          return { state: 'unknown' };
        }
        if (existsSync(scope.prefix + '.gate') && !['allow', 'stop'].includes(readFileSync(scope.prefix + '.gate', 'utf8'))) {
          return { state: 'unknown' };
        }
        return { state: 'exited', result: receipt.result, launcher: { pid: bound.pid, birthId: bound.birthId } };
      } else if (receipt.result !== 'not_started' || (existsSync(scope.prefix + '.gate') && readFileSync(scope.prefix + '.gate', 'utf8') !== 'stop')) return { state: 'unknown' };
      if (receipt.result === 'exited' && (!existsSync(scope.prefix + '.gate') || readFileSync(scope.prefix + '.gate', 'utf8') !== 'allow')) {
        return { state: 'unknown' };
      }
      return { state: 'exited', result: receipt.result };
    }
    if (existsSync(scope.prefix + '.bound')) {
      const bound = JSON.parse(readFileSync(scope.prefix + '.bound', 'utf8'));
      if (!sameScopeIdentity(bound, scope) || bound.scopeId !== scope.scopeId ||
          !Number.isSafeInteger(bound.pid) || bound.pid <= 0 || !/^\d+$/.test(String(bound.birthId || ''))) return { state: 'unknown' };
      if (!existsSync(scope.prefix + '.gate')) return { state: 'pending', launcher: { pid: bound.pid, birthId: bound.birthId } };
      const gate = readFileSync(scope.prefix + '.gate', 'utf8');
      if (gate === 'stop') return { state: 'pending', launcher: { pid: bound.pid, birthId: bound.birthId } };
      if (gate !== 'allow') return { state: 'unknown' };
      return { state: 'active', launcher: { pid: bound.pid, birthId: bound.birthId } };
    }
    return { state: 'pending' };
  } catch { return { state: 'unknown' }; }
}

function sameScopeIdentity(left: any, right: Partial<WindowsJobScopeIdentity>): boolean {
  return left?.threadId === right.threadId && left?.runId === right.runId &&
    left?.operationId === right.operationId && left?.generation === right.generation &&
    left?.launchId === right.launchId;
}

function publishScopeGate(scope: WindowsJobBinding, value: 'allow' | 'stop'): boolean {
  const target = scope.prefix + '.gate';
  const temporary = target + '.' + value + '.tmp';
  let created = false;
  try {
    const fd = openSync(temporary, 'wx');
    created = true;
    try {
      writeSync(fd, value, undefined, 'utf8');
      fsyncSync(fd);
    } finally { closeSync(fd); }
    // Hard-link publication is atomic and fails if another action already owns .gate.
    // renameSync may replace an existing destination on Windows, which would reopen a closed gate.
    linkSync(temporary, target);
    unlinkSync(temporary);
    return true;
  } catch {
    if (created && existsSync(target)) {
      try { unlinkSync(temporary); } catch {}
    }
    return false;
  }
}

export interface WindowsMergeJobLease {
  mutexName: string; token: string; statePath: string; jobName: string; hostPid: number; hostBirthId: string; identity: NativeMergeRunIdentity;
}

export async function spawnWindowsMergeJob(
  command: string,
  args: readonly string[],
  options: SpawnOptions,
  receiptDirectory: string,
  ownerBirthId: string,
  lease: WindowsMergeJobLease,
): Promise<ChildProcess> {
  if (!ownerBirthId) throw new Error('Cannot launch a Windows Job without the controller birthId.');
  const id = randomUUID();
  mkdirSync(receiptDirectory, { recursive: true });
  const prefix = resolve(join(receiptDirectory, 'bridge-job-' + id));
  const reserved = await requestWindowsMergeHost('reserve', lease.mutexName, lease.token, 5_000, lease.statePath,
    lease.identity as unknown as Record<string, unknown>, { id, prefix, jobName: lease.jobName }, undefined,
    { pid: lease.hostPid, birthId: lease.hostBirthId });
  if (reserved.status !== 'reserved') throw new Error(`Native merge host refused process-creation reservation: ${reserved.error || reserved.status}`);
  const mode = `shared-job:${lease.jobName}${options.shell ? ':cmd' : ''}`;
  const child = spawn(executable, [prefix, String(process.pid), ownerBirthId, mode, `host:${lease.hostPid}:${lease.hostBirthId}`, command, ...args], {
    ...options, detached: true, shell: false, windowsVerbatimArguments: false,
  });
  jobs.set(child, { id, prefix, sharedJobName: lease.jobName });
  return child;
}

const jobs = new WeakMap<ChildProcess, WindowsJobBinding>();
const executable = resolve(__dirname, '../../bin/agent-bridge-windows-job.exe');

export function spawnWindowsJob(
  command: string,
  args: readonly string[],
  options: SpawnOptions,
  receiptDirectory: string,
  ownerBirthId: string,
  sharedJobName?: string,
  scope?: WindowsJobBinding,
): ChildProcess {
  if (!ownerBirthId) throw new Error('Cannot launch a Windows Job without the controller birthId.');
  const generatedId = randomUUID();
  const reserved = scope || { id: generatedId, prefix: resolve(join(receiptDirectory, 'bridge-job-' + generatedId)) };
  const { id, prefix } = reserved;
  mkdirSync(receiptDirectory, { recursive: true });
  const mode = sharedJobName ? `shared-job:${sharedJobName}${options.shell ? ':cmd' : ''}`
    : reserved.backend === 'windows-job' ? `scope:${reserved.purpose === 'plan_pm' ? 'pm:' : ''}${options.shell ? 'cmd' : 'direct'}`
      : (options.shell ? 'cmd' : 'direct');
  const scopeArgument = reserved.backend === 'windows-job' ? Buffer.from(JSON.stringify(reserved), 'utf8').toString('base64') : '';
  const child = spawn(executable, [prefix, String(process.pid), ownerBirthId,
    mode, ...(scopeArgument ? [scopeArgument] : []), command, ...args], {
    ...options, detached: true, shell: false, windowsVerbatimArguments: false,
  });
  jobs.set(child, { ...reserved, id, prefix, sharedJobName });
  return child;
}

export function windowsJobOf(child?: ChildProcess): WindowsJobBinding | undefined {
  return child && jobs.get(child);
}

export function startWindowsJob(child?: ChildProcess): void {
  const job = windowsJobOf(child);
  if (job?.backend === 'windows-job') {
    if (!child || child.exitCode !== null || child.signalCode !== null) throw new Error('Windows process scope launcher is no longer active.');
    if (existsSync(job.prefix + '.done') || existsSync(job.prefix + '.stop')) throw new Error('Windows process scope is closed.');
    try {
      if (publishScopeGate(job, 'allow')) return;
      throw new Error('scope start gate already claimed');
    }
    catch {
      try { if (readFileSync(job.prefix + '.gate', 'utf8') !== 'allow') throw new Error('scope start was cancelled'); }
      catch { throw new Error('Windows process scope start gate is closed.'); }
    }
  } else if (job) writeFileSync(job.prefix + '.start', '');
}

export async function startWindowsMergeJob(child: ChildProcess | undefined, lease: WindowsMergeJobLease): Promise<void> {
  await bindWindowsMergeJob(child, lease);
  openWindowsMergeJob(child);
}

export async function bindWindowsMergeJob(child: ChildProcess | undefined, lease: WindowsMergeJobLease): Promise<{ pid: number; birthId: string }> {
  const job = windowsJobOf(child);
  if (!child || !job || job.sharedJobName !== lease.jobName || !child.pid) throw new Error('Merge launcher is missing its shared native Job identity.');
  const deadline = Date.now() + 10_000;
  while (!existsSync(job.prefix + '.bound')) {
    if (child.exitCode !== null || child.signalCode !== null || Date.now() >= deadline) throw new Error('Merge launcher did not confirm membership in the shared Job Object.');
    await new Promise(resolve => setTimeout(resolve, 10));
  }
  const bound = readFileSync(job.prefix + '.bound', 'utf8').trim().split(':');
  const pid = Number(bound[0]);
  const birthId = bound[1];
  if (pid !== child.pid || !/^\d+$/.test(birthId || '')) throw new Error('Merge launcher Job binding identity did not match the spawned process.');
  const reply = await requestWindowsMergeHost('register', lease.mutexName, lease.token, 5_000, lease.statePath,
    lease.identity as unknown as Record<string, unknown>, { id: job.id, pid, birthId, jobName: lease.jobName, prefix: job.prefix }, undefined,
    { pid: lease.hostPid, birthId: lease.hostBirthId });
  if (reply.status !== 'registered') throw new Error(`Native merge host refused launcher registration: ${reply.error || reply.status}`);
  return { pid, birthId };
}

export function openWindowsMergeJob(child: ChildProcess | undefined): void {
  const job = windowsJobOf(child);
  if (!child || !job || !job.sharedJobName) throw new Error('Cannot open an unbound Windows merge Job start gate.');
  writeFileSync(job.prefix + '.start', '');
}

export async function finishWindowsMergeJob(child: ChildProcess | undefined, lease: WindowsMergeJobLease): Promise<boolean> {
  const job = windowsJobOf(child);
  if (!child || !job || job.sharedJobName !== lease.jobName || !child.pid) return false;
  const bound = readFileSync(job.prefix + '.bound', 'utf8').trim().split(':');
  const reply = await requestWindowsMergeHost('finish', lease.mutexName, lease.token, 5_000, lease.statePath,
    lease.identity as unknown as Record<string, unknown>, { id: job.id, pid: Number(bound[0]), birthId: bound[1], jobName: lease.jobName, prefix: job.prefix }, undefined,
    { pid: lease.hostPid, birthId: lease.hostBirthId });
  return reply.status === 'finished';
}

function validJob(job: WindowsJobBinding): boolean {
  return /^[0-9a-f-]{36}$/.test(job.id) && typeof job.prefix === 'string' &&
    isAbsolute(job.prefix) && basename(job.prefix) === 'bridge-job-' + job.id;
}

export function requestWindowsJobStop(job: WindowsJobBinding): boolean {
  if (!validJob(job)) return false;
  try {
    if (job.backend === 'windows-job') {
      const terminal = inspectWindowsProcessScopeEvidence(job);
      if (terminal.state === 'exited') return true;
      try { if (publishScopeGate(job, 'stop')) return true; }
      catch {}
      try {
        if (readFileSync(job.prefix + '.gate', 'utf8') === 'allow') { writeFileSync(job.prefix + '.stop', ''); return true; }
        return readFileSync(job.prefix + '.gate', 'utf8') === 'stop';
      } catch { return false; }
    }
    writeFileSync(job.prefix + '.stop', '');
    return true;
  } catch {
    return false;
  }
}

export function windowsJobFinished(job: WindowsJobBinding): boolean {
  if (!validJob(job)) return false;
  if (job.backend === 'windows-job') return inspectWindowsProcessScope(job) === 'exited';
  try {
    return readFileSync(job.prefix + '.done', 'utf8') === '1';
  } catch {
    return false;
  }
}

export async function stopWindowsJob(job: WindowsJobBinding, timeoutMs: number, requestStop = true): Promise<boolean> {
  if (windowsJobFinished(job)) return true;
  if (requestStop && !requestWindowsJobStop(job)) return false;
  const deadline = Date.now() + Math.max(0, Math.min(timeoutMs, 120_000));
  while (Date.now() < deadline) {
    if (windowsJobFinished(job)) return true;
    await new Promise(resolve => setTimeout(resolve, 25));
  }
  return windowsJobFinished(job);
}
