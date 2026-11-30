import { ChildProcess, spawn, SpawnOptions } from 'child_process';
import { randomUUID } from 'crypto';
import { existsSync, mkdirSync, readFileSync, writeFileSync } from 'fs';
import { basename, isAbsolute, join, resolve } from 'path';
import { requestWindowsMergeHost } from './windows-merge-host';
import type { NativeMergeRunIdentity } from './mesh-file-lock';

export interface WindowsJobBinding {
  id: string;
  prefix: string;
  sharedJobName?: string;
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
  const child = spawn(executable, [prefix, String(process.pid), ownerBirthId, mode, command, ...args], {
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
): ChildProcess {
  if (!ownerBirthId) throw new Error('Cannot launch a Windows Job without the controller birthId.');
  const id = randomUUID();
  mkdirSync(receiptDirectory, { recursive: true });
  const prefix = resolve(join(receiptDirectory, 'bridge-job-' + id));
  const mode = sharedJobName ? `shared-job:${sharedJobName}${options.shell ? ':cmd' : ''}` : (options.shell ? 'cmd' : 'direct');
  const child = spawn(executable, [prefix, String(process.pid), ownerBirthId,
    mode, command, ...args], {
    ...options, detached: true, shell: false, windowsVerbatimArguments: false,
  });
  jobs.set(child, { id, prefix, sharedJobName });
  return child;
}

export function windowsJobOf(child?: ChildProcess): WindowsJobBinding | undefined {
  return child && jobs.get(child);
}

export function startWindowsJob(child?: ChildProcess): void {
  const job = windowsJobOf(child);
  if (job) writeFileSync(job.prefix + '.start', '');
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
    writeFileSync(job.prefix + '.stop', '');
    return true;
  } catch {
    return false;
  }
}

export function windowsJobFinished(job: WindowsJobBinding): boolean {
  if (!validJob(job)) return false;
  try {
    return readFileSync(job.prefix + '.done', 'utf8') === '1';
  } catch {
    return false;
  }
}

export async function stopWindowsJob(job: WindowsJobBinding, timeoutMs: number): Promise<boolean> {
  if (windowsJobFinished(job)) return true;
  if (!requestWindowsJobStop(job)) return false;
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (windowsJobFinished(job)) return true;
    await new Promise(resolve => setTimeout(resolve, 25));
  }
  return windowsJobFinished(job);
}
