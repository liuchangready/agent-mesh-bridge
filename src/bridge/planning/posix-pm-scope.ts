import * as fs from 'fs';
import * as path from 'path';
import * as childProcess from 'child_process';
import { randomUUID } from 'crypto';
import { getProcessBirthId, probeProcessIdentity } from '../platform';
import { claimPmLauncher } from './pm-launch-fence';

/** Durable reservation; the blocked launcher becomes the process-group leader. */
export interface PosixPmScope {
  backend: 'posix-process-group'; purpose: 'plan_pm'; id: string; scopeId: string;
  threadId: string; runId: string; operationId: string; generation: number; launchId: string; prefix: string;
  ownerPid: number; ownerBirthId: string;
  launchFence: 'pm-create-v1';
}
export function reservePosixPmScope(directory: string, id: string, run: string, generation: number): PosixPmScope {
  const scopeId = randomUUID();
  const ownerBirthId = getProcessBirthId(process.pid);
  if (!ownerBirthId) throw new Error('Cannot identify the POSIX PM launch owner');
  return { backend: 'posix-process-group', purpose: 'plan_pm', id: scopeId, scopeId, threadId: id, runId: run, operationId: run,
    generation, launchId: randomUUID(), prefix: path.join(directory, `pm-group-${scopeId}`), ownerPid: process.pid, ownerBirthId, launchFence: 'pm-create-v1' };
}
interface LauncherBinding { scope: PosixPmScope; pid: number; birthId: string; processGroupId: number }
function bindingFor(scope: PosixPmScope): LauncherBinding | undefined {
  try {
    const binding = JSON.parse(fs.readFileSync(scope.prefix + '.bound', 'utf8')) as LauncherBinding;
    if (JSON.stringify(binding.scope) !== JSON.stringify(scope) || !Number.isSafeInteger(binding.pid) || binding.pid <= 0 ||
        typeof binding.birthId !== 'string' || !binding.birthId || binding.processGroupId !== binding.pid) return undefined;
    return binding;
  } catch { return undefined; }
}
export async function waitPosixPmBound(scope: PosixPmScope, pid: number, birthId: string): Promise<boolean> {
  const deadline = Date.now() + 10000;
  do {
    const binding = bindingFor(scope);
    if (binding) return binding.pid === pid && binding.birthId === birthId && posixGroupBound(pid, birthId);
    await new Promise(resolve => setTimeout(resolve, 20));
  } while (Date.now() < deadline);
  return false;
}
export function posixGroupBound(pid: number, birthId: string): boolean {
  if (probeProcessIdentity(pid, birthId) !== 'alive') return false;
  const result = childProcess.spawnSync('ps', ['-o', 'pgid=', '-p', String(pid)], { encoding: 'utf8', timeout: 3000 });
  return !result.error && result.status === 0 && Number(result.stdout.trim()) === pid;
}
export function openPosixGate(scope: PosixPmScope): void {
  fs.writeFileSync(scope.prefix + '.gate', 'allow', { flag: 'wx', mode: 0o600 });
}
export function posixNotStarted(scope: PosixPmScope): void {
  try { fs.writeFileSync(scope.prefix + '.not-started', JSON.stringify(scope), { flag: 'wx', mode: 0o600 }); } catch { /* unknown remains isolated */ }
}
export function posixPmExited(scope: PosixPmScope, pid?: number, birthId?: string): boolean {
  if (scope.backend !== 'posix-process-group' || scope.purpose !== 'plan_pm' || !/^[0-9a-f-]{36}$/.test(scope.id) || scope.scopeId !== scope.id || !scope.launchId || !path.isAbsolute(scope.prefix) || path.basename(scope.prefix) !== `pm-group-${scope.id}` || !Number.isSafeInteger(scope.ownerPid) || scope.ownerPid <= 0 || typeof scope.ownerBirthId !== 'string' || !scope.ownerBirthId) return false;
  if ((pid === undefined) !== (birthId === undefined)) return false;
  const binding = bindingFor(scope);
  let receipt: any;
  try { receipt = JSON.parse(fs.readFileSync(scope.prefix + '.not-started', 'utf8')); }
  catch (e) { if ((e as NodeJS.ErrnoException).code !== 'ENOENT') return false; }
  if (receipt && JSON.stringify(receipt) === JSON.stringify(scope)) return pid === undefined && !fs.existsSync(scope.prefix + '.gate') && !fs.existsSync(scope.prefix + '.bound');
  if (receipt?.kind === 'owner-exited-before-creation') {
    try {
      return pid === undefined && JSON.stringify(receipt.scope) === JSON.stringify(scope) &&
        fs.readFileSync(scope.prefix + '.gate', 'utf8') === 'stop' &&
        !fs.existsSync(scope.prefix + '.create') && !fs.existsSync(scope.prefix + '.bound') && !fs.existsSync(scope.prefix + '.bound.tmp') &&
        probeProcessIdentity(scope.ownerPid) === 'exited' && probeProcessIdentity(scope.ownerPid, scope.ownerBirthId) === 'exited';
    } catch { return false; }
  }
  if (receipt) {
    try {
      if (!binding || receipt.kind !== 'owner-exited-before-allow' || JSON.stringify(receipt.binding) !== JSON.stringify(binding) ||
          (pid !== undefined && (pid !== binding.pid || birthId !== binding.birthId)) ||
          fs.readFileSync(scope.prefix + '.gate', 'utf8') !== 'stop' ||
          probeProcessIdentity(scope.ownerPid) !== 'exited' || probeProcessIdentity(scope.ownerPid, scope.ownerBirthId) !== 'exited' ||
          probeProcessIdentity(binding.pid) !== 'exited' || probeProcessIdentity(binding.pid, binding.birthId) !== 'exited') return false;
      if (process.platform === 'win32') return true; // A closed gate proves no business process was created.
      try { process.kill(-binding.processGroupId, 0); return false; }
      catch (e) { return (e as NodeJS.ErrnoException).code === 'ESRCH'; }
    } catch { return false; }
  }
  if (!pid || !birthId || !binding || binding.pid !== pid || binding.birthId !== birthId) return false;
  try { if (fs.readFileSync(scope.prefix + '.gate', 'utf8') !== 'allow') return false; } catch { return false; }
  if (process.platform === 'win32') return false;
  if (!Number.isSafeInteger(pid) || pid <= 0 || probeProcessIdentity(pid) !== 'exited' || probeProcessIdentity(pid, birthId) !== 'exited') return false;
  try { process.kill(-pid, 0); return false; }
  catch (e) { return (e as NodeJS.ErrnoException).code === 'ESRCH'; }
}
export function spawnPosixPm(scope: PosixPmScope, command: string, args: string[], options: childProcess.SpawnOptions): childProcess.ChildProcess {
  claimPmLauncher(scope);
  const payload = Buffer.from(JSON.stringify({ command, args, shell: !!options.shell, scope })).toString('base64');
  return childProcess.spawn(process.execPath, [path.join(__dirname, 'posix-pm-launcher.js'), payload], {
    ...options, shell: false, detached: true, env: { ...options.env, ELECTRON_RUN_AS_NODE: '1' },
  });
}
