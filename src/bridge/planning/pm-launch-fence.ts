import * as fs from 'fs';
import { probeProcessIdentity } from '../platform';
import * as path from 'path';
import { recordWindowsScopeNotStarted, requestWindowsJobStop } from '../windows-job';
import type { ProcessScopeRef } from '../process-scope';
import type { PosixPmScope } from './posix-pm-scope';

type PmScope = PosixPmScope | ProcessScopeRef;
function validScope(scope: PmScope): boolean {
  const prefix = scope.backend === 'windows-job' ? 'bridge-job-' : 'pm-group-';
  return scope.purpose === 'plan_pm' && scope.launchFence === 'pm-create-v1' && /^[0-9a-f-]{36}$/.test(scope.id) &&
    scope.scopeId === scope.id && !!scope.threadId && !!scope.runId && scope.operationId === scope.runId &&
    Number.isSafeInteger(scope.generation) && scope.generation! > 0 && !!scope.launchId && path.isAbsolute(scope.prefix) && path.basename(scope.prefix) === prefix + scope.id;
}
function missing(file: string): boolean {
  try { fs.lstatSync(file); return false; }
  catch (e) { return (e as NodeJS.ErrnoException).code === 'ENOENT'; }
}
/** A durable claim precedes every OS launcher creation; uncertainty stays isolated. */
export function claimPmLauncher(scope: PmScope): void {
  if (!validScope(scope)) throw new Error('PM launch fence protocol is unavailable');
  if (!missing(scope.prefix + '.gate')) throw new Error('PM launch gate is already closed');
  const fd = fs.openSync(scope.prefix + '.create', 'wx', 0o600);
  try { fs.writeFileSync(fd, JSON.stringify(scope)); fs.fsyncSync(fd); } finally { fs.closeSync(fd); }
  if (!missing(scope.prefix + '.gate')) throw new Error('PM launch gate was closed before creation');
}
/** Seal only a reservation whose exact owner has exited before claiming creation. */
export function sealUncreatedPmScope(scope: PmScope): boolean {
  if (!validScope(scope) || !scope.ownerPid || !scope.ownerBirthId ||
      probeProcessIdentity(scope.ownerPid) !== 'exited' || probeProcessIdentity(scope.ownerPid, scope.ownerBirthId) !== 'exited' ||
      !missing(scope.prefix + '.create') || !missing(scope.prefix + '.bound') || !missing(scope.prefix + '.bound.tmp')) return false;
  try {
    if (scope.backend === 'windows-job') {
      if (!requestWindowsJobStop(scope)) return false;
    } else {
      try { const fd = fs.openSync(scope.prefix + '.gate', 'wx', 0o600); try { fs.writeFileSync(fd, 'stop'); fs.fsyncSync(fd); } finally { fs.closeSync(fd); } }
      catch (e) { if ((e as NodeJS.ErrnoException).code !== 'EEXIST') return false; }
      if (fs.readFileSync(scope.prefix + '.gate', 'utf8') !== 'stop') return false;
    }
    if (!missing(scope.prefix + '.create') || !missing(scope.prefix + '.bound') || !missing(scope.prefix + '.bound.tmp')) return false;
    if (scope.backend === 'windows-job') return recordWindowsScopeNotStarted(scope, true);
    const file = scope.prefix + '.not-started';
    try { const fd = fs.openSync(file, 'wx', 0o600); try { fs.writeFileSync(fd, JSON.stringify({ kind: 'owner-exited-before-creation', scope })); fs.fsyncSync(fd); } finally { fs.closeSync(fd); } }
    catch (e) { if ((e as NodeJS.ErrnoException).code !== 'EEXIST') return false; }
    return true;
  } catch { return false; }
}
