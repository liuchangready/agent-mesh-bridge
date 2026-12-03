import type { ChildProcess, SpawnOptions } from 'child_process';
import {
  inspectWindowsProcessScope,
  reserveWindowsProcessScope,
  requestWindowsJobStop,
  spawnWindowsJob,
  recordWindowsScopeNotStarted,
  startWindowsJob,
  stopWindowsJob,
  type ProcessScopeState,
  type WindowsJobBinding,
  type WindowsJobScopeIdentity,
} from './windows-job';

/** Durable, JSON-safe reference to one serialized launch. ChildProcess handles never enter this shape. */
export type ProcessScopeRef = WindowsJobBinding & { backend: 'windows-job'; purpose?: 'plan_pm' };

export interface ProcessScopeBackend {
  reserve(directory: string, identity: WindowsJobScopeIdentity): ProcessScopeRef;
  spawnBlocked(ref: ProcessScopeRef, command: string, args: readonly string[], options: SpawnOptions,
    directory: string, ownerBirthId: string): ChildProcess;
  allowStart(child: ChildProcess): void;
  closeStart(ref: ProcessScopeRef): boolean;
  inspect(ref: ProcessScopeRef): ProcessScopeState;
  settle(ref: ProcessScopeRef, action: 'wait' | 'stop', timeoutMs: number): Promise<boolean>;
  recordNotStarted(ref: ProcessScopeRef, helperDefinitelyNotCreated?: boolean): boolean;
}

/** The first concrete backend. POSIX stays on its existing process-tree path. */
export class WindowsJobProcessScope implements ProcessScopeBackend {
  reserve(directory: string, identity: WindowsJobScopeIdentity): ProcessScopeRef {
    return reserveWindowsProcessScope(directory, identity) as ProcessScopeRef;
  }

  spawnBlocked(ref: ProcessScopeRef, command: string, args: readonly string[], options: SpawnOptions,
    directory: string, ownerBirthId: string): ChildProcess {
    return spawnWindowsJob(command, args, options, directory, ownerBirthId, undefined, ref);
  }

  allowStart(child: ChildProcess): void { startWindowsJob(child); }

  closeStart(ref: ProcessScopeRef): boolean { return requestWindowsJobStop(ref); }

  inspect(ref: ProcessScopeRef): ProcessScopeState { return inspectWindowsProcessScope(ref); }

  settle(ref: ProcessScopeRef, action: 'wait' | 'stop', timeoutMs: number): Promise<boolean> {
    return stopWindowsJob(ref, timeoutMs, action === 'stop');
  }

  recordNotStarted(ref: ProcessScopeRef, helperDefinitelyNotCreated = false): boolean {
    return recordWindowsScopeNotStarted(ref, helperDefinitelyNotCreated);
  }
}

export const windowsJobProcessScope = new WindowsJobProcessScope();
