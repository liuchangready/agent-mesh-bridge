import { requestWindowsJobStop, windowsJobOf } from './windows-job';
import * as child_process from 'child_process';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import type { ProcessIdentity } from './types';
import { requestWindowsProcessHelper, windowsPowerShell, windowsProcessTable } from './windows-process-helper';

/**
 * Platform facts the bridge needs at runtime.
 *
 * Every OS-specific decision lives here so the rest of the bridge can stay
 * platform-neutral. Nothing in this module may assume Windows: each branch has
 * a POSIX counterpart, and the POSIX path is the one this bridge is developed
 * against locally.
 */

/** True when the bridge runs on Windows. */
export const IS_WINDOWS = process.platform === 'win32';

/** Stop one captured Windows process through a single identity-checked handle. */
export function stopWindowsProcessIdentityResult(pid: number, birthId: string): 'stopped' | 'exited' | 'unknown' {
  if (!IS_WINDOWS || !Number.isSafeInteger(pid) || pid <= 0 || !/^\d+$/.test(birthId)) return 'unknown';
  const result = child_process.spawnSync(path.resolve(__dirname, '../../bin/agent-bridge-windows-job.exe'),
    ['--stop-process', String(pid), birthId], { windowsHide: true, stdio: 'ignore', timeout: 10_000 });
  if (result.error) return 'unknown';
  return result.status === 0 ? 'stopped' : result.status === 2 ? 'exited' : 'unknown';
}

export function stopWindowsProcessIdentity(pid: number, birthId: string): boolean {
  return stopWindowsProcessIdentityResult(pid, birthId) !== 'unknown';
}

/** List separator used by `PATH` on this platform. */
export const PATH_DELIMITER = IS_WINDOWS ? ';' : ':';

// Spawn adapters bind the identity they captured for an exact ChildProcess
// handle. Registration can then distinguish a trusted spawn-time identity from
// an arbitrary/stale birthId passed with a numerically matching PID.
const spawnedChildBirthIds = new WeakMap<object, string>();

export function bindSpawnedChildIdentity(child: object, birthId: string | undefined): void {
  if (birthId?.trim()) spawnedChildBirthIds.set(child, birthId.trim());
}

export function getSpawnedChildIdentity(child: object): string | undefined {
  return spawnedChildBirthIds.get(child);
}

/**
 * Extensions the Windows loader appends when resolving a bare command.
 * `PATHEXT` is authoritative when the host defines it.
 */
function windowsExecExtensions(): string[] {
  const raw = process.env.PATHEXT;
  const list = (raw && raw.trim() ? raw : '.COM;.EXE;.BAT;.CMD')
    .split(';')
    .map((entry) => entry.trim().toLowerCase())
    .filter((entry) => entry.startsWith('.'));
  return Array.from(new Set(list));
}

/** The user's home directory. */
export function homeDir(): string {
  return os.homedir();
}

/**
 * Names a bare command may be stored under here.
 *
 * POSIX systems run the literal name; Windows appends a loader extension.
 */
export function binaryCandidates(base: string): string[] {
  if (!IS_WINDOWS) return [base];
  if (windowsExecExtensions().some((ext) => base.toLowerCase().endsWith(ext))) return [base];
  return [base, ...windowsExecExtensions().map((ext) => `${base}${ext}`)];
}

/**
 * The name a bare command is invoked as when no installation could be located.
 *
 * This is only a fallback for error reporting: a missing executable is caught
 * by the caller's guard before it is ever spawned.
 */
export function defaultBinary(base: string): string {
  return IS_WINDOWS ? `${base}.exe` : base;
}

/**
 * Whether this path is a runnable file on the current platform.
 *
 * Windows has no execute bit, so existence is the whole test there. POSIX
 * launchers must also carry the execute bit — an npm shim that lost its mode
 * (`chmod -x`) otherwise looks installed and then fails to spawn.
 */
export function isExecutableFile(candidate: string): boolean {
  try {
    const stat = fs.statSync(candidate);
    if (!stat.isFile()) return false;
    if (IS_WINDOWS) return true;
    fs.accessSync(candidate, fs.constants.X_OK);
    return true;
  } catch {
    return false;
  }
}

/**
 * Resolve a command against `PATH` the way the host shell would.
 *
 * `command` may be an absolute/relative path, which bypasses the scan. The
 * returned path is only ever a file that can actually be launched here.
 */
export function lookupInPath(
  command: string,
  pathValue: string = process.env.PATH || '',
): string | null {
  if (!command) return null;

  // An explicit path is not subject to PATH scanning.
  if (command.includes('/') || (IS_WINDOWS && command.includes('\\'))) {
    return isExecutableFile(command) ? command : null;
  }

  for (const dir of pathValue.split(PATH_DELIMITER)) {
    if (!dir) continue;
    for (const name of binaryCandidates(command)) {
      const full = path.join(dir, name);
      if (isExecutableFile(full)) return full;
    }
  }
  return null;
}

/**
 * Whether launching this executable requires a shell wrapper.
 *
 * Windows npm shims are `.cmd` batch files, which `spawn` cannot execute
 * directly. POSIX launchers are executed as-is, shebang or not.
 */
export function needsShellWrapper(execPath: string): boolean {
  if (!IS_WINDOWS) return false;
  const lower = execPath.toLowerCase();
  return lower.endsWith('.cmd') || lower.endsWith('.bat');
}

/**
 * Every directory that may hold VS Code-family extensions.
 *
 * A remote/SSH workspace installs extensions under `~/.vscode-server` or
 * `~/.vscode-server-insiders`, so scanning only `~/.vscode` misses the binaries
 * that are actually present on a headless host.
 */
export function vscodeExtensionDirs(home: string = homeDir()): string[] {
  return [
    path.join(home, '.vscode', 'extensions'),
    path.join(home, '.vscode-server', 'extensions'),
    path.join(home, '.vscode-insiders', 'extensions'),
    path.join(home, '.vscode-server-insiders', 'extensions'),
  ];
}

/**
 * Relative locations of an extension-bundled CLI binary inside an extension
 * directory, most specific first.
 */
export function bundledCliRelativePaths(base: string): string[] {
  const names = binaryCandidates(base);
  const relative: string[] = [];
  for (const dir of bundledArchDirs()) {
    for (const name of names) relative.push(path.join('bin', dir, name));
  }
  for (const name of names) relative.push(path.join('bin', name));
  return relative;
}

/**
 * Architecture directory names used by extension-bundled CLIs, best match first.
 *
 * The same architecture is spelled differently per vendor: Linux arm64 builds
 * ship as both `linux-arm64` and `linux-aarch64`, so both are probed instead of
 * trusting one convention.
 */
function bundledArchDirs(): string[] {
  const armLike = process.arch === 'arm64' || process.arch === 'arm';
  if (process.platform === 'win32') {
    return armLike ? ['windows-arm64', 'windows-x86_64'] : ['windows-x86_64', 'windows-arm64'];
  }
  if (process.platform === 'darwin') {
    return armLike ? ['darwin-arm64', 'darwin-x86_64'] : ['darwin-x86_64', 'darwin-arm64'];
  }
  return armLike
    ? ['linux-arm64', 'linux-aarch64', 'linux-x86_64']
    : ['linux-x86_64', 'linux-arm64', 'linux-aarch64'];
}

/**
 * Terminate a process and everything it spawned.
 *
 * Windows uses a bound Job when available, otherwise exact process identities.
 * The bridge spawns agents without `detached`, so POSIX must not signal a process group —
 * that would reach the extension host. Instead the tree is collected from
 * `/proc` and killed bottom-up.
 */
export function killProcessTree(
  child: child_process.ChildProcess,
  expectedBirthId?: string,
  identityWasCaptured: boolean = false,
): void {
  const job = windowsJobOf(child);
  if (job) {
    requestWindowsJobStop(job);
    return;
  }

  const rootPid = child.pid;
  if (!rootPid || child.exitCode !== null || child.signalCode !== null) return;

  // Never call taskkill /T with a numeric PID: if the original root exited and
  // Windows reused the PID, taskkill would walk the replacement process tree.
  const rootBirthId = (identityWasCaptured || IS_WINDOWS) ? expectedBirthId : (expectedBirthId || getProcessBirthId(rootPid));
  if (!rootBirthId) {
    // A launch-time identity that could not be captured is not permission to
    // rediscover a process by PID. Untracked legacy callers may use their live
    // ChildProcess handle for root-only cleanup, but never expand the subtree.
    if (!IS_WINDOWS && !identityWasCaptured && child.exitCode === null && child.signalCode === null) {
      try { child.kill('SIGKILL'); } catch {}
    }
    return;
  }
  if (probeProcessIdentity(rootPid, rootBirthId) !== 'alive') return;

  let descendants: ProcessIdentity[] = [];
  try {
    descendants = IS_WINDOWS
      ? collectWindowsDescendantIdentities(rootPid, rootBirthId)
      : collectDescendants(rootPid).map((pid) => ({ pid, birthId: getProcessBirthId(pid) }));
  } catch {
    return;
  }
  for (const identity of descendants) {
    if (IS_WINDOWS) {
      if (identity.birthId) stopWindowsProcessIdentity(identity.pid, identity.birthId);
      continue;
    }
    if (!identity.birthId || probeProcessIdentity(identity.pid, identity.birthId) !== 'alive') continue;
    if (probeProcessIdentity(identity.pid, identity.birthId) !== 'alive') continue;
    try { process.kill(identity.pid, 'SIGKILL'); } catch {}
  }

  // Re-verify the original root immediately before using its child handle. If
  // it exited or its PID was reused, do not signal the replacement process.
  if (IS_WINDOWS) {
    stopWindowsProcessIdentity(rootPid, rootBirthId);
  } else if (probeProcessIdentity(rootPid, rootBirthId) === 'alive') {
    try { child.kill('SIGKILL'); } catch {}
  }
}

/**
 * Terminate a process id and everything it spawned.
 *
 * Used for orphan cleanup when only the recorded pid survives, not a handle.
 */
export type KillPidTreeProvider = (pid: number) => void;
let customKillPidTreeProvider: KillPidTreeProvider | undefined;

export function setKillPidTreeProvider(provider: KillPidTreeProvider | undefined): void {
  customKillPidTreeProvider = provider;
}

export function killPidTree(pid: number): void {
  if (!pid) return;
  // Historical records contain no immutable process identity. Never expand or
  // terminate such a Windows PID; callers must retain unresolved resources.
  if (IS_WINDOWS) return;
  if (customKillPidTreeProvider) {
    customKillPidTreeProvider(pid);
    return;
  }

  {
    for (const descendant of collectDescendants(pid)) {
      try {
        process.kill(descendant, 'SIGKILL');
      } catch {}
    }
  }

  try {
    process.kill(pid, 'SIGKILL');
  } catch {}
}

/**
 * Every descendant PID of `rootPid`, parents before children.
 *
 * Windows uses a CIM process snapshot; Linux reads `/proc/<pid>/stat`.
 */
export function collectDescendants(rootPid: number): number[] {
  if (!rootPid || rootPid <= 0) return [];
  const childrenByParent = new Map<number, number[]>();

  if (IS_WINDOWS) {
    const output = child_process.execFileSync(
      windowsPowerShell,
      ['-NoProfile', '-NonInteractive', '-Command',
        `$ErrorActionPreference = 'Stop'; ConvertTo-Json -InputObject @(${windowsProcessTable}) -Compress`],
      { encoding: 'utf8', stdio: ['ignore', 'pipe', 'ignore'], timeout: 8000, windowsHide: true },
    );
    return windowsDescendants(rootPid, JSON.parse(output));
  } else {
    try {
      const entries = fs.readdirSync('/proc');
      for (const entry of entries) {
        if (!/^\d+$/.test(entry)) continue;
        const pid = Number(entry);
        try {
          const stat = fs.readFileSync(`/proc/${pid}/stat`, 'utf8');
          const closeParen = stat.lastIndexOf(')');
          if (closeParen === -1) continue;
          const ppid = Number(stat.slice(closeParen + 2).split(' ')[1]);
          if (!Number.isFinite(ppid)) continue;
          const siblings = childrenByParent.get(ppid);
          if (siblings) siblings.push(pid);
          else childrenByParent.set(ppid, [pid]);
        } catch {}
      }
    } catch {}
  }

  return descendantsFromTable(rootPid, childrenByParent);
}

function windowsDescendants(rootPid: number, rows: unknown): number[] {
  if (!Array.isArray(rows) || !rows.length) throw new Error('Windows process table is unavailable.');
  const childrenByParent = new Map<number, number[]>();
  const createdAt = new Map<number, string>();
  for (const row of rows) {
    const pid = row?.ProcessId;
    const parent = row?.ParentProcessId;
    if (!Number.isSafeInteger(pid) || !Number.isSafeInteger(parent)) throw new Error('Invalid Windows process table row.');
    if (typeof row.Created === 'string' && /^\d{19}$/.test(row.Created)) createdAt.set(pid, row.Created);
    if (pid <= 0 || parent <= 0) continue;
    const children = childrenByParent.get(parent);
    if (children) children.push(pid);
    else childrenByParent.set(parent, [pid]);
  }
  return descendantsFromTable(rootPid, childrenByParent, (pid, parent) => {
    const childStart = createdAt.get(pid);
    const parentStart = createdAt.get(parent);
    if (!childStart || !parentStart) throw new Error('Windows process tree creation times are unavailable.');
    // ParentProcessId can outlive its original owner and refer to a recycled PID.
    return childStart >= parentStart;
  });
}

/** Bind each parent edge and each birth identity to the same native snapshot.
 * A missing creation time is not repaired with a later PID lookup. */
export function windowsDescendantIdentitiesFromSnapshot(rootPid: number, rootBirthId: string, rows: unknown, allowExitedRoot = false): ProcessIdentity[] {
  if (!Array.isArray(rows) || !rows.length || !/^\d+$/.test(rootBirthId)) throw new Error('Windows process snapshot is unavailable.');
  const byPid = new Map<number, any>();
  const byParent = new Map<number, any[]>();
  for (const row of rows) {
    if (!Number.isSafeInteger(row?.ProcessId) || !Number.isSafeInteger(row?.ParentProcessId) || byPid.has(row.ProcessId)) throw new Error('Invalid Windows process snapshot.');
    byPid.set(row.ProcessId, row);
    const children = byParent.get(row.ParentProcessId) || [];
    children.push(row); byParent.set(row.ParentProcessId, children);
  }
  let root = byPid.get(rootPid);
  const normalize = (value: unknown) => typeof value === 'string' && /^\d{1,19}$/.test(value) ? value.padStart(19, '0') : undefined;
  if (!root && allowExitedRoot) root = { ProcessId: rootPid, Created: rootBirthId };
  if (!root || normalize(root.Created) !== normalize(rootBirthId)) throw new Error('Windows root identity changed during snapshot.');
  const output: ProcessIdentity[] = [];
  const seen = new Set<number>([rootPid]);
  const queue = [root];
  while (queue.length) {
    const parent = queue.shift()!;
    const parentBirth = normalize(parent.Created);
    for (const child of byParent.get(parent.ProcessId) || []) {
      if (seen.has(child.ProcessId)) throw new Error('Invalid Windows process ancestry cycle.');
      seen.add(child.ProcessId);
      const childBirth = normalize(child.Created);
      if (!parentBirth || !childBirth) throw new Error('Windows process snapshot lacks a creation identity.');
      if (childBirth < parentBirth) continue;
      output.push({ pid: child.ProcessId, birthId: BigInt(childBirth).toString() });
      queue.push(child);
    }
  }
  return output;
}

function collectWindowsDescendantIdentities(rootPid: number, birthId: string): ProcessIdentity[] {
  const output = child_process.execFileSync(path.resolve(__dirname, '../../bin/agent-bridge-windows-job.exe'),
    ['--process-snapshot'],
    { encoding: 'utf8', stdio: ['ignore', 'pipe', 'ignore'], timeout: 8000, windowsHide: true });
  const identities = windowsDescendantIdentitiesFromSnapshot(rootPid, birthId, JSON.parse(output));
  for (const identity of [{ pid: rootPid, birthId }, ...identities]) {
    if (!identity.birthId || probeProcessIdentity(identity.pid, identity.birthId) !== 'alive') throw new Error('Windows snapshot identity changed before validation.');
  }
  return identities;
}

let windowsDescendantSnapshotProvider: ((rootPid: number, birthId: string) => Promise<ProcessIdentity[]>) | undefined;

export function setWindowsDescendantSnapshotProvider(provider: ((rootPid: number, birthId: string) => Promise<ProcessIdentity[]>) | undefined): void {
  windowsDescendantSnapshotProvider = provider;
}

export async function sampleWindowsDescendantIdentities(rootPid: number, birthId: string): Promise<ProcessIdentity[]> {
  if (windowsDescendantSnapshotProvider) return windowsDescendantSnapshotProvider(rootPid, birthId);
  const output = await new Promise<string>((resolve, reject) => child_process.execFile(
    path.resolve(__dirname, '../../bin/agent-bridge-windows-job.exe'), ['--process-snapshot'],
    { encoding: 'utf8', windowsHide: true, timeout: 8000, maxBuffer: 32 * 1024 * 1024 },
    (error, stdout) => error ? reject(error) : resolve(stdout)));
  const identities = windowsDescendantIdentitiesFromSnapshot(rootPid, birthId, JSON.parse(output));
  for (const identity of [{ pid: rootPid, birthId }, ...identities]) {
    if (!identity.birthId || await probeProcessIdentityAsync(identity.pid, identity.birthId) !== 'alive') throw new Error('Windows snapshot identity changed before validation.');
  }
  return identities;
}

/** Repository observation keeps identities from the same native snapshot.
 * The guardian, not a later PID lookup, must confirm each candidate.  Unlike
 * the stop path, an exit after the snapshot does not invalidate other rows. */
const repositorySnapshotWitnesses = new WeakMap<ProcessIdentity[], child_process.ChildProcess>();
export function releaseWindowsRepositorySnapshot(identities: ProcessIdentity[]): void {
  const witness = repositorySnapshotWitnesses.get(identities);
  repositorySnapshotWitnesses.delete(identities);
  try { witness?.stdin?.end(); } catch {}
}

export async function sampleWindowsRepositoryDescendantIdentities(rootPid: number, birthId: string, allowExitedRoot = false): Promise<ProcessIdentity[]> {
  if (windowsDescendantSnapshotProvider) return windowsDescendantSnapshotProvider(rootPid, birthId);
  const witness = child_process.spawn(path.resolve(__dirname, '../../bin/agent-bridge-windows-job.exe'),
    ['--repository-snapshot', String(rootPid), birthId, allowExitedRoot ? '1' : '0'],
    { windowsHide: true, stdio: ['pipe', 'pipe', 'pipe'] });
  let output = ''; let errors = '';
  try {
    const line = await new Promise<string>((resolve, reject) => {
      let finished = false;
      const timeout = setTimeout(() => finish(new Error('Windows repository snapshot timed out.')), 8_000);
      const finish = (error?: Error, value?: string) => {
        if (finished) return; finished = true; clearTimeout(timeout);
        if (error) reject(error); else resolve(value!);
      };
      witness.stderr?.on('data', chunk => { errors = (errors + String(chunk)).slice(-4_000); });
      witness.stdout?.on('data', chunk => {
        output += String(chunk);
        if (output.length > 32 * 1024 * 1024) return finish(new Error('Windows repository snapshot is too large.'));
        const end = output.indexOf('\n'); if (end >= 0) finish(undefined, output.slice(0, end));
      });
      witness.once('error', error => finish(error));
      witness.once('exit', code => finish(new Error(`Windows repository snapshot exited before handle transfer (${code}): ${errors}`)));
    });
    const identities = windowsDescendantIdentitiesFromSnapshot(rootPid, birthId, JSON.parse(line), allowExitedRoot);
    repositorySnapshotWitnesses.set(identities, witness);
    return identities;
  } catch (error) { try { witness.stdin?.end(); } catch {} throw error; }
}

export async function collectDescendantsAsync(rootPid: number, expectedRootBirthId?: string): Promise<number[]> {
  if (!IS_WINDOWS) return collectDescendants(rootPid);
  const rows = await requestWindowsProcessHelper({ operation: 'processTable' }) as any[];
  if (!Array.isArray(rows) || !rows.length) throw new Error('Windows process table is unavailable.');
  // A previous owner can crash after its root exits. Keep the exact root start
  // time from its durable receipt and walk the fresh process table from that
  // boundary, even when Windows no longer reports a row for the root PID.
  // CreationDate is occasionally blank in CIM snapshots; retry those exact
  // PIDs through the native process helper before treating the tree as unknown.
  const childrenByParent = new Map<number, number[]>();
  const rowsByPid = new Map<number, any>();
  for (const row of rows) {
    if (!Number.isSafeInteger(row?.ProcessId) || !Number.isSafeInteger(row?.ParentProcessId)) throw new Error('Invalid Windows process table row.');
    rowsByPid.set(row.ProcessId, row);
    if (row.ProcessId > 0 && row.ParentProcessId > 0) {
      const children = childrenByParent.get(row.ParentProcessId);
      if (children) children.push(row.ProcessId); else childrenByParent.set(row.ParentProcessId, [row.ProcessId]);
    }
  }
  const candidates: number[] = [];
  const queue = [rootPid]; const seen = new Set<number>(queue);
  while (queue.length) {
    const parent = queue.shift()!;
    for (const child of childrenByParent.get(parent) || []) if (!seen.has(child)) { seen.add(child); candidates.push(child); queue.push(child); }
  }
  const missingTimes = candidates.filter((pid) => !/^\d{19}$/.test(String(rowsByPid.get(pid)?.Created || '')));
  const queried = await getProcessBirthIds([...(expectedRootBirthId ? [] : [rootPid]), ...missingTimes]);
  const normalizeFileTime = (value: string | undefined): string | undefined => value && /^\d{1,19}$/.test(value) ? value.padStart(19, '0') : undefined;
  const startTime = (pid: number): string | undefined => {
    if (pid === rootPid && expectedRootBirthId) return normalizeFileTime(expectedRootBirthId);
    const value = rowsByPid.get(pid)?.Created;
    return normalizeFileTime(typeof value === 'string' ? value : undefined) || normalizeFileTime(queried.get(pid));
  };
  const included: number[] = [];
  const accepted = new Set<number>([rootPid]);
  const ordered = [...candidates];
  for (const pid of ordered) {
    const row = rowsByPid.get(pid);
    if (!row || !accepted.has(row.ParentProcessId)) continue;
    const parentStart = startTime(row.ParentProcessId); const childStart = startTime(pid);
    if (!childStart && !childrenByParent.has(pid) && probeProcessIdentity(pid) === 'exited') continue;
    if (!parentStart || !childStart) throw new Error('Windows process tree creation times are unavailable.');
    // ParentProcessId may name a recycled PID. Reject edges whose child
    // predates the exact parent identity, while retaining the original root
    // birth time when its process has already exited.
    if (childStart < parentStart) continue;
    accepted.add(pid); included.push(pid);
  }
  return included;
}

/** Follow Windows parent links from one snapshot, stopping at recycled PIDs. */
export async function getWindowsProcessAncestorPids(pid: number): Promise<Set<number>> {
  const rows = await requestWindowsProcessHelper({ operation: 'processTable' });
  if (!Array.isArray(rows)) throw new Error('Windows process table is unavailable.');
  const byPid = new Map(rows.map(row => [row.ProcessId, row]));
  let current = byPid.get(pid);
  if (!current) throw new Error('Caller is missing from the Windows process table.');
  const ancestors = new Set<number>();
  while (current.ParentProcessId > 0 && current.ParentProcessId !== pid && !ancestors.has(current.ParentProcessId)) {
    const parent = byPid.get(current.ParentProcessId);
    if (!parent) break;
    if (!/^\d{19}$/.test(current.Created) || !/^\d{19}$/.test(parent.Created)) {
      throw new Error('Windows process ancestry creation times are unavailable.');
    }
    if (parent.Created > current.Created) break;
    ancestors.add(current.ParentProcessId);
    current = parent;
  }
  return ancestors;
}

function descendantsFromTable(
  rootPid: number,
  childrenByParent: Map<number, number[]>,
  belongsToParent: (pid: number, parent: number) => boolean = () => true,
): number[] {
  const descendants: number[] = [];
  const queue: number[] = [rootPid];
  const seen = new Set<number>([rootPid]);
  while (queue.length > 0) {
    const current = queue.shift()!;
    for (const pid of childrenByParent.get(current) ?? []) {
      if (!seen.has(pid) && belongsToParent(pid, current)) {
        seen.add(pid);
        descendants.push(pid);
        queue.push(pid);
      }
    }
  }
  return descendants;
}

/**
 * Returns true if candidatePid is rootPid or a descendant of rootPid.
 */
export function isProcessDescendant(candidatePid: number, rootPid: number): boolean {
  if (!candidatePid || !rootPid || candidatePid <= 0 || rootPid <= 0) return false;
  if (candidatePid === rootPid) return true;
  return collectDescendants(rootPid).includes(candidatePid);
}

/**
 * Returns true only if candidatePid is a strict descendant of rootPid (not rootPid itself).
 */
export function isProcessStrictDescendant(candidatePid: number, rootPid: number): boolean {
  if (!candidatePid || !rootPid || candidatePid <= 0 || rootPid <= 0) return false;
  if (candidatePid === rootPid) return false;
  try {
    return collectDescendants(rootPid).includes(candidatePid);
  } catch {
    return false;
  }
}

/**
 * Process birth identity resolver.
 *
 * Windows: process creation time (UTC file time).
 * Linux: starttime tick from /proc/<pid>/stat.
 * macOS: process start time via ps.
 */
let cachedCurrentProcessBirthId: string | undefined;

export type ProcessBirthIdProvider = (pid: number) => string | undefined;
let customBirthIdProvider: ProcessBirthIdProvider | undefined;

export function setProcessBirthIdProvider(provider: ProcessBirthIdProvider | undefined): void {
  customBirthIdProvider = provider;
}

export function getProcessBirthId(pid: number): string | undefined {
  if (!pid || pid <= 0) return undefined;
  if (customBirthIdProvider) {
    return customBirthIdProvider(pid);
  }
  if (pid === process.pid && cachedCurrentProcessBirthId) {
    return cachedCurrentProcessBirthId;
  }
  try {
    if (IS_WINDOWS) {
      // Use the kernel creation time directly. Starting a PowerShell process
      // for each probe can exhaust startup windows during concurrent merges.
      const helper = path.resolve(__dirname, '../../bin/agent-bridge-windows-job.exe');
      const native = child_process.spawnSync(helper, ['--process-birth', String(pid)],
        { encoding: 'utf8', windowsHide: true, timeout: 3_000 });
      if (!native.error && native.status === 2) return undefined;
      const nativeBirthId = native.status === 0 ? native.stdout.trim() : '';
      if (/^\d+$/.test(nativeBirthId)) {
        if (pid === process.pid) cachedCurrentProcessBirthId = nativeBirthId;
        return nativeBirthId;
      }
      const output = child_process.execFileSync(
        windowsPowerShell,
        [
          '-NoProfile',
          '-NonInteractive',
          '-Command',
          `$p = Get-Process -Id ${pid} -ErrorAction SilentlyContinue; if ($p) { $p.StartTime.ToFileTimeUtc() }`,
        ],
        { encoding: 'utf8', stdio: ['ignore', 'pipe', 'ignore'], windowsHide: true, timeout: 8000 },
      );
      const trimmed = output.trim();
      const birthId = /^\d+$/.test(trimmed) ? trimmed : undefined;
      if (pid === process.pid && birthId) cachedCurrentProcessBirthId = birthId;
      return birthId;
    } else if (process.platform === 'linux') {
      const stat = fs.readFileSync(`/proc/${pid}/stat`, 'utf8');
      const closeParen = stat.lastIndexOf(')');
      if (closeParen !== -1) {
        const fields = stat.slice(closeParen + 2).split(' ');
        const starttime = fields[19];
        if (starttime && /^\d+$/.test(starttime)) {
          if (pid === process.pid) cachedCurrentProcessBirthId = starttime;
          return starttime;
        }
      }
    } else {
      const output = child_process.execFileSync(
        'ps',
        ['-o', 'lstart=', '-p', String(pid)],
        { encoding: 'utf8', stdio: ['ignore', 'pipe', 'ignore'], timeout: 3000 },
      );
      const birthId = output.trim();
      if (birthId) {
        if (pid === process.pid) cachedCurrentProcessBirthId = birthId;
        return birthId;
      }
    }
  } catch {
    return undefined;
  }
  return undefined;
}

/** Reads fresh OS identities and preserves the FILETIME strings used by older records. */
export async function getProcessBirthIds(pids: number[]): Promise<Map<number, string>> {
  const unique = [...new Set(pids.filter(pid => Number.isSafeInteger(pid) && pid > 0))];
  const identities = new Map<number, string>();
  if (!unique.length) return identities;
  if (IS_WINDOWS && !customBirthIdProvider) {
    try {
      const reply = await requestWindowsProcessHelper({ operation: 'birthIds', pids: unique }) as Record<string, string>;
      for (const pid of unique) {
        const birthId = reply[pid];
        if (typeof birthId === 'string' && /^\d+$/.test(birthId)) identities.set(pid, birthId);
      }
      return identities;
    } catch {}
  }
  for (const pid of unique) {
    const birthId = getProcessBirthId(pid);
    if (birthId) identities.set(pid, birthId);
  }
  return identities;
}

/** Capture a launched child's OS identity without blocking close delivery on Windows. */
export async function getProcessBirthIdAsync(pid: number): Promise<string | undefined> {
  if (!Number.isSafeInteger(pid) || pid <= 0) return undefined;
  return (await getProcessBirthIds([pid])).get(pid);
}

type ProcessProbeResult = 'alive' | 'exited' | 'unknown';
export type ProcessProbeProvider = (pid: number, expectedBirthId?: string) => ProcessProbeResult;
let customProbeProvider: ProcessProbeProvider | undefined;

export function setProcessProbeProvider(provider: ProcessProbeProvider | undefined): void {
  customProbeProvider = provider;
}

function probeProcessPresence(pid: number): ProcessProbeResult {
  try {
    process.kill(pid, 0);
    return 'alive';
  } catch (error) {
    return (error as NodeJS.ErrnoException)?.code === 'ESRCH' ? 'exited' : 'unknown';
  }
}

function compareProcessBirthId(pid: number, expectedBirthId: string, actualBirthId?: string): ProcessProbeResult {
  if (actualBirthId) return actualBirthId === expectedBirthId ? 'alive' : 'exited';
  // The process may exit before the OS creation-time query finishes.
  return probeProcessPresence(pid) === 'exited' ? 'exited' : 'unknown';
}

/**
 * Probes process identity against expected birth ID to prevent PID reuse.
 * Returns 'alive' if alive and matching, 'exited' if not running or birthId changed,
 * or 'unknown' if permissions prevent checking or birthId is indeterminate.
 */
export function probeProcessIdentity(
  pid: number,
  expectedBirthId?: string,
): ProcessProbeResult {
  if (!pid || pid <= 0) return 'exited';
  if (!Number.isSafeInteger(pid)) return 'unknown';
  if (customProbeProvider) {
    return customProbeProvider(pid, expectedBirthId);
  }

  const presence = probeProcessPresence(pid);
  if (!expectedBirthId || presence === 'exited' || (!IS_WINDOWS && presence === 'unknown')) return presence;
  // Windows can allow creation-time queries when signal-zero access is denied.
  return compareProcessBirthId(pid, expectedBirthId, getProcessBirthId(pid));
}

export async function probeProcessIdentityAsync(
  pid: number,
  expectedBirthId: string,
): Promise<ProcessProbeResult> {
  if (!IS_WINDOWS || customProbeProvider || customBirthIdProvider) return probeProcessIdentity(pid, expectedBirthId);
  const observed = probeProcessIdentity(pid);
  if (observed === 'exited' || !expectedBirthId) return observed;
  const actual = (await getProcessBirthIds([pid])).get(pid);
  return compareProcessBirthId(pid, expectedBirthId, actual);
}

export type ConfirmProcessTreeExitProvider = (
  pid: number,
  timeoutMs?: number,
  expectedBirthId?: string,
  knownDescendants?: Array<{ pid: number; birthId?: string }>,
  allowFreshRootScan?: boolean,
) => Promise<boolean>;
let customConfirmExitProvider: ConfirmProcessTreeExitProvider | undefined;

export function setConfirmProcessTreeExitProvider(
  provider: ConfirmProcessTreeExitProvider | undefined,
): void {
  customConfirmExitProvider = provider;
}

/**
 * Waits for a process and all its descendants to exit within timeoutMs (default 10s).
 * Tracks descendant PIDs and their birthIds, verifying exit with probeProcessIdentity.
 * Only returns true when root and all descendants are confirmed dead.
 */
export async function confirmProcessTreeExit(
  pid: number,
  timeoutMs: number = 10_000,
  expectedBirthId?: string,
  knownDescendants: Array<{ pid: number; birthId?: string }> = [],
  allowFreshRootScan: boolean = true,
): Promise<boolean> {
  if (!pid || pid <= 0) return true;
  if (customConfirmExitProvider) {
    return customConfirmExitProvider(pid, timeoutMs, expectedBirthId, knownDescendants, allowFreshRootScan);
  }
  const deadline = Date.now() + timeoutMs;
  const knownProcessBirthIds = new Map<string, { pid: number; birthId?: string }>();
  knownProcessBirthIds.set(`${pid}:${expectedBirthId ?? 'unknown'}`, { pid, birthId: expectedBirthId });
  for (const item of knownDescendants) {
    knownProcessBirthIds.set(`${item.pid}:${item.birthId ?? 'unknown'}`, item);
  }
  let enumerationUnconfirmed = false;

  const scanDescendants = async () => {
    // A numeric PID can be reused as soon as the original root exits. Only
    // enumerate a fresh tree while the exact root birth ID is still alive.
    if (!allowFreshRootScan || !expectedBirthId) return;
    const rootStatus = await probeProcessIdentityAsync(pid, expectedBirthId);
    if (rootStatus === 'unknown') enumerationUnconfirmed = true;
    if (rootStatus !== 'alive') return;
    try {
      const descendantPids = await collectDescendantsAsync(pid);
      const birthIds = await getProcessBirthIds([pid, ...descendantPids]);
      if (birthIds.get(pid) !== expectedBirthId) {
        enumerationUnconfirmed = true;
        return;
      }
      enumerationUnconfirmed = false;
      for (const descendantPid of descendantPids) {
        const birthId = birthIds.get(descendantPid);
        const key = `${descendantPid}:${birthId ?? 'unknown'}`;
        if (!knownProcessBirthIds.has(key)) {
          knownProcessBirthIds.set(key, { pid: descendantPid, birthId });
        }
      }
    } catch {
      enumerationUnconfirmed = true;
    }
  };

  // Windows process start-time lookup crosses into PowerShell/WMI. Query the
  // complete retained tree in one bounded batch per poll instead of launching
  // one shell for every PID; missing/ambiguous birth IDs remain unknown.
  const allConfirmedExited = async (): Promise<boolean> => {
    if (enumerationUnconfirmed) return false;
    const identities = [...knownProcessBirthIds.values()];
    if (customProbeProvider || identities.some((identity) => !identity.birthId)) {
      return identities.every((identity) =>
        Boolean(identity.birthId) && probeProcessIdentity(identity.pid, identity.birthId) === 'exited',
      );
    }
    const present: Array<{ pid: number; birthId: string }> = [];
    for (const identity of identities) {
      try {
        process.kill(identity.pid, 0);
        present.push({ pid: identity.pid, birthId: identity.birthId! });
      } catch (error: any) {
        if (error?.code === 'EPERM') return false;
        if (error?.code !== 'ESRCH') return false;
        // The exact PID is absent, so the recorded process identity exited.
      }
    }
    if (present.length === 0) return true;
    const currentBirthIds = await getProcessBirthIds(present.map((identity) => identity.pid));
    return present.every((identity) => {
      const actual = currentBirthIds.get(identity.pid);
      return actual !== undefined && actual !== identity.birthId;
    });
  };

  while (Date.now() < deadline) {
    await scanDescendants();
    if (await allConfirmedExited()) return true;
    await new Promise((resolve) => setTimeout(resolve, 100));
  }
  return allConfirmedExited();
}
