import * as fs from 'fs';
import * as cp from 'child_process';
import { getProcessBirthId, probeProcessIdentity } from '../platform';
import type { PosixPmScope } from './posix-pm-scope';

// This launcher is a detached group leader. It never executes the CLI before
// the owning plan ledger has committed its PID/birth ID and opened the gate.
const config = JSON.parse(Buffer.from(process.argv[2], 'base64').toString('utf8')) as { command: string; args: string[]; shell: boolean; scope: PosixPmScope };
const scope = config.scope;
const gate = scope.prefix + '.gate';
const birthId = getProcessBirthId(process.pid);
if (!birthId || !scope.ownerPid || !scope.ownerBirthId) process.exit(125);
const binding = { scope, pid: process.pid, birthId, processGroupId: process.pid };
function publish(file: string, value: unknown): void {
  const temporary = file + '.tmp';
  const fd = fs.openSync(temporary, 'wx', 0o600);
  try { fs.writeFileSync(fd, JSON.stringify(value)); fs.fsyncSync(fd); } finally { fs.closeSync(fd); }
  fs.linkSync(temporary, file); fs.unlinkSync(temporary);
}
try { publish(scope.prefix + '.bound', binding); } catch { process.exit(125); }
let child: cp.ChildProcess | undefined;
let exitCode = 125;
process.stdout.on('error', () => {}); process.stderr.on('error', () => {});
const checkGate = setInterval(() => {
  if (!fs.existsSync(gate)) {
    const owner = probeProcessIdentity(scope.ownerPid, scope.ownerBirthId);
    if (owner === 'exited') {
      clearInterval(checkGate);
      // Only an absent owner can establish no-start. The exclusive stop gate
      // also prevents a concurrent allow from publishing after this receipt.
      if (probeProcessIdentity(scope.ownerPid) === 'exited') {
        try {
          const fd = fs.openSync(gate, 'wx', 0o600);
          try { fs.writeFileSync(fd, 'stop'); fs.fsyncSync(fd); } finally { fs.closeSync(fd); }
          publish(scope.prefix + '.not-started', { kind: 'owner-exited-before-allow', binding });
        } catch { /* an ambiguous gate remains isolated */ }
      }
      process.exit(125);
    }
    return;
  }
  clearInterval(checkGate);
  try { if (fs.readFileSync(gate, 'utf8') !== 'allow' || probeProcessIdentity(scope.ownerPid, scope.ownerBirthId) !== 'alive') process.exit(125); } catch { process.exit(125); }
  child = cp.spawn(config.command, config.args, { shell: config.shell, stdio: ['pipe', 'pipe', 'pipe'] });
  child.stdin!.on('error', () => {});
  process.stdin.pipe(child.stdin!); child.stdout!.pipe(process.stdout); child.stderr!.pipe(process.stderr);
  child.on('error', () => { exitCode = 125; waitForGroup(); });
  child.on('close', code => { exitCode = code ?? 125; waitForGroup(); });
}, 250);
let waiting = false;
function waitForGroup(): void {
  if (waiting) return; waiting = true;
  const timer = setInterval(() => {
    const result = cp.spawnSync('ps', ['-eo', 'pid=,pgid='], { encoding: 'utf8', timeout: 3000 });
    if (result.error || result.status !== 0) return;
    const peers = result.stdout.split(/\r?\n/).some(line => { const m = line.trim().match(/^(\d+)\s+(\d+)$/); return !!m && Number(m[2]) === process.pid && Number(m[1]) !== process.pid && Number(m[1]) !== result.pid; });
    if (!peers) { clearInterval(timer); process.exit(exitCode); }
  }, 100);
}
