import * as fs from 'fs';
import * as path from 'path';

/** Evidence is separated from collection so mount parsing can be tested on any host. */
export interface PmLinuxBoundaryEvidence {
  platform: string;
  arch: string;
  uid: number | undefined;
  effectiveCapabilities: string;
  mountInfo: string;
  protectedPaths: string[];
}

function decodeMount(value: string): string {
  return value.replace(/\\([0-7]{3})/g, (_match, octal: string) => String.fromCharCode(parseInt(octal, 8)));
}

/** Requires a read-only root and read-only mounts for every ancestor of each path. */
export function validatePmLinuxBoundary(evidence: PmLinuxBoundaryEvidence): void {
  if (evidence.platform !== 'linux' || evidence.arch !== 'x64' || !evidence.uid || evidence.uid < 0) {
    throw new Error('Plan PM isolation requires an unprivileged Linux x64 account');
  }
  if (!/^[0-9a-f]+$/i.test(evidence.effectiveCapabilities) || BigInt('0x' + evidence.effectiveCapabilities) !== 0n) {
    throw new Error('Plan PM isolation requires an account without effective capabilities');
  }
  const mounts = evidence.mountInfo.split('\n').filter(Boolean).map(line => {
    const fields = line.split(' ');
    if (fields.length < 10 || !fields.includes('-')) throw new Error('Plan PM mount evidence is invalid');
    const point = decodeMount(fields[4]);
    if (!path.posix.isAbsolute(point)) throw new Error('Plan PM mount point is invalid');
    if (!/^\d+:\d+$/.test(fields[2])) throw new Error('Plan PM mount device evidence is invalid');
    return { point, device: fields[2], readOnly: fields[5].split(',').includes('ro') };
  });
  const mountFor = (file: string) => {
    const matches = mounts.filter(m => m.point === '/' || file === m.point || file.startsWith(m.point + '/'))
      .sort((a, b) => b.point.length - a.point.length);
    if (matches.length > 1 && matches[0].point === matches[1].point) throw new Error('Plan PM mount evidence is ambiguous');
    return matches[0];
  };
  if (!mountFor('/')?.readOnly) throw new Error('Plan PM isolation requires a read-only root mount');
  if (!evidence.protectedPaths.length) throw new Error('Plan PM protected paths are missing');
  for (const input of evidence.protectedPaths) {
    if (!path.posix.isAbsolute(input) || path.posix.normalize(input) !== input) throw new Error('Plan PM protected path is invalid');
    let current = input;
    for (;;) {
      const mount = mountFor(current);
      if (!mount?.readOnly) throw new Error(`Plan PM protected path is on a writable or unknown mount: ${current}`);
      if (mounts.some(candidate => candidate.device === mount.device && !candidate.readOnly)) {
        throw new Error(`Plan PM protected filesystem has a writable mount alias: ${current}`);
      }
      const parent = path.posix.dirname(current);
      if (parent === current) break;
      current = parent;
    }
  }
}

/** Collect actual process and mount namespace evidence; errors remain fail closed. */
export function collectPmLinuxBoundary(protectedPaths: string[]): PmLinuxBoundaryEvidence {
  if (process.platform !== 'linux') throw new Error('Plan PM isolation currently supports Linux x64 only');
  const status = fs.readFileSync('/proc/self/status', 'utf8');
  const caps = /^CapEff:\s*([0-9a-f]+)\s*$/im.exec(status)?.[1];
  if (!caps) throw new Error('Plan PM effective capabilities are unavailable');
  return { platform: process.platform, arch: process.arch, uid: process.getuid?.(), effectiveCapabilities: caps,
    mountInfo: fs.readFileSync('/proc/self/mountinfo', 'utf8'), protectedPaths: protectedPaths.map(p => fs.realpathSync(p)) };
}
