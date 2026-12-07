import * as fs from 'fs';
import * as path from 'path';
import { createHash } from 'crypto';

/** Deterministic measurement only; caller must separately prove immutability. */
export function measurePmInstallation(files: Record<string, string>, trees: Record<string, string>): string {
  const records: Array<[string, string, string]> = [];
  const rejectRedirectedAncestors = (name: string) => {
    let current = path.resolve(name);
    for (;;) {
      if (fs.lstatSync(current).isSymbolicLink()) throw new Error(`Plan PM installation path contains a symbolic link or junction: ${current}`);
      const parent = path.dirname(current);
      if (parent === current) break;
      current = parent;
    }
  };
  const hashFile = (label: string, name: string) => {
    rejectRedirectedAncestors(name);
    const stat = fs.lstatSync(name);
    if (!stat.isFile() || stat.isSymbolicLink()) throw new Error(`Plan PM installation contains a non-regular file: ${label}`);
    const hash = createHash('sha256'); const fd = fs.openSync(name, 'r');
    try { const buffer = Buffer.allocUnsafe(1024 * 1024); let n: number; while ((n = fs.readSync(fd, buffer, 0, buffer.length, null)) > 0) hash.update(buffer.subarray(0, n)); }
    finally { fs.closeSync(fd); }
    records.push(['file', label, hash.digest('hex')]);
  };
  const visit = (label: string, dir: string) => {
    rejectRedirectedAncestors(dir);
    const stat = fs.lstatSync(dir);
    if (!stat.isDirectory() || stat.isSymbolicLink()) throw new Error(`Plan PM installation contains a non-directory: ${label}`);
    records.push(['dir', label, '']);
    for (const entry of fs.readdirSync(dir).sort()) {
      const child = path.join(dir, entry); const item = fs.lstatSync(child); const childLabel = `${label}/${entry}`;
      if (item.isSymbolicLink()) throw new Error(`Plan PM installation contains a symbolic link: ${childLabel}`);
      if (item.isDirectory()) visit(childLabel, child); else hashFile(childLabel, child);
    }
  };
  for (const [label, file] of Object.entries(files).sort()) hashFile(label, file);
  for (const [label, dir] of Object.entries(trees).sort()) visit(label, dir);
  return createHash('sha256').update(JSON.stringify(records)).digest('hex');
}
