import * as crypto from 'crypto';
import * as fs from 'fs';
import * as path from 'path';

/** Atomically publish recovery evidence without discarding the previous journal. */
export function writeMergeTransaction(file: string, value: unknown, injectedRename?: (source: string, destination: string) => void): void {
    fs.mkdirSync(path.dirname(file), { recursive: true });
    const tmp = `${file}.${process.pid}.${crypto.randomUUID()}.tmp`;
    try {
      const fd = fs.openSync(tmp, 'wx', 0o600);
      try { fs.writeFileSync(fd, JSON.stringify(value, null, 2)); fs.fsyncSync(fd); } finally { fs.closeSync(fd); }
      for (let attempt = 0; ; attempt++) {
        try {
          if (injectedRename) injectedRename(tmp, file);
          else fs.renameSync(tmp, file);
          break;
        } catch (error: any) {
          // Antivirus/indexer/readers may briefly deny replacing an existing
          // transaction on Windows. Retry the same atomic rename only; never
          // remove the destination or weaken the durable old transaction.
          if (process.platform !== 'win32' || !['EPERM', 'EACCES', 'EBUSY'].includes(error?.code) || attempt >= 19) throw error;
          Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 10);
        }
      }
      if (process.platform !== 'win32') { const dirFd = fs.openSync(path.dirname(file), 'r'); try { fs.fsyncSync(dirFd); } finally { fs.closeSync(dirFd); } }
    } finally { try { fs.unlinkSync(tmp); } catch {} }
  }
