import { createInterface } from 'readline';
import type { MeshFileLock, MeshLockHelperEvidence } from './mesh-file-lock';

export const REPOSITORY_REQUEST = 'MESH_REPOSITORY_LOCK:';
export type RepositoryMutationLock = Pick<MeshFileLock, 'lockPath' | 'acquire' | 'attachChildPid' | 'detachChildPid' | 'getActiveHelperEvidence' | 'releaseAndConfirm'>;

interface RepositoryReply {
  id: number;
  ok: boolean;
  acquired?: boolean;
  helper?: MeshLockHelperEvidence;
  birthId?: string;
  confirmed?: boolean;
  error?: string;
}

export function connectRepositoryLock(): { lock: (lockPath: string) => RepositoryMutationLock; close: () => void } {
  const input = createInterface({ input: process.stdin });
  let sequence = 0;
  let closed = false;
  const pending = new Map<number, { resolve: (reply: RepositoryReply) => void; reject: (error: Error) => void }>();
  input.on('line', line => {
    let reply: RepositoryReply;
    try { reply = JSON.parse(line); } catch { return; }
    if (!reply || !Number.isSafeInteger(reply.id)) return;
    const request = pending.get(reply.id);
    if (!request) return;
    pending.delete(reply.id);
    if (reply.ok === true) request.resolve(reply);
    else request.reject(new Error(reply.error || 'Repository lock request was refused.'));
  });
  input.on('close', () => {
    closed = true;
    for (const request of pending.values()) request.reject(new Error('Repository lock controller disconnected.'));
    pending.clear();
  });
  const request = (operation: string, child?: { pid: number; birthId?: string }): Promise<RepositoryReply> => new Promise((resolve, reject) => {
    if (closed) { reject(new Error('Repository lock controller disconnected.')); return; }
    const id = ++sequence;
    pending.set(id, { resolve, reject });
    process.stdout.write(REPOSITORY_REQUEST + JSON.stringify({ id, operation, ...child }) + '\n', error => {
      if (error && pending.delete(id)) reject(error);
    });
  });

  return {
    lock: lockPath => {
      let helper: MeshLockHelperEvidence | undefined;
      const releaseHandle = () => {};
      return {
        lockPath,
        acquire: async () => {
          const reply = await request('acquire');
          if (reply.acquired && !reply.helper) throw new Error('Repository lease acknowledgement is missing helper evidence.');
          helper = reply.helper;
          return reply.acquired ? releaseHandle : undefined;
        },
        getActiveHelperEvidence: () => helper,
        attachChildPid: async (pid, cancelled, birthId) => {
          if (!pid || cancelled?.()) throw new Error('Repository child registration was cancelled or the process is missing.');
          const reply = await request('attach', { pid, birthId });
          if (!reply.birthId || (birthId && reply.birthId !== birthId)) throw new Error('Repository child registration identity changed.');
          return reply.birthId;
        },
        detachChildPid: pid => {
          if (pid) void request('detach', { pid }).catch(() => { /* Exit proof still uses the recorded identity. */ });
        },
        releaseAndConfirm: async release => {
          if (release !== releaseHandle) return false;
          return (await request('release')).confirmed === true;
        },
      };
    },
    close: () => { input.close(); process.stdin.pause(); },
  };
}
