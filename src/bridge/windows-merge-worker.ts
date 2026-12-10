import { MergeCoordinator, MergeResult } from './merge-coordinator';
import { MeshFileLock, NativeMergeRunIdentity } from './mesh-file-lock';
import { TaskStore } from './task-store';
import { WindowsMergeJobLease } from './windows-job';
import * as fs from 'fs';

interface WorkerRequest {
  storageDir: string;
  threadId: string;
  lockPath: string;
  identity: NativeMergeRunIdentity;
  lease: WindowsMergeJobLease;
  testHooksFile?: string;
}

function readHooks(file?: string): any {
  if (!file) return undefined;
  try { return JSON.parse(fs.readFileSync(file, 'utf8')); } catch { return undefined; }
}

function writeHooks(file: string, hooks: any): void {
  const temp = `${file}.${process.pid}.tmp`;
  fs.writeFileSync(temp, JSON.stringify(hooks));
  fs.renameSync(temp, file);
}

/** Runs the existing MergeCoordinator business flow inside the native Job subtree. */
async function main(): Promise<void> {
  let store: TaskStore | undefined;
  try {
    const request = JSON.parse(process.argv[2] || '') as WorkerRequest;
    process.env.MESH_NATIVE_MERGE_WORKER = '1';
    if (!request?.storageDir || !request.threadId || request.identity?.threadId !== request.threadId) {
      throw new Error('Native merge worker request is missing its run identity.');
    }
    store = new TaskStore(request.storageDir);
    store.ensureUpToDate();
    const task = store.getTask(request.threadId);
    const run = task?.execution?.run;
    const target = task?.worktree?.deliveryTarget;
    if (task?.execution?.version !== 2 || run?.id !== request.identity.runId ||
        task.execution.operationId !== request.identity.operationId || task.execution.generation !== request.identity.generation ||
        run.state !== 'active' || task.status !== 'merging' || task.cleanup ||
        target?.ref !== request.identity.deliveryTarget.ref || target?.branch !== request.identity.deliveryTarget.branch ||
        target?.repositoryPath !== request.identity.deliveryTarget.repositoryPath ||
        target?.checkoutPath !== request.identity.deliveryTarget.checkoutPath || target?.baseCommit !== request.identity.deliveryTarget.baseCommit) {
      throw new Error('Native merge worker refused a stale or mismatched persisted run, operation, generation, lease, or delivery target.');
    }
    const lock = new MeshFileLock(request.lockPath);
    lock.adoptNativeJobLease(request.lease);
    const coordinator = new MergeCoordinator(store, request.storageDir, lock);
    if (request.testHooksFile) {
      const hooksFile = request.testHooksFile;
      const originalReleaseAndConfirm = MeshFileLock.prototype.releaseAndConfirm;
      MeshFileLock.prototype.releaseAndConfirm = async function(release, timeoutMs) {
        const hooks = readHooks(hooksFile) || {};
        if (this.lockPath.toLowerCase().includes(`${require('path').sep}merge-locks${require('path').sep}repository${require('path').sep}`) &&
            hooks.repositoryReleaseUnconfirmedOnce) {
          hooks.repositoryReleaseUnconfirmedOnce = false;
          hooks.repositoryReleaseUnconfirmedInjected = true;
          writeHooks(hooksFile, hooks);
          // Signal release, but deliberately withhold the helper acknowledgement.
          // The controller must preserve the run and exact repository domain.
          release?.();
          return false;
        }
        return originalReleaseAndConfirm.call(this, release, timeoutMs);
      };
      const originalTransition = store.transitionExecution.bind(store);
      (store as any).transitionExecution = (threadId: string, ...args: any[]) => {
        const hooks = readHooks(hooksFile);
        if (threadId === request.threadId && hooks?.failRepositoryEvidenceCasRemaining > 0 &&
            String(args[1]).includes('repository_lock_release_unconfirmed')) {
          hooks.failRepositoryEvidenceCasRemaining--;
          hooks.failedRepositoryEvidenceCas = (hooks.failedRepositoryEvidenceCas || 0) + 1;
          writeHooks(hooksFile, hooks);
          return Promise.reject(new Error('Execution revision mismatch: injected repository evidence CAS failure'));
        }
        if (threadId === request.threadId && /finishStashRecoveryPending/.test(new Error().stack || '') && hooks?.failPendingEvidenceCasRemaining > 0) {
          hooks.failPendingEvidenceCasRemaining--;
          hooks.failedPendingEvidenceCas = (hooks.failedPendingEvidenceCas || 0) + 1;
          writeHooks(hooksFile, hooks);
          return Promise.reject(new Error(`Execution revision mismatch for task ${threadId}: injected pending-evidence CAS failure`));
        }
        return (originalTransition as any)(threadId, ...args);
      };
      const internals = coordinator as any;
      const originalLoggedGit = internals.loggedGit.bind(coordinator);
      internals.loggedGit = async (threadId: string, cwd: string, args: string[], ...rest: any[]) => {
        const hooks = readHooks(hooksFile) || {};
        if (args[0] === 'update-ref' && args[1] === request.identity.deliveryTarget.ref) {
          hooks.targetRefUpdates = (hooks.targetRefUpdates || 0) + 1; writeHooks(hooksFile, hooks);
        }
        return originalLoggedGit(threadId, cwd, args, ...rest);
      };
      const originalWrite = internals.writeLockedGitFile.bind(coordinator);
      internals.writeLockedGitFile = (file: string, data: Buffer) => {
        const hooks = readHooks(hooksFile) || {};
        if (!file.toLowerCase().includes(`${require('path').sep}logs${require('path').sep}`) && hooks.pauseAtStashMetadataWrite) {
          hooks.stashMetadataWriteEntered = true;
          writeHooks(hooksFile, hooks);
          if (hooks.stallMarkerFile) fs.writeFileSync(hooks.stallMarkerFile, String(process.pid));
          const waitCell = new Int32Array(new SharedArrayBuffer(4));
          while (hooks.releaseStashMetadataWrite && !fs.existsSync(hooks.releaseStashMetadataWrite)) Atomics.wait(waitCell, 0, 0, 25);
        }
        if (!file.toLowerCase().includes(`${require('path').sep}logs${require('path').sep}`) && hooks.failStashMetadataOnce) {
          hooks.failStashMetadataOnce = false;
          hooks.stashMetadataFailureInjected = true;
          writeHooks(hooksFile, hooks);
          throw new Error('injected stash metadata publication failure');
        }
        return originalWrite(file, data);
      };
    }
    const result: MergeResult = await coordinator.mergeApprovedAttempt(request.threadId, async () => {}, () => {}, true);
    process.stdout.write(`${JSON.stringify({ result })}\n`);
    process.exitCode = 0;
  } catch (error) {
    process.stdout.write(`${JSON.stringify({ error: { message: (error as Error)?.message || String(error), stack: (error as Error)?.stack } })}\n`);
    process.exitCode = 1;
  } finally {
    store?.dispose();
  }
}

void main();
