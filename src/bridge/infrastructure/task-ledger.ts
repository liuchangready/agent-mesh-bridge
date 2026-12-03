import * as fs from 'fs';
import * as path from 'path';
import { DelegationThread } from '../types';

/**
 * Normalize legacy thread status in-place.
 * Historical ledgers may carry `status: 'reworking'`; normalize it to `'running'`
 * on read while preserving all rounds, sessions, worktree, token usage, and interruptions.
 */
export function normalizeThread(thread: DelegationThread): DelegationThread {
  if (!thread) return thread;
  const oldStatus = thread.status as string;
  if (oldStatus === 'waiting_review') thread.status = 'reviewing';
  if (oldStatus === 'waiting_merge') {
    const phase = thread.worktree?.integration?.phase;
    if (phase === 'waiting' || phase === 'ready' || !phase) {
      thread.status = 'queued';
      thread.queuePhase = 'merge';
    } else if (['blocked', 'conflict', 'validation_failed'].includes(phase)) {
      thread.status = 'reviewing';
      if (thread.worktree) thread.worktree.mergePending = true;
    } else {
      thread.status = 'merging';
    }
  }
  if (oldStatus === 'reworking') {
    thread.status = 'running';
  }
  if (thread.status !== 'queued' && thread.status !== 'paused') thread.queuePhase = undefined;
  // Controller records already carry explicit failure and execution identities.
  if (thread.execution) return thread;
  if (oldStatus === 'review_failed' || oldStatus === 'merge_failed' || oldStatus === 'failed') {
    const validStage = thread.failure?.stage && ['bootstrap', 'execution', 'review', 'merge'].includes(thread.failure.stage)
      ? thread.failure.stage : undefined;
    const stage = oldStatus === 'review_failed' ? 'review' : oldStatus === 'merge_failed' ? 'merge' :
      validStage || (thread.reviewBootstrap?.phase === 'failed' ? 'bootstrap' : 'execution');
    const work = [...(thread.rounds || [])].reverse().find(r => r.type !== 'approval');
    const merge = [...(thread.mergeHistory || [])].reverse().find(e => e.result === 'failed');
    const reason = oldStatus === 'review_failed' ? thread.reviewFailure?.reason : oldStatus === 'merge_failed' ? merge?.error :
      thread.failure?.reason || (stage === 'bootstrap' ? thread.reviewBootstrap?.lastError : stage === 'review' ? thread.reviewFailure?.reason :
        stage === 'merge' ? merge?.error : work?.error || work?.interruption?.reason);
    thread.status = 'failed';
    thread.failure = { ...(oldStatus === 'failed' ? thread.failure : undefined), stage,
      reason: reason?.trim() || '旧任务失败，原因未记录',
      at: (oldStatus === 'failed' && thread.failure?.at) || (stage === 'review' ? thread.reviewFailure?.at : stage === 'merge' ? merge?.at : undefined) || thread.updatedAt || thread.createdAt };
  }
  if ((thread.finalSummary?.kind as string) === 'review_failed' && thread.finalSummary) {
    thread.finalSummary.kind = 'failed';
    thread.finalSummary.failureStage = 'review';
  }
  return thread;
}

/** Read raw data before the store applies its admission checks. */
export function readRawThreadFile(file: string): any {
  return JSON.parse(fs.readFileSync(file, 'utf8'));
}

/** Decode an authoritative record, retaining historical compatibility. */
export function readThreadFile(file: string): DelegationThread {
  return normalizeThread(readRawThreadFile(file) as DelegationThread);
}

/** Durably publish a complete record by atomic replacement. */
export function writeThreadFile(file: string, thread: DelegationThread): void {
    const temp = `${file}.tmp.${process.pid}.${Date.now()}`;
    try {
      const fd = fs.openSync(temp, 'w');
      try { fs.writeFileSync(fd, JSON.stringify(thread, null, 2), 'utf8'); fs.fsyncSync(fd); }
      finally { fs.closeSync(fd); }
      for (let attempt = 0; ; attempt++) {
        try { fs.renameSync(temp, file); break; }
        catch (error: any) {
          // Windows readers/scanners can briefly deny replacement. Preserve the
          // old file and retry only the same atomic publish, never the mutation.
          if (process.platform !== 'win32' || !['EPERM', 'EACCES', 'EBUSY'].includes(error?.code) || attempt >= 19) throw error;
          Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 10);
        }
      }
      if (process.platform !== 'win32') {
        const dirFd = fs.openSync(path.dirname(file), 'r');
        try { fs.fsyncSync(dirFd); } finally { fs.closeSync(dirFd); }
      }
    } catch (err) {
      try {
        if (fs.existsSync(temp)) fs.unlinkSync(temp);
      } catch {}
      throw err;
    }
}

/** Flush the tombstone before the caller removes the task file. */
export function appendTombstoneFile(file: string, record: unknown): void {
    const dir = path.dirname(file);
    fs.mkdirSync(dir, { recursive: true });
    const existed = fs.existsSync(file);
    const fd = fs.openSync(file, 'a');
    try {
      const line = Buffer.from(`${JSON.stringify(record)}\n`, 'utf8');
      const written = fs.writeSync(fd, line, 0, line.length);
      if (written !== line.length) throw new Error(`Short tombstone append: wrote ${written}/${line.length} bytes.`);
      fs.fsyncSync(fd);
    } finally {
      try {
        fs.closeSync(fd);
      } catch {}
    }
    if (!existed) {
      try {
        const dirFd = fs.openSync(dir, 'r');
        try { fs.fsyncSync(dirFd); } finally { fs.closeSync(dirFd); }
      } catch {
        // Directory fsync is unsupported on some platforms; the file record is
        // still fsynced and append-only, so no concurrent writer can erase it.
      }
    }
}

/** Publish the best-effort, derived aggregate snapshot. */
export function writeAggregateFile(file: string, threads: DelegationThread[]): void {
  const temp = `${file}.tmp.${process.pid}.${Date.now()}`;
  try {
    fs.writeFileSync(temp, JSON.stringify(threads, null, 2), 'utf8');
    fs.renameSync(temp, file);
  } catch (err) {
    try { if (fs.existsSync(temp)) fs.unlinkSync(temp); } catch {}
    throw err;
  }
}

/** Read JSONL records; existence checks tolerate corrupt lines, cleanup reads do not. */
export function readTombstoneLines(file: string, tolerateInvalid: boolean): any[] {
  const lines = fs.readFileSync(file, 'utf8').split(/\r?\n/).filter(Boolean);
  if (!tolerateInvalid) return lines.map((line) => JSON.parse(line));
  const records: any[] = [];
  for (const line of lines) {
    try { records.push(JSON.parse(line)); } catch {}
  }
  return records;
}
