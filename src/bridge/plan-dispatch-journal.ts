import * as fs from 'fs';
import * as path from 'path';
import * as crypto from 'crypto';
import { DelegationThread, PlanRef } from './types';
import { TaskStore, THREADS_DIR_NAME } from './task-store';

/** A durable reservation is never discarded automatically. A missing or corrupt
 * reservation, a vanished row, and uncertain side effects must not cause replay. */
export type PlanDispatchReconciliation =
  | { state: 'created'; threadId: string; task: DelegationThread }
  | { state: 'deleted'; threadId: string; evidence: import('./types').PlanDeletedDispatchEvidence }
  | { state: 'no_side_effects' }
  | { state: 'in_progress'; threadId: string }
  | { state: 'unknown'; threadId?: string; reason: string };
export interface PlanDispatchReservation {
  version: 1; planRef: PlanRef; threadId: string;
  workspaceRoot: string; commonDir: string; deliveryRef: string; deliveryRepositoryPath: string;
}
const active = new Set<string>();
function key(ref: PlanRef): string {
  if (!ref || typeof ref.planId !== 'string' || !ref.planId.trim() || typeof ref.nodeId !== 'string' || !ref.nodeId.trim() ||
      typeof ref.intentId !== 'string' || !ref.intentId.trim() || !Number.isSafeInteger(ref.attemptNo) || ref.attemptNo < 1) throw new Error('Invalid planRef');
  return crypto.createHash('sha256').update(JSON.stringify([ref.planId, ref.nodeId, ref.attemptNo])).digest('hex');
}
function sameRef(a: PlanRef | undefined, b: PlanRef): boolean {
  return !!a && a.planId === b.planId && a.nodeId === b.nodeId && a.attemptNo === b.attemptNo && a.intentId === b.intentId;
}
export class PlanDispatchJournal {
  constructor(private readonly storageDir: string, private readonly store: TaskStore) {}
  private file(ref: PlanRef): string { return path.join(this.storageDir, 'plan-dispatches', key(ref) + '.json'); }
  /** Exclusive create is the cross-process ownership claim. Never overwrite it. */
  reserve(record: PlanDispatchReservation): boolean {
    const file = this.file(record.planRef);
    fs.mkdirSync(path.dirname(file), { recursive: true });
    let fd: number;
    try { fd = fs.openSync(file, 'wx', 0o600); } catch (e) {
      if ((e as NodeJS.ErrnoException).code === 'EEXIST') return false;
      throw e;
    }
    active.add(file);
    try { fs.writeFileSync(fd, JSON.stringify(record)); fs.fsyncSync(fd); } catch (error) { active.delete(file); throw error; } finally { fs.closeSync(fd); }
    if (process.platform !== 'win32') {
      try { const dirFd = fs.openSync(path.dirname(file), 'r'); try { fs.fsyncSync(dirFd); } finally { fs.closeSync(dirFd); } }
      catch (error) { active.delete(file); throw error; }
    }
    return true;
  }
  end(ref: PlanRef): void { active.delete(this.file(ref)); }
  /** Append-only proof, written only by the reservation owner after cleanup and
   * successful read-only Git checks. A partial write remains uncertain. */
  recordNoSideEffects(record: PlanDispatchReservation): void {
    const file = this.file(record.planRef);
    if (!active.has(file) || JSON.stringify(this.read(record.planRef)) !== JSON.stringify(record)) throw new Error('Reservation ownership or identity changed');
    const receipt = file + '.no-side-effects';
    const temporary = receipt + `.${crypto.randomUUID()}.tmp`;
    let published = false;
    try {
      const fd = fs.openSync(temporary, 'wx', 0o600);
      try { fs.writeFileSync(fd, JSON.stringify({ version: 1, reservation: record })); fs.fsyncSync(fd); }
      finally { fs.closeSync(fd); }
      // Link without replacing an earlier receipt, then remove the staging name.
      fs.linkSync(temporary, receipt);
      published = true;
      if (process.platform !== 'win32') {
        const dirFd = fs.openSync(path.dirname(file), 'r');
        try { fs.fsyncSync(dirFd); } finally { fs.closeSync(dirFd); }
      }
      fs.unlinkSync(temporary);
    } catch (error) {
      let receiptRemoved = !published;
      if (published) { try { fs.unlinkSync(receipt); receiptRemoved = true; } catch {} }
      // A remaining staging name makes an uncertain published receipt fail closed.
      if (receiptRemoved) { try { fs.unlinkSync(temporary); } catch {} }
      throw error;
    }
  }
  read(ref: PlanRef): PlanDispatchReservation | undefined {
    const file = this.file(ref);
    let content: string;
    try { content = fs.readFileSync(file, 'utf8'); }
    catch (error) { if ((error as NodeJS.ErrnoException).code === 'ENOENT') return undefined; throw error; }
    const value = JSON.parse(content) as PlanDispatchReservation;
    if (value.version !== 1 || !sameRef(value.planRef, ref) || !value.threadId || !value.workspaceRoot || !value.commonDir || !value.deliveryRef || !value.deliveryRepositoryPath) throw new Error('Reservation is corrupt or belongs to another intent');
    return value;
  }
  reconcile(ref: PlanRef): PlanDispatchReconciliation {
    const file = this.file(ref);
    let reservation: PlanDispatchReservation | undefined;
    try { reservation = this.read(ref); } catch { return { state: 'unknown', reason: 'Reservation is corrupt or belongs to another intent' }; }
    // TaskStore intentionally skips unreadable rows for ordinary UI reads. A
    // reconciliation must not infer uniqueness from that incomplete view.
    const matching: DelegationThread[] = [];
    try {
      const dir = path.join(this.storageDir, THREADS_DIR_NAME);
      const identities = new Set<string>();
      const names = fs.readdirSync(dir);
      if (names.some(name => name.includes('.json.tmp.'))) throw new Error('unfinished task ledger write');
      for (const name of names.filter(n => n.endsWith('.json'))) {
        const row = JSON.parse(fs.readFileSync(path.join(dir, name), 'utf8'));
        if (!row || typeof row.threadId !== 'string' || !row.workspace?.id || !row.workspace?.executionPath ||
            (row.worktree && row.worktree.path !== row.workspace.executionPath)) throw new Error('invalid row');
        if (row.planRef !== undefined && (!row.planRef || typeof row.planRef.planId !== 'string' || !row.planRef.planId.trim() ||
            typeof row.planRef.nodeId !== 'string' || !row.planRef.nodeId.trim() || typeof row.planRef.intentId !== 'string' ||
            !row.planRef.intentId.trim() || !Number.isSafeInteger(row.planRef.attemptNo) || row.planRef.attemptNo < 1)) throw new Error('invalid plan reference');
        if (name !== `${row.threadId.replace(/[^A-Za-z0-9_-]/g, '_')}.json` || identities.has(row.threadId)) throw new Error('duplicate or mismatched task identity');
        identities.add(row.threadId);
        if (row.planRef && row.planRef.planId === ref.planId && row.planRef.nodeId === ref.nodeId && row.planRef.attemptNo === ref.attemptNo) matching.push(row);
      }
    } catch { return { state: 'unknown', threadId: reservation?.threadId, reason: 'Task ledger cannot be completely inspected' }; }
    if (!reservation) {
      if (matching.length) return { state: 'unknown', reason: 'Task exists without its reservation' };
      try {
        const dir = path.dirname(file);
        const names = fs.readdirSync(dir);
        if (names.some(name => name.startsWith(path.basename(file) + '.no-side-effects'))) return { state: 'unknown', reason: 'Attempt evidence exists without its reservation' };
      } catch (error) {
        if ((error as NodeJS.ErrnoException).code !== 'ENOENT') return { state: 'unknown', reason: 'Attempt evidence cannot be inspected' };
      }
      return { state: 'no_side_effects' };
    }
    if (matching.length > 1) return { state: 'unknown', threadId: reservation.threadId, reason: 'Multiple tasks match this attempt' };
    let deleted: import('./types').PlanDeletedDispatchEvidence | undefined;
    try { deleted = this.store.getDeletedPlanEvidence(reservation.threadId); } catch { return { state: 'unknown', threadId: reservation.threadId, reason: 'Deletion evidence cannot be completely inspected' }; }
    const task = matching[0];
    const tombstoned = this.store.isTaskTombstoned(reservation.threadId);
    if (task) {
      if (task.threadId !== reservation.threadId || !sameRef(task.planRef, ref) || task.workspace.rootPath !== reservation.workspaceRoot ||
          task.worktree?.commonDir !== reservation.commonDir || task.worktree?.deliveryTarget?.ref !== reservation.deliveryRef ||
          task.worktree?.deliveryTarget?.repositoryPath !== reservation.deliveryRepositoryPath)
        return { state: 'unknown', threadId: reservation.threadId, reason: 'Task binding conflicts with reservation' };
      if (!deleted && !tombstoned) return { state: 'created', threadId: task.threadId, task };
    }
    if (active.has(file)) return { state: 'in_progress', threadId: reservation.threadId };
    try {
      if (fs.readdirSync(path.dirname(file)).some(name => name.startsWith(path.basename(file) + '.no-side-effects.') && name.endsWith('.tmp')))
        return { state: 'unknown', threadId: reservation.threadId, reason: 'No-side-effects proof publication was interrupted' };
      const receipt = JSON.parse(fs.readFileSync(file + '.no-side-effects', 'utf8'));
      if (receipt.version === 1 && JSON.stringify(receipt.reservation) === JSON.stringify(reservation)) return deleted || tombstoned || task ? { state: 'unknown', threadId: reservation.threadId, reason: 'Task or deletion evidence conflicts with no-side-effects receipt' } : { state: 'no_side_effects' };
      return { state: 'unknown', threadId: reservation.threadId, reason: 'No-side-effects evidence does not match reservation' };
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== 'ENOENT') return { state: 'unknown', threadId: reservation.threadId, reason: 'No-side-effects evidence cannot be read' };
    }
    if (deleted) {
      if (!sameRef(deleted.planRef, ref) || deleted.threadId !== reservation.threadId || deleted.workspaceRoot !== reservation.workspaceRoot || deleted.commonDir !== reservation.commonDir || deleted.deliveryRef !== reservation.deliveryRef || deleted.deliveryRepositoryPath !== reservation.deliveryRepositoryPath) return { state: 'unknown', threadId: reservation.threadId, reason: 'Deletion evidence conflicts with dispatch reservation' };
      return { state: 'deleted', threadId: reservation.threadId, evidence: deleted };
    }
    return { state: 'unknown', threadId: reservation.threadId, reason: 'Reservation has no task; side effects or owner exit cannot be proved' };
  }
}
