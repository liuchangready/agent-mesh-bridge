import * as fs from 'fs';
import * as path from 'path';
import * as os from 'os';
import { createHash, randomUUID } from 'crypto';
import { MeshFileLock } from '../mesh-file-lock';
import { WindowsTaskLock } from '../windows-process-helper';
import { PlanDispatchIntent, PlanEvent, PlanRecord } from './types';

export class PlanRevisionConflict extends Error {
  constructor(public readonly expected: number, public readonly actual: number) { super(`Plan revision conflict: expected ${expected}, actual ${actual}`); this.name = 'PlanRevisionConflict'; }
}

export class PlanStore {
  private readonly root: string;
  private readonly sourceRoot: string;
  private readonly identity: string;
  constructor(root = path.join(os.homedir(), '.agent-mesh-bridge', 'plans')) {
    this.sourceRoot = path.resolve(root);
    fs.mkdirSync(this.sourceRoot, { recursive: true });
    this.root = fs.realpathSync.native(this.sourceRoot);
    this.identity = this.directoryIdentity(this.root);
  }
  private directoryIdentity(dir: string): string {
    const stat = fs.statSync(dir, { bigint: true });
    if (!stat.isDirectory() || stat.ino === 0n) throw new Error('Plan store directory identity unavailable');
    return `${stat.dev}:${stat.ino}`;
  }
  private assertRootIdentity(): void {
    if (this.directoryIdentity(this.sourceRoot) !== this.identity || this.directoryIdentity(this.root) !== this.identity) throw new Error('Plan store directory identity changed');
  }
  private file(planId: string): string { if (!/^plan_\d{8}_\d{6}_[a-f0-9]{8}$/.test(planId)) throw new Error('Invalid planId'); return path.join(this.root, planId, 'plan.json'); }
  get(planId: string): PlanRecord | undefined {
    const file = this.file(planId); let content: string;
    try { content = fs.readFileSync(file, 'utf8'); } catch (error) { if ((error as NodeJS.ErrnoException).code === 'ENOENT') return undefined; throw error; }
    const record = JSON.parse(content) as PlanRecord;
    if (record.schema !== 'mesh-plan/v1' || record.planId !== planId || !Number.isSafeInteger(record.revision) || record.revision < 0 || !Array.isArray(record.nodes)) throw new Error(`Corrupt plan record: ${planId}`);
    return record;
  }
  list(): PlanRecord[] { if (!fs.existsSync(this.root)) return []; return fs.readdirSync(this.root, { withFileTypes: true }).filter(e => e.isDirectory() && /^plan_\d{8}_\d{6}_[a-f0-9]{8}$/.test(e.name)).map(e => this.get(e.name)!).filter(Boolean); }
  private async locked<T>(id: string, fn: () => T): Promise<T> {
    this.assertRootIdentity();
    const file = this.file(id); fs.mkdirSync(path.dirname(file), { recursive: true });
    // WindowsTaskLock hashes its path case-insensitively; use a physical directory
    // identity in a synthetic absolute path so case-sensitive directories stay distinct.
    const key = createHash('sha256').update(`${this.identity}\0${id}`).digest('hex');
    const lockPath = process.platform === 'win32' ? `C:\\agent-mesh-plan-lock-${key}` : path.join(this.root, `${id}.lock`);
    const lock = process.platform === 'win32' ? new WindowsTaskLock(lockPath) : new MeshFileLock(lockPath);
    try { const release = await lock.acquire(undefined, undefined, 15000); if (!release) throw new Error(`Plan lock timeout: ${id}`); try { this.assertRootIdentity(); return fn(); } finally { await release(); } } finally { lock.dispose(); }
  }
  private write(record: PlanRecord): void {
    const file = this.file(record.planId); const temp = `${file}.${randomUUID()}.tmp`;
    try { const fd = fs.openSync(temp, 'wx', 0o600); try { fs.writeFileSync(fd, JSON.stringify(record, null, 2), 'utf8'); fs.fsyncSync(fd); } finally { fs.closeSync(fd); } fs.renameSync(temp, file); } finally { try { fs.unlinkSync(temp); } catch (e) { if ((e as NodeJS.ErrnoException).code !== 'ENOENT') throw e; } }
  }
  private intentFile(id: string, intentId: string): string {
    if (!/^[A-Za-z0-9_-]{1,128}$/.test(intentId)) throw new Error('Invalid intentId');
    return path.join(path.dirname(this.file(id)), 'intents', `${intentId}.json`);
  }
  private atomicFile(file: string, value: string): void {
    fs.mkdirSync(path.dirname(file), { recursive: true }); const temp = `${file}.${randomUUID()}.tmp`;
    try { const fd = fs.openSync(temp, 'wx', 0o600); try { fs.writeFileSync(fd, value, 'utf8'); fs.fsyncSync(fd); } finally { fs.closeSync(fd); } fs.renameSync(temp, file); }
    finally { try { fs.unlinkSync(temp); } catch (e) { if ((e as NodeJS.ErrnoException).code !== 'ENOENT') throw e; } }
  }
  private diskIntents(id: string): PlanDispatchIntent[] {
    const dir = path.join(path.dirname(this.file(id)), 'intents'); let names: string[];
    try { names = fs.readdirSync(dir); } catch (e) { if ((e as NodeJS.ErrnoException).code === 'ENOENT') return []; throw e; }
    return names.filter(n => n.endsWith('.json')).sort().map(name => {
      const item = JSON.parse(fs.readFileSync(path.join(dir, name), 'utf8')) as PlanDispatchIntent;
      if (!item || this.intentFile(id, item.intentId) !== path.join(dir, name) || typeof item.nodeId !== 'string' || !item.nodeId || !['pm', 'user'].includes(item.by) || !['accepted', 'executing', 'executed', 'execution_failed', 'rejected_at_execution'].includes(item.state) || typeof item.acceptedAt !== 'string' || (item.briefAddendum !== undefined && (typeof item.briefAddendum !== 'string' || Buffer.byteLength(item.briefAddendum, 'utf8') > 8192))) throw new Error(`Invalid plan intent: ${name}`);
      return item;
    });
  }
  private diskEvents(id: string): PlanEvent[] {
    const file = path.join(path.dirname(this.file(id)), 'events.jsonl'); let text: string;
    try { text = fs.readFileSync(file, 'utf8'); } catch (e) { if ((e as NodeJS.ErrnoException).code === 'ENOENT') return []; throw e; }
    if (text && !text.endsWith('\n')) throw new Error('Incomplete plan event log');
    return text.split('\n').filter(Boolean).map((line, index) => { const event = JSON.parse(line) as PlanEvent; if (!event || event.seq !== index + 1 || typeof event.type !== 'string' || typeof event.at !== 'string') throw new Error('Invalid plan event log'); return event; });
  }
  /** Reconcile the atomic plan outbox with individually published files while
   * holding the same short lock as plan CAS. Conflicts fail closed. */
  private reconcileFiles(plan: PlanRecord): boolean {
    const logPath = path.join(path.dirname(this.file(plan.planId)), 'events.jsonl');
    try {
      const bytes = fs.readFileSync(logPath); const lastNewline = bytes.lastIndexOf(10);
      if (bytes.length && lastNewline !== bytes.length - 1) {
        const prefix = bytes.subarray(0, lastNewline + 1); const tail = bytes.subarray(lastNewline + 1);
        const priorLines = prefix.length ? prefix.toString('utf8').split('\n').length - 1 : 0;
        if (prefix.length) {
          const lines = prefix.toString('utf8').trimEnd().split('\n');
          if (lines.some((line, index) => !plan.events?.[index] || JSON.stringify(JSON.parse(line)) !== JSON.stringify(plan.events[index]))) throw new Error('Event log prefix does not match outbox evidence');
        }
        const expected = plan.events?.[priorLines]; const encoded = expected && Buffer.from(JSON.stringify(expected) + '\n', 'utf8');
        if (!encoded || tail.length >= encoded.length || !encoded.subarray(0, tail.length).equals(tail)) throw new Error('Incomplete plan event log without matching outbox evidence');
        const fd = fs.openSync(logPath, 'r+'); try { fs.ftruncateSync(fd, prefix.length); fs.fsyncSync(fd); } finally { fs.closeSync(fd); }
      }
    } catch (e) { if ((e as NodeJS.ErrnoException).code !== 'ENOENT') throw e; }
    let changed = false; const intents = plan.dispatchIntents ?? []; const disk = this.diskIntents(plan.planId);
    for (const item of disk) {
      const prior = intents.find(i => i.intentId === item.intentId);
      if (!prior) { if (item.state !== 'accepted') throw new Error('Intent has no matching plan attempt'); intents.push(item); changed = true; }
      else if (prior.nodeId !== item.nodeId || prior.by !== item.by || prior.briefAddendum !== item.briefAddendum || prior.acceptedAt !== item.acceptedAt) throw new Error('Plan intent identity conflict');
    }
    if (intents.length) plan.dispatchIntents = intents;
    const logged = this.diskEvents(plan.planId); const events = plan.events ?? [];
    for (const event of logged) {
      const prior = events[event.seq - 1];
      if (!prior) { if (event.seq !== events.length + 1) throw new Error('Plan event sequence gap'); events.push(event); changed = true; }
      else if (JSON.stringify(prior) !== JSON.stringify(event)) throw new Error('Plan event identity conflict');
    }
    if (events.length) plan.events = events;
    if (plan.nextEventSeq < events.length + 1) { plan.nextEventSeq = events.length + 1; changed = true; }
    if (events.length && (plan.nextEventSeq !== events.length + 1 || plan.eventCursor > events.length)) throw new Error('Plan event sequence is incomplete');
    return changed;
  }
  private publishFiles(plan: PlanRecord): void {
    for (const intent of plan.dispatchIntents || []) {
      const file = this.intentFile(plan.planId, intent.intentId); const content = JSON.stringify(intent); let prior: string | undefined;
      try { prior = fs.readFileSync(file, 'utf8'); } catch (e) { if ((e as NodeJS.ErrnoException).code !== 'ENOENT') throw e; }
      if (prior !== content) this.atomicFile(file, content);
    }
    const events = plan.events || []; const logged = this.diskEvents(plan.planId);
    for (let i = 0; i < logged.length; i++) if (!events[i] || JSON.stringify(events[i]) !== JSON.stringify(logged[i])) throw new Error('Plan event identity conflict');
    if (logged.length < events.length) {
      const file = path.join(path.dirname(this.file(plan.planId)), 'events.jsonl'); const fd = fs.openSync(file, 'a', 0o600);
      try { for (let i = logged.length; i < events.length; i++) { if (events[i].seq !== i + 1) throw new Error('Plan event sequence gap'); fs.writeSync(fd, JSON.stringify(events[i]) + '\n'); fs.fsyncSync(fd); } } finally { fs.closeSync(fd); }
    }
  }
  async sync(planId: string): Promise<PlanRecord> { return this.locked(planId, () => { const plan = this.get(planId); if (!plan) throw new Error(`Plan not found: ${planId}`); if (this.reconcileFiles(plan)) { plan.revision++; plan.updatedAt = new Date().toISOString(); this.write(plan); } this.publishFiles(plan); return plan; }); }
  async create(record: PlanRecord): Promise<PlanRecord> { return this.locked(record.planId, () => { if (this.get(record.planId)) throw new Error('Plan already exists'); if (record.revision !== 0) throw new Error('Initial revision must be zero'); this.write(record); this.publishFiles(record); return this.get(record.planId)!; }); }
  async update(planId: string, expectedRevision: number, change: (plan: PlanRecord) => void): Promise<PlanRecord> {
    return this.locked(planId, () => { const plan = this.get(planId); if (!plan) throw new Error(`Plan not found: ${planId}`); if (this.reconcileFiles(plan)) { plan.revision++; plan.updatedAt = new Date().toISOString(); this.write(plan); this.publishFiles(plan); } if (plan.revision !== expectedRevision) throw new PlanRevisionConflict(expectedRevision, plan.revision); change(plan); if (plan.planId !== planId || plan.revision !== expectedRevision || plan.schema !== 'mesh-plan/v1') throw new Error('Cannot change plan identity or revision'); plan.revision++; plan.updatedAt = new Date().toISOString(); this.write(plan); this.publishFiles(plan); return this.get(planId)!; });
  }
  /** Serializes the whole host dispatch boundary independently of the short
   * plan write lock. An OS-held lock prevents a second host from interpreting
   * a not-yet-created task reservation as proof that dispatch has stopped. */
  async withSchedulerLock<T>(id: string, fn: () => Promise<T>): Promise<T> {
    return this.withHostLock(id, 'scheduler', fn);
  }
  async withPmLock<T>(id: string, fn: () => Promise<T>): Promise<T> {
    return this.withHostLock(id, 'pm', fn);
  }
  private async withHostLock<T>(id: string, kind: 'scheduler' | 'pm', fn: () => Promise<T>): Promise<T> {
    this.assertRootIdentity(); this.file(id);
    const key = createHash('sha256').update(`${this.identity}\0${kind}\0${id}`).digest('hex');
    const lockPath = process.platform === 'win32' ? `C:\\agent-mesh-plan-${kind}-${key}` : path.join(this.root, `${id}.${kind}.lock`);
    const lock = process.platform === 'win32' ? new WindowsTaskLock(lockPath) : new MeshFileLock(lockPath);
    try { const release = await lock.acquire(undefined, undefined, 15000); if (!release) throw new Error(`Plan scheduler lock timeout: ${id}`); try { this.assertRootIdentity(); return await fn(); } finally { await release(); } } finally { lock.dispose(); }
  }
}
