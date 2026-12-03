import * as fs from 'fs';
import * as path from 'path';
import * as os from 'os';
import { createHash, randomUUID } from 'crypto';
import { MeshFileLock } from '../mesh-file-lock';
import { WindowsTaskLock } from '../windows-process-helper';
import { PlanRecord } from './types';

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
  async create(record: PlanRecord): Promise<PlanRecord> { return this.locked(record.planId, () => { if (this.get(record.planId)) throw new Error('Plan already exists'); if (record.revision !== 0) throw new Error('Initial revision must be zero'); this.write(record); return this.get(record.planId)!; }); }
  async update(planId: string, expectedRevision: number, change: (plan: PlanRecord) => void): Promise<PlanRecord> {
    return this.locked(planId, () => { const plan = this.get(planId); if (!plan) throw new Error(`Plan not found: ${planId}`); if (plan.revision !== expectedRevision) throw new PlanRevisionConflict(expectedRevision, plan.revision); change(plan); if (plan.planId !== planId || plan.revision !== expectedRevision || plan.schema !== 'mesh-plan/v1') throw new Error('Cannot change plan identity or revision'); plan.revision++; plan.updatedAt = new Date().toISOString(); this.write(plan); return this.get(planId)!; });
  }
}
