import { spawn, ChildProcessWithoutNullStreams } from 'child_process';
import { createInterface } from 'readline';
import { join, resolve } from 'path';
import { Socket } from 'net';

type HostReply = { status: 'ready' | 'acquired' | 'busy' | 'reserved' | 'registered' | 'finished' | 'stopped' | 'released' | 'not_acquired' | 'unconfirmed' | 'error'; error?: string; jobName?: string; hostPid?: number; hostBirthId?: string; activeProcesses?: number; subtreeExitConfirmed?: boolean; operation?: string; name?: string; token?: string };
type Pending = { resolve: (reply: HostReply) => void; reject: (error: Error) => void; timer: NodeJS.Timeout; operation?: string; name?: string; token?: string; owner: ChildProcessWithoutNullStreams; statePath?: string; identity?: Record<string, unknown>; indexPath?: string; timedOut?: boolean; callerSettled?: boolean; reconcileTimer?: NodeJS.Timeout };
type ExpectedHost = { pid: number; birthId: string };

/** Process-local stdio client for the reusable native Windows merge host. */
class WindowsMergeHost {
  private child?: ChildProcessWithoutNullStreams;
  private readonly pending = new Map<number, Pending>();
  private readonly held = new Map<string, ChildProcessWithoutNullStreams>();
  private readonly identities = new WeakMap<ChildProcessWithoutNullStreams, ExpectedHost>();
  private readonly exitedInstances = new Set<string>();
  private readonly instanceChildren = new Map<string, ChildProcessWithoutNullStreams>();
  private sequence = 0;
  private launches = 0;
  private idleTimer?: NodeJS.Timeout;

  public get startupCount(): number { return this.launches; }

  private identityKey(identity: ExpectedHost): string { return `${identity.pid}\0${identity.birthId}`; }

  public async waitForExit(identity: ExpectedHost, timeoutMs: number): Promise<void> {
    const key = this.identityKey(identity);
    if (this.exitedInstances.has(key)) return;
    const child = this.instanceChildren.get(key);
    if (!child) throw new Error(`Native host instance ${identity.pid}/${identity.birthId} was never observed by this controller.`);
    if (child.exitCode !== null || child.signalCode !== null) { this.exitedInstances.add(key); return; }
    await new Promise<void>((resolveWait, reject) => {
      const cleanup = () => { clearTimeout(timer); child.removeListener('exit', onExit); };
      const onExit = () => { cleanup(); this.exitedInstances.add(key); resolveWait(); };
      const timer = setTimeout(() => { cleanup(); reject(new Error(`Timed out waiting for exact native host instance ${identity.pid}/${identity.birthId} exit.`)); }, timeoutMs);
      child.once('exit', onExit);
      if (child.exitCode !== null || child.signalCode !== null) onExit();
    });
  }

  private start(expectedHost?: ExpectedHost): ChildProcessWithoutNullStreams {
    if (this.idleTimer) clearTimeout(this.idleTimer);
    this.idleTimer = undefined;
    if (this.child && this.child.exitCode === null && this.child.signalCode === null) {
      const currentIdentity = this.identities.get(this.child);
      if (this.child.stdin.destroyed || this.child.stdin.writableEnded) {
        throw new Error('The native merge host channel is closed; refusing to replay this lease RPC or start a replacement before exit is confirmed.');
      }
      if (expectedHost && (!currentIdentity || currentIdentity.pid !== expectedHost.pid || currentIdentity.birthId !== expectedHost.birthId)) {
        throw new Error('The native merge host instance for this lease is no longer available; refusing to replay its RPC in a replacement host.');
      }
      return this.child;
    }
    if (expectedHost) throw new Error('The native merge host instance for this lease has exited; refusing to start a replacement host for the stale lease.');
    const root = resolve(__dirname, '..', '..');
    const binary = join(root, 'bin', 'agent-bridge-windows-job.exe');
    const child = spawn(binary, ['--merge-host'], {
      cwd: process.env.SystemRoot ? `${process.env.SystemRoot}\\` : undefined,
      windowsHide: true,
      stdio: ['pipe', 'pipe', 'pipe'],
    }) as ChildProcessWithoutNullStreams;
    this.launches++;
    this.child = child;
    let stderrTail = '';
    const fail = (error: Error) => {
      for (const [id, pending] of this.pending) {
        if (pending.owner !== child) continue;
        clearTimeout(pending.timer);
        if (pending.reconcileTimer) clearTimeout(pending.reconcileTimer);
        pending.reject(error);
        this.pending.delete(id);
      }
    };
    const detachInstance = () => {
      if (this.child === child) this.child = undefined;
      for (const [key, owner] of this.held) if (owner === child) this.held.delete(key);
    };
    child.once('exit', (code, signal) => {
      const identity = this.identities.get(child);
      if (identity) this.exitedInstances.add(this.identityKey(identity));
      detachInstance();
      fail(new Error(`Native Windows merge host exited (${code ?? signal ?? 'unknown'})${stderrTail ? `: ${stderrTail.trim()}` : ''}.`));
    });
    child.on('error', fail);
    child.stdin.on('error', (error) => {
      detachInstance();
      fail(error);
    });
    child.stderr.on('data', (chunk) => {
      stderrTail = (stderrTail + chunk.toString()).slice(-4_096);
    });
    child.once('close', (code, signal) => {
      detachInstance();
      fail(new Error(`Native Windows merge host exited (${code ?? signal ?? 'unknown'})${stderrTail ? `: ${stderrTail.trim()}` : ''}.`));
    });
    const lines = createInterface({ input: child.stdout });
    lines.on('line', (line) => {
      try {
        const reply = JSON.parse(line) as HostReply & { id: number };
        const pending = this.pending.get(reply.id);
        if (!pending || pending.owner !== child) return;
        if (reply.operation !== pending.operation || reply.name !== pending.name || reply.token !== pending.token) return;
        this.pending.delete(reply.id);
        clearTimeout(pending.timer);
        if (pending.reconcileTimer) clearTimeout(pending.reconcileTimer);
        const request = pending;
        // Only a confirmed acquisition creates a live in-memory lease. An
        // unconfirmed reply is a quarantined durable receipt: it must block
        // future writes, but must not keep this host referenced forever when
        // the caller has no lease it can release.
        if (request.operation === 'acquire' && reply.status === 'acquired') {
          this.held.set(`${request.name}\0${request.token}`, child);
          if (reply.hostPid && reply.hostBirthId) {
            const identity = { pid: reply.hostPid, birthId: reply.hostBirthId };
            this.identities.set(child, identity);
            this.instanceChildren.set(this.identityKey(identity), child);
          }
        }
        if (request.operation === 'release' && reply.status === 'released') this.held.delete(`${request.name}\0${request.token}`);
        if (pending.timedOut) this.reconcileLateReply(pending, reply);
        else if (!pending.callerSettled) pending.resolve(reply);
        this.syncReference(child);
        this.scheduleIdleClose(child);
      } catch (error) {
        fail(error as Error);
      }
    });
    child.unref();
    (child.stdin as unknown as Socket).unref?.();
    (child.stdout as unknown as Socket).unref?.();
    (child.stderr as unknown as Socket).unref?.();
    child.once('close', () => {
      lines.close();
      child.stdin.destroy();
      child.stdout.destroy();
      child.stderr.destroy();
    });
    // If the Bridge has no other work, close the on-demand host cleanly so it
    // cannot outlive its owner and strand a named mutex.
    process.once('beforeExit', () => {
      if (this.child !== child || this.hasHeld(child) || this.hasLiveRequests(child)) return;
      try { child.stdin.end(); } catch { try { child.kill(); } catch {} }
    });
    return child;
  }

  private scheduleIdleClose(child: ChildProcessWithoutNullStreams): void {
    if (this.hasHeld(child) || this.hasLiveRequests(child) || this.child !== child) return;
    child.unref();
    (child.stdin as unknown as Socket).unref?.();
    (child.stdout as unknown as Socket).unref?.();
    (child.stderr as unknown as Socket).unref?.();
    if (this.idleTimer) clearTimeout(this.idleTimer);
    this.idleTimer = setTimeout(() => {
      this.idleTimer = undefined;
      if (this.child === child && !this.hasHeld(child) && !this.hasLiveRequests(child)) {
        try { child.stdin.end(); } catch { try { child.kill(); } catch {} }
      }
    }, 1_000);
    this.idleTimer.unref?.();
  }

  private async startForRequest(expectedHost?: ExpectedHost): Promise<ChildProcessWithoutNullStreams> {
    try { return this.start(expectedHost); }
    catch (error) {
      // A new lease may arrive in the short interval after an idle host has
      // closed stdin and before its process emits exit. Wait for that exact
      // process to exit before starting a replacement. Requests carrying an
      // existing lease identity must never migrate to a replacement host.
      if (expectedHost || !/channel is closed/i.test(String((error as Error)?.message || error))) throw error;
      const previous = this.child;
      if (!previous || (previous.exitCode !== null || previous.signalCode !== null)) return this.start();
      await new Promise<void>((resolveExit, reject) => {
        const onExit = () => { cleanup(); resolveExit(); };
        const cleanup = () => { clearTimeout(timer); previous.removeListener('exit', onExit); };
        const timer = setTimeout(() => { cleanup(); reject(new Error('Closed native merge host did not exit before a new lease admission.')); }, 5_000);
        previous.once('exit', onExit);
        if (previous.exitCode !== null || previous.signalCode !== null) onExit();
      });
      return this.start();
    }
  }

  private hasHeld(child: ChildProcessWithoutNullStreams): boolean {
    for (const owner of this.held.values()) if (owner === child) return true;
    return false;
  }

  private hasLiveRequests(child: ChildProcessWithoutNullStreams): boolean {
    for (const pending of this.pending.values()) if (pending.owner === child && !pending.timedOut) return true;
    return false;
  }

  private syncReference(child: ChildProcessWithoutNullStreams): void {
    if (this.hasHeld(child) || this.hasLiveRequests(child)) child.ref();
    else child.unref();
  }

  private boundReconciliation(pending: Pending): void {
    // Keep one bounded, ref'ed reconciliation window after a caller timeout.
    // A late acquire can then be released on this exact host instance. If no
    // reply arrives, EOF asks the host to run its own conservative cleanup.
    pending.owner.ref();
    pending.reconcileTimer = setTimeout(() => {
      pending.reconcileTimer = undefined;
      if (pending.owner === this.child && !this.hasHeld(pending.owner) && !this.hasLiveRequests(pending.owner)) {
        try { pending.owner.stdin.end(); } catch { /* leave durable lease unresolved */ }
      }
      this.syncReference(pending.owner);
    }, 5_000);
  }

  private reconcileLateReply(pending: Pending, reply: HostReply): void {
    if (pending.operation !== 'acquire' || reply.status !== 'acquired' || !reply.hostPid || !reply.hostBirthId || !pending.statePath || !pending.identity) return;
    const expected = { pid: reply.hostPid, birthId: reply.hostBirthId };
    void this.request('release', pending.name, pending.token, 5_000, pending.statePath, pending.identity,
      undefined, pending.indexPath, expected).then((released) => {
      if (released.status === 'released') this.held.delete(`${pending.name}\0${pending.token}`);
      this.syncReference(pending.owner);
      this.scheduleIdleClose(pending.owner);
    }, () => { this.syncReference(pending.owner); });
  }

  public async request(
  operation: 'ping' | 'acquire' | 'reserve' | 'register' | 'finish' | 'stop' | 'release', name = '', token = '', timeoutMs = 5_000,
    statePath?: string, identity?: Record<string, unknown>, launcher?: Record<string, unknown>, indexPath?: string,
    expectedHost?: ExpectedHost,
  ): Promise<HostReply> {
    const child = await this.startForRequest(expectedHost);
    child.ref();
    return new Promise((resolveReply, reject) => {
      const id = ++this.sequence;
      const timer = setTimeout(() => {
        const pending = this.pending.get(id);
        if (!pending || pending.callerSettled) return;
        pending.timedOut = true;
        pending.callerSettled = true;
        reject(new Error(`Native Windows merge host timed out during ${operation}; lease outcome remains unconfirmed.`));
        this.boundReconciliation(pending);
      }, timeoutMs);
      timer.unref?.();
      this.pending.set(id, Object.assign({ resolve: resolveReply, reject, timer, owner: child, statePath, identity, indexPath, callerSettled: false }, { operation, name, token }));
      const onWrite = (error?: Error | null) => {
        if (!error) return;
        const pending = this.pending.get(id);
        if (!pending || pending.callerSettled) return;
        pending.timedOut = true;
        pending.callerSettled = true;
        clearTimeout(timer);
        reject(new Error(`Native Windows merge host write failed during ${operation}; lease outcome remains unconfirmed: ${error.message}`));
        this.boundReconciliation(pending);
      };
      try { child.stdin.write(`${JSON.stringify({ id, operation, name, token, statePath, identity, launcher, indexPath })}\n`, onWrite); }
      catch (error) { onWrite(error as Error); }
    });
  }
}

const host = new WindowsMergeHost();

export function requestWindowsMergeHost(
  operation: 'ping' | 'acquire' | 'reserve' | 'register' | 'finish' | 'stop' | 'release',
  name?: string,
  token?: string,
  timeoutMs?: number,
  statePath?: string,
  identity?: Record<string, unknown>,
  launcher?: Record<string, unknown>,
  indexPath?: string,
  expectedHost?: ExpectedHost,
): Promise<HostReply> {
  return host.request(operation, name, token, timeoutMs, statePath, identity, launcher, indexPath, expectedHost);
}

export function windowsMergeHostStartupCount(): number {
  return host.startupCount;
}

/** Wait until this process observes exit of the exact acquired host instance. */
export function waitForWindowsMergeHostExit(pid: number, birthId: string, timeoutMs = 5_000): Promise<void> {
  return host.waitForExit({ pid, birthId }, timeoutMs);
}
