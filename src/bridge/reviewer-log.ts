/**
 * Store reviewer bootstrap and round output in the task's reviewer_log
 * directory. Repeated wakes append to the same bounded round log.
 */

import * as fs from 'fs';
import * as path from 'path';
import {
  PagedText,
  formatBytes,
  taskArtifactBase,
  readTextFilePaged,
  resolveExistingArtifactPath,
  safeThreadIdPart,
  taskReviewerLogDir,
} from './round-log';

/** Suffix that distinguishes a reviewer log from the receiver's round log. */
export const REVIEWER_LOG_SUFFIX = '.reviewer.log';

/**
 * Hard cap for one round's reviewer log. Reviewers can print megabytes of test
 * output; the panel only renders a tail and the full file is for `grep`, so 4 MB
 * keeps a whole round answerable without unbounded growth.
 */
export const REVIEWER_LOG_MAX_BYTES = 4 * 1024 * 1024;

/** Bytes the detail panel renders inline (the full file stays on disk). */
export const REVIEWER_LOG_TAIL_BYTES = 8 * 1024;

export function reviewerLogPath(
  threadId: string,
  round: number,
  root?: string,
  artifactDir?: string,
): string {
  const safeRound = Number.isFinite(round) ? Math.max(1, Math.floor(round)) : 1;
  const dir = taskReviewerLogDir(taskArtifactBase(threadId, root, artifactDir));
  return path.join(
    dir,
    `${safeThreadIdPart(threadId)}_round_${safeRound}${REVIEWER_LOG_SUFFIX}`,
  );
}

export function reviewerBootstrapLogPath(
  threadId: string,
  root?: string,
  artifactDir?: string,
): string {
  const dir = taskReviewerLogDir(taskArtifactBase(threadId, root, artifactDir));
  return path.join(
    dir,
    `${safeThreadIdPart(threadId)}_bootstrap.log`,
  );
}

export function findExistingReviewerLog(
  threadId: string, round: number,
  options: { root?: string; artifactDir?: string } = {},
): string | undefined {
  return resolveExistingArtifactPath([reviewerLogPath(threadId, round, options.root, options.artifactDir)]);
}

export interface ReviewerLogStat {
  path: string;
  exists: boolean;
  sizeBytes: number;
  mtimeMs: number;
}

export function statReviewerLog(
  threadId: string,
  round: number,
  root?: string,
  artifactDir?: string,
): ReviewerLogStat {
  const file = reviewerLogPath(threadId, round, root, artifactDir);
  try {
    const stat = fs.statSync(file, { throwIfNoEntry: false });
    if (stat?.isFile()) return { path: file, exists: true, sizeBytes: stat.size, mtimeMs: stat.mtimeMs };
  } catch {}
  return { path: file, exists: false, sizeBytes: 0, mtimeMs: 0 };
}

/**
 * Rounds of one thread that actually have a reviewer log, newest first.
 *
 * Used to answer "which rounds can I inspect?" without guessing round numbers.
 */
export function listReviewerLogRounds(
  threadId: string,
  root?: string,
  artifactDir?: string,
): number[] {
  const dir = taskReviewerLogDir(taskArtifactBase(threadId, root, artifactDir));
  const prefix = `${safeThreadIdPart(threadId)}_round_`;
  const rounds = new Set<number>();

  try {
    for (const name of fs.readdirSync(dir)) {
      if (!name.startsWith(prefix) || !name.endsWith(REVIEWER_LOG_SUFFIX)) continue;
      const match = /_round_(\d+)\.reviewer\.log$/.exec(name);
      if (match) rounds.add(Number(match[1]));
    }
  } catch {}
  return Array.from(rounds).sort((a, b) => b - a);
}

/**
 * Locate the reviewer log the panel should show for a requested round.
 *
 * A stalled wake can carry an older round number than the ledger's current
 * round (the retry was planned before the next rework completed), so the live
 * reviewer may be writing `round_4.reviewer.log` while the task already shows
 * round 5. In that case, fall back to the newest reviewer log that actually
 * exists and tell the caller the output is from an earlier round instead of
 * pretending nothing was captured.
 */
export function resolveReviewerLogRound(
  threadId: string,
  requestedRound: number,
  root?: string,
  artifactDir?: string,
): { round: number; fallback: boolean } | undefined {
  if (statReviewerLog(threadId, requestedRound, root, artifactDir).exists) {
    return { round: requestedRound, fallback: false };
  }
  const latest = listReviewerLogRounds(threadId, root, artifactDir)[0];
  if (latest === undefined) return undefined;
  return { round: latest, fallback: latest !== requestedRound };
}

/**
 * Bounded tail of one round's reviewer log.
 *
 * Returns `undefined` when the reviewer never ran (or the file was removed), so
 * callers can tell "no reviewer output" from "empty reviewer output".
 */
export function readReviewerLogTail(
  threadId: string,
  round: number,
  options: { maxBytes?: number; root?: string; artifactDir?: string } = {},
): PagedText | undefined {
  const log = statReviewerLog(threadId, round, options.root, options.artifactDir);
  if (!log.exists) return undefined;
  const maxBytes = Math.max(1, options.maxBytes ?? REVIEWER_LOG_TAIL_BYTES);
  const startOffset = Math.max(0, log.sizeBytes - maxBytes);
  return readTextFilePaged(log.path, { offsetBytes: startOffset, maxBytes });
}

export interface ReviewerLogHeader {
  agent: string;
  sessionId?: string;
  kind?: 'review' | 'failure' | 'bootstrap';
  /** Extra one-line context (round type, model, prompt preview...). */
  note?: string;
}

/**
 * Append-only stream writer for one reviewer wake.
 *
 * Every method swallows its own errors: logging must never be the reason a
 * review fails to start. Once the byte cap is hit the file gets a single
 * truncation marker and further chunks are dropped.
 */
export class ReviewerLogWriter {
  public readonly path: string;
  private fd: number | undefined;
  private written = 0;
  private closed = false;
  private capped = false;
  private readonly maxBytes: number;

  constructor(
    threadId: string,
    round: number,
    header: ReviewerLogHeader,
    options: { root?: string; maxBytes?: number; artifactDir?: string } = {},
  ) {
    this.path = header.kind === 'bootstrap'
      ? reviewerBootstrapLogPath(threadId, options.root, options.artifactDir)
      : reviewerLogPath(threadId, round, options.root, options.artifactDir);
    this.maxBytes = Math.max(1024, options.maxBytes ?? REVIEWER_LOG_MAX_BYTES);
    try {
      fs.mkdirSync(path.dirname(this.path), { recursive: true });
      this.fd = fs.openSync(this.path, 'a');
      const meta = [
        `stream=reviewer`,
        `thread=${threadId}`,
        `round=${round}`,
        `agent=${header.agent}`,
        header.sessionId ? `session=${header.sessionId}` : '',
        header.kind ? `kind=${header.kind}` : '',
      ]
        .filter(Boolean)
        .join(' ');
      this.append(`\n--- [${new Date().toISOString()}] wake ${meta} ---\n`);
      if (header.note) {
        this.append(`note: ${header.note.replace(/[\r\n]+/g, ' ').slice(0, 300)}\n`);
      }
    } catch {
      this.fd = undefined;
    }
  }

  public get bytes(): number {
    return this.written;
  }

  public get available(): boolean {
    return this.fd !== undefined;
  }

  public write(chunk: string | Buffer): void {
    if (!chunk || this.closed) return;
    this.append(typeof chunk === 'string' ? chunk : chunk.toString('utf8'));
  }

  /** Record the process outcome verbatim so the panel shows how it ended. */
  public writeOutcome(outcome: { exitCode?: number; error?: string }): void {
    if (outcome.error) {
      this.append(`\n[spawn error] ${outcome.error}\n`);
      return;
    }
    this.append(`\n[exit] code=${outcome.exitCode ?? 'null'}\n`);
  }

  public close(): void {
    if (this.closed) return;
    this.closed = true;
    if (this.fd === undefined) return;
    try {
      fs.closeSync(this.fd);
    } catch {
      // Closing a log handle is best effort; the OS reclaims it either way.
    }
    this.fd = undefined;
  }

  private append(text: string): void {
    if (this.fd === undefined || this.capped) return;
    let payload = text;
    const remaining = this.maxBytes - this.written;
    if (Buffer.byteLength(payload, 'utf8') > remaining) {
      // Reserve room for the marker itself so the file never exceeds the cap.
      const marker = `\n[reviewer log truncated at ${formatBytes(this.maxBytes)}]\n`;
      const budget = Math.max(0, remaining - Buffer.byteLength(marker, 'utf8'));
      let head = payload.slice(0, budget);
      // Never cut in the middle of a multi-byte character.
      while (head.length > 0 && Buffer.byteLength(head, 'utf8') > budget) {
        head = head.slice(0, -1);
      }
      payload = head + marker;
      this.capped = true;
    }
    try {
      fs.writeSync(this.fd, payload);
      this.written += Buffer.byteLength(payload, 'utf8');
    } catch {
      this.capped = true;
    }
  }
}

export function createReviewerLogWriter(
  threadId: string,
  round: number,
  header: ReviewerLogHeader,
  options: { root?: string; maxBytes?: number; artifactDir?: string } = {},
): ReviewerLogWriter {
  return new ReviewerLogWriter(threadId, round, header, options);
}
