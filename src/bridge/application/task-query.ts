import * as path from 'path';
import type { TaskStore } from '../task-store';
import { DelegationRound, DelegationThread } from '../types';
import { buildFinalSummary, isTerminalThreadStatus } from '../task-summary';
import { aggregateThreadTokenUsage } from '../token-usage-collector';
import { DEFAULT_RAW_LOG_BYTES, MAX_RAW_LOG_BYTES, bridgeHomeDir, findExistingExecutionLog, findExistingOutputArchive, taskArtifactBase, readRecentTaskLogs, readTextFilePaged, taskReviewerLogDir, taskWorkerLogDir, resolveExistingArtifactPath, roundOutputArchivePath, roundExecutionLogPath } from '../round-log';

const DETAIL_HISTORY_OUTPUT_MAX_CHARS = 4_000;

/** Read-only task queries. Protocol formatting and polling belong to adapters. */
export class TaskQueryService {
  constructor(private readonly taskStore: TaskStore) {}

  public getTask(threadId: string) { return this.taskStore.getTask(threadId); }
  /** Re-read the durable row for host reconciliation. Missing or unreadable
   * rows must be treated as unknown, never as permission to recreate a task. */
  public getFreshTask(threadId: string) { return this.taskStore.reloadTask(threadId); }
  public listTasks(limit = 20, statusFilter?: string, workspaceId?: string) {
    return this.taskStore.listTasks(limit, statusFilter, workspaceId);
  }
  public onChanged(listener: (tasks: DelegationThread[], changedIds?: string[]) => void): () => void {
    this.taskStore.on('changed', listener);
    return () => { this.taskStore.off('changed', listener); };
  }
  public tokenUsage(thread: DelegationThread) { return aggregateThreadTokenUsage(thread.rounds || []); }
  public recentLogs(threadId: string, maxLines?: number) { return readRecentTaskLogs(this.taskStore, threadId, maxLines); }
  public summary(thread: DelegationThread) {
    return isTerminalThreadStatus(thread.status)
      ? thread.finalSummary || (thread.archivedAt ? undefined : buildFinalSummary(thread))
      : undefined;
  }
  public rounds(thread: DelegationThread, includeRawLogs = false) {
    const rounds = thread.rounds || [];
    return includeRawLogs ? rounds : rounds.map((round, index) => this.projectRound(thread.threadId, round, index === rounds.length - 1));
  }
  /** Resolve the editor's round artifact in the same order as the detail panel. */
  public resolveRoundRawLogPath(threadId: string, roundNumber: number): string | undefined {
    const task = this.getTask(threadId);
    const round = task?.rounds?.find((entry) => entry.round === roundNumber);
    const root = this.storeRoot();
    const artifactDir = task?.artifactDir;
    return resolveExistingArtifactPath([
      round?.rawOutputFilePath,
      roundOutputArchivePath(threadId, roundNumber, root, artifactDir),
      roundExecutionLogPath(threadId, roundNumber, root, artifactDir),
      ...(!artifactDir && root !== bridgeHomeDir()
        ? [roundOutputArchivePath(threadId, roundNumber), roundExecutionLogPath(threadId, roundNumber)]
        : []),
    ]);
  }

  /** Directory holding the mirrored ledger; archives/logs live beside it. */
  private storeRoot(): string {
    try {
      return path.dirname(this.taskStore.getStoragePath());
    } catch {
      return '';
    }
  }

  private resolveRoundOutputArchive(threadId: string, round: number): string | undefined {
    const artifactDir = this.taskStore.getTask(threadId)?.artifactDir;
    const root = bridgeHomeDir(this.storeRoot());
    return findExistingOutputArchive(threadId, round, { root, artifactDir }) ??
      (!artifactDir && root !== bridgeHomeDir() ? findExistingOutputArchive(threadId, round) : undefined);
  }

  public resolveRoundExecutionLog(threadId: string, round: number): string | undefined {
    const artifactDir = this.taskStore.getTask(threadId)?.artifactDir;
    const root = bridgeHomeDir(this.storeRoot());
    return findExistingExecutionLog(threadId, round, { root, artifactDir }) ??
      (!artifactDir && root !== bridgeHomeDir() ? findExistingExecutionLog(threadId, round) : undefined);
  }

  /**
   * Bounded view of one round for `get_thread_details`.
   *
   * The latest round is returned verbatim (it is the reviewer's evidence).
   * An older round that was already condensed is returned as its card, and an
   * older round that predates compaction is excerpted with pointers instead of
   * shipping its whole body.
   */
  public projectRound(threadId: string, round: DelegationRound, isLatest: boolean) {
    if (isLatest || round.isCompacted) return round;
    const output = round.output || '';
    if (output.length <= DETAIL_HISTORY_OUTPUT_MAX_CHARS) return round;

    const archive = round.rawOutputFilePath || this.resolveRoundOutputArchive(threadId, round.round);
    const executionLog = this.resolveRoundExecutionLog(threadId, round.round);
    return {
      ...round,
      output: `${output.slice(0, DETAIL_HISTORY_OUTPUT_MAX_CHARS)}\n\n…（历史轮次已截断 ${
        output.length - DETAIL_HISTORY_OUTPUT_MAX_CHARS
      } 字符；用 get_round_raw_log 读取全文）`,
      outputTruncated: true,
      fullOutputChars: output.length,
      rawOutputPath: archive,
      executionLogPath: executionLog,
      recallHint: `get_round_raw_log(threadId="${threadId}", round=${round.round})`,
    };
  }

  /**
   * Verbatim read of one round, always bounded by `maxBytes`.
   *
   * `source: "output"` is the archived agent answer; `source: "execution"` is
   * the raw stdio log. Neither is ever dumped unbounded into a caller's context.
   */
  public readRoundRawLog(threadId: string, roundNumber: number, args: any) {
    const task = this.taskStore.getTask(threadId);
    if (!task) throw new Error(`Thread not found: ${threadId}`);
    const round = (task.rounds || []).find((entry) => entry.round === roundNumber);
    if (!round) {
      throw new Error(
        `Round ${roundNumber} not found on ${threadId}. ` +
          `Available rounds: ${(task.rounds || []).map((entry) => entry.round).join(', ') || 'none'}.`,
      );
    }

    const source = args?.source === 'execution' ? 'execution' : args?.source === 'native_compaction' ? 'native_compaction' : 'output';
    const maxBytes = Math.min(
      Math.max(1, Number(args?.maxBytes) || DEFAULT_RAW_LOG_BYTES),
      MAX_RAW_LOG_BYTES,
    );
    const offsetBytes = Math.max(0, Number(args?.offsetBytes) || 0);

    if (source === 'native_compaction') {
      const operation = round.nativeSessionCompactions?.find((entry) => entry.id === args?.operationId);
      if (!operation) throw new Error(`Native compaction operation not found on round ${roundNumber}.`);
      const root = path.dirname(this.taskStore.getStoragePath());
      const dir = taskArtifactBase(threadId, root, task.artifactDir);
      const allowedDir = operation.role === 'reviewer' ? taskReviewerLogDir(dir) : taskWorkerLogDir(dir);
      const file = path.resolve(operation.logPath);
      if (path.dirname(file) !== path.resolve(allowedDir)) throw new Error('Native compaction log path is outside its agent log directory.');
      const page = readTextFilePaged(file, { offsetBytes, maxBytes });
      return { threadId, round: roundNumber, operationId: operation.id, source, available: true,
        unit: 'bytes', ...page, returnedBytes: Buffer.byteLength(page.content, 'utf8'),
        hint: page.truncated ? `Paged: continue with offsetBytes=${page.nextOffset}.` : 'End of file.' };
    }

    if (source === 'execution') {
      const logPath = this.resolveRoundExecutionLog(threadId, roundNumber);
      if (!logPath) {
        return {
          threadId,
          round: roundNumber,
          source,
          available: false,
          reason: 'no_execution_log',
          hint:
            'No stdio log exists for this round (it may predate per-round logging). ' +
            'Try source:"output" for the archived agent answer.',
        };
      }
      const page = readTextFilePaged(logPath, { offsetBytes, maxBytes });
      return {
        threadId,
        round: roundNumber,
        source,
        available: true,
        unit: 'bytes',
        ...page,
        returnedBytes: Buffer.byteLength(page.content, 'utf8'),
        isCompacted: round.isCompacted === true,
        hint:
          page.truncated
            ? `Paged: continue with offsetBytes=${page.nextOffset}.`
            : 'End of file.',
      };
    }

    const archivePath =
      round.rawOutputFilePath || this.resolveRoundOutputArchive(threadId, roundNumber);
    if (archivePath) {
      const page = readTextFilePaged(archivePath, { offsetBytes, maxBytes });
      return {
        threadId,
        round: roundNumber,
        source,
        available: true,
        unit: 'bytes',
        ...page,
        returnedBytes: Buffer.byteLength(page.content, 'utf8'),
        isCompacted: round.isCompacted === true,
        hint: page.truncated ? `Paged: continue with offsetBytes=${page.nextOffset}.` : 'End of file.',
      };
    }

    // Not archived yet: serve the ledger copy, but keep the same hard bound.
    const text = round.output || '';
    const start = Math.min(offsetBytes, text.length);
    const content = text.slice(start, start + maxBytes);
    const nextOffset = start + content.length;
    return {
      threadId,
      round: roundNumber,
      source,
      available: true,
      unit: 'characters',
      path: undefined,
      content,
      startOffset: start,
      nextOffset,
      totalBytes: Buffer.byteLength(text, 'utf8'),
      totalChars: text.length,
      returnedBytes: Buffer.byteLength(content, 'utf8'),
      truncated: nextOffset < text.length,
      isCompacted: round.isCompacted === true,
      hint:
        'This round is not archived yet; serving the ledger copy. ' +
        (nextOffset < text.length ? `Continue with offsetBytes=${nextOffset}.` : 'End of output.'),
    };
  }

}
