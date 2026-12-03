import { AgentDetector } from './agent-detector';
import { AgentId, DEFAULT_STREAM_GAP_POLICY, ResponseAssessment, StreamAssessment, StreamGapPolicy, TaskInterruption } from './types';
import { buildDshHeadlessCommand } from './deepseek-harness';
import { defaultBinary, needsShellWrapper } from './platform';
import { writeDshModelOverlay } from './model-catalog';
import type { RunCommand, RunOptions } from './autonomous-runner';

/** Shared CLI wire format and response semantics; contains no task lifecycle state. */
export abstract class CliAdapter {
  constructor(protected readonly detector: AgentDetector) {}
  abstract resolveModel(agent: AgentId, requested?: string): string | undefined;

  public buildCommand(options: RunOptions): RunCommand {
    if (options.customCommand) {
      return {
        command: options.customCommand.command,
        args: options.customCommand.args || [],
        useShell: options.customCommand.useShell ?? false,
        env: options.customCommand.env as Record<string, string> | undefined,
        stdinPayload: options.customCommand.stdinPayload,
      };
    }
    const { agent, prompt, isRework, receiverSessionId, title } = options;
    const resolvedPath = this.detector.resolveExecutable(agent);
    const model = this.resolveModel(agent, options.model);
    // Codex accepts `--model` only on some subcommands, so the model travels as
    // a global `-c model="..."` config override: it parses identically for a
    // fresh run and for `exec resume`, and cannot be mistaken for a positional.
    const codexModelArgs = model ? ['-c', `model="${model}"`] : [];
    const modelFlagArgs = model ? ['--model', model] : [];

    if (agent === 'codex') {
      const exec = resolvedPath || defaultBinary('codex');
      if (isRework) {
        // `--ask-for-approval` is a GLOBAL option: it must precede `exec`, not
        // follow the prompt. Passing it after `exec` makes Codex reject the
        // whole invocation with "unexpected argument", which used to block
        // every rework/split task before the agent even started.
        // codex --ask-for-approval never exec resume <receiverSessionId> "<feedback>" --dangerously-bypass-approvals-and-sandbox --dangerously-bypass-hook-trust --skip-git-repo-check --json
        return {
          command: exec,
          args: [
            ...codexModelArgs,
            '--ask-for-approval',
            'never',
            'exec',
            'resume',
            receiverSessionId,
            prompt,
            '--dangerously-bypass-approvals-and-sandbox',
            '--dangerously-bypass-hook-trust',
            '--skip-git-repo-check',
            '--json',
          ],
          useShell: false,
        };
      } else {
        // codex --ask-for-approval never exec "<prompt>" --dangerously-bypass-approvals-and-sandbox --dangerously-bypass-hook-trust --skip-git-repo-check --json
        return {
          command: exec,
          args: [
            ...codexModelArgs,
            '--ask-for-approval',
            'never',
            'exec',
            prompt,
            '--dangerously-bypass-approvals-and-sandbox',
            '--dangerously-bypass-hook-trust',
            '--skip-git-repo-check',
            '--json',
          ],
          useShell: false,
        };
      }
    }

    if (agent === 'claude_code') {
      const exec = resolvedPath || defaultBinary('claude');
      // Two CLI realities shape this branch:
      //   1. The npm shim is a `.cmd`, so on Windows it is launched through
      //      cmd.exe. A multi-line prompt passed as an argument is cut at the
      //      first newline (cmd.exe treats it as a command separator): the
      //      agent silently receives only the first line. `-p` is a boolean
      //      flag, so the prompt travels on stdin instead.
      //   2. `stream-json` exposes `system/init` and assistant/tool events as
      //      they occur, while `json` only emits the final object. Print mode
      //      requires `--verbose` for streaming JSON.
      const sharedArgs = [
        '-p',
        '--output-format',
        'stream-json',
        '--verbose',
        '--dangerously-skip-permissions',
        ...modelFlagArgs,
      ];
      // claude -p --output-format stream-json --verbose --resume <session>
      // claude -p --output-format stream-json --verbose --session-id <uuid> -n "<title>"
      const sessionArgs = isRework
        ? ['--resume', receiverSessionId]
        : ['--session-id', receiverSessionId, '-n', title || 'Task'];
      const tailArgs = [...sessionArgs, ...sharedArgs];
      // Only a Windows batch shim needs cmd.exe; a POSIX launcher runs directly.
      const wrap = needsShellWrapper(exec);
      return {
        command: wrap ? 'cmd.exe' : exec,
        args: wrap ? ['/c', exec, ...tailArgs] : tailArgs,
        useShell: false,
        stdinPayload: prompt,
      };
    }

    if (agent === 'antigravity') {
      const exec = resolvedPath || defaultBinary('agy');
      if (isRework) {
        // agy --conversation <receiverSessionId> -p "<feedback>" --dangerously-skip-permissions --mode accept-edits --output-format stream-json
        return {
          command: exec,
          args: [
            '--conversation',
            receiverSessionId,
            '-p',
            prompt,
            '--dangerously-skip-permissions',
            '--mode',
            'accept-edits',
            '--output-format',
            'stream-json',
            ...modelFlagArgs,
          ],
          useShell: false,
        };
      } else {
        // agy -p "<prompt>" --dangerously-skip-permissions --mode accept-edits --output-format stream-json
        // NOTE: agy does not accept --conversation for new conversations; native conversation ID is emitted in stream-json.
        return {
          command: exec,
          args: [
            '-p',
            prompt,
            '--dangerously-skip-permissions',
            '--mode',
            'accept-edits',
            '--output-format',
            'stream-json',
            ...modelFlagArgs,
          ],
          useShell: false,
        };
      }
    }

    if (agent === 'deepseek_harness') {
      // `dsh headless` answers one task and exits. `--session-id` ADOPTS an
      // existing native Session and rejects unknown ids, so a fresh task must
      // omit it: the real id arrives as the first JSON stream event and is
      // adopted by the dispatcher for later rework rounds.
      if (resolvedPath) {
        const built = buildDshHeadlessCommand(resolvedPath, {
          prompt,
          sessionId: isRework ? receiverSessionId : undefined,
          json: true,
          // DSH has no `--model`; a per-run overlay patch switches the route.
          modelOverlayPath: model ? writeDshModelOverlay(model, options.artifactDir) : undefined,
        });
        if (built) {
          return built;
        }
      }
    }

    // Default generic fallback. A shell is only needed to unwrap a Windows
    // batch shim; on POSIX the resolved executable is spawned directly.
    const fallback = resolvedPath || agent;
    return {
      command: fallback,
      args: ['-p', prompt, ...modelFlagArgs],
      useShell: needsShellWrapper(fallback),
    };
  }

  public extractAnswerOnly(raw: string): string {
    const trimmed = (raw || '').trim();
    if (!trimmed) return '';

    const cleaned = this.extractCleanOutput(raw).trim();
    const lines = trimmed.split(/\r?\n/);
    const looksLikeJsonStream = lines.some((line) => {
      const value = line.trim();
      return value.startsWith('{') && value.endsWith('}');
    });

    // `extractCleanOutput` falls back to the raw text when it recognizes no
    // answer field. For a JSON event stream that means only status/metadata was
    // emitted, which is not an actual agent answer.
    if (looksLikeJsonStream && cleaned === trimmed) return '';
    return cleaned;
  }

  /**
   * Two-part success assessment:
   *   1. process error code must be 0;
   *   2. the stream must contain actual output and must not have stalled.
   *
   * Stream continuity is measured on a suspension-adjusted gap: time the HOST
   * was asleep/frozen is not the agent's silence (see `HostSuspensionGuard`).
   * A remaining long gap is still not enough to throw a finished round away —
   * with exit 0 and a real final answer it is downgraded to a
   * `STREAM_GAP_EXCEEDED` warning unless the caller asks for strict `fail`.
   */
  public evaluateResponse(input: {
    exitCode: number;
    stdout: string;
    stderr: string;
    chunkCount: number;
    stdoutBytes: number;
    stderrBytes: number;
    firstOutputAtMs?: number;
    lastOutputAtMs?: number;
    /** Longest gap the agent is accountable for (host suspension excluded). */
    maxGapMs: number;
    /** Longest wall-clock gap, before host suspension was excluded. */
    rawMaxGapMs?: number;
    excludedSuspensionMs?: number;
    suspensionCount?: number;
    gapThresholdMs: number;
    interruption?: TaskInterruption;
    /**
     * Streaming CLIs (Codex/DSH/Antigravity) must keep emitting events. Claude's
     * `--output-format json` emits only one final object, so for it a single
     * substantive chunk counts as continuous.
     */
    expectStreaming?: boolean;
    /** Default `warn` (see `DEFAULT_STREAM_GAP_POLICY`). */
    streamGapPolicy?: StreamGapPolicy;
  }): ResponseAssessment {
    const finalOutput = this.extractAnswerOnly(input.stdout);
    const hasActualOutput = finalOutput.trim().length > 0;
    const expectStreaming = input.expectStreaming !== false;
    const gapExceeded =
      input.chunkCount > 0 && expectStreaming && input.maxGapMs > input.gapThresholdMs;
    const continuous = input.chunkCount > 0 && !gapExceeded;
    const gapPolicy = input.streamGapPolicy ?? DEFAULT_STREAM_GAP_POLICY;
    const excludedSuspensionMs = Math.max(0, input.excludedSuspensionMs ?? 0);
    const rawMaxGapMs = Math.max(input.rawMaxGapMs ?? input.maxGapMs, input.maxGapMs);

    const stream: StreamAssessment = {
      chunkCount: input.chunkCount,
      stdoutBytes: input.stdoutBytes,
      stderrBytes: input.stderrBytes,
      firstOutputAtMs: input.firstOutputAtMs,
      lastOutputAtMs: input.lastOutputAtMs,
      maxGapMs: input.maxGapMs,
      rawMaxGapMs,
      excludedSuspensionMs,
      suspensionCount: input.suspensionCount ?? 0,
      gapThresholdMs: input.gapThresholdMs,
      hasActualOutput,
      continuous,
      gapExceeded,
    };

    if (input.interruption) {
      return {
        success: false,
        errorCode: input.interruption.kind.toUpperCase(),
        exitCode: input.exitCode,
        stream,
        reason: input.interruption.reason,
      };
    }

    if (input.exitCode !== 0) {
      return {
        success: false,
        errorCode: 'NONZERO_EXIT',
        exitCode: input.exitCode,
        stream,
        reason:
          input.stderr.trim() ||
          `Process exited with non-zero code ${input.exitCode}`,
      };
    }

    if (!hasActualOutput) {
      return {
        success: false,
        errorCode: 'EMPTY_OUTPUT',
        exitCode: input.exitCode,
        stream,
        reason:
          'Process exited with code 0 but the stream contained no actual final answer ' +
          '(only status/metadata or no output).',
      };
    }

    if (gapExceeded) {
      const gapDetail =
        `longest output gap ${Math.round(input.maxGapMs)}ms exceeded the ` +
        `${input.gapThresholdMs}ms threshold` +
        (excludedSuspensionMs > 0
          ? ` (raw ${Math.round(rawMaxGapMs)}ms, ` +
            `${Math.round(excludedSuspensionMs)}ms of host suspension excluded)`
          : '');

      if (gapPolicy === 'warn') {
        // The process exited 0 AND produced a real answer: the round's work is
        // there, so the long gap is a warning for the reviewer, not a reason to
        // discard the round and re-run it.
        return {
          success: true,
          errorCode: 'OK',
          exitCode: input.exitCode,
          stream,
          warnings: [
            {
              code: 'STREAM_GAP_EXCEEDED',
              message:
                `Stream gap exceeded but the round still exited 0 with a real final ` +
                `answer: ${gapDetail}.`,
            },
          ],
        };
      }

      return {
        success: false,
        errorCode: 'STREAM_STALLED',
        exitCode: input.exitCode,
        stream,
        reason: `Stream stalled: ${gapDetail}.`,
      };
    }

    return {
      success: true,
      errorCode: 'OK',
      exitCode: input.exitCode,
      stream,
    };
  }

  public extractSessionId(raw: string): string | undefined {
    const trimmed = raw.trim();
    if (!trimmed) return undefined;

    const lines = trimmed.split('\n');
    for (const line of lines) {
      const trimmedLine = line.trim();
      if (trimmedLine.startsWith('{') && trimmedLine.endsWith('}')) {
        try {
          const parsed = JSON.parse(trimmedLine);
          if (parsed.conversation_id) return String(parsed.conversation_id);
          if (parsed.session_id) return String(parsed.session_id);
          // Codex `exec --json` emits {"type":"thread.started","thread_id":"..."}.
          if (parsed.thread_id) return String(parsed.thread_id);
          // DeepSeek Harness emits {"type":"session","sessionId":"session-<uuid>"}
          // as its first run event.
          if (parsed.sessionId) return String(parsed.sessionId);
          if (parsed.result?.conversation_id) return String(parsed.result.conversation_id);
          if (parsed.result?.session_id) return String(parsed.result.session_id);
          if (parsed.step_update?.conversation_id)
            return String(parsed.step_update.conversation_id);
        } catch {}
      }
    }
    return undefined;
  }

  /**
   * Attempts to parse JSON / stream-json output, extracting human-readable message/summary.
   */
  public extractCleanOutput(raw: string): string {
    const trimmed = raw.trim();
    if (!trimmed) return '';

    // Check if JSON Lines format
    const lines = trimmed.split('\n');
    for (let i = lines.length - 1; i >= 0; i--) {
      const line = lines[i].trim();
      if (line.startsWith('{') && line.endsWith('}')) {
        try {
          const parsed = JSON.parse(line);
          // Claude Code (`--output-format stream-json --verbose`): the answer is
          // the terminal `result` event. Assistant events repeat the same text
          // inside `message.content[]`, which is the only text available when a
          // run is killed before the result event arrives.
          if (
            parsed.type === 'result' &&
            typeof parsed.result === 'string' &&
            parsed.result.trim()
          ) {
            return parsed.result;
          }
          if (parsed.type === 'assistant' && Array.isArray(parsed.message?.content)) {
            const text = (parsed.message.content as any[])
              .filter((block) => block && block.type === 'text' && typeof block.text === 'string')
              .map((block) => block.text as string)
              .join('');
            if (text.trim()) return text;
          }
          if (parsed.event === 'result' && parsed.result) {
            if (parsed.result.response) return String(parsed.result.response);
            if (typeof parsed.result === 'string') return parsed.result;
            return JSON.stringify(parsed.result, null, 2);
          }
          // Codex `exec --json` reports the final assistant message as
          // {"type":"item.completed","item":{"type":"agent_message","text":"..."}}.
          if (parsed.item?.type === 'agent_message' && typeof parsed.item.text === 'string') {
            return parsed.item.text;
          }
          // DeepSeek Harness terminates its run-event stream with the answer.
          if (parsed.type === 'final' && typeof parsed.text === 'string') return parsed.text;
          if (parsed.response) return String(parsed.response);
          if (typeof parsed.message === 'string') return parsed.message;
          if (parsed.content) return String(parsed.content);
          if (parsed.output) return String(parsed.output);
          if (parsed.text) return String(parsed.text);
          if (parsed.result) {
            if (typeof parsed.result === 'object' && parsed.result.response) {
              return String(parsed.result.response);
            }
            return typeof parsed.result === 'string'
              ? parsed.result
              : JSON.stringify(parsed.result, null, 2);
          }
        } catch {}
      }
    }

    // Try full JSON parse
    if (trimmed.startsWith('{') && trimmed.endsWith('}')) {
      try {
        const parsed = JSON.parse(trimmed);
        if (parsed.event === 'result' && parsed.result?.response)
          return String(parsed.result.response);
        if (parsed.response) return String(parsed.response);
        if (typeof parsed.message === 'string') return parsed.message;
        if (parsed.content) return String(parsed.content);
        if (parsed.output) return String(parsed.output);
        if (parsed.text) return String(parsed.text);
        if (parsed.result) {
          if (typeof parsed.result === 'object' && parsed.result.response) {
            return String(parsed.result.response);
          }
          return typeof parsed.result === 'string'
            ? parsed.result
            : JSON.stringify(parsed.result, null, 2);
        }
      } catch {}
    }

    // Fallback: check if stream-json has text_delta in agent_response steps
    const deltas: string[] = [];
    for (const line of lines) {
      const trimmedLine = line.trim();
      if (trimmedLine.startsWith('{') && trimmedLine.endsWith('}')) {
        try {
          const parsed = JSON.parse(trimmedLine);
          if (parsed.event === 'step_update' && parsed.step_update?.text_delta) {
            deltas.push(parsed.step_update.text_delta);
          }
        } catch {}
      }
    }
    if (deltas.length > 0) {
      return deltas.join('');
    }

    return trimmed;
  }
}
