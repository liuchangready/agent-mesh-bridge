import * as fs from 'fs';
import * as path from 'path';
import { resolveNodeCommand } from './deepseek-harness';

/** Where a repository declares its own combined-validation commands. */
export const VALIDATION_MANIFEST = path.join('.agent-mesh-bridge', 'validate.json');

const VALIDATION_STEP_TIMEOUT_MS = 20 * 60 * 1000;
const PACKAGE_TEST_TIMEOUT_MS = 60 * 60 * 1000;

export interface ValidationStep {
  command: string;
  args: string[];
  label: string;
  needsShell: boolean;
  timeoutMs: number;
}

export type ValidationStrategy =
  | { ok: true; kind: 'package-scripts'; steps: ValidationStep[] }
  | { ok: true; kind: 'manifest'; steps: ValidationStep[] }
  | { ok: false; error: string };

/**
 * Resolve how to validate a merged tree.
 *
 * `package.json` scripts stay the primary contract because every Node project in
 * this mesh already carries them. A repository without one (Unity, Gradle, MSBuild)
 * declares its own commands in `.agent-mesh-bridge/validate.json` so the merge gate
 * stops refusing the whole project: refusing an approved Unity task forever is a
 * bridge capability gap, not a code defect. Everything else stays a hard refusal —
 * a missing strategy must never be read as "validation passed".
 */
export function readValidationStrategy(cwd: string): ValidationStrategy {
  const manifestPath = path.join(cwd, VALIDATION_MANIFEST);
  let pkg: any;
  try { pkg = JSON.parse(fs.readFileSync(path.join(cwd, 'package.json'), 'utf8')); }
  catch { pkg = undefined; }
  if (pkg) {
    const scripts = pkg.scripts || {};
    if (!scripts.compile || !scripts.test) {
      return { ok: false, error: 'Validation strategy must provide both package scripts "compile" and "test".' };
    }
    const steps: ValidationStep[] = [
      { command: scripts.compile, args: [], label: 'npm run compile', needsShell: true, timeoutMs: VALIDATION_STEP_TIMEOUT_MS },
      { command: scripts.test, args: [], label: 'npm test', needsShell: true, timeoutMs: PACKAGE_TEST_TIMEOUT_MS },
    ];
    return { ok: true, kind: 'package-scripts', steps };
  }
  if (!fs.existsSync(manifestPath)) {
    return {
      ok: false,
      error:
        'No supported validation strategy: package.json is missing or invalid and ' +
        `${VALIDATION_MANIFEST.split(path.sep).join('/')} was not found.`,
    };
  }
  let raw: any;
  try { raw = JSON.parse(fs.readFileSync(manifestPath, 'utf8')); }
  catch (error: any) {
    return { ok: false, error: `Validation manifest ${VALIDATION_MANIFEST} is not valid JSON: ${error?.message || error}` };
  }
  const declared = Array.isArray(raw?.commands) ? raw.commands : undefined;
  if (!declared || declared.length === 0) {
    return { ok: false, error: `Validation manifest ${VALIDATION_MANIFEST} must declare a non-empty "commands" array.` };
  }
  const steps: ValidationStep[] = [];
  for (const [index, entry] of declared.entries()) {
    if (typeof entry === 'string' && entry.trim()) {
      steps.push({ command: entry.trim(), args: [], label: `command ${index + 1}`, needsShell: true, timeoutMs: VALIDATION_STEP_TIMEOUT_MS });
      continue;
    }
    if (!entry || typeof entry !== 'object' || typeof entry.command !== 'string' || !entry.command.trim()) {
      return { ok: false, error: `Validation manifest ${VALIDATION_MANIFEST} command ${index + 1} needs a non-empty "command".` };
    }
    const args = Array.isArray(entry.args) ? entry.args.map((value: unknown) => String(value)) : [];
    const label = typeof entry.label === 'string' && entry.label.trim() ? entry.label.trim() : `command ${index + 1}`;
    steps.push({ command: entry.command.trim(), args, label, needsShell: entry.shell === true, timeoutMs: VALIDATION_STEP_TIMEOUT_MS });
  }
  return { ok: true, kind: 'manifest', steps };
}

/**
 * Directories that must be visible when a validation step shells out to Node.
 *
 * An extension host or MCP server can be launched from an environment that has
 * no `node` on PATH (a desktop app shipping its own runtime, a service manager,
 * a shortcut with a trimmed environment). The validation child inherits that
 * PATH, so `tsc` and `node --test` shims resolve `node` from the shell and fail
 * with "'node' is not recognized" even though dependencies are installed.
 *
 * Resolving the executable here and exposing its directory keeps the merge gate
 * independent of the environment the bridge process happened to inherit.
 */
export function validationNodeDirs(): string[] {
  const dirs: string[] = [];
  const resolved = resolveNodeCommand();
  if (resolved && (resolved.includes('/') || resolved.includes('\\'))) {
    dirs.push(path.dirname(resolved));
  }
  return dirs;
}

