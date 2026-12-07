import * as fs from 'fs';
import * as path from 'path';
import { createHash } from 'crypto';
import { readMcpBuild } from '../standalone-mcp-status';
import { measurePmInstallation } from './pm-installation-digest';

export function measureCodexPmInstallation(candidate: {
  executable: string; node: string; metadata: string; bridgeRoot: string; codexConfig?: string; nativeRuntime?: string;
}): string {
  return measurePmInstallation({
    codex: candidate.executable, node: candidate.node, metadata: candidate.metadata,
    ...(candidate.codexConfig ? { config: candidate.codexConfig } : {}),
  }, { bridge: candidate.bridgeRoot, ...(candidate.nativeRuntime ? { nativeRuntime: candidate.nativeRuntime } : {}) });
}

interface CodexPmPaths {
  node: string;
  launcher: string;
  moduleGuard?: string;
  profile: string;
  scratch: string;
}

export function codexPmMcpConfig(paths: CodexPmPaths, planId: string) {
  return {
    command: paths.node,
    args: [...(paths.moduleGuard ? ['--require', paths.moduleGuard] : []), paths.launcher, '--plan-pm', planId],
    env: { HOME: paths.profile, USERPROFILE: paths.profile, TEMP: paths.scratch, TMP: paths.scratch },
  };
}

export function codexPmArgumentPrefix(paths: CodexPmPaths & { inlineConfig: boolean }, planId: string): string[] {
  const prefix = ['--ask-for-approval', 'never', '-c', 'sandbox_mode="read-only"', '--disable', 'hooks', '--disable', 'multi_agent'];
  if (paths.inlineConfig) {
    const mcp = codexPmMcpConfig(paths, planId);
    prefix.push('-c', 'windows.sandbox="unelevated"', '-c', 'cli_auth_credentials_store="file"',
      '-c', 'mcp_servers.mesh_plan.command=' + JSON.stringify(mcp.command),
      '-c', 'mcp_servers.mesh_plan.args=' + JSON.stringify(mcp.args),
      ...Object.entries(mcp.env).flatMap(([key, value]) => ['-c', 'mcp_servers.mesh_plan.env.' + key + '=' + JSON.stringify(value)]));
  }
  return [...prefix, 'exec'];
}

export function codexPmArgumentTail(inlineConfig: boolean): string[] {
  return [...(inlineConfig ? ['--ignore-user-config'] : []), '--skip-git-repo-check', '--json', '-'];
}

/** Read-only drift check for the WP17 disposable Windows candidate, not an admission decision. */
export function inspectCodexPmCandidate(root: string, planId: string): CodexPmPaths & { ready: false; blockers: string[]; executable: string; bridgeRoot: string; codexConfig?: string; metadata: string; codexHome: string; bridgeHome: string; cwd: string; inlineConfig: boolean; nativeRuntime?: string } {
  const base = fs.realpathSync(root);
  const inside = (relative: unknown, directory = base): string => {
    if (typeof relative !== 'string' || path.isAbsolute(relative)) throw new Error('Candidate path must be relative');
    const resolved = fs.realpathSync(path.join(directory, relative));
    const child = path.relative(directory, resolved);
    if (!child || child === '..' || child.startsWith('..' + path.sep) || path.isAbsolute(child)) throw new Error('Candidate path escapes its root');
    return resolved;
  };
  const readJson = (name: string): any => JSON.parse(fs.readFileSync(inside(name), 'utf8').replace(/^\uFEFF/, ''));
  const config = readJson('configuration.json');
  const inlineConfig = config.schema === 'mesh-plan-pm-local-candidate/v2';
  if ((!inlineConfig && config.schema !== 'mesh-plan-pm-local-candidate/v1') || config.agent !== 'codex' || config.planId !== planId ||
      !/^plan_\d{8}_\d{6}_[a-f0-9]{8}$/.test(planId) || config.policy?.sandbox !== 'read-only' ||
      config.policy?.approvals !== 'never' || config.policy?.windowsSandbox !== 'unelevated' || config.policy?.credentialStore !== 'file') {
    throw new Error('Candidate plan or restricted policy conflicts with the requested launch');
  }
  const pins = readJson('evidence/pins.json');
  const candidateBridge = inside(config.bridgeRoot);
  const runningBridge = fs.realpathSync(path.resolve(__dirname, '../../..'));
  const candidateBuild = readMcpBuild(candidateBridge); const runningBuild = readMcpBuild(runningBridge);
  if (candidateBuild.fingerprint !== pins.fingerprint || candidateBuild.fingerprint !== runningBuild.fingerprint) throw new Error('Candidate Bridge build differs from the executing runner');
  const helper = (rootDir: string) => createHash('sha256').update(fs.readFileSync(path.join(rootDir, 'bin', 'agent-bridge-windows-job.exe'))).digest('hex');
  if (helper(candidateBridge) !== helper(runningBridge)) throw new Error('Candidate Windows Job helper differs from the executing runner');
  const required = ['configuration.json', config.executablePath, config.nodePath, config.launcherPath,
    'bridge/bin/agent-bridge-windows-job.exe', 'bridge/out/bridge/autonomous-runner.js'];
  if (!inlineConfig) required.push(config.codexHome + '/config.toml');
  let moduleGuard: string | undefined;
  if (config.moduleGuard !== undefined) {
    if (config.moduleGuard !== 'bridge/bin/agent-bridge-pm-module-guard.cjs') throw new Error('Candidate module guard conflicts with the fixed package entry');
    moduleGuard = inside(config.moduleGuard);
    required.push(config.moduleGuard);
  }
  if (new Set(required).size !== required.length || !pins.sha256 || typeof pins.sha256 !== 'object') throw new Error('Candidate pins are missing or ambiguous');
  for (const relative of required) {
    const expected = pins.sha256[relative];
    if (typeof expected !== 'string' || !/^[a-f0-9]{64}$/.test(expected)) throw new Error(`Candidate pin missing: ${relative}`);
    const hash = createHash('sha256');
    const fd = fs.openSync(inside(relative), 'r');
    try {
      const buffer = Buffer.allocUnsafe(1024 * 1024);
      let count: number;
      while ((count = fs.readSync(fd, buffer, 0, buffer.length, null)) > 0) hash.update(buffer.subarray(0, count));
    } finally { fs.closeSync(fd); }
    const actual = hash.digest('hex');
    if (actual !== expected) throw new Error(`Candidate drift: ${relative}`);
  }
  const node = inside(config.nodePath); const launcher = inside(config.launcherPath);
  let nativeRuntime: string | undefined;
  if (config.nativeRuntime !== undefined) {
    if (!inlineConfig || config.nativeRuntime !== 'runtime/native' || config.executablePath !== 'runtime/native/codex.exe') {
      throw new Error('Candidate native runtime must use the fixed measured package directory');
    }
    nativeRuntime = inside(config.nativeRuntime);
  }
  let stateRoot = base;
  if (inlineConfig) {
    if (!moduleGuard || typeof config.stateRoot !== 'string' || !path.isAbsolute(config.stateRoot)) throw new Error('Candidate writable state root or module guard is missing');
    stateRoot = fs.realpathSync(config.stateRoot);
    const overlaps = (from: string, to: string) => {
      const relative = path.relative(from, to);
      return !relative || (!path.isAbsolute(relative) && relative !== '..' && !relative.startsWith('..' + path.sep));
    };
    if (path.relative(config.stateRoot, stateRoot) || overlaps(base, stateRoot) || overlaps(stateRoot, base)) {
      throw new Error('Candidate writable state root must be separate from the sealed package');
    }
  }
  const state = (relative: string) => {
    const resolved = inside(relative, stateRoot);
    if (inlineConfig && path.relative(path.join(stateRoot, relative), resolved)) throw new Error('Candidate writable state path is redirected');
    return resolved;
  };
  const codexHome = state(config.codexHome); const profile = state(config.profile);
  const scratch = state(config.scratch); const bridgeHome = state(config.bridgeHome);
  if (inlineConfig && path.relative(profile, bridgeHome) !== '.agent-mesh-bridge') throw new Error('Candidate Bridge ledger must match the MCP profile');
  const expectedLauncher = fs.realpathSync(path.join(candidateBridge, 'bin', 'agent-bridge-mcp.cjs'));
  if (launcher !== expectedLauncher) throw new Error('Candidate launcher is outside the verified Bridge build');
  const cwd = fs.realpathSync(path.join(bridgeHome, 'plans', planId));
  if (path.relative(bridgeHome, cwd) !== path.join('plans', planId)) throw new Error('Candidate plan directory conflicts with the isolated ledger');
  for (let dir = cwd;; dir = path.dirname(dir)) {
    if (fs.existsSync(path.join(dir, '.codex'))) throw new Error(`Candidate project configuration is not isolated: ${dir}`);
    if (path.dirname(dir) === dir) break;
  }
  const expectedToml = [
    'approval_policy = "never"', 'sandbox_mode = "read-only"', 'cli_auth_credentials_store = "file"', '',
    '[windows]', 'sandbox = "unelevated"', '', '[mcp_servers.mesh_plan]',
    'command = ' + JSON.stringify(node), 'args = ' + JSON.stringify([...(moduleGuard ? ['--require', moduleGuard] : []), launcher, '--plan-pm', planId]), '',
    '[mcp_servers.mesh_plan.env]', 'AGENT_MESH_BRIDGE_HOME = ' + JSON.stringify(bridgeHome),
    'HOME = ' + JSON.stringify(profile), 'USERPROFILE = ' + JSON.stringify(profile),
    'TEMP = ' + JSON.stringify(scratch), 'TMP = ' + JSON.stringify(scratch), '',
  ].join('\n');
  const codexConfig = inlineConfig ? undefined : inside(config.codexHome + '/config.toml');
  if (codexConfig && fs.readFileSync(codexConfig, 'utf8') !== expectedToml) throw new Error('Candidate Codex config conflicts with fixed-plan policy');
  return { ready: false, blockers: ['Installation and pins are not proven immutable to the test identity', 'Effective managed and remote policy is unverified', 'Test authentication is unverified'], executable: inside(config.executablePath), node, launcher, bridgeRoot: candidateBridge, moduleGuard, codexConfig, metadata: inside('configuration.json'), codexHome, profile, scratch, bridgeHome, cwd, inlineConfig, nativeRuntime };
}
