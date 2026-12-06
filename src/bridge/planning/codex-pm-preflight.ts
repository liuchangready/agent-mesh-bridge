import * as fs from 'fs';
import * as path from 'path';
import { createHash } from 'crypto';
import { readMcpBuild } from '../standalone-mcp-status';

/** Read-only drift check for the WP17 disposable Windows candidate, not an admission decision. */
export function inspectCodexPmCandidate(root: string, planId: string): { ready: false; blockers: string[]; executable: string; node: string; launcher: string; codexHome: string; profile: string; scratch: string; cwd: string } {
  const base = fs.realpathSync(root);
  const inside = (relative: unknown): string => {
    if (typeof relative !== 'string' || path.isAbsolute(relative)) throw new Error('Candidate path must be relative');
    const resolved = fs.realpathSync(path.join(base, relative));
    const child = path.relative(base, resolved);
    if (!child || child === '..' || child.startsWith('..' + path.sep) || path.isAbsolute(child)) throw new Error('Candidate path escapes its root');
    return resolved;
  };
  const readJson = (name: string): any => JSON.parse(fs.readFileSync(inside(name), 'utf8').replace(/^\uFEFF/, ''));
  const config = readJson('configuration.json');
  if (config.schema !== 'mesh-plan-pm-local-candidate/v1' || config.agent !== 'codex' || config.planId !== planId ||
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
    'bridge/bin/agent-bridge-windows-job.exe', 'bridge/out/bridge/autonomous-runner.js', config.codexHome + '/config.toml'];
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
  const codexHome = inside(config.codexHome); const profile = inside(config.profile);
  const scratch = inside(config.scratch); const bridgeHome = inside(config.bridgeHome);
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
    'command = ' + JSON.stringify(node), 'args = ' + JSON.stringify([launcher, '--plan-pm', planId]), '',
    '[mcp_servers.mesh_plan.env]', 'AGENT_MESH_BRIDGE_HOME = ' + JSON.stringify(bridgeHome),
    'HOME = ' + JSON.stringify(profile), 'USERPROFILE = ' + JSON.stringify(profile),
    'TEMP = ' + JSON.stringify(scratch), 'TMP = ' + JSON.stringify(scratch), '',
  ].join('\n');
  if (fs.readFileSync(path.join(codexHome, 'config.toml'), 'utf8') !== expectedToml) throw new Error('Candidate Codex config conflicts with fixed-plan policy');
  return { ready: false, blockers: ['Installation and pins are not proven immutable to the test identity', 'Effective managed and remote policy is unverified', 'Test authentication is unverified'], executable: inside(config.executablePath), node, launcher, codexHome, profile, scratch, cwd };
}
