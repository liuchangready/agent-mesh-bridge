import type { TestContext } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { spawnGitSync } from '../../bridge/git-worktree';
import type { DelegationThread } from '../../bridge/types';
import { seedTestMergeLockProtocol } from '../merge-lock-fixture';
import { MockMcpClient, type MockScenario } from './mock-agent-protocol';

export function git(cwd: string, ...args: string[]): string {
  const executable = process.env.MESH_GIT_PATH || (process.platform === 'win32' ? 'D:/Git/cmd/git.exe' : 'git');
  const env: NodeJS.ProcessEnv = { GIT_CONFIG_NOSYSTEM: '1', GIT_CONFIG_GLOBAL: path.resolve(cwd, '..', 'home', '.gitconfig') };
  for (const key of ['SystemRoot', 'WINDIR', 'ComSpec', 'PATHEXT', 'PATH', 'TEMP', 'TMP']) env[key] = process.env[key];
  const result = spawnGitSync(executable, cwd, args, env);
  assert.equal(result.status, 0, result.stderr);
  return result.stdout.trim();
}

export function trace(root: string): any[] {
  return fs.readdirSync(path.join(root, 'events')).map(name =>
    JSON.parse(fs.readFileSync(path.join(root, 'events', name), 'utf8')),
  ).sort((a, b) => BigInt(a.at) < BigInt(b.at) ? -1 : BigInt(a.at) > BigInt(b.at) ? 1 : 0);
}

/** Observe durable task files; do not keep a caller turn alive by polling MCP. */
export async function waitForTask(root: string, threadId: string, predicate: (task: DelegationThread) => boolean, timeoutMs = 360_000): Promise<DelegationThread> {
  const dir = path.join(root, 'home', '.agent-mesh-bridge', 'threads');
  const file = path.join(dir, `${threadId}.json`);
  return new Promise((resolve, reject) => {
    let latest: DelegationThread | undefined;
    const finish = (error?: Error) => {
      clearTimeout(timer);
      watcher.close();
      if (error) reject(error); else resolve(latest!);
    };
    const check = () => {
      try {
        latest = JSON.parse(fs.readFileSync(file, 'utf8'));
        if (predicate(latest!)) finish();
        else if (latest?.status === 'failed' && !latest.execution?.run) {
          finish(new Error(`Unexpected failure: ${JSON.stringify(latest.failure)}; evidence=${root}`));
        }
      } catch { /* Atomic replacement can briefly hide the file. */ }
    };
    const watcher = fs.watch(dir, check);
    // Real Windows OS-lock helpers and concurrent Git suites can exceed three minutes.
    const timer = setTimeout(() => finish(new Error(`Task timed out; evidence=${root}; status=${latest?.status}; run=${JSON.stringify(latest?.execution)}`)), timeoutMs);
    check();
  });
}

export async function waitForEvent(root: string, kind: string, predicate: (entry: any) => boolean = () => true): Promise<any> {
  const deadline = Date.now() + 120_000;
  while (Date.now() < deadline) {
    const found = trace(root).find(entry => entry.kind === kind && predicate(entry));
    if (found) return found;
    await new Promise(resolve => setTimeout(resolve, 20));
  }
  throw new Error(`Timed out waiting for ${kind}; evidence=${root}`);
}

export async function fixture(
  t: TestContext,
  scenario: MockScenario,
  delayResident = false,
  beforeStart?: (storage: string, repo: string, base: string) => Promise<void>,
) {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), 'amb-e2e-'));
  const repo = path.join(root, 'repo');
  const home = path.join(root, 'home');
  const storage = path.join(home, '.agent-mesh-bridge');
  for (const dir of [repo, storage, path.join(root, 'events'), path.join(root, 'tasks')]) fs.mkdirSync(dir, { recursive: true });
  fs.mkdirSync(path.join(storage, 'threads'), { recursive: true });
  fs.writeFileSync(path.join(storage, 'delegation_threads.json'), '[]');
  const packageRoot = path.resolve(__dirname, '../../..');
  const version = JSON.parse(fs.readFileSync(path.join(packageRoot, 'package.json'), 'utf8')).version;
  fs.writeFileSync(path.join(storage, 'v2-runtime-components.json'), JSON.stringify({
    schemaVersion: 1, cutoverApproved: true,
    components: [
      { component: 'extension-host', version, packageRoot, path: path.join(packageRoot, 'out', 'extension.js'), completeProcessInventory: true, previousProcesses: [] },
      { component: 'standalone-mcp', version, packageRoot, path: path.join(packageRoot, 'bin', 'agent-bridge-mcp.cjs'), completeProcessInventory: true, previousProcesses: [] },
    ],
  }));
  seedTestMergeLockProtocol(storage, version);
  fs.writeFileSync(path.join(root, 'mock-only.json'), JSON.stringify(scenario));
  fs.writeFileSync(path.join(home, '.gitconfig'), '');
  fs.writeFileSync(path.join(storage, 'model-config.json'), JSON.stringify({
    models: { codex: 'mock-worker' }, initiatorModels: { codex: 'mock-reviewer' }, requireModelApproval: true,
  }));
  fs.writeFileSync(path.join(storage, 'bridge-policy.json'), JSON.stringify({
    reviewFlow: 'dedicated', taskDataRoot: path.join(root, 'tasks'),
    nativeSessionCompaction: { mode: 'off' }, concurrency: { enabled: false },
  }));
  fs.writeFileSync(path.join(repo, 'result.txt'), 'base\n');
  fs.writeFileSync(path.join(repo, '.gitignore'), '.agent_bridge/\n');
  fs.mkdirSync(path.join(repo, '.agent-mesh-bridge'));
  fs.writeFileSync(path.join(repo, '.agent-mesh-bridge', 'validate.json'), JSON.stringify({
    commands: [
      { command: process.execPath, args: ['validate.cjs', 'compile'] },
      { command: process.execPath, args: ['validate.cjs', 'test'] },
    ],
  }));
  fs.writeFileSync(path.join(repo, 'validate.cjs'), [
    "const fs=require('fs'), assert=require('assert/strict');",
    `assert.equal(fs.readFileSync('result.txt','utf8'),${JSON.stringify(`round ${scenario.rounds}\n`)});`,
    ...(scenario.pauseAt?.merge ? [
      `const gate=${JSON.stringify(path.join(root, 'merge'))}; if(!fs.existsSync(gate+'.pause-marker')){fs.writeFileSync(gate+'.pause-marker','held');fs.writeFileSync(gate+'.ready',JSON.stringify({pid:process.pid,at:process.hrtime.bigint().toString()}));const until=Date.now()+240000;while(!fs.existsSync(gate+'.release')&&Date.now()<until)Atomics.wait(new Int32Array(new SharedArrayBuffer(4)),0,0,20);if(!fs.existsSync(gate+'.release'))throw Error('merge gate timed out');}`,
    ] : []),
    `fs.appendFileSync(${JSON.stringify(path.join(root, 'validation.jsonl'))},JSON.stringify({step:process.argv[2],cwd:process.cwd()})+String.fromCharCode(10));`,
  ].join('\n'));
  git(repo, 'init', '-b', 'master');
  git(repo, 'config', 'user.name', 'Mock Agent');
  git(repo, 'config', 'user.email', 'mock@example.test');
  git(repo, 'config', 'core.autocrlf', 'false');
  git(repo, 'add', '.');
  git(repo, 'commit', '-m', 'isolated fixture base');
  const base = git(repo, 'rev-parse', 'HEAD');
  await beforeStart?.(storage, repo, base);

  // Explicit allowlist: real provider credentials, CLI paths, homes and mesh
  // identities cannot enter a fixture from the developer's environment.
  const env: NodeJS.ProcessEnv = {};
  for (const key of ['SystemRoot', 'WINDIR', 'ComSpec', 'PATHEXT', 'PATH', 'TEMP', 'TMP']) env[key] = process.env[key];
  Object.assign(env, {
    HOME: home, USERPROFILE: home, APPDATA: path.join(home, 'AppData', 'Roaming'),
    LOCALAPPDATA: path.join(home, 'AppData', 'Local'), CODEX_HOME: path.join(home, '.codex'),
    AGENT_MESH_BRIDGE_HOME: storage, MESH_MOCK_ROOT: root, MESH_CALLER_AGENT: 'codex',
    MESH_MERGE_LOCK_PROTOCOL: 'repo-ref-v1',
    GIT_CONFIG_NOSYSTEM: '1', GIT_CONFIG_GLOBAL: path.join(home, '.gitconfig'),
    MESH_GIT_PATH: process.env.MESH_GIT_PATH || (process.platform === 'win32' ? 'D:/Git/cmd/git.exe' : 'git'),
    NODE_OPTIONS: `${process.env.NODE_OPTIONS || ''} --require ${path.join(packageRoot, 'src/test/fixtures/mock-agent-spawn.cjs')}`.trim(),
  });
  const client = new MockMcpClient(env, repo);
  let resident: MockMcpClient | undefined;
  let clientClosed = false;
  const state: { threadId?: string; passed: boolean } = { passed: false };
  t.after(async () => {
    try {
      if (!state.passed && state.threadId) {
        try { await (clientClosed ? resident : client)?.tool('pause_task', { threadId: state.threadId, reason: 'Fixture teardown' }); } catch {}
      }
      if (!clientClosed) await client.close();
      await resident?.close();
      const events = trace(root);
      for (const start of events.filter(entry => entry.kind === 'process.start')) {
        assert.ok(events.some(entry => entry.kind === 'process.close' && entry.launchId === start.launchId),
          `Mock child did not close: ${start.childPid}; evidence=${root}`);
      }
      if (state.passed) {
        const resolved = fs.realpathSync.native(root);
        const temp = fs.realpathSync.native(os.tmpdir()) + path.sep;
        assert.ok(resolved.startsWith(temp) && path.basename(resolved).startsWith('amb-e2e-'));
        fs.rmSync(resolved, { recursive: true, force: true, maxRetries: 10, retryDelay: 100 });
      } else t.diagnostic(`Mock E2E evidence retained: ${root}\n${client.stderr}`);
    } catch (error) { t.diagnostic(`Mock E2E cleanup evidence: ${root}`); throw error; }
  });
  await client.initialize();
  const templates = await client.tool('list_task_templates', { workspaceRoot: repo });
  assert.ok(templates.templates.some((entry: any) => entry.id === 'programming'));
  const brief = {
    workspaceRoot: repo, targetBranch: 'master', targetAgent: 'codex', initiatorAgent: 'codex',
    title: 'Scripted multi-round acceptance', prompt: 'Write result.txt for each requested revision', templateId: 'programming',
  };
  if (delayResident) {
    await assert.rejects(client.tool('dispatch_task', brief), /RESIDENT_EXECUTION_REQUIRED/);
    await assert.rejects(client.tool('invoke_agent', { targetAgent: 'codex', prompt: 'Must not start' }), /RESIDENT_EXECUTION_REQUIRED/);
    assert.deepEqual(fs.readdirSync(path.join(storage, 'threads')), []);
  }
  const residentGate = path.join(root, 'resident-scan');
  const residentScript = [
    "const fs = require('node:fs');",
    'const [pkg, storage, gate] = process.argv.slice(1);',
    "const { createBridgeHost } = require(pkg + '/bin/agent-bridge-mcp.cjs');",
    "const { WindowWorkspace } = require(pkg + '/out/bridge/workspace');",
    "const { ExecutionController } = require(pkg + '/out/bridge/execution-controller');",
    "const { createMergeRecoveryCheck } = require(pkg + '/out/bridge/shutdown-preflight');",
    'const host = createBridgeHost();',
    "if (!host.startupAdmission.ready) throw Error(JSON.stringify(host.startupAdmission));",
    'host.executionController.dispose();',
    'const controller = new ExecutionController(host.taskStore, host.runner, host.callbackManager, host.reworkController.getMergeCoordinator(), host.registry, {',
    '  standingScanIntervalMs: gate ? 0 : 500, pendingMergeRecovery: createMergeRecoveryCheck(storage, host.startupAdmission.mergeBlockers),',
    '});',
    'const window = new WindowWorkspace(storage, [process.cwd()]);',
    'window.advertiseExecutionOwner();',
    "process.on('exit', () => window.dispose());",
    'setInterval(() => window.publish(), 10000).unref();',
    'if (gate) setInterval(() => { if (fs.existsSync(gate)) void controller.scanAndDrain(); }, 100).unref();',
    'host.server.startStdio();',
  ].join('\n');
  resident = new MockMcpClient(env, repo, ['-e', residentScript, packageRoot, storage, delayResident ? residentGate : '']);
  await resident.initialize();
  const dispatch = await client.tool('dispatch_task', brief);
  state.threadId = dispatch.threadId;
  assert.equal(dispatch.nextAction, 'END_TURN_AND_WAIT_FOR_CALLBACK');
  assert.equal(dispatch.status, 'QUEUED');
  return { root, repo, base, storage, client, resident, residentPid: resident.child.pid, residentGate, threadId: state.threadId!,
    closeSubmitter: async () => { await client.close(); clientClosed = true; },
    finish: () => { state.passed = true; } };
}
