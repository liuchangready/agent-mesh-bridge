const { readdirSync, readFileSync } = require('node:fs');
const { resolve, basename } = require('node:path');
const { run } = require('node:test');
const { spec } = require('node:test/reporters');

// Sanitize ambient receiver environment variables so test subprocesses
// do not inherit receiver agent identity or trigger receiver tool restrictions.
delete process.env.MESH_TASK_RECEIVER;
delete process.env.MESH_TASK_THREAD_ID;
delete process.env.MESH_TASK_ROUND;
delete process.env.MESH_REVIEW_BOOTSTRAP;
delete process.env.MESH_REVIEW_THREAD_ID;
delete process.env.MESH_REVIEW_BOOTSTRAP_TOKEN;
delete process.env.MESH_CALLER_AGENT;
// Tests start independent runtimes even when an older merge worker launches the suite.
delete process.env.MESH_NATIVE_MERGE_WORKER;

const mockAgentE2eSuites = ['mock-agents-e2e.test.js', 'mock-agents-e2e-control.test.js'];

// Comprehensive 3-layer architecture mapping according to docs/TEST_LAYERING_DESIGN.md.
const LAYER_MAPPING = {
  policy: new Set([
    'active-agent-resolver.test.js',
    'agent-capabilities.test.js',
    'build-staleness.test.js',
    'caller-poll-guard.test.js',
    'caller-session-safety.test.js',
    'legacy-removal.test.js',
    'config-sync.test.js',
    'dispatcher-rework.test.js',
    'execution-gate.test.js',
    'failed-state-unification.test.js',
    'host-suspension.test.js',
    'merge-adapter.test.js',
    'merge-validation-strategy.test.js',
    'model-approval.test.js',
    'model-catalog.test.js',
    'plan-admission.test.js',
    'plan-pm-linux-boundary.test.js',
    'pm-host-signature.test.js',
    'rate-limit-tracker.test.js',
    'reviewer-bootstrap-credentials.test.js',
    'session-ownership.test.js',
    'reviewer-log.test.js',
    'round-log.test.js',
    'shutdown-preflight.test.js',
    'rework-loop-guard.test.js',
    'round-invariant.test.js',
    'task-control.test.js',
    'task-operations.test.js',
    'task-retarget.test.js',
    'task-query.test.js',
    'task-summary.test.js',
    'task-templates-fail-closed.test.js',
    'task-templates.test.js',
    'template-commands.test.js',
    'test-runner.test.js',
    'token-usage.test.js',
    'unified-execution-policy.test.js',
    'worktree-details.test.js',
  ]),
  boundary: new Set([
    'plan-mcp.test.js',
    'plan-panel-mcp-attribution.test.js',
    'planning-core.test.js',
    'plan-pm-service.test.js',
    'plan-pm-event-pump.test.js',
    'codex-pm-preflight.test.js',
    'plan-pm-launch.test.js',
    'pm-installation-digest.test.js',
    'controller-start-admission.test.js',
    'failed-round-recovery.test.js',
    'review-handoff-recovery.test.js',
    'task-ledger-boundary.test.js',
    'task-store-atomic-write.test.js',
    'autonomous-runner.test.js',
    'codex-session.test.js',
    'deepseek-harness.test.js',
    'git-probe.test.js',
    'git-worktree-fixture.test.js',
    'git-worktree-locks.test.js',
    'git-worktree-recovery-resolution.test.js',
    'git-worktree-recovery-stash-2.test.js',
    'git-worktree-recovery-stash-3.test.js',
    'git-worktree-recovery-stash-4.test.js',
    'git-worktree-recovery-stash.test.js',
    'native-session-cleanup.test.js',
    'per-agent-log-directories.test.js',
    'reviewer-log-capture.test.js',
    'task-data-dir.test.js',
    'task-store.test.js',
    'unified-execution-boundary.test.js',
    'unified-state-writing.test.js',
    'unique-run-launch.test.js',
    'windows-process-scope.test.js',
    'workspace.test.js',
    'worktree-root.test.js',
  ]),
  integration: new Set([
    ...mockAgentE2eSuites,
    'merge-settlement-boundary.test.js',
    'plan-scheduler.test.js',
    'native-merge-pause-recovery.test.js',
    'native-post-cas-recovery.test.js',
    'concurrency.test.js',
    'git-worktree-merge.test.js',
    'git-worktree-recovery.test.js',
    'git-worktree-stash.test.js',
    'git-worktree-stash-part2.test.js',
    'mcp-server.test.js',
    'standalone-mcp-restart.test.js',
    'merge-recovery.test.js',
    'review-wake.test.js',
    'reviewer-bootstrap.test.js',
    'running-reworking-merge.test.js',
    'unified-execution-integration.test.js',
    'v2-review-scheduling.test.js',
    'worktree-dispatch.test.js',
  ]),
};

// Parse optional --layer=<name> CLI argument. Default is full union of all layers.
const layerArg = process.argv.find((arg) => arg.startsWith('--layer='));
const requestedLayer = layerArg ? layerArg.split('=')[1].toLowerCase() : undefined;
if (requestedLayer && !LAYER_MAPPING[requestedLayer]) {
  console.error(`Invalid layer "${requestedLayer}". Must be one of: ${Object.keys(LAYER_MAPPING).join(', ')}`);
  process.exit(1);
}

// Start longest integration and boundary files first so they do not form a late tail.
const priority = new Map([
  ['git-worktree-stash.test.js', 0],
  ['git-worktree-stash-part2.test.js', 1],
  ['git-worktree-merge.test.js', 2],
  ['unified-execution-integration.test.js', 3],
  ['native-merge-pause-recovery.test.js', 4],
  ['git-worktree-locks.test.js', 4],
  ['concurrency.test.js', 5],
  ['mcp-server.test.js', 6],
]);

// Incremental TypeScript builds do not delete emitted files whose source was
// retired. Ignore this one known v1 test artifact while still failing closed
// for every other unmapped test.
const RETIRED_TEST_ARTIFACTS = new Set(['context-compactor.test.js']);
const discoveredFiles = readdirSync('out/test', { recursive: true })
  .filter((file) => file.endsWith('.test.js') && !RETIRED_TEST_ARTIFACTS.has(basename(file)));

if (!discoveredFiles.length) {
  throw new Error('No compiled tests found; run npm run compile first.');
}

// Check if running in the actual agent-mesh-bridge project repository
const isProjectRepo = (() => {
  try {
    const pkg = JSON.parse(readFileSync('package.json', 'utf8'));
    return pkg.name === 'agent-mesh-bridge';
  } catch {
    return false;
  }
})();

// Fail-closed verification: ensure every discovered test file in the project is tracked in layer mapping
if (isProjectRepo) {
  const unmappedFiles = discoveredFiles.filter(
    (f) => {
      const b = basename(f);
      return !LAYER_MAPPING.policy.has(b) && !LAYER_MAPPING.boundary.has(b) && !LAYER_MAPPING.integration.has(b);
    }
  );
  if (unmappedFiles.length > 0) {
    throw new Error(`Unmapped test file(s) found in out/test: ${unmappedFiles.join(', ')}. All tests must be categorized.`);
  }
}

const targetFiles = requestedLayer
  ? discoveredFiles.filter((file) => LAYER_MAPPING[requestedLayer].has(basename(file)))
  : discoveredFiles;

const files = targetFiles
  .sort((a, b) => {
    const pA = priority.get(basename(a)) ?? 10;
    const pB = priority.get(basename(b)) ?? 10;
    return pA - pB || a.localeCompare(b);
  })
  .map((file) => resolve('out/test', file));

if (requestedLayer) {
  console.log(`[Layer: ${requestedLayer}] Running ${files.length} test suite(s)...`);
} else {
  console.log(`[Full Suite] Running ${files.length} test suite(s) across all layers.`);
}

const defaultConcurrency = 4;
const configuredConcurrency = Number.parseInt(process.env.MESH_TEST_CONCURRENCY || String(defaultConcurrency), 10);
const concurrency = Number.isSafeInteger(configuredConcurrency) && configuredConcurrency > 0
  ? Math.min(configuredConcurrency, 8)
  : defaultConcurrency;

async function runBatch(batchFiles) {
  if (!batchFiles.length) return;
  const result = run({ files: batchFiles, concurrency });
  result.on('test:fail', ({ name, details }) => {
    process.exitCode = 1;
    const error = details?.error;
    if (error && error.failureType !== 'subtestsFailed') {
      console.error('[Test failure] %s', name, error.cause ?? error);
    }
  });
  const formatted = result.compose(spec);
  formatted.pipe(process.stdout);
  await new Promise((resolve, reject) => {
    formatted.once('end', resolve);
    formatted.once('error', reject);
  });
}

(async () => {
  // The lock suites already launch concurrent Windows helpers and real Git
  // operations within each file. Give their process-identity checks separate runs.
  const lockSuites = process.platform === 'win32'
    ? new Set(['git-worktree-merge.test.js', 'git-worktree-locks.test.js'])
    : new Set();
  for (const file of files) {
    if (lockSuites.has(basename(file))) await runBatch([file]);
  }
  const remainingFiles = files.filter((file) => !lockSuites.has(basename(file)));
  if (requestedLayer) {
    await runBatch(remainingFiles);
    return;
  }
  // Keep the process-ownership suites in a separate wave. Each Windows suite
  // already exercises concurrent processes inside isolated scenarios.
  const ownershipSuites = new Set(['unique-run-launch.test.js']);
  if (process.platform === 'win32') {
    for (const file of mockAgentE2eSuites) ownershipSuites.add(file);
    ownershipSuites.add('unified-execution-integration.test.js');
  }
  const ownershipFiles = remainingFiles.filter((file) => ownershipSuites.has(basename(file)));
  const concurrentFiles = remainingFiles.filter((file) => !ownershipSuites.has(basename(file)));
  await runBatch(concurrentFiles);
  for (const file of ownershipFiles) await runBatch([file]);
})().catch((error) => {
  console.error('[Full Suite] Test runner failed:', error);
  process.exitCode = 1;
});
