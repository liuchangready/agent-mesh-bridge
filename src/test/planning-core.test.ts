import { test } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { spawn, ChildProcess } from 'child_process';
import { derivePlanState, importPlan, parsePlanYaml, PlanImportError, PlanImportOptions, PlanRevisionConflict, PlanStore } from '../bridge/planning';

test('isolated plan import, validation, snapshot, revision and reload', async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-plan-test-'));
  try {
    const input = path.join(dir, '.mesh', 'plans', 'sample.plan.yaml'); fs.mkdirSync(path.dirname(input), { recursive: true });
    const options: PlanImportOptions = { workspaceRoot: dir, workspaceId: 'workspace', resolveTarget: () => 'refs/heads/master', validateAgent: () => true, validateTemplate: id => id === 'programming', validateRouting: () => true, defaultAgent: 'codex', maxActiveTasks: 3, maxRetriesPerNode: 2, countWaitingAsActive: true };
    const yaml = 'schema: mesh-plan/v1\nid: sample\ntitle: 示例\npm:\n  agent: antigravity\ntasks:\n  - id: first\n    title: First\n    agent: deepseek_harness\n    reviewer: claude_code\n    prompt: |\n      Hello # literal\n      世界\n  - id: second\n    title: Second\n    dependsOn: [first]\n    prompt: "test # string"\n';
    fs.writeFileSync(input, yaml); const plan = importPlan(input, options);
    assert.equal(plan.pm.agent, 'antigravity');
    assert.equal(plan.nodes[0].agent, 'deepseek_harness');
    assert.equal(plan.nodes[0].reviewer, 'claude_code');
    fs.writeFileSync(input, yaml.replace('agent: antigravity', 'agent: codex'));
    assert.equal(importPlan(input, options).pm.agent, 'codex');
    assert.equal(plan.nodes[0].prompt, 'Hello # literal\n世界\n'); assert.deepEqual(plan.nodes.map(n => n.state), ['ready', 'pending']);
    for (const [invalid, expected] of [
      [yaml.replace('agent: antigravity', 'agent: claude_code'), 'Plan PM supports only codex and antigravity'],
      [yaml.replace('agent: antigravity', 'agent: deepseek_harness'), 'Plan PM supports only codex and antigravity'],
      [yaml.replace('dependsOn: [first]', 'dependsOn: [missing]'), 'Unknown dependency'],
      [yaml.replace('dependsOn: [first]', 'dependsOn: [second]'), 'Dependency cycle'],
      [yaml.replace('title: 示例', 'title: 示例\nunknown: yes'), 'Unknown field'],
      [yaml.replace('id: sample', 'id: Bad_ID'), 'Invalid id'],
      [yaml.replace('title: 示例', 'title: 示例\ntitle: duplicate'), 'Duplicate key'],
      [yaml.replace('title: 示例', 'title: &anchor example'), 'Unsupported YAML'],
    ]) { fs.writeFileSync(input, invalid); assert.throws(() => importPlan(input, options), (e: unknown) => e instanceof PlanImportError && e.message.includes(expected)); }
    assert.throws(() => parsePlanYaml('a: one\n---\nb: two\n'), PlanImportError);
    fs.writeFileSync(input, 'changed'); const store = new PlanStore(path.join(dir, 'ledger')); await store.create(plan);
    const next = await store.update(plan.planId, 0, p => { p.status = 'running'; p.nodes[0].state = 'completed'; });
    assert.deepEqual(derivePlanState(next).nodes.map(n => n.state), ['completed', 'ready']);
    await assert.rejects(store.update(plan.planId, 0, () => {}), PlanRevisionConflict);
    const competing = await Promise.allSettled([store.update(plan.planId, 1, p => { p.statusReason = 'one'; }), new PlanStore(path.join(dir, 'ledger')).update(plan.planId, 1, p => { p.statusReason = 'two'; })]);
    assert.equal(competing.filter(result => result.status === 'fulfilled').length, 1);
    assert.equal(competing.filter(result => result.status === 'rejected' && result.reason instanceof PlanRevisionConflict).length, 1);
    const loaded = new PlanStore(path.join(dir, 'ledger')).get(plan.planId)!; assert.equal(loaded.revision, 2); assert.equal(loaded.status, 'running'); assert.equal(loaded.source.sha256, plan.source.sha256);
    loaded.nodes[1].state = 'skipped'; assert.equal(derivePlanState(loaded).status, 'completed');
  } finally { fs.rmSync(dir, { recursive: true, force: true }); }
});

test('YAML quoting, folding, CRLF and depth fail closed', () => {
  const parsed = parsePlanYaml("title: Don't drop apostrophes\r\nquoted: 'it''s # literal' # comment\r\nflow: [Don't, 'a, # b', \"c # d\"]\r\ntext: >\r\n  alpha\r\n    indented\r\n  omega\r\n") as Record<string, unknown>;
  assert.equal(parsed.title, "Don't drop apostrophes");
  assert.equal(parsed.quoted, "it's # literal");
  assert.deepEqual(parsed.flow, ["Don't", 'a, # b', 'c # d']);
  assert.equal(parsed.text, 'alpha\n  indented\nomega\n');
  assert.equal((parsePlanYaml('text: >\n  alpha\n\n  omega\n') as Record<string, unknown>).text, 'alpha\nomega\n');
  for (const yaml of ["title: 'one' 'two'", 'value: ' + '['.repeat(20000) + 'x' + ']'.repeat(20000), Array.from({ length: 100 }, (_, i) => ' '.repeat(i * 2) + 'a:').join('\n')]) {
    assert.throws(() => parsePlanYaml(yaml), (error: unknown) => error instanceof PlanImportError && error.code === 'YAML_SYNTAX' && !!error.line && !!error.column);
  }
});

test('block scalars preserve indentation, blank lines and final line breaks', () => {
  const value = (text: string) => (parsePlanYaml(text) as Record<string, unknown>).text;
  assert.equal(value('text: >\n  alpha\n    indented\n\n  omega\n'), 'alpha\n  indented\n\nomega\n');
  assert.equal(value('text: >\n  alpha\n\n\n    indented\n\n\n  omega\n'), 'alpha\n\n\n  indented\n\n\nomega\n');
  assert.equal(value('text: |\n  alpha\n\n    indented\n\n  omega'), 'alpha\n\n  indented\n\nomega');
  assert.equal(value('text: >\r\n  alpha\r\n  omega'), 'alpha omega');
  assert.equal(value('text: |\n  alpha\n\n'), 'alpha\n');
  assert.throws(() => parsePlanYaml('text: |\n    first\n  second\n'), (e: unknown) => e instanceof PlanImportError && e.line === 3 && e.column === 3);
  assert.throws(() => parsePlanYaml('text: |\n    \n  first\n'), (e: unknown) => e instanceof PlanImportError && e.line === 2 && e.column === 3);
});

test('YAML errors locate mapping, sequence and flow values', () => {
  for (const [yaml, line, column] of [
    ['title: one: two\n', 1, 11],
    ['tasks:\n  - title: "unterminated\n', 2, 12],
    ['items:\n  - "unterminated\n', 2, 5],
    ['items: [ok, "unterminated\n', 1, 13],
  ] as Array<[string, number, number]>) {
    assert.throws(() => parsePlanYaml(yaml), (e: unknown) => e instanceof PlanImportError && e.line === line && e.column === column);
  }
});

test('import accepts block sequence forms and reports invalid compact mapping indentation', () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-plan-sequence-'));
  try {
    const input = path.join(dir, '.mesh', 'plans', 'sample.plan.yaml'); fs.mkdirSync(path.dirname(input), { recursive: true });
    const options: PlanImportOptions = { workspaceRoot: dir, workspaceId: 'workspace', resolveTarget: () => 'refs/heads/master', validateAgent: () => true, validateTemplate: () => true, validateRouting: () => true, defaultAgent: 'codex', maxActiveTasks: 3, maxRetriesPerNode: 2, countWaitingAsActive: true };
    const header = 'schema: mesh-plan/v1\nid: sample\ntitle: Test\npm:\n  agent: antigravity\n';
    const bodies = [
      'tasks:\n- id: first\n  title: First\n  prompt: Work\n',
      'tasks:\n  -   id: first\n      title: First\n      prompt: Work\n',
      'tasks:\n  - # first item\n    id: first\n    title: First\n    prompt: Work\n',
      'tasks:\n  - title: "First # literal"\n    id: first\n    prompt: Work\n',
      'tasks:\n  - id: first\n    title: First\n    prompt: Work\n    acceptance:\n      - |\n        Keep this\n        second line\n      - >\n        Fold this\n        line\n',
    ];
    for (const body of bodies) { fs.writeFileSync(input, header + body + 'context: Shared context\n'); const plan = importPlan(input, options); assert.equal(plan.nodes[0].id, 'first'); assert.equal(plan.nodes[0].prompt, 'Work'); assert.equal(plan.context, 'Shared context'); if (body.includes('# literal')) assert.equal(plan.nodes[0].title, 'First # literal'); if (body.includes('acceptance:')) assert.deepEqual(plan.nodes[0].acceptance, ['Keep this\nsecond line\n', 'Fold this line\n']); }
    const invalid = header + 'tasks:\n  -   id: first\n    title: Bad\n'; fs.writeFileSync(input, invalid);
    assert.throws(() => importPlan(input, options), (error: unknown) => error instanceof PlanImportError && error.line === 8 && error.column === 5);
  } finally { fs.rmSync(dir, { recursive: true, force: true }); }
});

test('physical plan root locks serialize aliases across processes without blocking another plan', { timeout: 30000 }, async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-plan-lock-')); const children: ChildProcess[] = [];
  try {
    const root = path.join(dir, 'real'); const alias = path.join(dir, 'alias'); fs.mkdirSync(root); fs.symlinkSync(root, alias, process.platform === 'win32' ? 'junction' : 'dir');
    const input = path.join(dir, '.mesh', 'plans', 'sample.plan.yaml'); fs.mkdirSync(path.dirname(input), { recursive: true });
    fs.writeFileSync(input, 'schema: mesh-plan/v1\nid: sample\ntitle: Test\npm:\n  agent: antigravity\ntasks:\n- id: first\n  title: First\n  prompt: Work\n');
    const plan = importPlan(input, { workspaceRoot: dir, workspaceId: 'workspace', resolveTarget: () => 'refs/heads/master', validateAgent: () => true, validateTemplate: () => true, validateRouting: () => true, defaultAgent: 'codex', maxActiveTasks: 3, maxRetriesPerNode: 2, countWaitingAsActive: true });
    const store = new PlanStore(root); await store.create(plan);
    const other = { ...plan, planId: 'plan_20261203_131337_abcdef01' }; await store.create(other);
    const gate = path.join(dir, 'release'); const modulePath = require.resolve('../bridge/planning');
    const worker = `const fs=require('fs');const {PlanStore}=require(process.argv[1]);const [root,id,gate,hold]=process.argv.slice(2);new PlanStore(root).update(id,0,p=>{if(hold==='hold'){process.send('holding');while(!fs.existsSync(gate))Atomics.wait(new Int32Array(new SharedArrayBuffer(4)),0,0,20);}p.statusReason=hold;}).then(()=>process.send('ok'),e=>process.send(e.name)).finally(()=>process.disconnect());`;
    function run(rootPath: string, id: string, hold: string): { child: ChildProcess; result: Promise<string>; holding: Promise<void> } {
      const child = spawn(process.execPath, ['-e', worker, modulePath, rootPath, id, gate, hold], { stdio: ['ignore', 'ignore', 'pipe', 'ipc'], windowsHide: true }); children.push(child);
      let held!: () => void; const holding = new Promise<void>(resolve => { held = resolve; });
      const result = new Promise<string>((resolve, reject) => { child.on('message', msg => { if (msg === 'holding') held(); else resolve(String(msg)); }); child.on('error', reject); child.on('exit', code => { if (code !== 0) reject(new Error(`Worker exited ${code}`)); }); });
      return { child, result, holding };
    }
    const first = run(root, plan.planId, 'hold'); await first.holding;
    const second = run(alias, plan.planId, 'alias'); const independent = run(alias, other.planId, 'independent');
    assert.equal(await independent.result, 'ok');
    const early = await Promise.race([second.result, new Promise<string>(resolve => setTimeout(() => resolve('waiting'), 400))]); assert.equal(early, 'waiting');
    fs.writeFileSync(gate, 'release'); assert.equal(await first.result, 'ok'); assert.equal(await second.result, 'PlanRevisionConflict');
    assert.equal(store.get(plan.planId)!.revision, 1);
  } finally { for (const child of children) if (child.exitCode === null) child.kill(); fs.rmSync(dir, { recursive: true, force: true }); }
});

test('import rejects escaped directories, file links and oversized input', (t) => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-plan-path-'));
  try {
    const workspace = path.join(dir, 'workspace'); const external = path.join(dir, 'external');
    fs.mkdirSync(path.join(workspace, '.mesh'), { recursive: true }); fs.mkdirSync(external);
    const options: PlanImportOptions = { workspaceRoot: workspace, workspaceId: 'workspace', resolveTarget: () => 'refs/heads/master', validateAgent: () => true, validateTemplate: () => true, validateRouting: () => true, defaultAgent: 'codex', maxActiveTasks: 3, maxRetriesPerNode: 2, countWaitingAsActive: true };
    const plans = path.join(workspace, '.mesh', 'plans'); const input = path.join(plans, 'sample.plan.yaml');
    fs.writeFileSync(path.join(external, 'sample.plan.yaml'), 'outside');
    fs.symlinkSync(external, plans, process.platform === 'win32' ? 'junction' : 'dir');
    assert.throws(() => importPlan(input, options), PlanImportError);
    fs.unlinkSync(plans); fs.mkdirSync(plans);
    assert.throws(() => importPlan(input, options), (error: unknown) => error instanceof PlanImportError && error.code === 'SOURCE_NOT_FOUND' && error.field === 'source');
    const linkRoot = path.join(dir, 'workspace-link'); fs.symlinkSync(workspace, linkRoot, process.platform === 'win32' ? 'junction' : 'dir');
    const valid = 'schema: mesh-plan/v1\nid: sample\ntitle: Test\npm:\n  agent: antigravity\ntasks:\n  - id: first\n    title: Test\n    prompt: Test\n';
    fs.writeFileSync(input, valid);
    const linked = importPlan(path.join(linkRoot, '.mesh', 'plans', 'sample.plan.yaml'), { ...options, workspaceRoot: linkRoot });
    assert.equal(linked.source.path, fs.realpathSync(input)); fs.unlinkSync(input);
    try {
      fs.symlinkSync(path.join(external, 'sample.plan.yaml'), input, 'file');
      assert.throws(() => importPlan(input, options), PlanImportError);
      fs.unlinkSync(input);
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== 'EPERM') throw error;
      t.diagnostic('File symlink test unavailable: Windows denied symlink creation');
    }
    fs.writeFileSync(input, Buffer.alloc(256 * 1024 + 1));
    assert.throws(() => importPlan(input, options), (error: unknown) => error instanceof PlanImportError && error.code === 'SIZE_LIMIT');
  } finally { fs.rmSync(dir, { recursive: true, force: true }); }
});

test('plan import separates default concurrency from its upper bound while preserving legacy options', () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-plan-watermark-'));
  try {
    const input = path.join(dir, '.mesh', 'plans', 'watermark.plan.yaml');
    fs.mkdirSync(path.dirname(input), { recursive: true });
    const yaml = 'schema: mesh-plan/v1\nid: watermark\ntitle: Watermark\npm:\n  agent: antigravity\ntasks:\n  - id: first\n    title: First\n    prompt: Work\n';
    const options: PlanImportOptions = { workspaceRoot: dir, workspaceId: 'workspace', resolveTarget: () => 'refs/heads/master', validateAgent: () => true, validateTemplate: () => true, validateRouting: () => true, defaultAgent: 'codex', maxActiveTasks: 6, defaultMaxActiveTasks: 2, maxRetriesPerNode: 2, countWaitingAsActive: true };
    fs.writeFileSync(input, yaml);
    assert.equal(importPlan(input, options).policy.maxActiveTasks, 2);
    assert.equal(importPlan(input, { ...options, defaultMaxActiveTasks: undefined }).policy.maxActiveTasks, 6);
    fs.writeFileSync(input, yaml.replace('tasks:\n', 'policy:\n  maxActiveTasks: 5\ntasks:\n'));
    assert.equal(importPlan(input, options).policy.maxActiveTasks, 5);
    fs.writeFileSync(input, yaml.replace('tasks:\n', 'policy:\n  maxActiveTasks: 7\ntasks:\n'));
    assert.throws(() => importPlan(input, options), /Expected integer between 1 and 6/);
    fs.writeFileSync(input, yaml);
    assert.throws(() => importPlan(input, { ...options, defaultMaxActiveTasks: 7 }), /Expected integer between 1 and 6/);
  } finally { fs.rmSync(dir, { recursive: true, force: true }); }
});
