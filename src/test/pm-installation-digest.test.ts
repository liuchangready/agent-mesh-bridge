import { test } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { measurePmInstallation } from '../bridge/planning/pm-installation-digest';

test('installation measurement changes when Node, helper, or a dependency changes', () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'pm-installation-'));
  try {
    const node = path.join(dir, 'node'); const helper = path.join(dir, 'helper'); const deps = path.join(dir, 'deps');
    fs.mkdirSync(deps); fs.writeFileSync(node, 'node'); fs.writeFileSync(helper, 'helper'); fs.writeFileSync(path.join(deps, 'module.js'), 'module');
    const measure = () => measurePmInstallation({ node, helper }, { deps });
    const initial = measure();
    for (const file of [node, helper, path.join(deps, 'module.js')]) {
      const original = fs.readFileSync(file); fs.appendFileSync(file, 'changed'); assert.notEqual(measure(), initial); fs.writeFileSync(file, original);
    }
    assert.equal(measure(), initial);
  } finally { fs.rmSync(dir, { recursive: true, force: true }); }
});

test('installation measurement rejects redirected parent directories', () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'pm-installation-link-'));
  try {
    const target = path.join(dir, 'target'); const link = path.join(dir, 'alias');
    fs.mkdirSync(target); fs.writeFileSync(path.join(target, 'node'), 'node');
    fs.symlinkSync(target, link, process.platform === 'win32' ? 'junction' : 'dir');
    assert.throws(() => measurePmInstallation({ node: path.join(link, 'node') }, {}), /symbolic link or junction/);
    assert.throws(() => measurePmInstallation({}, { deps: link }), /symbolic link or junction/);
  } finally { fs.rmSync(dir, { recursive: true, force: true }); }
});
