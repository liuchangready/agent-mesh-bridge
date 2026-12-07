import { test } from 'node:test';
import * as assert from 'node:assert/strict';
import { PmLinuxBoundaryEvidence, validatePmLinuxBoundary } from '../bridge/planning/pm-linux-boundary';

test('Linux PM trust inputs require unprivileged read-only mounts at every ancestor', () => {
  const root = '1 0 8:1 / / ro,relatime - ext4 /dev/root ro';
  const safe: PmLinuxBoundaryEvidence = { platform: 'linux', arch: 'x64', uid: 1000, effectiveCapabilities: '0000000000000000', mountInfo: root, protectedPaths: ['/opt/bridge/bin/launcher', '/etc'] };
  assert.doesNotThrow(() => validatePmLinuxBoundary(safe));
  assert.throws(() => validatePmLinuxBoundary({ ...safe, uid: 0 }), /unprivileged/);
  assert.throws(() => validatePmLinuxBoundary({ ...safe, effectiveCapabilities: '200000' }), /capabilities/);
  assert.throws(() => validatePmLinuxBoundary({ ...safe, mountInfo: root.replace('ro,relatime', 'rw,relatime') }), /read-only root/);
  assert.throws(() => validatePmLinuxBoundary({ ...safe, mountInfo: root + '\n2 1 8:2 / /opt/bridge rw,relatime - ext4 /dev/other rw' }), /writable or unknown mount/);
  assert.throws(() => validatePmLinuxBoundary({ ...safe, mountInfo: root + '\n2 1 8:1 / /mnt/alias rw,relatime - ext4 /dev/root rw' }), /writable mount alias/);
  assert.throws(() => validatePmLinuxBoundary({ ...safe, mountInfo: 'malformed' }), /mount evidence/);
});
