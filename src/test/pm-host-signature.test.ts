import { test } from 'node:test';
import * as assert from 'node:assert/strict';
import { generateKeyPairSync, sign } from 'crypto';
import { verifyPmHostSignature, verifyPmHostDeclaration } from '../bridge/planning/pm-host-signature';

test('host signature rejects modified bytes and a different trust root', () => {
  const key = generateKeyPairSync('ed25519');
  const other = generateKeyPairSync('ed25519');
  const publicPem = key.publicKey.export({ type: 'spki', format: 'pem' }).toString();
  const otherPem = other.publicKey.export({ type: 'spki', format: 'pem' }).toString();
  const payload = Buffer.from('{"planId":"fixture"}');
  const signature = sign(null, payload, key.privateKey);
  assert.doesNotThrow(() => verifyPmHostSignature(publicPem, payload, signature));
  assert.throws(() => verifyPmHostSignature(publicPem, Buffer.from('{"planId":"other"}'), signature));
  assert.throws(() => verifyPmHostSignature(otherPem, payload, signature));
  assert.throws(() => verifyPmHostSignature('', payload, signature));
});

test('signed host declaration binds the actual launch and rejects a signed wrong plan', () => {
  const key = generateKeyPairSync('ed25519');
  const publicPem = key.publicKey.export({ type: 'spki', format: 'pem' }).toString();
  const facts = { planId: 'plan-a', purpose: 'initial' as const, executable: '/fixture/codex', args: ['exec'], env: { HOME: '/fixture' }, cwd: '/fixture/plan', launcher: '/fixture/mcp', build: 'build-digest', identity: 'test-identity', installationDigest: 'a'.repeat(64), moduleGuard: '/fixture/guard.cjs' };
  const declaration = { version: 'mesh-pm-host-attestation/v2', claims: { identity: facts.identity, policy: 'verified-restricted', authentication: 'verified-test', installation: 'protected', isolation: 'windows-sandbox-readonly' }, launch: facts };
  const check = (value: unknown) => { const bytes = Buffer.from(JSON.stringify(value)); verifyPmHostDeclaration(publicPem, bytes, sign(null, bytes, key.privateKey), facts); };
  assert.doesNotThrow(() => check(declaration));
  assert.throws(() => check({ ...declaration, launch: { ...facts, planId: 'plan-b' } }), /conflicts/);
  assert.throws(() => check({ ...declaration, launch: { ...facts, installationDigest: 'b'.repeat(64) } }), /conflicts/);
  assert.throws(() => check({ ...declaration, launch: { ...facts, moduleGuard: '/fixture/other.cjs' } }), /conflicts/);
  assert.throws(() => check({ ...declaration, version: 'mesh-pm-host-attestation/v1' }), /evidence is invalid/);
});
