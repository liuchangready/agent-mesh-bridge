import { createPublicKey, verify } from 'crypto';

/** Verify bytes supplied by the independent host; this is not an admission decision. */
export function verifyPmHostSignature(publicKeyPem: string, payload: Buffer, signature: Buffer): void {
  let valid = false;
  try {
    const key = createPublicKey(publicKeyPem);
    if (key.asymmetricKeyType !== 'ed25519') throw new Error('Wrong key type');
    valid = signature.length === 64 && verify(null, payload, key, signature);
  } catch { /* invalid, missing, and unsupported keys fail closed */ }
  if (!valid) throw new Error('Plan PM host evidence signature is invalid');
}

/** Verify before parsing, then compare the signed launch to boundary facts. */
export interface PlanPmHostFacts {
  planId: string; purpose: 'initial' | 'resume'; executable: string; args: string[];
  env: Record<string, string>; cwd: string; launcher: string; build: string; identity: string;
  installationDigest: string; moduleGuard: string;
}

export function verifyPmHostDeclaration(publicKeyPem: string, payload: Buffer, signature: Buffer, facts: PlanPmHostFacts): void {
  verifyPmHostSignature(publicKeyPem, payload, signature);
  let value: any;
  try { value = JSON.parse(payload.toString('utf8')); } catch { throw new Error('Invalid Plan PM host declaration'); }
  if (!value || value.version !== 'mesh-pm-host-attestation/v2' || !value.claims ||
      value.claims.identity !== facts.identity || !facts.identity || value.claims.policy !== 'verified-restricted' ||
      value.claims.authentication !== 'verified-test' || value.claims.installation !== 'protected' ||
      value.claims.isolation !== 'windows-sandbox-readonly') {
    throw new Error('Plan PM host identity, policy, authentication, or installation evidence is invalid');
  }
  const signed = value.launch;
  if (!signed || signed.planId !== facts.planId || signed.purpose !== facts.purpose || signed.executable !== facts.executable ||
      signed.cwd !== facts.cwd || signed.launcher !== facts.launcher || signed.build !== facts.build ||
      signed.installationDigest !== facts.installationDigest || !/^[a-f0-9]{64}$/.test(facts.installationDigest) ||
      signed.moduleGuard !== facts.moduleGuard || !facts.moduleGuard ||
      JSON.stringify(signed.args) !== JSON.stringify(facts.args)) throw new Error('Plan PM host launch evidence conflicts');
  const entries = (o: Record<string, string>) => Object.entries(o).sort(([a], [b]) => a.localeCompare(b));
  if (!signed.env || typeof signed.env !== 'object' || Array.isArray(signed.env) ||
      JSON.stringify(entries(signed.env)) !== JSON.stringify(entries(facts.env))) throw new Error('Plan PM host environment evidence conflicts');
}
