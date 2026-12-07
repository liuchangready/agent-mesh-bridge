'use strict';

const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { generateKeyPairSync, sign } = require('node:crypto');
const { isolatedPlanPmEnvironment } = require('../out/bridge/autonomous-runner');
const { codexPmArgumentPrefix, codexPmArgumentTail, measureCodexPmInstallation } = require('../out/bridge/planning/codex-pm-preflight');
const { readMcpBuild } = require('../out/bridge/standalone-mcp-status');

const json = file => JSON.parse(fs.readFileSync(file,'utf8').replace(/^\uFEFF/,''));
const root = fs.realpathSync(process.argv[2]);
const phase = process.argv[3];
const authorizationFile = fs.realpathSync(process.argv[4]);
assert.ok(process.platform === 'win32' && ['initial','resume'].includes(phase),
  'Usage: authorize-pm-windows-native.cjs <evidence> initial|resume <independent host authorization JSON>');
const kit = path.join(root,'sealed-kit');
const output = fs.realpathSync(path.join(root,'guest-evidence'));
const trust = fs.realpathSync(path.join(root,'host-trust'));
assert.equal(path.relative(root, output),'guest-evidence');
assert.equal(path.relative(root, trust),'host-trust');
const proximity = path.relative(output,authorizationFile);
assert.ok(path.isAbsolute(proximity) || proximity === '..' || proximity.startsWith('..'+path.sep),
  'The host authorization must be outside the guest-writable mapping');

const metadata = path.join(kit,'configuration.json');
const config = json(metadata);
const seal = json(path.join(root,'signed-build.json'));
assert.equal(seal.mode,'native');
assert.equal(config.nativeRuntime,'runtime/native');
assert.equal(config.executablePath,'runtime/native/codex.exe');
const build = readMcpBuild(path.join(kit,config.bridgeRoot)).fingerprint;
const installationDigest = measureCodexPmInstallation({metadata,executable:path.join(kit,config.executablePath),
  node:path.join(kit,config.nodePath),bridgeRoot:path.join(kit,config.bridgeRoot),nativeRuntime:path.join(kit,config.nativeRuntime)});
assert.equal(installationDigest,seal.installationDigest);
assert.equal(build,seal.build);
const authorization = json(authorizationFile);
assert.equal(authorization.nativeRunId,config.nativeRunId);
assert.equal(authorization.installationDigest,installationDigest);
assert.equal(authorization.account,'verified-disposable-test');
assert.equal(authorization.policy,'verified-restricted');
assert.ok(typeof authorization.evidence === 'string' && authorization.evidence.trim(), 'Record the independent policy and test-account evidence');
const login = json(path.join(output,'native-login-check.json'));
assert.equal(login.nativeRunId,config.nativeRunId);
assert.equal(login.installationDigest,installationDigest);
assert.equal(login.identity,seal.guestIdentity);
assert.equal(login.loggedIn,true);
assert.match(login.guest,/^[a-zA-Z0-9-]+$/);

let session;
if (phase === 'resume') {
  const first = json(path.join(output,'native-initial.json'));
  assert.equal(first.nativeRunId,config.nativeRunId);
  assert.equal(first.installationDigest,installationDigest);
  assert.equal(first.guest,login.guest);
  assert.equal(first.phase,'initial');
  assert.equal(first.status,'PASS');
  assert.equal(first.entry,'PlanPmService.chat');
  assert.equal(first.starts,1);
  assert.equal(first.samePlanRead,true);
  assert.equal(first.receipt?.result,'exited');
  assert.match(first.sessionId,/^[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$/i);
  session = first.sessionId;
}
const guest = file => path.win32.join('C:\\MeshPmKit',file);
const state = file => path.win32.join(config.stateRoot,file);
const paths = {node:guest(config.nodePath), launcher:guest(config.launcherPath), moduleGuard:guest(config.moduleGuard),
  profile:state(config.profile),scratch:state(config.scratch),inlineConfig:true};
const env = isolatedPlanPmEnvironment({HOME:paths.profile,USERPROFILE:paths.profile,CODEX_HOME:state(config.codexHome),
  TEMP:paths.scratch,TMP:paths.scratch,MESH_PLAN_PM:'1',MESH_PLAN_ID:config.planId});
env.SystemRoot = seal.priorReadOnlyProbe.systemRoot;
env.WINDIR = seal.priorReadOnlyProbe.systemRoot;
const declaration = {
  version:'mesh-pm-host-attestation/v2',
  claims:{identity:login.identity,policy:'verified-restricted',authentication:'verified-test',installation:'protected',
    isolation:'windows-sandbox-readonly'},
  launch:{planId:config.planId,purpose:phase,executable:guest(config.executablePath),
    args:[...codexPmArgumentPrefix(paths,config.planId),...(session?['resume',session]:[]),...codexPmArgumentTail(true)],
    env,cwd:state(config.bridgeHome+'/plans/'+config.planId),launcher:paths.launcher,build,identity:login.identity,
    installationDigest,moduleGuard:paths.moduleGuard},
};
const key = generateKeyPairSync('ed25519');
const bytes = Buffer.from(JSON.stringify(declaration));
fs.writeFileSync(path.join(trust,'native-'+phase+'.json'),JSON.stringify({
  nativeRunId:config.nativeRunId,guest:login.guest,publicKeyPem:key.publicKey.export({type:'spki',format:'pem'}).toString(),
  cases:{[phase]:{payload:bytes.toString('base64'),signature:sign(null,bytes,key.privateKey).toString('base64')}},
},null,2)+'\n',{flag:'wx'});
console.log('Signed WP17 '+phase+' turn for the registered guest.');
