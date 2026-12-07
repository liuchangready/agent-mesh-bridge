'use strict';

const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { createHash, generateKeyPairSync, randomUUID, sign } = require('node:crypto');
const { spawnSync } = require('node:child_process');
const { readMcpBuild } = require('../out/bridge/standalone-mcp-status');
const { codexPmArgumentPrefix, codexPmArgumentTail, measureCodexPmInstallation } = require('../out/bridge/planning/codex-pm-preflight');
const { windowsPowerShell } = require('../out/bridge/windows-process-helper');
const source = path.resolve(__dirname, '..');
const evidence = fs.realpathSync(process.argv[2]);
const nodeSource = fs.realpathSync(process.argv[3]);
const kit = path.join(evidence, 'sealed-kit');
const trust = path.join(evidence, 'host-trust');
const guestOutput = path.join(evidence, 'guest-evidence');
const guest = 'C:\\MeshPmKit';
const native = process.argv[5] === '--native';
assert.ok(native ? process.argv.length === 8 : process.argv.length === 5,
  'Usage: prepare-pm-windows-sandbox.cjs <evidence> <node.exe> <node-sha256> [--native <Codex runtime directory> <pinned SHA-256 JSON>]');
const guestState = native ? 'C:\\MeshPmGuestState' : 'C:\\MeshPmResults\\state';
const planId = 'plan_20261204_195000_5aef1001';
const session = '15a4b75e-1455-44a2-bd17-80d20c097794';
const guestUser = 'WDAGUtilityAccount';
const config = {
  schema:'mesh-plan-pm-local-candidate/v2',agent:'codex',planId,stateRoot:guestState,
  bridgeRoot:'bridge',nodePath:'runtime/node.exe',executablePath:native?'runtime/native/codex.exe':'runtime/codex.exe',
  launcherPath:'bridge/bin/agent-bridge-mcp.cjs',moduleGuard:'bridge/bin/agent-bridge-pm-module-guard.cjs',
  profile:'profile',codexHome:'profile/codex',scratch:'tmp',bridgeHome:'profile/.agent-mesh-bridge',
  policy:{sandbox:'read-only',approvals:'never',windowsSandbox:'unelevated',credentialStore:'file'},
  ...(native ? {nativeRuntime:'runtime/native',nativeRunId:randomUUID()} : {}),
};
const locate = file => path.join(kit,file);
const guestPath = file => path.win32.join(guest,file);
const json = (file, value) => fs.writeFileSync(file,JSON.stringify(value,null,2)+'\n',{flag:'wx'});
const digest = file => createHash('sha256').update(fs.readFileSync(file)).digest('hex');
const statePath = file => path.win32.join(guestState,file);

assert.equal(process.platform,'win32');
for (const dir of [kit,trust,guestOutput]) fs.mkdirSync(dir);
for (const folder of ['runtime','bridge/bin','bridge/out','evidence']) {
  fs.mkdirSync(locate(folder),{recursive:true});
}
const stateFolders = [config.codexHome,config.scratch,config.bridgeHome+'/plans/'+planId];
if (!native) {
  for (const folder of stateFolders) fs.mkdirSync(path.join(guestOutput,'state',folder),{recursive:true});
}
const smoke=JSON.parse(fs.readFileSync(path.join(evidence,'smoke-output-2','smoke.json'),'utf8'));
assert.equal(smoke.writeDenied,true,'Independent Sandbox smoke must enforce read-only mapping');
assert.equal(smoke.unchanged,true);
assert.equal(smoke.user,guestUser);
assert.equal(smoke.hostPathAbsent,true);
assert.equal(smoke.systemRoot,'C:\\Windows');
const expectedNode=process.argv[4];
assert.match(expectedNode || '', /^[a-f0-9]{64}$/, 'Supply the previously verified Node SHA-256.');
assert.equal(digest(nodeSource),expectedNode,'Fixture Node differs from prior verified binary');
fs.copyFileSync(nodeSource,locate(config.nodePath),fs.constants.COPYFILE_EXCL);
for (const file of ['package.json','bin/agent-bridge-mcp.cjs','bin/agent-bridge-pm-module-guard.cjs','bin/agent-bridge-windows-job.exe','out/extension.js']) {
  fs.copyFileSync(path.join(source,file),locate('bridge/'+file),fs.constants.COPYFILE_EXCL);
}
fs.cpSync(path.join(source,'out','bridge'),locate('bridge/out/bridge'),{recursive:true,errorOnExist:true,force:false});
fs.copyFileSync(path.join(__dirname,'plan-pm-windows-host.cjs'),locate('bridge/bin/plan-pm-windows-host.cjs'),fs.constants.COPYFILE_EXCL);
if (native) {
  const runtime = fs.realpathSync(process.argv[6]);
  const expected = JSON.parse(fs.readFileSync(process.argv[7],'utf8').replace(/^\uFEFF/,''));
  const signed = ['codex.exe','codex-code-mode-host.exe','codex-command-runner.exe','codex-windows-sandbox-setup.exe'];
  const names = [...signed,'codex-package.json','rg.exe'];
  assert.deepEqual(Object.keys(expected).sort(), [...names].sort(), 'Pin every native runtime file');
  fs.mkdirSync(locate(config.nativeRuntime));
  for (const name of names) {
    const from = path.join(runtime,name);
    const to = locate(config.nativeRuntime+'/'+name);
    assert.ok(fs.lstatSync(from).isFile() && fs.realpathSync(from) === from, 'Native runtime file must be a regular file: '+name);
    assert.match(expected[name], /^[a-f0-9]{64}$/);
    assert.equal(digest(from),expected[name],'Native runtime pin mismatch: '+name);
    fs.copyFileSync(from,to,fs.constants.COPYFILE_EXCL);
    assert.equal(digest(to),expected[name],'Native runtime changed while sealing: '+name);
    if (signed.includes(name)) {
      const check = "$s=Get-AuthenticodeSignature -LiteralPath $env:MESH_PM_NATIVE_PIN_FILE; if ($s.Status -ne 'Valid' -or $s.SignerCertificate.GetNameInfo('SimpleName',$false) -ne 'OpenAI OpCo, LLC') { exit 1 }";
      const result = spawnSync(windowsPowerShell,['-NoProfile','-NonInteractive','-Command',check],{
        env:{SystemRoot:process.env.SystemRoot,MESH_PM_NATIVE_PIN_FILE:to}, timeout:20000, windowsHide:true,
      });
      assert.equal(result.status,0,'Valid OpenAI Authenticode signature required: '+name);
    }
  }
  fs.copyFileSync(path.join(__dirname,'plan-pm-windows-native.cjs'),locate('bridge/bin/plan-pm-windows-native.cjs'),fs.constants.COPYFILE_EXCL);
} else {
  fs.copyFileSync(path.join(__dirname,'verify-pm-windows-sandbox.cjs'),locate('bridge/bin/plan-pm-windows-verify.cjs'),fs.constants.COPYFILE_EXCL);
  const csc=path.join(process.env.SystemRoot,'Microsoft.NET','Framework64','v4.0.30319','csc.exe');
  const compiled=spawnSync(csc,['/nologo','/optimize+','/target:exe','/reference:System.Web.Extensions.dll',
    '/out:'+locate(config.executablePath),path.join(__dirname,'plan-pm-windows-test-client.cs')],{encoding:'utf8',timeout:30000,windowsHide:true});
  if(compiled.error || compiled.status!==0) throw new Error(compiled.error?.message || compiled.stdout+' '+compiled.stderr);
}
json(locate('configuration.json'),config);
fs.writeFileSync(locate('sentinel.txt'),'read-only marked package',{flag:'wx'});
const build=readMcpBuild(locate('bridge')).fingerprint;
const installationDigest=measureCodexPmInstallation({executable:locate(config.executablePath),node:locate(config.nodePath),
  metadata:locate('configuration.json'),bridgeRoot:locate('bridge'),
  nativeRuntime:config.nativeRuntime && locate(config.nativeRuntime)});
const files=['configuration.json',config.executablePath,config.nodePath,config.launcherPath,config.moduleGuard,
  'bridge/bin/agent-bridge-windows-job.exe','bridge/out/bridge/autonomous-runner.js'];
json(locate('evidence/pins.json'),{fingerprint:build,sha256:Object.fromEntries(files.map(file=>[file,digest(locate(file))]))});

if (!native) {
const key=generateKeyPairSync('ed25519');
const publicKeyPem=key.publicKey.export({ type:'spki', format:'pem' }).toString();
const prefix=codexPmArgumentPrefix({node:guestPath(config.nodePath), launcher:guestPath(config.launcherPath),
  moduleGuard:guestPath(config.moduleGuard), profile:statePath(config.profile), scratch:statePath(config.scratch), inlineConfig:true},planId);
const facts=(resume, measured)=>({
  planId,purpose:resume?'resume':'initial',executable:guestPath(config.executablePath),args:[
    ...prefix,...(resume?['resume',session]:[]),...codexPmArgumentTail(true),
  ],
  env:{
    CI:'1',NON_INTERACTIVE:'true',FORCE_COLOR:'0',TERM:'dumb',DEBIAN_FRONTEND:'noninteractive',
    HOME:statePath(config.profile),USERPROFILE:statePath(config.profile),CODEX_HOME:statePath(config.codexHome),
    TEMP:statePath(config.scratch),TMP:statePath(config.scratch),SystemRoot:smoke.systemRoot,WINDIR:smoke.systemRoot,
    MESH_PLAN_PM:'1',MESH_PLAN_ID:planId,
  },
  cwd:statePath(config.bridgeHome+'/plans/'+planId),launcher:guestPath(config.launcherPath),build,identity:guestUser,
  installationDigest:measured,moduleGuard:guestPath(config.moduleGuard),
});
function evidenceFor(resume, measured = installationDigest, badSignature = false) {
  const bytes=Buffer.from(JSON.stringify({version:'mesh-pm-host-attestation/v2',claims:{
    identity:guestUser,policy:'verified-restricted',authentication:'verified-test',installation:'protected',isolation:'windows-sandbox-readonly',
  },launch:facts(resume,measured)}));
  const signature=sign(null,bytes,key.privateKey);
  if(badSignature) signature[0]^=1;
  return {payload:bytes.toString('base64'),signature:signature.toString('base64')};
}
json(path.join(trust,'attestations.json'),{publicKeyPem,cases:{
  initial:evidenceFor(false), resume:evidenceFor(true),
  'wrong-signature':evidenceFor(false,installationDigest,true),
  'wrong-installation':evidenceFor(false,(installationDigest[0]==='0'?'1':'0')+installationDigest.slice(1)),
}});
}
const script = (native ? stateFolders.map(folder=>"New-Item -ItemType Directory -Force -Path '"+statePath(folder)+"' | Out-Null") : [
  "$ErrorActionPreference='Continue'",
  "$env:MESH_PM_MODULE_TRACE='C:\\MeshPmResults\\runner-modules.jsonl'",
  "$lines=@(& 'C:\\MeshPmKit\\runtime\\node.exe' --require 'C:\\MeshPmKit\\bridge\\bin\\agent-bridge-pm-module-guard.cjs' 'C:\\MeshPmKit\\bridge\\bin\\plan-pm-windows-verify.cjs' 'C:\\MeshPmResults' 'C:\\MeshPmTrust\\attestations.json' 2>&1)",
  '$status=$LASTEXITCODE',
  "[IO.File]::WriteAllLines('C:\\MeshPmResults\\launch.log',[string[]]@($lines|ForEach-Object{$_.ToString()}))",
  "[IO.File]::WriteAllText('C:\\MeshPmResults\\exit.txt',[string]$status)",
]).join('\n');
const xmlEscape = value => value.replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;');
function map(host, sandbox, readonly) {
  return '<MappedFolder><HostFolder>'+xmlEscape(host)+'</HostFolder><SandboxFolder>'+sandbox+
    '</SandboxFolder><ReadOnly>'+readonly+'</ReadOnly></MappedFolder>';
}
const wsb='<Configuration><VGpu>Disable</VGpu><Networking>'+(native?'Enable':'Disable')+'</Networking><ClipboardRedirection>Disable</ClipboardRedirection><MappedFolders>'+
  map(kit,guest,true)+map(trust,'C:\\MeshPmTrust',true)+map(guestOutput,'C:\\MeshPmResults',false)+
  '</MappedFolders><LogonCommand><Command>powershell.exe -NoProfile -NonInteractive -EncodedCommand '+
  Buffer.from(script,'utf16le').toString('base64')+'</Command></LogonCommand></Configuration>\n';
fs.writeFileSync(path.join(evidence,'acceptance.wsb'),wsb,{flag:'wx'});
json(path.join(evidence,'signed-build.json'),{kit,build,installationDigest,guestIdentity:guestUser,mode:native?'native':'fixture',
  networking:native?'enabled for WP17 test login':'disabled',nativeRunId:config.nativeRunId,
  signer:'ephemeral host key; private key not written or mapped',priorReadOnlyProbe:smoke});
console.log(JSON.stringify({kit,build,installationDigest,guestOutput,trust}));
