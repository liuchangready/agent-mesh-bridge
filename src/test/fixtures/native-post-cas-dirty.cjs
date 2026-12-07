const fs = require('node:fs');
const path = require('node:path');
const assert = require('node:assert/strict');
const {setTimeout:delay} = require('node:timers/promises');
const {setupFixture,createThread} = require('../../../out/test/unified-execution-fixture.js');
const {git,initMultiStashRepo,thread:makeGitThread} = require('../../../out/test/git-worktree-fixture.js');
const {commitTaskChanges,createTaskWorktree,resolveGitRepository} = require('../../../out/bridge/git-worktree.js');
const {ReworkController} = require('../../../out/bridge/rework-controller.js');
const {probeProcessIdentity} = require('../../../out/bridge/platform.js');
const {meshTargetMergeLockPath, meshRepositoryMergeLockPath, verifyScopedRepositoryOwnerExitReceipt, resolveGitMergeLockIdentity} = require('../../../out/bridge/mesh-file-lock.js');
const read = file => JSON.parse(fs.readFileSync(file,'utf8'));
async function waitFor(check,ms) {
  const deadline = Date.now() + ms;
  let found;
  while (!(found = check()) && Date.now() < deadline) await delay(50);
  return found;
}
const shellQuote = value => "'" + value.replaceAll('\\','/').replaceAll("'", "'\\''") + "'";
(async () => {
  const fixture = await setupFixture();
  fixture.enableSplitMergeProtocol();
  const root = fixture.dir;
  const repo = path.join(root,'repo');
  const id = 'thread_round13_native_worker_exit_after_cas';
  const barrier = path.join(root,'git-cas-committed');
  const gate = path.join(root,'release-git-cas-hook');
  const txnPath = path.join(root,'merge-transactions',id+'.json');
  let rework;
  try {
    initMultiStashRepo(repo);
    const target = resolveGitRepository(repo,root);
    const preMergeHead = git(repo,'rev-parse',target.targetRef);
    const worktree = createTaskWorktree(target,id,root);
    fs.writeFileSync(path.join(worktree.path,'shared.txt'),'A task change\nmiddle\nbeta\n');
    worktree.headCommit = commitTaskChanges(worktree,'approved test change');
    const callerFile = path.join(repo,'caller-dirty.txt');
    fs.writeFileSync(callerFile,'recoverable caller edit\n');
    const hooks = path.join(repo,'.git','hooks');
    fs.mkdirSync(hooks,{recursive:true});
    const hook = [
      '#!/bin/sh',
      '[ "$1" = committed ] || exit 0',
      'while read old new ref; do',
      '  if [ "$ref" = '+shellQuote(target.targetRef)+' ] && [ "$new" != '+shellQuote(preMergeHead)+' ]; then',
      '    printf "%s" "$new" > '+shellQuote(barrier),
      '    while [ ! -f '+shellQuote(gate)+' ]; do sleep .05; done',
      '  fi',
      'done'
    ].join('\n') + '\n';
    fs.writeFileSync(path.join(hooks,'reference-transaction'),hook);
    const thread = makeGitThread(id,worktree);
    thread.execution = createThread(id,'merge').execution;
    thread.status = 'queued';
    thread.queuePhase = 'merge';
    thread.artifactDir = path.join(root,'task-artifacts',id);
    fixture.store.upsertTask(thread);
    rework = new ReworkController(fixture.store,fixture.callbackManager);
    assert.equal((await rework.mergeApproved(id)).status,'blocked');
    assert.ok(await waitFor(()=>fs.existsSync(barrier)&&fs.statSync(barrier).size>=40,70000),'real Git reference transaction reached the post-CAS barrier');
    const { commonDir } = resolveGitMergeLockIdentity(repo, target.commonDir, root);
    const repositoryLockPath = meshRepositoryMergeLockPath(root, commonDir);
    const repositoryOwnerFile = repositoryLockPath + '.owner.json';
    const originalRepositoryOwner = read(repositoryOwnerFile);
    const lockPath = meshTargetMergeLockPath(root, commonDir, target.targetRef);
    const native = read(lockPath + '.native-host.json');
    const bound = fs.readFileSync(native.launchers[0].prefix+'.child-bound','utf8').trim().split(':');
    const pid = Number(bound[0]);
    const birthId = bound[1];
    assert.equal(bound.slice(2).join(':'),native.jobName);
    assert.equal(probeProcessIdentity(pid,birthId),'alive');
    const before = read(txnPath);
    const publicationCount = () => git(repo,'reflog','show','--format=%H',target.targetRef).split(/\r?\n/).filter(sha => sha === before.candidateCommit).length;
    const head = git(repo,'rev-parse',target.targetRef);
    assert.equal(head,before.candidateCommit,'the target CAS has committed');
    assert.equal(fs.existsSync(callerFile),false,'the user edit is still parked in the landing stash at the barrier');
    console.log(JSON.stringify({event:'barrier',phase:before.phase,head,stashToken:before.stashToken,stashPending:before.stashCleanupPending??false,workerPid:pid,root}));
    process.kill(pid,'SIGKILL');
    assert.equal(await waitFor(()=>probeProcessIdentity(pid,birthId)==='exited',6000),true,'the exact fixture worker exited before releasing the Git hook');
    fs.writeFileSync(gate,'worker exit observed');
    await fixture.controller.waitForActiveExecutions(25000);
    assert.ok(await waitFor(() => {
      const current = fixture.store.reloadTask(id);
      const tx = read(txnPath);
      return current?.status === 'reviewing' && !current.execution?.run && tx.phase === 'stash_created' ? current : undefined;
    },25000),'the interrupted post-CAS transaction reached a durable retryable state');
    const latest = fixture.store.reloadTask(id);
    const after = read(txnPath);
    const proof = read(native.receiptPath);
    console.log(JSON.stringify({event:'settled',taskStatus:latest?.status,run:latest?.execution?.run?.id,integration:latest?.worktree?.integration?.phase,transactionPhase:after.phase,
      landedCandidate:git(repo,'rev-parse',target.targetRef),callerFilePresent:fs.existsSync(callerFile),stash:git(repo,'stash','list','--format=%gs'),
      exactRelease:proof.releaseProof?.subtreeExitConfirmed??false,outcome:latest?.execution?.lastOutcome?.code}));
    assert.ok(latest?.status !== 'completed' || (after.phase==='ledger_written'&&fs.existsSync(callerFile)),
      'completed cannot be published when the worker exited with an unfinished post-CAS transaction and the caller edit remains stashed');
    assert.equal(latest?.status,'reviewing','an unsettled landed transaction must remain retryable');
    assert.equal(latest?.worktree?.integration?.stashRecoveryPending,true);
    const releasedRepositoryOwner = read(repositoryOwnerFile);
    assert.equal(releasedRepositoryOwner.token, originalRepositoryOwner.token, 'the original repository lease was released');
    assert.equal(releasedRepositoryOwner.releaseRequested, true);
    assert.ok(releasedRepositoryOwner.guardianSealDecision, 'the original protected trees were sealed');
    assert.deepEqual(verifyScopedRepositoryOwnerExitReceipt(releasedRepositoryOwner, repositoryLockPath, { kind: 'repository', commonDir }),
      { confirmed: true }, 'the original repository receipt verifies before recovery admission');
    const retry = await rework.mergeApproved(id);
    console.log(JSON.stringify({event:'retry-result',retry}));
    const durableRecovery = await waitFor(() => {
      const current = fixture.store.reloadTask(id);
      const tx = read(txnPath);
      if (current?.status === 'completed' && !current.execution?.run && tx.phase === 'ledger_written') return { current, tx };
    },90000);
    assert.ok(durableRecovery,'the matching retry run reached completed with a durable ledger_written transaction');
    const recovered = durableRecovery.current;
    assert.equal(recovered?.status,'completed');
    assert.equal(read(txnPath).phase,'ledger_written');
    assert.equal(git(repo,'rev-parse',target.targetRef),before.candidateCommit,'recovery must not republish the target ref');
    assert.equal(fs.readFileSync(callerFile,'utf8'),'recoverable caller edit\n','recovery restores the user edit');
    assert.equal(publicationCount(),1,'Git reflog records exactly one target ref publication');
    assert.equal(recovered?.worktree?.integration?.error,undefined,'recovery clears the pending error');
    console.log(JSON.stringify({event:'recovered',status:recovered?.status,phase:read(txnPath).phase,targetRefUpdates:publicationCount(),callerFilePresent:fs.existsSync(callerFile)}));
  } finally {
    if (!fs.existsSync(gate)) fs.writeFileSync(gate,'fixture cleanup');
    rework?.dispose();
    await fixture.cleanup();
  }
})().catch(error=>{ console.error(error); process.exitCode=1; });
