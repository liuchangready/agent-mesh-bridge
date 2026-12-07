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
  const id = 'thread_round16_worker_exit_clean_checkout';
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
    const checkoutBefore = fs.readFileSync(path.join(repo,'shared.txt'),'utf8');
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
    const head = git(repo,'rev-parse',target.targetRef);
    assert.equal(head,before.candidateCommit,'the target CAS has committed');
    assert.equal(fs.existsSync(callerFile),false,'the user edit is still parked in the landing stash at the barrier');
    console.log(JSON.stringify({event:'barrier',phase:before.phase,head,stashToken:before.stashToken,stashPending:before.stashCleanupPending??false,workerPid:pid,root}));
    process.kill(pid,'SIGKILL');
    assert.equal(await waitFor(()=>probeProcessIdentity(pid,birthId)==='exited',6000),true,'the exact fixture worker exited before releasing the Git hook');
    fs.writeFileSync(gate,'worker exit observed');
    await fixture.controller.waitForActiveExecutions(25000);
    const latest = await waitFor(() => {
      const durable=fixture.store.reloadTask(id);
      if (!durable?.execution?.run && ['reviewing','failed','completed'].includes(durable?.status)) return durable;
    },12000) || fixture.store.reloadTask(id);
    const after = read(txnPath);
    const proof = read(native.receiptPath);
    console.log(JSON.stringify({event:'settled',taskStatus:latest?.status,run:latest?.execution?.run?.id,integration:latest?.worktree?.integration?.phase,transactionPhase:after.phase,
      landedCandidate:git(repo,'rev-parse',target.targetRef),callerFilePresent:fs.existsSync(callerFile),stash:git(repo,'stash','list','--format=%gs'),
      exactRelease:proof.releaseProof?.subtreeExitConfirmed??false,outcome:latest?.execution?.lastOutcome?.code}));
    const checkoutAfter=fs.readFileSync(path.join(repo,'shared.txt'),'utf8');
    const targetFile=git(repo,'show',target.targetRef+':shared.txt');
    console.log(JSON.stringify({event:'checkout',taskStatus:latest?.status,transactionPhase:after.phase,
      checkoutBefore:checkoutBefore.trim(),checkoutAfter:checkoutAfter.trim(),targetContents:targetFile.trim(),head:git(repo,'rev-parse',target.targetRef)}));
    assert.ok(latest?.status !== 'completed' || checkoutAfter.trim() === targetFile.trim(),
      'cannot report completed while a clean checked-out delivery branch has yet to be synchronized after the CAS');
    assert.equal(latest?.status,'reviewing');
    assert.equal(latest?.worktree?.integration?.landingRecoveryPending,true);
    assert.equal(latest?.execution?.run,undefined);
    const originalApproved = latest.worktree.approvedCommit;
    const originalStatus = latest.status;
    const pendingTx = JSON.stringify(read(txnPath));
    await assert.rejects(() => rework.approveTask({threadId:id, remarks:'must not replace landed candidate'}), /landed merge transaction.*pending recovery/i);
    await assert.rejects(() => rework.requestRework({threadId:id, feedback:'must not rework landed candidate'}), /landed merge transaction.*pending recovery/i);
    const afterRejectedControls = fixture.store.reloadTask(id);
    assert.equal(afterRejectedControls.worktree.approvedCommit,originalApproved);
    assert.equal(afterRejectedControls.status,originalStatus);
    assert.equal(JSON.stringify(read(txnPath)),pendingTx);
    const listPublications = () => git(repo,'reflog','show','--format=%H',target.targetRef).split(/\r?\n/).filter(sha => sha===after.candidateCommit).length;
    const priorPublications=listPublications();
    assert.equal(priorPublications,1);
    const releasedRepositoryOwner = read(repositoryOwnerFile);
    assert.equal(releasedRepositoryOwner.token, originalRepositoryOwner.token, 'the original repository lease was released');
    assert.equal(releasedRepositoryOwner.releaseRequested, true);
    assert.ok(releasedRepositoryOwner.guardianSealDecision, 'the original protected trees were sealed');
    assert.deepEqual(verifyScopedRepositoryOwnerExitReceipt(releasedRepositoryOwner, repositoryLockPath, { kind: 'repository', commonDir }),
      { confirmed: true }, 'the original repository receipt verifies before recovery admission');
    const admission=await rework.mergeApproved(id);
    console.log(JSON.stringify({event:'retry',admission}));
    const retry=await waitFor(()=>{
      const current=fixture.store.reloadTask(id);
      if (!current?.execution?.run && (current?.status==='completed' || current?.status==='failed' || current?.status==='reviewing')) {
        const txn=read(txnPath);
        if (txn.phase==='ledger_written' || current.status==='failed' || current.execution.lastOutcome?.code!=='LANDING_RECOVERY_PENDING') return {current,txn};
      }
    },90000);
    const current=retry?.current||fixture.store.reloadTask(id);
    const finalTxn=retry?.txn||read(txnPath);
    const published=listPublications();
    console.log(JSON.stringify({event:'retry-result',taskStatus:current?.status,run:current?.execution?.run?.id,transactionPhase:finalTxn.phase,
      checkoutContents:fs.readFileSync(path.join(repo,'shared.txt'),'utf8').trim(),targetContents:targetFile.trim(),
      indexContents:git(repo,'show',':shared.txt').trim(),targetPublications:published,priorPublications,
      sameWorktree:current?.worktree?.path===worktree.path,landingRecoveryPending:current?.worktree?.integration?.landingRecoveryPending,
      error:current?.worktree?.integration?.error,lastOutcome:current?.execution?.lastOutcome?.code}));
    assert.ok(retry,'the clean checkout recovery attempt reached a durable terminal status');
    assert.equal(current.status,'completed');
    assert.equal(finalTxn.phase,'ledger_written');
    assert.equal(current.worktree?.path,worktree.path);
    assert.equal(current.worktree?.integration?.landingRecoveryPending,false);
    const normalizeEol = value => value.replace(/\r\n/g,'\n');
    assert.equal(normalizeEol(fs.readFileSync(path.join(repo,'shared.txt'),'utf8').trim()),targetFile.trim());
    assert.equal(git(repo,'show',':shared.txt').trim(),targetFile.trim());
    assert.equal(published,priorPublications);
    assert.equal(current.worktree?.integration?.error,undefined,'successful recovery clears the old pending error');
  } finally {
    if (!fs.existsSync(gate)) fs.writeFileSync(gate,'fixture cleanup');
    rework?.dispose();
    await fixture.cleanup();
  }
})().catch(error=>{ console.error(error); process.exitCode=1; });
