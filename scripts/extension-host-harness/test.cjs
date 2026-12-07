'use strict';

const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vscode = require('vscode');

exports.run = async () => {
  const extensionId = process.env.MESH_SMOKE_EXTENSION_ID;
  const expectedVersion = process.env.MESH_SMOKE_EXPECTED_VERSION;
  const extensionsDir = path.resolve(process.env.MESH_SMOKE_EXTENSIONS_DIR);
  const extension = vscode.extensions.getExtension(extensionId);

  assert.ok(extension, `VSIX extension ${extensionId} was not found in the Extension Host`);
  assert.ok(
    extension.packageJSON.activationEvents?.includes('onStartupFinished'),
    'installed extension no longer activates after startup',
  );
  if (!extension.isActive) await extension.activate();
  assert.equal(extension.isActive, true, 'installed extension failed to activate in the Extension Host');
  assert.equal(extension.packageJSON.version, expectedVersion, 'loaded VSIX version does not match package.json');

  const relativeExtensionPath = path.relative(extensionsDir, path.resolve(extension.extensionPath));
  assert.ok(
    relativeExtensionPath && !relativeExtensionPath.startsWith('..') && !path.isAbsolute(relativeExtensionPath),
    `Extension loaded outside the isolated extensions directory: ${extension.extensionPath}`,
  );
  assert.ok(fs.existsSync(path.join(extension.extensionPath, 'out', 'extension.js')));

  const activityBar = extension.packageJSON.contributes?.viewsContainers?.activitybar || [];
  assert.ok(
    activityBar.some((container) => container.id === 'agent-mesh-bridge-container'),
    'Agent Mesh Bridge activity bar container is missing from the installed VSIX',
  );
  const views = extension.packageJSON.contributes?.views?.['agent-mesh-bridge-container'] || [];
  for (const viewId of ['agent-mesh-bridge.agent-nodes', 'agent-mesh-bridge.active-tasks']) {
    assert.ok(views.some((view) => view.id === viewId), `Expected contributed view is missing: ${viewId}`);
  }

  const commands = new Set(await vscode.commands.getCommands(true));
  for (const command of [
    'agent-mesh-bridge.openPlan',
    'agent-mesh-bridge.importPlan',
    'agent-mesh-bridge.openTaskDetail',
    'agent-mesh-bridge.refreshAgentStatus',
    'agent-mesh-bridge.refreshTasks',
    'agent-mesh-bridge.syncMcpConfig',
    'agent-mesh-bridge.showStandaloneMcpStatus',
  ]) {
    assert.ok(commands.has(command), `Expected command was not registered: ${command}`);
  }


  // The store is under this smoke test's isolated profile. No production state is used.
  const { PlanStore } = require(path.join(extension.extensionPath, 'out/bridge/planning'));
  const { TaskStore } = require(path.join(extension.extensionPath, 'out/bridge/task-store'));
  const { PlanPanelQuery } = require(path.join(extension.extensionPath, 'out/ui/plan-panel-query'));
  const { PlanPanelController } = require(path.join(extension.extensionPath, 'out/ui/plan-panel-controller'));
  const { TaskTreeProvider } = require(path.join(extension.extensionPath, 'out/ui/task-tree-provider'));
  const store = new PlanStore(path.join(path.dirname(TaskStore.getInstance().getStoragePath()), 'plans'));
  const planId = 'plan_20261204_120000_abcdef12';
  const plan = {schema:'mesh-plan/v1',planId,revision:0,title:'Host smoke plan',workspaceId:'w',deliveryTarget:'refs/heads/main',source:{id:'s',path:'p',sha256:'x',importedAt:'now'},status:'paused',policy:{maxActiveTasks:2,maxRetriesPerNode:2,countWaitingAsActive:true},pm:{agent:'codex',sessionCaptured:false,consecutiveFailures:1,lastTurn:{n:1,kind:'event',result:'failed',at:'now',error:'offline'}},nodes:[{id:'node',title:'Node',prompt:'p',dependsOn:[],agent:'codex',reviewer:'claude_code',origin:'file',state:'active',threadId:'thread-smoke',attempts:[],retriesUsed:0}],eventCursor:0,nextEventSeq:1,createdAt:'now',updatedAt:'now',dispatchIntents:[]};
  await store.create(plan);
  await vscode.commands.executeCommand('agent-mesh-bridge.openPlan', planId);
  const task = {threadId:'thread-smoke',planRef:{planId,nodeId:'node'},status:'wait_decision',rounds:[],summary:{totalDurationMs:1}};
  const query = new PlanPanelQuery(store,{getFreshTask:()=>task}); const actionsSeen=[]; const opened=[];
  const actions = {async control(id,action,actor){actionsSeen.push([id,action,actor]);return {intentId:'offline-control',state:'accepted'}},async submit(){return {state:'accepted'}},async chat(){return {answer:'ok',intentIds:[]}}};
  const controller = new PlanPanelController(planId,query,actions,async id=>opened.push(id),()=>{});
  await controller.receive({command:'control',action:'pause'});
  await controller.receive({command:'openTask',nodeId:'node'});
  assert.deepEqual(actionsSeen, [[planId,'pause','user']]); assert.deepEqual(opened,['thread-smoke']);
  task.planRef.nodeId='different'; await controller.receive({command:'openTask',nodeId:'node'}); assert.equal(opened.length,1);
  const workspace = {id:'w',nameAtDispatch:'Workspace',rootPath:'root'};
  const normal = {threadId:'ordinary',title:'Ordinary',initiatorAgent:'codex',targetAgent:'claude_code',status:'queued',reviewFlow:'dedicated',rounds:[],summary:{totalDurationMs:0},workspace};
  const linked = {...normal,threadId:'linked',planRef:{planId,nodeId:'node'}};
  const tree = new TaskTreeProvider({on(){},off(){},listTasks(){return [normal,linked]}},'all');
  const groups = await tree.getChildren(); const children = await tree.getChildren(groups[0]);
  assert.ok(children.some(item => item.thread?.threadId === 'ordinary')); assert.ok(children.some(item => item.contextValue === 'plan_group'));
  const { PlanScheduler } = require(path.join(extension.extensionPath, 'out/bridge/planning'));
  const { createPlanPanelActions } = require(path.join(extension.extensionPath, 'out/ui/plan-panel-actions'));
  const liveStore = new PlanStore(path.join(path.dirname(TaskStore.getInstance().getStoragePath()), 'host-fixture-plans'));
  const live = structuredClone(plan); live.planId = 'plan_20261204_120001_abcdef12'; live.status = 'running'; live.nodes[0].state = 'ready'; delete live.nodes[0].threadId; await liveStore.create(live);
  const scheduler = new PlanScheduler({store:liveStore,dispatch:async()=>{throw Error('unexpected dispatch')},reconcile:()=>({state:'unknown'}),getTask:()=>undefined,delivered:()=>false,maxActiveTasksCap:()=>6});
  const liveQuery = new PlanPanelQuery(liveStore,{getFreshTask:()=>undefined});
  const liveController = new PlanPanelController(live.planId,liveQuery,createPlanPanelActions(()=>scheduler),async()=>{},()=>{});
  await liveController.receive({command:'control',action:'pause'});
  assert.equal(new PlanStore(path.join(path.dirname(TaskStore.getInstance().getStoragePath()), 'host-fixture-plans')).get(live.planId).status,'paused');
  assert.equal(liveQuery.get(live.planId).plan.controlIntents.at(-1).type,'pause');
  await liveController.receive({command:'control',action:'resume'});
  const { PlanPmService } = require(path.join(extension.extensionPath, 'out/bridge/planning'));
  const pm = new PlanPmService({store:liveStore,planDirectory:()=>path.join(path.dirname(TaskStore.getInstance().getStoragePath()),'host-fixture-pm'),confirmExit:async()=>true,executeAuxiliary:async options=>{options.onNativeSessionId(options.receiverSessionId);return {result:{exitCode:0,assessment:{success:true,stream:{hasActualOutput:true}},extractedOutput:'host answer'}}}});
  const pmController = new PlanPanelController(live.planId,liveQuery,createPlanPanelActions(()=>scheduler,undefined,()=>pm,()=>true),async()=>{},()=>{});
  await pmController.receive({command:'chat',text:'host question'});
  let pmReopened = new PlanStore(path.join(path.dirname(TaskStore.getInstance().getStoragePath()), 'host-fixture-plans')).get(live.planId);
  assert.equal(pmReopened.pmMessages[0].answer,'host answer');
  await pmController.receive({command:'control',action:'resetPm'});
  pmReopened = new PlanStore(path.join(path.dirname(TaskStore.getInstance().getStoragePath()), 'host-fixture-plans')).get(live.planId);
  assert.equal(pmReopened.pm.sessionId,undefined); assert.equal(pmReopened.pmMessages[0].answer,'host answer');
  scheduler.dispose(); await Promise.all([...scheduler.running.values()]);
  console.log('PASS: openPlan, offline typed controls, task routing and ordinary task tree');

  console.log(`PASS: ${extensionId}@${expectedVersion} loaded from the packaged VSIX and activated`);
};
