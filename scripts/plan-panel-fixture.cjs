'use strict';
const assert = require('node:assert/strict');
const fs = require('node:fs'); const os = require('node:os'); const path = require('node:path'); const Module = require('node:module');
const load = Module._load; let command, handler, html = '';
const fakeVscode = { commands: { registerCommand: (_id, fn) => (command = fn, {dispose(){}}), executeCommand: async()=>{} }, ViewColumn: {One:1}, window: { createWebviewPanel: () => ({ title:'', onDidDispose(){}, webview:{set html(v){html=v},onDidReceiveMessage(fn){handler=fn}} }), showErrorMessage(message){throw new Error(message)} } };
Module._load = function(name, ...args) { return name === 'vscode' ? fakeVscode : load.call(this, name, ...args); };
const { PlanStore } = require('../out/bridge/planning');
const { PlanPanelQuery } = require('../out/ui/plan-panel-query');
const { PlanPanelController } = require('../out/ui/plan-panel-controller');
const { registerPlanPanel } = require('../out/ui/plan-panel');
const temp = fs.mkdtempSync(path.join(os.tmpdir(), 'mesh-plan-ui-fixture-'));
(async () => {
 const store = new PlanStore(path.join(temp,'plans')); const id='plan_20261204_120000_abcdef12';
 const plan={schema:'mesh-plan/v1',planId:id,revision:0,title:'<script>bad</script>',workspaceId:'w',deliveryTarget:'refs/heads/main',source:{id:'s',path:'p',sha256:'x',importedAt:'now'},status:'paused',policy:{maxActiveTasks:2,maxRetriesPerNode:2,countWaitingAsActive:true},pm:{agent:'codex',sessionCaptured:false,consecutiveFailures:1,lastTurn:{n:1,kind:'event',result:'failed',at:'now',error:'offline <bad>'}},nodes:[{id:'a',title:'A',prompt:'p',dependsOn:[],agent:'codex',reviewer:'claude_code',origin:'file',state:'active',threadId:'task-a',attempts:[],retriesUsed:0},{id:'b',title:'B',prompt:'p',dependsOn:['a'],agent:'codex',reviewer:'claude_code',origin:'file',state:'pending',attempts:[],retriesUsed:0}],eventCursor:0,nextEventSeq:1,createdAt:'now',updatedAt:'now',dispatchIntents:[]};
 await store.create(plan);
 const task={threadId:'task-a',planRef:{planId:id,nodeId:'a'},status:'wait_decision',rounds:[],summary:{totalDurationMs:123}};
 const query=new PlanPanelQuery(store,{getFreshTask:()=>task},()=>({slots:1})); const calls=[]; let serial=0;
 const actions={
  async control(pid,action,actor,intentId){calls.push([pid,action,actor,intentId]);const p=store.get(pid);if(action==='revoke') await store.update(pid,p.revision,x=>{x.dispatchIntents.find(i=>i.intentId===intentId).state='rejected_at_execution'});return {intentId:'control-1',state:'accepted'}},
  async submit(pid,intent,actor){calls.push([pid,intent,actor]);const p=store.get(pid);await store.update(pid,p.revision,x=>{x.dispatchIntents.push({intentId:'skip-1',nodeId:intent.nodeId,by:'user',acceptedAt:'now',state:'accepted'})});return {intentId:'skip-1',state:'accepted'}},
  async chat(pid,text){calls.push([pid,text]);return {answer:'answer <safe>',intentIds:['intent-chat-1']}}
 };
 const opened=[]; const controller=new PlanPanelController(id,query,actions, async value=>opened.push(value),()=>{});
 assert.equal(query.get(id).slots,1);
 for(const action of ['start','pause','cancel','resetPm','wakePm']) await controller.receive({command:'control',action});
 await controller.receive({command:'skip',nodeId:'b',reason:'test'}); assert.equal(store.get(id).dispatchIntents[0].intentId,'skip-1');
 await controller.receive({command:'control',action:'revoke',intentId:'skip-1'}); assert.equal(store.get(id).dispatchIntents[0].state,'rejected_at_execution');
 await controller.receive({command:'chat',text:'hello'}); assert.deepEqual(controller.chat.at(-1).intentIds,['intent-chat-1']);
 let finishChat; const queuedActions={...actions,chat:()=>new Promise(resolve=>{finishChat=resolve})};
 const queuedController=new PlanPanelController(id,query,queuedActions,async()=>{},()=>{});
 const pending=queuedController.receive({command:'chat',text:'queued'}); assert.equal(queuedController.queued,1);
 finishChat({answer:'finished',intentIds:['pm-intent']}); await pending; assert.equal(queuedController.queued,0); assert.deepEqual(queuedController.chat.at(-1).intentIds,['pm-intent']);
 await controller.receive({command:'openTask',nodeId:'a'}); assert.deepEqual(opened,['task-a']); task.planRef.nodeId='b'; await controller.receive({command:'openTask',nodeId:'a'}); assert.equal(opened.length,1);
 const count=calls.length; await controller.receive({command:'control',action:'__proto__'}); await controller.receive({command:'skip',nodeId:'missing',reason:'x'}); await controller.receive({command:'chat',text:' '}); assert.equal(calls.length,count);
 const viewPlan=store.get(id);await store.update(id,viewPlan.revision,p=>{p.pmMessages=[{id:'orphan',text:'preserved text',at:'now',state:'interrupted',error:'send again'},{id:'old',text:'legacy text',at:'now',state:'queued'}]});
 registerPlanPanel({subscriptions:[]},()=>query,actions); await command(id); assert.ok(handler); assert.ok(html.includes('&lt;script&gt;bad')); assert.ok(html.includes('offline &lt;bad&gt;')); assert.ok(html.includes('preserved text')); assert.ok(html.includes('\u5df2\u4e2d\u65ad\uff0c\u53ef\u91cd\u65b0\u53d1\u9001')); assert.ok(html.includes('status unknown: host identity unavailable')); assert.ok(html.includes('data-command="control"')); assert.ok(html.includes('<svg'));
 handler({command:'control',action:'pause'}); await new Promise(resolve=>setTimeout(resolve,30)); assert.ok(calls.some(c=>c[1]==='pause'));
 console.log('PASS plan panel fixture: durable offline controls, chat, routing, escaping, task binding and host messages');
})().catch(e=>{console.error(e);process.exitCode=1}).finally(()=>{fs.rmSync(temp,{recursive:true,force:true})});
