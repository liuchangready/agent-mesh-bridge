import * as vscode from 'vscode';
import { randomBytes } from 'crypto';
import { isPlanPmAgent } from '../bridge/agent-capabilities';
import { aggregateThreadTokenUsage } from '../bridge/token-usage-collector';
import { PlanPanelActions, PlanPanelQuery, PlanPanelSnapshot, unavailablePlanActions } from './plan-panel-query';
import { ChatLine, PlanPanelController } from './plan-panel-controller';

export function escapePlanHtml(value: unknown): string {
  return String(value ?? '').replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;').replace(/'/g, '&#39;');
}
export function renderPlanPanel(snapshot: PlanPanelSnapshot, nonce: string, chat: ChatLine[] = [], queued = 0): string {
  const { plan, tasks } = snapshot; const e = escapePlanHtml;
  const positions = new Map(plan.nodes.map((n, i) => [n.id, i]));
  const edges = plan.nodes.flatMap((n, i) => n.dependsOn.map(dep => {
    const source = positions.get(dep); return source === undefined ? '' : `<path d="M 210 ${source * 54 + 25} C 260 ${source * 54 + 25}, 260 ${i * 54 + 25}, 310 ${i * 54 + 25}" marker-end="url(#arrow)"/>`;
  })).join('');
  const diagram = `<svg role="img" aria-label="DAG" width="620" height="${Math.max(54, plan.nodes.length * 54)}"><defs><marker id="arrow" markerWidth="8" markerHeight="8" refX="7" refY="4" orient="auto"><path d="M0 0 L8 4 L0 8 Z" fill="currentColor"/></marker></defs><g fill="none" stroke="currentColor">${edges}</g>${plan.nodes.map((n, i) => `<g><rect x="5" y="${i * 54 + 5}" width="205" height="40" rx="4"/><text x="12" y="${i * 54 + 29}">${e(n.id)} (${e(n.state)})</text><rect x="310" y="${i * 54 + 5}" width="205" height="40" rx="4"/><text x="317" y="${i * 54 + 29}">${e(n.id)}</text></g>`).join('')}</svg>`;
  const nodes = plan.nodes.map(n => {
    const task = tasks[n.id]; const usage = task && aggregateThreadTokenUsage(task.rounds || []);
    const tokenText = !usage || !usage.measuredRounds ? '未知' : `${usage.isPartialOrEstimated ? '~' : ''}${usage.totalTokens}`;
    return `<tr><td>${e(n.id)}<br>${e(n.title)}</td><td>${e(n.dependsOn.join(', ') || '—')}</td><td>${e(n.state)}${n.threadId ? ` / ${e(task?.status ?? '任务状态未知')}` : ''}</td><td>${e(n.agent)} → ${e(n.reviewer)}</td><td>${n.threadId && task ? `<button data-command="openTask" data-node="${e(n.id)}">${e(n.threadId)}</button>` : e(n.threadId || '—')}</td><td>${n.attempts.length}</td><td>${task ? e(task.summary.totalDurationMs ?? 0) + ' ms' : '—'}</td><td>${e(tokenText)}</td><td><input class="skip-reason" maxlength="4096" placeholder="Skip reason"><button data-command="skip" data-node="${e(n.id)}">Skip</button></td></tr>`;
  }).join('');
  const events = (plan.events || []).map(event => `<li><b>#${e(event.seq)} ${e(event.type)}</b> ${e(event.nodeId || '')} ${e(event.at)} ${e(event.message || '')}</li>`).join('');
  const pending = [...(plan.dispatchIntents || []), ...(plan.retryIntents || []), ...(plan.replaceIntents || [])];
  const intents = pending.map(i => `<li>${e(i.intentId)} | ${e(i.nodeId)} | ${e(i.by)} | ${e(i.state)} ${e(i.error || '')} ${i.state === 'accepted' ? `<button data-command="control" data-action="revoke" data-intent="${e(i.intentId)}">Revoke</button>` : ''}</li>`).join('') +
    (plan.controlIntents || []).map(i => `<li>${e(i.intentId)} | ${e(i.type)} | ${e(i.by)} | ${e(i.state)}</li>`).join('') +
    (plan.localActions || []).map(i => `<li>${e(i.intentId)} | ${e(i.input.type)} | ${e(i.by)} | ${e(i.state)} | ${e(JSON.stringify(i.input))}</li>`).join('');
  const pm = !isPlanPmAgent(plan.pm.agent) ? '当前 PM Agent 不受支持，可继续查看计划和控制节点'
    : plan.pm.turn ? `运行中 turn ${plan.pm.turn.n} (${plan.pm.turn.kind})` : plan.pm.lastTurn?.result === 'failed' ? `失败：${plan.pm.lastTurn.error || '未知原因'}` : '空闲或宿主离线';
  const history = (plan.pmMessages || []).map(m => `<li><b>user</b>: ${e(m.text)} (${e(m.state === 'queued' && (!m.owner || !Number.isSafeInteger(m.owner.pid) || m.owner.pid <= 0 || typeof m.owner.birthId !== 'string' || !m.owner.birthId) ? 'status unknown: host identity unavailable; verify previous host exited before resending' : m.state === 'interrupted' ? '\u5df2\u4e2d\u65ad\uff0c\u53ef\u91cd\u65b0\u53d1\u9001' : m.state)})</li>${m.answer ? `<li><b>pm</b>: ${e(m.answer)}${m.intentIds ? ` | Accepted intent receipts: ${m.intentIds.length ? m.intentIds.map(e).join(', ') : 'none'}` : ' | Intent attribution unavailable'}</li>` : ''}${m.error ? `<li><b>system</b>: ${e(m.error)}</li>` : ''}`).join('');
  const messages = history + chat.map(c => `<li><b>${e(c.role)}</b>: ${e(c.text)}${c.intentIds?.length ? ` · 本轮意图: ${c.intentIds.map(e).join(', ')}` : ''}</li>`).join('');
  return `<!DOCTYPE html><html><head><meta charset="UTF-8"><meta http-equiv="Content-Security-Policy" content="default-src 'none'; style-src 'nonce-${nonce}'; script-src 'nonce-${nonce}'"><style nonce="${nonce}">body{font-family:var(--vscode-font-family);padding:16px}table{border-collapse:collapse;width:100%}td,th{border:1px solid var(--vscode-panel-border);padding:6px;text-align:left}button{color:var(--vscode-button-foreground);background:var(--vscode-button-background);border:0;padding:5px;cursor:pointer;margin:2px}li{margin:5px 0}svg rect{fill:var(--vscode-editor-background);stroke:currentColor}svg text{fill:currentColor;font-size:12px}ul{white-space:pre-wrap;overflow-wrap:anywhere}.graph{overflow:auto}</style></head><body><h1>${e(plan.title)}</h1><p>${e(plan.planId)} · ${e(plan.status)} · revision ${e(plan.revision)} · 目标 ${e(plan.deliveryTarget)}</p><p>PM：${e(pm)} · ${e(plan.pm.agent)}${plan.statusReason ? ` · ${e(plan.statusReason)}` : ''} · 空槽 ${e(snapshot.slots ?? '??')}</p><button data-command="refresh">刷新</button>${(['start','pause','resume','cancel','resetPm','wakePm'] as const).map(action => `<button data-command="control" data-action="${action}">${action}</button>`).join('')}<h2>依赖图</h2><div class="graph">${diagram}</div><h2>节点</h2><table><thead><tr><th>节点</th><th>依赖</th><th>计划 / 任务状态</th><th>执行者 → Reviewer</th><th>任务</th><th>尝试</th><th>活动时间</th><th>Token</th><th>操作</th></tr></thead><tbody>${nodes}</tbody></table><h2>意图</h2><ul>${intents || '<li>无</li>'}</ul><h2>事件流</h2><input id="filter" placeholder="筛选事件"><ul id="events">${events || '<li>无</li>'}</ul><h2>PM 对话</h2><p>${queued ? `排队或运行中：${queued}` : ''}</p><ul>${messages}</ul><textarea id="chat" maxlength="16000"></textarea><button id="send">发送</button><script nonce="${nonce}">const vscode=acquireVsCodeApi();document.querySelectorAll('[data-command]').forEach(b=>b.addEventListener('click',()=>{const command=b.dataset.command;if(command==='skip'){const reason=b.closest('tr').querySelector('.skip-reason').value;if(reason)vscode.postMessage({command,nodeId:b.dataset.node,reason});}else if(command==='control'){const m={command,action:b.dataset.action};if(b.dataset.intent)m.intentId=b.dataset.intent;vscode.postMessage(m);}else if(command==='openTask')vscode.postMessage({command,nodeId:b.dataset.node});else vscode.postMessage({command});}));document.getElementById('send').addEventListener('click',()=>{const el=document.getElementById('chat');vscode.postMessage({command:'chat',text:el.value});el.value='';});document.getElementById('filter').addEventListener('input',e=>document.querySelectorAll('#events li').forEach(li=>li.hidden=!li.textContent.toLowerCase().includes(e.target.value.toLowerCase())));</script></body></html>`;
}
export function registerPlanPanel(context: vscode.ExtensionContext, createQueries: () => PlanPanelQuery, actions: PlanPanelActions = unavailablePlanActions): void {
  context.subscriptions.push(vscode.commands.registerCommand('agent-mesh-bridge.openPlan', async (requested?: string) => {
    try {
      const queries = createQueries();
      const id = typeof requested === 'string' ? requested : (await vscode.window.showQuickPick(queries.list().map(p => ({ label: p.title, description: `${p.status} · ${p.planId}`, id: p.planId })), { placeHolder: '选择计划' }))?.id;
      if (!id) return;
      const panel = vscode.window.createWebviewPanel('agentMeshPlan', '计划', vscode.ViewColumn.One, { enableScripts: true });
      let disposed = false; let controller: PlanPanelController;
      const refresh = () => { if (disposed) return; const snapshot = queries.get(id); if (!snapshot) { panel.webview.html = '<p>计划不存在。</p>'; return; } panel.title = snapshot.plan.title; panel.webview.html = renderPlanPanel(snapshot, randomBytes(16).toString('hex'), controller.chat, controller.queued); };
      controller = new PlanPanelController(id, queries, actions, threadId => Promise.resolve(vscode.commands.executeCommand('agent-mesh-bridge.openTaskDetail', threadId)), refresh);
      panel.onDidDispose(() => { disposed = true; });
      panel.webview.onDidReceiveMessage(message => { void controller.receive(message).catch(error => { controller.chat.push({ role: 'system', text: String(error) }); refresh(); }); });
      refresh();
    } catch (error) { void vscode.window.showErrorMessage(`无法打开计划：${String(error)}`); }
  }));
}
