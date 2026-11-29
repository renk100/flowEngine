/** 记录与追踪：按实例查看流转记录、任务轨迹、变量快照、子流程与运行图。 */
import { get, safeGet, fail } from './api.js';
import { loadDefinitions, loadDefinition, findDefinition } from './data.js';
import { navigate } from './router.js';
import { setPage, emptyState, icon, idChip, processMeta, renderOperationTimeline, bindOperationTimeline } from './ui.js';
import { mountDiagram } from './diagram.js';
import { esc, fmtDate, relativeTime, statusPill, prettyJson } from './store.js';
import { openTask } from './tasks.js';

let instanceId = '';
let tab = 'timeline';
let data = null;
let diagram = null;
let auditOrder = 'asc';
let auditFilter = 'all';
let auditViewMode = 'timeline';

export async function render(params = {}) {
  setPage('记录与追踪', '从发起、审批、退回、撤回到完结，一条操作流水完整回溯');
  instanceId = params.instanceId || '';
  const rawTab = params.tab === 'audit' ? 'timeline' : (params.tab || 'timeline');
  tab = ['timeline', 'records', 'tasks', 'variables', 'subprocess', 'graph'].includes(rawTab) ? rawTab : 'timeline';
  const view = document.getElementById('view');
  if (instanceId) {
    view.innerHTML = '<div class="loading"><span class="spinner"></span>加载实例轨迹…</div>';
    try {
      await loadTrace();
      renderTrace(view);
    } catch (error) {
      fail(error);
      view.innerHTML = emptyState('实例轨迹加载失败', error.message, '<button class="btn primary" data-action="retry">重试</button>');
      view.querySelector('[data-action="retry"]')?.addEventListener('click', () => render(params));
    }
  } else {
    await renderLanding(view);
  }
  return () => { diagram?.destroy(); diagram = null; };
}

async function loadTrace() {
  const [detail, current, tasks, records, variables, subProcesses, parent, auditLogs] = await Promise.all([
    get('/api/v1/instances/' + instanceId),
    safeGet('/api/v1/instances/' + instanceId + '/current-nodes', []),
    safeGet('/api/v1/instances/' + instanceId + '/tasks?includeSubProcess=true', []),
    safeGet('/api/v1/instances/' + instanceId + '/records', []),
    safeGet('/api/v1/instances/' + instanceId + '/variables', {}),
    safeGet('/api/v1/instances/' + instanceId + '/sub-processes', []),
    safeGet('/api/v1/instances/' + instanceId + '/parent', null),
    safeGet('/api/v1/instances/' + instanceId + '/audit-logs?includeSubProcess=true&limit=500&order=asc', []),
  ]);
  const definition = await loadDefinition(detail.processDefId).catch(() => null);
  data = {
    detail, current: current || [], tasks: tasks || [], records: records || [],
    variables: variables || {}, subProcesses: subProcesses || [], parent, definition,
    auditLogs: auditLogs || [],
  };
}

async function renderLanding(view) {
  const [recent] = await Promise.all([
    safeGet('/api/v1/tasks?limit=40', []),
    loadDefinitions().catch(() => []),
  ]);
  view.innerHTML = `
    <div class="page-stack">
      <section class="hero-card compact">
        <div class="hero-copy">
          <span class="eyebrow">${icon('history')}TRACE & RECORDS</span>
          <h2>每一次流转都有迹可循。</h2>
          <p>输入实例 ID 查看完整时间线；也可以从最近任务直接跳到对应实例。</p>
          <div class="input-action-row">
            <input id="trace-instance" inputmode="numeric" placeholder="输入实例 ID，例如 900000000000000001">
            <button class="btn primary" data-action="load-trace">${icon('search')}查看轨迹</button>
          </div>
        </div>
        <div class="hero-visual record-visual">
          <div class="record-line"></div>
          <span class="record-dot one"></span><span class="record-dot two"></span><span class="record-dot three"></span>
        </div>
      </section>

      <section class="card">
        <div class="card-head"><div><h2>最近任务轨迹</h2><p>按任务 ID 倒序，点击查看实例记录</p></div>
          <button class="btn ghost small" data-go="tasks">任务中心 ${icon('arrow')}</button></div>
        ${recent?.length ? `<div class="table-wrap"><table class="data-table"><thead><tr>
          <th>任务 ID</th><th>实例 ID</th><th>所属流程</th><th>节点</th><th>处理人</th><th>状态</th><th>创建时间</th></tr></thead>
          <tbody>${recent.map((task) => `<tr data-task="${esc(task.id)}" data-instance="${esc(task.instanceId)}">
            <td>${idChip(task.id, { compact: true })}</td>
            <td><div class="id-link-group"><button type="button" class="link-btn" data-open-instance="${esc(task.instanceId)}">${esc(task.instanceId)}</button><button type="button" class="copy-mini" data-copy="${esc(task.instanceId)}" title="复制实例 ID" aria-label="复制实例 ID">${icon('copy')}</button></div></td>
            <td>${processMeta(task, findDefinition(task.processDefId))}</td>
            <td>${esc(task.nodeName || task.nodeDefKey || '—')}<small>${esc(task.nodeDefKey || '')}</small></td>
            <td>${esc(task.assigneeId ?? '—')}</td>
            <td>${statusPill(task.status, 'task')}</td>
            <td title="${esc(fmtDate(task.createdAt))}">${esc(relativeTime(task.createdAt))}</td></tr>`).join('')}</tbody></table></div>`
          : '<div class="empty-inline">暂无任务记录</div>'}
      </section>
    </div>`;
  view.querySelector('[data-action="load-trace"]')?.addEventListener('click', () => {
    const id = view.querySelector('#trace-instance').value.trim();
    if (id) navigate('records', { instanceId: id });
  });
  view.querySelector('#trace-instance')?.addEventListener('keydown', (event) => {
    if (event.key === 'Enter') view.querySelector('[data-action="load-trace"]')?.click();
  });
  view.querySelectorAll('[data-open-instance]').forEach((el) => el.addEventListener('click', (event) => {
    event.stopPropagation();
    navigate('records', { instanceId: el.dataset.openInstance });
  }));
  view.querySelectorAll('[data-task]').forEach((row) => row.addEventListener('click', (event) => {
    if (event.target.closest('button, a, [data-copy]') || window.getSelection()?.toString()) return;
    openTask(row.dataset.task);
  }));
  view.querySelector('[data-go="tasks"]')?.addEventListener('click', () => navigate('tasks'));
}

function renderTrace(view) {
  if (diagram) { diagram.destroy(); diagram = null; }
  const d = data.detail;
  const defKey = data.definition?.keyName || findDefinition(d.processDefId)?.keyName || '';
  const defName = data.definition?.name || defKey || `定义 ${d.processDefId}`;
  view.innerHTML = `
    <div class="page-stack">
      <section class="trace-head card">
        <div>
          <span class="eyebrow">INSTANCE TRACE</span>
          <h2>${esc(defName)} <span class="version-badge">v${d.definitionVersion}</span></h2>
          <p>${statusPill(d.status)} ${idChip(d.instanceId)}
            ${defKey ? `<span class="id-chip-label">Key</span> ${idChip(defKey, { compact: true })}` : ''}
            ${d.businessKey ? `<span class="business-key">${esc(d.businessKey)}</span>` : ''}
            ${data.parent ? `<span class="id-link-group"><button class="link-btn" data-parent="${esc(data.parent.instanceId)}">父流程 ${esc(data.parent.instanceId)}</button><button type="button" class="copy-mini" data-copy="${esc(data.parent.instanceId)}" title="复制父实例 ID" aria-label="复制父实例 ID">${icon('copy')}</button></span>` : ''}</p>
        </div>
        <div class="detail-actions">
          <label class="trace-input">${icon('search')}<input id="trace-jump" placeholder="切换实例 ID" inputmode="numeric"></label>
          <button class="btn ghost small" data-action="refresh-trace">${icon('refresh')}刷新</button>
          <button class="btn primary small" data-action="open-instance">${icon('play')}完整实例页</button>
        </div>
      </section>

      <div class="detail-tabs">
        ${[['timeline', `操作流水 ${data.auditLogs.length}`], ['records', `节点流转 ${data.records.length}`],
          ['tasks', `任务快照 ${data.tasks.length}`], ['variables', `变量 ${Object.keys(data.variables).length}`],
          ['subprocess', `子流程 ${data.subProcesses.length}`], ['graph', '运行图']].map(([key, label]) => `<button class="${tab === key ? 'active' : ''}" data-tab="${key}">${label}</button>`).join('')}
      </div>

      <section class="card trace-body">
        ${tab === 'timeline' ? renderAudit() : ''}
        ${tab === 'records' ? renderRecords() : ''}
        ${tab === 'tasks' ? renderTasks() : ''}
        ${tab === 'variables' ? renderVariables() : ''}
        ${tab === 'subprocess' ? renderSubprocess() : ''}
        ${tab === 'graph' ? '<div id="trace-graph" class="runtime-graph"></div>' : ''}
      </section>
    </div>`;

  view.querySelectorAll('[data-tab]').forEach((el) => el.addEventListener('click', () => {
    tab = el.dataset.tab;
    history.replaceState(null, '', `#/records?instanceId=${instanceId}&tab=${tab}`);
    renderTrace(view);
  }));
  view.querySelector('[data-action="refresh-trace"]')?.addEventListener('click', async () => {
    await loadTrace();
    renderTrace(view);
  });
  view.querySelector('[data-action="open-instance"]')?.addEventListener('click', () => navigate('instances', { instanceId, tab: 'overview' }));
  view.querySelector('[data-parent]')?.addEventListener('click', () => navigate('records', { instanceId: data.parent.instanceId }));
  view.querySelector('#trace-jump')?.addEventListener('keydown', (event) => {
    if (event.key !== 'Enter') return;
    const id = event.target.value.trim();
    if (id) navigate('records', { instanceId: id });
  });
  view.querySelectorAll('[data-task-row]').forEach((row) => row.addEventListener('click', (event) => {
    if (event.target.closest('button, a, [data-copy]') || window.getSelection()?.toString()) return;
    openTask(row.dataset.taskRow);
  }));
  view.querySelectorAll('[data-sub-instance]').forEach((el) => el.addEventListener('click', () => navigate('records', { instanceId: el.dataset.subInstance })));
  if (tab === 'timeline') {
    bindOperationTimeline(view.querySelector('.trace-body'), {
      onFilter: (next) => { auditFilter = next; renderTrace(view); },
      onOrder: (next) => { auditOrder = next; renderTrace(view); },
      onViewMode: (next) => { auditViewMode = next; renderTrace(view); },
      onOpenTask: (taskId) => openTask(taskId),
      onOpenInstance: (subId) => navigate('records', { instanceId: subId }),
    });
  }
  if (tab === 'graph') mountTraceGraph(view);
}

function renderRecords() {
  if (!data.records.length) return '<div class="empty-inline">暂无流转记录</div>';
  return `<div class="trace-timeline">${data.records.map((record, index) => `
    <div class="trace-event">
      <div class="trace-index">${String(index + 1).padStart(2, '0')}</div>
      <div class="trace-line"><span class="trace-dot ${record.transitionType === 'REJECT' ? 'bad' : record.transitionType === 'RECALL' ? 'warn' : ''}"></span></div>
      <div class="trace-content">
        <div class="trace-event-head"><strong>${esc(record.transitionType || 'TRANSITION')}</strong>
          <span>${esc(record.fromNodeDefKey || 'START')} <b>→</b> ${esc(record.toNodeDefKey || '—')}</span></div>
        <small>${esc(fmtDate(record.occurredAt))} · triggerLsn ${idChip(record.triggerLsn, { compact: true })} · record ${idChip(record.recordId, { compact: true })}</small>
      </div>
    </div>`).join('')}</div>`;
}

function renderTasks() {
  if (!data.tasks.length) return '<div class="empty-inline">暂无任务</div>';
  return `<div class="table-wrap"><table class="data-table"><thead><tr>
    <th>任务 ID</th><th>节点</th><th>处理人</th><th>状态</th><th>创建</th><th>完成</th></tr></thead>
    <tbody>${data.tasks.map((task) => `<tr data-task-row="${esc(task.id)}">
      <td>${idChip(task.id, { compact: true })}</td>
      <td>${esc(task.nodeName || task.nodeDefKey || '—')}</td>
      <td>${esc(task.assigneeId ?? '—')}</td>
      <td>${statusPill(task.status, 'task')}</td>
      <td>${esc(fmtDate(task.createdAt))}</td>
      <td>${esc(fmtDate(task.finishedAt))}</td>
    </tr>`).join('')}</tbody></table></div>`;
}

function renderAudit() {
  return renderOperationTimeline(data.auditLogs, {
    rootInstanceId: instanceId,
    definition: data.definition,
    order: auditOrder,
    filter: auditFilter,
    viewMode: auditViewMode,
  });
}

function renderVariables() {
  const entries = Object.entries(data.variables || {});
  if (!entries.length) return '<div class="empty-inline">暂无变量</div>';
  return `<div class="variable-grid">${entries.map(([key, value]) => `<div class="variable-card">
    <code>${esc(key)}</code><pre>${esc(typeof value === 'object' ? JSON.stringify(value, null, 2) : String(value))}</pre>
  </div>`).join('')}</div>
  <details class="json-details"><summary>原始 JSON</summary><pre class="json-block">${esc(prettyJson(data.variables))}</pre></details>`;
}

function renderSubprocess() {
  if (!data.subProcesses.length) return '<div class="empty-inline">暂无子流程关系</div>';
  return `<div class="subprocess-grid">${data.subProcesses.map((child) => `<article class="subprocess-card">
    <div class="subprocess-head"><span class="pill ${child.status === 'COMPLETED' ? 'ok' : child.status === 'RECALLED' ? 'muted' : 'running'}">${esc(child.status)}</span>
      <span class="pill muted">${esc(child.mode || 'INSTANCE')}</span></div>
    <strong>${esc(child.childProcessKey || child.childProcessDefId)}</strong>
    <p>${child.childInstanceId ? `<span class="id-link-group"><span>子实例</span> ${idChip(child.childInstanceId, { compact: true })}</span>` : `内联片段 ${esc(child.currentNodeKey || '')}`}</p>
    <div class="subprocess-meta"><span>${esc(child.completionCondition || 'ALL')}</span><span>${esc(child.onErrorPolicy || 'WAIT')}</span></div>
    ${child.childInstanceId ? `<button class="btn small ghost" data-sub-instance="${esc(child.childInstanceId)}">查看子实例 ${icon('arrow')}</button>` : ''}
  </article>`).join('')}</div>`;
}

function mountTraceGraph(view) {
  const host = view.querySelector('#trace-graph');
  if (!host || !data.definition?.doc) {
    if (host) host.innerHTML = '<div class="empty-inline">没有可用的定义 JSON</div>';
    return;
  }
  diagram?.destroy();
  diagram = mountDiagram(host, data.definition.doc);
  diagram.update({ activeNodes: data.current, tasks: data.tasks, records: data.records });
}
