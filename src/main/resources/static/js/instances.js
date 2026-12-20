/** 实例运行：实例列表、强一致详情、活跃节点运行图、任务/变量/流转记录/子流程追踪。 */
import { get, post, safeGet, toast, success, fail } from './api.js';
import { loadDefinitions, loadDefinition, findDefinition } from './data.js';
import { navigate, buildHash } from './router.js';
import { setPage, emptyState, icon, confirmDialog, modal, idChip, defOptionLabel, renderOperationTimeline, bindOperationTimeline } from './ui.js';
import { mountDiagram } from './diagram.js';
import {
  state, esc, fmtDate, relativeTime, statusPill, TASK_STATUS_NAME, commandId, safeJsonParse,
  nodeLabel, prettyJson,
} from './store.js';
import { openTask } from './tasks.js';

let defId = '';
let instanceId = '';
let instances = [];
let data = null;
let tab = 'overview';
let includeSubTasks = true;
let auditOrder = 'asc';
let auditFilter = 'all';
let auditViewMode = 'timeline';
let filterStatus = '';
let filterKeyword = '';
let diagram = null;
let followUpTimer = null;
let currentHost = null;

function clearFollowUp() {
  if (followUpTimer) {
    clearTimeout(followUpTimer);
    followUpTimer = null;
  }
}

export async function render(params = {}) {
  setPage('实例运行', '强一致实例详情、活跃节点运行图与父子流程追踪');
  defId = params.defId || '';
  instanceId = params.instanceId || '';
  tab = params.tab || 'overview';
  if (!['overview', 'graph', 'tasks', 'audit', 'variables', 'records', 'subprocess'].includes(tab)) tab = 'overview';
  filterStatus = '';
  filterKeyword = '';
  data = null;
  clearFollowUp();
  const view = document.getElementById('view');
  view.innerHTML = '<div class="loading"><span class="spinner"></span>加载实例…</div>';
  try {
    const defs = await loadDefinitions();
    if (!defId && !instanceId && defs.length) defId = String(defs[0].id);
    if (instanceId) await loadInstance(instanceId, { refreshList: true });
    else if (defId) await loadInstanceList();
    renderPage(view, defs);
    state.refresh = async (ctx = {}) => {
      if (state.route === 'instances') await refreshTargeted(view, defs, ctx);
    };
  } catch (error) {
    fail(error);
    view.innerHTML = emptyState('实例加载失败', error.message, '<button class="btn primary" data-action="retry">重试</button>');
    view.querySelector('[data-action="retry"]')?.addEventListener('click', () => render(params));
  }
  return () => {
    diagram?.destroy();
    diagram = null;
    clearFollowUp();
  };
}

async function loadInstanceList() {
  instances = await get('/api/v1/definitions/' + defId + '/instances');
}

function syncDetailIntoInstanceList(detail) {
  if (!detail?.instanceId) return;
  const idx = instances.findIndex((item) => String(item.instanceId) === String(detail.instanceId));
  if (idx >= 0) {
    instances[idx] = {
      ...instances[idx],
      status: detail.status,
      finishedAt: detail.finishedAt,
    };
  } else if (String(detail.processDefId) === String(defId)) {
    instances = [detail, ...instances];
  }
}

function patchSidebarInstanceItem(view, detail, defs) {
  if (!detail?.instanceId) return;
  syncDetailIntoInstanceList(detail);
  const host = view.querySelector('#instance-list');
  if (!host) return;
  const targetId = String(detail.instanceId);
  host.querySelectorAll('.instance-item[data-instance]').forEach((el) => {
    el.classList.toggle('active', String(el.dataset.instance) === targetId);
  });
  if (filterStatus && detail.status !== filterStatus) {
    updateInstanceList(view, defs);
    return;
  }
  const row = host.querySelector(`.instance-item[data-instance="${CSS.escape(targetId)}"]`);
  if (!row) {
    if (String(detail.processDefId) === String(defId)) {
      updateInstanceList(view, defs);
    }
    return;
  }
  const dot = row.querySelector('.instance-status-dot');
  if (dot) dot.className = `instance-status-dot ${detail.status}`;
  const pill = row.querySelector('.pill');
  if (pill) pill.outerHTML = statusPill(detail.status);
}

function renderDetailSection(view, defs) {
  if (diagram) { diagram.destroy(); diagram = null; }
  const detailHost = view.querySelector('#instance-detail');
  if (!detailHost) {
    renderPage(view, defs);
    return;
  }
  detailHost.innerHTML = data
    ? renderDetail()
    : emptyState('选择一个实例', '左侧实例列表点击查看详情，或直接输入实例 ID。',
      '<button class="btn ghost" data-action="search-id">按实例 ID 打开</button>');
  if (data) bindDetail(detailHost, view, defs);
  else detailHost.querySelector('[data-action="search-id"]')?.addEventListener('click', () => openInstanceSearch(view, defs));
}

async function refreshTargeted(view, defs, ctx = {}) {
  clearFollowUp();
  if (!instanceId) {
    try {
      await loadInstanceList();
      updateInstanceList(view, defs);
    } catch (error) { fail(error); }
    return;
  }
  const targetId = instanceId;
  const currentTab = tab;
  try {
    await loadInstance(targetId, { refreshList: false });
    if (state.route !== 'instances' || instanceId !== targetId) return;
    tab = currentTab;
    patchSidebarInstanceItem(view, data.detail, defs);
    renderDetailSection(view, defs);

    // 若操作的是子流程任务且父实例仍 RUNNING，单次延迟 450ms 检查一次异步回调（无循环轮询）
    const actedOnChild = ctx?.task && String(ctx.task.instanceId) !== String(targetId);
    if (actedOnChild && data?.detail?.status === 'RUNNING') {
      const prevStatus = data.detail.status;
      const prevNodeKey = (data.current || []).map((n) => `${n.nodeDefKey || n.nodeId}:${n.status || ''}`).sort().join('|');
      followUpTimer = setTimeout(async () => {
        followUpTimer = null;
        if (state.route !== 'instances' || instanceId !== targetId || data?.detail?.status !== 'RUNNING') return;
        const st = await safeGet('/api/v1/instances/' + targetId + '/status', null);
        if (st?.status && st.status !== prevStatus) {
          await refreshTargeted(view, defs);
          return;
        }
        const nodes = await safeGet('/api/v1/instances/' + targetId + '/current-nodes', null);
        if (Array.isArray(nodes)) {
          const nextNodeKey = nodes.map((n) => `${n.nodeDefKey || n.nodeId}:${n.status || ''}`).sort().join('|');
          if (nextNodeKey !== prevNodeKey) {
            await refreshTargeted(view, defs);
          }
        }
      }, 450);
    }
  } catch (error) { fail(error); }
}

async function loadInstance(id, { refreshList = true } = {}) {
  instanceId = String(id);
  const [detail, current, tasks, auditLogs, records, variables, subProcesses, parent, graphPreview] = await Promise.all([
    get('/api/v1/instances/' + instanceId),
    safeGet('/api/v1/instances/' + instanceId + '/current-nodes', []),
    safeGet('/api/v1/instances/' + instanceId + '/tasks?includeSubProcess=' + includeSubTasks, []),
    safeGet('/api/v1/instances/' + instanceId + '/audit-logs?includeSubProcess=' + includeSubTasks + '&limit=500&order=asc', []),
    safeGet('/api/v1/instances/' + instanceId + '/records', []),
    safeGet('/api/v1/instances/' + instanceId + '/variables', {}),
    safeGet('/api/v1/instances/' + instanceId + '/sub-processes', []),
    safeGet('/api/v1/instances/' + instanceId + '/parent', null),
    safeGet('/api/v1/instances/' + instanceId + '/graph-preview', null),
  ]);
  const definition = await loadDefinition(detail.processDefId).catch(() => null);
  const parentDefinition = parent?.processDefId ? await loadDefinition(parent.processDefId).catch(() => null) : null;
  const enrichedChildren = await Promise.all((Array.isArray(subProcesses) ? subProcesses : []).slice(0, 20).map(async (child) => {
    if (!child.childInstanceId) return child;
    const [nodes, childTasks] = await Promise.all([
      safeGet('/api/v1/instances/' + child.childInstanceId + '/current-nodes', []),
      safeGet('/api/v1/instances/' + child.childInstanceId + '/tasks', []),
    ]);
    return {
      ...child,
      currentNodes: nodes,
      pendingTasks: (childTasks || []).filter((task) => Number(task.status) === 0).length,
      childDefinition: await loadDefinition(child.childProcessDefId).catch(() => null),
    };
  }));
  data = {
    detail,
    current: Array.isArray(current) ? current : [],
    tasks: Array.isArray(tasks) ? tasks : [],
    auditLogs: Array.isArray(auditLogs) ? auditLogs : [],
    records: Array.isArray(records) ? records : [],
    variables: variables && typeof variables === 'object' ? variables : {},
    subProcesses: enrichedChildren,
    parent,
    graphPreview,
    definition,
    parentDefinition,
  };
  defId = String(detail.processDefId);
  if (refreshList || !instances.some((item) => String(item.instanceId) === instanceId)) {
    try { await loadInstanceList(); } catch { /* detail can still render */ }
  }
  syncDetailIntoInstanceList(detail);
  syncUrl();
}

function syncUrl() {
  history.replaceState(null, '', buildHash('instances', { defId, instanceId, tab }));
}

function filteredInstances() {
  return instances.filter((item) => {
    if (filterStatus && item.status !== filterStatus) return false;
    if (filterKeyword && !`${item.instanceId} ${item.businessKey || ''} ${item.startedBy}`.toLowerCase().includes(filterKeyword)) return false;
    return true;
  });
}

function instanceListHtml(list) {
  return list.length ? list.map((item) => `
    <div class="instance-item ${String(item.instanceId) === String(instanceId) ? 'active' : ''}" role="button" tabindex="0" data-instance="${esc(item.instanceId)}">
      <span class="instance-status-dot ${item.status}"></span>
      <span class="instance-copy"><strong>${idChip(item.instanceId, { compact: true })}</strong>
        <small>${esc(item.businessKey || `发起人 ${item.startedBy ?? '—'}`)} · ${esc(relativeTime(item.startedAt))}</small></span>
      ${statusPill(item.status)}
    </div>`).join('') : emptyState('暂无实例', '选择定义后点击“发起实例”。');
}

function bindInstanceList(view, defs) {
  view.querySelectorAll('[data-instance]').forEach((el) => {
    el.addEventListener('click', async (event) => {
      if (event.target.closest('button, a, [data-copy]') || window.getSelection()?.toString()) return;
      await openInstance(el.dataset.instance, view, defs);
    });
    el.addEventListener('keydown', async (event) => {
      if (event.key !== 'Enter' && event.key !== ' ') return;
      if (event.target.closest('button, a, [data-copy]')) return;
      event.preventDefault();
      await openInstance(el.dataset.instance, view, defs);
    });
  });
}

function updateInstanceList(view, defs) {
  const host = view.querySelector('#instance-list');
  if (!host) return;
  host.innerHTML = instanceListHtml(filteredInstances(view));
  bindInstanceList(view, defs);
}

function renderPage(view, defs) {
  if (diagram) { diagram.destroy(); diagram = null; }
  const defOptions = defs.filter((d) => Number(d.status) !== 2).map((d) =>
    `<option value="${esc(d.id)}" ${String(defId) === String(d.id) ? 'selected' : ''}>${esc(defOptionLabel(d))}${Number(d.status) === 1 ? '' : '（已停用）'}</option>`).join('');
  const filtered = filteredInstances();
  view.innerHTML = `
    <div class="instances-layout">
      <aside class="instance-sidebar card">
        <div class="card-head"><div><h2>流程实例</h2><p>按定义查看最近 200 个实例</p></div>
          <button class="icon-btn" data-action="refresh-list" title="刷新">${icon('refresh')}</button></div>
        <label class="field"><span>流程定义</span><select id="instance-def">${defOptions || '<option value="">暂无可用定义</option>'}</select></label>
        <div class="filter-row">
          <label class="field"><span>状态</span><select id="instance-status">
            <option value="">全部</option>
            ${['RUNNING', 'COMPLETED', 'CANCELED', 'REJECTED', 'TERMINATED'].map((s) => `<option value="${s}" ${filterStatus === s ? 'selected' : ''}>${s}</option>`).join('')}
          </select></label>
          <label class="field"><span>实例 / businessKey</span><input id="instance-search" value="${esc(filterKeyword)}" placeholder="输入关键字" autocomplete="off"></label>
        </div>
        <div class="row gap start-actions">
          <button class="btn primary" data-action="start">${icon('play')}发起实例</button>
          <button class="btn ghost" data-action="reload">刷新</button>
        </div>
        <div class="instance-list" id="instance-list">${instanceListHtml(filtered)}</div>
      </aside>
      <section class="instance-detail card" id="instance-detail">
        ${data ? renderDetail() : emptyState('选择一个实例', '左侧实例列表点击查看详情，或直接输入实例 ID。',
          '<button class="btn ghost" data-action="search-id">按实例 ID 打开</button>')}
      </section>
    </div>`;

  view.querySelector('#instance-def')?.addEventListener('change', async (event) => {
    defId = event.target.value;
    instanceId = '';
    data = null;
    try { await loadInstanceList(); renderPage(view, defs); } catch (error) { fail(error); }
  });
  view.querySelector('#instance-status')?.addEventListener('change', (event) => {
    filterStatus = event.target.value;
    updateInstanceList(view, defs);
  });
  view.querySelector('#instance-search')?.addEventListener('input', (event) => {
    filterKeyword = event.target.value.trim().toLowerCase();
    updateInstanceList(view, defs);
  });
  bindInstanceList(view, defs);
  view.querySelectorAll('[data-action]').forEach((el) => el.addEventListener('click', async () => {
    const action = el.dataset.action;
    if (action === 'refresh-list') {
      try { await loadInstanceList(); updateInstanceList(view, defs); } catch (error) { fail(error); }
    } else if (action === 'reload') {
      if (instanceId) await refreshTargeted(view, defs);
      else { try { await loadInstanceList(); updateInstanceList(view, defs); } catch (error) { fail(error); } }
    } else if (action === 'start') openStartModal(defs);
    else if (action === 'search-id') openInstanceSearch(view, defs);
  }));
  const detailHost = view.querySelector('#instance-detail');
  if (data && detailHost) bindDetail(detailHost, view, defs);
}

async function openInstance(id, view, defs) {
  clearFollowUp();
  const prevDefId = defId;
  instanceId = String(id);
  try {
    await loadInstance(instanceId, { refreshList: false });
    if (defId !== prevDefId) {
      const select = view.querySelector('#instance-def');
      if (select) select.value = defId;
      try { await loadInstanceList(); } catch { /* ignore */ }
      updateInstanceList(view, defs);
    } else {
      patchSidebarInstanceItem(view, data.detail, defs);
    }
    renderDetailSection(view, defs);
  } catch (error) { fail(error); }
}

function openInstanceSearch(view, defs) {
  modal({
    title: '按实例 ID 打开',
    body: `<label class="field"><span>实例 ID</span><input id="jump-instance-id" inputmode="numeric" placeholder="输入 Snowflake 实例 ID"></label>`,
    width: '460px',
    actions: [
      { label: '取消', className: 'btn ghost', onClick: () => {} },
      {
        label: '打开', className: 'btn primary', onClick: (close) => {
          const id = document.getElementById('jump-instance-id').value.trim();
          if (!id) return false;
          close();
          openInstance(id, view, defs);
        },
      },
    ],
  });
}

function renderDetail() {
  const d = data.detail;
  const current = data.current || [];
  const defKey = data.definition?.keyName || findDefinition(d.processDefId)?.keyName || '';
  const defName = data.definition?.name || defKey || `定义 ${d.processDefId}`;
  const parentLabel = data.parent ? String(data.parent.instanceId) : null;
  return `
    <div class="instance-detail-head">
      <div>
        <span class="eyebrow">INSTANCE ${idChip(d.instanceId)}</span>
        <h2>${esc(defName)} <span class="version-badge">v${d.definitionVersion}</span></h2>
        <p>${statusPill(d.status)}
          ${defKey ? `<span class="id-chip-label">Key</span> ${idChip(defKey, { compact: true })}` : ''}
          ${d.businessKey ? `<span class="business-key">businessKey · ${esc(d.businessKey)}</span>` : ''}
          ${parentLabel ? `<span class="id-link-group"><button class="link-btn" data-parent="${esc(data.parent.instanceId)}">父流程 ${esc(parentLabel)}</button><button type="button" class="copy-mini" data-copy="${esc(data.parent.instanceId)}" title="复制父实例 ID" aria-label="复制父实例 ID">${icon('copy')}</button></span>` : ''}</p>
      </div>
      <div class="detail-actions">
        <label class="switch-label"><input type="checkbox" id="include-sub-tasks" ${includeSubTasks ? 'checked' : ''}><span>包含子流程任务</span></label>
        <button class="btn ghost small" data-action="detail-refresh">${icon('refresh')}刷新</button>
        <button class="btn danger small" data-action="withdraw-instance">撤回实例</button>
      </div>
    </div>

    <div class="instance-meta-grid">
      <div><span>发起人</span><strong>${esc(d.startedBy ?? '—')}</strong></div>
      <div><span>开始时间</span><strong>${esc(fmtDate(d.startedAt))}</strong></div>
      <div><span>结束时间</span><strong>${esc(fmtDate(d.finishedAt))}</strong></div>
      <div><span>当前节点</span><strong>${current.length ? current.map((n) => esc(n.nodeDefKey || n.nodeId)).join('、') : '无'}</strong></div>
      <div><span>根 Token</span><strong>${idChip(d.rootTokenId, { compact: true })}</strong></div>
      <div><span>实例深度</span><strong>${d.subProcessDepth ?? 0}</strong></div>
    </div>

    <div class="detail-tabs" data-tabs>
      ${[
        ['overview', '概览'], ['graph', '运行图'], ['audit', `操作流水 ${data.auditLogs.length}`],
        ['tasks', `任务 ${data.tasks.length}`], ['variables', `变量 ${Object.keys(data.variables || {}).length}`],
        ['records', `流转 ${data.records.length}`], ['subprocess', `子流程 ${data.subProcesses.length}`],
      ].map(([key, label]) => `<button class="${tab === key ? 'active' : ''}" data-tab="${key}">${label}</button>`).join('')}
    </div>

    <div class="detail-tab-body" id="detail-tab-body">
      ${tab === 'overview' ? renderOverviewTab(current) : ''}
      ${tab === 'graph' ? `<div class="runtime-graph" id="runtime-graph"></div>` : ''}
      ${tab === 'tasks' ? renderTasksTab() : ''}
      ${tab === 'audit' ? renderAuditTab() : ''}
      ${tab === 'variables' ? renderVariablesTab() : ''}
      ${tab === 'records' ? renderRecordsTab() : ''}
      ${tab === 'subprocess' ? renderSubprocessTab() : ''}
    </div>`;
}

function renderOverviewTab(current) {
  const d = data.detail;
  return `<div class="overview-tab-grid">
    <section class="detail-card">
      <div class="section-heading"><h3>运行态</h3><p>当前活跃 Token 所在节点</p></div>
      ${current.length ? `<div class="current-node-list">${current.map((n) => `
        <div class="current-node"><span class="pulse-dot"></span><div><strong>${esc(nodeLabel(n.nodeDefKey, n.nodeId, data.definition?.doc?.nodes?.find((x) => x.key === n.nodeDefKey)?.name))}</strong>
          <small>${esc(n.status || 'ACTIVE')} · activated ${esc(fmtDate(n.activatedAt))}</small></div></div>`).join('')}</div>`
        : '<p class="muted">当前没有活跃节点（实例可能已结束）。</p>'}
    </section>
    <section class="detail-card">
      <div class="section-heading"><h3>快速诊断</h3><p>运行图与数据的入口</p></div>
      <div class="diagnostic-actions">
        <button class="btn ghost" data-goto-tab="graph">${icon('flow')}查看活跃节点图</button>
        <button class="btn ghost" data-goto-tab="audit">${icon('history')}查看操作流水</button>
        <button class="btn ghost" data-goto-tab="records">${icon('history')}查看流转记录</button>
        <button class="btn ghost" data-goto-tab="variables">${icon('layers')}查看变量</button>
        <button class="btn ghost" data-goto-tab="tasks">${icon('task')}处理任务</button>
      </div>
    </section>
    <section class="detail-card span-2">
      <div class="section-heading"><h3>最近任务</h3><p>按任务 ID 倒序</p></div>
      ${renderTaskTable(data.tasks.slice(0, 6), true)}
    </section>
  </div>`;
}

function renderTasksTab() {
  return `<div class="section-heading"><h3>任务列表</h3><p>点击任务行打开处理抽屉</p></div>
    ${renderTaskTable(data.tasks)}`;
}

function renderTaskTable(tasks, compact = false) {
  if (!tasks.length) return '<div class="empty-inline">暂无任务</div>';
  return `<div class="table-wrap"><table class="data-table"><thead><tr>
      <th>任务 ID</th><th>节点</th><th>处理人</th><th>状态</th><th>创建时间</th><th>来源</th></tr></thead>
    <tbody>${tasks.map((task) => `
      <tr data-task-row="${esc(task.id)}">
        <td>${idChip(task.id, { compact: true })}${compact ? '' : `<small>${esc(task.nodeDefKey || '')}</small>`}</td>
        <td>${esc(task.nodeName || task.nodeDefKey || '—')}</td>
        <td>${esc(task.assigneeId ?? '—')}</td>
        <td>${statusPill(task.status, 'task')}</td>
        <td title="${esc(fmtDate(task.createdAt))}">${esc(relativeTime(task.createdAt))}</td>
        <td>${String(task.instanceId) === String(data.detail.instanceId) ? '<span class="pill muted">本实例</span>' : `<span class="id-link-group"><button class="link-btn" data-child-instance="${esc(task.instanceId)}">子实例 ${esc(task.instanceId)}</button><button type="button" class="copy-mini" data-copy="${esc(task.instanceId)}" title="复制子实例 ID" aria-label="复制子实例 ID">${icon('copy')}</button></span>`}</td>
      </tr>`).join('')}</tbody></table></div>`;
}

function renderAuditTab() {
  return `<div class="section-heading"><h3>完整操作流水</h3><p>包含发起、每次审批通过/驳回、退回/跳审、转办/加签、任务级撤回与实例终态（实时合并未落盘增量）</p></div>
    ${renderOperationTimeline(data.auditLogs, {
      rootInstanceId: data.detail.instanceId,
      definition: data.definition,
      order: auditOrder,
      filter: auditFilter,
      viewMode: auditViewMode,
    })}`;
}

function renderVariablesTab() {
  const entries = Object.entries(data.variables || {});
  return `<div class="section-heading"><h3>当前变量</h3><p>启动基线 + 已持久化表单变量 + 未刷盘增量</p></div>
    ${entries.length ? `<div class="variable-grid">${entries.map(([key, value]) => `
      <div class="variable-card"><code>${esc(key)}</code><pre>${esc(typeof value === 'object' ? JSON.stringify(value, null, 2) : String(value))}</pre></div>`).join('')}</div>` : '<div class="empty-inline">暂无变量</div>'}
    <details class="json-details"><summary>原始 JSON</summary><pre class="json-block">${esc(prettyJson(data.variables || {}))}</pre></details>`;
}

function renderRecordsTab() {
  if (!data.records.length) return '<div class="empty-inline">暂无流转记录</div>';
  return `<div class="timeline">${data.records.map((record) => `
    <div class="timeline-item">
      <span class="timeline-dot ${record.transitionType === 'REJECT' ? 'bad' : ''}"></span>
      <div class="timeline-copy">
        <div><strong>${esc(record.transitionType || 'TRANSITION')}</strong>
          <span class="transition-path">${esc(record.fromNodeDefKey || 'START')} <span>→</span> ${esc(record.toNodeDefKey || '—')}</span></div>
        <small>${esc(fmtDate(record.occurredAt))} · LSN ${idChip(record.triggerLsn, { compact: true })} · record ${idChip(record.recordId, { compact: true })}</small>
      </div>
    </div>`).join('')}</div>`;
}

function renderSubprocessTab() {
  if (!data.subProcesses.length) return '<div class="empty-inline">暂无子流程关系</div>';
  return `<div class="subprocess-grid">${data.subProcesses.map((child) => `
    <article class="subprocess-card">
      <div class="subprocess-head"><span class="pill ${child.status === 'COMPLETED' ? 'ok' : (child.status === 'RECALLED' || child.status === 'CANCELED') ? 'muted' : 'running'}">${esc(child.status)}</span>
        <span class="pill muted">${esc(child.mode || 'INSTANCE')}</span></div>
      <strong>${esc(child.childProcessKey || child.childProcessDefId)}</strong>
      <p>${child.childInstanceId ? `<span class="id-link-group"><span>子实例</span> ${idChip(child.childInstanceId, { compact: true })}</span>` : `内联片段 · ${esc(child.currentNodeKey || '')}`}</p>
      <div class="subprocess-meta">
        <span>${esc(child.completionCondition || 'ALL')}${child.requiredCount ? ` · ${child.requiredCount}` : ''}</span>
        ${child.pendingTasks ? `<span class="pill todo">待办 ${child.pendingTasks}</span>` : ''}
      </div>
      ${child.currentNodes?.length ? `<div class="subprocess-nodes">${child.currentNodes.map((n) => `<span class="node-chip">${esc(n.nodeDefKey || n.nodeId)}</span>`).join('')}</div>` : ''}
      ${child.childInstanceId ? `<button class="btn small ghost" data-open-instance="${esc(child.childInstanceId)}">打开子实例 ${icon('arrow')}</button>` : ''}
    </article>`).join('')}</div>`;
}

function bindDetail(detailHost, view, defs) {
  detailHost.querySelectorAll('[data-tab]').forEach((el) => el.addEventListener('click', () => {
    tab = el.dataset.tab;
    syncUrl();
    renderDetailSection(view, defs);
  }));
  detailHost.querySelectorAll('[data-goto-tab]').forEach((el) => el.addEventListener('click', () => {
    tab = el.dataset.gotoTab;
    syncUrl();
    renderDetailSection(view, defs);
  }));
  detailHost.querySelector('#include-sub-tasks')?.addEventListener('change', async (event) => {
    includeSubTasks = event.target.checked;
    await refreshTargeted(view, defs);
  });
  detailHost.querySelectorAll('[data-action="detail-refresh"]').forEach((el) => el.addEventListener('click', () => refreshTargeted(view, defs)));
  detailHost.querySelector('[data-action="withdraw-instance"]')?.addEventListener('click', () => withdrawInstance(view, defs));
  detailHost.querySelectorAll('[data-parent]').forEach((el) => el.addEventListener('click', () => openInstance(el.dataset.parent, view, defs)));
  detailHost.querySelectorAll('[data-open-instance], [data-child-instance]').forEach((el) => el.addEventListener('click', () => {
    openInstance(el.dataset.openInstance || el.dataset.childInstance, view, defs);
  }));
  detailHost.querySelectorAll('[data-task-row]').forEach((row) => row.addEventListener('click', (event) => {
    if (event.target.closest('button, a, [data-copy]') || window.getSelection()?.toString()) return;
    openTask(row.dataset.taskRow);
  }));
  if (tab === 'audit') {
    bindOperationTimeline(detailHost.querySelector('#detail-tab-body'), {
      onFilter: (next) => { auditFilter = next; renderDetailSection(view, defs); },
      onOrder: (next) => { auditOrder = next; renderDetailSection(view, defs); },
      onViewMode: (next) => { auditViewMode = next; renderDetailSection(view, defs); },
      onOpenTask: (taskId) => openTask(taskId),
      onOpenInstance: (childId) => openInstance(childId, view, defs),
    });
  }
  if (tab === 'graph') mountRuntimeGraph(detailHost, view, defs);
}

const STATE_LABEL = {
  ACTIVE: { text: '在途', cls: 'running' },
  WAITING: { text: '等待中', cls: 'todo' },
  COMPLETED: { text: '已完成', cls: 'ok' },
  PREDICTED: { text: '预计到达', cls: 'muted' },
  UNSTARTED: { text: '未开始', cls: 'muted' },
};

const SOURCE_LABEL = {
  DESIGNATION: '动态指派',
  RETURN_ORIGINAL: '原审批人',
  STATIC_CONFIG: '节点配置',
  DYNAMIC_UNKNOWN: '待指派/动态',
  DIRECT_RETURN: '退回直送',
  GATEWAY_DESIGNATION: '网关指派',
  CONDITION_EVAL: '变量条件',
  DEFAULT_EDGE: '默认分支',
  PARALLEL_ALL: '并行全部',
  STATIC_EDGE: '顺序连线',
  UNKNOWN: '暂无法预测',
};

const STRATEGY_LABEL = {
  OR_SIGN: '或签',
  COUNTERSIGN: '会签',
  PERCENTAGE: '比例签',
};

function renderNodePopoverHtml(node, ctx) {
  const pNode = ctx.previewNode || null;
  const visual = ctx.visualState || 'UNSTARTED';
  const stMeta = STATE_LABEL[visual] || STATE_LABEL.UNSTARTED;
  const nodeType = pNode?.nodeType || node.type || 'APPROVAL';
  const header = `
    <div class="popover-head">
      <span class="node-color" style="background:${nodeType === 'SUBPROCESS' ? '#0891b2' : '#2563eb'}"></span>
      <div class="popover-title">
        <strong>${esc(node.name || node.key)}</strong>
        <small>${esc(node.key)} · ${esc(nodeType)}</small>
      </div>
      <span class="pill ${stMeta.cls}">${esc(stMeta.text)}</span>
      <button type="button" class="icon-btn" data-popover-close title="关闭">${icon('close')}</button>
    </div>`;

  // ① 子流程节点悬浮框：展示完成策略、进度、全部子实例（含阻塞等待标记与各子实例当前处理人）
  if (nodeType === 'SUBPROCESS') {
    const sub = pNode?.subProcessSummary;
    if (sub && Array.isArray(sub.children) && sub.children.length) {
      const isAsync = sub.waitForCompletion === false;
      const condText = isAsync
        ? '异步触发（不阻塞主流程）'
        : (sub.completionCondition === 'ANY' ? '任一完成(ANY)'
          : ((sub.completionCondition === 'M_OF_N' || sub.completionCondition === 'N_OF_M') ? `满 ${sub.requiredCount} 个完成(M_OF_N)` : '全部完成(ALL)'));
      const progressText = isAsync
        ? `已触发 ${sub.totalCount} 个 · 已完成 ${sub.completedCount}/${sub.totalCount}`
        : `完成 ${sub.completedCount}/${sub.totalCount}${sub.remainingRequired > 0 ? ` · 还需等 ${sub.remainingRequired} 个` : ' · 已放行'}`;
      return `${header}
        <div class="popover-badges">
          <span class="pill muted">${esc(condText)}</span>
          <span class="pill ${!isAsync && sub.remainingRequired > 0 ? 'todo' : 'ok'}">${esc(progressText)}</span>
        </div>
        <div class="popover-section">
          <div class="popover-section-title"><span>子流程实例列表（${sub.children.length}）</span></div>
          <div class="popover-sub-list">${sub.children.map((child) => {
            const pTasks = Array.isArray(child.pendingTasks) ? child.pendingTasks : [];
            const isChildRunning = ['CREATED', 'RUNNING', 'ACTIVE', 'WAITING', 'JOINING'].includes(String(child.status || '').toUpperCase());
            return `<div class="popover-sub-card ${child.blockingParent ? 'is-blocking' : ''}">
              <div class="popover-sub-head">
                <strong>${esc(child.childProcessName || child.childProcessKey || child.childProcessDefId || '子流程')}</strong>
                <div class="row gap">
                  ${child.blockingParent ? '<span class="popover-blocking-tag">⏳ 等待中 · 阻塞主流程</span>' : (isAsync && isChildRunning ? '<span class="pill muted">异步运行中</span>' : '')}
                  <span class="pill ${child.status === 'COMPLETED' ? 'ok' : (child.status === 'RECALLED' || child.status === 'CANCELED') ? 'muted' : 'running'}">${esc(child.status)}</span>
                </div>
              </div>
              <div class="popover-sub-meta">
                ${child.childInstanceId ? `<button type="button" class="link-btn" data-popover-instance="${esc(child.childInstanceId)}">实例 ${esc(child.childInstanceId)} →</button>` : '<span>内联子流程</span>'}
                ${child.currentNodeKeys?.length ? `<span>当前节点：${esc(child.currentNodeKeys.join('、'))}</span>` : ''}
              </div>
              ${pTasks.length ? `<div class="popover-assignee-chips">${pTasks.map((t) =>
                `<button type="button" class="popover-chip clickable" data-popover-task="${esc(t.taskId)}" title="点击打开任务 ${esc(t.taskId)}">处理人 ${esc(t.assigneeId ?? '—')}${t.nodeDefKey ? ` · ${esc(t.nodeDefKey)}` : ''}</button>`).join('')}</div>`
                : `<div class="popover-note">${child.status === 'COMPLETED' ? '该子流程已完成' : (child.status === 'CANCELED' ? '该子流程已自动取消（主流程已达标放行）' : '当前无待办处理人')}</div>`}
            </div>`;
          }).join('')}</div>
        </div>`;
    }
    return `${header}
      <div class="popover-section">
        <div class="popover-note">${esc(pNode?.summary || (node.subProcessKeys?.length ? `预计启动子流程：${node.subProcessKeys.join('、')}` : '暂未启动子流程实例'))}</div>
      </div>`;
  }

  // ② 普通审批节点（在途 / 已完成）：展示策略进度与当前实例在该节点的全部任务处理人
  const nodeTasks = (data.tasks || [])
    .filter((t) => String(t.instanceId) === String(data.detail.instanceId) && t.nodeDefKey === node.key)
    .sort((a, b) => (Number(a.status) === 0 ? -1 : 1) - (Number(b.status) === 0 ? -1 : 1) || Number(b.id) - Number(a.id));

  if (nodeType === 'APPROVAL' && (visual === 'ACTIVE' || visual === 'WAITING' || visual === 'COMPLETED') && nodeTasks.length) {
    const pendingCount = nodeTasks.filter((t) => Number(t.status) === 0).length;
    const approvedCount = nodeTasks.filter((t) => Number(t.status) === 1).length;
    const strategyName = STRATEGY_LABEL[pNode?.signStrategy || node.strategy] || (pNode?.signStrategy || node.strategy || '审批');
    return `${header}
      <div class="popover-badges">
        <span class="pill muted">${esc(strategyName)}${(pNode?.signStrategy || node.strategy) === 'PERCENTAGE' ? ` ${Math.round((pNode?.percentageThreshold || node.percentageThreshold || 0.6) * 100)}%` : ''}</span>
        <span class="pill ${pendingCount ? 'running' : 'ok'}">待办 ${pendingCount} · 已通过 ${approvedCount} / 共 ${nodeTasks.length}</span>
      </div>
      <div class="popover-section">
        <div class="popover-section-title"><span>任务与处理人（点击打开处理抽屉）</span></div>
        <div class="popover-task-list">${nodeTasks.map((t) => `
          <button type="button" class="popover-task-item" data-popover-task="${esc(t.id)}">
            <div class="task-main">
              <strong>处理人 ${esc(t.assigneeId ?? '—')}</strong>
              <small>任务 ${esc(t.id)}</small>
            </div>
            ${statusPill(t.status, 'task')}
          </button>`).join('')}</div>
      </div>`;
  }

  // ③ 未开始 / 预计到达的审批节点：展示预计人数、人员与来源（算不出如实说明）
  if (nodeType === 'APPROVAL') {
    const assignees = pNode?.predictedAssignees || [];
    const srcLabel = SOURCE_LABEL[pNode?.assigneeSource] || '';
    const strategyName = STRATEGY_LABEL[pNode?.signStrategy || node.strategy] || '';
    return `${header}
      <div class="popover-section">
        <div class="popover-section-title"><span>预测信息</span>${srcLabel ? `<span class="pill muted">${esc(srcLabel)}</span>` : ''}</div>
        <div class="popover-note">${esc(pNode?.summary || (node.assignees?.length ? `配置审批人 ${node.assignees.length} 人${strategyName ? `（${strategyName}）` : ''}` : '暂无法预测审批人'))}</div>
        ${assignees.length ? `<div class="popover-assignee-chips">${assignees.map((id) =>
          `<span class="popover-chip">处理人 ${esc(id)}</span>`).join('')}</div>` : ''}
      </div>`;
  }

  // ④ 网关节点：展示预计分支与来源（缺变量如实说明）
  if (nodeType === 'EXCLUSIVE_GATEWAY' || nodeType === 'INCLUSIVE_GATEWAY' || nodeType === 'PARALLEL_GATEWAY') {
    const srcLabel = SOURCE_LABEL[pNode?.routeSource] || '';
    return `${header}
      <div class="popover-section">
        <div class="popover-section-title"><span>分支预测</span>${srcLabel ? `<span class="pill muted">${esc(srcLabel)}</span>` : ''}</div>
        <div class="popover-note">${esc(pNode?.summary || (pNode?.predictedTargets?.length ? `预计流向：${pNode.predictedTargets.join('、')}` : '暂无法预测分支'))}</div>
        ${pNode?.predictedTargets?.length ? `<div class="popover-assignee-chips">${pNode.predictedTargets.map((t) =>
          `<span class="popover-chip">→ ${esc(t)}</span>`).join('')}</div>` : ''}
      </div>`;
  }

  // ⑤ 其他节点（START / END / JOIN / SERVICE 等）
  return `${header}
    <div class="popover-section">
      <div class="popover-note">${esc(pNode?.summary || (visual === 'COMPLETED' ? '该节点已流转完成。' : '当前节点暂无额外任务明细。'))}</div>
    </div>`;
}

function mountRuntimeGraph(detailHost, view, defs) {
  const host = detailHost.querySelector('#runtime-graph');
  if (!host || !data?.definition?.doc) {
    if (host) host.innerHTML = '<div class="empty-inline">没有可用的流程定义 JSON，无法绘制运行图。</div>';
    return;
  }
  diagram?.destroy();
  diagram = mountDiagram(host, data.definition.doc, {
    renderNodePopover: (node, ctx) => renderNodePopoverHtml(node, ctx),
    onPopoverBound: (popoverEl, closePopover) => {
      popoverEl.querySelectorAll('[data-popover-task]').forEach((el) => {
        el.addEventListener('click', (e) => {
          e.stopPropagation();
          closePopover();
          openTask(el.dataset.popoverTask);
        });
      });
      popoverEl.querySelectorAll('[data-popover-instance]').forEach((el) => {
        el.addEventListener('click', (e) => {
          e.stopPropagation();
          closePopover();
          openInstance(el.dataset.popoverInstance, view, defs);
        });
      });
    },
  });
  diagram.update({
    activeNodes: data.current,
    tasks: data.tasks,
    records: data.records,
    preview: data.graphPreview,
    subProcesses: data.subProcesses,
  });
}

async function refreshDetail(view, defs) {
  await refreshTargeted(view, defs);
}

async function withdrawInstance(view, defs) {
  const ok = await confirmDialog('撤回整个实例？', '会取消所有待办并终止实例，操作不可自动恢复。', { confirmText: '确认撤回', danger: true });
  if (!ok) return;
  try {
    await post('/api/v1/instances/' + instanceId + '/withdraw', { commandId: commandId('withdraw') });
    success('实例已撤回');
    await refreshDetail(view, defs);
  } catch (error) { fail(error); }
}

function openStartModal(defs) {
  const def = findDefinition(defId) || defs.find((d) => Number(d.status) !== 2);
  if (!def) { toast('没有可用流程定义', 'error'); return; }
  if (Number(def.status) !== 1) { toast('该流程定义已停用，不能发起新实例', 'error'); return; }
  modal({
    title: `发起「${def.name || def.keyName}」`,
    width: '600px',
    body: `<div class="form-grid">
      <label class="field"><span>发起人 ID</span><input id="quick-start-user" type="number" value="${esc(localStorage.getItem('flow.operatorId') || '88')}"></label>
      <label class="field"><span>businessKey <em>可选</em></span><input id="quick-start-key" placeholder="同一业务单防重复发起"></label>
      <label class="field span-2"><span>启动变量 JSON</span><textarea id="quick-start-vars" rows="7" spellcheck="false">{}</textarea></label>
    </div>`,
    actions: [
      { label: '取消', className: 'btn ghost', onClick: () => {} },
      {
        label: '发起实例', className: 'btn primary', onClick: async (close) => {
          const raw = document.getElementById('quick-start-vars').value.trim();
          const variables = raw ? safeJsonParse(raw) : {};
          if (raw && variables === null) { toast('变量不是合法 JSON', 'error'); return false; }
          try {
            const created = await post('/api/v1/instances/start', {
              processDefId: def.id, definitionVersion: def.version,
              startedBy: Number(document.getElementById('quick-start-user').value) || 88,
              variables,
              ...(document.getElementById('quick-start-key').value.trim()
                ? { businessKey: document.getElementById('quick-start-key').value.trim() } : {}),
            });
            success('实例已发起：' + created.instanceId);
            close();
            navigate('instances', { defId: def.id, instanceId: created.instanceId });
          } catch (error) { fail(error); return false; }
        },
      },
    ],
  });
}
