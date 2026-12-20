/** 任务中心：按流程/处理人/状态查询任务，抽屉内完成审批、转办、加签、退回、跳审与撤回。 */
import { get, post, toast, success, fail, safeGet } from './api.js';
import { loadDefinitions, loadDefinition, findDefinition } from './data.js';
import { navigate, parseHash, buildHash } from './router.js';
import { setPage, modal, drawer, emptyState, icon, field, idChip, processMeta, defOptionLabel } from './ui.js';
import {
  state, esc, fmtDate, relativeTime, statusPill, TASK_STATUS_NAME, commandId,
  safeJsonParse,
} from './store.js';

const STATUS_OPTIONS = [
  { value: '', label: '全部状态' },
  { value: '0', label: '待办' },
  { value: '1', label: '已通过' },
  { value: '2', label: '已驳回' },
  { value: '3', label: '已转办' },
  { value: '4', label: '已取消' },
  { value: '5', label: '超时处理' },
];

let filters = {
  processDefId: '',
  assigneeId: '',
  status: '',
  instanceId: '',
  limit: 50,
};
let taskRows = [];
let cursor = null;
let loadingMore = false;
let loadSeq = 0;

export async function render(params = {}) {
  setPage('任务中心', '按流程、处理人和状态定位任务，并完成审批操作');
  filters = {
    processDefId: params.processDefId || '',
    assigneeId: params.assigneeId || '',
    status: params.status || '',
    instanceId: params.instanceId || '',
    limit: Number(params.limit) || 50,
  };
  const view = document.getElementById('view');
  view.innerHTML = '<div class="loading"><span class="spinner"></span>加载任务…</div>';
  try {
    const defs = await loadDefinitions();
    await loadTasks(true);
    renderPage(view, defs);
    if (params.taskId) await openTask(params.taskId, { push: false });
  } catch (error) {
    fail(error);
    view.innerHTML = emptyState('任务加载失败', error.message, '<button class="btn primary" data-action="retry">重试</button>');
    view.querySelector('[data-action="retry"]')?.addEventListener('click', () => render(params));
  }
  return null;
}

async function loadTasks(reset = false) {
  if (!reset && loadingMore) return false;
  const seq = ++loadSeq;
  if (!reset) loadingMore = true;
  try {
    const prevCursor = reset ? null : cursor;
    let rows;
    if (filters.instanceId) {
      rows = await get(`/api/v1/instances/${filters.instanceId}/tasks?includeSubProcess=true`);
      if (filters.status !== '') rows = rows.filter((task) => Number(task.status) === Number(filters.status));
      if (filters.assigneeId) rows = rows.filter((task) => String(task.assigneeId) === String(filters.assigneeId));
    } else {
      const q = new URLSearchParams();
      if (filters.processDefId) q.set('processDefId', filters.processDefId);
      if (filters.assigneeId) q.set('assigneeId', filters.assigneeId);
      if (filters.status !== '') q.set('status', filters.status);
      if (prevCursor && !reset) q.set('beforeId', prevCursor);
      q.set('limit', filters.limit);
      rows = await get('/api/v1/tasks?' + q.toString());
    }
    if (seq !== loadSeq) return false;
    const nextRows = Array.isArray(rows) ? rows : [];
    if (reset) {
      taskRows = nextRows;
      cursor = !filters.instanceId && taskRows.length ? taskRows[taskRows.length - 1].id : null;
    } else {
      taskRows = [...taskRows, ...nextRows];
      if (!filters.instanceId && nextRows.length) cursor = nextRows[nextRows.length - 1].id;
    }
    return true;
  } finally {
    if (!reset) loadingMore = false;
  }
}

function renderPage(view, defs) {
  const processOptions = [
    '<option value="">全部流程</option>',
    ...defs.filter((d) => Number(d.status) !== 0).map((d) =>
      `<option value="${esc(d.id)}" ${String(filters.processDefId) === String(d.id) ? 'selected' : ''}>${esc(defOptionLabel(d))}</option>`),
  ].join('');
  view.innerHTML = `
    <div class="page-stack">
      <section class="toolbar-card task-toolbar">
        <div class="toolbar-left">
          <label class="search-field">${icon('flow')}<select id="filter-process">${processOptions}</select></label>
          <label class="search-field compact">${icon('task')}<input id="filter-assignee" value="${esc(filters.assigneeId)}" placeholder="处理人 ID" inputmode="numeric"></label>
          <label class="search-field compact">${icon('filter')}<select id="filter-status">${STATUS_OPTIONS.map((s) =>
            `<option value="${s.value}" ${String(filters.status) === s.value ? 'selected' : ''}>${s.label}</option>`).join('')}</select></label>
          <label class="search-field compact">${icon('layers')}<input id="filter-instance" value="${esc(filters.instanceId)}" placeholder="实例 ID（可选）" inputmode="numeric"></label>
        </div>
        <div class="toolbar-actions">
          <button class="btn ghost" data-action="mine">${icon('task')}只看我的</button>
          <button class="btn ghost" data-action="refresh">${icon('refresh')}刷新</button>
          <button class="btn primary" data-action="apply">${icon('search')}查询</button>
        </div>
      </section>

      <section class="card table-card">
        <div class="card-head">
          <div><h2>任务列表</h2><p>${taskRows.length} 条${cursor ? ' · 可继续加载' : ''}${filters.instanceId ? ' · 按实例过滤' : ''}${filters.processDefId ? ' · 按流程查询走 DB 基线，刚产生的任务刷新后出现' : ''}</p></div>
          <div class="row gap">
            <button class="btn ghost small" data-action="clear">清空过滤</button>
          </div>
        </div>
        ${taskRows.length ? `<div class="table-wrap"><table class="data-table tasks-table">
          <thead><tr><th>任务 ID</th><th>实例 ID</th><th>所属流程</th><th>节点</th><th>处理人</th><th>状态</th><th>创建时间</th><th class="actions-col">操作</th></tr></thead>
          <tbody>${taskRows.map((task) => `
            <tr data-task="${esc(task.id)}">
              <td>${idChip(task.id, { compact: true })}</td>
              <td><div class="id-link-group"><button type="button" class="link-btn" data-action="instance" data-instance="${esc(task.instanceId)}" title="打开实例详情">${esc(task.instanceId)}</button><button type="button" class="copy-mini" data-copy="${esc(task.instanceId)}" title="复制实例 ID" aria-label="复制实例 ID">${icon('copy')}</button></div></td>
              <td>${processMeta(task, findDefinition(task.processDefId))}</td>
              <td>${esc(task.nodeName || task.nodeDefKey || '—')}<small>${esc(task.nodeDefKey || '')}</small></td>
              <td>${esc(task.assigneeId ?? '—')}</td>
              <td>${statusPill(task.status, 'task')}</td>
              <td title="${esc(fmtDate(task.createdAt))}">${esc(relativeTime(task.createdAt))}</td>
              <td class="actions-col"><div class="row-actions">
                <button class="btn small ${Number(task.status) === 0 ? 'primary' : 'ghost'}" data-action="open-task" data-id="${esc(task.id)}">
                  ${Number(task.status) === 0 ? '处理' : '查看'}
                </button>
                <button class="btn small ghost" data-action="instance" data-instance="${esc(task.instanceId)}">实例</button>
              </div></td>
            </tr>`).join('')}</tbody>
        </table></div>
        ${taskRows.length >= filters.limit && !filters.instanceId ? '<div class="load-more"><button class="btn ghost" data-action="more">加载更多</button></div>' : ''}`
        : emptyState('没有匹配任务',
          filters.processDefId || filters.assigneeId || filters.status || filters.instanceId
            ? '尝试放宽过滤条件，或清空过滤。' : '发起流程并到达审批节点后，任务会出现在这里。',
          '<button class="btn ghost" data-action="clear">清空过滤</button>')}
      </section>
    </div>`;

  view.querySelector('#filter-process')?.addEventListener('change', (e) => { filters.processDefId = e.target.value; });
  view.querySelector('#filter-assignee')?.addEventListener('input', (e) => { filters.assigneeId = e.target.value.trim(); });
  view.querySelector('#filter-status')?.addEventListener('change', (e) => { filters.status = e.target.value; });
  view.querySelector('#filter-instance')?.addEventListener('input', (e) => { filters.instanceId = e.target.value.trim(); });
  view.querySelectorAll('[data-action]').forEach((el) => el.addEventListener('click', async (event) => {
    event.stopPropagation();
    const action = el.dataset.action;
    if (action === 'refresh') await rerender();
    else if (action === 'apply') await rerender();
    else if (action === 'mine') { filters.assigneeId = localStorage.getItem('flow.operatorId') || '88'; await rerender(); }
    else if (action === 'clear') { filters = { processDefId: '', assigneeId: '', status: '', instanceId: '', limit: 50 }; await rerender(); }
    else if (action === 'more') {
      const applied = await loadTasks(false);
      if (applied && state.route === 'tasks') renderPage(view, defs);
    } else if (action === 'open-task') await openTask(el.dataset.id);
    else if (action === 'instance') navigate('instances', { instanceId: el.dataset.instance });
  }));
  view.querySelectorAll('tr[data-task]').forEach((row) => row.addEventListener('click', (event) => {
    if (event.target.closest('button, a, [data-copy]') || window.getSelection()?.toString()) return;
    openTask(row.dataset.task);
  }));
}

async function rerender() {
  const view = document.getElementById('view');
  const applied = await loadTasks(true);
  if (!applied || state.route !== 'tasks') return;
  const defs = await loadDefinitions();
  if (state.route !== 'tasks') return;
  renderPage(view, defs);
}

const OPTIMISTIC_STATUS_BY_ACTION = {
  approve: 1,
  reject: 2,
  transfer: 3,
  'reject-to-node': 2,
  'jump-to-node': 4,
  withdraw: 4,
  recall: 0,
};

function applyOptimisticTaskAction(action, task) {
  if (!Object.prototype.hasOwnProperty.call(OPTIMISTIC_STATUS_BY_ACTION, action)) return;
  const nextStatus = OPTIMISTIC_STATUS_BY_ACTION[action];
  let changed = false;
  if (action === 'withdraw') {
    taskRows = taskRows.map((row) => {
      if (String(row.instanceId) === String(task.instanceId) && Number(row.status) === 0) {
        changed = true;
        return { ...row, status: nextStatus };
      }
      return row;
    });
  } else {
    taskRows = taskRows.map((row) => {
      if (String(row.id) === String(task.id)) {
        changed = true;
        return { ...row, status: nextStatus };
      }
      return row;
    });
  }
  if (!changed) return;
  if (filters.status !== '') {
    taskRows = taskRows.filter((row) => Number(row.status) === Number(filters.status));
  }
  const view = document.getElementById('view');
  if (view) renderPage(view, state.defs || []);
}

function clearTaskIdFromHash() {
  const { route, params } = parseHash();
  if (route === 'tasks' && params.taskId) {
    delete params.taskId;
    history.replaceState(null, '', buildHash(route, params));
  }
}

export async function openTask(taskOrId, { push = true, instanceId = null } = {}) {
  let task = typeof taskOrId === 'object' && taskOrId ? taskOrId : null;
  const taskId = task?.id || taskOrId;
  try {
    if (!task) task = await get('/api/v1/tasks/' + taskId);
    const instance = await safeGet('/api/v1/instances/' + task.instanceId);
    const definition = instance ? await loadDefinition(instance.processDefId).catch(() => null) : null;
    const parent = await safeGet('/api/v1/instances/' + task.instanceId + '/parent');
    const parentDef = parent?.processDefId ? await loadDefinition(parent.processDefId).catch(() => null) : null;
    return renderTaskDrawer(task, instance, definition, parentDef);
  } catch (error) {
    fail(error);
    return null;
  }
}

function actionButton(action, label, cls = '') {
  return `<button class="btn ${cls}" data-task-action="${action}">${label}</button>`;
}

function renderTaskDrawer(task, instance, definition, parentDef) {
  const pending = Number(task.status) === 0;
  const nodes = (definition?.doc?.nodes || []).filter((n) => n.type === 'APPROVAL');
  const parentNodes = (parentDef?.doc?.nodes || []).filter((n) => n.type === 'APPROVAL');
  const nodeOptions = [
    ...nodes.map((n) => `<option value="${esc(n.key)}">${esc(n.name || n.key)}（${esc(n.key)}）</option>`),
    ...parentNodes.map((n) => `<option value="${esc(n.key)}">主流程：${esc(n.name || n.key)}（${esc(n.key)}）</option>`),
  ].join('');
  const procKey = task.processDefKey || definition?.keyName || '';
  const procName = task.processDefName || definition?.name || procKey || '流程实例';
  const procVer = task.definitionVersion ?? instance?.definitionVersion ?? definition?.version;
  const body = `
    <div class="task-detail">
      <section class="task-summary-card">
        <div class="task-summary-head">
          <div><span class="eyebrow">TASK ${idChip(task.id, { compact: true })}</span>
            <h2>${esc(task.nodeName || task.nodeDefKey || '审批任务')}</h2>
            <p>${esc(procName)} ${procKey ? `<code>${esc(procKey)}</code>` : ''} ${procVer !== null && procVer !== undefined ? `<span class="version-badge">v${esc(procVer)}</span>` : ''} ·
              实例 <span class="id-link-group"><button type="button" class="link-btn" data-open-instance="${esc(task.instanceId)}">${esc(task.instanceId)}</button><button type="button" class="copy-mini" data-copy="${esc(task.instanceId)}" title="复制实例 ID" aria-label="复制实例 ID">${icon('copy')}</button></span></p>
          </div>
          ${statusPill(task.status, 'task')}
        </div>
        <div class="meta-grid">
          <div><span>节点 Key</span><strong>${esc(task.nodeDefKey || '—')}</strong></div>
          <div><span>处理人</span><strong>${esc(task.assigneeId ?? '—')}</strong></div>
          <div><span>任务版本</span><strong>${esc(task.version ?? '—')}</strong></div>
          <div><span>创建时间</span><strong>${esc(fmtDate(task.createdAt))}</strong></div>
          <div><span>完成时间</span><strong>${esc(fmtDate(task.finishedAt))}</strong></div>
          <div><span>实例状态</span><strong>${instance ? statusPill(instance.status) : '—'}</strong></div>
        </div>
      </section>

      ${pending ? `
      <section class="action-section">
        <div class="section-heading"><h3>处理任务</h3><p>操作会携带 commandId + X-Operator-Id，重复提交由幂等守卫收敛。</p></div>
        <div class="action-grid">
          <div class="action-card primary-card">
            <h4>${icon('check')}通过 / 驳回</h4>
            <label class="field"><span>审批意见</span><textarea id="task-opinion" rows="3" placeholder="可选，写入审计记录"></textarea></label>
            <label class="field"><span>通过时更新变量 JSON <em>可选</em></span><textarea id="task-variables" rows="3" spellcheck="false" placeholder='{"amount": 150}'></textarea></label>
            <div class="row gap">
              ${actionButton('approve', `${icon('check')}通过`, 'primary')}
              ${actionButton('reject', `${icon('close')}驳回`, 'danger')}
            </div>
          </div>

          <div class="action-card">
            <h4>${icon('arrow')}转办 / 加签</h4>
            <label class="field"><span>目标人员 ID</span><input id="task-target-user" type="number" placeholder="例如 102"></label>
            <div class="row gap">
              ${actionButton('transfer', '转办', 'ghost')}
              <select id="task-position" class="compact-select"><option value="AFTER">后加签</option><option value="BEFORE">前加签</option></select>
              ${actionButton('add-sign', '加签', 'ghost')}
            </div>
          </div>

          <div class="action-card">
            <h4>${icon('layers')}退回 / 跳审</h4>
            <label class="field"><span>目标审批节点</span><select id="task-target-node">${nodeOptions || '<option value="">当前流程没有可选择的审批节点</option>'}</select></label>
            <div class="row gap">
              ${actionButton('reject-to-node', '退回', 'ghost')}
              ${actionButton('jump-to-node', '跳审', 'ghost')}
            </div>
          </div>

          <div class="action-card danger-card">
            <h4>${icon('admin')}风险操作</h4>
            <p class="hint">撤回整个实例会取消所有待办并终止实例（不可自动恢复）；任务级撤回请在「已通过」等历史任务详情中发起。</p>
            <div class="row gap">
              ${actionButton('withdraw', '撤回整个实例', 'danger')}
            </div>
          </div>
        </div>
      </section>` : `
      <section class="action-section">
        <div class="section-heading"><h3>历史任务</h3><p>该任务已结束，可查看实例轨迹或尝试动作级撤回（RECALL）。</p></div>
        <div class="action-grid">
          <div class="action-card">
            <h4>${icon('history')}动作撤回</h4>
            <p class="hint">仅原操作人、且下游未被触碰时允许；失败会返回 WF-3204。</p>
            <label class="field"><span>撤回原因</span><input id="recall-reason" placeholder="例如：误点同意"></label>
            ${actionButton('recall', `${icon('history')}撤回该操作`, 'danger')}
          </div>
          <div class="action-card">
            <h4>${icon('play')}查看实例</h4>
            <p class="hint">查看活跃节点图、变量、流转记录与子流程。</p>
            <button class="btn primary" data-open-instance="${esc(task.instanceId)}">${icon('play')}打开实例运行图</button>
          </div>
        </div>
      </section>`}
    </div>`;

  const drawerRef = drawer({
    title: '任务处理',
    subtitle: `${task.nodeName || task.nodeDefKey || '审批任务'} · ${TASK_STATUS_NAME[task.status] || task.status}`,
    body,
    width: '1080px',
    onClose: () => clearTaskIdFromHash(),
  });
  const root = drawerRef.body;
  root.querySelectorAll('[data-open-instance]').forEach((el) => el.addEventListener('click', () => {
    drawerRef.close();
    navigate('instances', { instanceId: el.dataset.openInstance });
  }));
  let submitting = false;
  const actionButtons = Array.from(root.querySelectorAll('[data-task-action]'));
  actionButtons.forEach((el) => el.addEventListener('click', async () => {
    if (submitting) return;
    submitting = true;
    const action = el.dataset.taskAction;
    const prevHtml = el.innerHTML;
    actionButtons.forEach((btn) => { btn.disabled = true; });
    el.textContent = '处理中…';
    try {
      await executeTaskAction(action, task, root);
    } catch (error) {
      fail(error);
      el.innerHTML = prevHtml;
      actionButtons.forEach((btn) => { btn.disabled = false; });
      submitting = false;
      return;
    }
    clearTaskIdFromHash();
    drawerRef.close();
    try {
      if (state.route === 'tasks') {
        applyOptimisticTaskAction(action, task);
        await rerender();
      } else if (state.refresh) {
        await state.refresh({ action, task });
      }
    } catch (refreshError) {
      fail(refreshError);
    }
  }));
  return drawerRef;
}

async function executeTaskAction(action, task, root) {
  const opinion = root.querySelector('#task-opinion')?.value || '';
  const targetUser = Number(root.querySelector('#task-target-user')?.value);
  const targetNode = root.querySelector('#task-target-node')?.value;
  const position = root.querySelector('#task-position')?.value || 'AFTER';
  if (action === 'approve') {
    const raw = root.querySelector('#task-variables')?.value.trim();
    const variables = raw ? safeJsonParse(raw) : {};
    if (raw && variables === null) throw new Error('变量不是合法 JSON');
    await post('/api/v1/tasks/' + task.id + '/approve', {
      commandId: commandId('approve'), opinion, ...(raw ? { variables } : {}),
    });
    success('已通过');
  } else if (action === 'reject') {
    await post('/api/v1/tasks/' + task.id + '/reject', { commandId: commandId('reject'), opinion });
    success('已驳回');
  } else if (action === 'transfer') {
    if (!targetUser) throw new Error('请输入转办目标人员 ID');
    await post('/api/v1/tasks/' + task.id + '/transfer', { commandId: commandId('transfer'), targetAssigneeId: targetUser });
    success('已转办');
  } else if (action === 'add-sign') {
    if (!targetUser) throw new Error('请输入加签目标人员 ID');
    await post('/api/v1/instances/' + task.instanceId + '/add-sign', {
      commandId: commandId('add-sign'), taskId: task.id, targetAssigneeId: targetUser, position,
    });
    success('已加签');
  } else if (action === 'reject-to-node' || action === 'jump-to-node') {
    if (!targetNode) throw new Error('请选择目标节点');
    await post('/api/v1/tasks/' + task.id + '/' + action, {
      commandId: commandId(action), targetNodeDefKey: targetNode, opinion,
    });
    success(action === 'jump-to-node' ? '已跳审' : '已退回');
  } else if (action === 'recall') {
    const reason = root.querySelector('#recall-reason')?.value || root.querySelector('#task-opinion')?.value || '';
    await post('/api/v1/tasks/' + task.id + '/recall', { commandId: commandId('recall'), reason });
    success('已撤回该操作');
  } else if (action === 'withdraw') {
    await post('/api/v1/instances/' + task.instanceId + '/withdraw', { commandId: commandId('withdraw') });
    success('已撤回整个实例');
  }
}
