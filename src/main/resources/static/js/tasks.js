/** 任务中心：按流程/处理人/状态查询任务，抽屉内完成审批、转办、加签、退回、跳审与撤回。 */
import { get, post, toast, success, fail, safeGet, getTaskActionContext, resubmitTask, batchApproveTasks, batchRejectTasks } from './api.js';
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
  searchTaskId: '',
  processDefId: '',
  assigneeId: '',
  status: '',
  instanceId: '',
  includeDelegated: true,
  limit: 50,
};
let taskRows = [];
let cursor = null;
let loadingMore = false;
let loadSeq = 0;
let selectedTaskIds = new Set();

export async function render(params = {}) {
  setPage('任务中心', '按流程、处理人和状态定位任务，并完成审批操作');
  filters = {
    searchTaskId: params.searchTaskId || '',
    processDefId: params.processDefId || '',
    assigneeId: params.assigneeId || '',
    status: params.status || '',
    instanceId: params.instanceId || '',
    includeDelegated: params.includeDelegated !== 'false',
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
  if (filters.searchTaskId && !/^\d+$/.test(filters.searchTaskId)) {
    toast('任务 ID 必须是数字', 'error');
    return false;
  }
  if (filters.instanceId && !/^\d+$/.test(filters.instanceId)) {
    toast('实例 ID 必须是数字', 'error');
    return false;
  }
  if (filters.assigneeId && !/^\d+$/.test(filters.assigneeId)) {
    toast('处理人 ID 必须是数字', 'error');
    return false;
  }
  const seq = ++loadSeq;
  if (!reset) loadingMore = true;
  try {
    const prevCursor = reset ? null : cursor;
    let rows;
    if (filters.instanceId) {
      rows = await get(`/api/v1/instances/${filters.instanceId}/tasks?includeSubProcess=true`);
      if (filters.searchTaskId) rows = rows.filter((task) => String(task.id) === String(filters.searchTaskId));
      if (filters.status !== '') rows = rows.filter((task) => Number(task.status) === Number(filters.status));
      if (filters.assigneeId) rows = rows.filter((task) => String(task.assigneeId) === String(filters.assigneeId));
    } else {
      const q = new URLSearchParams();
      if (filters.searchTaskId) q.set('taskId', filters.searchTaskId);
      if (filters.processDefId) q.set('processDefId', filters.processDefId);
      if (filters.assigneeId) q.set('assigneeId', filters.assigneeId);
      if (filters.status !== '') q.set('status', filters.status);
      if (filters.includeDelegated && filters.assigneeId) q.set('includeDelegated', 'true');
      if (!filters.searchTaskId && prevCursor && !reset) q.set('beforeId', prevCursor);
      q.set('limit', filters.limit);
      rows = await get('/api/v1/tasks?' + q.toString());
    }
    if (seq !== loadSeq) return false;
    const nextRows = Array.isArray(rows) ? rows : [];
    const exactSingle = Boolean(filters.instanceId || filters.searchTaskId);
    if (reset) {
      taskRows = nextRows;
      cursor = !exactSingle && taskRows.length ? taskRows[taskRows.length - 1].id : null;
    } else {
      taskRows = [...taskRows, ...nextRows];
      if (!exactSingle && nextRows.length) cursor = nextRows[nextRows.length - 1].id;
    }
    const pendingIds = new Set(taskRows.filter((t) => Number(t.status) === 0).map((t) => String(t.id)));
    selectedTaskIds = new Set([...selectedTaskIds].filter((id) => pendingIds.has(id)));
    return true;
  } finally {
    if (!reset) loadingMore = false;
  }
}

function renderPage(view, defs) {
  const processOptions = [
    '<option value="">全部流程</option>',
    ...defs.filter((d) => Number(d.status) !== 2).map((d) =>
      `<option value="${esc(d.id)}" ${String(filters.processDefId) === String(d.id) ? 'selected' : ''}>${esc(defOptionLabel(d))}${Number(d.status) === 1 ? '' : '（已停用）'}</option>`),
  ].join('');
  const pendingRows = taskRows.filter((t) => Number(t.status) === 0);
  const allPendingSelected = pendingRows.length > 0 && pendingRows.every((t) => selectedTaskIds.has(String(t.id)));
  const selectedCount = selectedTaskIds.size;
  view.innerHTML = `
    <div class="page-stack">
      <section class="toolbar-card task-toolbar">
        <div class="toolbar-left">
          <label class="search-field">${icon('flow')}<select id="filter-process">${processOptions}</select></label>
          <label class="search-field compact">${icon('task')}<input id="filter-assignee" value="${esc(filters.assigneeId)}" placeholder="处理人 ID" inputmode="numeric"></label>
          <label class="search-field compact">${icon('filter')}<select id="filter-status">${STATUS_OPTIONS.map((s) =>
            `<option value="${s.value}" ${String(filters.status) === s.value ? 'selected' : ''}>${s.label}</option>`).join('')}</select></label>
          <label class="search-field compact">${icon('layers')}<input id="filter-instance" value="${esc(filters.instanceId)}" placeholder="实例 ID（可选）" inputmode="numeric"></label>
          <label class="search-field compact">${icon('search')}<input id="filter-task" value="${esc(filters.searchTaskId)}" placeholder="任务 ID（可选）" inputmode="numeric"></label>
          <label class="check-inline" title="查询处理人待办时自动合并其作为单跳代理人可代办的任务"><input type="checkbox" id="filter-delegated" ${filters.includeDelegated ? 'checked' : ''}><span>含代理待办</span></label>
        </div>
        <div class="toolbar-actions">
          <button class="btn ghost" data-action="mine">${icon('task')}我的待办（含代理）</button>
          <button class="btn primary" data-action="apply">${icon('search')}查询</button>
        </div>
      </section>

      <section class="card table-card">
        <div class="card-head">
          <div><h2>任务列表</h2><p>${taskRows.length} 条${cursor ? ' · 可继续加载' : ''}${filters.searchTaskId ? ' · 按任务 ID 精确查找' : ''}${filters.instanceId ? ' · 按实例过滤' : ''}${filters.processDefId && !filters.searchTaskId ? ' · 按流程查询走 DB 基线，刚产生的任务刷新后出现' : ''}${selectedCount ? ` · 已选 ${selectedCount} 条待办` : ''}</p></div>
          <div class="row gap">
            ${selectedCount ? `
              <button class="btn primary small" data-action="batch-approve">${icon('check')}批量通过 (${selectedCount})</button>
              <button class="btn danger small" data-action="batch-reject">${icon('close')}批量驳回 (${selectedCount})</button>
              <button class="btn ghost small" data-action="clear-selection">取消选择</button>
            ` : ''}
            <button class="btn ghost small" data-action="clear">清空过滤</button>
          </div>
        </div>
        ${taskRows.length ? `<div class="table-wrap"><table class="data-table tasks-table">
          <thead><tr><th style="width:40px;"><input type="checkbox" id="tasks-select-all" ${pendingRows.length ? '' : 'disabled'} ${allPendingSelected ? 'checked' : ''} title="全选当前页待办"></th><th>任务 ID</th><th>实例 ID</th><th>所属流程</th><th>节点</th><th>处理人</th><th>状态</th><th>创建时间</th><th class="actions-col">操作</th></tr></thead>
          <tbody>${taskRows.map((task) => {
            const isPending = Number(task.status) === 0;
            const checked = isPending && selectedTaskIds.has(String(task.id));
            return `
            <tr data-task="${esc(task.id)}">
              <td><input type="checkbox" class="task-row-check" data-task-check="${esc(task.id)}" ${isPending ? '' : 'disabled'} ${checked ? 'checked' : ''} aria-label="选择任务 ${esc(task.id)}"></td>
              <td>${idChip(task.id, { compact: true })}</td>
              <td><div class="id-link-group"><button type="button" class="link-btn" data-action="instance" data-instance="${esc(task.instanceId)}" title="打开实例详情">${esc(task.instanceId)}</button><button type="button" class="copy-mini" data-copy="${esc(task.instanceId)}" title="复制实例 ID" aria-label="复制实例 ID">${icon('copy')}</button></div></td>
              <td>${processMeta(task, findDefinition(task.processDefId))}</td>
              <td>${esc(task.nodeName || task.nodeDefKey || '—')}<small>${esc(task.nodeDefKey || '')}</small></td>
              <td>${esc(task.assigneeId ?? '—')}${task.delegated ? ` <span class="pill info">代理 ${esc(task.delegatedFromUserId)}</span>` : ''}${task.lockedByExclusiveDelegation ? ` <span class="pill warn">已独占委托→${esc(task.exclusiveDelegateUserId)}</span>` : ''}</td>
              <td>${statusPill(task.status, 'task')}</td>
              <td title="${esc(fmtDate(task.createdAt))}">${esc(relativeTime(task.createdAt))}</td>
              <td class="actions-col"><div class="row-actions">
                <button class="btn small ${isPending ? 'primary' : 'ghost'}" data-action="open-task" data-id="${esc(task.id)}">
                  ${isPending ? '处理' : '查看'}
                </button>
                <button class="btn small ghost" data-action="instance" data-instance="${esc(task.instanceId)}">实例</button>
              </div></td>
            </tr>`;
          }).join('')}</tbody>
        </table></div>
        ${taskRows.length >= filters.limit && !filters.instanceId && !filters.searchTaskId ? '<div class="load-more"><button class="btn ghost" data-action="more">加载更多</button></div>' : ''}`
        : emptyState('没有匹配任务',
          filters.searchTaskId || filters.processDefId || filters.assigneeId || filters.status || filters.instanceId
            ? (filters.searchTaskId ? '未找到匹配任务，可检查任务 ID 或清空过滤条件。' : '尝试放宽过滤条件，或清空过滤。')
            : '发起流程并到达审批节点后，任务会出现在这里。',
          '<button class="btn ghost" data-action="clear">清空过滤</button>')}
      </section>
    </div>`;

  view.querySelector('#filter-task')?.addEventListener('input', (e) => { filters.searchTaskId = e.target.value.trim(); });
  view.querySelector('#filter-process')?.addEventListener('change', (e) => { filters.processDefId = e.target.value; });
  view.querySelector('#filter-assignee')?.addEventListener('input', (e) => { filters.assigneeId = e.target.value.trim(); });
  view.querySelector('#filter-status')?.addEventListener('change', (e) => { filters.status = e.target.value; });
  view.querySelector('#filter-instance')?.addEventListener('input', (e) => { filters.instanceId = e.target.value.trim(); });
  view.querySelector('#filter-delegated')?.addEventListener('change', (e) => { filters.includeDelegated = e.target.checked; });
  ['#filter-task', '#filter-assignee', '#filter-instance'].forEach((selector) => {
    view.querySelector(selector)?.addEventListener('keydown', (e) => {
      if (e.key === 'Enter') {
        e.preventDefault();
        rerender();
      }
    });
  });
  view.querySelector('#tasks-select-all')?.addEventListener('change', (e) => {
    if (e.target.checked) {
      pendingRows.forEach((t) => selectedTaskIds.add(String(t.id)));
    } else {
      pendingRows.forEach((t) => selectedTaskIds.delete(String(t.id)));
    }
    renderPage(view, defs);
  });
  view.querySelectorAll('[data-task-check]').forEach((chk) => {
    chk.addEventListener('click', (e) => e.stopPropagation());
    chk.addEventListener('change', (e) => {
      e.stopPropagation();
      const id = chk.dataset.taskCheck;
      if (chk.checked) selectedTaskIds.add(id);
      else selectedTaskIds.delete(id);
      renderPage(view, defs);
    });
  });
  view.querySelectorAll('[data-action]').forEach((el) => el.addEventListener('click', async (event) => {
    event.stopPropagation();
    const action = el.dataset.action;
    if (action === 'refresh') await rerender();
    else if (action === 'apply') await rerender();
    else if (action === 'mine') { filters.assigneeId = localStorage.getItem('flow.operatorId') || '88'; filters.status = '0'; filters.includeDelegated = true; await rerender(); }
    else if (action === 'clear') { selectedTaskIds.clear(); filters = { searchTaskId: '', processDefId: '', assigneeId: '', status: '', instanceId: '', includeDelegated: true, limit: 50 }; await rerender(); }
    else if (action === 'clear-selection') { selectedTaskIds.clear(); renderPage(view, defs); }
    else if (action === 'batch-approve') openBatchModal('approve');
    else if (action === 'batch-reject') openBatchModal('reject');
    else if (action === 'more') {
      const applied = await loadTasks(false);
      if (applied && state.route === 'tasks') renderPage(view, defs);
    } else if (action === 'open-task') await openTask(el.dataset.id);
    else if (action === 'instance') navigate('instances', { instanceId: el.dataset.instance });
  }));
  view.querySelectorAll('tr[data-task]').forEach((row) => row.addEventListener('click', (event) => {
    if (event.target.closest('button, a, input, [data-copy]') || window.getSelection()?.toString()) return;
    openTask(row.dataset.task);
  }));
}

function openBatchModal(mode) {
  const ids = [...selectedTaskIds];
  if (!ids.length) return;
  const isApprove = mode === 'approve';
  const body = `<div class="form-grid single">
    <p class="hint">即将对已选的 <strong>${ids.length}</strong> 条待办任务执行批量${isApprove ? '通过' : '驳回'}（同实例严格串行、跨实例并发处理，保证任务状态与审计不乱序）。</p>
    <label class="field"><span>统一${isApprove ? '审批' : '驳回'}意见 <em>可选</em></span><textarea id="batch-opinion" rows="3" placeholder="可选，写入每条任务的审计记录"></textarea></label>
    ${isApprove ? `<label class="field"><span>统一更新变量 JSON <em>可选</em></span><textarea id="batch-variables" rows="3" spellcheck="false" placeholder='{"approved": true}'></textarea></label>` : ''}
  </div>`;
  let submitting = false;
  const dlg = modal({
    title: isApprove ? `批量通过 (${ids.length})` : `批量驳回 (${ids.length})`,
    body,
    width: '520px',
    actions: [
      { label: '取消', className: 'btn ghost' },
      {
        label: isApprove ? '确认批量通过' : '确认批量驳回',
        className: isApprove ? 'btn primary' : 'btn danger',
        onClick: async () => {
          if (submitting) return false;
          const opinion = dlg.dialog.querySelector('#batch-opinion')?.value || '';
          const rawVars = isApprove ? (dlg.dialog.querySelector('#batch-variables')?.value.trim() || '') : '';
          const variables = rawVars ? safeJsonParse(rawVars) : null;
          if (rawVars && variables === null) {
            toast('变量不是合法 JSON', 'error');
            return false;
          }
          submitting = true;
          try {
            const payload = {
              commandId: commandId(isApprove ? 'batch-approve' : 'batch-reject'),
              taskIds: ids,
              opinion,
              ...(isApprove && rawVars ? { variables } : {}),
            };
            const res = isApprove ? await batchApproveTasks(payload) : await batchRejectTasks(payload);
            const results = Array.isArray(res?.results) ? res.results : [];
            const succeededIds = new Set(results.filter((r) => r.success).map((r) => String(r.taskId)));
            const terminalIds = new Set(results.filter((r) => !r.success && r.errorCode === 'WF-3203').map((r) => String(r.taskId)));
            if (succeededIds.size || terminalIds.size) {
              const nextStatus = isApprove ? 1 : 2;
              taskRows = taskRows.map((row) => {
                const rid = String(row.id);
                if (succeededIds.has(rid)) return { ...row, status: nextStatus };
                if (terminalIds.has(rid)) return { ...row, status: 4 };
                return row;
              });
              if (filters.status !== '') {
                taskRows = taskRows.filter((row) => Number(row.status) === Number(filters.status));
              }
            }
            selectedTaskIds.clear();
            // 立即重绘列表 DOM，不等后端再次查询返回，防止关闭弹框瞬间用户仍点击旧待办
            const viewEl = document.getElementById('view');
            if (viewEl && state.route === 'tasks') renderPage(viewEl, state.defs || []);
            const failedItems = results.filter((r) => !r.success);
            if (failedItems.length === 0) {
              success(`批量${isApprove ? '通过' : '驳回'}完成：成功 ${res?.succeeded ?? ids.length} 条`);
            } else {
              toast(`批量${isApprove ? '通过' : '驳回'}：成功 ${res?.succeeded ?? 0} 条，失败 ${failedItems.length} 条`, 'error');
              modal({
                title: `批量处理结果（成功 ${res?.succeeded ?? 0} / 失败 ${failedItems.length}）`,
                width: '640px',
                body: `<div class="table-wrap"><table class="data-table"><thead><tr><th>任务 ID</th><th>错误码</th><th>失败原因</th></tr></thead><tbody>
                  ${failedItems.map((item) => `<tr><td><code>${esc(item.taskId)}</code></td><td>${esc(item.errorCode || '—')}</td><td>${esc(item.errorMessage || '处理失败')}</td></tr>`).join('')}
                </tbody></table></div>`,
                actions: [{ label: '知道了', className: 'btn primary' }],
              });
            }
            await rerender();
            return true;
          } catch (error) {
            fail(error);
            submitting = false;
            return false;
          }
        },
      },
    ],
  });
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
  resubmit: 1,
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
    const actionContext = Number(task.status) === 0 ? await getTaskActionContext(task.id) : null;
    const taskFormView = await safeGet('/api/v1/tasks/' + task.id + '/form', null);
    return renderTaskDrawer(task, instance, definition, parentDef, actionContext, taskFormView);
  } catch (error) {
    fail(error);
    return null;
  }
}

function actionButton(action, label, cls = '') {
  return `<button class="btn ${cls}" data-task-action="${action}">${label}</button>`;
}

function renderTaskDrawer(task, instance, definition, parentDef, actionContext = null, taskFormView = null) {
  const pending = Number(task.status) === 0;
  const isStartReturnTask = Boolean(actionContext?.isStartReturnTask);
  const returnPolicy = actionContext?.returnPolicy || { mode: 'SEQUENTIAL', fixedTargetNodeKey: '', assigneeMode: 'CONFIGURED_ASSIGNEES' };
  const isFixedReturn = Boolean(returnPolicy.fixedTargetNodeKey);
  const returnModeLabel = (mode) => mode === 'DIRECT_RETURN' ? '退回后直送' : (mode === 'USER_SELECT' ? '用户选择流向' : '退回后顺序执行');

  const jumpNodes = (definition?.doc?.nodes || []).filter((n) => n.type === 'APPROVAL');
  const parentNodes = (parentDef?.doc?.nodes || []).filter((n) => n.type === 'APPROVAL');
  const jumpNodeOptions = [
    ...jumpNodes.map((n) => `<option value="${esc(n.key)}">${esc(n.name || n.key)}（${esc(n.key)}）</option>`),
    ...parentNodes.map((n) => `<option value="${esc(n.key)}">主流程：${esc(n.name || n.key)}（${esc(n.key)}）</option>`),
  ].join('');

  const allowedReturnTargets = Array.isArray(actionContext?.allowedReturnTargets)
    ? actionContext.allowedReturnTargets
    : [];
  const returnTargetOptions = [
    ...allowedReturnTargets.map((t) => `<option value="${esc(t.nodeKey)}">${esc(t.isStartNode ? '【开始】' : '')}${esc(t.nodeName || t.nodeKey)}（${esc(t.nodeKey)}）</option>`),
    ...parentNodes.map((n) => `<option value="${esc(n.key)}">主流程：${esc(n.name || n.key)}（${esc(n.key)}）</option>`),
  ].join('');

  const procKey = task.processDefKey || definition?.keyName || '';
  const procName = task.processDefName || definition?.name || procKey || '流程实例';
  const procVer = task.definitionVersion ?? instance?.definitionVersion ?? definition?.version;

  const hasDesignationPopup = Array.isArray(actionContext?.designationRules)
    && actionContext.designationRules.length > 0
    && (actionContext.designationTriggerMode === 'EVERY_APPROVER' || actionContext.willCompleteNodeOnApprove);

  const actionSectionHtml = !pending ? `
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
      </section>` : isStartReturnTask ? `
      <section class="action-section">
        <div class="section-heading">
          <h3>已退回至开始节点</h3>
          <p>流程当前停留在开始节点，仅允许发起人<strong>重新提交</strong>或<strong>终止流程</strong>。</p>
        </div>
        <div class="action-grid">
          <div class="action-card primary-card">
            <h4>${icon('check')}重新提交</h4>
            <p class="hint">
              ${actionContext?.startReturnFromNodeName ? `由【${esc(actionContext.startReturnFromNodeName)}】退回。` : ''}
              提交后将按<strong>${actionContext?.startReturnMode === 'DIRECT_RETURN' ? '直送回退回节点' : '流程顺序重新执行'}</strong>。
            </p>
            <label class="field"><span>重新提交说明</span><textarea id="task-opinion" rows="3" placeholder="可选，写入审计记录"></textarea></label>
            <label class="field"><span>更新流程变量 JSON <em>可选</em></span><textarea id="task-variables" rows="3" spellcheck="false" placeholder='{"amount": 150}'></textarea></label>
            <div class="row gap">
              ${actionButton('resubmit', `${icon('check')}重新提交`, 'primary')}
            </div>
          </div>
          <div class="action-card danger-card">
            <h4>${icon('admin')}终止流程</h4>
            <p class="hint">终止整个流程实例并取消当前待办（不可自动恢复）。</p>
            <div class="row gap">
              ${actionButton('withdraw', '终止流程', 'danger')}
            </div>
          </div>
        </div>
      </section>` : `
      <section class="action-section">
        <div class="section-heading"><h3>处理任务</h3><p>操作会携带 commandId + X-Operator-Id，重复提交由幂等守卫收敛。</p></div>
        <div class="action-grid">
          <div class="action-card primary-card">
            <h4>${icon('check')}通过 / 驳回</h4>
            ${hasDesignationPopup ? `<p class="hint">点击「通过」时将弹出<strong>后续指派</strong>窗口（${actionContext.designationRules.length} 条规则）。</p>` : ''}
            <label class="field"><span>审批意见</span><textarea id="task-opinion" rows="3" placeholder="可选，写入审计记录"></textarea></label>
            <label class="field"><span>通过时更新变量 JSON <em>可选</em></span><textarea id="task-variables" rows="3" spellcheck="false" placeholder='{"amount": 150}'></textarea></label>
            <div class="row gap">
              ${actionButton('approve', `${icon('check')}${hasDesignationPopup ? '通过并指派' : '通过'}`, 'primary')}
              ${actionButton('reject', `${icon('close')}驳回`, 'danger')}
            </div>
          </div>

          <div class="action-card">
            <h4>${icon('arrow')}转办 / 加签</h4>
            <label class="field"><span>目标人员 ID</span><input id="task-target-user" type="number" placeholder="例如 102"></label>
            <div class="row gap">
              ${actionButton('transfer', '转办', 'ghost')}
              <select id="task-position" class="compact-select" aria-label="加签策略"><option value="PARALLEL">并行加签</option><option value="BEFORE">前加签（加签人先审批）</option><option value="AFTER">后加签（当前人先审批）</option></select>
              <select id="task-reject-policy" class="compact-select" aria-label="加签拒绝处置"><option value="TERMINATE">拒绝即结束</option><option value="HANDOFF_TO_ADDER">拒绝后由加签人最终决定</option></select>
              ${actionButton('add-sign', '加签', 'ghost')}
            </div>
          </div>

          <div class="action-card">
            <h4>${icon('layers')}退回节点</h4>
            <p class="hint">流向策略：<strong>${esc(returnModeLabel(returnPolicy.mode))}</strong> · 审批人：<strong>${returnPolicy.assigneeMode === 'HISTORICAL_APPROVERS' ? '原实际审批人' : '节点配置人员'}</strong></p>
            ${isFixedReturn
              ? `<label class="field"><span>固定退回目标</span><input id="task-return-target" value="${esc(returnPolicy.fixedTargetNodeKey)}" readonly></label>`
              : `<label class="field"><span>退回目标（历史节点 + 开始节点）</span><select id="task-return-target">${returnTargetOptions || '<option value="">无可选退回目标</option>'}</select></label>`}
            ${returnPolicy.mode === 'USER_SELECT'
              ? `<label class="field"><span>退回后流向</span><select id="task-return-mode">
                  <option value="DIRECT_RETURN">退回后直送回本节点</option>
                  <option value="SEQUENTIAL">退回后顺序向后执行</option>
                </select></label>`
              : ''}
            <div class="row gap">
              ${actionButton('reject-to-node', '退回', 'ghost')}
            </div>
          </div>

          <div class="action-card">
            <h4>${icon('layers')}人工跳审</h4>
            <label class="field"><span>目标审批节点</span><select id="task-jump-target">${jumpNodeOptions || '<option value="">当前流程没有可选择的审批节点</option>'}</select></label>
            <div class="row gap">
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
      </section>`;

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
      ${task.delegated ? `<div class="delegation-tip">${icon('delegate')}<span>当前任务为<strong>委托代办</strong>：你正在代理用户 <strong>${esc(task.delegatedFromUserId)}</strong> 处理${task.delegationRuleId ? `（命中规则 #${esc(task.delegationRuleId)}）` : ''}，操作记录将同时保留你与被代理人身份。</span></div>` : ''}
      ${task.lockedByExclusiveDelegation ? `<div class="delegation-tip warn">${icon('delegate')}<span>该任务已<strong>独占委托</strong>给用户 <strong>${esc(task.exclusiveDelegateUserId)}</strong>，生效期间原审批人本人不可执行审批操作。</span></div>` : ''}
      ${taskFormView?.hasForm ? `<section class="card" style="padding:14px;"><h4 style="margin:0 0 10px;">业务表单（${esc(taskFormView.formKey)} v${esc(taskFormView.formVersion)}）</h4><div id="task-drawer-form-mount"></div></section>` : ''}
      ${actionSectionHtml}
    </div>`;

  const drawerRef = drawer({
    title: '任务处理',
    subtitle: `${task.nodeName || task.nodeDefKey || '审批任务'} · ${TASK_STATUS_NAME[task.status] || task.status}`,
    body,
    width: '1080px',
    onClose: () => clearTaskIdFromHash(),
  });
  const root = drawerRef.body;
  let taskFormRenderer = null;
  if (taskFormView?.hasForm && taskFormView?.schema) {
    const mountEl = root.querySelector('#task-drawer-form-mount');
    if (mountEl) {
      import('./form-renderer.js').then((mod) => {
        taskFormRenderer = mod.mountFormRenderer(mountEl, taskFormView, { readOnly: !pending });
      }).catch((err) => console.warn('mount form renderer failed', err));
    }
  }
  root.querySelectorAll('[data-open-instance]').forEach((el) => el.addEventListener('click', () => {
    drawerRef.close();
    navigate('instances', { instanceId: el.dataset.openInstance });
  }));
  let submitting = false;
  const actionButtons = Array.from(root.querySelectorAll('[data-task-action]'));
  actionButtons.forEach((el) => el.addEventListener('click', async () => {
    if (submitting) return;
    const action = el.dataset.taskAction;
    if (action === 'approve' && hasDesignationPopup) {
      const designations = await openDesignationModal(actionContext.designationRules);
      if (designations === null) return;
      submitting = true;
      const prevHtml = el.innerHTML;
      actionButtons.forEach((btn) => { btn.disabled = true; });
      el.textContent = '处理中…';
      try {
        await executeTaskAction(action, task, root, { designations, returnPolicy, formRenderer: taskFormRenderer, baseRevisionId: taskFormView?.currentRevisionId });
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
      return;
    }
    submitting = true;
    const prevHtml = el.innerHTML;
    actionButtons.forEach((btn) => { btn.disabled = true; });
    el.textContent = '处理中…';
    try {
      await executeTaskAction(action, task, root, { returnPolicy, formRenderer: taskFormRenderer, baseRevisionId: taskFormView?.currentRevisionId });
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

function openDesignationModal(rules) {
  return new Promise((resolve) => {
    let settled = false;
    const finish = (value) => {
      if (settled) return;
      settled = true;
      resolve(value);
    };
    const body = `<div class="form-grid single">
      <p class="hint">请确认以下后续节点指派（再次指派将以最新提交为准，网关指派优先级高于条件表达式）：</p>
      ${rules.map((rule, idx) => {
        const current = Array.isArray(rule.currentValues) ? rule.currentValues.map(String) : [];
        const currentSet = new Set(current);
        const title = `${esc(rule.targetNodeName || rule.targetNodeKey)}（${esc(rule.targetNodeKey)}）`;
        const badge = rule.required ? '<span class="pill warn" style="margin-left:6px;">必填</span>' : '';
        if (rule.designationType === 'GATEWAY_BRANCH') {
          const branches = Array.isArray(rule.gatewayBranches) ? rule.gatewayBranches : [];
          const inputType = rule.multiple ? 'checkbox' : 'radio';
          return `<div class="action-card" style="padding:12px;">
            <h4 style="margin:0 0 8px;">网关分支指派：${title}${badge}</h4>
            <div style="display:flex;flex-direction:column;gap:6px;">
              ${branches.map((b) => `<label class="check-row">
                <input type="${inputType}" name="des-gw-${idx}" data-des-idx="${idx}" value="${esc(b.targetNodeKey)}" ${currentSet.has(String(b.targetNodeKey)) ? 'checked' : ''}>
                <span>${esc(b.targetNodeName || b.targetNodeKey)}（${esc(b.targetNodeKey)}）${b.condition ? ` · <code>${esc(b.condition)}</code>` : ' · 默认分支'}</span>
              </label>`).join('') || '<p class="hint">该网关暂无可选出边</p>'}
            </div>
          </div>`;
        }
        const candidates = Array.isArray(rule.candidateAssigneeIds) ? rule.candidateAssigneeIds : [];
        if (candidates.length) {
          const inputType = rule.multiple ? 'checkbox' : 'radio';
          return `<div class="action-card" style="padding:12px;">
            <h4 style="margin:0 0 8px;">审批人指派：${title}${badge}</h4>
            <div style="display:flex;flex-wrap:wrap;gap:10px;">
              ${candidates.map((cid) => `<label class="check-row">
                <input type="${inputType}" name="des-user-${idx}" data-des-idx="${idx}" value="${esc(cid)}" ${currentSet.has(String(cid)) ? 'checked' : ''}>
                <span>人员 ${esc(cid)}</span>
              </label>`).join('')}
            </div>
          </div>`;
        }
        if (rule.candidateRestricted) {
          return `<div class="action-card" style="padding:12px;">
            <h4 style="margin:0 0 8px;">审批人指派：${title}${badge}</h4>
            <p class="hint">该规则已限制为候选审批人，但目标节点当前没有配置可选人员。请返回设计器补充目标节点审批人或手工候选名单。</p>
          </div>`;
        }
        return `<div class="action-card" style="padding:12px;">
          <h4 style="margin:0 0 8px;">审批人指派：${title}${badge}</h4>
          <label class="field">
            <span>${rule.multiple ? '审批人 ID（逗号分隔）' : '审批人 ID（单个）'}</span>
            <input data-des-input="${idx}" value="${esc(current.join(', '))}" placeholder="${rule.multiple ? '例如 201, 202' : '例如 201'}">
          </label>
        </div>`;
      }).join('')}
    </div>`;

    const dlg = modal({
      title: '后续节点动态指派',
      body,
      width: '620px',
      onClose: () => finish(null),
      actions: [
        { label: '取消', className: 'btn ghost', onClick: () => { finish(null); return true; } },
        {
          label: '确认并审批通过',
          className: 'btn primary',
          onClick: () => {
            const result = [];
            for (let idx = 0; idx < rules.length; idx++) {
              const rule = rules[idx];
              let values = [];
              const checked = Array.from(dlg.dialog.querySelectorAll(`[data-des-idx="${idx}"]:checked`));
              if (checked.length) {
                values = checked.map((c) => c.value).filter(Boolean);
              } else {
                const textInput = dlg.dialog.querySelector(`[data-des-input="${idx}"]`);
                if (textInput && textInput.value.trim()) {
                  values = textInput.value.split(/[,\s]+/).map((v) => v.trim()).filter(Boolean);
                }
              }
              if (rule.required && !values.length) {
                toast(`请先完成必填指派：${rule.targetNodeName || rule.targetNodeKey}`, 'error');
                return false;
              }
              if (!rule.multiple && values.length > 1) {
                toast(`${rule.targetNodeName || rule.targetNodeKey} 仅允许单选`, 'error');
                return false;
              }
              if (values.length) {
                result.push({
                  targetNodeKey: rule.targetNodeKey,
                  designationType: rule.designationType,
                  values,
                });
              }
            }
            finish(result);
            return true;
          },
        },
      ],
    });
  });
}

async function executeTaskAction(action, task, root, ctx = {}) {
  const opinion = root.querySelector('#task-opinion')?.value || '';
  const targetUser = Number(root.querySelector('#task-target-user')?.value);
  const returnTarget = root.querySelector('#task-return-target')?.value;
  const jumpTarget = root.querySelector('#task-jump-target')?.value;
  const returnMode = root.querySelector('#task-return-mode')?.value || null;
  const position = root.querySelector('#task-position')?.value || 'AFTER';
  const rejectPolicy = root.querySelector('#task-reject-policy')?.value || 'TERMINATE';
  if (action === 'approve') {
    let formExtra = {};
    if (ctx.formRenderer) {
      const check = ctx.formRenderer.validate(false);
      if (!check.valid) throw new Error(check.message);
      const patch = ctx.formRenderer.getPatch();
      if (Object.keys(patch).length) {
        formExtra = { formPatch: patch, ...(ctx.baseRevisionId ? { baseRevisionId: ctx.baseRevisionId } : {}) };
      }
    }
    const raw = root.querySelector('#task-variables')?.value.trim();
    const variables = raw ? safeJsonParse(raw) : {};
    if (raw && variables === null) throw new Error('变量不是合法 JSON');
    const designations = Array.isArray(ctx.designations) && ctx.designations.length ? ctx.designations : null;
    await post('/api/v1/tasks/' + task.id + '/approve', {
      commandId: commandId('approve'),
      opinion,
      ...(raw ? { variables } : {}),
      ...(designations ? { designations } : {}),
      ...formExtra,
    });
    success('已通过');
  } else if (action === 'resubmit') {
    let formExtra = {};
    if (ctx.formRenderer) {
      const check = ctx.formRenderer.validate(false);
      if (!check.valid) throw new Error(check.message);
      const patch = ctx.formRenderer.getPatch();
      if (Object.keys(patch).length) {
        formExtra = { formPatch: patch, ...(ctx.baseRevisionId ? { baseRevisionId: ctx.baseRevisionId } : {}) };
      }
    }
    const raw = root.querySelector('#task-variables')?.value.trim();
    const variables = raw ? safeJsonParse(raw) : {};
    if (raw && variables === null) throw new Error('变量不是合法 JSON');
    await resubmitTask(task.id, {
      commandId: commandId('resubmit'),
      opinion,
      ...(raw ? { variables } : {}),
      ...formExtra,
    });
    success('已重新提交');
  } else if (action === 'reject') {
    let formExtra = {};
    if (ctx.formRenderer) {
      const check = ctx.formRenderer.validate(true);
      if (!check.valid) throw new Error(check.message);
      const patch = ctx.formRenderer.getPatch();
      if (Object.keys(patch).length) {
        formExtra = { formPatch: patch, ...(ctx.baseRevisionId ? { baseRevisionId: ctx.baseRevisionId } : {}) };
      }
    }
    await post('/api/v1/tasks/' + task.id + '/reject', { commandId: commandId('reject'), opinion, ...formExtra });
    success('已驳回');
  } else if (action === 'transfer') {
    if (!targetUser) throw new Error('请输入转办目标人员 ID');
    await post('/api/v1/tasks/' + task.id + '/transfer', { commandId: commandId('transfer'), targetAssigneeId: targetUser });
    success('已转办');
  } else if (action === 'add-sign') {
    if (!targetUser) throw new Error('请输入加签目标人员 ID');
    await post('/api/v1/instances/' + task.instanceId + '/add-sign', {
      commandId: commandId('add-sign'), taskId: task.id, targetAssigneeId: targetUser,
      // position 保留给旧服务端审计；strategy 驱动新版顺序状态机。
      position: position === 'BEFORE' ? 'BEFORE' : 'AFTER', strategy: position,
      rejectPolicy: position === 'PARALLEL' ? 'TERMINATE' : rejectPolicy,
    });
    success('已加签');
  } else if (action === 'reject-to-node') {
    if (!returnTarget) throw new Error('请选择退回目标节点');
    await post('/api/v1/tasks/' + task.id + '/reject-to-node', {
      commandId: commandId('reject-to-node'),
      targetNodeDefKey: returnTarget,
      opinion,
      ...(returnMode ? { returnMode } : {}),
    });
    success('已退回');
  } else if (action === 'jump-to-node') {
    if (!jumpTarget) throw new Error('请选择跳审目标节点');
    await post('/api/v1/tasks/' + task.id + '/jump-to-node', {
      commandId: commandId('jump-to-node'), targetNodeDefKey: jumpTarget, opinion,
    });
    success('已跳审');
  } else if (action === 'recall') {
    const reason = root.querySelector('#recall-reason')?.value || root.querySelector('#task-opinion')?.value || '';
    await post('/api/v1/tasks/' + task.id + '/recall', { commandId: commandId('recall'), reason });
    success('已撤回该操作');
  } else if (action === 'withdraw') {
    await post('/api/v1/instances/' + task.instanceId + '/withdraw', { commandId: commandId('withdraw') });
    success('已终止流程');
  }
}
