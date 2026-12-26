/**
 * 用户端个人工作台（待办 / 已办 / 我发起的 / 抄送预留 / 发起申请）。
 *
 * 约定：
 * - 不做后台轮询；所有状态在操作、切 tab、切换用户或点击刷新时定点更新。
 * - 身份严格通过 identity.js 透传 X-Operator-Id，不向后端传递 assigneeId。
 * - 打开审批抽屉时自动调用 /api/v1/my/tasks/{id}/read 标记已读，并即时更新角标。
 * - 审批区支持 SPLIT（左右分栏）/ STACK（上下分栏）切换，并记住用户偏好。
 */
import {
  get,
  post,
  success,
  fail,
  toast,
  safeGet,
  getTaskActionContext,
  resubmitTask,
  batchApproveTasks,
  batchRejectTasks,
  getMySummary,
  getMyTasks,
  getMyWorkItems,
  markMyTaskRead,
  markAllMyTasksRead,
} from './api.js';
import {
  getCurrentUserId,
  setCurrentUserId,
  getCurrentTenantId,
  onIdentityChange,
} from './identity.js';
import { modal, drawer, emptyState, idChip } from './ui.js';
import { esc, fmtDate, relativeTime, statusPill, TASK_STATUS_NAME, commandId, safeJsonParse } from './store.js';

const LAYOUT_KEY = 'flow.portal.layout';
let activeTab = 'TODO';
let readFilter = 'ALL';
let processDefId = '';
let keyword = '';
let statusFilter = '';
let summary = null;
let definitions = [];
let rows = [];
let selectedTaskIds = new Set();
let loadSeq = 0;

function getLayout() {
  return localStorage.getItem(LAYOUT_KEY) === 'STACK' ? 'STACK' : 'SPLIT';
}

function setLayout(layout) {
  localStorage.setItem(LAYOUT_KEY, layout === 'STACK' ? 'STACK' : 'SPLIT');
}

function applyTheme(theme) {
  document.documentElement.dataset.theme = theme;
  localStorage.setItem('flow.theme', theme);
}

async function init() {
  const savedTheme = localStorage.getItem('flow.theme')
    || (window.matchMedia?.('(prefers-color-scheme: dark)').matches ? 'dark' : 'light');
  applyTheme(savedTheme);

  const userInput = document.getElementById('portal-user-id');
  const currentUser = getCurrentUserId();
  if (userInput && currentUser) userInput.value = String(currentUser);
  const tenantPill = document.getElementById('portal-tenant-pill');
  if (tenantPill) tenantPill.textContent = getCurrentTenantId();

  userInput?.addEventListener('change', async () => {
    try {
      setCurrentUserId(userInput.value);
      selectedTaskIds.clear();
      toast(`已切换当前用户为 #${getCurrentUserId()}`, 'info');
      await refreshAll();
    } catch (err) {
      fail(err);
      if (getCurrentUserId()) userInput.value = String(getCurrentUserId());
    }
  });

  onIdentityChange(({ tenantId }) => {
    if (tenantPill) tenantPill.textContent = tenantId;
  });

  document.getElementById('portal-tabs')?.addEventListener('click', async (event) => {
    const btn = event.target.closest('[data-tab]');
    if (!btn) return;
    activeTab = btn.dataset.tab;
    readFilter = 'ALL';
    statusFilter = '';
    selectedTaskIds.clear();
    document.querySelectorAll('.portal-tab').forEach((t) => {
      t.classList.toggle('active', t.dataset.tab === activeTab);
    });
    await loadCurrentTab();
  });

  document.getElementById('btn-portal-refresh')?.addEventListener('click', () => refreshAll());
  document.getElementById('btn-portal-theme')?.addEventListener('click', () => {
    applyTheme(document.documentElement.dataset.theme === 'dark' ? 'light' : 'dark');
  });
  document.getElementById('btn-start-app')?.addEventListener('click', () => openStartModal());

  definitions = (await safeGet('/api/v1/definitions', [])) || [];
  await refreshAll();
}

async function refreshAll() {
  await Promise.all([refreshSummary(), loadCurrentTab()]);
}

async function refreshSummary() {
  try {
    summary = await getMySummary();
    updateBadges();
    updateSummaryStrip();
  } catch (err) {
    console.warn('load summary failed', err);
  }
}

function updateBadges() {
  const todoBadge = document.getElementById('badge-todo');
  const initBadge = document.getElementById('badge-initiated');
  if (todoBadge && summary) {
    todoBadge.textContent = `${summary.todoUnread}/${summary.todoTotal}`;
    todoBadge.classList.toggle('has-unread', summary.todoUnread > 0);
  }
  if (initBadge && summary) {
    initBadge.textContent = String(summary.initiatedRunningCount ?? 0);
  }
}

function renderSummaryStripHtml() {
  if (!summary) return '';
  return `
    <section class="portal-summary-strip">
      <div class="portal-stat"><span>未读待办</span><strong class="${summary.todoUnread > 0 ? 'accent-text' : ''}">${summary.todoUnread}</strong></div>
      <div class="portal-stat"><span>总待办</span><strong>${summary.todoTotal}</strong></div>
      <div class="portal-stat"><span>代理待办</span><strong>${summary.delegatedTodoCount}</strong></div>
      <div class="portal-stat"><span>我发起（运行中）</span><strong>${summary.initiatedRunningCount}</strong></div>
    </section>
  `;
}

function updateSummaryStrip() {
  if (!summary) return;
  const main = document.getElementById('portal-main');
  if (!main) return;
  const existing = main.querySelector('.portal-summary-strip');
  const html = renderSummaryStripHtml();
  if (existing) {
    existing.outerHTML = html;
  } else if (main.querySelector('.portal-panel')) {
    main.insertAdjacentHTML('afterbegin', html);
  }
}

async function loadCurrentTab() {
  const main = document.getElementById('portal-main');
  if (!main) return;
  const seq = ++loadSeq;
  main.innerHTML = '<div class="loading"><span class="spinner"></span>正在加载…</div>';
  try {
    if (activeTab === 'CC') {
      rows = (await getMyWorkItems({ category: 'CC', limit: 50 })) || [];
    } else if (activeTab === 'INITIATED') {
      rows = (await getMyWorkItems({
        category: 'INITIATED',
        status: statusFilter,
        processDefId,
        keyword,
        limit: 50,
      })) || [];
    } else {
      rows = (await getMyTasks({
        tab: activeTab,
        readFilter: activeTab === 'TODO' ? readFilter : 'ALL',
        processDefId,
        keyword,
        limit: 50,
      })) || [];
      const pendingIds = new Set(rows.filter((r) => Number(r.status) === 0).map((r) => String(r.id)));
      selectedTaskIds = new Set([...selectedTaskIds].filter((id) => pendingIds.has(id)));
    }
    if (seq !== loadSeq) return;
    renderMain(main);
  } catch (err) {
    fail(err);
    main.innerHTML = emptyState('加载失败', err.message, '<button class="btn primary" id="portal-retry">重试</button>');
    document.getElementById('portal-retry')?.addEventListener('click', () => refreshAll());
  }
}

function renderMain(main) {
  const summaryHtml = renderSummaryStripHtml();

  if (activeTab === 'CC') {
    main.innerHTML = `${summaryHtml}
      <section class="card portal-panel">
        ${emptyState('抄送功能即将开放', '接口契约 /api/v1/my/work-items?category=CC 已预留，二期接入 user_cc_item 后自动启用。')}
      </section>`;
    return;
  }

  const defOptions = [
    '<option value="">全部流程</option>',
    ...definitions.filter((d) => Number(d.status) !== 2).map((d) =>
      `<option value="${esc(d.id)}" ${String(processDefId) === String(d.id) ? 'selected' : ''}>${esc(d.name || d.keyName)} (v${d.version})</option>`),
  ].join('');

  if (activeTab === 'INITIATED') {
    main.innerHTML = `${summaryHtml}
      <section class="card portal-panel">
        <div class="portal-toolbar">
          <div class="row gap">
            <select id="portal-filter-def" class="input-compact">${defOptions}</select>
            <select id="portal-filter-status" class="input-compact">
              <option value="" ${statusFilter === '' ? 'selected' : ''}>全部状态</option>
              <option value="0" ${statusFilter === '0' ? 'selected' : ''}>运行中</option>
              <option value="1" ${statusFilter === '1' ? 'selected' : ''}>已完成</option>
              <option value="2" ${statusFilter === '2' ? 'selected' : ''}>已驳回</option>
              <option value="3" ${statusFilter === '3' ? 'selected' : ''}>已取消</option>
            </select>
            <input id="portal-filter-keyword" class="input-compact" value="${esc(keyword)}" placeholder="搜索标题 / 实例 ID / 节点">
            <button class="btn primary small" id="btn-portal-search">查询</button>
          </div>
          <button class="btn ghost small" id="btn-portal-start-inline">+ 发起申请</button>
        </div>
        ${rows.length ? `<div class="table-wrap"><table class="data-table">
          <thead><tr><th>标题</th><th>实例 ID</th><th>所属流程</th><th>当前节点</th><th>状态</th><th>发起时间</th><th class="actions-col">操作</th></tr></thead>
          <tbody>${rows.map((item) => `
            <tr>
              <td><strong>${esc(item.title)}</strong></td>
              <td>${idChip(item.instanceId)}</td>
              <td>${esc(item.processDefName || item.processDefKey || '-')} <span class="muted">v${item.definitionVersion || '-'}</span></td>
              <td>${(item.currentNodes || []).length ? item.currentNodes.map((n) => `<span class="pill">${esc(n)}</span>`).join(' ') : '<span class="muted">-</span>'}</td>
              <td>${statusPill(item.instanceStatus)}</td>
              <td><div>${fmtDate(item.createdAt)}</div><small class="muted">${relativeTime(item.createdAt)}</small></td>
              <td class="actions-col">
                <div class="row-actions">
                  <button class="btn ghost small" data-action="view-instance" data-id="${esc(item.instanceId)}">追踪</button>
                  ${item.instanceStatus === 'RUNNING' ? `<button class="btn danger small" data-action="withdraw" data-id="${esc(item.instanceId)}">撤回流程</button>` : ''}
                </div>
              </td>
            </tr>`).join('')}
          </tbody>
        </table></div>` : emptyState('暂无我发起的申请', '点击右上角“+ 发起申请”启动一条流程。')}
      </section>`;
    bindCommonToolbar(main);
    main.querySelector('#btn-portal-start-inline')?.addEventListener('click', () => openStartModal());
    main.querySelectorAll('[data-action="view-instance"]').forEach((btn) => {
      btn.addEventListener('click', () => openInstanceTimeline(btn.dataset.id));
    });
    main.querySelectorAll('[data-action="withdraw"]').forEach((btn) => {
      btn.addEventListener('click', () => withdrawInstance(btn.dataset.id));
    });
    return;
  }

  const isTodo = activeTab === 'TODO';
  const allChecked = isTodo && rows.length > 0 && rows.every((r) => selectedTaskIds.has(String(r.id)));
  main.innerHTML = `${summaryHtml}
    <section class="card portal-panel">
      <div class="portal-toolbar">
        <div class="row gap">
          ${isTodo ? `
            <div class="segmented" role="group" aria-label="已读筛选">
              <button class="seg-btn ${readFilter === 'ALL' ? 'active' : ''}" data-read="ALL">全部</button>
              <button class="seg-btn ${readFilter === 'UNREAD' ? 'active' : ''}" data-read="UNREAD">未读</button>
              <button class="seg-btn ${readFilter === 'READ' ? 'active' : ''}" data-read="READ">已读</button>
            </div>` : ''}
          <select id="portal-filter-def" class="input-compact">${defOptions}</select>
          <input id="portal-filter-keyword" class="input-compact" value="${esc(keyword)}" placeholder="搜索标题 / 任务 ID / 节点">
          <button class="btn primary small" id="btn-portal-search">查询</button>
        </div>
        <div class="row gap">
          ${isTodo && selectedTaskIds.size ? `
            <button class="btn primary small" id="btn-batch-approve">批量通过 (${selectedTaskIds.size})</button>
            <button class="btn danger small" id="btn-batch-reject">批量驳回 (${selectedTaskIds.size})</button>
          ` : ''}
          ${isTodo ? '<button class="btn ghost small" id="btn-read-all">全部标为已读</button>' : ''}
        </div>
      </div>
      ${rows.length ? `<div class="table-wrap"><table class="data-table portal-task-table">
        <thead><tr>
          ${isTodo ? `<th style="width:36px;"><input type="checkbox" id="portal-select-all" ${allChecked ? 'checked' : ''}></th>` : ''}
          <th>标题 / 流程</th>
          <th>当前节点</th>
          <th>任务 ID</th>
          <th>状态</th>
          <th>时间</th>
          <th class="actions-col">操作</th>
        </tr></thead>
        <tbody>${rows.map((t) => {
          const unread = isTodo && !t.read;
          const title = t.summaryTitle || t.processDefName || t.processDefKey || `流程 #${t.processDefId || '-'}`;
          return `<tr class="${unread ? 'row-unread' : ''}" data-task-id="${esc(t.id)}">
            ${isTodo ? `<td><input type="checkbox" class="portal-row-check" value="${esc(t.id)}" ${selectedTaskIds.has(String(t.id)) ? 'checked' : ''}></td>` : ''}
            <td>
              <div class="portal-task-title">
                ${unread ? '<span class="unread-dot" title="未读"></span>' : ''}
                <strong>${esc(title)}</strong>
                ${t.delegated ? `<span class="pill warn">代 #${esc(t.delegatedFromUserId)} 办</span>` : ''}
                ${t.lockedByExclusiveDelegation ? `<span class="pill warn">已委托 #${esc(t.exclusiveDelegateUserId)}</span>` : ''}
              </div>
              <div class="muted small-text">${esc(t.processDefName || t.processDefKey || '')}${t.definitionVersion ? ` v${t.definitionVersion}` : ''} · 实例 #${esc(t.instanceId)}</div>
            </td>
            <td><span class="pill">${esc(t.nodeName || t.nodeDefKey || '-')}</span></td>
            <td>${idChip(t.id)}</td>
            <td>${statusPill(TASK_STATUS_NAME[t.status] || String(t.status))}</td>
            <td><div>${fmtDate(t.finishedAt || t.createdAt)}</div><small class="muted">${relativeTime(t.finishedAt || t.createdAt)}</small></td>
            <td class="actions-col">
              <div class="row-actions">
                <button class="btn ${isTodo ? 'primary' : 'ghost'} small" data-action="open-task" data-id="${esc(t.id)}">${isTodo ? '去审批' : '查看'}</button>
                ${!isTodo && (Number(t.status) === 1 || Number(t.status) === 2 || Number(t.status) === 3) ? `<button class="btn ghost small" data-action="recall" data-id="${esc(t.id)}">撤回该操作</button>` : ''}
              </div>
            </td>
          </tr>`;
        }).join('')}</tbody>
      </table></div>` : emptyState(isTodo ? '当前没有待办任务' : '暂无已办记录', isTodo ? '切换筛选条件或点击“+ 发起申请”体验流程。' : '审批处理后的任务会出现在这里。')}
    </section>`;

  bindCommonToolbar(main);
  main.querySelectorAll('[data-read]').forEach((btn) => {
    btn.addEventListener('click', () => {
      readFilter = btn.dataset.read;
      loadCurrentTab();
    });
  });
  main.querySelector('#btn-read-all')?.addEventListener('click', async () => {
    try {
      const res = await markAllMyTasksRead();
      success(`已将 ${res?.markedCount ?? 0} 条待办标为已读`);
      await refreshAll();
    } catch (err) {
      fail(err);
    }
  });
  main.querySelector('#portal-select-all')?.addEventListener('change', (e) => {
    if (e.target.checked) rows.forEach((r) => selectedTaskIds.add(String(r.id)));
    else selectedTaskIds.clear();
    renderMain(main);
  });
  main.querySelectorAll('.portal-row-check').forEach((chk) => {
    chk.addEventListener('change', () => {
      if (chk.checked) selectedTaskIds.add(chk.value);
      else selectedTaskIds.delete(chk.value);
      renderMain(main);
    });
  });
  main.querySelector('#btn-batch-approve')?.addEventListener('click', () => openBatchModal('APPROVE'));
  main.querySelector('#btn-batch-reject')?.addEventListener('click', () => openBatchModal('REJECT'));
  main.querySelectorAll('[data-action="open-task"]').forEach((btn) => {
    btn.addEventListener('click', () => openTaskDrawer(btn.dataset.id));
  });
  main.querySelectorAll('[data-action="recall"]').forEach((btn) => {
    btn.addEventListener('click', () => recallTask(btn.dataset.id));
  });
}

function bindCommonToolbar(main) {
  main.querySelector('#btn-portal-search')?.addEventListener('click', () => {
    processDefId = main.querySelector('#portal-filter-def')?.value || '';
    statusFilter = main.querySelector('#portal-filter-status')?.value ?? '';
    keyword = (main.querySelector('#portal-filter-keyword')?.value || '').trim();
    loadCurrentTab();
  });
  main.querySelector('#portal-filter-keyword')?.addEventListener('keydown', (e) => {
    if (e.key === 'Enter') main.querySelector('#btn-portal-search')?.click();
  });
}

async function openTaskDrawer(taskId) {
  const row = rows.find((r) => String(r.id) === String(taskId));
  if (row && activeTab === 'TODO' && !row.read) {
    // 乐观更新本地已读与角标，避免额外全量刷新
    row.read = true;
    if (summary && summary.todoUnread > 0) {
      summary.todoUnread -= 1;
      summary.todoRead += 1;
      updateBadges();
      updateSummaryStrip();
    }
    const tr = document.querySelector(`tr[data-task-id="${taskId}"]`);
    tr?.classList.remove('row-unread');
    tr?.querySelector('.unread-dot')?.remove();
    markMyTaskRead(taskId).catch((err) => console.warn('markRead failed', err));
  }

  const [taskDetail, actionContext, formView, logs] = await Promise.all([
    safeGet(`/api/v1/tasks/${taskId}`, row || null),
    getTaskActionContext(taskId),
    safeGet(`/api/v1/tasks/${taskId}/form`, null),
    row?.instanceId ? safeGet(`/api/v1/instances/${row.instanceId}/audit-logs?includeSubProcess=true&limit=80`, []) : Promise.resolve([]),
  ]);
  const task = taskDetail || row;
  if (!task) {
    toast('未找到任务详情', 'error');
    return;
  }

  const isPending = Number(task.status) === 0;
  let layout = formView?.approvalLayout || getLayout();
  let formRenderer = null;

  const d = drawer({
    title: `${task.summaryTitle || task.processDefName || '任务审批'} · ${task.nodeName || task.nodeDefKey || ''}`,
    subtitle: `任务 #${task.id} · 实例 #${task.instanceId} · ${TASK_STATUS_NAME[task.status] || task.status}`,
    width: layout === 'SPLIT' ? '980px' : '720px',
    body: `
      <div class="layout-switch-bar">
        <span class="muted small-text">页面布局</span>
        <div class="segmented">
          <button type="button" class="seg-btn ${layout === 'SPLIT' ? 'active' : ''}" data-layout="SPLIT">左右分栏</button>
          <button type="button" class="seg-btn ${layout === 'STACK' ? 'active' : ''}" data-layout="STACK">上下分栏</button>
        </div>
      </div>
      <div id="portal-approval-shell" class="approval-shell ${layout === 'STACK' ? 'layout-stack' : 'layout-split'}">
        <section class="approval-form-pane">
          <h4>业务表单 / 流程数据</h4>
          <div id="portal-form-mount"></div>
        </section>
        <section class="approval-action-pane">
          ${isPending ? renderActionControls(actionContext) : `<div class="portal-done-note">该任务已处于终态（${esc(TASK_STATUS_NAME[task.status] || task.status)}），表单仅作只读展示。</div>`}
          <div class="approval-timeline">
            <h4>流转与操作记录</h4>
            ${(logs || []).length ? `<ul class="mini-timeline">${logs.map((l) => `
              <li>
                <strong>${esc(l.action || '')}</strong>
                <span class="muted">操作人 #${esc(l.operatorId ?? '-')}${l.delegatorId ? `（代 #${esc(l.delegatorId)}）` : ''}</span>
                ${l.opinion ? `<div>${esc(l.opinion)}</div>` : ''}
                <small class="muted">${fmtDate(l.createdAt)}</small>
              </li>`).join('')}</ul>` : '<p class="muted small-text">暂无操作记录</p>'}
          </div>
        </section>
      </div>`,
    footer: isPending ? '<button class="btn ghost" data-close>关闭</button>' : `
      <button class="btn ghost" data-close>关闭</button>
      ${(Number(task.status) === 1 || Number(task.status) === 2 || Number(task.status) === 3) ? '<button class="btn danger" id="drawer-recall-btn">撤回该操作</button>' : ''}`,
  });

  const mount = d.root.querySelector('#portal-form-mount');
  if (formView?.hasForm && formView?.schema) {
    const mod = await import('./form-renderer.js');
    formRenderer = mod.mountFormRenderer(mount, formView, { readOnly: !isPending });
  } else {
    const vars = await safeGet(`/api/v1/instances/${task.instanceId}/variables`, {});
    mount.innerHTML = `
      <p class="muted small-text">当前流程未绑定表单，展示/透传流程变量 JSON：</p>
      <textarea id="portal-raw-vars" class="code-input" rows="10" ${isPending ? '' : 'readonly'}>${esc(JSON.stringify(vars || {}, null, 2))}</textarea>`;
  }

  d.root.querySelectorAll('[data-layout]').forEach((btn) => {
    btn.addEventListener('click', () => {
      layout = btn.dataset.layout;
      setLayout(layout);
      const shell = d.root.querySelector('#portal-approval-shell');
      shell?.classList.toggle('layout-split', layout === 'SPLIT');
      shell?.classList.toggle('layout-stack', layout === 'STACK');
      d.root.querySelectorAll('[data-layout]').forEach((b) => b.classList.toggle('active', b.dataset.layout === layout));
    });
  });

  d.root.querySelector('#drawer-recall-btn')?.addEventListener('click', async () => {
    d.close();
    await recallTask(task.id);
  });

  if (!isPending) return;

  const readPayload = (isReject) => {
    const opinion = d.root.querySelector('#portal-opinion')?.value?.trim() || '';
    if (formRenderer) {
      const check = formRenderer.validate(isReject);
      if (!check.valid) {
        toast(check.message, 'error');
        return null;
      }
      const patch = formRenderer.getPatch();
      return {
        opinion,
        formPatch: Object.keys(patch).length ? patch : undefined,
        baseRevisionId: formView?.currentRevisionId || undefined,
      };
    }
    const rawText = d.root.querySelector('#portal-raw-vars')?.value?.trim();
    const vars = rawText ? safeJsonParse(rawText) : undefined;
    if (rawText && vars === null) {
      toast('变量 JSON 格式不合法', 'error');
      return null;
    }
    return { opinion, variables: vars || undefined };
  };

  d.root.querySelector('#btn-portal-approve')?.addEventListener('click', async () => {
    const payload = readPayload(false);
    if (!payload) return;
    try {
      const req = { commandId: commandId('approve'), ...payload };
      const res = await post(`/api/v1/tasks/${task.id}/approve`, req);
      const ignored = res?.ignoredVariableKeys?.length ? `（已忽略未引用变量：${res.ignoredVariableKeys.join(', ')}）` : '';
      success(`审批通过成功${ignored}`);
      d.close();
      await refreshAll();
    } catch (err) {
      fail(err);
    }
  });

  d.root.querySelector('#btn-portal-resubmit')?.addEventListener('click', async () => {
    const payload = readPayload(false);
    if (!payload) return;
    try {
      await resubmitTask(task.id, { commandId: commandId('resubmit'), ...payload });
      success('重新提交成功');
      d.close();
      await refreshAll();
    } catch (err) {
      fail(err);
    }
  });

  d.root.querySelector('#btn-portal-reject')?.addEventListener('click', async () => {
    const payload = readPayload(true);
    if (!payload) return;
    try {
      await post(`/api/v1/tasks/${task.id}/reject`, { commandId: commandId('reject'), ...payload });
      success('已驳回');
      d.close();
      await refreshAll();
    } catch (err) {
      fail(err);
    }
  });

  d.root.querySelector('#btn-portal-return')?.addEventListener('click', async () => {
    const target = d.root.querySelector('#portal-return-target')?.value;
    if (!target) {
      toast('请选择退回目标节点', 'error');
      return;
    }
    try {
      await post(`/api/v1/tasks/${task.id}/reject-to-node`, {
        commandId: commandId('return'),
        targetNodeDefKey: target,
        opinion: d.root.querySelector('#portal-opinion')?.value?.trim() || '',
      });
      success(`已退回至 ${target}`);
      d.close();
      await refreshAll();
    } catch (err) {
      fail(err);
    }
  });
}

function renderActionControls(ctx) {
  if (ctx?.isStartReturnTask) {
    return `
      <div class="portal-action-card">
        <h4>退回至开始节点 · 待重新提交</h4>
        <label class="field"><span>说明 / 意见</span><textarea id="portal-opinion" rows="3" placeholder="填写重新提交说明…"></textarea></label>
        <div class="row gap" style="margin-top:10px;">
          <button class="btn primary" id="btn-portal-resubmit">重新提交</button>
        </div>
      </div>`;
  }
  const returnTargets = ctx?.allowedReturnTargets || [];
  return `
    <div class="portal-action-card">
      <h4>审批操作</h4>
      <label class="field"><span>审批意见</span><textarea id="portal-opinion" rows="3" placeholder="可选填写审批意见…"></textarea></label>
      <div class="row gap" style="margin-top:10px;">
        <button class="btn primary" id="btn-portal-approve">同意 / 通过</button>
        <button class="btn danger" id="btn-portal-reject">驳回</button>
      </div>
      ${returnTargets.length ? `
        <div class="row gap" style="margin-top:10px;">
          <select id="portal-return-target" class="input-compact">
            ${returnTargets.map((rt) => `<option value="${esc(rt.nodeKey)}">${esc(rt.nodeName || rt.nodeKey)}</option>`).join('')}
          </select>
          <button class="btn ghost small" id="btn-portal-return">退回至所选节点</button>
        </div>` : ''}
    </div>`;
}

async function recallTask(taskId) {
  try {
    await post(`/api/v1/tasks/${taskId}/recall`, { commandId: commandId('recall') });
    success('撤回成功，任务已恢复待办');
    await refreshAll();
  } catch (err) {
    fail(err);
  }
}

async function withdrawInstance(instanceId) {
  try {
    await post(`/api/v1/instances/${instanceId}/withdraw`, { commandId: commandId('withdraw'), opinion: '发起人撤回' });
    success('已撤回流程实例');
    await refreshAll();
  } catch (err) {
    fail(err);
  }
}

async function openInstanceTimeline(instanceId) {
  const logs = (await safeGet(`/api/v1/instances/${instanceId}/audit-logs?includeSubProcess=true&limit=80`, [])) || [];
  drawer({
    title: `流程实例 #${instanceId} 操作记录`,
    width: '620px',
    body: logs.length ? `<ul class="mini-timeline">${logs.map((l) => `
      <li>
        <strong>${esc(l.action || '')}</strong>
        <span class="muted">操作人 #${esc(l.operatorId ?? '-')}</span>
        ${l.opinion ? `<div>${esc(l.opinion)}</div>` : ''}
        <small class="muted">${fmtDate(l.createdAt)}</small>
      </li>`).join('')}</ul>` : emptyState('暂无记录'),
    footer: '<button class="btn ghost" data-close>关闭</button>',
  });
}

function openBatchModal(action) {
  // 保持 Snowflake 64 位任务 ID 为字符串，避免 Number() 超出 MAX_SAFE_INTEGER 导致末位精度丢失
  const ids = [...selectedTaskIds];
  const label = action === 'APPROVE' ? '批量通过' : '批量驳回';
  let m = null;
  m = modal({
    title: `${label}（已选 ${ids.length} 条）`,
    body: `<label class="field"><span>统一意见</span><textarea id="portal-batch-opinion" rows="3" placeholder="可选填写统一审批意见"></textarea></label>`,
    actions: [
      { label: '取消', className: 'btn ghost', onClick: () => true },
      {
        label: `确定${label}`,
        className: `btn ${action === 'APPROVE' ? 'primary' : 'danger'}`,
        onClick: async () => {
          const opinion = m.dialog.querySelector('#portal-batch-opinion')?.value?.trim() || '';
          try {
            const fn = action === 'APPROVE' ? batchApproveTasks : batchRejectTasks;
            const res = await fn({ commandId: commandId('batch'), taskIds: ids, opinion });
            const failed = (res?.results || []).filter((r) => !r.success);
            if (failed.length) {
              toast(`成功 ${res.succeeded} 条，失败 ${res.failed} 条：${failed[0].errorMessage || failed[0].errorCode}`, 'warn');
            } else {
              success(`${label}完成：共 ${res?.succeeded ?? ids.length} 条`);
            }
            selectedTaskIds.clear();
            await refreshAll();
            return true;
          } catch (err) {
            fail(err);
            return false;
          }
        },
      },
    ],
  });
}

async function openStartModal() {
  definitions = (await safeGet('/api/v1/definitions', definitions)) || definitions;
  const activeDefs = definitions.filter((d) => Number(d.status) === 1);
  if (!activeDefs.length) {
    toast('当前没有已启用的流程定义', 'warn');
    return;
  }
  let formRenderer = null;
  let currentStartForm = null;
  let m = null;
  m = modal({
    title: '发起申请',
    width: '720px',
    body: `
      <label class="field"><span>选择流程</span>
        <select id="start-def-select">
          ${activeDefs.map((d) => `<option value="${esc(d.id)}" data-version="${esc(d.version)}">${esc(d.name || d.keyName)} (v${d.version})</option>`).join('')}
        </select>
      </label>
      <div id="start-form-container" style="margin-top:12px;"></div>`,
    actions: [
      { label: '取消', className: 'btn ghost', onClick: () => true },
      {
        label: '提交发起',
        className: 'btn primary',
        onClick: async () => {
          const sel = m.dialog.querySelector('#start-def-select');
          // 保持 Snowflake 64 位流程定义 ID 为字符串，避免精度丢失
          const defId = sel.value;
          const version = Number(sel.selectedOptions[0]?.dataset.version || 1);
          const body = {
            processDefId: defId,
            definitionVersion: version,
            startedBy: getCurrentUserId(),
          };
          if (formRenderer) {
            const check = formRenderer.validate(false);
            if (!check.valid) {
              toast(check.message, 'error');
              return false;
            }
            body.formData = formRenderer.getAllValues();
          } else {
            const raw = m.dialog.querySelector('#start-vars-json')?.value?.trim();
            const vars = raw ? safeJsonParse(raw) : {};
            if (raw && vars === null) {
              toast('启动变量 JSON 格式错误', 'error');
              return false;
            }
            body.variables = vars || {};
          }
          try {
            const created = await post('/api/v1/instances/start', body);
            const ignored = created?.ignoredVariableKeys?.length
              ? `（已忽略未引用变量：${created.ignoredVariableKeys.join(', ')}）` : '';
            success(`申请发起成功，实例 #${created?.instanceId}${ignored}`);
            activeTab = 'INITIATED';
            document.querySelectorAll('.portal-tab').forEach((t) => {
              t.classList.toggle('active', t.dataset.tab === 'INITIATED');
            });
            await refreshAll();
            return true;
          } catch (err) {
            fail(err);
            return false;
          }
        },
      },
    ],
  });

  const loadSelectedForm = async () => {
    const defId = m.dialog.querySelector('#start-def-select')?.value;
    const container = m.dialog.querySelector('#start-form-container');
    if (!defId || !container) return;
    formRenderer = null;
    currentStartForm = await safeGet(`/api/v1/definitions/${defId}/start-form`, null);
    if (currentStartForm?.hasForm && currentStartForm?.schema) {
      const mod = await import('./form-renderer.js');
      formRenderer = mod.mountFormRenderer(container, currentStartForm, { readOnly: false });
    } else {
      container.innerHTML = `<label class="field"><span>启动变量（JSON，无表单时使用）</span>
        <textarea id="start-vars-json" class="code-input" rows="6">{}</textarea></label>`;
    }
  };

  m.dialog.querySelector('#start-def-select')?.addEventListener('change', loadSelectedForm);
  await loadSelectedForm();
}

init();
