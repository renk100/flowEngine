/** 委托管理：单跳委托规则配置（支持双方均可/独占两种模式）与代理操作审计记录。 */
import { get, post, getOperatorId, success, fail } from './api.js';
import { loadDefinitions, findDefinition } from './data.js';
import { navigate } from './router.js';
import { setPage, modal, emptyState, icon, idChip, defOptionLabel } from './ui.js';
import { esc, fmtDate, relativeTime, auditActionPill } from './store.js';
import { openTask } from './tasks.js';

const ACTION_OPTIONS = [
  ['APPROVE', '审批通过'],
  ['REJECT', '驳回'],
  ['REJECT_TO_NODE', '退回前置节点'],
  ['TRANSFER', '转办'],
  ['ADD_SIGN', '加签'],
  ['JUMP_TO_NODE', '跳审'],
  ['RESUBMIT', '重新提交'],
  ['RECALL', '撤回操作'],
];

const STATUS_META = {
  ACTIVE: { label: '生效中', cls: 'ok' },
  SCHEDULED: { label: '待生效', cls: 'info' },
  EXPIRED: { label: '已过期', cls: 'muted' },
  DISABLED: { label: '已停用', cls: 'danger' },
};

let tab = 'rules';
let ruleFilters = {
  principalUserId: '',
  delegateUserId: '',
  processDefId: '',
  activeOnly: false,
};
let recordFilters = {
  delegatorId: '',
  operatorId: '',
  delegationRuleId: '',
};
let rules = [];
let records = [];
let defs = [];

export async function render(params = {}) {
  setPage('委托管理', '配置任务单跳委托规则，控制原审批人权限并追踪全部代理操作记录');
  tab = params.tab === 'records' ? 'records' : 'rules';
  if (params.principalUserId !== undefined) ruleFilters.principalUserId = params.principalUserId;
  if (params.delegateUserId !== undefined) ruleFilters.delegateUserId = params.delegateUserId;
  const view = document.getElementById('view');
  view.innerHTML = '<div class="loading"><span class="spinner"></span>正在加载委托中心…</div>';
  try {
    defs = await loadDefinitions().catch(() => []);
    await reloadData();
    renderPage(view);
  } catch (error) {
    fail(error);
    view.innerHTML = emptyState('委托数据加载失败', error.message, '<button class="btn primary" data-action="retry">重试</button>');
    view.querySelector('[data-action="retry"]')?.addEventListener('click', () => render(params));
  }
  return null;
}

async function reloadData() {
  const rq = new URLSearchParams({ limit: '200' });
  if (ruleFilters.principalUserId) rq.set('principalUserId', ruleFilters.principalUserId);
  if (ruleFilters.delegateUserId) rq.set('delegateUserId', ruleFilters.delegateUserId);
  if (ruleFilters.processDefId) rq.set('processDefId', ruleFilters.processDefId);
  if (ruleFilters.activeOnly) rq.set('activeOnly', 'true');

  const aq = new URLSearchParams({ limit: '200' });
  if (recordFilters.delegatorId) aq.set('delegatorId', recordFilters.delegatorId);
  if (recordFilters.operatorId) aq.set('operatorId', recordFilters.operatorId);
  if (recordFilters.delegationRuleId) aq.set('delegationRuleId', recordFilters.delegationRuleId);

  const [ruleRows, recordRows] = await Promise.all([
    get('/api/v1/delegations?' + rq.toString()),
    get('/api/v1/delegations/records?' + aq.toString()),
  ]);
  rules = Array.isArray(ruleRows) ? ruleRows : [];
  records = Array.isArray(recordRows) ? recordRows : [];
}

function renderStatusBadge(status) {
  const meta = STATUS_META[status] || { label: status || '未知', cls: 'muted' };
  return `<span class="pill ${meta.cls}">${esc(meta.label)}</span>`;
}

function formatActions(actions) {
  if (!Array.isArray(actions) || !actions.length) return '<span class="pill muted">全部人工动作</span>';
  const labelMap = new Map(ACTION_OPTIONS);
  return actions.map((a) => `<span class="pill info">${esc(labelMap.get(a) || a)}</span>`).join(' ');
}

function toLocalDatetimeInput(date) {
  const pad = (n) => String(n).padStart(2, '0');
  return `${date.getFullYear()}-${pad(date.getMonth() + 1)}-${pad(date.getDate())}T${pad(date.getHours())}:${pad(date.getMinutes())}`;
}

function normalizeLocalDateTime(value) {
  if (!value) return null;
  return value.length === 16 ? `${value}:00` : value;
}

function renderPage(view) {
  const activeCount = rules.filter((r) => r.status === 'ACTIVE').length;
  const exclusiveCount = rules.filter((r) => r.status === 'ACTIVE' && !r.principalCanAct).length;
  const defOptions = [
    '<option value="">全部流程定义</option>',
    ...defs.filter((d) => Number(d.status) !== 2).map((d) =>
      `<option value="${esc(d.id)}" ${String(ruleFilters.processDefId) === String(d.id) ? 'selected' : ''}>${esc(defOptionLabel(d))}</option>`),
  ].join('');

  view.innerHTML = `
    <div class="page-stack">
      <section class="stat-grid delegation-stats">
        <article class="stat-card"><span class="stat-label">生效中规则</span><strong>${activeCount}</strong><small>实时参与鉴权与待办合并</small></article>
        <article class="stat-card"><span class="stat-label">独占委托规则</span><strong>${exclusiveCount}</strong><small>委托期间仅代理人可处理</small></article>
        <article class="stat-card"><span class="stat-label">代理操作记录</span><strong>${records.length}</strong><small>随 ChangeSet/WAL 原子落库</small></article>
      </section>

      <div class="delegation-tip">${icon('delegate')}
        <span>单跳委托约束：仅支持 <strong>A → B</strong> 直接代办，禁止链式转委托与自代理；代理操作后<strong>代理人与原审批人均可撤回</strong>（下游未处理时）。</span>
      </div>

      <section class="card">
        <div class="card-head">
          <div class="detail-tabs inline-tabs" role="tablist">
            <button type="button" class="${tab === 'rules' ? 'active' : ''}" data-tab="rules">委托规则配置（${rules.length}）</button>
            <button type="button" class="${tab === 'records' ? 'active' : ''}" data-tab="records">代理操作记录（${records.length}）</button>
          </div>
          <div class="row gap">
            <button class="btn primary" data-action="create">${icon('plus')}新建委托规则</button>
          </div>
        </div>

        ${tab === 'rules' ? `
          <div class="toolbar-inline">
            <label class="search-field compact">${icon('task')}<input id="del-principal" value="${esc(ruleFilters.principalUserId)}" placeholder="委托人 ID" inputmode="numeric"></label>
            <label class="search-field compact">${icon('delegate')}<input id="del-delegate" value="${esc(ruleFilters.delegateUserId)}" placeholder="代理人 ID" inputmode="numeric"></label>
            <label class="search-field">${icon('flow')}<select id="del-process">${defOptions}</select></label>
            <label class="check-inline"><input type="checkbox" id="del-active-only" ${ruleFilters.activeOnly ? 'checked' : ''}><span>仅生效中</span></label>
            <button class="btn ghost small" data-action="my-out">我委托出去的</button>
            <button class="btn ghost small" data-action="my-in">委托给我的</button>
            <button class="btn ghost small" data-action="reset-rules">重置</button>
            <button class="btn primary small" data-action="query-rules">${icon('search')}查询</button>
          </div>
          ${rules.length ? `<div class="table-wrap"><table class="data-table">
            <thead><tr>
              <th>规则 ID</th><th>委托人 → 代理人</th><th>流程范围</th><th>允许动作</th><th>原审批人权限</th><th>生效时间窗</th><th>状态</th><th class="actions-col">操作</th>
            </tr></thead>
            <tbody>${rules.map((r) => `<tr>
              <td>${idChip(r.id, { compact: true })}</td>
              <td><strong>${esc(r.principalUserId)}</strong> <span class="muted">→</span> <strong class="accent-text">${esc(r.delegateUserId)}</strong></td>
              <td>${r.processDefId ? `${esc(r.processDefName || r.processDefKey || `定义 ${r.processDefId}`)}<small><code>${esc(r.processDefKey || r.processDefId)}</code></small>` : '<span class="pill muted">全部流程</span>'}</td>
              <td class="wrap-pills">${formatActions(r.actions)}</td>
              <td>${r.principalCanAct ? '<span class="pill ok">双方均可处理</span>' : '<span class="pill warn">仅代理人可处理</span>'}</td>
              <td class="mono small-text">${esc(fmtDate(r.validFrom))}<small>至 ${r.validTo ? esc(fmtDate(r.validTo)) : '长期有效'}</small></td>
              <td>${renderStatusBadge(r.status)}</td>
              <td class="actions-col"><div class="row-actions">
                <button class="btn ghost small" data-action="view-rule-records" data-id="${esc(r.id)}">记录</button>
                ${r.enabled
                  ? `<button class="btn danger small" data-action="disable" data-id="${esc(r.id)}">停用</button>`
                  : `<button class="btn primary small" data-action="enable" data-id="${esc(r.id)}">启用</button>`}
              </div></td>
            </tr>`).join('')}</tbody>
          </table></div>` : emptyState('暂无委托规则', '点击右上角「新建委托规则」配置单跳委托。')}
        ` : `
          <div class="toolbar-inline">
            <label class="search-field compact">${icon('task')}<input id="rec-delegator" value="${esc(recordFilters.delegatorId)}" placeholder="被代理人 ID" inputmode="numeric"></label>
            <label class="search-field compact">${icon('delegate')}<input id="rec-operator" value="${esc(recordFilters.operatorId)}" placeholder="实际代理人 ID" inputmode="numeric"></label>
            <label class="search-field compact">${icon('filter')}<input id="rec-rule-id" value="${esc(recordFilters.delegationRuleId)}" placeholder="规则 ID" inputmode="numeric"></label>
            <button class="btn ghost small" data-action="reset-records">重置</button>
            <button class="btn primary small" data-action="query-records">${icon('search')}查询</button>
          </div>
          ${records.length ? `<div class="table-wrap"><table class="data-table">
            <thead><tr>
              <th>动作</th><th>实际操作人（代理关系）</th><th>规则 ID</th><th>流程 / 节点</th><th>任务 ID</th><th>实例 ID</th><th>意见 / 详情</th><th>时间</th>
            </tr></thead>
            <tbody>${records.map((rec) => `<tr>
              <td>${auditActionPill(rec.action)}</td>
              <td><strong>${esc(rec.operatorId ?? '—')}</strong> <span class="pill info">代理 ${esc(rec.delegatorId)}</span></td>
              <td>${rec.delegationRuleId ? idChip(rec.delegationRuleId, { compact: true }) : '<span class="muted">—</span>'}</td>
              <td>${esc(rec.processDefName || rec.processDefKey || (rec.processDefId ? `定义 ${rec.processDefId}` : '—'))}<small>${esc(rec.nodeName || rec.nodeDefKey || '—')}</small></td>
              <td>${rec.taskId ? `<button type="button" class="link-btn mono" data-open-task="${esc(rec.taskId)}">${esc(rec.taskId)}</button>` : '—'}</td>
              <td><button type="button" class="link-btn mono" data-open-instance="${esc(rec.instanceId)}">${esc(rec.instanceId)}</button></td>
              <td class="audit-opinion" title="${esc(rec.opinion || '')}">${esc(rec.opinion || '—')}</td>
              <td title="${esc(fmtDate(rec.createdAt))}">${esc(relativeTime(rec.createdAt))}</td>
            </tr>`).join('')}</tbody>
          </table></div>` : emptyState('暂无代理操作记录', '代理人完成审批、退回、转办或撤回后，审计记录会实时出现在这里。')}
        `}
      </section>
    </div>`;

  view.querySelectorAll('[data-tab]').forEach((btn) => btn.addEventListener('click', () => {
    tab = btn.dataset.tab;
    renderPage(view);
  }));
  view.querySelector('#del-principal')?.addEventListener('input', (e) => { ruleFilters.principalUserId = e.target.value.trim(); });
  view.querySelector('#del-delegate')?.addEventListener('input', (e) => { ruleFilters.delegateUserId = e.target.value.trim(); });
  view.querySelector('#del-process')?.addEventListener('change', (e) => { ruleFilters.processDefId = e.target.value; });
  view.querySelector('#del-active-only')?.addEventListener('change', (e) => { ruleFilters.activeOnly = e.target.checked; });
  view.querySelector('#rec-delegator')?.addEventListener('input', (e) => { recordFilters.delegatorId = e.target.value.trim(); });
  view.querySelector('#rec-operator')?.addEventListener('input', (e) => { recordFilters.operatorId = e.target.value.trim(); });
  view.querySelector('#rec-rule-id')?.addEventListener('input', (e) => { recordFilters.delegationRuleId = e.target.value.trim(); });

  const rerender = async () => {
    await reloadData();
    renderPage(view);
  };

  view.querySelectorAll('[data-action]').forEach((el) => el.addEventListener('click', async () => {
    const act = el.dataset.action;
    try {
      if (act === 'create') openCreateModal(rerender);
      else if (act === 'query-rules' || act === 'query-records') await rerender();
      else if (act === 'my-out') {
        ruleFilters.principalUserId = String(getOperatorId() || '88');
        ruleFilters.delegateUserId = '';
        await rerender();
      } else if (act === 'my-in') {
        ruleFilters.delegateUserId = String(getOperatorId() || '88');
        ruleFilters.principalUserId = '';
        await rerender();
      } else if (act === 'reset-rules') {
        ruleFilters = { principalUserId: '', delegateUserId: '', processDefId: '', activeOnly: false };
        await rerender();
      } else if (act === 'reset-records') {
        recordFilters = { delegatorId: '', operatorId: '', delegationRuleId: '' };
        await rerender();
      } else if (act === 'view-rule-records') {
        recordFilters.delegationRuleId = el.dataset.id;
        tab = 'records';
        await rerender();
      } else if (act === 'disable') {
        await post(`/api/v1/delegations/${el.dataset.id}/disable`);
        success('委托规则已停用');
        await rerender();
      } else if (act === 'enable') {
        await post(`/api/v1/delegations/${el.dataset.id}/enable`);
        success('委托规则已重新启用');
        await rerender();
      }
    } catch (error) {
      fail(error);
    }
  }));

  view.querySelectorAll('[data-open-task]').forEach((btn) => btn.addEventListener('click', () => openTask(btn.dataset.openTask)));
  view.querySelectorAll('[data-open-instance]').forEach((btn) => btn.addEventListener('click', () => {
    navigate('records', { instanceId: btn.dataset.openInstance });
  }));
}

function openCreateModal(onSaved) {
  const defaultOp = getOperatorId() || 88;
  const now = new Date();
  const later = new Date(now.getTime() + 7 * 24 * 3600 * 1000);
  const defOptions = [
    '<option value="">全部流程定义</option>',
    ...defs.filter((d) => Number(d.status) !== 2).map((d) =>
      `<option value="${esc(d.id)}">${esc(defOptionLabel(d))}</option>`),
  ].join('');

  const m = modal({
    title: '新建委托规则',
    subtitle: '仅支持单跳委托（A → B），生效期间按配置控制原审批人权限',
    width: '680px',
    body: `
      <div class="form-grid">
        <label class="field"><span>委托人（原审批人）ID *</span><input id="m-del-principal" inputmode="numeric" value="${esc(defaultOp)}" placeholder="例如 100"></label>
        <label class="field"><span>代理人 ID *</span><input id="m-del-delegate" inputmode="numeric" placeholder="例如 200"></label>
        <label class="field span-2"><span>流程范围 <em>留空表示全部流程</em></span><select id="m-del-process">${defOptions}</select></label>
        <div class="field span-2">
          <span>委托期间原审批人权限 *</span>
          <div class="radio-cards">
            <label class="radio-card"><input type="radio" name="m-del-mode" value="both" checked><div><strong>双方均可处理</strong><small>保留原审批人处理权限，先操作者生效</small></div></label>
            <label class="radio-card"><input type="radio" name="m-del-mode" value="exclusive"><div><strong>仅代理人可处理（独占）</strong><small>委托期间禁止原审批人本人操作（仍可撤回）</small></div></label>
          </div>
        </div>
        <div class="field span-2">
          <span>允许代办的动作 <em>全不选表示全部人工动作</em></span>
          <div class="checkbox-grid">
            ${ACTION_OPTIONS.map(([code, label]) =>
              `<label class="check-inline"><input type="checkbox" name="m-del-action" value="${code}"><span>${esc(label)}</span></label>`).join('')}
          </div>
        </div>
        <label class="field"><span>生效开始时间 *</span><input id="m-del-from" type="datetime-local" value="${toLocalDatetimeInput(now)}"></label>
        <label class="field"><span>生效结束时间 <em>留空表示长期有效</em></span><input id="m-del-to" type="datetime-local" value="${toLocalDatetimeInput(later)}"></label>
        <label class="check-inline span-2" style="padding-top:4px;">
          <input type="checkbox" id="m-del-sync-inflight" checked>
          <span>同步处理委托人当前在途待办 <small id="m-del-sync-hint" class="muted">（为在途待办同步给代理人派发配对待办，任一方处理后另一方自动取消）</small></span>
        </label>
      </div>`,
    actions: [
      { label: '取消', className: 'btn ghost' },
      {
        label: `${icon('check')}创建规则`,
        className: 'btn primary',
        onClick: async () => {
          const root = m.element;
          const principalUserId = root.querySelector('#m-del-principal').value.trim();
          const delegateUserId = root.querySelector('#m-del-delegate').value.trim();
          if (!/^\d+$/.test(principalUserId) || !/^\d+$/.test(delegateUserId)) {
            fail(new Error('委托人 ID 与代理人 ID 必须为正整数'));
            return false;
          }
          if (principalUserId === delegateUserId) {
            fail(new Error('不能将任务委托给自己（禁止自代理）'));
            return false;
          }
          const processDefId = root.querySelector('#m-del-process').value || null;
          const mode = root.querySelector('input[name="m-del-mode"]:checked')?.value || 'both';
          const actions = [...root.querySelectorAll('input[name="m-del-action"]:checked')].map((el) => el.value);
          const validFrom = normalizeLocalDateTime(root.querySelector('#m-del-from').value);
          const validTo = normalizeLocalDateTime(root.querySelector('#m-del-to').value);
          const includeInFlightTasks = root.querySelector('#m-del-sync-inflight')?.checked !== false;
          try {
            const created = await post('/api/v1/delegations', {
              principalUserId: Number(principalUserId),
              delegateUserId: Number(delegateUserId),
              processDefId: processDefId ? Number(processDefId) : null,
              actions,
              principalCanAct: mode !== 'exclusive',
              validFrom,
              validTo,
              includeInFlightTasks,
            });
            const defName = processDefId ? (findDefinition(processDefId)?.name || processDefId) : '全部流程';
            const synced = Number(created?.inFlightSyncedCount || 0);
            success(`已创建委托规则：${principalUserId} → ${delegateUserId}（${defName}）${synced > 0 ? `，已同步处理 ${synced} 条在途待办` : ''}`);
            await onSaved();
            return true;
          } catch (error) {
            fail(error);
            return false;
          }
        },
      },
    ],
  });

  // 切换委托模式时联动更新“同步处理在途待办”的语义说明，避免用户误判是双发还是自动转办。
  const syncHint = m.element.querySelector('#m-del-sync-hint');
  const updateSyncHint = () => {
    if (!syncHint) return;
    const mode = m.element.querySelector('input[name="m-del-mode"]:checked')?.value || 'both';
    syncHint.textContent = mode === 'exclusive'
      ? '（将在途待办自动转办给代理人，委托期间原审批人不可操作）'
      : '（为在途待办同步给代理人派发配对待办，任一方处理后另一方自动取消）';
  };
  m.element.querySelectorAll('input[name="m-del-mode"]').forEach((radio) => {
    radio.addEventListener('change', updateSyncHint);
  });
  updateSyncHint();
}
