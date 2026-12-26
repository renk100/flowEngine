/** 通用 UI 组件：图标、模态框、抽屉、确认框、空态与字段片段。 */
import { esc, fmtDate, relativeTime, auditActionPill, auditActionLabel, auditActionTone } from './store.js';

const ICONS = {
  overview: '<path d="M3 12h7V3H3v9Zm11 9h7v-7h-7v7ZM3 21h7v-6H3v6Zm11-11h7V3h-7v7Z"/>',
  flow: '<path d="M4 5h6v5H4V5Zm10 9h6v5h-6v-5ZM7 10v4h10v-4M10 5h1v5m3 9h1v-5"/>',
  design: '<path d="M4 4h6v4H4V4Zm10 12h6v4h-6v-4ZM10 6h5v2h-5v8h5v2h-5a2 2 0 0 1-2-2V8a2 2 0 0 1 2-2Z"/>',
  play: '<path d="M8 5v14l11-7L8 5Z"/>',
  task: '<path d="M9 4h6v3H9V4Zm-2 3H5v13h14V7h-2M8 12l2 2 4-4"/>',
  delegate: '<path d="M16 11a3 3 0 1 0 0-6 3 3 0 0 0 0 6ZM8 12a3 3 0 1 0 0-6 3 3 0 0 0 0 6Zm-5 8c0-3 2.2-5 5-5 1.4 0 2.7.5 3.6 1.4M13 17l3-3 3 3m-3-3v7"/>',
  history: '<path d="M3 12a9 9 0 1 0 3-6.7M3 4v5h5M12 7v5l3 2"/>',
  admin: '<path d="M12 3l8 4v5c0 5-3.5 8-8 9-4.5-1-8-4-8-9V7l8-4Zm0 5v4m0 4h.01"/>',
  plus: '<path d="M12 5v14M5 12h14"/>',
  search: '<path d="M11 4a7 7 0 1 0 0 14 7 7 0 0 0 0-14Zm5 12 5 5"/>',
  refresh: '<path d="M20 11a8 8 0 1 0-2.3 5.7M20 4v7h-7"/>',
  sun: '<path d="M12 4v2m0 12v2m8-8h-2M6 12H4m13.7-5.7-1.4 1.4M7.7 16.3l-1.4 1.4m11.4 0-1.4-1.4M7.7 7.7 6.3 6.3M12 8a4 4 0 1 0 0 8 4 4 0 0 0 0-8Z"/>',
  moon: '<path d="M20 15.5A8.5 8.5 0 0 1 8.5 4 8.5 8.5 0 1 0 20 15.5Z"/>',
  trash: '<path d="M4 7h16M9 7V4h6v3m-8 0 1 14h8l1-14M10 11v6m4-6v6"/>',
  copy: '<path d="M8 8h11v11H8V8Zm-3 8H4V4h12v1"/>',
  download: '<path d="M12 3v12m0 0 4-4m-4 4-4-4M4 20h16"/>',
  upload: '<path d="M12 21V9m0 0 4 4m-4-4-4 4M4 4h16"/>',
  check: '<path d="m5 12 4 4L19 6"/>',
  close: '<path d="m6 6 12 12M18 6 6 18"/>',
  chevron: '<path d="m9 6 6 6-6 6"/>',
  arrow: '<path d="M5 12h14m-5-5 5 5-5 5"/>',
  edit: '<path d="m4 20 4.5-1 10-10a2.1 2.1 0 0 0-3-3l-10 10L4 20Zm10-13 3 3"/>',
  eye: '<path d="M2 12s3.5-6 10-6 10 6 10 6-3.5 6-10 6S2 12 2 12Zm10-2.5a2.5 2.5 0 1 0 0 5 2.5 2.5 0 0 0 0-5Z"/>',
  bolt: '<path d="M13 2 4 14h6l-1 8 9-12h-6l1-8Z"/>',
  filter: '<path d="M4 5h16l-6 7v6l-4 2v-8L4 5Z"/>',
  grid: '<path d="M4 4h7v7H4V4Zm9 0h7v7h-7V4ZM4 13h7v7H4v-7Zm9 0h7v7h-7v-7Z"/>',
  layers: '<path d="m12 3 9 5-9 5-9-5 9-5Zm-9 9 9 5 9-5m-18 4 9 5 9-5"/>',
  form: '<path d="M6 3h9l4 4v14H6V3Zm8 1v4h4M9 12h7M9 16h5"/>',
};

export function icon(name, cls = '') {
  const path = ICONS[name] || ICONS.flow;
  return `<svg class="icon ${cls}" viewBox="0 0 24 24" fill="none" stroke="currentColor"
    stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">${path}</svg>`;
}

export function setPage(title, subtitle = '') {
  const titleEl = document.getElementById('page-title');
  const subEl = document.getElementById('page-subtitle');
  if (titleEl) titleEl.textContent = title;
  if (subEl) subEl.textContent = subtitle;
}

export function emptyState(title, hint = '', action = '') {
  return `<div class="empty-state">
    <div class="empty-icon">${icon('layers')}</div>
    <strong>${esc(title)}</strong>
    ${hint ? `<p>${esc(hint)}</p>` : ''}
    ${action}
  </div>`;
}

export function spinner(label = '加载中…') {
  return `<div class="loading"><span class="spinner"></span>${esc(label)}</div>`;
}

export function field(label, input, hint = '') {
  return `<label class="field"><span>${esc(label)}</span>${input}${hint ? `<small>${esc(hint)}</small>` : ''}</label>`;
}

export function modal({ title, subtitle = '', body = '', width = '720px', actions = [], onClose = null }) {
  const root = document.getElementById('modal-root');
  const backdrop = document.createElement('div');
  backdrop.className = 'modal-backdrop';
  const dialog = document.createElement('div');
  dialog.className = 'modal';
  dialog.style.maxWidth = width;
  dialog.innerHTML = `
    <header class="modal-head">
      <div><h2>${esc(title)}</h2>${subtitle ? `<p>${esc(subtitle)}</p>` : ''}</div>
      <button class="icon-btn" data-close aria-label="关闭">${icon('close')}</button>
    </header>
    <div class="modal-body">${body}</div>
    ${actions.length ? '<footer class="modal-foot"></footer>' : ''}`;
  const footer = dialog.querySelector('.modal-foot');
  let closed = false;
  const close = (result) => {
    if (closed) return;
    closed = true;
    document.removeEventListener('keydown', onKey);
    backdrop.remove();
    onClose?.(result);
  };
  const onKey = (event) => { if (event.key === 'Escape') close(); };
  (actions || []).forEach((action) => {
    const button = document.createElement('button');
    button.className = action.className || 'btn';
    button.innerHTML = action.label;
    button.addEventListener('click', async () => {
      if (action.onClick) {
        button.disabled = true;
        try {
          const result = await action.onClick(close);
          if (result !== false) close(result);
        } finally {
          button.disabled = false;
        }
      } else close();
    });
    footer.appendChild(button);
  });
  dialog.querySelectorAll('[data-close]').forEach((el) => el.addEventListener('click', () => close()));
  backdrop.addEventListener('click', (event) => { if (event.target === backdrop) close(); });
  backdrop.appendChild(dialog);
  root.appendChild(backdrop);
  document.addEventListener('keydown', onKey);
  setTimeout(() => dialog.querySelector('input,select,textarea,button')?.focus(), 30);
  return { close, dialog, root: backdrop };
}

export function confirmDialog(title, message, { confirmText = '确认', danger = false } = {}) {
  return new Promise((resolve) => {
    modal({
      title,
      body: `<p class="confirm-message">${esc(message)}</p>`,
      width: '480px',
      onClose: (result) => resolve(result === true),
      actions: [
        { label: '取消', className: 'btn ghost', onClick: (close) => { close(false); return false; } },
        { label: confirmText, className: `btn ${danger ? 'danger' : 'primary'}`, onClick: () => true },
      ],
    });
  });
}

export function drawer({ title, subtitle = '', body = '', width = '920px', footer = '', onClose = null }) {
  const root = document.getElementById('drawer-root');
  const wrap = document.createElement('div');
  wrap.className = 'drawer-backdrop';
  wrap.innerHTML = `<aside class="drawer" style="max-width:${width}">
    <header class="drawer-head">
      <div><h2>${esc(title)}</h2>${subtitle ? `<p>${esc(subtitle)}</p>` : ''}</div>
      <button class="icon-btn" data-close aria-label="关闭">${icon('close')}</button>
    </header>
    <div class="drawer-body">${body}</div>
    ${footer ? `<footer class="drawer-foot">${footer}</footer>` : ''}
  </aside>`;
  const close = () => {
    document.removeEventListener('keydown', onKey);
    wrap.remove();
    onClose?.();
  };
  const onKey = (event) => { if (event.key === 'Escape') close(); };
  wrap.addEventListener('click', (event) => { if (event.target === wrap) close(); });
  wrap.querySelectorAll('[data-close]').forEach((el) => el.addEventListener('click', close));
  root.appendChild(wrap);
  document.addEventListener('keydown', onKey);
  return { close, root: wrap, body: wrap.querySelector('.drawer-body'), footer: wrap.querySelector('.drawer-foot') };
}

export async function copyText(text) {
  try {
    await navigator.clipboard.writeText(String(text ?? ''));
    return true;
  } catch {
    const area = document.createElement('textarea');
    area.value = String(text ?? '');
    document.body.appendChild(area);
    area.select();
    document.execCommand('copy');
    area.remove();
    return true;
  }
}

export function downloadText(filename, text, type = 'application/json') {
  const blob = new Blob([text], { type });
  const link = document.createElement('a');
  link.href = URL.createObjectURL(blob);
  link.download = filename;
  link.click();
  setTimeout(() => URL.revokeObjectURL(link.href), 1000);
}

export function jsonBlock(value, { maxHeight = '360px' } = {}) {
  const text = typeof value === 'string' ? value : JSON.stringify(value, null, 2);
  return `<pre class="json-block" style="max-height:${maxHeight}">${esc(text)}</pre>`;
}

export function tabs(items, active, dataAttr = 'data-tab') {
  return `<div class="segmented">${items.map((item) => `
    <button class="${item.key === active ? 'active' : ''}" ${dataAttr}="${esc(item.key)}">${esc(item.label)}</button>
  `).join('')}</div>`;
}

export function statCard(label, value, hint = '', iconName = 'layers', tone = '') {
  return `<div class="stat-card ${tone}">
    <div class="stat-icon">${icon(iconName)}</div>
    <div><span>${esc(label)}</span><strong>${esc(value)}</strong>${hint ? `<small>${esc(hint)}</small>` : ''}</div>
  </div>`;
}

export function idChip(value, { label = '', compact = false } = {}) {
  if (value === null || value === undefined || value === '') return '<span class="muted">—</span>';
  const text = String(value);
  return `<span class="id-chip${compact ? ' compact' : ''}">${label ? `<span class="id-chip-label">${esc(label)}</span>` : ''}<code>${esc(text)}</code><button type="button" class="copy-mini" data-copy="${esc(text)}" title="复制 ${esc(text)}" aria-label="复制 ${esc(text)}">${icon('copy')}</button></span>`;
}

export function processMeta(task, defFallback = null) {
  const name = task?.processDefName || defFallback?.name || '';
  const key = task?.processDefKey || defFallback?.keyName || '';
  const version = task?.definitionVersion ?? defFallback?.version;
  const defId = task?.processDefId ?? defFallback?.id;
  if (!name && !key && !defId) return '<span class="muted">—</span>';
  const title = name || key || `定义 ${defId}`;
  const parts = [];
  if (key) parts.push(`<code>${esc(key)}</code>`);
  if (version !== null && version !== undefined && version !== '') {
    parts.push(`<span class="version-badge">v${esc(version)}</span>`);
  }
  if (!key && defId) parts.push(`<code>#${esc(defId)}</code>`);
  return `<div class="proc-cell"><strong class="proc-name">${esc(title)}</strong>${parts.length ? `<div class="proc-sub">${parts.join(' ')}</div>` : ''}</div>`;
}

export function defOptionLabel(def) {
  if (!def) return '';
  const key = def.keyName || '';
  const name = def.name || key;
  const ver = def.version ?? '';
  return name && key && name !== key ? `${name} (${key}) · v${ver}` : `${name || key} · v${ver}`;
}

const HUMAN_AUDIT_ACTIONS = new Set([
  'START', 'APPROVE', 'REJECT', 'TRANSFER', 'ADD_SIGN', 'REJECT_TO_NODE', 'JUMP_TO_NODE', 'RECALL', 'WITHDRAW',
]);
const EXCEPTION_AUDIT_ACTIONS = new Set([
  'REJECT', 'REJECT_TO_NODE', 'JUMP_TO_NODE', 'RECALL', 'WITHDRAW',
  'RECALL_CANCEL_CHILD', 'RECALL_ROLLBACK_PARENT', 'INSTANCE_REJECTED', 'INSTANCE_CANCELED', 'INSTANCE_TERMINATED',
]);

function buildNodeNameMap(definition) {
  const map = new Map();
  for (const node of definition?.doc?.nodes || []) {
    if (node?.key && node?.name) map.set(node.key, node.name);
  }
  return map;
}

function formatNodeDisplay(log, nodeMap) {
  const name = log.nodeName || (log.nodeDefKey ? nodeMap.get(log.nodeDefKey) : '') || '';
  if (name && log.nodeDefKey && name !== log.nodeDefKey) return `${name}（${log.nodeDefKey}）`;
  return name || log.nodeDefKey || (log.nodeId && Number(log.nodeId) !== 0 ? `节点 ${log.nodeId}` : '—');
}

function formatTimelineHeadline(log, nodeMap) {
  const rawOp = log.operatorId !== null && log.operatorId !== undefined && Number(log.operatorId) !== 0
    ? `操作人 ${log.operatorId}` : '系统';
  const op = log.delegatorId ? `${rawOp}（代理 ${log.delegatorId}）` : rawOp;
  const node = formatNodeDisplay(log, nodeMap);
  const assignee = log.assigneeId !== null && log.assigneeId !== undefined ? `办理人 ${log.assigneeId}` : '';
  const action = log.action || '';
  if (action === 'START') return `${op} 发起流程`;
  if (action.startsWith('INSTANCE_')) return log.opinion || `${auditActionLabel(action)}`;
  if (action === 'APPROVE') {
    return `${op} 在【${node}】审批通过${assignee ? `（${assignee}）` : ''}`;
  }
  if (action === 'REJECT') {
    return `${op} 在【${node}】审批驳回${assignee ? `（${assignee}）` : ''}`;
  }
  if (action === 'REJECT_TO_NODE' || action === 'JUMP_TO_NODE') {
    return `${op} 在【${node}】执行${auditActionLabel(action)}${assignee ? `（${assignee}）` : ''}`;
  }
  if (action === 'TRANSFER' || action === 'ADD_SIGN') {
    return `${op} 对【${node}】任务执行${auditActionLabel(action)}${assignee ? `（原${assignee}）` : ''}`;
  }
  if (action === 'RECALL') {
    return `${op} 在【${node}】发起动作撤回${assignee ? `（原${assignee}）` : ''}`;
  }
  if (action === 'WITHDRAW') {
    return `${op} 撤回整个流程实例`;
  }
  return `${op} · ${auditActionLabel(action)}${node && node !== '—' ? ` · ${node}` : ''}`;
}

/** 渲染完整操作流水时间线/明细表（支持过滤、正/倒序、视图切换与任务下钻）。 */
export function renderOperationTimeline(logs = [], {
  rootInstanceId = '',
  definition = null,
  order = 'asc',
  filter = 'all',
  viewMode = 'timeline',
} = {}) {
  const all = Array.isArray(logs) ? logs : [];
  const nodeMap = buildNodeNameMap(definition);
  const filtered = all.filter((log) => {
    if (filter === 'human') return HUMAN_AUDIT_ACTIONS.has(log.action);
    if (filter === 'exception') return EXCEPTION_AUDIT_ACTIONS.has(log.action);
    return true;
  });
  const sorted = [...filtered].sort((a, b) => {
    const ta = a.createdAt ? new Date(a.createdAt).getTime() : 0;
    const tb = b.createdAt ? new Date(b.createdAt).getTime() : 0;
    if (ta !== tb) return order === 'asc' ? ta - tb : tb - ta;
    const ia = Number(a.id || 0);
    const ib = Number(b.id || 0);
    return order === 'asc' ? ia - ib : ib - ia;
  });

  const humanCount = all.filter((l) => HUMAN_AUDIT_ACTIONS.has(l.action)).length;
  const exCount = all.filter((l) => EXCEPTION_AUDIT_ACTIONS.has(l.action)).length;

  const toolbar = `<div class="op-toolbar">
    <div class="op-filter-group">
      ${[
        ['all', `全部 ${all.length}`],
        ['human', `人工审批 ${humanCount}`],
        ['exception', `退回 / 驳回 / 撤回 ${exCount}`],
      ].map(([key, label]) => `<button type="button" class="pill-btn ${filter === key ? 'active' : ''}" data-op-filter="${key}">${esc(label)}</button>`).join('')}
    </div>
    <div class="op-filter-group">
      <button type="button" class="btn ghost small" data-op-order="${order === 'asc' ? 'desc' : 'asc'}">${icon('history')}${order === 'asc' ? '正序（发起 → 现在）' : '倒序（最新优先）'}</button>
      <button type="button" class="btn ghost small" data-op-mode="${viewMode === 'timeline' ? 'table' : 'timeline'}">${icon('grid')}${viewMode === 'timeline' ? '切换明细表' : '切换时间线'}</button>
    </div>
  </div>`;

  if (!sorted.length) {
    return `${toolbar}<div class="empty-inline">当前筛选条件下暂无操作记录</div>`;
  }

  if (viewMode === 'table') {
    return `${toolbar}<div class="table-wrap"><table class="data-table"><thead><tr>
      <th>序号</th><th>动作</th><th>节点</th><th>操作人</th><th>任务处理人</th><th>任务</th><th>意见 / 详情</th><th>状态</th><th>时间</th><th>来源</th>
    </tr></thead><tbody>${sorted.map((log, idx) => {
      const seq = order === 'asc' ? idx + 1 : sorted.length - idx;
      const node = formatNodeDisplay(log, nodeMap);
      const isChild = rootInstanceId && String(log.instanceId) !== String(rootInstanceId);
      return `<tr>
        <td class="mono">${String(seq).padStart(2, '0')}</td>
        <td>${auditActionPill(log.action)}</td>
        <td>${esc(node)}</td>
        <td>${log.operatorId !== null && log.operatorId !== undefined && Number(log.operatorId) !== 0 ? `${esc(log.operatorId)}${log.delegatorId ? ` <span class="pill info">代理 ${esc(log.delegatorId)}</span>` : ''}` : '<span class="muted">系统</span>'}</td>
        <td>${esc(log.assigneeId ?? '—')}</td>
        <td>${log.taskId ? `<button type="button" class="link-btn mono" data-task-open="${esc(log.taskId)}">${esc(log.taskId)}</button>` : '<span class="muted">—</span>'}</td>
        <td class="audit-opinion" title="${esc(log.opinion || '')}">${esc(log.opinion || '—')}</td>
        <td>${log.effective ? '<span class="pill ok">生效</span>' : '<span class="pill muted">无效</span>'}</td>
        <td title="${esc(fmtDate(log.createdAt))}">${esc(fmtDate(log.createdAt))}</td>
        <td>${isChild ? `<span class="id-link-group"><button type="button" class="link-btn" data-op-instance="${esc(log.instanceId)}">子实例 ${esc(log.instanceId)}</button><button type="button" class="copy-mini" data-copy="${esc(log.instanceId)}" title="复制子实例 ID" aria-label="复制子实例 ID">${icon('copy')}</button></span>` : '<span class="pill muted">本实例</span>'}</td>
      </tr>`;
    }).join('')}</tbody></table></div>`;
  }

  return `${toolbar}<div class="op-timeline">${sorted.map((log, idx) => {
    const seq = order === 'asc' ? idx + 1 : sorted.length - idx;
    const tone = auditActionTone(log.action);
    const headline = formatTimelineHeadline(log, nodeMap);
    const isChild = rootInstanceId && String(log.instanceId) !== String(rootInstanceId);
    const nodeText = formatNodeDisplay(log, nodeMap);
    return `<article class="op-item ${isChild ? 'is-child' : ''}">
      <div class="op-step">${String(seq).padStart(2, '0')}</div>
      <div class="op-rail"><span class="op-dot ${esc(tone)}"></span></div>
      <div class="op-card">
        <div class="op-card-head">
          <div class="op-card-title">
            ${auditActionPill(log.action)}
            <strong class="op-summary">${esc(headline)}</strong>
            ${isChild ? `<span class="id-link-group"><button type="button" class="link-btn" data-op-instance="${esc(log.instanceId)}">子实例 ${esc(log.instanceId)}</button><button type="button" class="copy-mini" data-copy="${esc(log.instanceId)}" title="复制子实例 ID" aria-label="复制子实例 ID">${icon('copy')}</button></span>` : ''}
            ${log.delegatorId ? `<span class="pill info">委托代办${log.delegationRuleId ? ` · 规则 #${esc(log.delegationRuleId)}` : ''}</span>` : ''}
            ${log.effective === false ? '<span class="pill muted">未生效</span>' : ''}
          </div>
          <span class="op-time" title="${esc(fmtDate(log.createdAt))}">${esc(fmtDate(log.createdAt))} · ${esc(relativeTime(log.createdAt))}</span>
        </div>
        <div class="op-meta">
          <span>节点：<b>${esc(nodeText)}</b></span>
          ${log.operatorId !== null && log.operatorId !== undefined && Number(log.operatorId) !== 0 ? `<span>操作人：<b>${esc(log.operatorId)}</b></span>` : ''}
          ${log.assigneeId !== null && log.assigneeId !== undefined ? `<span>办理人：<b>${esc(log.assigneeId)}</b></span>` : ''}
          ${log.taskId ? `<span>任务：<button type="button" class="link-btn mono" data-task-open="${esc(log.taskId)}">${esc(log.taskId)}</button></span>` : ''}
        </div>
        ${log.opinion ? `<div class="op-opinion">${esc(log.opinion)}</div>` : ''}
      </div>
    </article>`;
  }).join('')}</div>`;
}

export function bindOperationTimeline(container, {
  onFilter,
  onOrder,
  onViewMode,
  onOpenTask,
  onOpenInstance,
} = {}) {
  if (!container) return;
  container.querySelectorAll('[data-op-filter]').forEach((el) => el.addEventListener('click', () => {
    onFilter?.(el.dataset.opFilter);
  }));
  container.querySelectorAll('[data-op-order]').forEach((el) => el.addEventListener('click', () => {
    onOrder?.(el.dataset.opOrder);
  }));
  container.querySelectorAll('[data-op-mode]').forEach((el) => el.addEventListener('click', () => {
    onViewMode?.(el.dataset.opMode);
  }));
  container.querySelectorAll('[data-task-open]').forEach((el) => el.addEventListener('click', (event) => {
    event.stopPropagation();
    onOpenTask?.(el.dataset.taskOpen);
  }));
  container.querySelectorAll('[data-op-instance]').forEach((el) => el.addEventListener('click', (event) => {
    event.stopPropagation();
    onOpenInstance?.(el.dataset.opInstance);
  }));
}
