/** 流程管理：定义列表、搜索、发布/导入、启动实例、JSON 查看与软删除。 */
import { get, post, del, toast, success, fail } from './api.js';
import { loadDefinitions, loadDefinition, invalidateDefinition } from './data.js';
import { navigate } from './router.js';
import { setPage, modal, confirmDialog, emptyState, icon, jsonBlock, copyText, downloadText, idChip } from './ui.js';
import { esc, fmtDate, statusPill, commandId, safeJsonParse } from './store.js';
import { mountDiagram } from './diagram.js';

let search = '';

export async function render(params = {}) {
  setPage('流程管理', '版本、发布、启停与实例入口');
  search = params.q || '';
  const view = document.getElementById('view');
  view.innerHTML = '<div class="loading"><span class="spinner"></span>加载流程定义…</div>';
  try {
    const defs = await loadDefinitions(true);
    renderPage(view, defs);
  } catch (error) {
    fail(error);
    view.innerHTML = emptyState('流程定义加载失败', error.message, '<button class="btn primary" data-action="reload">重试</button>');
    view.querySelector('[data-action="reload"]')?.addEventListener('click', () => render(params));
  }
  return null;
}

function renderPage(view, defs) {
  const filtered = defs.filter((def) => {
    if (!search) return true;
    const text = `${def.name || ''} ${def.keyName || ''} ${def.id} ${def.startNodeKey || ''}`.toLowerCase();
    return text.includes(search.toLowerCase());
  });
  const active = defs.filter((d) => Number(d.status) === 1);
  const keys = new Set(active.map((d) => d.keyName));
  view.innerHTML = `
    <div class="page-stack">
      <section class="toolbar-card">
        <div class="toolbar-left">
          <label class="search-field">${icon('search')}<input id="def-search" value="${esc(search)}" placeholder="搜索流程名称、Key 或 ID" autocomplete="off"></label>
          <span class="toolbar-meta">${filtered.length} 个版本 · ${keys.size} 个流程 Key</span>
        </div>
        <div class="toolbar-actions">
          <button class="btn ghost" data-action="import">${icon('upload')}导入 JSON</button>
          <button class="btn ghost" data-action="refresh">${icon('refresh')}刷新</button>
          <button class="btn primary" data-action="new">${icon('plus')}新建流程</button>
        </div>
      </section>

      ${filtered.length ? `<section class="card table-card">
        <div class="table-wrap"><table class="data-table definitions-table">
          <thead><tr><th>流程名称</th><th>流程 Key</th><th>版本</th><th>启用状态</th><th>节点</th><th>创建时间</th><th class="actions-col">操作</th></tr></thead>
          <tbody>${filtered.map((def) => `
            <tr data-id="${esc(def.id)}">
              <td><div class="name-cell"><span class="def-dot"></span><div><strong>${esc(def.name || def.keyName)}</strong>
                <small>ID ${idChip(def.id, { compact: true })} · 起点 ${esc(def.startNodeKey || '—')}</small></div></div></td>
              <td>${idChip(def.keyName, { compact: true })}</td>
              <td><span class="version-badge">v${def.version}</span></td>
              <td><button type="button" class="pill status-toggle ${Number(def.status) === 1 ? 'ok' : 'muted'}" data-action="toggle-status" data-id="${esc(def.id)}" title="${Number(def.status) === 1 ? '点击停用流程' : '点击启用流程'}">${Number(def.status) === 1 ? '启用中' : '已停用'}</button></td>
              <td>${def.nodeCount ?? 0}</td>
              <td>${esc(fmtDate(def.createdAt))}</td>
              <td class="actions-col"><div class="row-actions">
                <button class="btn small primary" data-action="design" data-id="${esc(def.id)}">${icon('design')}设计</button>
                <button class="btn small ghost" data-action="instances" data-id="${esc(def.id)}">${icon('play')}实例</button>
                <button class="btn small ghost" data-action="tasks" data-id="${esc(def.id)}">${icon('task')}任务</button>
                <button class="btn small ghost" data-action="trajectory" data-id="${esc(def.id)}">${icon('flow')}轨迹</button>
                <button class="btn small ghost" data-action="start" data-id="${esc(def.id)}" ${Number(def.status) === 1 ? '' : 'disabled title="流程已停用，不能发起新实例"'}>发起</button>
                <button class="btn small ghost" data-action="json" data-id="${esc(def.id)}">JSON</button>
                <button class="btn small danger" data-action="delete" data-id="${esc(def.id)}" title="仅从未创建过流程实例的版本可删除">${icon('trash')}</button>
              </div></td>
            </tr>`).join('')}</tbody>
        </table></div>
      </section>` : emptyState(search ? '没有匹配的流程' : '还没有流程定义',
        search ? '尝试更换关键字，或清空搜索。' : '从设计器创建第一个流程，或导入已有 JSON。',
        `<div class="row gap"><button class="btn ghost" data-action="clear-search">清空搜索</button><button class="btn primary" data-action="new">${icon('plus')}新建流程</button></div>`)}

      <section class="card hint-card">
        <div class="card-head"><div><h2>版本说明</h2><p>同一个 Key 重复发布会自动递增版本，旧版本保留用于运行中实例。</p></div></div>
        <div class="hint-grid">
          <div><strong>发布</strong><span>设计器点击发布，后端编译校验通过后注册为最新版本。</span></div>
          <div><strong>启停与删除</strong><span>启用状态控制能否发起新实例，停用不影响已有实例；“删除”只能移除从未创建过流程实例的版本。</span></div>
          <div><strong>实例</strong><span>按定义查看最近 200 个实例；运行图使用定义 JSON 中的布局坐标。</span></div>
        </div>
      </section>
    </div>`;

  const searchInput = view.querySelector('#def-search');
  searchInput?.addEventListener('input', () => {
    search = searchInput.value;
    renderPage(view, defs);
    const next = view.querySelector('#def-search');
    next?.focus();
    next?.setSelectionRange(search.length, search.length);
  });
  searchInput?.addEventListener('keydown', (event) => {
    if (event.key === 'Escape') { search = ''; renderPage(view, defs); }
  });
  view.querySelectorAll('[data-action]').forEach((el) => {
    el.addEventListener('click', () => handleAction(el.dataset.action, el.dataset.id, defs));
  });
}

async function handleAction(action, id, defs) {
  const def = defs.find((item) => String(item.id) === String(id));
  switch (action) {
    case 'new':
      navigate('designer');
      break;
    case 'refresh':
      render({ q: search });
      break;
    case 'clear-search':
      search = '';
      render();
      break;
    case 'design':
      navigate('designer', { defId: id });
      break;
    case 'instances':
      navigate('instances', { defId: id });
      break;
    case 'tasks':
      navigate('tasks', { processDefId: id });
      break;
    case 'trajectory':
      if (def) openTrajectoryModal(def);
      break;
    case 'start':
      if (def) openStartModal(def);
      break;
    case 'json':
      if (def) openJsonModal(def);
      break;
    case 'toggle-status':
      if (def) toggleDefinitionStatus(def);
      break;
    case 'delete':
      if (def) deleteDefinition(def);
      break;
    case 'import':
      openImportModal();
      break;
    default:
      break;
  }
}

function openStartModal(def) {
  if (Number(def.status) !== 1) {
    toast('该流程定义已停用，不能发起新实例', 'error');
    return;
  }
  const variables = '{\n  "amount": 2000,\n  "reason": "示例申请"\n}';
  modal({
    title: `发起「${def.name || def.keyName}」`,
    subtitle: `Key ${def.keyName} · v${def.version} · ${def.nodeCount || 0} 个节点`,
    width: '620px',
    body: `<div class="form-grid">
      <label class="field"><span>发起人 ID</span><input id="start-started-by" type="number" value="${esc(localStorage.getItem('flow.operatorId') || '88')}"></label>
      <label class="field"><span>业务幂等键 businessKey <em>可选</em></span><input id="start-business-key" placeholder="同一业务单重复发起会复用实例"></label>
      <label class="field span-2"><span>启动变量 JSON</span><textarea id="start-variables" rows="8" spellcheck="false">${esc(variables)}</textarea><small>变量会写入实例，并供网关条件、审批节点读取。</small></label>
    </div>`,
    actions: [
      { label: '取消', className: 'btn ghost', onClick: () => {} },
      {
        label: `${icon('play')}发起实例`,
        className: 'btn primary',
        onClick: async (close) => {
          const startedBy = Number(document.getElementById('start-started-by').value);
          const businessKey = document.getElementById('start-business-key').value.trim();
          const raw = document.getElementById('start-variables').value.trim();
          const parsed = raw ? safeJsonParse(raw) : {};
          if (raw && parsed === null) { toast('启动变量不是合法 JSON', 'error'); return false; }
          try {
            const created = await post('/api/v1/instances/start', {
              processDefId: def.id,
              definitionVersion: def.version,
              startedBy: startedBy || Number(localStorage.getItem('flow.operatorId') || 88),
              variables: parsed,
              ...(businessKey ? { businessKey } : {}),
            });
            success(`实例已发起：${created.instanceId}`);
            close();
            navigate('instances', { defId: def.id, instanceId: created.instanceId });
          } catch (error) { fail(error); return false; }
        },
      },
    ],
  });
}

async function openJsonModal(def) {
  try {
    const full = await loadDefinition(def.id, true);
    const text = JSON.stringify(safeJsonParse(full.definitionJson || '{}', {}), null, 2);
    const dlg = modal({
      title: `${def.name || def.keyName} · 定义 JSON`,
      subtitle: `v${def.version} · 可在设计器中导入后继续编辑`,
      width: '920px',
      body: jsonBlock(text, { maxHeight: '58vh' }),
      actions: [
        { label: '复制', className: 'btn ghost', onClick: async () => { await copyText(text); success('JSON 已复制'); return false; } },
        { label: '下载', className: 'btn ghost', onClick: () => { downloadText(`${def.keyName || 'process'}-v${def.version}.json`, text); return false; } },
        { label: '在设计器中打开', className: 'btn primary', onClick: () => navigate('designer', { defId: def.id }) },
      ],
    });
    return dlg;
  } catch (error) { fail(error); }
}

async function openTrajectoryModal(def) {
  let detail;
  let trajectory;
  try {
    [detail, trajectory] = await Promise.all([
      loadDefinition(def.id, true),
      get(`/api/v1/definitions/${def.id}/trajectory`),
    ]);
  } catch (error) {
    fail(error);
    return;
  }
  const doc = detail?.doc || {};
  const nodeTotal = Array.isArray(doc.nodes) ? doc.nodes.length : 0;
  const nodes = Array.isArray(trajectory?.nodes) ? trajectory.nodes : [];
  const edges = Array.isArray(trajectory?.edges) ? trajectory.edges : [];
  const instanceLimit = trajectory?.instanceLimit || 200;
  const instanceCount = trajectory?.instanceCount || 0;
  const totalTransitions = trajectory?.totalTransitions || 0;
  const timeRange = trajectory?.firstOccurredAt
    ? `${fmtDate(trajectory.firstOccurredAt)} → ${fmtDate(trajectory.lastOccurredAt)}`
    : '暂无流转记录';
  let diagram = null;
  const dlg = modal({
    title: `${def.name || def.keyName} · 节点轨迹`,
    subtitle: `Key ${def.keyName} · v${def.version} · 聚合最近 ${instanceLimit} 个实例的节点流转热力`,
    width: '1280px',
    body: `<div class="page-stack">
      <div class="trajectory-summary">
        <div class="trajectory-stat"><span>统计实例</span><strong>${instanceCount}</strong><small>最近 ${instanceLimit} 个实例</small></div>
        <div class="trajectory-stat"><span>流转次数</span><strong>${totalTransitions}</strong><small>START / MOVE / JUMP 等</small></div>
        <div class="trajectory-stat"><span>覆盖节点</span><strong>${nodes.length} <em>/ ${nodeTotal}</em></strong><small>至少到达一次的节点</small></div>
        <div class="trajectory-stat wide"><span>时间范围</span><strong>${esc(timeRange)}</strong><small>来源 node_transition_log · 弱一致读</small></div>
      </div>
      ${totalTransitions ? '' : '<div class="trajectory-empty">该流程还没有流转记录。图中仅展示定义结构，发起实例后可回来查看轨迹。</div>'}
      <div class="runtime-graph trajectory-graph" id="definition-trajectory"></div>
      <p class="trajectory-note">颜色越深表示经过次数越多；边标签后的数字表示该路径的累计流转次数。点击节点可查看访问次数与主要去向。</p>
    </div>`,
    actions: [
      { label: `${icon('refresh')}刷新`, className: 'btn ghost', onClick: () => { dlg.close(); openTrajectoryModal(def); return false; } },
      { label: '查看该流程实例', className: 'btn ghost', onClick: () => navigate('instances', { defId: def.id }) },
      { label: '关闭', className: 'btn primary', onClick: () => {} },
    ],
    onClose: () => {
      diagram?.destroy();
      diagram = null;
    },
  });
  const host = dlg.dialog.querySelector('#definition-trajectory');
  if (!host) return;
  if (!nodeTotal) {
    host.innerHTML = '<div class="empty-inline">定义 JSON 中没有可绘制的节点。</div>';
    return;
  }
  diagram = mountDiagram(host, doc, {
    onNodeClick: (node, info) => {
      if (!node) return;
      toast(`${node.name} · 访问 ${info.visits || 0} 次`);
    },
  });
  diagram.update({
    trajectory: { nodes, edges, instanceCount, totalTransitions },
  });
  requestAnimationFrame(() => diagram?.fit());
}

async function toggleDefinitionStatus(def) {
  const nextStatus = Number(def.status) === 1 ? 0 : 1;
  try {
    await post('/api/v1/definitions/' + def.id + '/status', { status: nextStatus });
    invalidateDefinition(def.id);
    success(nextStatus === 1
      ? '流程定义已启用，可以发起新实例'
      : '流程定义已停用，不能再发起新实例，已有实例不受影响');
    render({ q: search });
  } catch (error) { fail(error); }
}

async function deleteDefinition(def) {
  const ok = await confirmDialog('删除流程定义？',
    `确认删除「${def.name || def.keyName}」v${def.version}？仅从未创建过流程实例的版本可以删除，删除后无法恢复。`,
    { confirmText: '删除定义', danger: true });
  if (!ok) return;
  try {
    await del('/api/v1/definitions/' + def.id);
    invalidateDefinition(def.id);
    success('流程定义已删除');
    render({ q: search });
  } catch (error) { fail(error); }
}

function openImportModal() {
  const dlg = modal({
    title: '导入流程 JSON',
    subtitle: '导入后可继续在设计器调整，发布时由后端重新编译校验。',
    width: '820px',
    body: `<div class="form-grid">
      <label class="field"><span>流程 Key</span><input id="import-key" placeholder="例如 leaveProcess"></label>
      <label class="field"><span>流程名称</span><input id="import-name" placeholder="例如 请假审批流程"></label>
      <label class="field span-2"><span>选择文件</span><input id="import-file" type="file" accept="application/json,.json"></label>
      <label class="field span-2"><span>定义 JSON</span><textarea id="import-json" rows="14" spellcheck="false" placeholder='{"nodes":[...]}'></textarea></label>
      <p class="form-note span-2">兼容旧 DSL：transitions / branches 会在设计器加载时归一化为 edges。</p>
    </div>`,
    actions: [
      { label: '取消', className: 'btn ghost', onClick: () => {} },
      {
        label: `${icon('upload')}导入并打开设计器`,
        className: 'btn primary',
        onClick: () => {
          const raw = document.getElementById('import-json').value.trim();
          const doc = safeJsonParse(raw);
          if (!raw || !doc || typeof doc !== 'object') { toast('请粘贴合法 JSON 对象', 'error'); return false; }
          const key = document.getElementById('import-key').value.trim() || doc.keyName || doc.key || 'importedProcess';
          const name = document.getElementById('import-name').value.trim() || doc.name || key;
          dlg.close();
          try {
            localStorage.setItem('flow.importDraft', JSON.stringify({ doc, key, name }));
            navigate('designer', { draft: 'import' });
          } catch { toast('导入草稿保存失败', 'error'); }
          return false;
        },
      },
    ],
  });
  dlg.dialog.querySelector('#import-file')?.addEventListener('change', async (event) => {
    const file = event.target.files?.[0];
    if (!file) return;
    const text = await file.text();
    const doc = safeJsonParse(text);
    if (!doc) { toast('文件不是合法 JSON', 'error'); return; }
    dlg.dialog.querySelector('#import-json').value = text;
    if (!dlg.dialog.querySelector('#import-key').value) {
      dlg.dialog.querySelector('#import-key').value = doc.keyName || file.name.replace(/\.json$/i, '');
    }
    if (!dlg.dialog.querySelector('#import-name').value) {
      dlg.dialog.querySelector('#import-name').value = doc.name || doc.keyName || file.name.replace(/\.json$/i, '');
    }
  });
}
