/**
 * 流程设计器 v2：全屏画布、四侧连线锚点、完整 DSL 配置、撤销重做、校验与发布。
 * 画布使用 SVG + 指针事件；所有位置/连线保存在定义 JSON 的扩展字段中，后端编译会忽略未知字段。
 */
import { get, post, toast, success, fail } from './api.js';
import { loadDefinitions, loadDefinition, invalidateDefinition } from './data.js';
import { navigate } from './router.js';
import {
  setPage, emptyState, icon, modal, confirmDialog, jsonBlock, copyText, downloadText,
} from './ui.js';
import {
  normalizeDefinition, autoLayout, edgeGeometry, edgeLabel, graphBounds, NODE_W, NODE_H, typeMeta,
} from './graph.js';
import { state, esc, safeJsonParse, deepClone } from './store.js';

const NODE_TYPES = [
  'APPROVAL', 'EXCLUSIVE_GATEWAY', 'INCLUSIVE_GATEWAY', 'PARALLEL_GATEWAY',
  'JOIN_GATEWAY', 'SUBPROCESS', 'MULTI_INSTANCE', 'SERVICE_TASK', 'SCRIPT', 'TIMER', 'END',
];

let doc = null;
let defId = null;
let selected = null; // {type:'node'|'edge', id}
let subKeySearchQuery = '';
let automaticCatalog = { handlers: [], classLoadingEnabled: false, allowedClassPackages: [] };
let mode = 'select';
let zoom = 1;
let pan = { x: 0, y: 0 };
let history = [];
let future = [];
let dirty = false;
let invalidKeys = new Set();
let pendingPort = null;
let conn = null;
let drag = null;
let panning = null;
let moved = false;
let stage = null;
let svg = null;
let world = null;
let hosts = {};
let fitScheduled = false;
let bound = [];
const leaveGuard = () => {
  if (!dirty) return true;
  return confirm('当前流程有未发布的修改，确定离开设计器？');
};
const beforeUnload = (event) => {
  if (!dirty) return;
  event.preventDefault();
  event.returnValue = '';
};

export async function render(params = {}) {
  setPage('流程设计', '拖拽节点、从锚点连线、配置完整运行时参数并发布');
  const view = document.getElementById('view');
  view.innerHTML = '<div class="loading"><span class="spinner"></span>加载设计器…</div>';
  try {
    const defs = await loadDefinitions();
    try {
      const cat = await get('/api/v1/automatic-handlers');
      if (cat && typeof cat === 'object') {
        automaticCatalog = {
          handlers: Array.isArray(cat.handlers) ? cat.handlers : [],
          classLoadingEnabled: Boolean(cat.classLoadingEnabled),
          allowedClassPackages: Array.isArray(cat.allowedClassPackages) ? cat.allowedClassPackages : [],
        };
      }
    } catch {
      automaticCatalog = { handlers: [], classLoadingEnabled: false, allowedClassPackages: [] };
    }
    if (params.draft === 'import') {
      const draft = safeJsonParse(localStorage.getItem('flow.importDraft') || 'null');
      localStorage.removeItem('flow.importDraft');
      if (draft?.doc) {
        const needsLayout = !(draft.doc.nodes || []).some((n) => Number.isFinite(Number(n?.x)));
        doc = normalizeDefinition({ ...draft.doc, keyName: draft.key || draft.doc.keyName, name: draft.name || draft.doc.name });
        defId = null;
        if (needsLayout) autoLayout(doc.nodes, doc.edges);
        dirty = true;
      }
    }
    if (!doc) {
      if (params.defId) await loadDesign(params.defId);
      else doc = newDocument();
    }
    if (params.defId) defId = String(params.defId);
    renderShell(view);
    history = [];
    future = [];
    dirty = Boolean(params.draft === 'import');
    selected = null;
    syncDirtyUi();
    renderAll();
    requestAnimationFrame(() => fitView());
    state.beforeLeave = leaveGuard;
    window.addEventListener('beforeunload', beforeUnload);
    return cleanup;
  } catch (error) {
    fail(error);
    view.innerHTML = emptyState('设计器加载失败', error.message, '<button class="btn primary" data-action="retry">重试</button>');
    view.querySelector('[data-action="retry"]')?.addEventListener('click', () => render(params));
    return null;
  }
}

function cleanup() {
  if (state.beforeLeave === leaveGuard) state.beforeLeave = null;
  window.removeEventListener('beforeunload', beforeUnload);
  bound.forEach(([target, type, handler, options]) => target.removeEventListener(type, handler, options));
  bound = [];
  if (drag?.move) document.removeEventListener('pointermove', drag.move);
  if (drag?.up) document.removeEventListener('pointerup', drag.up);
  if (panning?.move) document.removeEventListener('pointermove', panning.move);
  if (panning?.up) document.removeEventListener('pointerup', panning.up);
  if (conn?.move) document.removeEventListener('pointermove', conn.move);
  if (conn?.up) document.removeEventListener('pointerup', conn.up);
  doc = null;
  selected = null;
  pendingPort = null;
  conn = null;
  stage = svg = world = null;
  hosts = {};
}

function listen(target, type, handler, options) {
  target.addEventListener(type, handler, options);
  bound.push([target, type, handler, options]);
}

function newDocument() {
  defId = null;
  return normalizeDefinition({
    keyName: 'newProcess',
    name: '新流程',
    version: 1,
    transitionMode: 'SYNC',
    allowImplicitPassEnd: false,
    allowRecallAfterComplete: false,
    nodes: [
      { key: 'start', name: '开始', type: 'START', x: 100, y: 240 },
      { key: 'approve', name: '审批节点', type: 'APPROVAL', strategy: 'OR_SIGN', assignees: [88], x: 380, y: 240 },
      { key: 'end', name: '结束', type: 'END', x: 660, y: 240 },
    ],
    edges: [
      { source: 'start', target: 'approve' },
      { source: 'approve', target: 'end' },
    ],
  });
}

async function loadDesign(id) {
  const full = await loadDefinition(id, true);
  const needsLayout = !(full.doc.nodes || []).some((n) => Number.isFinite(Number(n?.x)));
  doc = normalizeDefinition({
    ...full.doc,
    keyName: full.keyName,
    name: full.name,
    version: full.version,
    processDefId: full.id,
  });
  defId = String(id);
  if (needsLayout) autoLayout(doc.nodes, doc.edges);
  dirty = false;
  selected = null;
  history = [];
  future = [];
}

function renderShell(view) {
  view.innerHTML = `
    <div class="designer-shell">
      <header class="designer-head">
        <div class="designer-title">
          <button class="btn ghost small" data-action="definitions">${icon('chevron', 'flip')}流程管理</button>
          <span class="designer-divider"></span>
          <div><strong id="designer-name">${esc(doc.name || doc.keyName)}</strong>
            <small><span id="designer-key">${esc(doc.keyName)}</span> · <span id="designer-version">v${doc.version}</span>
              · <span id="designer-dirty" class="dirty-indicator"></span></small></div>
        </div>
        <div class="designer-head-actions">
          <button class="btn ghost small" data-action="undo" title="撤销 (Ctrl/Cmd+Z)">${icon('history')}撤销</button>
          <button class="btn ghost small" data-action="redo" title="重做 (Shift+Ctrl/Cmd+Z)">${icon('history', 'flip')}重做</button>
          <button class="btn ghost small" data-action="validate">${icon('check')}校验</button>
          <button class="btn ghost small" data-action="import">${icon('upload')}导入</button>
          <button class="btn ghost small" data-action="export">${icon('download')}导出</button>
          <button class="btn ghost small" data-action="json">JSON</button>
          <button class="btn primary" data-action="publish">${icon('bolt')}发布</button>
        </div>
      </header>
      <div class="designer-body">
        <aside class="designer-palette">
          <div class="panel-title"><span>节点库</span><small>点击添加 · 双击画布添加审批</small></div>
          <div class="palette-list">
            ${NODE_TYPES.map((type) => {
              const meta = typeMeta(type);
              return `<button class="palette-item" data-add-type="${type}" style="--node-color:${meta.color}">
                <span class="palette-icon">${esc(meta.icon)}</span>
                <span><strong>${esc(meta.label)}</strong><small>${esc(meta.desc)}</small></span>
                <kbd>+</kbd>
              </button>`;
            }).join('')}
          </div>
          <div class="panel-title palette-defs-title"><span>已发布流程</span><small>点击加载</small></div>
          <div class="palette-defs" id="palette-defs"></div>
          <div class="palette-tip">
            <strong>快捷操作</strong>
            <span><kbd>V</kbd> 选择 · <kbd>C</kbd> 连线 · <kbd>Del</kbd> 删除</span>
            <span><kbd>Ctrl/⌘ Z</kbd> 撤销 · <kbd>Esc</kbd> 取消</span>
          </div>
        </aside>

        <section class="designer-canvas-panel">
          <div class="designer-toolstrip">
            <div class="tool-group">
              <button class="tool-btn ${mode === 'select' ? 'active' : ''}" data-mode="select" title="选择/移动 (V)">${icon('arrow')}选择</button>
              <button class="tool-btn ${mode === 'connect' ? 'active' : ''}" data-mode="connect" title="连线 (C)">${icon('flow')}连线</button>
            </div>
            <div class="tool-group">
              <button class="tool-btn" data-action="layout" title="自动分层排布">${icon('grid')}自动排布</button>
              <button class="tool-btn" data-action="fit" title="适应画布">${icon('layers')}适应</button>
            </div>
            <div class="tool-group zoom-group">
              <button class="tool-btn" data-zoom="out">−</button>
              <button class="tool-btn zoom-value" data-action="zoom-reset" id="designer-zoom">100%</button>
              <button class="tool-btn" data-zoom="in">＋</button>
            </div>
            <div class="toolspacer"></div>
            <span class="canvas-mode-hint" id="canvas-mode-hint">从节点四侧锚点拖到目标节点即可连线</span>
          </div>
          <div class="designer-stage" id="designer-stage">
            <svg class="designer-svg" id="designer-svg">
              <defs>
                <marker id="designer-arrow" markerWidth="10" markerHeight="10" refX="8" refY="3.5" orient="auto">
                  <path d="M0,0 L0,7 L9,3.5z" fill="currentColor"/>
                </marker>
                <marker id="designer-arrow-selected" markerWidth="10" markerHeight="10" refX="8" refY="3.5" orient="auto">
                  <path d="M0,0 L0,7 L9,3.5z" fill="#2563eb"/>
                </marker>
                <pattern id="designer-grid" width="28" height="28" patternUnits="userSpaceOnUse">
                  <path d="M28 0H0V28" fill="none" stroke="var(--grid-line)" stroke-width="1"/>
                </pattern>
              </defs>
              <rect class="designer-bg" width="100%" height="100%" fill="url(#designer-grid)"/>
              <g id="designer-world" class="designer-world">
                <g id="designer-temp"></g>
                <g id="designer-edges"></g>
                <g id="designer-nodes"></g>
              </g>
            </svg>
            <div class="canvas-help">双击空白快速添加审批节点 · 滚轮缩放 · 拖拽空白平移 · 选中节点按 Delete 删除</div>
            <div class="canvas-connection-hint" id="connection-hint" hidden></div>
          </div>
          <footer class="designer-statusbar">
            <span id="designer-status">${doc.nodes.length} 节点 · ${doc.edges.length} 连线</span>
            <span class="status-sep"></span>
            <span id="designer-validation-status">尚未校验</span>
            <div class="toolspacer"></div>
            <span class="muted">画布坐标会随 JSON 保存，运行图复用同一布局</span>
          </footer>
        </section>

        <aside class="designer-inspector" id="designer-inspector"></aside>
      </div>
    </div>`;

  stage = view.querySelector('#designer-stage');
  svg = view.querySelector('#designer-svg');
  world = view.querySelector('#designer-world');
  hosts = {
    nodes: view.querySelector('#designer-nodes'),
    edges: view.querySelector('#designer-edges'),
    temp: view.querySelector('#designer-temp'),
    inspector: view.querySelector('#designer-inspector'),
    paletteDefs: view.querySelector('#palette-defs'),
    hint: view.querySelector('#connection-hint'),
    modeHint: view.querySelector('#canvas-mode-hint'),
  };
  renderPaletteDefs();
  view.querySelectorAll('[data-action]').forEach((el) => listen(el, 'click', () => handleAction(el.dataset.action)));
  view.querySelectorAll('[data-add-type]').forEach((el) => listen(el, 'click', () => addNode(el.dataset.addType)));
  if (hosts.paletteDefs) {
    listen(hosts.paletteDefs, 'click', (event) => {
      const btn = event.target.closest('[data-open-def]');
      if (btn) openDefinition(btn.dataset.openDef);
    });
  }
  view.querySelectorAll('[data-mode]').forEach((el) => listen(el, 'click', () => setMode(el.dataset.mode)));
  view.querySelectorAll('[data-zoom]').forEach((el) => listen(el, 'click', () => zoomAt(el.dataset.zoom === 'in' ? 1.18 : 1 / 1.18)));
  listen(svg, 'pointerdown', onCanvasDown);
  listen(svg, 'pointermove', onCanvasMove);
  listen(svg, 'pointerup', onCanvasUp);
  listen(svg, 'pointerleave', onCanvasLeave);
  listen(svg, 'dblclick', onDoubleClick);
  listen(svg, 'wheel', onWheel, { passive: false });
  listen(document, 'keydown', onKeyDown);
  listen(window, 'resize', () => scheduleFit());
}

/* ============================ 文档与历史 ============================ */

function snapshot() {
  return JSON.stringify({
    keyName: doc.keyName, name: doc.name, version: doc.version, transitionMode: doc.transitionMode,
    allowImplicitPassEnd: doc.allowImplicitPassEnd, allowRecallAfterComplete: doc.allowRecallAfterComplete,
    variableMode: doc.variableMode || 'LENIENT',
    declaredVariables: doc.declaredVariables || [],
    variableDefaults: doc.variableDefaults || {},
    startFormKey: doc.startFormKey || '',
    startFormVersion: doc.startFormVersion ?? null,
    titleTemplate: doc.titleTemplate || '',
    approvalLayout: doc.approvalLayout || 'SPLIT',
    startNodeKey: doc.startNodeKey, processDefId: doc.processDefId, nodes: doc.nodes, edges: doc.edges,
  });
}

function pushHistory() {
  history.push(snapshot());
  if (history.length > 100) history.shift();
  future = [];
  dirty = true;
  syncDirtyUi();
}

function applySnapshot(text) {
  const parsed = safeJsonParse(text);
  if (!parsed) return;
  doc = normalizeDefinition({
    ...parsed,
    nodes: parsed.nodes.map((n) => ({ ...n })),
  });
  if (selected?.type === 'node' && !doc.nodes.some((n) => n.key === selected.id)) selected = null;
  if (selected?.type === 'edge' && !doc.edges.some((e) => e.id === selected.id)) selected = null;
  renderAll();
  syncDirtyUi();
}

function undo() {
  if (!history.length) return;
  future.push(snapshot());
  applySnapshot(history.pop());
  dirty = true;
  syncDirtyUi();
}

function redo() {
  if (!future.length) return;
  history.push(snapshot());
  applySnapshot(future.pop());
  dirty = true;
  syncDirtyUi();
}

function syncDirtyUi() {
  const label = document.getElementById('designer-dirty');
  if (label) {
    label.textContent = dirty ? '未发布的修改' : '已同步';
    label.classList.toggle('dirty', dirty);
  }
  const name = document.getElementById('designer-name');
  const key = document.getElementById('designer-key');
  const version = document.getElementById('designer-version');
  if (name) name.textContent = doc.name || doc.keyName;
  if (key) key.textContent = doc.keyName;
  if (version) version.textContent = `v${doc.version}`;
}

/* ============================ 渲染 ============================ */

function renderAll() {
  if (!hosts.nodes) return;
  renderCanvas();
  renderInspector();
  renderStatus();
}

function renderCanvas() {
  if (!hosts.nodes) return;
  const nodeByKey = new Map(doc.nodes.map((n) => [n.key, n]));
  hosts.edges.innerHTML = doc.edges.map((edge) => {
    const a = nodeByKey.get(edge.source);
    const b = nodeByKey.get(edge.target);
    if (!a || !b) return '';
    const geo = edgeGeometry(a, b);
    const isSelected = selected?.type === 'edge' && selected.id === edge.id;
    return `<g class="designer-edge ${isSelected ? 'selected' : ''}" data-edge-id="${esc(edge.id)}">
      <path class="edge-hit" d="${geo.d}"/>
      <path class="edge-path" d="${geo.d}" marker-end="url(#${isSelected ? 'designer-arrow-selected' : 'designer-arrow'})"/>
      <text class="edge-label" x="${geo.labelX}" y="${geo.labelY}">${esc(edgeLabel(edge))}</text>
    </g>`;
  }).join('');

  hosts.nodes.innerHTML = doc.nodes.map((node) => {
    const meta = typeMeta(node.type);
    const isSelected = selected?.type === 'node' && selected.id === node.key;
    const invalid = invalidKeys.has(node.key);
    const badges = [];
    if (node.type === 'APPROVAL' && node.assignees?.length) badges.push(`处理人 ${node.assignees.length}`);
    if (node.timeout?.afterSeconds > 0) badges.push(`超时 ${node.timeout.afterSeconds}s`);
    if (node.type === 'SUBPROCESS') {
      const count = node.subProcessKeys?.length || (node.subProcessResolver ? 1 : 0) || (node.subProcessStartNodeKey ? 1 : 0);
      if (count) badges.push(`子流程 ${count}`);
    }
    if (node.type === 'MULTI_INSTANCE' && node.multiInstanceTargets?.length) badges.push(`实例 ${node.multiInstanceTargets.length}`);
    const connectTarget = pendingPort && (pendingPort.key !== node.key || (node.type !== 'START' && node.type !== 'END'));
    return `<g class="designer-node type-${esc(node.type)} ${isSelected ? 'selected' : ''} ${invalid ? 'invalid' : ''} ${pendingPort?.key === node.key ? 'connect-source' : ''} ${connectTarget ? 'connect-target' : ''}"
      data-node-key="${esc(node.key)}" transform="translate(${node.x},${node.y})" style="--node-color:${meta.color}" tabindex="0">
      <rect class="node-card" width="${NODE_W}" height="${NODE_H}" rx="13"/>
      <rect class="node-accent" width="5" height="${NODE_H}" rx="2.5"/>
      <text class="node-icon" x="22" y="30">${esc(meta.icon)}</text>
      <text class="node-name" x="46" y="29">${esc(node.name)}</text>
      <text class="node-key" x="46" y="48">${esc(node.key)}</text>
      <text class="node-type" x="${NODE_W - 14}" y="29" text-anchor="end">${esc(meta.label)}</text>
      ${badges.length ? `<text class="node-badge-text" x="14" y="${NODE_H - 11}">${esc(badges.join(' · '))}</text>` : ''}
      <circle class="designer-port port-left" data-node-key="${esc(node.key)}" data-side="left" cx="0" cy="${NODE_H / 2}" r="7"/>
      <circle class="designer-port port-right" data-node-key="${esc(node.key)}" data-side="right" cx="${NODE_W}" cy="${NODE_H / 2}" r="7"/>
      <circle class="designer-port port-top" data-node-key="${esc(node.key)}" data-side="top" cx="${NODE_W / 2}" cy="0" r="7"/>
      <circle class="designer-port port-bottom" data-node-key="${esc(node.key)}" data-side="bottom" cx="${NODE_W / 2}" cy="${NODE_H}" r="7"/>
    </g>`;
  }).join('');

  hosts.temp.innerHTML = conn
    ? `<path class="temp-path" d="M${conn.x1} ${conn.y1} C${conn.x1 + 70} ${conn.y1}, ${conn.x2 - 70} ${conn.y2}, ${conn.x2} ${conn.y2}"/>`
    : '';
  world.setAttribute('transform', `translate(${pan.x},${pan.y}) scale(${zoom})`);
  const zoomLabel = document.getElementById('designer-zoom');
  if (zoomLabel) zoomLabel.textContent = `${Math.round(zoom * 100)}%`;
  if (pendingPort) {
    hosts.hint.hidden = false;
    hosts.hint.innerHTML = `已选择起点 <b>${esc(pendingPort.key)}</b> · 点击目标节点（或再次点击自身形成自环）完成连线 <button class="btn ghost small" data-cancel-connect>取消</button>`;
    hosts.hint.querySelector('[data-cancel-connect]')?.addEventListener('click', () => { pendingPort = null; renderCanvas(); });
    hosts.modeHint.textContent = '连线模式：点击目标节点完成';
  } else {
    hosts.hint.hidden = true;
    hosts.modeHint.textContent = mode === 'connect' ? '点击起点再点击目标节点' : '从节点四侧锚点拖到目标节点即可连线';
  }
}

function renderPaletteDefs() {
  if (!hosts.paletteDefs) return;
  hosts.paletteDefs.innerHTML = (state.defs.length ? state.defs : []).map((def) => `
    <button class="palette-def ${String(def.id) === String(defId) ? 'active' : ''}" data-open-def="${esc(def.id)}" title="${esc(def.keyName)} v${def.version}">
      <span class="def-dot"></span><span>${esc(def.name || def.keyName)}<small>v${def.version}</small></span>
    </button>`).join('') || '<span class="hint">暂无已发布定义</span>';
}

function renderStatus() {
  const status = document.getElementById('designer-status');
  if (status) status.textContent = `${doc.nodes.length} 节点 · ${doc.edges.length} 连线`;
}

function renderInspector() {
  if (!hosts.inspector) return;
  const node = selected?.type === 'node' ? doc.nodes.find((n) => n.key === selected.id) : null;
  const edge = selected?.type === 'edge' ? doc.edges.find((e) => e.id === selected.id) : null;
  hosts.inspector.innerHTML = `
    <div class="inspector-tabs">
      <button class="${!node && !edge ? 'active' : ''}" data-select-process>流程属性</button>
      <button class="${node ? 'active' : ''}" data-select-node ${node ? '' : 'disabled'}>节点属性</button>
      <button class="${edge ? 'active' : ''}" data-select-edge ${edge ? '' : 'disabled'}>连线属性</button>
    </div>
    <div class="inspector-scroll">
      ${node ? renderNodeInspector(node) : edge ? renderEdgeInspector(edge) : renderProcessInspector()}
    </div>`;

  hosts.inspector.querySelectorAll('[data-select-process]').forEach((el) => el.addEventListener('click', () => selectProcess()));
  hosts.inspector.querySelectorAll('[data-select-node]').forEach((el) => el.addEventListener('click', () => { if (node) selectNode(node.key); }));
  hosts.inspector.querySelectorAll('[data-select-edge]').forEach((el) => el.addEventListener('click', () => { if (edge) selectEdge(edge.id); }));
  hosts.inspector.querySelectorAll('[data-action]').forEach((el) => el.addEventListener('click', () => handleInspectorAction(el.dataset.action, el)));
  hosts.inspector.querySelectorAll('[data-add-sub-key]').forEach((el) => el.addEventListener('click', () => {
    toggleSubProcessKey(el.dataset.addSubKey);
  }));
  hosts.inspector.querySelectorAll('[data-clear-sub-keys]').forEach((el) => el.addEventListener('click', () => {
    commitActiveInspectorField();
    const targetNode = selected?.type === 'node' ? doc.nodes.find((n) => n.key === selected.id) : null;
    if (!targetNode || !targetNode.subProcessKeys?.length) return;
    pushHistory();
    targetNode.subProcessKeys = [];
    dirty = true;
    syncDirtyUi();
    renderCanvas();
    renderInspector();
  }));
  const subSearchInput = hosts.inspector.querySelector('[data-sub-search]');
  const subPickerList = hosts.inspector.querySelector('[data-sub-picker-list]');
  const subPickerCount = hosts.inspector.querySelector('[data-sub-picker-count]');
  if (subPickerList) {
    // 委托处理滚动列表点击，避免搜索重绘后丢失事件监听
    subPickerList.addEventListener('click', (event) => {
      const btn = event.target.closest('[data-add-sub-key]');
      if (!btn) return;
      toggleSubProcessKey(btn.dataset.addSubKey);
    });
  }
  if (subSearchInput && subPickerList) {
    subSearchInput.addEventListener('input', () => {
      subKeySearchQuery = subSearchInput.value;
      const targetNode = selected?.type === 'node' ? doc.nodes.find((n) => n.key === selected.id) : null;
      const defsList = getPublishedSubProcessDefs();
      const selectedSet = new Set(targetNode?.subProcessKeys || []);
      const { html, matched, total } = renderSubPickerRows(defsList, selectedSet, subKeySearchQuery);
      subPickerList.innerHTML = html;
      if (subPickerCount) subPickerCount.textContent = `${matched} / ${total}`;
    });
  }
  hosts.inspector.querySelectorAll('[data-prop]').forEach((el) => {
    el.addEventListener('input', onInspectorInput);
    el.addEventListener('change', onInspectorChange);
  });
}

function renderProcessInspector() {
  const startNodes = doc.nodes.filter((n) => n.type === 'START');
  return `<div class="inspector-section">
    <div class="inspector-title"><div><span class="eyebrow">PROCESS</span><h3>流程属性</h3></div><span class="pill muted">${doc.nodes.length} 节点</span></div>
    <div class="form-grid single">
      <label class="field"><span>流程 Key</span><input data-live="docKey" data-prop="keyName" value="${esc(doc.keyName)}"></label>
      <label class="field"><span>流程名称</span><input data-live="docName" data-prop="name" value="${esc(doc.name)}"></label>
      <label class="field"><span>版本</span><input value="v${doc.version}" disabled><small>发布时由后端按 Key 自动递增</small></label>
      <label class="field"><span>流转模式</span><select data-prop="transitionMode">
        <option value="SYNC" ${doc.transitionMode === 'SYNC' ? 'selected' : ''}>SYNC · 整条自动链同步提交</option>
        <option value="ASYNC" ${doc.transitionMode === 'ASYNC' ? 'selected' : ''}>ASYNC · 决策同步 + 下游异步续跑</option>
      </select></label>
      <label class="field"><span>开始节点</span><select data-prop="startNodeKey">
        ${startNodes.length ? startNodes.map((n) => `<option value="${esc(n.key)}" ${doc.startNodeKey === n.key ? 'selected' : ''}>${esc(n.name)}（${esc(n.key)}）</option>`).join('') : '<option value="">请先添加 START 节点</option>'}
      </select></label>
      <label class="field"><span>隐式结束</span><select data-prop="allowImplicitPassEnd">
        <option value="false" ${!doc.allowImplicitPassEnd ? 'selected' : ''}>关闭 · 无出线必须显式结束</option>
        <option value="true" ${doc.allowImplicitPassEnd ? 'selected' : ''}>开启 · PASS 无出线时自动补 END</option>
      </select></label>
      <label class="field"><span>终态撤回</span><select data-prop="allowRecallAfterComplete">
        <option value="false" ${!doc.allowRecallAfterComplete ? 'selected' : ''}>关闭 · Root 终态不可撤回复活</option>
        <option value="true" ${doc.allowRecallAfterComplete ? 'selected' : ''}>开启 · 允许末尾动作撤回复活</option>
      </select></label>
      <label class="field"><span>变量保留模式</span><select data-prop="variableMode">
        <option value="LENIENT" ${(doc.variableMode || 'LENIENT') === 'LENIENT' ? 'selected' : ''}>LENIENT · 兼容保留全部变量</option>
        <option value="USED_ONLY" ${doc.variableMode === 'USED_ONLY' ? 'selected' : ''}>USED_ONLY · 仅保留引用/声明字段</option>
      </select></label>
      <label class="field"><span>绑定发起表单 Key <em>可选</em></span><input data-prop="startFormKey" value="${esc(doc.startFormKey || '')}" placeholder="如 expense_claim"></label>
      <label class="field"><span>摘要标题模板 <em>可选</em></span><input data-prop="titleTemplate" value="${esc(doc.titleTemplate || '')}" placeholder="{{applicant}} 的报销单 {{total}}"></label>
      <label class="field"><span>默认审批布局</span><select data-prop="approvalLayout">
        <option value="SPLIT" ${(doc.approvalLayout || 'SPLIT') === 'SPLIT' ? 'selected' : ''}>SPLIT · 左右分栏</option>
        <option value="STACK" ${doc.approvalLayout === 'STACK' ? 'selected' : ''}>STACK · 上下分栏</option>
      </select></label>
    </div>
    <div class="inspector-actions"><button class="btn ghost" data-action="validate">${icon('check')}校验流程</button><button class="btn ghost" data-action="json">${icon('eye')}查看 JSON</button></div>
  </div>`;
}

function renderNodeInspector(node) {
  const meta = typeMeta(node.type);
  const types = ['START', 'APPROVAL', 'EXCLUSIVE_GATEWAY', 'INCLUSIVE_GATEWAY', 'PARALLEL_GATEWAY',
    'JOIN_GATEWAY', 'SUBPROCESS', 'MULTI_INSTANCE', 'SERVICE_TASK', 'SCRIPT', 'TIMER', 'END'];
  return `<div class="inspector-section">
    <div class="inspector-title"><div><span class="eyebrow" style="color:${meta.color}">${esc(meta.short)}</span><h3>${esc(node.name)}</h3></div>
      <span class="node-color-large" style="background:${meta.color}"></span></div>
    <div class="form-grid single">
      <label class="field"><span>节点 Key</span><input data-prop="key" value="${esc(node.key)}"><small>字母/数字/下划线，发布前校验唯一性</small></label>
      <label class="field"><span>节点名称</span><input data-live="name" data-prop="name" value="${esc(node.name)}"></label>
      <label class="field"><span>节点类型</span><select data-prop="type">${types.map((t) =>
        `<option value="${t}" ${node.type === t ? 'selected' : ''}>${typeMeta(t).label}</option>`).join('')}</select></label>
    </div>
    ${node.type === 'APPROVAL' ? renderApprovalFields(node) : ''}
    ${node.type === 'SUBPROCESS' ? renderSubprocessFields(node) : ''}
    ${node.type === 'MULTI_INSTANCE' ? renderMultiFields(node) : ''}
    ${(node.type === 'SCRIPT' || node.type === 'SERVICE_TASK' || node.type === 'TIMER') ? renderAutomaticFields(node) : ''}
    ${node.type === 'JOIN_GATEWAY' ? `<div class="inspector-section sub"><h4>汇聚配置</h4>
      <label class="field"><span>汇聚模式</span><select data-prop="joinMode">
        <option value="WAIT_ALL" ${node.joinMode !== 'DROP_TERMINATED' ? 'selected' : ''}>WAIT_ALL · 等待全部分支</option>
        <option value="DROP_TERMINATED" ${node.joinMode === 'DROP_TERMINATED' ? 'selected' : ''}>DROP_TERMINATED · 终态分支剔除</option>
      </select></label></div>` : ''}
    <div class="inspector-section sub"><h4>流转与高级</h4>
      <div class="form-grid">
        <label class="field"><span>自动流转深度</span><input data-prop="defaultChainDepth" type="number" min="1" value="${node.defaultChainDepth ?? 8}"></label>
        <label class="field"><span>自环上限 loopGuard</span><input data-prop="loopGuard" type="number" min="0" value="${node.loopGuard ?? 0}"><small>自环节点必须 &gt; 0</small></label>
        <label class="field span-2"><span>路由策略 routeStrategy <em>可选</em></span><input data-prop="routeStrategy" value="${esc(node.routeStrategy || '')}" placeholder="自定义 FlowRouteStrategy bean 名"></label>
      </div>
    </div>
    <div class="inspector-actions">
      <button class="btn ghost small" data-action="duplicate-node">${icon('copy')}复制节点</button>
      <button class="btn danger small" data-action="delete-node">${icon('trash')}删除节点</button>
    </div>
  </div>`;
}

function renderApprovalFields(node) {
  const timeout = node.timeout || {};
  return `<div class="inspector-section sub"><h4>审批配置</h4>
    <div class="form-grid">
      <label class="field"><span>签核策略</span><select data-prop="strategy">
        <option value="OR_SIGN" ${node.strategy === 'OR_SIGN' ? 'selected' : ''}>或签 · 任一通过</option>
        <option value="COUNTERSIGN" ${node.strategy === 'COUNTERSIGN' ? 'selected' : ''}>会签 · 全部通过</option>
        <option value="PERCENTAGE" ${node.strategy === 'PERCENTAGE' ? 'selected' : ''}>比例签 · 达到阈值</option>
      </select></label>
      ${node.strategy === 'PERCENTAGE' ? `<label class="field"><span>通过比例</span><input data-prop="percentageThreshold" type="number" min="0" max="1" step="0.05" value="${node.percentageThreshold ?? 1}"><small>0–1，例如 0.6 表示 60%</small></label>` : ''}
      ${(node.strategy === 'COUNTERSIGN' || node.strategy === 'PERCENTAGE') ? `<label class="field span-2"><span>跨节点撤回策略</span><select data-prop="recallStrategy">
        <option value="SELF_ONLY" ${node.recallStrategy !== 'ALL_NODE_TASKS' ? 'selected' : ''}>SELF_ONLY · 仅撤回本人任务 · 其他已审人员保持（默认）</option>
        <option value="ALL_NODE_TASKS" ${node.recallStrategy === 'ALL_NODE_TASKS' ? 'selected' : ''}>ALL_NODE_TASKS · 全部任务撤回 · 节点所有审批人重审</option>
      </select><small>仅在节点流转到下游后的跨节点撤回生效；节点内尚未流转时始终仅撤回操作人本人。</small></label>` : ''}
      <label class="field span-2"><span>处理人 ID</span><input data-prop="assignees" value="${esc((node.assignees || []).join(', '))}" placeholder="101, 102, 103"><small>逗号分隔；节点激活时为每个处理人创建任务</small></label>
    </div>
    <div class="timeout-box">
      <label class="check-row"><input type="checkbox" data-prop="timeout.enabled" ${timeout.afterSeconds ? 'checked' : ''}><span>启用节点超时</span></label>
      ${timeout.afterSeconds ? `<div class="form-grid">
        <label class="field"><span>超时秒数</span><input data-prop="timeout.afterSeconds" type="number" min="1" value="${timeout.afterSeconds}"></label>
        <label class="field"><span>超时动作</span><select data-prop="timeout.action">
          <option value="AUTO_APPROVE" ${timeout.action === 'AUTO_APPROVE' ? 'selected' : ''}>自动通过</option>
          <option value="AUTO_REJECT" ${timeout.action === 'AUTO_REJECT' ? 'selected' : ''}>自动驳回</option>
          <option value="NOTIFY" ${timeout.action === 'NOTIFY' ? 'selected' : ''}>仅通知</option>
        </select></label>
        <label class="check-row span-2"><input type="checkbox" data-prop="timeout.notify" ${timeout.notify ? 'checked' : ''}><span>超时额外产生通知事件</span></label>
      </div>` : '<p class="hint">未启用时审批节点不会生成定时任务。</p>'}
    </div>
  </div>
  ${renderNodeFormFields(node)}
  ${renderReturnPolicyFields(node)}
  ${renderDesignationFields(node)}`;
}

function renderNodeFormFields(node) {
  const form = node.form || { formKey: '', formVersion: null, defaultAccess: 'READONLY', validateOnReject: false, fieldPermissions: {} };
  const permText = form._permRaw !== undefined
    ? form._permRaw
    : (form.fieldPermissions && Object.keys(form.fieldPermissions).length ? JSON.stringify(form.fieldPermissions, null, 2) : '');
  return `<div class="inspector-section sub"><h4>表单字段权限 <em>可选</em></h4>
    <div class="form-grid">
      <label class="field span-2"><span>默认字段权限</span><select data-prop="form.defaultAccess">
        <option value="READONLY" ${form.defaultAccess !== 'EDITABLE' && form.defaultAccess !== 'HIDDEN' ? 'selected' : ''}>READONLY · 默认只读（安全默认）</option>
        <option value="EDITABLE" ${form.defaultAccess === 'EDITABLE' ? 'selected' : ''}>EDITABLE · 默认可编辑</option>
        <option value="HIDDEN" ${form.defaultAccess === 'HIDDEN' ? 'selected' : ''}>HIDDEN · 默认隐藏（服务端剥离）</option>
      </select></label>
      <label class="check-row span-2"><input type="checkbox" data-prop="form.validateOnReject" ${form.validateOnReject ? 'checked' : ''}><span>驳回时仍校验必填字段（默认跳过）</span></label>
      <label class="field span-2"><span>字段覆盖矩阵 JSON <em>可选</em></span>
        <textarea data-prop="form.fieldPermissionsText" rows="3" placeholder='{"amount":{"access":"EDITABLE","required":true},"secret":{"access":"HIDDEN"}}'>${esc(permText)}</textarea>
        <small>支持按字段 key 覆盖 access（EDITABLE/READONLY/HIDDEN）和 required。</small>
      </label>
    </div>
  </div>`;
}

function renderReturnPolicyFields(node) {
  const rp = node.returnPolicy || { mode: 'SEQUENTIAL', fixedTargetNodeKey: '', allowedTargetNodeKeys: [], assigneeMode: 'CONFIGURED_ASSIGNEES' };
  const isFixed = Boolean(rp.fixedTargetNodeKey);
  const returnCandidates = doc.nodes.filter((n) => n.key !== node.key && (n.type === 'APPROVAL' || n.type === 'START'));
  const allowedSet = new Set(Array.isArray(rp.allowedTargetNodeKeys) ? rp.allowedTargetNodeKeys : []);
  return `<div class="inspector-section sub"><h4>退回策略</h4>
    <div class="form-grid">
      <label class="field span-2"><span>退回流向模式</span><select data-prop="returnPolicy.mode">
        <option value="SEQUENTIAL" ${rp.mode === 'SEQUENTIAL' || !rp.mode ? 'selected' : ''}>SEQUENTIAL · 退回后顺序执行</option>
        <option value="DIRECT_RETURN" ${rp.mode === 'DIRECT_RETURN' ? 'selected' : ''}>DIRECT_RETURN · 退回后直送回本节点</option>
        <option value="USER_SELECT" ${rp.mode === 'USER_SELECT' ? 'selected' : ''}>USER_SELECT · 由退回人手动选择</option>
      </select></label>
      <label class="field span-2"><span>退回目标模式</span><select data-prop="returnPolicy.targetMode">
        <option value="MANUAL" ${!isFixed ? 'selected' : ''}>用户手动选择（仅限历史已流转节点 + 开始节点）</option>
        <option value="FIXED" ${isFixed ? 'selected' : ''}>固定退回节点</option>
      </select></label>
      ${isFixed ? `<label class="field span-2"><span>固定退回目标</span><select data-prop="returnPolicy.fixedTargetNodeKey">
        ${returnCandidates.map((n) => `<option value="${esc(n.key)}" ${rp.fixedTargetNodeKey === n.key ? 'selected' : ''}>${esc(n.name || n.key)}（${esc(n.key)} · ${n.type === 'START' ? '开始' : '审批'}）</option>`).join('') || '<option value="">无可选目标</option>'}
      </select></label>` : `<label class="field span-2"><span>允许退回范围白名单 <em>可选，多选</em></span>
        <select data-prop="returnPolicy.allowedTargetNodeKeys" multiple size="${Math.min(5, Math.max(2, returnCandidates.length))}">
          ${returnCandidates.map((n) => `<option value="${esc(n.key)}" ${allowedSet.has(n.key) ? 'selected' : ''}>${esc(n.name || n.key)}（${esc(n.key)} · ${n.type === 'START' ? '开始' : '审批'}）</option>`).join('')}
        </select>
        <small>留空表示允许退回至所有已流转过的历史审批节点或开始节点。</small>
      </label>`}
      <label class="field span-2"><span>退回目标审批人策略</span><select data-prop="returnPolicy.assigneeMode">
        <option value="CONFIGURED_ASSIGNEES" ${rp.assigneeMode !== 'HISTORICAL_APPROVERS' ? 'selected' : ''}>CONFIGURED_ASSIGNEES · 按节点配置审批人</option>
        <option value="HISTORICAL_APPROVERS" ${rp.assigneeMode === 'HISTORICAL_APPROVERS' ? 'selected' : ''}>HISTORICAL_APPROVERS · 仅原实际审批通过人</option>
      </select></label>
    </div>
  </div>`;
}

function renderDesignationFields(node) {
  const rules = Array.isArray(node.designations) ? node.designations : [];
  const approvalTargets = doc.nodes.filter((n) => n.key !== node.key && n.type === 'APPROVAL');
  const gatewayTargets = doc.nodes.filter((n) => n.key !== node.key && (n.type === 'EXCLUSIVE_GATEWAY' || n.type === 'INCLUSIVE_GATEWAY'));
  const nodeByKey = new Map(doc.nodes.map((n) => [n.key, n]));
  return `<div class="inspector-section sub">
    <div style="display:flex;align-items:center;justify-content:space-between;gap:6px;flex-wrap:wrap;margin-bottom:8px;">
      <h4 style="margin:0;">后续动态指派</h4>
      <div style="display:flex;gap:6px;">
        <button type="button" class="btn ghost small" data-action="add-designation-assignee">+ 指派审批人</button>
        <button type="button" class="btn ghost small" data-action="add-designation-gateway">+ 指派网关分支</button>
      </div>
    </div>
    ${rules.length ? `<div class="form-grid" style="margin-bottom:10px;">
      <label class="field span-2"><span>指派弹窗时机（多人节点适用）</span><select data-prop="designationTriggerMode">
        <option value="LAST_APPROVER_ONLY" ${node.designationTriggerMode !== 'EVERY_APPROVER' ? 'selected' : ''}>LAST_APPROVER_ONLY · 仅最后完成节点审批人弹窗</option>
        <option value="EVERY_APPROVER" ${node.designationTriggerMode === 'EVERY_APPROVER' ? 'selected' : ''}>EVERY_APPROVER · 每人审批均可指派，最新为准</option>
      </select></label>
    </div>` : '<p class="hint">可分别添加「审批人指派」（目标为审批节点）或「网关分支指派」（目标为排他/包容网关，优先级高于条件表达式）。</p>'}
    ${rules.map((rule, idx) => {
      const targetNode = nodeByKey.get(rule.targetNodeKey);
      const isGw = rule.type === 'GATEWAY_BRANCH'
        || (!rule.type && targetNode && (targetNode.type === 'EXCLUSIVE_GATEWAY' || targetNode.type === 'INCLUSIVE_GATEWAY'));
      const ruleType = isGw ? 'GATEWAY_BRANCH' : 'ASSIGNEE';
      const isExclusive = targetNode?.type === 'EXCLUSIVE_GATEWAY';
      const usedByOthers = new Set(rules.filter((_, i) => i !== idx).map((r) => r.targetNodeKey).filter(Boolean));
      const pool = isGw ? gatewayTargets : approvalTargets;
      const canSwitchToAssignee = approvalTargets.some((n) => !usedByOthers.has(n.key));
      const canSwitchToGateway = gatewayTargets.some((n) => !usedByOthers.has(n.key));
      const gwBranches = isGw && targetNode
        ? doc.edges.filter((e) => e.source === targetNode.key && e.trigger !== 'REJECT')
        : [];
      return `<div class="timeout-box" style="margin-bottom:8px;">
        <div style="display:flex;align-items:center;justify-content:space-between;margin-bottom:6px;">
          <strong style="font-size:12px;">${isGw ? '网关分支指派' : '审批人指派'} #${idx + 1}</strong>
          <button type="button" class="btn danger small" data-action="remove-designation" data-idx="${idx}">删除</button>
        </div>
        <div class="form-grid">
          <label class="field span-2"><span>指派类型</span><select data-prop="designation.${idx}.type">
            <option value="ASSIGNEE" ${ruleType === 'ASSIGNEE' ? 'selected' : ''} ${ruleType !== 'ASSIGNEE' && !canSwitchToAssignee ? 'disabled' : ''}>审批人指派（目标为审批节点）${!approvalTargets.length ? ' · 无节点' : (!canSwitchToAssignee && ruleType !== 'ASSIGNEE' ? ' · 均已配置' : '')}</option>
            <option value="GATEWAY_BRANCH" ${ruleType === 'GATEWAY_BRANCH' ? 'selected' : ''} ${ruleType !== 'GATEWAY_BRANCH' && !canSwitchToGateway ? 'disabled' : ''}>网关分支指派（目标为排他/包容网关）${!gatewayTargets.length ? ' · 无条件网关' : (!canSwitchToGateway && ruleType !== 'GATEWAY_BRANCH' ? ' · 均已配置' : '')}</option>
          </select></label>
          <label class="field span-2"><span>目标节点</span><select data-prop="designation.${idx}.targetNodeKey">
            ${pool.map((n) => {
              const taken = usedByOthers.has(n.key);
              const typeLabel = n.type === 'APPROVAL' ? '审批' : (n.type === 'EXCLUSIVE_GATEWAY' ? '排他网关' : '包容网关');
              return `<option value="${esc(n.key)}" ${rule.targetNodeKey === n.key ? 'selected' : ''} ${taken ? 'disabled' : ''}>${esc(n.name || n.key)}（${esc(n.key)} · ${typeLabel}${taken ? ' · 已配置' : ''}）</option>`;
            }).join('')}
          </select></label>
          <label class="check-row"><input type="checkbox" data-prop="designation.${idx}.required" ${rule.required ? 'checked' : ''}><span>必填</span></label>
          <label class="check-row"><input type="checkbox" data-prop="designation.${idx}.multiple" ${rule.multiple ? 'checked' : ''} ${isExclusive ? 'disabled' : ''}><span>${isExclusive ? '排他仅单选' : '允许多选'}</span></label>
          ${!isGw ? `<label class="field span-2"><span>手工候选审批人 ID <em>可选，逗号分隔</em></span><input data-prop="designation.${idx}.candidateAssigneeIds" value="${esc((rule.candidateAssigneeIds || []).join(', '))}" placeholder="例如 201, 202；与节点审批人候选取并集"></label>
          <label class="check-row span-2"><input type="checkbox" data-prop="designation.${idx}.useTargetNodeAssignees" ${rule.useTargetNodeAssignees ? 'checked' : ''}><span>把目标审批节点已配置的审批人作为候选</span><small>未勾选且手工名单为空时，保持原有的自由输入模式。</small></label>` : `<div class="field span-2"><span>可选分支预览</span><p class="hint" style="margin:2px 0 0;">${gwBranches.length ? gwBranches.map((e) => {
            const dest = nodeByKey.get(e.target);
            const label = esc(dest?.name || e.target);
            const cond = e.condition ? `<code>${esc(e.condition)}</code>` : '默认分支';
            return `${label}（${cond}）`;
          }).join('；') : '该网关暂未连出分支，请先在画布中连接分支节点'}</p></div>`}
        </div>
      </div>`;
    }).join('')}
  </div>`;
}

function getPublishedSubProcessDefs() {
  const uniqueDefs = [];
  const seenKeys = new Set();
  for (const d of (state.defs || [])) {
    if (Number(d.status) === 0 || !d.keyName || seenKeys.has(d.keyName)) continue;
    seenKeys.add(d.keyName);
    uniqueDefs.push(d);
  }
  return uniqueDefs;
}

function toggleSubProcessKey(subKey) {
  commitActiveInspectorField();
  const targetNode = selected?.type === 'node' ? doc.nodes.find((n) => n.key === selected.id) : null;
  if (!targetNode || !subKey) return;
  pushHistory();
  const list = Array.isArray(targetNode.subProcessKeys) ? [...targetNode.subProcessKeys] : [];
  const idx = list.indexOf(subKey);
  if (idx >= 0) list.splice(idx, 1);
  else list.push(subKey);
  targetNode.subProcessKeys = list;
  dirty = true;
  syncDirtyUi();
  renderCanvas();
  renderInspector();
}

function renderSubPickerRows(uniqueDefs, selectedKeys, query) {
  const q = String(query || '').trim().toLowerCase();
  const filtered = q
    ? uniqueDefs.filter((d) => String(d.keyName || '').toLowerCase().includes(q)
      || String(d.name || '').toLowerCase().includes(q))
    : uniqueDefs;
  if (!filtered.length) {
    return {
      html: `<div class="sub-picker-empty">${uniqueDefs.length ? '未找到匹配的已发布流程' : '暂无已发布流程可选'}</div>`,
      matched: 0,
      total: uniqueDefs.length,
    };
  }
  const html = filtered.map((d) => {
    const active = selectedKeys.has(d.keyName);
    const displayName = d.name || d.keyName;
    return `<button type="button" class="sub-picker-item${active ? ' active' : ''}" data-add-sub-key="${esc(d.keyName)}" title="${esc(displayName)}（${esc(d.keyName)}）">
      <span class="sub-picker-check">${active ? '✓' : '+'}</span>
      <span class="sub-picker-info">
        <strong>${esc(displayName)}</strong>
        <code>${esc(d.keyName)}</code>
      </span>
      <span class="sub-picker-ver">v${esc(d.version ?? 1)}</span>
    </button>`;
  }).join('');
  return { html, matched: filtered.length, total: uniqueDefs.length };
}

function renderSubprocessFields(node) {
  const mode = node.subMode || (node.subProcessStartNodeKey ? 'inline' : (node.subProcessResolver ? 'resolver' : 'instance'));
  const waitForCompletion = node.waitForCompletion !== false;
  return `<div class="inspector-section sub"><h4>子流程配置</h4>
    <label class="field"><span>模式</span><select data-prop="subMode">
      <option value="inline" ${mode === 'inline' ? 'selected' : ''}>内联片段 · 本图节点组</option>
      <option value="instance" ${mode === 'instance' ? 'selected' : ''}>独立实例 · 流程 Key 列表</option>
      <option value="resolver" ${mode === 'resolver' ? 'selected' : ''}>动态解析器 · SPI bean</option>
    </select></label>
    ${mode === 'inline' ? `<label class="field"><span>子流程起始节点 Key</span><input data-prop="subProcessStartNodeKey" value="${esc(node.subProcessStartNodeKey || '')}" placeholder="例如 subStart"></label>` : ''}
    ${mode === 'instance' ? (() => {
      const selectedList = Array.isArray(node.subProcessKeys) ? node.subProcessKeys : [];
      const selectedKeys = new Set(selectedList);
      const uniqueDefs = getPublishedSubProcessDefs();
      const defByKey = new Map(uniqueDefs.map((d) => [d.keyName, d]));
      const picker = renderSubPickerRows(uniqueDefs, selectedKeys, subKeySearchQuery);
      return `<div class="sub-selected-box">
        <div class="sub-selected-head">
          <span>已选子流程（${selectedList.length}）</span>
          ${selectedList.length ? '<button type="button" class="link-btn" data-clear-sub-keys>清空</button>' : ''}
        </div>
        ${selectedList.length ? `<div class="sub-selected-tags">${selectedList.map((key) => {
          const def = defByKey.get(key);
          const label = def?.name || key;
          return `<span class="sub-tag" title="${esc(label)}（${esc(key)}）">
            <span class="sub-tag-text">${esc(label)}</span>
            <button type="button" class="sub-tag-remove" data-add-sub-key="${esc(key)}" aria-label="移除 ${esc(key)}">×</button>
          </span>`;
        }).join('')}</div>` : '<div class="sub-picker-empty compact">尚未选择子流程，请从下方搜索并点选</div>'}
      </div>
      <div class="sub-picker">
        <div class="sub-picker-toolbar">
          <input type="search" data-sub-search value="${esc(subKeySearchQuery)}" placeholder="搜索流程名称或 Key…">
          <span class="sub-picker-count" data-sub-picker-count>${picker.matched} / ${picker.total}</span>
        </div>
        <div class="sub-picker-list" data-sub-picker-list>${picker.html}</div>
      </div>
      <details class="sub-manual-details"${selectedList.some((k) => !defByKey.has(k)) ? ' open' : ''}>
        <summary>手动输入 / 粘贴 Key（每行一个）</summary>
        <label class="field" style="margin-top:6px;">
          <textarea data-prop="subProcessKeysText" rows="3" placeholder="每行填写一个流程 Key">${esc(selectedList.join('\n'))}</textarea>
          <small>支持批量粘贴或填写尚未发布的流程 Key；自引用会递归启动，受最大深度限制。</small>
        </label>
      </details>`;
    })() : ''}
    ${mode === 'resolver' ? `<label class="field"><span>解析器 Bean 名</span><input data-prop="subProcessResolver" value="${esc(node.subProcessResolver || '')}" placeholder="例如 orderSubProcessResolver"></label>` : ''}
    ${mode !== 'inline' ? `<div class="form-grid">
      <label class="field span-2"><span>执行方式</span><select data-prop="waitForCompletion">
        <option value="true" ${waitForCompletion ? 'selected' : ''}>同步等待 · 阻塞主流程（等待子流程达标后继续）</option>
        <option value="false" ${!waitForCompletion ? 'selected' : ''}>异步触发 · 不阻塞主流程（启动后立即流向下一节点）</option>
      </select></label>
      ${waitForCompletion ? `
      <label class="field"><span>完成条件</span><select data-prop="completionCondition">
        <option value="ALL" ${node.completionCondition === 'ALL' ? 'selected' : ''}>ALL · 全部完成</option>
        <option value="ANY" ${node.completionCondition === 'ANY' ? 'selected' : ''}>ANY · 任一完成</option>
        <option value="M_OF_N" ${node.completionCondition === 'M_OF_N' ? 'selected' : ''}>M_OF_N · 达到个数</option>
      </select></label>
      ${node.completionCondition === 'M_OF_N' ? `<label class="field"><span>完成个数 N</span><input data-prop="requiredCount" type="number" min="1" value="${node.requiredCount || 1}"></label>` : ''}
      <label class="field"><span>异常策略</span><select data-prop="onErrorPolicy">
        <option value="WAIT" ${node.onErrorPolicy === 'WAIT' ? 'selected' : ''}>WAIT · 继续等待</option>
        <option value="CONTINUE" ${node.onErrorPolicy === 'CONTINUE' ? 'selected' : ''}>CONTINUE · 计入完成</option>
        <option value="TERMINATE_PARENT" ${node.onErrorPolicy === 'TERMINATE_PARENT' ? 'selected' : ''}>TERMINATE_PARENT · 终止父流程</option>
      </select></label>
      <label class="field span-2"><span>回写变量（每行一个）</span><textarea data-prop="writebackVariablesText" rows="3">${esc((node.writebackVariables || []).join('\n'))}</textarea></label>
      <label class="check-row span-2"><input type="checkbox" data-prop="cancelRemainingOnComplete" ${node.cancelRemainingOnComplete !== false ? 'checked' : ''}><span>达标放行后自动取消剩余未完成子流程（ANY / M_OF_N 生效）</span></label>
      ` : `<p class="hint span-2" style="margin:0;">异步模式启动子流程后主流程立即向下流转，子流程独立运行、不阻塞主流程，也不回写主流程变量。</p>`}
    </div>` : ''}
  </div>`;
}

function renderMultiFields(node) {
  return `<div class="inspector-section sub"><h4>多实例配置</h4>
    <label class="field"><span>目标节点 Key（每行一个）</span><textarea data-prop="multiInstanceTargetsText" rows="4">${esc((node.multiInstanceTargets || []).join('\n'))}</textarea>
      <small>填写本流程图内的节点 Key，为每个目标创建 MULTI_INSTANCE 子 Token；调用外部流程请使用「子流程」节点。</small></label>
  </div>`;
}

function renderAutomaticFields(node) {
  const auto = node.automatic || { mode: 'AUTO', handler: '', params: {} };
  const modeVal = (auto.mode || 'AUTO').toUpperCase();
  const handlerVal = auto.handler || '';
  const paramsText = auto._paramsRaw !== undefined
    ? auto._paramsRaw
    : (auto.params && Object.keys(auto.params).length ? JSON.stringify(auto.params, null, 2) : '');
  const candidates = (automaticCatalog.handlers || []).filter((h) => {
    const typeOk = !Array.isArray(h.supportedNodeTypes) || !h.supportedNodeTypes.length
      || h.supportedNodeTypes.includes(node.type);
    if (!typeOk) return false;
    if (modeVal === 'BEAN') return h.source === 'BEAN';
    if (modeVal === 'SPI') return h.source === 'SPI';
    if (modeVal === 'AUTO') return true;
    return false;
  });
  const classHint = automaticCatalog.classLoadingEnabled
    ? `允许的包前缀：${automaticCatalog.allowedClassPackages.join(', ')}`
    : '当前服务未配置 workflow.automatic.allowed-class-packages（CLASS 反射加载默认关闭）';
  const placeholder = modeVal === 'CLASS'
    ? '例如 com.company.workflow.DiscountJavaTaskHandler'
    : modeVal === 'SPI'
      ? '例如 riskCheckSpi（META-INF/services 注册名）'
      : modeVal === 'BEAN'
        ? '例如 calcDiscountHandler（Spring Bean 名）'
        : `留空则按节点 Key（${node.key}）匹配，或填 Bean / SPI 名`;
  return `<div class="inspector-section sub"><h4>Java 处理器（SPI / Bean / 自定义 Class）</h4>
    <div class="form-grid single">
      <label class="field"><span>绑定模式</span><select data-prop="automatic.mode">
        <option value="AUTO" ${modeVal === 'AUTO' ? 'selected' : ''}>AUTO · 自动匹配（Bean → SPI → 节点 Key）</option>
        <option value="BEAN" ${modeVal === 'BEAN' ? 'selected' : ''}>BEAN · Spring Bean 对象</option>
        <option value="SPI" ${modeVal === 'SPI' ? 'selected' : ''}>SPI · Java ServiceLoader SPI</option>
        <option value="CLASS" ${modeVal === 'CLASS' ? 'selected' : ''}>CLASS · 自定义 Java 类全限定名</option>
      </select></label>
      ${modeVal !== 'CLASS' ? `<label class="field"><span>快速选择已注册处理器 <em>${candidates.length} 个可用</em></span>
        <select data-prop="automatic.pick">
          <option value="">— 选择已注册 Bean / SPI 填入下方 —</option>
          ${candidates.map((h) => `<option value="${esc(h.name)}" ${h.name === handlerVal ? 'selected' : ''}>[${esc(h.source)}/${esc(h.interfaceType === 'JAVA_TASK' ? '业务SPI' : '底层SPI')}] ${esc(h.name)}${h.description ? ` · ${esc(h.description)}` : ''}</option>`).join('')}
        </select></label>` : ''}
      <label class="field"><span>${modeVal === 'CLASS' ? 'Java 类全限定名 *' : (modeVal === 'AUTO' ? '处理器名称（Bean / SPI）' : '处理器名称 *')}</span>
        <input data-prop="automatic.handler" value="${esc(handlerVal)}" placeholder="${esc(placeholder)}">
        <small>${esc(modeVal === 'CLASS' ? classHint : '实现 JavaTaskHandler（推荐）或 AutomaticNodeHandler；未匹配时运行时 fail-closed 拒绝')}</small>
      </label>
      <label class="field"><span>静态参数 params（JSON 对象）<em>可选</em></span>
        <textarea data-prop="automatic.paramsText" rows="4" placeholder='{"rate": 0.85, "target": "vip"}'>${esc(paramsText)}</textarea>
        <small>以只读 Map 传入 JavaTaskContext.params()，同一 Java 类可在多节点复用</small>
      </label>
      <label class="field"><span>读取变量 reads（逗号分隔）<em>USED_ONLY</em></span>
        <input data-prop="automatic.readsText" value="${esc((auto.reads || []).join(', '))}" placeholder="amount, dept.code">
      </label>
      <label class="field"><span>写入变量 writes（逗号分隔）<em>USED_ONLY / 防冲突</em></span>
        <input data-prop="automatic.writesText" value="${esc((auto.writes || []).join(', '))}" placeholder="riskScore">
      </label>
    </div></div>`;
}

function renderEdgeInspector(edge) {
  const source = doc.nodes.find((n) => n.key === edge.source);
  const target = doc.nodes.find((n) => n.key === edge.target);
  return `<div class="inspector-section">
    <div class="inspector-title"><div><span class="eyebrow">EDGE</span><h3>连线属性</h3></div><span class="pill muted">${esc(edge.source)} → ${esc(edge.target)}</span></div>
    <div class="edge-summary">
      <div><span>来源</span><strong>${esc(source?.name || edge.source)}</strong><code>${esc(edge.source)}</code></div>
      <div><span>目标</span><strong>${esc(target?.name || edge.target)}</strong><code>${esc(edge.target)}</code></div>
    </div>
    <div class="form-grid single">
      <label class="field"><span>触发类型</span><select data-prop="trigger">
        <option value="" ${!edge.trigger ? 'selected' : ''}>默认线 · 正常完成</option>
        <option value="REJECT" ${edge.trigger === 'REJECT' ? 'selected' : ''}>驳回线 · REJECT</option>
      </select></label>
      <label class="field"><span>条件表达式 <em>可选</em></span><input data-prop="condition" value="${esc(edge.condition || '')}" placeholder="例如 amount > 1000"><small>条件线在网关/审批完成时对变量帧求值。</small></label>
    </div>
    <div class="inspector-actions"><button class="btn danger small" data-action="delete-edge">${icon('trash')}删除连线</button></div>
  </div>`;
}

/* ============================ 选择与检查器更新 ============================ */

function selectNode(key) {
  commitActiveInspectorField();
  if (selected?.type !== 'node' || selected?.id !== key) subKeySearchQuery = '';
  selected = { type: 'node', id: key };
  renderCanvas(); renderInspector();
}
function selectEdge(id) {
  commitActiveInspectorField();
  selected = { type: 'edge', id };
  renderCanvas(); renderInspector();
}
function selectProcess() {
  commitActiveInspectorField();
  selected = null;
  renderCanvas(); renderInspector();
}

function commitActiveInspectorField() {
  const active = document.activeElement;
  if (!active || !hosts.inspector?.contains(active)) return;
  if (active.dataset?.prop && active.dataset.edited === '1') {
    applyInspectorField(active, { rerender: false });
  }
}

function onInspectorInput(event) {
  const target = event.target;
  if (!target.dataset?.prop) return;
  target.dataset.edited = '1';
  delete target.dataset.committed;
  const live = target.dataset.live;
  if (!live) return;
  if (target.dataset.histPushed !== '1') {
    pushHistory();
    target.dataset.histPushed = '1';
  }
  if (live === 'docName') {
    doc.name = target.value;
    dirty = true;
    syncDirtyUi();
  } else if (live === 'docKey') {
    doc.keyName = target.value;
    dirty = true;
    syncDirtyUi();
  } else if (live === 'name') {
    const node = doc.nodes.find((n) => n.key === selected?.id);
    if (!node) return;
    node.name = target.value;
    dirty = true;
    syncDirtyUi();
    renderCanvas();
  }
}

function onInspectorChange(event) {
  applyInspectorField(event.target, { rerender: true });
}

function applyInspectorField(target, { rerender = true } = {}) {
  const prop = target?.dataset?.prop;
  if (!prop) return;
  if (target.dataset.committed === '1') return;
  const needHistory = target.dataset.histPushed !== '1';
  if (!selected) {
    if (needHistory) pushHistory();
    if (target.type === 'checkbox') doc[prop] = target.checked;
    else if (prop === 'allowImplicitPassEnd' || prop === 'allowRecallAfterComplete') doc[prop] = target.value === 'true';
    else doc[prop] = target.value;
    if (prop === 'startNodeKey') { /* no-op */ }
    target.dataset.committed = '1';
    delete target.dataset.edited;
    delete target.dataset.histPushed;
    dirty = true;
    syncDirtyUi();
    if (rerender) {
      renderCanvas();
      renderInspector();
    }
    return;
  }
  if (selected.type === 'edge') {
    const edge = doc.edges.find((e) => e.id === selected.id);
    if (!edge) return;
    if (needHistory) pushHistory();
    edge[prop] = target.value;
    target.dataset.committed = '1';
    delete target.dataset.edited;
    delete target.dataset.histPushed;
    dirty = true;
    syncDirtyUi();
    if (rerender) {
      renderCanvas(); renderInspector();
    }
    return;
  }
  const node = doc.nodes.find((n) => n.key === selected.id);
  if (!node) return;
  if (prop === 'key') {
    const raw = target.value.trim();
    if (!/^[a-zA-Z_][a-zA-Z0-9_]*$/.test(raw)) {
      toast('节点 Key 只能由字母/数字/下划线组成，且以字母或下划线开头', 'error');
      if (rerender) renderInspector();
      return;
    }
    if (doc.nodes.some((n) => n !== node && n.key === raw)) {
      toast('节点 Key 重复', 'error');
      if (rerender) renderInspector();
      return;
    }
    if (needHistory) pushHistory();
    const old = node.key;
    doc.nodes.forEach((n) => {
      n.edges?.forEach((e) => { if (e.target === old) e.target = raw; });
      if (n.returnPolicy?.fixedTargetNodeKey === old) n.returnPolicy.fixedTargetNodeKey = raw;
      if (Array.isArray(n.returnPolicy?.allowedTargetNodeKeys)) {
        n.returnPolicy.allowedTargetNodeKeys = n.returnPolicy.allowedTargetNodeKeys.map((k) => k === old ? raw : k);
      }
      if (Array.isArray(n.designations)) {
        n.designations.forEach((d) => { if (d.targetNodeKey === old) d.targetNodeKey = raw; });
      }
    });
    doc.edges.forEach((e) => { if (e.source === old) e.source = raw; if (e.target === old) e.target = raw; });
    node.key = raw;
    if (doc.startNodeKey === old) doc.startNodeKey = raw;
    selected = { type: 'node', id: raw };
  } else {
    if (needHistory) pushHistory();
    if (prop === 'type') {
      node.type = target.value;
      if (node.type === 'APPROVAL') {
        node.strategy = node.strategy || 'OR_SIGN';
        node.assignees = node.assignees?.length ? node.assignees : [88];
        node.returnPolicy = node.returnPolicy || {
          mode: 'SEQUENTIAL', fixedTargetNodeKey: '', allowedTargetNodeKeys: [], assigneeMode: 'CONFIGURED_ASSIGNEES',
        };
        node.designationTriggerMode = node.designationTriggerMode || 'LAST_APPROVER_ONLY';
        node.designations = Array.isArray(node.designations) ? node.designations : [];
      }
      if (node.type !== 'APPROVAL') {
        node.timeout = null;
      }
    } else if (prop === 'assignees') {
      node.assignees = target.value.split(/[,\s]+/).map((v) => Number(v.trim())).filter((v) => Number.isFinite(v) && v > 0);
    } else if (prop.startsWith('returnPolicy.')) {
      if (!node.returnPolicy) {
        node.returnPolicy = { mode: 'SEQUENTIAL', fixedTargetNodeKey: '', allowedTargetNodeKeys: [], assigneeMode: 'CONFIGURED_ASSIGNEES' };
      }
      const key = prop.split('.')[1];
      if (key === 'targetMode') {
        if (target.value === 'MANUAL') {
          node.returnPolicy.fixedTargetNodeKey = '';
        } else {
          const fallback = doc.nodes.find((n) => n.key !== node.key && (n.type === 'APPROVAL' || n.type === 'START'));
          node.returnPolicy.fixedTargetNodeKey = node.returnPolicy.fixedTargetNodeKey || fallback?.key || '';
        }
      } else if (key === 'allowedTargetNodeKeys') {
        const selectedKeys = Array.from(target.selectedOptions || []).map((o) => o.value).filter(Boolean);
        node.returnPolicy.allowedTargetNodeKeys = selectedKeys;
      } else {
        node.returnPolicy[key] = target.value;
      }
    } else if (prop.startsWith('designation.')) {
      const [, idxStr, field] = prop.split('.');
      const idx = Number(idxStr);
      const rule = node.designations?.[idx];
      if (rule) {
        const usedByOthers = new Set(
          (node.designations || []).filter((_, i) => i !== idx).map((r) => r.targetNodeKey).filter(Boolean),
        );
        if (field === 'type') {
          const nextType = target.value === 'GATEWAY_BRANCH' ? 'GATEWAY_BRANCH' : 'ASSIGNEE';
          const candidates = doc.nodes.filter((n) => n.key !== node.key && (nextType === 'GATEWAY_BRANCH'
            ? (n.type === 'EXCLUSIVE_GATEWAY' || n.type === 'INCLUSIVE_GATEWAY')
            : n.type === 'APPROVAL'));
          const pick = candidates.find((n) => !usedByOthers.has(n.key));
          if (!pick) {
            toast(nextType === 'GATEWAY_BRANCH'
              ? (candidates.length ? '全部排他/包容网关均已配置分支指派规则' : '画布中暂无排他网关或包容网关，请先添加条件网关并连出分支')
              : (candidates.length ? '全部审批节点均已配置指派规则' : '画布中没有其他可指派的审批节点'), 'error');
            if (rerender) renderInspector();
            return;
          }
          rule.type = nextType;
          rule.targetNodeKey = pick.key;
          if (nextType === 'GATEWAY_BRANCH') {
            rule.candidateAssigneeIds = [];
            rule.useTargetNodeAssignees = false;
            if (pick.type === 'EXCLUSIVE_GATEWAY') rule.multiple = false;
          }
        } else if (field === 'targetNodeKey') {
          if (usedByOthers.has(target.value)) {
            toast('该目标节点已配置指派规则，请勿重复选择', 'error');
            if (rerender) renderInspector();
            return;
          }
          rule.targetNodeKey = target.value;
          const targetNode = doc.nodes.find((n) => n.key === target.value);
          if (targetNode && (targetNode.type === 'EXCLUSIVE_GATEWAY' || targetNode.type === 'INCLUSIVE_GATEWAY')) {
            rule.type = 'GATEWAY_BRANCH';
            if (targetNode.type === 'EXCLUSIVE_GATEWAY') rule.multiple = false;
            rule.candidateAssigneeIds = [];
            rule.useTargetNodeAssignees = false;
          } else {
            rule.type = 'ASSIGNEE';
          }
        } else if (field === 'required' || field === 'multiple' || field === 'useTargetNodeAssignees') {
          rule[field] = Boolean(target.checked);
        } else if (field === 'candidateAssigneeIds') {
          rule.candidateAssigneeIds = target.value.split(/[,\s]+/).map((v) => Number(v.trim())).filter((v) => Number.isFinite(v) && v > 0);
        }
      }
    } else if (prop === 'subProcessKeysText') {
      node.subProcessKeys = target.value.split('\n').map((v) => v.trim()).filter(Boolean);
    } else if (prop === 'writebackVariablesText') {
      node.writebackVariables = target.value.split('\n').map((v) => v.trim()).filter(Boolean);
    } else if (prop === 'multiInstanceTargetsText') {
      node.multiInstanceTargets = target.value.split('\n').map((v) => v.trim()).filter(Boolean);
    } else if (prop === 'automatic.mode') {
      if (!node.automatic) node.automatic = { mode: 'AUTO', handler: '', params: {} };
      node.automatic.mode = target.value || 'AUTO';
    } else if (prop === 'automatic.pick') {
      if (target.value) {
        if (!node.automatic) node.automatic = { mode: 'AUTO', handler: '', params: {} };
        node.automatic.handler = target.value;
      }
    } else if (prop === 'automatic.handler') {
      if (!node.automatic) node.automatic = { mode: 'AUTO', handler: '', params: {} };
      node.automatic.handler = target.value.trim();
    } else if (prop === 'automatic.readsText' || prop === 'automatic.writesText') {
      if (!node.automatic) node.automatic = { mode: 'AUTO', handler: '', params: {}, reads: [], writes: [] };
      const field = prop === 'automatic.readsText' ? 'reads' : 'writes';
      node.automatic[field] = target.value.split(/[,;\s]+/).map((v) => v.trim()).filter(Boolean);
    } else if (prop === 'form.defaultAccess') {
      if (!node.form) node.form = { formKey: '', formVersion: null, defaultAccess: 'READONLY', validateOnReject: false, fieldPermissions: {} };
      node.form.defaultAccess = target.value || 'READONLY';
    } else if (prop === 'form.validateOnReject') {
      if (!node.form) node.form = { formKey: '', formVersion: null, defaultAccess: 'READONLY', validateOnReject: false, fieldPermissions: {} };
      node.form.validateOnReject = Boolean(target.checked);
    } else if (prop === 'form.fieldPermissionsText') {
      if (!node.form) node.form = { formKey: '', formVersion: null, defaultAccess: 'READONLY', validateOnReject: false, fieldPermissions: {} };
      const raw = target.value.trim();
      if (!raw) {
        node.form.fieldPermissions = {};
        delete node.form._permRaw;
      } else {
        try {
          const parsed = JSON.parse(raw);
          if (parsed && typeof parsed === 'object' && !Array.isArray(parsed)) {
            node.form.fieldPermissions = parsed;
            delete node.form._permRaw;
          } else {
            node.form._permRaw = target.value;
          }
        } catch {
          node.form._permRaw = target.value;
        }
      }
    } else if (prop === 'automatic.paramsText') {
      if (!node.automatic) node.automatic = { mode: 'AUTO', handler: '', params: {} };
      const raw = target.value.trim();
      if (!raw) {
        node.automatic.params = {};
        delete node.automatic._paramsRaw;
      } else {
        try {
          const parsed = JSON.parse(raw);
          if (parsed && typeof parsed === 'object' && !Array.isArray(parsed)) {
            node.automatic.params = parsed;
            delete node.automatic._paramsRaw;
          } else {
            node.automatic._paramsRaw = target.value;
          }
        } catch {
          node.automatic._paramsRaw = target.value;
        }
      }
    } else if (prop === 'subMode') {
      node.subMode = target.value;
      node.subProcessStartNodeKey = '';
      node.subProcessKeys = [];
      node.subProcessResolver = '';
      if (target.value === 'instance') node.completionCondition = node.completionCondition || 'ALL';
    } else if (prop === 'timeout.enabled') {
      node.timeout = target.checked ? { afterSeconds: 3600, action: 'NOTIFY', notify: true } : null;
    } else if (prop.startsWith('timeout.')) {
      if (!node.timeout) node.timeout = {};
      const key = prop.split('.')[1];
      if (key === 'notify') node.timeout.notify = target.checked;
      else if (key === 'afterSeconds') node.timeout.afterSeconds = Number(target.value);
      else node.timeout[key] = target.value;
    } else if (prop === 'waitForCompletion') {
      node.waitForCompletion = target.value !== 'false';
    } else if (prop === 'cancelRemainingOnComplete') {
      node.cancelRemainingOnComplete = Boolean(target.checked);
    } else if (['percentageThreshold', 'loopGuard', 'defaultChainDepth', 'requiredCount'].includes(prop)) {
      node[prop] = Number(target.value);
    } else {
      node[prop] = target.value;
    }
  }
  target.dataset.committed = '1';
  delete target.dataset.edited;
  delete target.dataset.histPushed;
  dirty = true;
  syncDirtyUi();
  if (rerender) {
    renderCanvas(); renderInspector();
  }
}

function handleInspectorAction(action, el) {
  commitActiveInspectorField();
  if (action === 'delete-node') deleteSelection();
  else if (action === 'delete-edge') deleteSelection();
  else if (action === 'duplicate-node') duplicateNode();
  else if (action === 'validate') validateAndShow();
  else if (action === 'json') showJson();
  else if (action === 'add-designation-assignee' || action === 'add-designation-gateway') {
    const node = doc.nodes.find((n) => n.key === selected?.id);
    if (!node) return;
    const isGwAction = action === 'add-designation-gateway';
    const candidates = doc.nodes.filter((n) => n.key !== node.key && (isGwAction
      ? (n.type === 'EXCLUSIVE_GATEWAY' || n.type === 'INCLUSIVE_GATEWAY')
      : n.type === 'APPROVAL'));
    if (!candidates.length) {
      toast(isGwAction
        ? '画布中暂无排他网关或包容网关，请先添加条件网关并连出分支'
        : '画布中没有其他可指派的审批节点', 'error');
      return;
    }
    const existingTargets = new Set((node.designations || []).map((d) => d.targetNodeKey));
    const pick = candidates.find((n) => !existingTargets.has(n.key));
    if (!pick) {
      toast(isGwAction ? '全部排他/包容网关均已配置分支指派规则' : '全部审批节点均已配置指派规则', 'error');
      return;
    }
    pushHistory();
    node.designations = Array.isArray(node.designations) ? node.designations : [];
    node.designations.push({
      targetNodeKey: pick.key,
      type: isGwAction ? 'GATEWAY_BRANCH' : 'ASSIGNEE',
      required: false,
      multiple: false,
      candidateAssigneeIds: [],
    });
    dirty = true; syncDirtyUi(); renderInspector();
  } else if (action === 'remove-designation') {
    const node = doc.nodes.find((n) => n.key === selected?.id);
    const idx = Number(el?.dataset?.idx);
    if (!node || !Array.isArray(node.designations) || !Number.isFinite(idx)) return;
    pushHistory();
    node.designations.splice(idx, 1);
    dirty = true; syncDirtyUi(); renderInspector();
  }
}

/* ============================ 画布交互 ============================ */

function onCanvasDown(event) {
  if (event.button !== 0) return;
  commitActiveInspectorField();
  const port = event.target.closest('.designer-port');
  const nodeEl = event.target.closest('.designer-node');
  const edgeEl = event.target.closest('.designer-edge');
  const targetKey = port?.dataset.nodeKey || nodeEl?.dataset.nodeKey;
  if (pendingPort && targetKey) {
    addEdge(pendingPort.key, targetKey);
    pendingPort = null;
    renderCanvas();
    return;
  }
  if (pendingPort && !targetKey) {
    pendingPort = null;
    renderCanvas();
    return;
  }
  if (port) {
    startConnection(port, event);
    return;
  }
  if (edgeEl) {
    selectEdge(edgeEl.dataset.edgeId);
    return;
  }
  if (nodeEl) {
    selectNode(nodeEl.dataset.nodeKey);
    if (mode === 'connect') {
      pendingPort = { key: nodeEl.dataset.nodeKey, side: 'right' };
      renderCanvas();
      toast('已选择起点，点击目标节点完成连线');
      return;
    }
    startNodeDrag(nodeEl.dataset.nodeKey, event);
    return;
  }
  selectProcess();
  startPan(event);
}

function startNodeDrag(key, event) {
  const node = doc.nodes.find((n) => n.key === key);
  if (!node) return;
  const start = { x: event.clientX, y: event.clientY, nx: node.x, ny: node.y };
  moved = false;
  let historyPushed = false;
  const move = (e) => {
    const dx = (e.clientX - start.x) / zoom;
    const dy = (e.clientY - start.y) / zoom;
    if (!historyPushed && Math.abs(dx) + Math.abs(dy) > 2) {
      pushHistory();
      historyPushed = true;
    }
    if (!historyPushed) return;
    node.x = Math.round(start.nx + dx);
    node.y = Math.round(start.ny + dy);
    renderCanvas();
  };
  const up = () => {
    document.removeEventListener('pointermove', move);
    document.removeEventListener('pointerup', up);
    drag = null;
    if (!moved) { /* selection only */ }
    if (historyPushed) renderInspector();
  };
  drag = { move, up };
  document.addEventListener('pointermove', move);
  document.addEventListener('pointerup', up);
}

function startPan(event) {
  if (mode === 'connect') return;
  const start = { x: event.clientX, y: event.clientY, px: pan.x, py: pan.y };
  const move = (e) => {
    pan.x = start.px + e.clientX - start.x;
    pan.y = start.py + e.clientY - start.y;
    renderCanvas();
  };
  const up = () => {
    document.removeEventListener('pointermove', move);
    document.removeEventListener('pointerup', up);
    panning = null;
  };
  panning = { move, up };
  document.addEventListener('pointermove', move);
  document.addEventListener('pointerup', up);
}

function startConnection(portEl, event) {
  const key = portEl.dataset.nodeKey;
  const side = portEl.dataset.side;
  const node = doc.nodes.find((n) => n.key === key);
  if (!node) return;
  const from = portPointFor(node, side);
  const start = { x: event.clientX, y: event.clientY };
  moved = false;
  let maxDist = 0;
  conn = { ...from, x1: from.x, y1: from.y, x2: from.x, y2: from.y, sourceKey: key, sourceSide: side };
  renderCanvas();
  const move = (e) => {
    const p = toWorld(e);
    const dist = Math.hypot(e.clientX - start.x, e.clientY - start.y);
    maxDist = Math.max(maxDist, dist);
    if (Math.abs(e.clientX - start.x) + Math.abs(e.clientY - start.y) > 3) moved = true;
    conn.x2 = p.x;
    conn.y2 = p.y;
    renderCanvas();
  };
  const up = (e) => {
    document.removeEventListener('pointermove', move);
    document.removeEventListener('pointerup', up);
    const el = document.elementFromPoint(e.clientX, e.clientY);
    const targetPort = el?.closest?.('.designer-port');
    const targetNode = el?.closest?.('.designer-node');
    const targetKey = targetPort?.dataset.nodeKey || targetNode?.dataset.nodeKey;
    const sourceKey = conn?.sourceKey;
    conn = null;
    if (targetKey && (targetKey !== sourceKey || maxDist >= 16)) {
      addEdge(sourceKey, targetKey);
    } else if ((!moved || (targetKey === sourceKey && maxDist < 16)) && sourceKey) {
      pendingPort = { key: sourceKey, side };
      renderCanvas();
      toast('已选择起点，点击目标节点（或再次点击自身形成自环）完成连线');
    } else {
      renderCanvas();
    }
  };
  conn.move = move; conn.up = up;
  document.addEventListener('pointermove', move);
  document.addEventListener('pointerup', up);
}

function onCanvasMove() { /* handled by active drag listeners */ }
function onCanvasUp() { /* handled by active drag listeners */ }
function onCanvasLeave() { /* no-op */ }

function onDoubleClick(event) {
  if (event.target.closest('.designer-node') || event.target.closest('.designer-edge')) return;
  const point = toWorld(event);
  addNode('APPROVAL', point.x, point.y);
}

function onWheel(event) {
  event.preventDefault();
  zoomAt(event.deltaY < 0 ? 1.1 : 1 / 1.1, event.clientX, event.clientY);
}

function toWorld(event) {
  const rect = svg.getBoundingClientRect();
  return {
    x: (event.clientX - rect.left - pan.x) / zoom,
    y: (event.clientY - rect.top - pan.y) / zoom,
  };
}

function portPointFor(node, side) {
  switch (side) {
    case 'left': return { x: node.x, y: node.y + NODE_H / 2 };
    case 'top': return { x: node.x + NODE_W / 2, y: node.y };
    case 'bottom': return { x: node.x + NODE_W / 2, y: node.y + NODE_H };
    default: return { x: node.x + NODE_W, y: node.y + NODE_H / 2 };
  }
}

/* ============================ 操作 ============================ */

function addNode(type, x, y) {
  commitActiveInspectorField();
  const meta = typeMeta(type);
  if (type === 'START' && doc.nodes.some((n) => n.type === 'START')) {
    toast('流程只能有一个开始节点', 'error');
    return;
  }
  const point = x === undefined ? centerPoint() : { x, y };
  const key = uniqueKey(type);
  pushHistory();
  const node = {
    key, name: meta.label, type, x: Math.round(point.x), y: Math.round(point.y),
    strategy: 'OR_SIGN', recallStrategy: 'SELF_ONLY', assignees: type === 'APPROVAL' ? [88] : [], percentageThreshold: 1,
    returnPolicy: { mode: 'SEQUENTIAL', fixedTargetNodeKey: '', allowedTargetNodeKeys: [], assigneeMode: 'CONFIGURED_ASSIGNEES' },
    designationTriggerMode: 'LAST_APPROVER_ONLY',
    designations: [],
    defaultChainDepth: 8, loopGuard: 0, subProcessKeys: [], waitForCompletion: true, cancelRemainingOnComplete: true, writebackVariables: [],
    multiInstanceTargets: [], edges: [],
  };
  doc.nodes.push(node);
  if (type === 'START' && !doc.startNodeKey) doc.startNodeKey = key;
  doc.edges = doc.edges;
  selected = { type: 'node', id: key };
  dirty = true;
  syncDirtyUi(); renderCanvas(); renderInspector();
}

function addNodeAtCenter(type) {
  const point = centerPoint();
  addNode(type, point.x, point.y);
}

function centerPoint() {
  const rect = stage.getBoundingClientRect();
  return {
    x: Math.round((rect.width / 2 - pan.x) / zoom - NODE_W / 2),
    y: Math.round((rect.height / 2 - pan.y) / zoom - NODE_H / 2),
  };
}

function uniqueKey(type) {
  const base = type.toLowerCase();
  let index = 1;
  while (doc.nodes.some((n) => n.key === `${base}_${index}`)) index++;
  return `${base}_${index}`;
}

function addEdge(source, target) {
  if (!source || !target) return;
  const sourceNode = doc.nodes.find((n) => n.key === source);
  const targetNode = doc.nodes.find((n) => n.key === target);
  if (!sourceNode || !targetNode) return;
  if (targetNode.type === 'START') { toast('开始节点不能有入线', 'error'); return; }
  if (sourceNode.type === 'END') { toast('结束节点不能有出线', 'error'); return; }
  if (doc.edges.some((e) => e.source === source && e.target === target && !e.trigger && !e.condition)) {
    toast(source === target ? '该节点已有无条件自环连线（如需多条请先为现有自环配置触发类型或条件）' : '这两个节点之间已有默认连线', 'error');
    return;
  }
  pushHistory();
  let autoLoopGuard = false;
  if (source === target && Number(sourceNode.loopGuard) <= 0) {
    sourceNode.loopGuard = 1;
    autoLoopGuard = true;
  }
  doc.edges.push({
    id: `${source}__${target}__${Date.now()}`,
    source, target, trigger: '', condition: '',
  });
  selected = { type: 'edge', id: doc.edges[doc.edges.length - 1].id };
  dirty = true;
  syncDirtyUi(); renderCanvas(); renderInspector();
  if (autoLoopGuard) {
    toast('已添加自环连线，并自动将节点自环上限 loopGuard 设为 1（可在节点属性中调整）');
  }
}

function deleteSelection() {
  if (!selected) return;
  if (selected.type === 'node') {
    const node = doc.nodes.find((n) => n.key === selected.id);
    if (!node) return;
    if (node.type === 'START') { toast('开始节点不能删除', 'error'); return; }
    if (node.type === 'END' && doc.nodes.filter((n) => n.type === 'END').length <= 1) {
      toast('至少保留一个结束节点', 'error');
      return;
    }
    pushHistory();
    doc.nodes = doc.nodes.filter((n) => n.key !== selected.id);
    doc.edges = doc.edges.filter((e) => e.source !== selected.id && e.target !== selected.id);
    selected = null;
    dirty = true;
    syncDirtyUi(); renderCanvas(); renderInspector();
  } else if (selected.type === 'edge') {
    pushHistory();
    doc.edges = doc.edges.filter((e) => e.id !== selected.id);
    selected = null;
    dirty = true;
    syncDirtyUi(); renderCanvas(); renderInspector();
  }
}

function duplicateNode() {
  const node = doc.nodes.find((n) => n.key === selected?.id);
  if (!node) return;
  pushHistory();
  const copy = deepClone(node);
  copy.key = uniqueKey(node.type);
  copy.name = `${node.name} 副本`;
  copy.x = node.x + 40;
  copy.y = node.y + 60;
  doc.nodes.push(copy);
  selected = { type: 'node', id: copy.key };
  dirty = true;
  syncDirtyUi(); renderCanvas(); renderInspector();
}

function handleAction(action) {
  commitActiveInspectorField();
  if (action === 'definitions') navigate('definitions');
  else if (action === 'undo') undo();
  else if (action === 'redo') redo();
  else if (action === 'validate') validateAndShow();
  else if (action === 'import') importJson();
  else if (action === 'export') exportJson();
  else if (action === 'json') showJson();
  else if (action === 'publish') publish();
  else if (action === 'layout') { pushHistory(); autoLayout(doc.nodes, doc.edges); dirty = true; syncDirtyUi(); renderAll(); scheduleFit(); }
  else if (action === 'fit') scheduleFit();
  else if (action === 'zoom-reset') { zoom = 1; pan = { x: 0, y: 0 }; renderCanvas(); }
  else if (action === 'add-node') addNodeAtCenter('APPROVAL');
}

function setMode(next) {
  mode = next;
  document.querySelectorAll('[data-mode]').forEach((el) => el.classList.toggle('active', el.dataset.mode === mode));
  if (mode !== 'connect' && pendingPort) { pendingPort = null; renderCanvas(); }
}

function zoomAt(factor, cx, cy) {
  const rect = svg.getBoundingClientRect();
  const px = cx ?? rect.left + rect.width / 2;
  const py = cy ?? rect.top + rect.height / 2;
  const wx = (px - rect.left - pan.x) / zoom;
  const wy = (py - rect.top - pan.y) / zoom;
  zoom = Math.max(0.25, Math.min(2.8, zoom * factor));
  pan.x = px - rect.left - wx * zoom;
  pan.y = py - rect.top - wy * zoom;
  renderCanvas();
}

function scheduleFit() {
  if (fitScheduled) return;
  fitScheduled = true;
  requestAnimationFrame(() => { fitScheduled = false; fitView(); });
}

function fitView() {
  if (!stage || !doc.nodes.length) return;
  const rect = stage.getBoundingClientRect();
  if (!rect.width || !rect.height) return;
  const bounds = graphBounds(doc.nodes);
  const padding = 80;
  zoom = Math.max(0.58, Math.min(1.2,
    (rect.width - padding * 2) / Math.max(1, bounds.width),
    (rect.height - padding * 2) / Math.max(1, bounds.height)));
  pan.x = rect.width / 2 - (bounds.x + bounds.width / 2) * zoom;
  pan.y = rect.height / 2 - (bounds.y + bounds.height / 2) * zoom;
  renderCanvas();
}

/* ============================ 校验 / JSON / 发布 ============================ */

function validate() {
  const errors = [];
  const warnings = [];
  const keys = new Set();
  const allNodeKeys = new Set(doc.nodes.map((n) => n.key).filter(Boolean));
  const keyName = String(doc.keyName || '').trim();
  if (!keyName) errors.push({ message: '流程 Key 不能为空' });
  if (!String(doc.name || '').trim()) errors.push({ message: '流程名称不能为空' });
  doc.nodes.forEach((node) => {
    if (!node.key) errors.push({ message: '存在空节点 Key', nodeKey: node.key });
    if (keys.has(node.key)) errors.push({ message: `节点 Key 重复：${node.key}`, nodeKey: node.key });
    keys.add(node.key);
    if (!/^[a-zA-Z_][a-zA-Z0-9_]*$/.test(node.key)) errors.push({ message: `节点 Key 格式不合法：${node.key}`, nodeKey: node.key });
    if (!node.name) errors.push({ message: `节点缺少名称：${node.key}`, nodeKey: node.key });
    if (node.type === 'APPROVAL') {
      if (!node.assignees?.length) errors.push({ message: `审批节点没有处理人：${node.key}`, nodeKey: node.key });
      if (node.strategy === 'PERCENTAGE' && (Number(node.percentageThreshold) <= 0 || Number(node.percentageThreshold) > 1)) {
        errors.push({ message: `比例签阈值必须在 0–1 之间：${node.key}`, nodeKey: node.key });
      }
      if (node.timeout?.afterSeconds !== undefined && Number(node.timeout.afterSeconds) <= 0) {
        errors.push({ message: `超时秒数必须大于 0：${node.key}`, nodeKey: node.key });
      }
      if (node.form?._permRaw !== undefined) {
        errors.push({ message: `审批节点 ${node.key} 的表单字段覆盖矩阵必须是合法 JSON 对象`, nodeKey: node.key });
      }
    }
    if (node.type === 'SUBPROCESS') {
      const instance = Boolean(node.subProcessKeys?.length || node.subProcessResolver);
      const inline = Boolean(node.subProcessStartNodeKey);
      if (instance && inline) errors.push({ message: `子流程不能同时配置内联和独立实例：${node.key}`, nodeKey: node.key });
      if (!instance && !inline) errors.push({ message: `子流程未配置模式：${node.key}`, nodeKey: node.key });
      if (inline && !allNodeKeys.has(node.subProcessStartNodeKey)) {
        errors.push({ message: `子流程内联起始节点不存在于当前流程：${node.subProcessStartNodeKey}（节点 ${node.key}）`, nodeKey: node.key });
      }
      if (node.completionCondition === 'M_OF_N' && Number(node.requiredCount) < 1) {
        errors.push({ message: `M_OF_N 的完成个数必须 ≥ 1：${node.key}`, nodeKey: node.key });
      }
    }
    if (node.type === 'MULTI_INSTANCE') {
      if (!node.multiInstanceTargets?.length) {
        errors.push({ message: `多实例节点没有目标节点：${node.key}`, nodeKey: node.key });
      } else {
        node.multiInstanceTargets.forEach((target) => {
          if (!allNodeKeys.has(target)) {
            errors.push({ message: `多实例目标节点不存在于当前流程：${target}（如需调用外部流程，请改用子流程节点）`, nodeKey: node.key });
          }
        });
      }
    }
    if (node.type === 'SCRIPT' || node.type === 'SERVICE_TASK' || node.type === 'TIMER') {
      const auto = node.automatic;
      if (auto) {
        const autoMode = (auto.mode || 'AUTO').toUpperCase();
        if (autoMode !== 'AUTO' && !(auto.handler || '').trim()) {
          errors.push({ message: `自动节点 ${node.key} 处于 ${autoMode} 模式时必须填写处理器名称或类名`, nodeKey: node.key });
        }
        if (autoMode === 'CLASS' && (auto.handler || '').trim()) {
          const cls = auto.handler.trim();
          if (!/^[a-zA-Z_][a-zA-Z0-9_]*(\.[a-zA-Z_][a-zA-Z0-9_$]*)+$/.test(cls)) {
            errors.push({ message: `自动节点 ${node.key} 的 Java 类名格式不合法：${cls}`, nodeKey: node.key });
          }
        }
        if (auto._paramsRaw !== undefined) {
          errors.push({ message: `自动节点 ${node.key} 的静态参数 params 必须是合法 JSON 对象`, nodeKey: node.key });
        }
      }
    }
    const incoming = doc.edges.filter((e) => e.target === node.key);
    const outgoing = doc.edges.filter((e) => e.source === node.key);
    if (node.type === 'START' && incoming.length) errors.push({ message: `开始节点不能有入线：${node.key}`, nodeKey: node.key });
    if (node.type === 'END' && outgoing.length) errors.push({ message: `结束节点不能有出线：${node.key}`, nodeKey: node.key });
    if (node.type !== 'END' && !outgoing.length) {
      if (doc.allowImplicitPassEnd) warnings.push({ message: `节点没有出线，将依赖隐式 END：${node.key}`, nodeKey: node.key });
      else errors.push({ message: `节点没有出线：${node.key}`, nodeKey: node.key });
    }
    if (node.type === 'EXCLUSIVE_GATEWAY' || node.type === 'INCLUSIVE_GATEWAY' || node.type === 'PARALLEL_GATEWAY') {
      if (!outgoing.length) errors.push({ message: `网关没有出线：${node.key}`, nodeKey: node.key });
    }
    if (doc.edges.some((e) => e.source === node.key && e.target === node.key) && Number(node.loopGuard) <= 0) {
      errors.push({ message: `自环节点必须设置 loopGuard > 0：${node.key}`, nodeKey: node.key });
    }
    if (node.type === 'SUBPROCESS' && node.subProcessKeys?.length) {
      const known = new Set((state.defs || []).map((d) => d.keyName));
      node.subProcessKeys.forEach((key) => {
        if (!known.has(key)) warnings.push({ message: `子流程 Key 尚未发布：${key}（节点 ${node.key}）`, nodeKey: node.key });
      });
    }
  });
  const starts = doc.nodes.filter((n) => n.type === 'START');
  if (starts.length !== 1) errors.push({ message: `流程必须有且仅有一个 START 节点（当前 ${starts.length} 个）`, nodeKey: starts[0]?.key });
  if (doc.startNodeKey && !doc.nodes.some((n) => n.key === doc.startNodeKey && n.type === 'START')) {
    errors.push({ message: '开始节点 Key 必须指向 START 节点', nodeKey: doc.startNodeKey });
  }
  doc.edges.forEach((edge) => {
    if (!doc.nodes.some((n) => n.key === edge.target)) errors.push({ message: `连线目标不存在：${edge.source} → ${edge.target}`, edgeId: edge.id });
    if (!doc.nodes.some((n) => n.key === edge.source)) errors.push({ message: `连线来源不存在：${edge.source}`, edgeId: edge.id });
    if (edge.source === edge.target) {
      const source = doc.nodes.find((n) => n.key === edge.source);
      if (Number(source?.loopGuard) <= 0) errors.push({ message: `自环连线需要 loopGuard：${edge.source}`, edgeId: edge.id });
    }
  });
  invalidKeys = new Set(errors.map((e) => e.nodeKey).filter(Boolean));
  renderCanvas();
  return { errors, warnings };
}

function validateAndShow() {
  const { errors, warnings } = validate();
  const status = document.getElementById('designer-validation-status');
  if (status) {
    status.textContent = errors.length ? `${errors.length} 个错误${warnings.length ? ` · ${warnings.length} 个提示` : ''}` : warnings.length ? `${warnings.length} 个提示` : '校验通过';
    status.className = errors.length ? 'text-danger' : warnings.length ? 'text-warn' : 'text-ok';
  }
  if (!errors.length) {
    if (warnings.length) toast(`校验通过，有 ${warnings.length} 个提示（不阻止发布）`, 'warn');
    else success('校验通过，可以发布');
    return true;
  }
  const body = `<div class="validation-list">
    ${errors.map((e) => `<button class="validation-item error" data-select-key="${esc(e.nodeKey || '')}" data-select-edge="${esc(e.edgeId || '')}">
      <span>${icon('close')}</span><div><strong>${esc(e.message)}</strong><small>${e.nodeKey ? `节点 ${esc(e.nodeKey)}` : e.edgeId ? '连线' : '流程级'}</small></div></button>`).join('')}
    ${warnings.map((e) => `<button class="validation-item warn" data-select-key="${esc(e.nodeKey || '')}">
      <span>${icon('bolt')}</span><div><strong>${esc(e.message)}</strong><small>警告</small></div></button>`).join('')}
  </div>`;
  const dlg = modal({
    title: errors.length ? '发布前需要修正' : '校验提示',
    subtitle: errors.length ? '点击条目可定位到问题节点/连线' : '警告不阻止发布',
    body,
    width: '680px',
    actions: [{ label: '关闭', className: 'btn ghost', onClick: () => {} }],
  });
  dlg.dialog.querySelectorAll('[data-select-key], [data-select-edge]').forEach((el) => el.addEventListener('click', () => {
    const key = el.dataset.selectKey;
    const edgeId = el.dataset.selectEdge;
    if (edgeId) selectEdge(edgeId);
    else if (key && doc.nodes.some((n) => n.key === key)) selectNode(key);
    dlg.close();
  }));
  return errors.length === 0;
}

function buildDefinitionJson() {
  const nodes = doc.nodes.map((node) => {
    const out = {
      key: node.key, name: node.name, type: node.type,
      x: Math.round(Number(node.x) || 0), y: Math.round(Number(node.y) || 0),
    };
    if (node.type === 'APPROVAL') {
      out.strategy = node.strategy || 'OR_SIGN';
      out.assignees = (node.assignees || []).map(Number).filter((v) => Number.isFinite(v) && v > 0);
      if (out.strategy === 'PERCENTAGE') out.percentageThreshold = Number(node.percentageThreshold || 1);
      if (out.strategy === 'COUNTERSIGN' || out.strategy === 'PERCENTAGE') {
        out.recallStrategy = node.recallStrategy || 'SELF_ONLY';
      }
      if (node.timeout?.afterSeconds > 0) {
        out.timeout = {
          afterSeconds: Number(node.timeout.afterSeconds),
          action: node.timeout.action || 'NOTIFY',
          notify: Boolean(node.timeout.notify),
        };
      }
      if (node.returnPolicy) {
        const rp = {
          mode: node.returnPolicy.mode || 'SEQUENTIAL',
          assigneeMode: node.returnPolicy.assigneeMode || 'CONFIGURED_ASSIGNEES',
        };
        if (node.returnPolicy.fixedTargetNodeKey) {
          rp.fixedTargetNodeKey = node.returnPolicy.fixedTargetNodeKey;
        } else if (Array.isArray(node.returnPolicy.allowedTargetNodeKeys) && node.returnPolicy.allowedTargetNodeKeys.length) {
          rp.allowedTargetNodeKeys = [...node.returnPolicy.allowedTargetNodeKeys];
        }
        out.returnPolicy = rp;
      }
      if (node.form) {
        const f = node.form;
        const hasPerms = f.fieldPermissions && Object.keys(f.fieldPermissions).length > 0;
        if (f.formKey || f.defaultAccess !== 'READONLY' || f.validateOnReject || hasPerms) {
          out.form = {
            ...(f.formKey ? { formKey: f.formKey } : {}),
            ...(f.formVersion != null ? { formVersion: Number(f.formVersion) } : {}),
            defaultAccess: f.defaultAccess || 'READONLY',
            validateOnReject: Boolean(f.validateOnReject),
            ...(hasPerms ? { fieldPermissions: { ...f.fieldPermissions } } : {}),
          };
        }
      }
      if (Array.isArray(node.designations) && node.designations.length) {
        out.designationTriggerMode = node.designationTriggerMode || 'LAST_APPROVER_ONLY';
        out.designations = node.designations.filter((d) => d && d.targetNodeKey).map((d) => ({
          targetNodeKey: d.targetNodeKey,
          type: d.type || 'ASSIGNEE',
          required: Boolean(d.required),
          multiple: Boolean(d.multiple),
          ...(d.type === 'ASSIGNEE' && Array.isArray(d.candidateAssigneeIds) && d.candidateAssigneeIds.length
            ? { candidateAssigneeIds: d.candidateAssigneeIds.map(Number).filter((v) => Number.isFinite(v) && v > 0) }
            : {}),
          ...(d.type === 'ASSIGNEE' && d.useTargetNodeAssignees ? { useTargetNodeAssignees: true } : {}),
        }));
      }
    }
    if (Number(node.loopGuard) > 0) out.loopGuard = Number(node.loopGuard);
    if (Number(node.defaultChainDepth) > 0) out.defaultChainDepth = Number(node.defaultChainDepth);
    if (node.routeStrategy) out.routeStrategy = node.routeStrategy;
    if (node.type === 'JOIN_GATEWAY' && node.joinMode) out.joinMode = node.joinMode;
    if (node.type === 'SUBPROCESS') {
      const mode = node.subMode || (node.subProcessStartNodeKey ? 'inline' : (node.subProcessResolver ? 'resolver' : 'instance'));
      if (mode === 'inline') out.subProcessStartNodeKey = node.subProcessStartNodeKey;
      if (mode === 'instance') {
        const waitForCompletion = node.waitForCompletion !== false;
        if (node.subProcessKeys?.length) out.subProcessKeys = [...node.subProcessKeys];
        out.waitForCompletion = waitForCompletion;
        out.completionCondition = node.completionCondition || 'ALL';
        out.requiredCount = Number(node.requiredCount || 1);
        out.writebackVariables = [...(node.writebackVariables || [])];
        out.onErrorPolicy = node.onErrorPolicy || 'WAIT';
        out.cancelRemainingOnComplete = waitForCompletion && node.cancelRemainingOnComplete !== false;
      }
      if (mode === 'resolver') {
        const waitForCompletion = node.waitForCompletion !== false;
        out.subProcessResolver = node.subProcessResolver;
        out.waitForCompletion = waitForCompletion;
        out.completionCondition = node.completionCondition || 'ALL';
        out.requiredCount = Number(node.requiredCount || 1);
        out.writebackVariables = [...(node.writebackVariables || [])];
        out.onErrorPolicy = node.onErrorPolicy || 'WAIT';
        out.cancelRemainingOnComplete = waitForCompletion && node.cancelRemainingOnComplete !== false;
      }
    }
    if (node.type === 'MULTI_INSTANCE') out.multiInstanceTargets = [...(node.multiInstanceTargets || [])];
    if ((node.type === 'SCRIPT' || node.type === 'SERVICE_TASK' || node.type === 'TIMER') && node.automatic) {
      const autoMode = (node.automatic.mode || 'AUTO').toUpperCase();
      const autoHandler = (node.automatic.handler || '').trim();
      const autoParams = node.automatic.params && typeof node.automatic.params === 'object' && !Array.isArray(node.automatic.params)
        ? node.automatic.params : {};
      const autoReads = Array.isArray(node.automatic.reads) ? node.automatic.reads.filter(Boolean) : [];
      const autoWrites = Array.isArray(node.automatic.writes) ? node.automatic.writes.filter(Boolean) : [];
      if (autoMode !== 'AUTO' || autoHandler || Object.keys(autoParams).length || autoReads.length || autoWrites.length) {
        out.automatic = { mode: autoMode };
        if (autoHandler) out.automatic.handler = autoHandler;
        if (Object.keys(autoParams).length) out.automatic.params = { ...autoParams };
        if (autoReads.length) out.automatic.reads = [...autoReads];
        if (autoWrites.length) out.automatic.writes = [...autoWrites];
      }
    }
    out.edges = doc.edges.filter((e) => e.source === node.key).map((edge) => {
      const e = { target: edge.target };
      if (edge.trigger) e.trigger = edge.trigger;
      if (edge.condition) e.condition = edge.condition;
      return e;
    });
    return out;
  });
  const result = {
    processDefId: doc.processDefId || 0,
    version: doc.version || 1,
    startNodeKey: doc.startNodeKey || doc.nodes.find((n) => n.type === 'START')?.key,
    transitionMode: doc.transitionMode || 'SYNC',
    allowImplicitPassEnd: Boolean(doc.allowImplicitPassEnd),
    allowRecallAfterComplete: Boolean(doc.allowRecallAfterComplete),
    nodes,
  };
  if (doc.variableMode === 'USED_ONLY') result.variableMode = 'USED_ONLY';
  if (Array.isArray(doc.declaredVariables) && doc.declaredVariables.length) {
    result.declaredVariables = [...doc.declaredVariables];
  }
  if (doc.variableDefaults && typeof doc.variableDefaults === 'object' && Object.keys(doc.variableDefaults).length) {
    result.variableDefaults = { ...doc.variableDefaults };
  }
  if (doc.startFormKey) {
    result.startFormKey = doc.startFormKey;
    if (doc.startFormVersion != null && doc.startFormVersion !== '') {
      result.startFormVersion = Number(doc.startFormVersion);
    }
  }
  if (doc.titleTemplate) result.titleTemplate = doc.titleTemplate;
  if (doc.approvalLayout === 'STACK' || doc.startFormKey) {
    result.approvalLayout = doc.approvalLayout === 'STACK' ? 'STACK' : 'SPLIT';
  }
  return result;
}

function jsonText() {
  return JSON.stringify(buildDefinitionJson(), null, 2);
}

function showJson() {
  const text = jsonText();
  const dlg = modal({
    title: '流程定义 JSON',
    subtitle: '发布时后端会重新编译并校验；x/y 仅用于画布布局',
    width: '900px',
    body: jsonBlock(text, { maxHeight: '62vh' }),
    actions: [
      { label: '复制', className: 'btn ghost', onClick: async () => { await copyText(text); success('已复制 JSON'); return false; } },
      { label: '下载', className: 'btn ghost', onClick: () => { downloadText(`${doc.keyName || 'process'}.json`, text); return false; } },
    ],
  });
  return dlg;
}

function exportJson() {
  downloadText(`${doc.keyName || 'process'}-v${doc.version || 1}.json`, jsonText());
  success('已导出 JSON');
}

function importJson() {
  const input = document.createElement('input');
  input.type = 'file';
  input.accept = 'application/json,.json';
  input.onchange = async () => {
    const file = input.files?.[0];
    if (!file) return;
    const text = await file.text();
    const raw = safeJsonParse(text);
    if (!raw || typeof raw !== 'object') { toast('文件不是合法 JSON 对象', 'error'); return; }
    const ok = await confirmDialog('导入并覆盖当前画布？', '当前未发布的修改会丢失。', { confirmText: '导入', danger: true });
    if (!ok) return;
    pushHistory();
    const needsLayout = !(raw.nodes || []).some((n) => Number.isFinite(Number(n?.x)));
    doc = normalizeDefinition({
      ...raw,
      keyName: raw.keyName || raw.key || doc.keyName,
      name: raw.name || doc.name,
    });
    defId = raw.processDefId ? String(raw.processDefId) : null;
    if (needsLayout) autoLayout(doc.nodes, doc.edges);
    selected = null;
    dirty = true;
    syncDirtyUi(); renderAll(); scheduleFit();
    success('已导入，可继续编辑');
  };
  input.click();
}

async function publish() {
  commitActiveInspectorField();
  const ok = validateAndShow();
  if (!ok) return;
  const keyName = String(doc.keyName || '').trim();
  const name = String(doc.name || '').trim() || keyName;
  if (!keyName) { toast('请填写流程 Key', 'error'); return; }
  try {
    const created = await post('/api/v1/definitions/deploy', {
      keyName,
      name,
      definitionJson: jsonText(),
    });
    defId = String(created.id);
    doc.processDefId = created.id;
    doc.version = created.version;
    doc.name = created.name || name;
    doc.keyName = created.keyName || keyName;
    dirty = false;
    invalidateDefinition(created.id);
    await loadDefinitions(true);
    renderPaletteDefs();
    syncDirtyUi();
    renderInspector();
    window.history.replaceState(null, '', `#/designer?defId=${created.id}`);
    success(`发布成功：${created.keyName || keyName} v${created.version}`);
  } catch (error) { fail(error); }
}

/* ============================ 打开定义 / 快捷键 ============================ */

async function openDefinition(id) {
  commitActiveInspectorField();
  if (dirty) {
    const ok = await confirmDialog('放弃未发布的修改？', '打开其它流程会覆盖当前画布。', { confirmText: '放弃并打开', danger: true });
    if (!ok) return;
  }
  try {
    await loadDesign(id);
    history = []; future = []; selected = null;
    window.history.replaceState(null, '', `#/designer?defId=${id}`);
    renderPaletteDefs();
    syncDirtyUi(); renderAll(); scheduleFit();
  } catch (error) { fail(error); }
}

function onKeyDown(event) {
  const tag = event.target?.tagName?.toLowerCase();
  const editing = tag === 'input' || tag === 'textarea' || tag === 'select' || event.target.isContentEditable;
  if ((event.metaKey || event.ctrlKey) && event.key.toLowerCase() === 'z') {
    event.preventDefault();
    if (event.shiftKey) redo(); else undo();
    return;
  }
  if (editing) {
    if (event.key === 'Escape') event.target.blur();
    return;
  }
  if (event.key === 'Delete' || event.key === 'Backspace') { event.preventDefault(); deleteSelection(); }
  else if (event.key === 'Escape') { pendingPort = null; conn = null; selected = null; renderCanvas(); renderInspector(); }
  else if (event.key.toLowerCase() === 'v') setMode('select');
  else if (event.key.toLowerCase() === 'c') setMode('connect');
}
