/**
 * 只读流程图渲染器：用于实例运行图、流程预览。
 * 支持缩放/平移/适应画布、当前活跃节点高亮、待办任务角标、已流转边高亮。
 */
import { normalizeDefinition, autoLayout, edgeGeometry, edgeLabel, graphBounds, NODE_W, NODE_H, typeMeta } from './graph.js';
import { esc, shortId } from './store.js';
import { icon } from './ui.js';

const SVG_NS = 'http://www.w3.org/2000/svg';

export function mountDiagram(host, rawDoc, options = {}) {
  if (!host) return { update() {}, fit() {}, destroy() {} };
  const doc = normalizeDefinition(rawDoc || {});
  if (!doc.nodes.length) {
    host.innerHTML = '<div class="empty-state"><strong>暂无流程图</strong><p>该定义没有可渲染的节点。</p></div>';
    return { update() {}, fit() {}, destroy() {} };
  }
  const hasStoredLayout = (rawDoc?.nodes || []).some((n) => Number.isFinite(Number(n?.x)));
  if (!hasStoredLayout) autoLayout(doc.nodes, doc.edges);

  let active = new Map();
  let taskCounts = new Map();
  let traversed = new Set();
  let passedNodes = new Set();
  let trajectory = null;
  let nodeVisits = new Map();
  let edgeVisits = new Map();
  let maxNodeVisits = 1;
  let maxEdgeVisits = 1;
  let zoom = 1;
  let pan = { x: 0, y: 0 };
  let destroyed = false;
  let dragging = null;
  let moved = false;

  host.innerHTML = `
    <div class="diagram-shell">
      <div class="diagram-toolbar">
        <div class="diagram-legend legend-runtime" aria-label="运行图图例">
          <span><i class="legend-dot current"></i>当前节点</span>
          <span><i class="legend-dot waiting"></i>等待</span>
          <span><i class="legend-dot done"></i>已完成</span>
          <span><i class="legend-line"></i>已流转</span>
        </div>
        <div class="diagram-legend legend-trajectory" aria-label="轨迹图图例" hidden>
          <span><i class="legend-heat"></i>经过频次（越深越多）</span>
          <span><i class="legend-line"></i>边标签数字为流转次数</span>
        </div>
        <div class="diagram-actions">
          <span class="zoom-pct">100%</span>
          <button class="icon-btn" data-zoom-out title="缩小">−</button>
          <button class="icon-btn" data-zoom-in title="放大">＋</button>
          <button class="btn ghost small" data-fit>适应画布</button>
        </div>
      </div>
      <div class="diagram-canvas">
        <svg class="diagram-svg" role="img" aria-label="流程图">
          <defs>
            <marker id="diagram-arrow" markerWidth="10" markerHeight="10" refX="8" refY="3.5" orient="auto">
              <path d="M0,0 L0,7 L9,3.5z" fill="currentColor"/>
            </marker>
            <marker id="diagram-arrow-active" markerWidth="10" markerHeight="10" refX="8" refY="3.5" orient="auto">
              <path d="M0,0 L0,7 L9,3.5z" fill="#2563eb"/>
            </marker>
            <pattern id="diagram-grid" width="28" height="28" patternUnits="userSpaceOnUse">
              <path d="M28 0H0V28" fill="none" stroke="var(--grid-line)" stroke-width="1"/>
            </pattern>
            <filter id="node-shadow" x="-30%" y="-30%" width="160%" height="160%">
              <feDropShadow dx="0" dy="3" stdDeviation="4" flood-color="#0f172a" flood-opacity=".10"/>
            </filter>
          </defs>
          <rect class="diagram-bg" width="100%" height="100%" fill="url(#diagram-grid)"/>
          <g class="diagram-world">
            <g class="diagram-edges"></g>
            <g class="diagram-nodes"></g>
          </g>
        </svg>
        <div class="diagram-empty" hidden></div>
      </div>
      <div class="diagram-node-detail" hidden></div>
    </div>`;

  const svg = host.querySelector('.diagram-svg');
  const world = host.querySelector('.diagram-world');
  const edgeLayer = host.querySelector('.diagram-edges');
  const nodeLayer = host.querySelector('.diagram-nodes');
  const zoomLabel = host.querySelector('.zoom-pct');
  const detail = host.querySelector('.diagram-node-detail');
  const nodeByKey = new Map(doc.nodes.map((n) => [n.key, n]));

  function activeInfo(key) {
    const item = active.get(key);
    return item || null;
  }

  function renderEdges() {
    edgeLayer.innerHTML = doc.edges.map((edge) => {
      const a = nodeByKey.get(edge.source);
      const b = nodeByKey.get(edge.target);
      if (!a || !b) return '';
      const geo = edgeGeometry(a, b);
      const edgeKey = `${edge.source}->${edge.target}`;
      const isTraversed = traversed.has(edgeKey);
      const isActiveTarget = active.has(edge.target);
      const visit = edgeVisits.get(edgeKey) || 0;
      const heat = maxEdgeVisits > 0 ? visit / maxEdgeVisits : 0;
      const classes = [
        'diagram-edge',
        isTraversed ? 'traversed' : '',
        isActiveTarget ? 'active-target' : '',
        trajectory && visit ? 'has-traffic' : '',
      ].filter(Boolean).join(' ');
      const width = trajectory && visit ? (1.8 + heat * 3.4).toFixed(2) : '';
      const label = edgeLabel(edge) + (trajectory && visit ? ` · ${visit}次` : '');
      return `<g class="${classes}" data-edge="${esc(edgeKey)}">
        <path class="diagram-edge-path" d="${geo.d}"${width ? ` style="stroke-width:${width}"` : ''} marker-end="url(#${isTraversed || isActiveTarget ? 'diagram-arrow-active' : 'diagram-arrow'})"/>
        <text class="diagram-edge-label ${trajectory && visit ? 'has-count' : ''}" x="${geo.labelX}" y="${geo.labelY}">${esc(label)}</text>
        <title>${esc(`${edge.source} → ${edge.target}${trajectory ? ` · 经过 ${visit} 次` : ''}`)}</title>
      </g>`;
    }).join('');
  }

  function renderNodes() {
    nodeLayer.innerHTML = doc.nodes.map((node) => {
      const meta = typeMeta(node.type);
      const state = activeInfo(node.key);
      const stateText = state?.status || state?.tokenState || (state ? 'ACTIVE' : '');
      const count = taskCounts.get(node.key) || 0;
      const visit = nodeVisits.get(node.key) || 0;
      const heat = maxNodeVisits > 0 ? visit / maxNodeVisits : 0;
      const isPassed = !state && !trajectory && passedNodes.has(node.key);
      const cls = [
        'diagram-node',
        state ? 'is-current' : '',
        stateText === 'WAITING' || stateText === 'JOINING' ? 'is-waiting' : '',
        isPassed || stateText === 'COMPLETED' ? 'is-done' : '',
        trajectory && visit ? 'has-visits' : '',
        trajectory && !visit ? 'no-visits' : '',
      ].filter(Boolean).join(' ');
      return `<g class="${cls}" data-node="${esc(node.key)}" transform="translate(${node.x},${node.y})"
        style="--node-color:${meta.color}" tabindex="0" role="button" aria-label="${esc(node.name)}">
        <rect class="diagram-node-card" width="${NODE_W}" height="${NODE_H}" rx="14" filter="url(#node-shadow)"/>
        ${trajectory && visit ? `<rect class="diagram-node-heat" width="${NODE_W}" height="${NODE_H}" rx="14" style="opacity:${(0.05 + heat * 0.22).toFixed(3)}"/>` : ''}
        <rect class="diagram-node-accent" width="5" height="${NODE_H}" rx="2.5"/>
        <text class="diagram-node-icon" x="22" y="30">${esc(meta.icon)}</text>
        <text class="diagram-node-name" x="46" y="29">${esc(node.name)}</text>
        <text class="diagram-node-key" x="46" y="48">${esc(node.key)}</text>
        <text class="diagram-node-type" x="${NODE_W - 14}" y="29" text-anchor="end">${esc(meta.label)}</text>
        ${state ? `<g class="diagram-node-state" transform="translate(${NODE_W - 14},${NODE_H - 18})">
          <circle r="4" cx="-8" cy="-4"/><text text-anchor="end" x="-16" y="0">${esc(stateText)}</text>
        </g>` : ''}
        ${count ? `<g class="diagram-task-badge" transform="translate(${NODE_W - 12},${NODE_H - 12})">
          <circle r="14"/><text text-anchor="middle" y="5">${count > 99 ? '99+' : count}</text>
        </g>` : ''}
        ${trajectory && visit ? `<g class="diagram-traffic-badge" transform="translate(${NODE_W - 14},${NODE_H - 12})">
          <circle r="14"/><text text-anchor="middle" y="5">${visit > 99 ? '99+' : visit}</text>
        </g>` : ''}
        <title>${esc(`${node.name}（${node.key}）· ${meta.label}${isPassed ? ' · 已完成' : ''}${count ? ` · 待办 ${count}` : ''}${trajectory ? ` · 访问 ${visit} 次` : ''}`)}</title>
      </g>`;
    }).join('');
  }

  function render() {
    if (destroyed) return;
    renderEdges();
    renderNodes();
    world.setAttribute('transform', `translate(${pan.x},${pan.y}) scale(${zoom})`);
    zoomLabel.textContent = `${Math.round(zoom * 100)}%`;
  }

  function fit() {
    const rect = svg.getBoundingClientRect();
    if (!rect.width || !rect.height) return;
    const bounds = graphBounds(doc.nodes);
    const padding = 34;
    zoom = Math.max(0.62, Math.min(1.2,
      (rect.width - padding * 2) / Math.max(1, bounds.width),
      (rect.height - padding * 2) / Math.max(1, bounds.height)));
    pan.x = rect.width / 2 - (bounds.x + bounds.width / 2) * zoom;
    pan.y = rect.height / 2 - (bounds.y + bounds.height / 2) * zoom;
    render();
  }

  function zoomAt(factor, cx, cy) {
    const rect = svg.getBoundingClientRect();
    const next = Math.max(0.2, Math.min(3, zoom * factor));
    const px = cx ?? rect.left + rect.width / 2;
    const py = cy ?? rect.top + rect.height / 2;
    const wx = (px - rect.left - pan.x) / zoom;
    const wy = (py - rect.top - pan.y) / zoom;
    zoom = next;
    pan.x = px - rect.left - wx * zoom;
    pan.y = py - rect.top - wy * zoom;
    render();
  }

  function update(data = {}) {
    if (data.activeNodes) {
      active = new Map();
      (Array.isArray(data.activeNodes) ? data.activeNodes : []).forEach((item) => {
        const key = typeof item === 'string' ? item : item.nodeDefKey;
        if (key) active.set(key, item);
      });
    }
    if (data.tasks) {
      taskCounts = new Map();
      (Array.isArray(data.tasks) ? data.tasks : []).forEach((task) => {
        if (Number(task.status) !== 0) return;
        const key = task.nodeDefKey;
        if (key) taskCounts.set(key, (taskCounts.get(key) || 0) + 1);
      });
    }
    if (data.records) {
      traversed = new Set();
      passedNodes = new Set();
      (Array.isArray(data.records) ? data.records : []).forEach((record) => {
        if (record.fromNodeDefKey) {
          passedNodes.add(record.fromNodeDefKey);
        }
        if (record.fromNodeDefKey && record.toNodeDefKey) {
          String(record.toNodeDefKey).split(',').forEach((raw) => {
            const toKey = raw.trim();
            if (toKey) traversed.add(`${record.fromNodeDefKey}->${toKey}`);
          });
        }
      });
    }
    if ('trajectory' in data) {
      trajectory = data.trajectory && typeof data.trajectory === 'object' ? data.trajectory : null;
      nodeVisits = new Map();
      edgeVisits = new Map();
      maxNodeVisits = 1;
      maxEdgeVisits = 1;
      (Array.isArray(trajectory?.nodes) ? trajectory.nodes : []).forEach((item) => {
        const key = item?.nodeDefKey;
        const count = Number(item?.visitCount) || 0;
        if (!key) return;
        nodeVisits.set(key, count);
        maxNodeVisits = Math.max(maxNodeVisits, count);
      });
      (Array.isArray(trajectory?.edges) ? trajectory.edges : []).forEach((item) => {
        const from = item?.fromNodeDefKey;
        const to = item?.toNodeDefKey;
        const count = Number(item?.traversalCount) || 0;
        if (!from || !to) return;
        edgeVisits.set(`${from}->${to}`, count);
        maxEdgeVisits = Math.max(maxEdgeVisits, count);
      });
      host.querySelector('.legend-runtime')?.toggleAttribute('hidden', Boolean(trajectory));
      host.querySelector('.legend-trajectory')?.toggleAttribute('hidden', !trajectory);
    }
    render();
  }

  svg.addEventListener('wheel', (event) => {
    event.preventDefault();
    zoomAt(event.deltaY < 0 ? 1.12 : 1 / 1.12, event.clientX, event.clientY);
  }, { passive: false });
  svg.addEventListener('pointerdown', (event) => {
    if (event.button !== 0 || event.target.closest('.diagram-node')) return;
    dragging = { x: event.clientX, y: event.clientY, px: pan.x, py: pan.y };
    moved = false;
    svg.setPointerCapture(event.pointerId);
  });
  svg.addEventListener('pointermove', (event) => {
    if (!dragging) return;
    moved = true;
    pan.x = dragging.px + event.clientX - dragging.x;
    pan.y = dragging.py + event.clientY - dragging.y;
    render();
  });
  svg.addEventListener('pointerup', (event) => {
    if (!dragging) return;
    dragging = null;
    try { svg.releasePointerCapture(event.pointerId); } catch { /* ignore */ }
  });
  svg.addEventListener('click', (event) => {
    if (moved) { moved = false; return; }
    const node = event.target.closest('.diagram-node');
    if (node) {
      const key = node.getAttribute('data-node');
      showNodeDetail(key);
      options.onNodeClick?.(nodeByKey.get(key), {
        active: active.get(key),
        taskCount: taskCounts.get(key) || 0,
        visits: nodeVisits.get(key) || 0,
        trajectory: Boolean(trajectory),
      });
    }
  });
  svg.addEventListener('keydown', (event) => {
    const node = event.target.closest('.diagram-node');
    if (node && (event.key === 'Enter' || event.key === ' ')) {
      event.preventDefault();
      const key = node.getAttribute('data-node');
      showNodeDetail(key);
      options.onNodeClick?.(nodeByKey.get(key), {
        active: active.get(key),
        taskCount: taskCounts.get(key) || 0,
        visits: nodeVisits.get(key) || 0,
        trajectory: Boolean(trajectory),
      });
    }
  });

  function showNodeDetail(key) {
    if (!detail) return;
    const node = nodeByKey.get(key);
    if (!node) return;
    const meta = typeMeta(node.type);
    const state = active.get(key);
    const isPassed = !state && passedNodes.has(key);
    const count = taskCounts.get(key) || 0;
    const visit = nodeVisits.get(key) || 0;
    const outgoing = (Array.isArray(trajectory?.edges) ? trajectory.edges : [])
      .filter((edge) => edge.fromNodeDefKey === key && Number(edge.traversalCount) > 0);
    const outgoingTotal = outgoing.reduce((sum, edge) => sum + Number(edge.traversalCount || 0), 0);
    detail.hidden = false;
    detail.innerHTML = `<div class="diagram-detail-head">
        <span class="node-color" style="background:${meta.color}"></span>
        <strong>${esc(node.name)}</strong>
        <code>${esc(node.key)}</code>
        <span class="pill muted">${esc(meta.label)}</span>
        <button class="icon-btn" data-detail-close>${icon('close')}</button>
      </div>
      <div class="diagram-detail-body">
        ${trajectory
          ? `<span>访问次数：<b>${visit}</b></span>
             <span>出向流转：<b>${outgoingTotal}</b></span>
             ${outgoing.length ? `<span>主要去向：${outgoing.slice(0, 4).map((edge) => `${esc(edge.toNodeDefKey)} ${edge.traversalCount}次`).join('、')}</span>` : ''}`
          : `<span>运行态：${state ? `<b>${esc(state.status || state.tokenState || 'ACTIVE')}</b>` : isPassed ? '<b>已完成</b>' : '未激活'}</span>
             <span>待办：<b>${count}</b></span>`}
        ${node.assignees?.length ? `<span>处理人：${node.assignees.map(esc).join('、')}</span>` : ''}
        ${node.strategy ? `<span>策略：${esc(node.strategy)}</span>` : ''}
      </div>`;
    detail.querySelector('[data-detail-close]').addEventListener('click', () => { detail.hidden = true; });
  }

  host.querySelector('[data-zoom-in]').addEventListener('click', () => zoomAt(1.18));
  host.querySelector('[data-zoom-out]').addEventListener('click', () => zoomAt(1 / 1.18));
  host.querySelector('[data-fit]').addEventListener('click', fit);
  const resizeObserver = new ResizeObserver(() => { if (!dragging) fit(); });
  resizeObserver.observe(host);
  requestAnimationFrame(fit);
  render();

  return {
    update,
    fit,
    destroy() {
      destroyed = true;
      resizeObserver.disconnect();
      host.innerHTML = '';
    },
    get zoom() { return zoom; },
  };
}

/** 节点详情小卡片，供只读图或其它视图复用。 */
export function nodeSummary(node, state, taskCount) {
  const meta = typeMeta(node.type);
  return `<div class="node-summary">
    <span class="node-color" style="background:${meta.color}"></span>
    <div><strong>${esc(node.name)}</strong><code>${esc(node.key)}</code></div>
    <span class="pill muted">${esc(meta.label)}</span>
    ${state ? `<span class="pill running">${esc(state.status || state.tokenState || 'ACTIVE')}</span>` : ''}
    ${taskCount ? `<span class="pill todo">待办 ${taskCount}</span>` : ''}
  </div>`;
}

export { shortId };
