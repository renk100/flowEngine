/**
 * 只读流程图渲染器：用于实例运行图、流程预览。
 * 支持缩放/平移/适应画布、五态节点高亮（在途/等待/已完成/预计到达/未开始）、
 * 待办/子流程等待角标、预测路径虚线箭头，以及点击节点弹出防越界悬浮框。
 */
import { normalizeDefinition, autoLayout, edgeGeometry, edgeLabel, graphBounds, NODE_W, NODE_H, typeMeta } from './graph.js';
import { esc, shortId } from './store.js';
import { icon } from './ui.js';

export function mountDiagram(host, rawDoc, options = {}) {
  if (!host) return { update() {}, fit() {}, destroy() {}, closePopover() {} };
  const doc = normalizeDefinition(rawDoc || {});
  if (!doc.nodes.length) {
    host.innerHTML = '<div class="empty-state"><strong>暂无流程图</strong><p>该定义没有可渲染的节点。</p></div>';
    return { update() {}, fit() {}, destroy() {}, closePopover() {} };
  }
  const hasStoredLayout = (rawDoc?.nodes || []).some((n) => Number.isFinite(Number(n?.x)));
  if (!hasStoredLayout) autoLayout(doc.nodes, doc.edges);

  let active = new Map();
  let taskCounts = new Map();
  let traversed = new Set();
  let passedNodes = new Set();
  let preview = null;
  let predictedEdgeMap = new Map();
  let subProcesses = [];
  let selectedNodeKey = null;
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
          <span><i class="legend-dot current"></i>在途</span>
          <span><i class="legend-dot waiting"></i>等待</span>
          <span><i class="legend-dot done"></i>已完成</span>
          <span><i class="legend-dot predicted"></i>预计到达</span>
          <span><i class="legend-dot unstarted"></i>未开始</span>
          <span><i class="legend-line done"></i>已流转</span>
          <span><i class="legend-line predicted"></i>预测路径</span>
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
            <marker id="diagram-arrow-done" markerWidth="10" markerHeight="10" refX="8" refY="3.5" orient="auto">
              <path d="M0,0 L0,7 L9,3.5z" fill="#16a34a"/>
            </marker>
            <marker id="diagram-arrow-predicted" markerWidth="10" markerHeight="10" refX="8" refY="3.5" orient="auto">
              <path d="M0,0 L0,7 L9,3.5z" fill="#7c3aed"/>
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
        <div class="diagram-popover" hidden></div>
        <div class="diagram-empty" hidden></div>
      </div>
      <div class="diagram-node-detail" hidden></div>
    </div>`;

  const canvas = host.querySelector('.diagram-canvas');
  const svg = host.querySelector('.diagram-svg');
  const world = host.querySelector('.diagram-world');
  const edgeLayer = host.querySelector('.diagram-edges');
  const nodeLayer = host.querySelector('.diagram-nodes');
  const zoomLabel = host.querySelector('.zoom-pct');
  const detail = host.querySelector('.diagram-node-detail');
  const popover = host.querySelector('.diagram-popover');
  const nodeByKey = new Map(doc.nodes.map((n) => [n.key, n]));

  function activeInfo(key) {
    return active.get(key) || null;
  }

  function resolveVisualState(key) {
    if (trajectory) return '';
    const pNode = preview?.nodes?.[key];
    if (pNode?.state) return pNode.state;
    const st = activeInfo(key);
    if (st) {
      const txt = String(st.status || st.tokenState || 'ACTIVE').toUpperCase();
      return (txt === 'WAITING' || txt === 'JOINING') ? 'WAITING' : 'ACTIVE';
    }
    if (passedNodes.has(key)) return 'COMPLETED';
    return 'UNSTARTED';
  }

  function shortPredictBadge(pNode) {
    if (!pNode) return '';
    if (pNode.nodeType === 'APPROVAL') {
      if (pNode.assigneeSource === 'DYNAMIC_UNKNOWN' || Number(pNode.predictedAssigneeCount) < 0) {
        return '待指派审批人';
      }
      if (Number(pNode.predictedAssigneeCount) > 0) {
        const sText = pNode.signStrategy === 'OR_SIGN' ? '或签'
          : (pNode.signStrategy === 'PERCENTAGE' ? '比例签' : '会签');
        return `预计 ${pNode.predictedAssigneeCount}人·${sText}`;
      }
      return '';
    }
    if (pNode.nodeType === 'EXCLUSIVE_GATEWAY' || pNode.nodeType === 'INCLUSIVE_GATEWAY') {
      return pNode.predictable ? '' : '分支待定';
    }
    if (pNode.nodeType === 'SUBPROCESS') {
      return pNode.predictable ? (pNode.summary || '') : '子流程待定';
    }
    return '';
  }

  function truncateSvgText(text, maxLen = 14) {
    const str = String(text || '');
    return str.length > maxLen ? `${str.slice(0, maxLen - 1)}…` : str;
  }

  function renderEdges() {
    const renderedKeys = new Set();
    const normalEdges = doc.edges.map((edge) => {
      const a = nodeByKey.get(edge.source);
      const b = nodeByKey.get(edge.target);
      if (!a || !b) return '';
      const geo = edgeGeometry(a, b);
      const edgeKey = `${edge.source}->${edge.target}`;
      renderedKeys.add(edgeKey);
      const isTraversed = traversed.has(edgeKey);
      const predEdge = !trajectory ? predictedEdgeMap.get(edgeKey) : null;
      const isActiveTarget = !isTraversed && !predEdge && active.has(edge.target);
      const visit = edgeVisits.get(edgeKey) || 0;
      const heat = maxEdgeVisits > 0 ? visit / maxEdgeVisits : 0;
      const classes = [
        'diagram-edge',
        isTraversed ? 'traversed' : '',
        predEdge ? 'predicted' : '',
        isActiveTarget ? 'active-target' : '',
        trajectory && visit ? 'has-traffic' : '',
      ].filter(Boolean).join(' ');
      const width = trajectory && visit ? (1.8 + heat * 3.4).toFixed(2) : '';
      const baseLabel = edgeLabel(edge);
      let label = baseLabel;
      if (trajectory && visit) label = `${baseLabel} · ${visit}次`;
      else if (predEdge && predEdge.label && predEdge.label !== '预计流转') {
        label = baseLabel && baseLabel !== '默认' ? `${baseLabel}（${predEdge.label}）` : predEdge.label;
      }
      const markerId = isTraversed ? 'diagram-arrow-done'
        : predEdge ? 'diagram-arrow-predicted'
          : (isActiveTarget || (trajectory && visit)) ? 'diagram-arrow-active'
            : 'diagram-arrow';
      return `<g class="${classes}" data-edge="${esc(edgeKey)}">
        <path class="diagram-edge-path" d="${geo.d}"${width ? ` style="stroke-width:${width}"` : ''} marker-end="url(#${markerId})"/>
        <text class="diagram-edge-label ${trajectory && visit ? 'has-count' : (predEdge ? 'is-predicted' : '')}" x="${geo.labelX}" y="${geo.labelY}">${esc(label)}</text>
        <title>${esc(`${edge.source} → ${edge.target}${predEdge?.label ? ` · ${predEdge.label}` : ''}${trajectory ? ` · 经过 ${visit} 次` : ''}`)}</title>
      </g>`;
    }).join('');

    // 退回直送等跨节点预测边（不在静态定义边集合中时动态绘制虚线）
    const virtualEdges = [];
    if (!trajectory) {
      for (const [edgeKey, predEdge] of predictedEdgeMap.entries()) {
        if (renderedKeys.has(edgeKey)) continue;
        const a = nodeByKey.get(predEdge.fromNodeKey);
        const b = nodeByKey.get(predEdge.toNodeKey);
        if (!a || !b) continue;
        const geo = edgeGeometry(a, b);
        virtualEdges.push(`<g class="diagram-edge predicted" data-edge="${esc(edgeKey)}">
          <path class="diagram-edge-path" d="${geo.d}" marker-end="url(#diagram-arrow-predicted)"/>
          <text class="diagram-edge-label is-predicted" x="${geo.labelX}" y="${geo.labelY}">${esc(predEdge.label || '预测')}</text>
        </g>`);
      }
    }
    edgeLayer.innerHTML = normalEdges + virtualEdges.join('');
  }

  function renderNodes() {
    nodeLayer.innerHTML = doc.nodes.map((node) => {
      const meta = typeMeta(node.type);
      const stateObj = activeInfo(node.key);
      const visual = resolveVisualState(node.key);
      const pNode = preview?.nodes?.[node.key] || null;
      const count = taskCounts.get(node.key) || 0;
      const visit = nodeVisits.get(node.key) || 0;
      const heat = maxNodeVisits > 0 ? visit / maxNodeVisits : 0;
      const subSummary = pNode?.subProcessSummary || null;
      const isSelected = selectedNodeKey === node.key;

      const cls = [
        'diagram-node',
        visual === 'ACTIVE' ? 'is-current' : '',
        visual === 'WAITING' ? 'is-waiting' : '',
        visual === 'COMPLETED' ? 'is-done' : '',
        visual === 'PREDICTED' ? 'is-predicted' : '',
        visual === 'UNSTARTED' ? 'is-unstarted' : '',
        isSelected ? 'is-selected' : '',
        trajectory && visit ? 'has-visits' : '',
        trajectory && !visit ? 'no-visits' : '',
      ].filter(Boolean).join(' ');

      const stateLabel = visual === 'ACTIVE' ? '在途'
        : visual === 'WAITING' ? '等待'
          : visual === 'COMPLETED' ? '✓ 已完成'
            : visual === 'PREDICTED' ? '预计'
              : '';

      const predictLine = (!trajectory && (visual === 'UNSTARTED' || visual === 'PREDICTED'))
        ? truncateSvgText(shortPredictBadge(pNode), 15) : '';
      const predictUnknown = pNode && !pNode.predictable;

      // 子流程节点角标：显示等待进度（如 等1/2 或 2/2）
      const showSubBadge = !trajectory && subSummary && subSummary.totalCount > 0;
      const subBadgeText = showSubBadge
        ? (subSummary.remainingRequired > 0
          ? `等${subSummary.remainingRequired}/${subSummary.totalCount}`
          : `${subSummary.completedCount}/${subSummary.totalCount}`)
        : '';

      return `<g class="${cls}" data-node="${esc(node.key)}" transform="translate(${node.x},${node.y})"
        style="--node-color:${meta.color}" tabindex="0" role="button" aria-label="${esc(node.name)}">
        <rect class="diagram-node-card" width="${NODE_W}" height="${NODE_H}" rx="14" filter="url(#node-shadow)"/>
        ${trajectory && visit ? `<rect class="diagram-node-heat" width="${NODE_W}" height="${NODE_H}" rx="14" style="opacity:${(0.05 + heat * 0.22).toFixed(3)}"/>` : ''}
        <rect class="diagram-node-accent" width="5" height="${NODE_H}" rx="2.5"/>
        <text class="diagram-node-icon" x="20" y="29">${esc(meta.icon)}</text>
        <text class="diagram-node-name" x="44" y="28">${esc(truncateSvgText(node.name, 10))}</text>
        <text class="diagram-node-key" x="44" y="45">${esc(truncateSvgText(node.key, 16))}</text>
        <text class="diagram-node-type" x="${NODE_W - 14}" y="28" text-anchor="end">${esc(meta.label)}</text>
        ${predictLine ? `<text class="diagram-node-predict${predictUnknown ? ' unknown' : ''}" x="44" y="61">${esc(predictLine)}</text>` : ''}
        ${!trajectory && stateLabel && !count && !showSubBadge ? `<g class="diagram-node-state" transform="translate(${NODE_W - 14},${NODE_H - 16})">
          <circle r="3.5" cx="-4" cy="-3"/><text text-anchor="end" x="-11" y="0">${esc(stateLabel)}</text>
        </g>` : ''}
        ${!trajectory && showSubBadge ? `<g class="diagram-sub-badge${subSummary.remainingRequired > 0 ? '' : ' done'}" transform="translate(${NODE_W - 58},${NODE_H - 22})">
          <rect width="50" height="18" rx="9"/><text x="25" y="12.5" text-anchor="middle">${esc(subBadgeText)}</text>
        </g>` : ''}
        ${!trajectory && !showSubBadge && count ? `<g class="diagram-task-badge${visual === 'WAITING' ? ' waiting' : ''}" transform="translate(${NODE_W - 12},${NODE_H - 12})">
          <circle r="13"/><text text-anchor="middle" y="4.5">${count > 99 ? '99+' : count}</text>
        </g>` : ''}
        ${trajectory && visit ? `<g class="diagram-traffic-badge" transform="translate(${NODE_W - 14},${NODE_H - 12})">
          <circle r="14"/><text text-anchor="middle" y="5">${visit > 99 ? '99+' : visit}</text>
        </g>` : ''}
        <title>${esc(`${node.name}（${node.key}）· ${meta.label}${stateLabel ? ` · ${stateLabel}` : ''}${count ? ` · 待办 ${count}` : ''}${pNode?.summary ? ` · ${pNode.summary}` : ''}${trajectory ? ` · 访问 ${visit} 次` : ''}`)}</title>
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

  function closePopover() {
    if (popover) {
      popover.hidden = true;
      popover.innerHTML = '';
    }
    if (selectedNodeKey !== null) {
      selectedNodeKey = null;
      renderNodes();
    }
  }

  function positionPopover(node) {
    if (!popover || !canvas || !node) return;
    const cWidth = canvas.clientWidth || 720;
    const cHeight = canvas.clientHeight || 460;
    const pWidth = Math.min(popover.offsetWidth || 356, cWidth - 20);
    const pHeight = Math.min(popover.offsetHeight || 220, cHeight - 20);
    const nodeRightX = pan.x + (node.x + NODE_W) * zoom;
    const nodeLeftX = pan.x + node.x * zoom;
    const nodeTopY = pan.y + node.y * zoom;

    let left = nodeRightX + 12;
    if (left + pWidth > cWidth - 10) {
      left = nodeLeftX - pWidth - 12;
    }
    left = Math.max(10, Math.min(left, cWidth - pWidth - 10));
    const top = Math.max(10, Math.min(nodeTopY - 6, cHeight - pHeight - 10));
    popover.style.left = `${Math.round(left)}px`;
    popover.style.top = `${Math.round(top)}px`;
  }

  function openNodePopover(key) {
    const node = nodeByKey.get(key);
    if (!node) return;
    selectedNodeKey = key;
    renderNodes();
    const ctx = {
      active: active.get(key),
      visualState: resolveVisualState(key),
      taskCount: taskCounts.get(key) || 0,
      previewNode: preview?.nodes?.[key] || null,
      subProcesses,
      visits: nodeVisits.get(key) || 0,
      trajectory: Boolean(trajectory),
    };
    if (trajectory || typeof options.renderNodePopover !== 'function') {
      showNodeDetail(key);
      options.onNodeClick?.(node, ctx);
      return;
    }
    if (!popover) return;
    popover.innerHTML = options.renderNodePopover(node, ctx);
    popover.hidden = false;
    positionPopover(node);
    popover.querySelector('[data-popover-close]')?.addEventListener('click', (e) => {
      e.stopPropagation();
      closePopover();
    });
    options.onPopoverBound?.(popover, closePopover, node, ctx);
    options.onNodeClick?.(node, ctx);
  }

  function fit() {
    closePopover();
    const rect = svg.getBoundingClientRect();
    if (!rect.width || !rect.height) return;
    const bounds = graphBounds(doc.nodes);
    const padding = 36;
    zoom = Math.max(0.55, Math.min(1.2,
      (rect.width - padding * 2) / Math.max(1, bounds.width),
      (rect.height - padding * 2) / Math.max(1, bounds.height)));
    pan.x = rect.width / 2 - (bounds.x + bounds.width / 2) * zoom;
    pan.y = rect.height / 2 - (bounds.y + bounds.height / 2) * zoom;
    render();
  }

  function zoomAt(factor, cx, cy) {
    closePopover();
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
        if (record.fromNodeDefKey) passedNodes.add(record.fromNodeDefKey);
        if (record.fromNodeDefKey && record.toNodeDefKey) {
          String(record.toNodeDefKey).split(',').forEach((raw) => {
            const toKey = raw.trim();
            if (toKey) traversed.add(`${record.fromNodeDefKey}->${toKey}`);
          });
        }
      });
    }
    if ('preview' in data) {
      preview = data.preview && typeof data.preview === 'object' ? data.preview : null;
      predictedEdgeMap = new Map();
      if (preview) {
        if (Array.isArray(preview.traversedEdges) && preview.traversedEdges.length) {
          preview.traversedEdges.forEach((e) => traversed.add(e));
        }
        (Array.isArray(preview.predictedEdges) ? preview.predictedEdges : []).forEach((edge) => {
          if (edge?.fromNodeKey && edge?.toNodeKey) {
            predictedEdgeMap.set(`${edge.fromNodeKey}->${edge.toNodeKey}`, edge);
          }
        });
      }
    }
    if ('subProcesses' in data) {
      subProcesses = Array.isArray(data.subProcesses) ? data.subProcesses : [];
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

  function onKeyDown(event) {
    if (event.key === 'Escape' && popover && !popover.hidden) {
      closePopover();
    }
  }
  document.addEventListener('keydown', onKeyDown);

  popover?.addEventListener('pointerdown', (e) => e.stopPropagation());
  popover?.addEventListener('click', (e) => e.stopPropagation());
  popover?.addEventListener('wheel', (e) => e.stopPropagation());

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
    if (Math.hypot(event.clientX - dragging.x, event.clientY - dragging.y) > 4) {
      moved = true;
      closePopover();
    }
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
    const nodeEl = event.target.closest('.diagram-node');
    if (nodeEl) {
      openNodePopover(nodeEl.getAttribute('data-node'));
    } else {
      closePopover();
    }
  });
  svg.addEventListener('keydown', (event) => {
    const nodeEl = event.target.closest('.diagram-node');
    if (nodeEl && (event.key === 'Enter' || event.key === ' ')) {
      event.preventDefault();
      openNodePopover(nodeEl.getAttribute('data-node'));
    }
  });

  function showNodeDetail(key) {
    if (!detail) return;
    const node = nodeByKey.get(key);
    if (!node) return;
    const meta = typeMeta(node.type);
    const visual = resolveVisualState(key);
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
          : `<span>运行态：<b>${esc(visual === 'ACTIVE' ? '在途' : visual === 'WAITING' ? '等待' : visual === 'COMPLETED' ? '已完成' : visual === 'PREDICTED' ? '预计到达' : '未开始')}</b></span>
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
    closePopover,
    destroy() {
      destroyed = true;
      document.removeEventListener('keydown', onKeyDown);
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
