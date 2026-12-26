/**
 * 流程图模型与布局工具：设计器与只读运行图共用。
 * 纯函数、零依赖，负责节点类型元数据、DSL 归一化、自动分层布局和连线几何计算。
 */

export const NODE_W = 184;
export const NODE_H = 78;

export const TYPE_META = {
  START: { label: '开始', short: 'START', icon: '▶', color: '#16a34a', desc: '流程唯一起点' },
  APPROVAL: { label: '人工审批', short: 'APPROVAL', icon: '✓', color: '#2563eb', desc: '生成待办任务，按签核策略推进' },
  EXCLUSIVE_GATEWAY: { label: '排他网关', short: 'EXCLUSIVE', icon: '◇', color: '#d97706', desc: '按条件只走一条分支' },
  INCLUSIVE_GATEWAY: { label: '包容网关', short: 'INCLUSIVE', icon: '◉', color: '#ea580c', desc: '走所有满足条件的分支' },
  PARALLEL_GATEWAY: { label: '并行网关', short: 'PARALLEL', icon: '⫽', color: '#7c3aed', desc: '无条件 Fork 所有出线' },
  JOIN_GATEWAY: { label: '汇聚网关', short: 'JOIN', icon: '⊕', color: '#0d9488', desc: '等待分支到达后合并 Token' },
  SUBPROCESS: { label: '子流程', short: 'SUBPROCESS', icon: '▣', color: '#9333ea', desc: '内联片段 / 独立子实例 / 动态解析' },
  MULTI_INSTANCE: { label: '多实例', short: 'MULTI', icon: '⧉', color: '#4f46e5', desc: '按目标节点创建多实例作用域' },
  SERVICE_TASK: { label: '服务任务', short: 'SERVICE', icon: '⚙', color: '#0891b2', desc: '自动节点，无人工任务' },
  SCRIPT: { label: '脚本节点', short: 'SCRIPT', icon: '⌘', color: '#475569', desc: '自动执行脚本/表达式' },
  TIMER: { label: '定时节点', short: 'TIMER', icon: '⏱', color: '#e11d48', desc: '等待指定时间后继续' },
  END: { label: '结束', short: 'END', icon: '■', color: '#dc2626', desc: 'Root 结束会终止实例' },
};

export function normalizeType(type) {
  return ({
    START_EVENT: 'START',
    END_EVENT: 'END',
    USER_TASK: 'APPROVAL',
    SUB_PROCESS: 'SUBPROCESS',
    SERVICE: 'SERVICE_TASK',
  })[type] || type || 'APPROVAL';
}

export function typeMeta(type) {
  return TYPE_META[normalizeType(type)] || TYPE_META.APPROVAL;
}

export function makeEdgeId(source, target, index = 0) {
  return `${source}__${target}__${index}`;
}

/** 把后端 DSL（含历史字段）归一化为前端图模型；不会修改入参。 */
export function normalizeDefinition(doc = {}) {
  const rawNodes = Array.isArray(doc.nodes) ? doc.nodes : [];
  const nodes = rawNodes.map((n, index) => {
    const type = normalizeType(n.type || (n.strategy === 'GATEWAY' ? 'EXCLUSIVE_GATEWAY' : 'APPROVAL'));
    const meta = typeMeta(type);
    const node = {
      ...n,
      key: n.key || `node_${index + 1}`,
      name: n.name || meta.label,
      type,
      x: Number.isFinite(Number(n.x)) ? Number(n.x) : 120 + (index % 4) * 260,
      y: Number.isFinite(Number(n.y)) ? Number(n.y) : 120 + Math.floor(index / 4) * 140,
      assignees: Array.isArray(n.assignees) ? n.assignees.map(Number).filter(Number.isFinite) : [],
      strategy: n.strategy || 'OR_SIGN',
      recallStrategy: n.recallStrategy || 'SELF_ONLY',
      returnPolicy: n.returnPolicy ? {
        mode: n.returnPolicy.mode || 'SEQUENTIAL',
        fixedTargetNodeKey: n.returnPolicy.fixedTargetNodeKey || '',
        allowedTargetNodeKeys: Array.isArray(n.returnPolicy.allowedTargetNodeKeys)
          ? [...n.returnPolicy.allowedTargetNodeKeys] : [],
        assigneeMode: n.returnPolicy.assigneeMode || 'CONFIGURED_ASSIGNEES',
      } : {
        mode: 'SEQUENTIAL',
        fixedTargetNodeKey: '',
        allowedTargetNodeKeys: [],
        assigneeMode: 'CONFIGURED_ASSIGNEES',
      },
      designationTriggerMode: n.designationTriggerMode || 'LAST_APPROVER_ONLY',
      designations: Array.isArray(n.designations) ? n.designations.map((d) => ({
        targetNodeKey: d.targetNodeKey || '',
        type: d.type || 'ASSIGNEE',
        required: Boolean(d.required),
        multiple: Boolean(d.multiple),
        candidateAssigneeIds: Array.isArray(d.candidateAssigneeIds)
          ? d.candidateAssigneeIds.map(Number).filter((v) => Number.isFinite(v) && v > 0) : [],
      })) : [],
      percentageThreshold: Number.isFinite(Number(n.percentageThreshold)) ? Number(n.percentageThreshold) : 1,
      loopGuard: Number.isFinite(Number(n.loopGuard)) ? Number(n.loopGuard) : 0,
      defaultChainDepth: Number.isFinite(Number(n.defaultChainDepth)) ? Number(n.defaultChainDepth) : 8,
      subProcessKeys: Array.isArray(n.subProcessKeys) ? [...n.subProcessKeys] : [],
      waitForCompletion: n.waitForCompletion !== false,
      cancelRemainingOnComplete: n.cancelRemainingOnComplete !== false,
      writebackVariables: Array.isArray(n.writebackVariables) ? [...n.writebackVariables] : [],
      multiInstanceTargets: Array.isArray(n.multiInstanceTargets) ? [...n.multiInstanceTargets] : [],
      automatic: n.automatic ? {
        mode: String(n.automatic.mode || 'AUTO').toUpperCase(),
        handler: n.automatic.handler ? String(n.automatic.handler) : '',
        params: n.automatic.params && typeof n.automatic.params === 'object' && !Array.isArray(n.automatic.params)
          ? { ...n.automatic.params } : {},
        reads: Array.isArray(n.automatic.reads) ? [...n.automatic.reads] : [],
        writes: Array.isArray(n.automatic.writes) ? [...n.automatic.writes] : [],
      } : null,
      form: n.form ? {
        formKey: n.form.formKey || '',
        formVersion: n.form.formVersion ?? null,
        defaultAccess: n.form.defaultAccess || 'READONLY',
        validateOnReject: Boolean(n.form.validateOnReject),
        fieldPermissions: (n.form.fieldPermissions && typeof n.form.fieldPermissions === 'object' && !Array.isArray(n.form.fieldPermissions))
          ? { ...n.form.fieldPermissions } : {},
      } : null,
      edges: [],
      timeout: n.timeout ? { ...n.timeout } : null,
    };
    return node;
  });
  const byKey = new Map(nodes.map((n) => [n.key, n]));
  const edges = [];
  rawNodes.forEach((raw, nodeIndex) => {
    const source = nodes[nodeIndex];
    const list = Array.isArray(raw.edges) ? raw.edges : [];
    list.forEach((e, edgeIndex) => {
      if (!e || !e.target || !byKey.has(e.target)) return;
      edges.push({
        id: makeEdgeId(source.key, e.target, edgeIndex),
        source: source.key,
        target: e.target,
        trigger: e.trigger || '',
        condition: e.condition || '',
      });
    });
    // 旧 DSL transitions/branches 兼容
    Object.entries(raw.transitions || {}).forEach(([status, target]) => {
      if (byKey.has(target) && !edges.some((e) => e.source === source.key && e.target === target && !e.trigger)) {
        edges.push({
          id: makeEdgeId(source.key, target, edges.length),
          source: source.key,
          target,
          trigger: status === 'REJECTED' ? 'REJECT' : '',
          condition: '',
        });
      }
    });
    (raw.branches || []).forEach((b) => {
      if (!b || !byKey.has(b.target)) return;
      const hit = edges.find((e) => e.source === source.key && e.target === b.target);
      if (hit) hit.condition = b.condition || '';
      else edges.push({
        id: makeEdgeId(source.key, b.target, edges.length),
        source: source.key,
        target: b.target,
        trigger: '',
        condition: b.condition || '',
      });
    });
  });
  // 顶层 edges（设计器内部草稿/导入的精简格式）兼容
  (Array.isArray(doc.edges) ? doc.edges : []).forEach((e, index) => {
    if (!e || !e.source || !e.target || !byKey.has(e.source) || !byKey.has(e.target)) return;
    if (edges.some((item) => item.source === e.source && item.target === e.target
        && (item.trigger || '') === (e.trigger || '') && (item.condition || '') === (e.condition || ''))) return;
    edges.push({
      id: e.id || makeEdgeId(e.source, e.target, index),
      source: e.source,
      target: e.target,
      trigger: e.trigger || '',
      condition: e.condition || '',
    });
  });
  return {
    keyName: doc.keyName || doc.processKey || doc.key || 'newProcess',
    name: doc.name || '新流程',
    version: doc.version || 1,
    processDefId: doc.processDefId || null,
    startNodeKey: doc.startNodeKey || nodes.find((n) => n.type === 'START')?.key || '',
    transitionMode: doc.transitionMode === 'ASYNC' ? 'ASYNC' : 'SYNC',
    allowImplicitPassEnd: Boolean(doc.allowImplicitPassEnd),
    allowRecallAfterComplete: Boolean(doc.allowRecallAfterComplete),
    variableMode: doc.variableMode === 'USED_ONLY' ? 'USED_ONLY' : 'LENIENT',
    declaredVariables: Array.isArray(doc.declaredVariables) ? [...doc.declaredVariables] : [],
    variableDefaults: (doc.variableDefaults && typeof doc.variableDefaults === 'object' && !Array.isArray(doc.variableDefaults))
      ? { ...doc.variableDefaults } : {},
    startFormKey: doc.startFormKey || doc.form?.startFormKey || '',
    startFormVersion: doc.startFormVersion ?? doc.form?.startFormVersion ?? null,
    titleTemplate: doc.titleTemplate || doc.form?.titleTemplate || '',
    approvalLayout: (doc.approvalLayout || doc.form?.approvalLayout) === 'STACK' ? 'STACK' : 'SPLIT',
    nodes,
    edges,
  };
}

/** 简单分层布局：BFS 计算层级；cycle/孤立节点放入后续层。 */
export function autoLayout(nodes, edges) {
  if (!nodes.length) return;
  const outgoing = new Map(nodes.map((n) => [n.key, []]));
  const incomingCount = new Map(nodes.map((n) => [n.key, 0]));
  edges.forEach((e) => {
    if (!outgoing.has(e.source) || !incomingCount.has(e.target)) return;
    outgoing.get(e.source).push(e.target);
    incomingCount.set(e.target, incomingCount.get(e.target) + 1);
  });
  const start = nodes.find((n) => n.type === 'START') || nodes.find((n) => incomingCount.get(n.key) === 0) || nodes[0];
  const depth = new Map([[start.key, 0]]);
  const queue = [start.key];
  const seen = new Set(queue);
  while (queue.length) {
    const key = queue.shift();
    for (const target of outgoing.get(key) || []) {
      if (seen.has(target)) continue;
      seen.add(target);
      depth.set(target, (depth.get(key) || 0) + 1);
      queue.push(target);
    }
  }
  // 未被 start 可达的节点：从入度为 0 的节点继续 BFS，仍不可达则放在最后一层
  nodes.forEach((n) => {
    if (depth.has(n.key)) return;
    if (incomingCount.get(n.key) === 0) {
      depth.set(n.key, 0);
      const q = [n.key];
      while (q.length) {
        const key = q.shift();
        for (const target of outgoing.get(key) || []) {
          if (!depth.has(target)) {
            depth.set(target, (depth.get(key) || 0) + 1);
            q.push(target);
          }
        }
      }
    }
  });
  const maxDepth = Math.max(0, ...[...depth.values()]);
  nodes.forEach((n) => {
    if (!depth.has(n.key)) depth.set(n.key, maxDepth + 1);
  });
  const layers = new Map();
  nodes.forEach((n) => {
    const d = depth.get(n.key) || 0;
    if (!layers.has(d)) layers.set(d, []);
    layers.get(d).push(n);
  });
  const maxLayerSize = Math.max(1, ...[...layers.values()].map((l) => l.length));
  [...layers.entries()].sort((a, b) => a[0] - b[0]).forEach(([d, list]) => {
    list.sort((a, b) => (a.y || 0) - (b.y || 0) || a.key.localeCompare(b.key));
    const total = list.length;
    list.forEach((n, i) => {
      n.x = 100 + d * 270;
      n.y = 100 + (maxLayerSize - total) * 45 + i * 130;
    });
  });
}

export function portPoint(node, side = 'right') {
  switch (side) {
    case 'left': return { x: node.x, y: node.y + NODE_H / 2 };
    case 'top': return { x: node.x + NODE_W / 2, y: node.y };
    case 'bottom': return { x: node.x + NODE_W / 2, y: node.y + NODE_H };
    default: return { x: node.x + NODE_W, y: node.y + NODE_H / 2 };
  }
}

export function chooseSides(a, b) {
  const ax = a.x + NODE_W / 2;
  const ay = a.y + NODE_H / 2;
  const bx = b.x + NODE_W / 2;
  const by = b.y + NODE_H / 2;
  const dx = bx - ax;
  const dy = by - ay;
  if (Math.abs(dx) >= Math.abs(dy) * 0.8) {
    return dx >= 0 ? ['right', 'left'] : ['left', 'right'];
  }
  return dy >= 0 ? ['bottom', 'top'] : ['top', 'bottom'];
}

/** 生成连线路径与标签位置；sideA/sideB 可强制指定。 */
export function edgeGeometry(a, b, sideA, sideB) {
  const [autoA, autoB] = chooseSides(a, b);
  const fromSide = sideA || autoA;
  const toSide = sideB || autoB;
  const p1 = portPoint(a, fromSide);
  const p2 = portPoint(b, toSide);
  if (a.key === b.key) {
    const sx = a.x + Math.round(NODE_W * 0.72);
    const sy = a.y;
    const ex = a.x + Math.round(NODE_W * 0.28);
    const ey = a.y - 2;
    const d = `M${sx} ${sy} C${a.x + NODE_W + 24} ${a.y - 88}, ${a.x - 24} ${a.y - 88}, ${ex} ${ey}`;
    return { d, labelX: a.x + NODE_W / 2, labelY: a.y - 74, fromSide: 'top', toSide: 'top' };
  }
  const horizontal = fromSide === 'left' || fromSide === 'right';
  const distance = Math.max(70, Math.min(220, Math.hypot(p2.x - p1.x, p2.y - p1.y) * 0.45));
  let c1;
  let c2;
  if (horizontal) {
    const dir = fromSide === 'right' ? 1 : -1;
    c1 = { x: p1.x + dir * distance, y: p1.y };
    c2 = { x: p2.x + (toSide === 'right' ? distance : -distance), y: p2.y };
  } else {
    const dir = fromSide === 'bottom' ? 1 : -1;
    c1 = { x: p1.x, y: p1.y + dir * distance };
    c2 = { x: p2.x, y: p2.y + (toSide === 'bottom' ? distance : -distance) };
  }
  const d = `M${p1.x} ${p1.y} C${c1.x} ${c1.y}, ${c2.x} ${c2.y}, ${p2.x} ${p2.y}`;
  return {
    d,
    labelX: (p1.x + p2.x) / 2,
    labelY: (p1.y + p2.y) / 2 - 8,
    fromSide,
    toSide,
  };
}

export function graphBounds(nodes) {
  if (!nodes.length) return { x: 0, y: 0, width: 800, height: 500 };
  const minX = Math.min(...nodes.map((n) => n.x));
  const minY = Math.min(...nodes.map((n) => n.y));
  const maxX = Math.max(...nodes.map((n) => n.x + NODE_W));
  const maxY = Math.max(...nodes.map((n) => n.y + NODE_H));
  return { x: minX, y: minY, width: maxX - minX, height: maxY - minY };
}

export function edgeLabel(edge) {
  if (edge.trigger === 'REJECT') return '驳回';
  if (edge.condition) return edge.condition;
  return '默认';
}
