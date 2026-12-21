/** 总览：关键指标、最近待办、流程入口与运维异常提示。 */
import { get, safeGet } from './api.js';
import { loadDefinitions } from './data.js';
import { navigate } from './router.js';
import { setPage, statCard, emptyState, icon, idChip } from './ui.js';
import { esc, fmtDate, relativeTime, statusPill, TASK_STATUS_NAME } from './store.js';

export async function render() {
  setPage('总览', '流程定义、实例与待办任务一屏掌握');
  const view = document.getElementById('view');
  view.innerHTML = '<div class="loading"><span class="spinner"></span>正在汇总控制台数据…</div>';
  const [defsResult, statsResult, recentTasksResult] = await Promise.allSettled([
    loadDefinitions(true),
    get('/api/v1/overview/stats'),
    get('/api/v1/tasks?status=0&limit=8'),
  ]);
  const defs = defsResult.status === 'fulfilled' ? defsResult.value : [];
  const stats = statsResult.status === 'fulfilled' && statsResult.value ? statsResult.value : {
    instanceRunning: 0,
    instanceCompleted: 0,
    instanceTerminated: 0,
    instanceCanceled: 0,
    instanceRejected: 0,
    instanceAbnormal: 0,
    instanceTotal: 0,
    taskPending: 0,
    taskApproved: 0,
    taskRejected: 0,
    taskTransferred: 0,
    taskVoided: 0,
    taskTimeoutHandled: 0,
    taskCompleted: 0,
    taskTotal: 0,
    failedActivationIntents: 0,
    pendingFeedSize: 0,
  };
  const tasks = recentTasksResult.status === 'fulfilled' ? recentTasksResult.value : [];
  const activeDefs = defs.filter((d) => Number(d.status) !== 0);
  const recentTasks = [...tasks].sort((a, b) => Number(b.id) - Number(a.id)).slice(0, 8);
  const recentDefs = [...activeDefs].sort((a, b) => String(b.createdAt).localeCompare(String(a.createdAt))).slice(0, 6);
  const failedIntentsCount = Number(stats.failedActivationIntents || 0);
  const abnormalInstanceCount = Number(stats.instanceAbnormal || 0);

  view.innerHTML = `
    <div class="page-stack">
      <section class="hero-card">
        <div class="hero-copy">
          <span class="eyebrow">${icon('bolt')}FLOW ENGINE CONTROL PLANE</span>
          <h2>从流程图到真实待办，一条链路完成。</h2>
          <p>设计、发布、发起、审批、追踪与人工干预集中在同一个控制台。所有写操作通过 <code>commandId</code> 幂等保护，实例状态查询走强一致读模型。</p>
          <div class="hero-actions">
            <button class="btn primary" data-go="designer">${icon('plus')}新建流程</button>
            <button class="btn ghost" data-go="definitions">${icon('flow')}流程管理</button>
            <button class="btn ghost" data-go="tasks">${icon('task')}处理待办</button>
          </div>
        </div>
        <div class="hero-visual" aria-hidden="true">
          <div class="hero-node start"><span>START</span><strong>开始</strong></div>
          <div class="hero-line"></div>
          <div class="hero-node approval"><span>APPROVAL</span><strong>审批</strong></div>
          <div class="hero-line branch"></div>
          <div class="hero-node end"><span>END</span><strong>结束</strong></div>
        </div>
      </section>

      <section class="stat-grid">
        ${statCard('流程定义', activeDefs.length, `共 ${defs.length} 个版本 · ${new Set(activeDefs.map((d) => d.keyName)).size} 个 Key`, 'flow')}
        ${statCard('在途流程实例', stats.instanceRunning, `总计 ${stats.instanceTotal} 个实例`, 'bolt', 'tone-blue')}
        ${statCard('已完成流程实例', stats.instanceCompleted, `终止 ${stats.instanceTerminated} · 取消 ${stats.instanceCanceled} · 驳回 ${stats.instanceRejected}`, 'layers', 'tone-green')}
        ${statCard('异常流程实例', abnormalInstanceCount, abnormalInstanceCount ? '存在待处理异常标志' : '实例运行正常', 'admin', abnormalInstanceCount ? 'tone-red' : 'tone-green')}
        ${statCard('待办任务', stats.taskPending, '数据库全量统计（下方显示最近 8 条）', 'task', 'tone-blue')}
        ${statCard('已完成任务', stats.taskCompleted, `通过 ${stats.taskApproved} · 驳回 ${stats.taskRejected} · 作废 ${stats.taskVoided}`, 'task', 'tone-green')}
        ${statCard('失败续跑意图', failedIntentsCount, failedIntentsCount ? '需要管理员介入' : '异步续跑正常', 'bolt', failedIntentsCount ? 'tone-red' : 'tone-green')}
        ${statCard('本地待办索引', stats.pendingFeedSize ?? 0, 'WAL 已确认、DB 未刷盘任务', 'layers')}
      </section>

      ${failedIntentsCount ? `
        <section class="alert-card danger">
          <div class="alert-icon">${icon('admin')}</div>
          <div><strong>${failedIntentsCount} 条异步续跑意图已耗尽重试</strong>
            <p>ASYNC 流程的下游节点可能停在“决策已提交但未激活”状态，请到运维干预页检查并重试。</p></div>
          <button class="btn danger small" data-go="admin">去处理</button>
        </section>` : ''}

      <div class="overview-grid">
        <section class="card">
          <div class="card-head"><div><h2>最近待办</h2><p>按任务 ID 倒序，点击进入任务处理</p></div>
            <button class="btn ghost small" data-go="tasks">全部任务 ${icon('arrow')}</button></div>
          ${recentTasks.length ? `<div class="table-wrap"><table class="data-table">
            <thead><tr><th>任务 ID</th><th>实例 ID</th><th>节点</th><th>处理人</th><th>状态</th><th>创建时间</th></tr></thead>
            <tbody>${recentTasks.map((task) => `
              <tr data-task="${esc(task.id)}">
                <td>${idChip(task.id, { compact: true })}</td>
                <td>${idChip(task.instanceId, { compact: true })}</td>
                <td>${esc(task.nodeName || task.nodeDefKey || '—')}<small>${esc(task.nodeDefKey || '')}</small></td>
                <td>${esc(task.assigneeId ?? '—')}</td>
                <td>${statusPill(task.status, 'task')}</td>
                <td title="${esc(fmtDate(task.createdAt))}">${esc(relativeTime(task.createdAt))}</td>
              </tr>`).join('')}</tbody>
          </table></div>` : emptyState('暂无待办任务', '发布流程并发起实例后，人工审批节点会出现在这里。', '<button class="btn primary" data-go="definitions">去发起流程</button>')}
        </section>

        <section class="card">
          <div class="card-head"><div><h2>流程定义</h2><p>最近发布的版本</p></div>
            <button class="btn ghost small" data-go="definitions">管理流程 ${icon('arrow')}</button></div>
          ${recentDefs.length ? `<div class="definition-mini-list">
            ${recentDefs.map((def) => `
              <button class="definition-mini" data-def="${esc(def.id)}" data-action="design">
                <span class="def-dot"></span>
                <span class="def-copy"><strong>${esc(def.name || def.keyName)}</strong><small>${esc(def.keyName)} · v${def.version} · ${def.nodeCount || 0} 节点</small></span>
                <span class="pill ${Number(def.status) === 0 ? 'muted' : 'ok'}">${Number(def.status) === 0 ? '停用' : '启用'}</span>
                ${icon('chevron')}
              </button>`).join('')}
          </div>` : emptyState('还没有流程定义', '从设计器创建第一个流程，或导入已有 JSON。', '<button class="btn primary" data-go="designer">打开设计器</button>')}
        </section>
      </div>

      <section class="card quick-guide">
        <div class="card-head"><div><h2>工作流</h2><p>推荐从左侧导航按顺序使用</p></div></div>
        <div class="guide-grid">
          <button class="guide-step" data-go="designer"><span>01</span><strong>设计流程图</strong><small>拖拽节点、连线、配置审批人与子流程</small></button>
          <button class="guide-step" data-go="definitions"><span>02</span><strong>发布与管理</strong><small>版本、启停、JSON 导出与实例入口</small></button>
          <button class="guide-step" data-go="instances"><span>03</span><strong>发起与运行</strong><small>发起实例、查看活跃节点与父子流程</small></button>
          <button class="guide-step" data-go="tasks"><span>04</span><strong>处理任务</strong><small>通过、驳回、转办、加签、退回与撤回</small></button>
        </div>
      </section>
    </div>`;

  view.querySelectorAll('[data-go]').forEach((el) => el.addEventListener('click', () => navigate(el.dataset.go)));
  view.querySelectorAll('[data-def]').forEach((el) => el.addEventListener('click', () => navigate('designer', { defId: el.dataset.def })));
  view.querySelectorAll('[data-task]').forEach((el) => el.addEventListener('click', (event) => {
    if (event.target.closest('button, a, [data-copy]') || window.getSelection()?.toString()) return;
    navigate('tasks', { taskId: el.dataset.task });
  }));
  return null;
}
