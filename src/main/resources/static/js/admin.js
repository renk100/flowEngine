/** 运维干预：集群身份、分片归属、激活意图重试、实例/任务人工干预与本地待办索引。 */
import { get, post, del, toast, success, fail, safeGet } from './api.js';
import { navigate } from './router.js';
import { setPage, emptyState, icon, confirmDialog, idChip } from './ui.js';
import { esc, fmtDate, relativeTime, statusPill } from './store.js';
import { openTask } from './tasks.js';

const INTENT_STATUS_NAME = ['PENDING', 'PROCESSING', 'DONE', 'ERROR', 'FAILED'];

export async function render() {
  setPage('运维干预', '集群归属、异步续跑异常与人工干预操作');
  const view = document.getElementById('view');
  view.innerHTML = '<div class="loading"><span class="spinner"></span>加载运维数据…</div>';
  const [identity, intents, feed] = await Promise.all([
    safeGet('/api/v1/cluster/identity'),
    safeGet('/api/v1/admin/activation-intents?status=4', []),
    safeGet('/api/v1/tasks/pending-feed?limit=1', { size: 0 }),
  ]);
  if (identity) {
    const badge = document.getElementById('node-badge');
    if (badge) badge.textContent = `node ${identity.nodeId}/${identity.nodeCount}`;
  }
  view.innerHTML = `
    <div class="page-stack">
      <section class="stat-grid">
        <div class="stat-card"><div class="stat-icon">${icon('admin')}</div><div><span>本节点</span><strong>${identity ? `node ${identity.nodeId}` : '—'}</strong><small>${identity ? `共 ${identity.nodeCount} 节点` : '集群身份不可用'}</small></div></div>
        <div class="stat-card"><div class="stat-icon">${icon('layers')}</div><div><span>分片数</span><strong>${identity?.shardCount ?? '—'}</strong><small>实例按 fmix64 % shardCount 归属</small></div></div>
        <div class="stat-card tone-red"><div class="stat-icon">${icon('bolt')}</div><div><span>FAILED 意图</span><strong>${intents.length}</strong><small>重试耗尽，需要人工处理</small></div></div>
        <div class="stat-card"><div class="stat-icon">${icon('task')}</div><div><span>本地待办索引</span><strong>${feed?.size ?? 0}</strong><small>WAL 已确认、DB 未刷盘任务</small></div></div>
      </section>

      <div class="admin-grid">
        <section class="card">
          <div class="card-head"><div><h2>实例归属查询</h2><p>多节点部署时用于确认命令应转发到哪个节点</p></div></div>
          <div class="input-action-row">
            <input id="owner-instance" inputmode="numeric" placeholder="输入实例 ID">
            <button class="btn primary" data-action="query-owner">${icon('search')}查询</button>
          </div>
          <div id="owner-result" class="result-box muted">输入实例 ID 后查询 shardKey 与 ownerNodeId。</div>
          <hr>
          <h3>实例干预</h3>
          <p class="hint">先查询归属；撤回实例会取消所有待办。更多操作可在实例运行页或任务抽屉完成。</p>
          <div class="row gap">
            <button class="btn ghost" data-action="open-instance">${icon('play')}打开实例运行图</button>
            <button class="btn danger" data-action="withdraw-instance">撤回实例</button>
          </div>
        </section>

        <section class="card">
          <div class="card-head"><div><h2>任务干预</h2><p>通过任务 ID 直接打开处理抽屉，支持跳审、退回、转办、加签、撤回</p></div></div>
          <div class="input-action-row">
            <input id="admin-task-id" inputmode="numeric" placeholder="输入任务 ID">
            <button class="btn primary" data-action="open-task">${icon('task')}打开任务</button>
          </div>
          <p class="hint">需要处理人身份时，请先在左下角设置“操作人 ID”；所有请求会带 X-Operator-Id。</p>
          <hr>
          <h3>本地待办索引</h3>
          <p class="hint">仅清理本节点内存中的待办流，不影响数据库任务。通常只在排障/重置时使用。</p>
          <div class="row gap">
            <button class="btn ghost" data-action="feed-refresh">${icon('refresh')}刷新统计</button>
            <button class="btn danger" data-action="clear-feed">清空本地索引</button>
          </div>
        </section>
      </div>

      <section class="card">
        <div class="card-head">
          <div><h2>异步续跑意图</h2><p>status：PENDING / PROCESSING / DONE / ERROR / FAILED；FAILED 可人工重试</p></div>
          <div class="row gap">
            <select id="intent-status" class="compact-select">
              <option value="4">仅 FAILED</option>
              <option value="">全部状态</option>
              <option value="0">PENDING</option>
              <option value="1">PROCESSING</option>
              <option value="2">DONE</option>
              <option value="3">ERROR</option>
            </select>
            <input id="intent-instance" class="compact-input" inputmode="numeric" placeholder="实例 ID 过滤">
            <button class="btn ghost small" data-action="load-intents">${icon('refresh')}查询</button>
          </div>
        </div>
        <div id="intent-table">${renderIntentTable(intents)}</div>
      </section>

      <section class="card danger-zone">
        <div class="card-head"><div><h2>风险边界</h2><p>以下操作会改变运行态，请确认影响范围</p></div></div>
        <div class="hint-grid">
          <div><strong>撤回实例</strong><span>实例进入 CANCELED，所有待办被作废；不可自动恢复。</span></div>
          <div><strong>任务级撤回</strong><span>仅原操作人、且下游未被触碰时成功；失败返回 WF-3204。</span></div>
          <div><strong>清空待办索引</strong><span>只影响本节点内存读模型，可能导致短时间待办列表回源 DB。</span></div>
        </div>
      </section>
    </div>`;

  view.querySelectorAll('[data-action]').forEach((el) => el.addEventListener('click', async () => {
    const action = el.dataset.action;
    if (action === 'query-owner') await queryOwner(view);
    else if (action === 'open-instance') {
      const id = document.getElementById('owner-instance').value.trim();
      if (id) navigate('instances', { instanceId: id });
      else toast('请输入实例 ID', 'error');
    } else if (action === 'withdraw-instance') await withdrawInstance(view);
    else if (action === 'open-task') {
      const id = document.getElementById('admin-task-id').value.trim();
      if (id) await openTask(id);
      else toast('请输入任务 ID', 'error');
    } else if (action === 'feed-refresh') await refreshFeed(view);
    else if (action === 'clear-feed') await clearFeed(view);
    else if (action === 'load-intents') await loadIntents(view);
  }));
  view.querySelectorAll('[data-intent-retry]').forEach((el) => el.addEventListener('click', () => retryIntent(el.dataset.intentRetry, view)));
  view.querySelectorAll('[data-intent-instance]').forEach((el) => el.addEventListener('click', () => navigate('instances', { instanceId: el.dataset.intentInstance })));
  return null;
}

function renderIntentTable(intents) {
  if (!intents?.length) return '<div class="empty-inline">没有匹配的激活意图</div>';
  return `<div class="table-wrap"><table class="data-table">
    <thead><tr><th>ID</th><th>实例</th><th>节点</th><th>状态</th><th>尝试</th><th>最近错误</th><th>更新时间</th><th>操作</th></tr></thead>
    <tbody>${intents.map((intent) => `
      <tr>
        <td>${idChip(intent.id, { compact: true })}</td>
        <td><div class="id-link-group"><button type="button" class="link-btn" data-intent-instance="${esc(intent.instanceId)}">${esc(intent.instanceId)}</button><button type="button" class="copy-mini" data-copy="${esc(intent.instanceId)}" title="复制实例 ID" aria-label="复制实例 ID">${icon('copy')}</button></div></td>
        <td>${esc(intent.nodeKey || '—')}</td>
        <td><span class="pill ${intent.status === 4 ? 'bad' : intent.status === 0 ? 'todo' : 'ok'}">${INTENT_STATUS_NAME[intent.status] || intent.status}</span></td>
        <td>${esc(intent.attemptCount ?? 0)}</td>
        <td class="error-cell" title="${esc(intent.lastError || '')}">${esc(intent.lastError || '—')}</td>
        <td>${esc(relativeTime(intent.updatedAt || intent.createdAt))}</td>
        <td>${intent.status === 4 ? `<button class="btn small primary" data-intent-retry="${esc(intent.id)}">重试</button>` : '<span class="muted">—</span>'}</td>
      </tr>`).join('')}</tbody></table></div>`;
}

async function queryOwner(view) {
  const id = view.querySelector('#owner-instance').value.trim();
  if (!id) { toast('请输入实例 ID', 'error'); return; }
  const box = view.querySelector('#owner-result');
  box.className = 'result-box';
  box.textContent = '查询中…';
  try {
    const result = await get('/api/v1/cluster/shard-owner?instanceId=' + id);
    box.innerHTML = `<div class="owner-result-grid">
      <div><span>ownerNodeId</span><strong>node ${result.ownerNodeId}</strong></div>
      <div><span>shardKey</span><strong>${result.shardKey}</strong></div>
      <div><span>本节点</span><strong>node ${result.localNodeId}</strong></div>
      <div><span>结论</span><strong class="${result.local ? 'text-ok' : 'text-warn'}">${result.local ? '本节点处理' : `需转发到 node ${result.ownerNodeId}`}</strong></div>
    </div>`;
  } catch (error) {
    box.className = 'result-box danger';
    box.textContent = error.message;
  }
}

async function withdrawInstance(view) {
  const id = view.querySelector('#owner-instance').value.trim();
  if (!id) { toast('请输入实例 ID', 'error'); return; }
  const ok = await confirmDialog('撤回实例？', `实例 ${id} 会进入 CANCELED，所有待办作废，操作不可自动恢复。`, { confirmText: '确认撤回', danger: true });
  if (!ok) return;
  try {
    await post('/api/v1/instances/' + id + '/withdraw', { commandId: 'admin-withdraw-' + Date.now() });
    success('实例已撤回');
  } catch (error) { fail(error); }
}

async function refreshFeed(view) {
  try {
    const feed = await get('/api/v1/tasks/pending-feed?limit=1');
    const card = view.querySelector('.stat-card:nth-child(4) strong');
    if (card) card.textContent = feed?.size ?? 0;
    toast(`本地待办索引 ${feed?.size ?? 0} 条`);
  } catch (error) { fail(error); }
}

async function clearFeed(view) {
  const ok = await confirmDialog('清空本地待办索引？', '只清理本节点内存待办流，不影响数据库任务；短时间待办列表可能回源 DB。', { confirmText: '清空索引', danger: true });
  if (!ok) return;
  try {
    await del('/api/v1/tasks/pending-feed');
    success('本地待办索引已清空');
    await refreshFeed(view);
  } catch (error) { fail(error); }
}

async function loadIntents(view) {
  const status = view.querySelector('#intent-status').value;
  const instanceId = view.querySelector('#intent-instance').value.trim();
  const q = new URLSearchParams();
  if (status !== '') q.set('status', status);
  if (instanceId) q.set('instanceId', instanceId);
  try {
    const intents = await get('/api/v1/admin/activation-intents?' + q.toString());
    view.querySelector('#intent-table').innerHTML = renderIntentTable(intents);
    view.querySelectorAll('[data-intent-retry]').forEach((el) => el.addEventListener('click', () => retryIntent(el.dataset.intentRetry, view)));
    view.querySelectorAll('[data-intent-instance]').forEach((el) => el.addEventListener('click', () => navigate('instances', { instanceId: el.dataset.intentInstance })));
  } catch (error) { fail(error); }
}

async function retryIntent(id, view) {
  try {
    await post('/api/v1/admin/activation-intents/' + id + '/retry', {});
    success('已重置为 PENDING 并触发续跑');
    await loadIntents(view);
  } catch (error) { fail(error); }
}
