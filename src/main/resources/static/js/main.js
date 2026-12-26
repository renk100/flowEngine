/** 控制台入口：导航、主题、身份头、全局搜索与 hash 路由装配。 */
import { get, setOperatorId, getOperatorId, toast, success, fail } from './api.js';
import { state } from './store.js';
import { icon, setPage, copyText } from './ui.js';
import { register, startRouter, navigate } from './router.js';
import * as Overview from './overview.js';
import * as Definitions from './definitions.js';
import * as Forms from './forms.js';
import * as Designer from './designer.js';
import * as Instances from './instances.js';
import * as Tasks from './tasks.js';
import * as Delegations from './delegations.js';
import * as Records from './records.js';
import * as Admin from './admin.js';

register('overview', Overview.render);
register('definitions', Definitions.render);
register('forms', Forms.render);
register('designer', Designer.render);
register('instances', Instances.render);
register('tasks', Tasks.render);
register('delegations', Delegations.render);
register('records', Records.render);
register('admin', Admin.render);

function injectIcons() {
  document.querySelectorAll('[data-icon]').forEach((el) => {
    el.innerHTML = icon(el.dataset.icon);
  });
}

function applyTheme(theme) {
  document.documentElement.dataset.theme = theme;
  localStorage.setItem('flow.theme', theme);
  const button = document.getElementById('btn-theme');
  if (button) button.innerHTML = icon(theme === 'dark' ? 'sun' : 'moon');
}

function initTheme() {
  const saved = localStorage.getItem('flow.theme');
  const preferred = window.matchMedia?.('(prefers-color-scheme: dark)').matches ? 'dark' : 'light';
  applyTheme(saved || preferred);
  document.getElementById('btn-theme')?.addEventListener('click', () => {
    applyTheme(document.documentElement.dataset.theme === 'dark' ? 'light' : 'dark');
  });
}

function initNavigation() {
  document.getElementById('nav')?.addEventListener('click', async (event) => {
    const item = event.target.closest('[data-route]');
    if (!item) return;
    if (item.dataset.route === 'designer' && state.route === 'designer' && state.beforeLeave) {
      const leave = await state.beforeLeave();
      if (leave === false) return;
    }
    document.getElementById('sidebar')?.classList.remove('open');
    await navigate(item.dataset.route);
  });
  document.getElementById('btn-new-flow')?.addEventListener('click', async () => {
    if (state.route === 'designer' && state.beforeLeave) {
      const leave = await state.beforeLeave();
      if (leave === false) return;
    }
    document.getElementById('sidebar')?.classList.remove('open');
    await navigate('designer');
  });
  document.getElementById('menu-toggle')?.addEventListener('click', () => {
    document.getElementById('sidebar')?.classList.toggle('open');
  });
  document.querySelector('.app-main')?.addEventListener('click', (event) => {
    if (event.target.closest('#menu-toggle')) return;
    document.getElementById('sidebar')?.classList.remove('open');
  });
}

function initSearch() {
  const input = document.getElementById('global-search');
  input?.addEventListener('keydown', async (event) => {
    if (event.key !== 'Enter') return;
    const value = input.value.trim();
    if (!value) return;
    if (/^\d{6,}$/.test(value)) await navigate('records', { instanceId: value });
    else await navigate('definitions', { q: value });
    input.blur();
  });
  document.addEventListener('keydown', (event) => {
    if (event.key === '/' && !['INPUT', 'TEXTAREA', 'SELECT'].includes(event.target.tagName)) {
      event.preventDefault();
      input?.focus();
    }
  });
}

function initOperator() {
  const input = document.getElementById('operator-id');
  const current = getOperatorId();
  if (input && current !== null) input.value = current;
  input?.addEventListener('change', () => {
    setOperatorId(input.value);
    const next = getOperatorId();
    input.value = next ?? '';
    toast(next ? `操作人已切换为 ${next}（请求头 X-Operator-Id）` : '操作人已清空，写操作可能被权限策略拒绝');
  });
}

async function loadIdentity() {
  try {
    const identity = await get('/api/v1/cluster/identity');
    state.nodeId = identity.nodeId;
    const badge = document.getElementById('node-badge');
    if (badge) badge.textContent = `node ${identity.nodeId}/${identity.nodeCount}`;
  } catch {
    const badge = document.getElementById('node-badge');
    if (badge) badge.textContent = 'node 单机';
  }
}

function initRefresh() {
  document.getElementById('btn-refresh')?.addEventListener('click', async (event) => {
    const button = event.currentTarget;
    button.classList.add('spinning');
    try {
      if (state.refresh) await state.refresh();
      else await navigate(state.route, {}, { replace: true });
    } catch (error) {
      fail(error);
    } finally {
      setTimeout(() => button.classList.remove('spinning'), 350);
    }
  });
}

function initGlobalErrors() {
  window.addEventListener('unhandledrejection', (event) => {
    if (event.reason?.message) toast(event.reason.message, 'error');
  });
}

function initCopyDelegation() {
  document.addEventListener('click', async (event) => {
    const btn = event.target.closest('[data-copy]');
    if (!btn) return;
    event.preventDefault();
    event.stopPropagation();
    const value = btn.dataset.copy ?? '';
    if (!value) return;
    await copyText(value);
    success(`已复制：${value}`);
  });
}

async function bootstrap() {
  injectIcons();
  initTheme();
  initNavigation();
  initSearch();
  initOperator();
  initRefresh();
  initGlobalErrors();
  initCopyDelegation();
  await loadIdentity();
  setPage('总览', '流程定义、实例与待办任务一屏掌握');
  window.Flow = { navigate, state };
  startRouter();
}

bootstrap().catch(fail);
