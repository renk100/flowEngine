/** 极简 hash 路由：视图注册、页面切换、设计器离开保护。 */
import { state } from './store.js';
import { spinner } from './ui.js';

const routes = new Map();
let currentCleanup = null;
let rendering = false;
let currentRoute = null;

export function register(route, render) {
  routes.set(route, render);
}

export function parseHash() {
  const hash = (location.hash || '#/overview').replace(/^#\/?/, '');
  const [routePart, queryPart = ''] = hash.split('?');
  const route = routePart || 'overview';
  const params = {};
  new URLSearchParams(queryPart).forEach((value, key) => { params[key] = value; });
  return { route, params };
}

export function buildHash(route, params = {}) {
  const search = new URLSearchParams();
  Object.entries(params || {}).forEach(([key, value]) => {
    if (value !== undefined && value !== null && value !== '') search.set(key, value);
  });
  const query = search.toString();
  return `#/${route}${query ? `?${query}` : ''}`;
}

export async function navigate(route, params = {}, { replace = false } = {}) {
  if (!routes.has(route)) route = 'overview';
  if (state.route === 'designer' && route !== 'designer' && state.beforeLeave) {
    const leave = await state.beforeLeave();
    if (leave === false) return false;
  }
  const hash = buildHash(route, params);
  if (location.hash === hash) {
    await renderRoute(route, params);
    return true;
  }
  if (replace) {
    history.replaceState(null, '', hash);
    await renderRoute(route, params);
  } else {
    location.hash = hash;
  }
  return true;
}

export async function renderRoute(route = parseHash().route, params = parseHash().params) {
  if (rendering) return;
  const view = document.getElementById('view');
  if (!view) return;
  rendering = true;
  try {
    document.querySelectorAll('.modal-backdrop, .drawer-backdrop').forEach((el) => el.remove());
    state.beforeLeave = null;
    if (currentCleanup) {
      try { await currentCleanup(); } catch (error) { console.warn('view cleanup failed', error); }
      currentCleanup = null;
    }
    currentRoute = route;
    state.route = route;
    document.body.dataset.route = route;
    document.querySelectorAll('.nav-item').forEach((item) => {
      item.classList.toggle('active', item.dataset.route === route);
    });
    view.innerHTML = spinner();
    view.scrollTop = 0;
    state.refresh = null;
    const renderer = routes.get(route) || routes.get('overview');
    currentCleanup = await renderer(params) || null;
    if (!state.refresh) {
      state.refresh = async () => {
        if (state.route === route) await renderRoute(route, parseHash().params);
      };
    }
  } catch (error) {
    console.error(error);
    view.innerHTML = `<div class="error-state"><strong>页面加载失败</strong><p>${String(error?.message || error)}</p>
      <button class="btn primary" onclick="location.reload()">重新加载</button></div>`;
  } finally {
    rendering = false;
  }
}

export function startRouter() {
  if (!location.hash) history.replaceState(null, '', '#/overview');
  window.addEventListener('hashchange', () => {
    const previous = currentRoute;
    const { route, params } = parseHash();
    if (previous === 'designer' && route !== 'designer' && state.beforeLeave) {
      const leave = state.beforeLeave();
      if (leave === false) {
        history.replaceState(null, '', buildHash(previous, {}));
        return;
      }
    }
    renderRoute(route, params);
  });
  const { route, params } = parseHash();
  renderRoute(route, params);
}

export function current() {
  return currentRoute;
}
