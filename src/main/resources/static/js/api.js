/**
 * API 客户端：无损解析 Snowflake ID、统一身份头、统一错误与轻提示。
 *
 * 后端 ID 超过 JS 安全整数，直接在 JSON.parse 后会静默舍入；这里在解析前把
 * 字符串外的 16 位以上数字字面量转成字符串，保证按 ID 操作不丢精度。
 */
import { state } from './store.js';
import {
  getCurrentUserId,
  setCurrentUserId,
  getCurrentTenantId,
  setCurrentTenantId,
} from './identity.js';

const API_BASE = '';
const DEFAULT_TIMEOUT = 30000;

export function losslessParse(text) {
  let out = '';
  let inStr = false;
  let esc = false;
  for (let i = 0; i < text.length; i++) {
    const c = text[i];
    if (inStr) {
      out += c;
      if (esc) esc = false;
      else if (c === '\\') esc = true;
      else if (c === '"') inStr = false;
      continue;
    }
    if (c === '"') {
      inStr = true;
      out += c;
      continue;
    }
    if (/[-\d]/.test(c)) {
      let j = i;
      if (text[j] === '-') j++;
      while (j < text.length && /\d/.test(text[j])) j++;
      const token = text.slice(i, j);
      if (token.replace('-', '').length >= 16) {
        out += `"${token}"`;
        i = j - 1;
        continue;
      }
      out += token;
      i = j - 1;
      continue;
    }
    out += c;
  }
  return JSON.parse(out);
}

export function getOperatorId() {
  const value = getCurrentUserId();
  if (value !== null && value !== undefined) return value;
  return state.operatorId ? Number(state.operatorId) : null;
}

export function setOperatorId(value) {
  const clean = String(value ?? '').trim();
  if (!clean) {
    setCurrentUserId('');
    state.operatorId = '';
    return;
  }
  setCurrentUserId(clean);
  state.operatorId = clean;
}

/**
 * 返回当前控制台租户。历史本地数据在迁移时归入 legacy，因此控制台首次打开默认访问 legacy；
 * 已接入认证网关的部署可在登录完成后调用 setTenantId 覆盖该值。
 */
export function getTenantId() {
  return getCurrentTenantId();
}

/** 方法说明：保存用户已选择或登录网关注入的租户，后续所有 API 请求统一携带该租户头。 */
export function setTenantId(value) {
  setCurrentTenantId(value);
}

/** 统一请求：成功返回 data；失败抛带 errorCode 的 Error。 */
export async function api(path, options = {}) {
  const controller = new AbortController();
  const timeout = options.timeout ?? DEFAULT_TIMEOUT;
  const timer = timeout > 0 ? setTimeout(() => controller.abort(), timeout) : null;
  const headers = { 'Content-Type': 'application/json', ...(options.headers || {}) };
  const operatorId = getOperatorId();
  if (operatorId !== null && operatorId !== undefined && operatorId !== '') {
    headers['X-Operator-Id'] = String(operatorId);
  }
  // 服务端租户过滤器 fail-closed；统一在唯一 fetch 边界注入，确保所有控制台接口都不会漏传。
  headers['X-Tenant-Id'] = getTenantId();
  try {
    const response = await fetch(API_BASE + path, {
      credentials: 'same-origin',
      cache: 'no-store',
      ...options,
      headers,
      signal: controller.signal,
    });
    const text = await response.text();
    let body;
    try {
      body = text ? losslessParse(text) : null;
    } catch {
      throw new Error(`HTTP ${response.status}：服务没有返回合法 JSON`);
    }
    if (!response.ok || body?.success === false) {
      const error = new Error(
        `HTTP ${response.status}${body?.errorCode ? ` ${body.errorCode}` : ''}：`
        + (body?.errorMessage || body?.message || '请求失败'),
      );
      error.errorCode = body?.errorCode;
      error.retryable = body?.retryable;
      error.status = response.status;
      throw error;
    }
    return body?.data;
  } catch (error) {
    if (error.name === 'AbortError') {
      const timeoutError = new Error(`请求超时（${Math.round(timeout / 1000)}s）：${path}`);
      timeoutError.retryable = true;
      throw timeoutError;
    }
    throw error;
  } finally {
    if (timer) clearTimeout(timer);
  }
}

export const get = (path, options) => api(path, options);
export const post = (path, payload = {}, options = {}) => api(path, {
  ...options,
  method: 'POST',
  body: JSON.stringify(payload),
});
export const del = (path, options = {}) => api(path, { ...options, method: 'DELETE' });

let toastTimer = null;

/** 轻提示：3.5 秒自动消失；错误用红色强调。 */
export function toast(message, type = 'info') {
  const el = document.getElementById('toast');
  if (!el) return;
  el.textContent = String(message ?? '');
  el.className = `toast show ${type}`;
  clearTimeout(toastTimer);
  toastTimer = setTimeout(() => { el.className = 'toast'; }, 3800);
}

export function success(message) {
  toast(message, 'success');
}

export function fail(error) {
  console.error(error);
  toast(error?.message || String(error), 'error');
}

/** 空安全请求：失败时返回 fallback，用于详情页可降级的附属查询。 */
export async function safeGet(path, fallback = null) {
  try {
    return await get(path);
  } catch {
    return fallback;
  }
}

export const getTaskActionContext = (taskId) => safeGet(`/api/v1/tasks/${taskId}/action-context`, null);
export const resubmitTask = (taskId, body) => post(`/api/v1/tasks/${taskId}/resubmit`, body);
export const batchApproveTasks = (body) => post('/api/v1/tasks/batch-approve', body);
export const batchRejectTasks = (body) => post('/api/v1/tasks/batch-reject', body);
export const getMySummary = () => get('/api/v1/my/summary');
export const getMyTasks = (params = {}) => {
  const q = new URLSearchParams();
  Object.entries(params).forEach(([k, v]) => {
    if (v !== undefined && v !== null && v !== '') q.set(k, String(v));
  });
  return get('/api/v1/my/tasks?' + q.toString());
};
export const getMyWorkItems = (params = {}) => {
  const q = new URLSearchParams();
  Object.entries(params).forEach(([k, v]) => {
    if (v !== undefined && v !== null && v !== '') q.set(k, String(v));
  });
  return get('/api/v1/my/work-items?' + q.toString());
};
export const markMyTaskRead = (taskId) => post(`/api/v1/my/tasks/${taskId}/read`, {});
export const markAllMyTasksRead = (taskIds) => post('/api/v1/my/tasks/read-all', taskIds ? { taskIds } : {});
