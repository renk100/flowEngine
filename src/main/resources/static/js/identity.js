/**
 * 身份接缝模块：统一封装当前登录用户与租户。
 *
 * 当前阶段不另建登录体系，默认从 localStorage 读取并透传 X-Operator-Id / X-Tenant-Id；
 * 后续接入 SSO / JWT / 网关会话时，只需替换本模块的读写实现即可，业务页面零改动。
 */
const USER_KEY = 'flow.operatorId';
const TENANT_KEY = 'flow.tenantId';
const listeners = new Set();

export function getCurrentUserId() {
  const raw = localStorage.getItem(USER_KEY);
  const value = raw === null ? '88' : raw.trim();
  return value === '' ? null : Number(value);
}

export function setCurrentUserId(value) {
  const clean = String(value ?? '').trim();
  if (!clean) {
    localStorage.removeItem(USER_KEY);
    notify();
    return;
  }
  if (!/^\d+$/.test(clean) || Number(clean) <= 0) {
    throw new Error('用户 ID 必须是正整数');
  }
  localStorage.setItem(USER_KEY, clean);
  notify();
}

export function getCurrentTenantId() {
  return localStorage.getItem(TENANT_KEY) || 'legacy';
}

export function setCurrentTenantId(value) {
  const clean = String(value ?? '').trim();
  if (!/^[A-Za-z0-9_-]{1,64}$/.test(clean)) {
    throw new Error('租户标识仅支持字母、数字、下划线和连字符，长度不超过 64');
  }
  localStorage.setItem(TENANT_KEY, clean);
  notify();
}

export function getCurrentIdentity() {
  return {
    userId: getCurrentUserId(),
    tenantId: getCurrentTenantId(),
  };
}

export function onIdentityChange(listener) {
  if (typeof listener !== 'function') return () => {};
  listeners.add(listener);
  return () => listeners.delete(listener);
}

function notify() {
  const snapshot = getCurrentIdentity();
  listeners.forEach((fn) => {
    try { fn(snapshot); } catch (err) { console.warn('identity listener failed', err); }
  });
}
