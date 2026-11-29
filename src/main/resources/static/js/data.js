/** 共享数据访问：流程定义列表/详情缓存，避免各视图重复请求。 */
import { get } from './api.js';
import { state, safeJsonParse } from './store.js';

let defsLoadedAt = 0;
const detailCache = new Map();

export async function loadDefinitions(force = false) {
  if (!force && state.defs.length && Date.now() - defsLoadedAt < 15000) return state.defs;
  state.defs = await get('/api/v1/definitions');
  defsLoadedAt = Date.now();
  return state.defs;
}

export async function loadDefinition(id, force = false) {
  if (!id) return null;
  const key = String(id);
  if (!force && detailCache.has(key)) return detailCache.get(key);
  const view = await get('/api/v1/definitions/' + id);
  const doc = safeJsonParse(view.definitionJson || '{}', {});
  const result = { ...view, doc };
  detailCache.set(key, result);
  return result;
}

export function invalidateDefinition(id) {
  if (id) detailCache.delete(String(id));
  defsLoadedAt = 0;
}

export function definitionLabel(def) {
  if (!def) return '未选择流程';
  return `${def.name || def.keyName} · v${def.version}`;
}

export function findDefinition(id) {
  return state.defs.find((item) => String(item.id) === String(id)) || null;
}

/** 找出某流程定义的最新启用版本；用于“启动实例”默认版本。 */
export function latestVersion(keyName) {
  const versions = state.defs.filter((d) => d.keyName === keyName && Number(d.status) !== 0);
  return versions.sort((a, b) => Number(b.version) - Number(a.version))[0] || null;
}
