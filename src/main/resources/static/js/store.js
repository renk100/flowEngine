/** 全局状态与通用格式化工具。无框架、无构建，所有视图共享一份最小状态。 */
import { TYPE_META } from './graph.js';

export const state = {
  route: 'overview',
  defs: [],
  currentDef: null,
  design: null,
  instance: null,
  instanceId: null,
  task: null,
  operatorId: localStorage.getItem('flow.operatorId') || '88',
  nodeId: null,
  refresh: null,
};

export const TASK_STATUS_NAME = ['待办', '已通过', '已驳回', '已转办', '已取消', '超时处理'];
export const TASK_STATUS_CLASS = ['todo', 'ok', 'bad', 'muted', 'muted', 'warn'];
export const INSTANCE_STATUS_CLASS = {
  RUNNING: 'running',
  COMPLETED: 'ok',
  CANCELED: 'muted',
  REJECTED: 'bad',
  TERMINATED: 'bad',
};

export const AUDIT_ACTION_META = {
  START: ['发起流程', 'ok'],
  APPROVE: ['审批通过', 'ok'],
  REJECT: ['审批驳回', 'bad'],
  RECALL: ['动作撤回', 'warn'],
  TRANSFER: ['任务转办', 'running'],
  ADD_SIGN: ['加签', 'running'],
  REJECT_TO_NODE: ['退回节点', 'warn'],
  RESUBMIT: ['重新提交', 'running'],
  JUMP_TO_NODE: ['人工跳审', 'warn'],
  WITHDRAW: ['撤回实例', 'bad'],
  SUB_PROCESS_RESUME: ['子流程回写', 'running'],
  INSTANCE_COMPLETED: ['流程完成', 'ok'],
  INSTANCE_REJECTED: ['流程驳回结束', 'bad'],
  INSTANCE_CANCELED: ['流程已取消', 'muted'],
  INSTANCE_TERMINATED: ['流程已终止', 'bad'],
  TIMEOUT_TRIGGER: ['超时触发', 'warn'],
  LATE_VOID: ['迟到作废', 'muted'],
  RECALL_CANCEL_CHILD: ['撤回取消子流程', 'warn'],
  RECALL_ROLLBACK_PARENT: ['子流程撤回回滚父流程', 'warn'],
  RECALL_COMPENSATE_CHILD: ['补偿恢复子流程', 'muted'],
  RECALL_COMPENSATE_PARENT: ['补偿还原父流程', 'muted'],
  SCRIPT_EXEC: ['脚本节点执行', 'running'],
  SERVICE_EXEC: ['服务任务执行', 'running'],
  TIMER_EXEC: ['定时节点执行', 'running'],
};

export function auditActionLabel(action) {
  return AUDIT_ACTION_META[action]?.[0] || action || '—';
}

export function auditActionTone(action) {
  return AUDIT_ACTION_META[action]?.[1] || 'muted';
}

export function auditActionPill(action) {
  return `<span class="pill ${auditActionTone(action)}">${esc(auditActionLabel(action))}</span>`;
}

export function typeMeta(type) {
  return TYPE_META[type] || TYPE_META.APPROVAL;
}

export function normalizeType(type) {
  return ({
    START_EVENT: 'START',
    END_EVENT: 'END',
    USER_TASK: 'APPROVAL',
    SUB_PROCESS: 'SUBPROCESS',
  })[type] || type || 'APPROVAL';
}

export function commandId(prefix) {
  return `${prefix}-${Date.now()}-${Math.random().toString(16).slice(2, 10)}`;
}

export function esc(value) {
  return String(value ?? '').replace(/[&<>"']/g,
    (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
}

export function fmtDate(value) {
  if (!value) return '—';
  const date = new Date(value);
  if (Number.isNaN(date.getTime())) return String(value);
  return date.toLocaleString('zh-CN', { hour12: false });
}

export function fmtShort(value) {
  if (!value) return '—';
  return String(value).length > 22 ? `${String(value).slice(0, 10)}…${String(value).slice(-6)}` : String(value);
}

export function relativeTime(value) {
  if (!value) return '—';
  const then = new Date(value).getTime();
  if (Number.isNaN(then)) return String(value);
  const seconds = Math.round((Date.now() - then) / 1000);
  if (seconds < 10) return '刚刚';
  if (seconds < 60) return `${seconds} 秒前`;
  if (seconds < 3600) return `${Math.floor(seconds / 60)} 分钟前`;
  if (seconds < 86400) return `${Math.floor(seconds / 3600)} 小时前`;
  return `${Math.floor(seconds / 86400)} 天前`;
}

export function safeJsonParse(text, fallback = null) {
  try {
    return JSON.parse(text);
  } catch {
    return fallback;
  }
}

export function prettyJson(value) {
  try {
    return JSON.stringify(typeof value === 'string' ? JSON.parse(value) : value, null, 2);
  } catch {
    return String(value ?? '');
  }
}

export function shortId(id) {
  const text = String(id ?? '');
  return text.length > 14 ? `${text.slice(0, 6)}…${text.slice(-6)}` : text;
}

export function statusPill(status, kind = 'instance') {
  const text = esc(status || 'UNKNOWN');
  if (kind === 'task') {
    const index = Number(status);
    return `<span class="pill ${TASK_STATUS_CLASS[index] || 'muted'}">${TASK_STATUS_NAME[index] || text}</span>`;
  }
  return `<span class="pill ${INSTANCE_STATUS_CLASS[status] || 'muted'}">${text}</span>`;
}

export function nodeLabel(nodeDefKey, nodeId, name) {
  if (name) return nodeDefKey ? `${name}（${nodeDefKey}）` : name;
  if (nodeDefKey) return nodeDefKey;
  return nodeId ? `节点 ${shortId(nodeId)}` : '—';
}

export function clamp(value, min, max) {
  return Math.min(max, Math.max(min, value));
}

export function deepClone(value) {
  return JSON.parse(JSON.stringify(value));
}
