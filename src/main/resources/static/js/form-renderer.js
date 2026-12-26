/**
 * 通用动态表单渲染器（供用户端 portal.html 发起/审批与管理端 tasks.js 抽屉复用）。
 *
 * 支持 15 种字段类型：TEXT / TEXTAREA / NUMBER / CURRENCY / DATE / DATETIME /
 * RADIO / CHECKBOX / SELECT / SWITCH / USER / SUB_TABLE (≤20行) /
 * ATTACHMENT (仅 URL/路径引用，单文件 ≤5MB，每字段 ≤5个，无文件上传) /
 * COMPUTED (前端试算预览，以服务端为准) / VARIABLE_VIEW (只读透视)。
 *
 * 接口契约：mountFormRenderer(container, formView, { readOnly }) -> { validate(isReject), getPatch(), getAllValues() }
 */
import { esc } from './store.js';

const MAX_SUB_ROWS = 20;
const MAX_ATTACH_FILES = 5;
const MAX_ATTACH_BYTES = 5 * 1024 * 1024;

export function mountFormRenderer(container, formView, options = {}) {
  const fields = formView?.schema?.fields || [];
  const perms = formView?.permissions || {};
  const initialData = JSON.parse(JSON.stringify(formView?.data || {}));
  const working = JSON.parse(JSON.stringify(initialData));
  const dirtyKeys = new Set();
  const forceReadOnly = Boolean(options.readOnly);
  const validateOnReject = Boolean(formView?.validateOnReject);

  function accessOf(field) {
    if (forceReadOnly || field.type === 'COMPUTED' || field.type === 'VARIABLE_VIEW') return 'READONLY';
    return perms[field.key]?.access || 'EDITABLE';
  }

  function isRequired(field) {
    if (accessOf(field) !== 'EDITABLE') return false;
    return perms[field.key]?.required ?? Boolean(field.required);
  }

  function isPendingBackfill(field) {
    return Boolean(perms[field.key]?.pendingBackfill);
  }

  function isVisible(field) {
    if (!field.visibleWhen || !String(field.visibleWhen).trim()) return true;
    try {
      const expr = String(field.visibleWhen).trim();
      const keys = Object.keys(working);
      const vals = keys.map((k) => working[k]);
      const jsExpr = expr
        .replace(/\band\b/gi, '&&')
        .replace(/\bor\b/gi, '||')
        .replace(/\bnot\b/gi, '!');
      // eslint-disable-next-line no-new-func
      const fn = new Function(...keys, `try { return Boolean(${jsExpr}); } catch { return true; }`);
      return Boolean(fn(...vals));
    } catch {
      return true;
    }
  }

  function render() {
    if (!fields.length) {
      container.innerHTML = '<p class="muted small-text">当前表单没有可显示字段。</p>';
      return;
    }
    container.innerHTML = `<div class="dyn-form-grid">${fields.map((f) => {
      if (!isVisible(f)) return '';
      const ro = accessOf(f) !== 'EDITABLE';
      const req = isRequired(f);
      const backfill = isPendingBackfill(f);
      const val = working[f.key];
      const span = f.spanFull || ['TEXTAREA', 'SUB_TABLE', 'ATTACHMENT'].includes(f.type) ? 'full' : '';
      return `<div class="dyn-form-field ${span}" data-field-key="${esc(f.key)}">
        <label>${esc(f.label)}${req ? '<span class="req">*</span>' : ''}${backfill ? ' <span class="pill warn">待补录</span>' : ''}${f.type === 'COMPUTED' ? ' <span class="muted small-text">(自动计算)</span>' : ''}${f.type === 'VARIABLE_VIEW' ? ' <span class="muted small-text">(流程变量)</span>' : ''}</label>
        ${renderControl(f, val, ro)}
      </div>`;
    }).join('')}</div>`;
    bindEvents();
  }

  function renderControl(f, val, ro) {
    const dis = ro ? 'disabled' : '';
    const rAttr = ro ? 'readonly' : '';
    const strVal = val === null || val === undefined ? '' : String(val);

    switch (f.type) {
      case 'TEXTAREA':
        return `<textarea data-input="${esc(f.key)}" rows="3" placeholder="${esc(f.placeholder || '')}" ${rAttr}>${esc(strVal)}</textarea>`;
      case 'NUMBER':
      case 'CURRENCY':
      case 'USER':
        return `<input type="number" step="${f.type === 'CURRENCY' ? '0.01' : 'any'}" data-input="${esc(f.key)}" value="${esc(strVal)}" placeholder="${esc(f.placeholder || '')}" ${rAttr}>`;
      case 'DATE':
        return `<input type="date" data-input="${esc(f.key)}" value="${esc(strVal)}" ${rAttr}>`;
      case 'DATETIME':
        return `<input type="datetime-local" data-input="${esc(f.key)}" value="${esc(strVal)}" ${rAttr}>`;
      case 'SWITCH':
        return `<label class="check-inline"><input type="checkbox" data-switch="${esc(f.key)}" ${val ? 'checked' : ''} ${dis}><span>${val ? '是' : '否'}</span></label>`;
      case 'SELECT':
        return `<select data-input="${esc(f.key)}" ${dis}>
          <option value="">请选择</option>
          ${(f.options || []).map((o) => `<option value="${esc(o.value)}" ${String(o.value) === strVal ? 'selected' : ''}>${esc(o.label)}</option>`).join('')}
        </select>`;
      case 'RADIO':
        return `<div class="row gap">${(f.options || []).map((o) => `
          <label class="check-inline"><input type="radio" name="rf_${esc(f.key)}" data-radio="${esc(f.key)}" value="${esc(o.value)}" ${String(o.value) === strVal ? 'checked' : ''} ${dis}><span>${esc(o.label)}</span></label>`).join('')}</div>`;
      case 'CHECKBOX': {
        const arr = Array.isArray(val) ? val.map(String) : [];
        return `<div class="row gap">${(f.options || []).map((o) => `
          <label class="check-inline"><input type="checkbox" data-chk="${esc(f.key)}" value="${esc(o.value)}" ${arr.includes(String(o.value)) ? 'checked' : ''} ${dis}><span>${esc(o.label)}</span></label>`).join('')}</div>`;
      }
      case 'COMPUTED':
        return `<input type="text" readonly value="${esc(strVal)}" placeholder="提交后由服务端精确计算">`;
      case 'VARIABLE_VIEW':
        return `<input type="text" readonly value="${esc(typeof val === 'object' && val !== null ? JSON.stringify(val) : strVal)}">`;
      case 'SUB_TABLE':
        return renderSubTable(f, Array.isArray(val) ? val : [], ro);
      case 'ATTACHMENT':
        return renderAttachments(f, Array.isArray(val) ? val : [], ro);
      default:
        return `<input type="text" data-input="${esc(f.key)}" value="${esc(strVal)}" placeholder="${esc(f.placeholder || '')}" ${rAttr}>`;
    }
  }

  function renderSubTable(f, rows, ro) {
    const cols = f.columns || [];
    const maxRows = Math.min(MAX_SUB_ROWS, Number(f.maxRows) || MAX_SUB_ROWS);
    return `
      <div class="subtable-wrap">
        <table>
          <thead><tr>${cols.map((c) => `<th>${esc(c.label)}${c.required ? '<span class="req">*</span>' : ''}</th>`).join('')}${ro ? '' : '<th style="width:48px;">删</th>'}</tr></thead>
          <tbody>${rows.length ? rows.map((row, rIdx) => `<tr>
            ${cols.map((c) => `<td><input type="${['NUMBER', 'CURRENCY'].includes(c.type) ? 'number' : 'text'}" step="${c.type === 'CURRENCY' ? '0.01' : 'any'}"
              data-sub-key="${esc(f.key)}" data-sub-row="${rIdx}" data-sub-col="${esc(c.key)}"
              value="${esc(row?.[c.key] ?? '')}" ${ro ? 'readonly' : ''}></td>`).join('')}
            ${ro ? '' : `<td><button type="button" class="btn ghost small" data-sub-del="${esc(f.key)}" data-sub-row="${rIdx}">×</button></td>`}
          </tr>`).join('') : `<tr><td colspan="${cols.length + (ro ? 0 : 1)}" class="muted small-text">暂无明细</td></tr>`}</tbody>
        </table>
      </div>
      ${ro ? '' : `<div class="row gap" style="margin-top:6px;">
        <button type="button" class="btn ghost small" data-sub-add="${esc(f.key)}" ${rows.length >= maxRows ? 'disabled' : ''}>+ 添加明细（${rows.length}/${maxRows}）</button>
      </div>`}`;
  }

  function renderAttachments(f, items, ro) {
    const maxFiles = Math.min(MAX_ATTACH_FILES, Number(f.maxFiles) || MAX_ATTACH_FILES);
    const maxBytes = Math.min(MAX_ATTACH_BYTES, Number(f.maxSizeBytes) || MAX_ATTACH_BYTES);
    return `
      <div class="attach-list">
        ${items.length ? items.map((item, i) => `
          <div class="attach-row">
            <input type="text" placeholder="文件名" data-att-key="${esc(f.key)}" data-att-idx="${i}" data-att-prop="name" value="${esc(item?.name || '')}" ${ro ? 'readonly' : ''}>
            <input type="text" placeholder="URL 或文件中心路径" data-att-key="${esc(f.key)}" data-att-idx="${i}" data-att-prop="url" value="${esc(item?.url || item?.path || '')}" ${ro ? 'readonly' : ''}>
            <input type="number" placeholder="字节 ≤${Math.round(maxBytes / 1024 / 1024)}MB" data-att-key="${esc(f.key)}" data-att-idx="${i}" data-att-prop="sizeBytes" value="${esc(item?.sizeBytes ?? 0)}" ${ro ? 'readonly' : ''}>
            ${ro ? '' : `<button type="button" class="btn ghost small" data-att-del="${esc(f.key)}" data-att-idx="${i}">×</button>`}
          </div>`).join('') : '<span class="muted small-text">暂无附件引用</span>'}
      </div>
      ${ro ? '' : `<div class="row gap" style="margin-top:6px;">
        <button type="button" class="btn ghost small" data-att-add="${esc(f.key)}" ${items.length >= maxFiles ? 'disabled' : ''}>+ 添加附件链接（${items.length}/${maxFiles}，单文件 ≤5MB）</button>
      </div>`}`;
  }

  function markChanged(key, value) {
    working[key] = value;
    dirtyKeys.add(key);
  }

  function bindEvents() {
    container.querySelectorAll('[data-input]').forEach((el) => {
      el.addEventListener('change', () => {
        const key = el.dataset.input;
        const field = fields.find((f) => f.key === key);
        let value = el.value;
        if (field && ['NUMBER', 'CURRENCY', 'USER'].includes(field.type)) {
          value = value === '' ? null : Number(value);
        }
        markChanged(key, value);
        if (fields.some((f) => f.visibleWhen)) render();
      });
    });
    container.querySelectorAll('[data-switch]').forEach((el) => {
      el.addEventListener('change', () => {
        markChanged(el.dataset.switch, el.checked);
        render();
      });
    });
    container.querySelectorAll('[data-radio]').forEach((el) => {
      el.addEventListener('change', () => {
        if (el.checked) {
          markChanged(el.dataset.radio, el.value);
          if (fields.some((f) => f.visibleWhen)) render();
        }
      });
    });
    container.querySelectorAll('[data-chk]').forEach((el) => {
      el.addEventListener('change', () => {
        const key = el.dataset.chk;
        const checked = [...container.querySelectorAll(`[data-chk="${key}"]:checked`)].map((x) => x.value);
        markChanged(key, checked);
      });
    });
    container.querySelectorAll('[data-sub-add]').forEach((btn) => {
      btn.addEventListener('click', () => {
        const key = btn.dataset.subAdd;
        const field = fields.find((f) => f.key === key);
        const list = Array.isArray(working[key]) ? [...working[key]] : [];
        const maxRows = Math.min(MAX_SUB_ROWS, Number(field?.maxRows) || MAX_SUB_ROWS);
        if (list.length >= maxRows) return;
        const row = {};
        (field?.columns || []).forEach((c) => { row[c.key] = c.defaultValue ?? null; });
        list.push(row);
        markChanged(key, list);
        render();
      });
    });
    container.querySelectorAll('[data-sub-del]').forEach((btn) => {
      btn.addEventListener('click', () => {
        const key = btn.dataset.subDel;
        const idx = Number(btn.dataset.subRow);
        const list = Array.isArray(working[key]) ? [...working[key]] : [];
        list.splice(idx, 1);
        markChanged(key, list);
        render();
      });
    });
    container.querySelectorAll('[data-sub-key]').forEach((el) => {
      el.addEventListener('change', () => {
        const key = el.dataset.subKey;
        const rIdx = Number(el.dataset.subRow);
        const cKey = el.dataset.subCol;
        const list = Array.isArray(working[key]) ? [...working[key]] : [];
        if (!list[rIdx]) list[rIdx] = {};
        const v = el.type === 'number' ? (el.value === '' ? null : Number(el.value)) : el.value;
        list[rIdx] = { ...list[rIdx], [cKey]: v };
        markChanged(key, list);
      });
    });
    container.querySelectorAll('[data-att-add]').forEach((btn) => {
      btn.addEventListener('click', () => {
        const key = btn.dataset.attAdd;
        const list = Array.isArray(working[key]) ? [...working[key]] : [];
        list.push({ name: '', url: '', sizeBytes: 0 });
        markChanged(key, list);
        render();
      });
    });
    container.querySelectorAll('[data-att-del]').forEach((btn) => {
      btn.addEventListener('click', () => {
        const key = btn.dataset.attDel;
        const idx = Number(btn.dataset.attIdx);
        const list = Array.isArray(working[key]) ? [...working[key]] : [];
        list.splice(idx, 1);
        markChanged(key, list);
        render();
      });
    });
    container.querySelectorAll('[data-att-key]').forEach((el) => {
      el.addEventListener('change', () => {
        const key = el.dataset.attKey;
        const idx = Number(el.dataset.attIdx);
        const prop = el.dataset.attProp;
        const list = Array.isArray(working[key]) ? [...working[key]] : [];
        if (!list[idx]) list[idx] = { name: '', url: '', sizeBytes: 0 };
        const v = prop === 'sizeBytes' ? Number(el.value || 0) : el.value.trim();
        list[idx] = { ...list[idx], [prop]: v };
        markChanged(key, list);
      });
    });
  }

  render();

  return {
    validate(isReject = false) {
      if (isReject && !validateOnReject) return { valid: true };
      for (const f of fields) {
        if (!isVisible(f) || !isRequired(f)) continue;
        const v = working[f.key];
        const empty = v === null || v === undefined
          || (typeof v === 'string' && v.trim() === '')
          || (Array.isArray(v) && v.length === 0);
        if (empty) {
          return { valid: false, message: `请填写必填字段：${f.label}` };
        }
      }
      for (const f of fields) {
        if (f.type !== 'ATTACHMENT' || !Array.isArray(working[f.key])) continue;
        const maxBytes = Math.min(MAX_ATTACH_BYTES, Number(f.maxSizeBytes) || MAX_ATTACH_BYTES);
        for (const item of working[f.key]) {
          if (!item?.url && !item?.path) {
            return { valid: false, message: `附件【${f.label}】需要填写 URL 或文件中心路径` };
          }
          if (Number(item.sizeBytes || 0) > maxBytes) {
            return { valid: false, message: `附件【${f.label}】单文件大小不能超过 5MB` };
          }
        }
      }
      return { valid: true };
    },
    getPatch() {
      const patch = {};
      dirtyKeys.forEach((k) => {
        const f = fields.find((x) => x.key === k);
        if (f && accessOf(f) === 'EDITABLE') {
          patch[k] = working[k];
        }
      });
      return patch;
    },
    getAllValues() {
      const out = {};
      fields.forEach((f) => {
        if (f.type === 'COMPUTED' || f.type === 'VARIABLE_VIEW') return;
        if (working[f.key] !== undefined) out[f.key] = working[f.key];
      });
      return out;
    },
  };
}
