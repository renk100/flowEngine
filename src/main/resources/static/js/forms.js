/**
 * 管理端表单建模工作室：表单版本列表 + 三栏可视化设计器（组件库 / 画布与实时预览 / 属性面板）。
 *
 * 约定：
 * - 发布后版本不可修改，迭代需派生 version+1 草稿。
 * - 子表最大行数硬上限 20；附件仅配置 URL/路径元数据（单文件 ≤ 5MB，每字段 ≤ 5 个，无文件上传）。
 * - 统一使用 ui.js 的 modal({ actions }) + m.dialog 契约。
 */
import { get, post, api, success, fail, toast } from './api.js';
import { setPage, modal, emptyState, icon } from './ui.js';
import { esc, fmtDate } from './store.js';

const FIELD_TYPES = [
  { type: 'TEXT', label: '单行文本' },
  { type: 'TEXTAREA', label: '多行文本' },
  { type: 'NUMBER', label: '数字' },
  { type: 'CURRENCY', label: '金额 (Decimal)' },
  { type: 'DATE', label: '日期' },
  { type: 'DATETIME', label: '日期时间' },
  { type: 'RADIO', label: '单选框' },
  { type: 'CHECKBOX', label: '多选框' },
  { type: 'SELECT', label: '下拉选择' },
  { type: 'SWITCH', label: '开关' },
  { type: 'USER', label: '用户 ID' },
  { type: 'SUB_TABLE', label: '明细子表 (≤20行)' },
  { type: 'ATTACHMENT', label: '附件引用 (URL≤5M)' },
  { type: 'COMPUTED', label: '计算字段 (FEEL)' },
  { type: 'VARIABLE_VIEW', label: '变量透视 (只读)' },
];

let forms = [];
let editing = null;
let selectedIdx = -1;
let canvasMode = 'EDIT';
let previewData = {};
let previewResult = null;

export async function render() {
  setPage('表单建模', '设计可版本化表单模型，支持计算字段、明细子表（≤20行）与附件 URL 引用');
  const view = document.getElementById('view');
  view.innerHTML = '<div class="loading"><span class="spinner"></span>加载表单模型…</div>';
  try {
    forms = (await get('/api/v1/forms')) || [];
    if (editing) {
      const fresh = forms.find((f) => String(f.id) === String(editing.id));
      if (fresh) editing = cloneForm(fresh);
      else editing = null;
    }
    renderView(view);
  } catch (err) {
    fail(err);
    view.innerHTML = emptyState('表单加载失败', err.message, '<button class="btn primary" id="forms-retry">重试</button>');
    view.querySelector('#forms-retry')?.addEventListener('click', () => render());
  }
  return null;
}

function cloneForm(f) {
  return {
    ...f,
    schema: { fields: JSON.parse(JSON.stringify(f?.schema?.fields || [])) },
  };
}

function renderView(view) {
  if (!editing) {
    renderList(view);
  } else {
    renderStudio(view);
  }
}

function renderList(view) {
  view.innerHTML = `
    <div class="page-stack">
      <section class="toolbar-card">
        <div class="toolbar-left"><strong>表单模型（${forms.length} 个版本）</strong><span class="muted small-text">已发布版本不可修改，如需调整请派生新草稿版本。</span></div>
        <div class="toolbar-actions">
          <button class="btn primary" id="btn-create-form">${icon('plus')}新建表单</button>
        </div>
      </section>
      <section class="card table-card">
        ${forms.length ? `<div class="table-wrap"><table class="data-table">
          <thead><tr><th>表单名称</th><th>formKey</th><th>版本</th><th>字段数</th><th>状态</th><th>更新时间</th><th class="actions-col">操作</th></tr></thead>
          <tbody>${forms.map((f) => `
            <tr>
              <td><strong>${esc(f.name)}</strong>${f.description ? `<div class="muted small-text">${esc(f.description)}</div>` : ''}</td>
              <td><code>${esc(f.formKey)}</code></td>
              <td>v${f.version}</td>
              <td>${(f.schema?.fields || []).length}</td>
              <td><span class="pill ${Number(f.status) === 1 ? 'ok' : ''}">${Number(f.status) === 1 ? '已发布' : '草稿'}</span></td>
              <td>${fmtDate(f.updatedAt || f.createdAt)}</td>
              <td class="actions-col">
                <div class="row-actions">
                  <button class="btn ghost small" data-action="edit" data-id="${esc(f.id)}">${Number(f.status) === 1 ? '查看' : '设计'}</button>
                  ${Number(f.status) === 0 ? `<button class="btn primary small" data-action="publish" data-id="${esc(f.id)}">发布</button>` : ''}
                  <button class="btn ghost small" data-action="new-ver" data-key="${esc(f.formKey)}">派生新版</button>
                </div>
              </td>
            </tr>`).join('')}
          </tbody>
        </table></div>` : emptyState('暂无表单模型', '点击“新建表单”创建第一个表单。')}
      </section>
    </div>`;

  view.querySelector('#btn-create-form')?.addEventListener('click', () => openCreateFormModal());
  view.querySelectorAll('[data-action="edit"]').forEach((btn) => {
    btn.addEventListener('click', () => {
      const target = forms.find((f) => String(f.id) === String(btn.dataset.id));
      if (!target) return;
      editing = cloneForm(target);
      selectedIdx = editing.schema.fields.length ? 0 : -1;
      canvasMode = 'EDIT';
      previewData = {};
      previewResult = null;
      renderView(view);
    });
  });
  view.querySelectorAll('[data-action="publish"]').forEach((btn) => {
    btn.addEventListener('click', async () => {
      try {
        await post(`/api/v1/forms/${btn.dataset.id}/publish`, {});
        success('表单已发布（发布后不可修改）');
        await render();
      } catch (err) {
        fail(err);
      }
    });
  });
  view.querySelectorAll('[data-action="new-ver"]').forEach((btn) => {
    btn.addEventListener('click', async () => {
      try {
        const created = await post(`/api/v1/forms/${encodeURIComponent(btn.dataset.key)}/versions`, {});
        success(`已派生草稿 v${created.version}`);
        editing = cloneForm(created);
        selectedIdx = editing.schema.fields.length ? 0 : -1;
        await render();
      } catch (err) {
        fail(err);
      }
    });
  });
}

function openCreateFormModal() {
  let m = null;
  m = modal({
    title: '新建表单模型',
    width: '520px',
    body: `
      <div class="form-grid">
        <label class="field span-2"><span>表单 Key</span><input id="nf-key" placeholder="如 expense_claim"></label>
        <label class="field span-2"><span>表单名称</span><input id="nf-name" placeholder="如 费用报销单"></label>
        <label class="field span-2"><span>描述（可选）</span><textarea id="nf-desc" rows="2"></textarea></label>
      </div>`,
    actions: [
      { label: '取消', className: 'btn ghost', onClick: () => true },
      {
        label: '创建草稿',
        className: 'btn primary',
        onClick: async () => {
          const formKey = m.dialog.querySelector('#nf-key').value.trim();
          const name = m.dialog.querySelector('#nf-name').value.trim();
          const description = m.dialog.querySelector('#nf-desc').value.trim();
          if (!formKey || !name) {
            toast('表单 Key 与名称不能为空', 'error');
            return false;
          }
          try {
            const created = await post('/api/v1/forms', {
              formKey, name, description, schema: { fields: [] },
            });
            success(`已创建草稿 ${created.formKey} v${created.version}`);
            editing = cloneForm(created);
            selectedIdx = -1;
            await render();
            return true;
          } catch (err) {
            fail(err);
            return false;
          }
        },
      },
    ],
  });
}

function renderStudio(view) {
  const readonly = Number(editing.status) === 1;
  const fields = editing.schema.fields;
  const sel = selectedIdx >= 0 && selectedIdx < fields.length ? fields[selectedIdx] : null;

  view.innerHTML = `
    <div class="page-stack">
      <section class="toolbar-card">
        <div class="row gap">
          <button class="btn ghost small" id="btn-back-forms">← 返回列表</button>
          <strong>${esc(editing.name)}</strong>
          <code>${esc(editing.formKey)} v${editing.version}</code>
          <span class="pill ${readonly ? 'ok' : ''}">${readonly ? '已发布（只读）' : '草稿编辑中'}</span>
        </div>
        <div class="row gap">
          <div class="segmented">
            <button type="button" class="seg-btn ${canvasMode === 'EDIT' ? 'active' : ''}" data-mode="EDIT">画布</button>
            <button type="button" class="seg-btn ${canvasMode === 'PREVIEW' ? 'active' : ''}" data-mode="PREVIEW">实时预览</button>
          </div>
          ${readonly ? `<button class="btn primary small" id="btn-derive-draft">派生新草稿版本</button>` : `
            <button class="btn ghost small" id="btn-save-draft">保存草稿</button>
            <button class="btn primary small" id="btn-publish-form">校验并发布</button>`}
        </div>
      </section>

      <div class="form-builder-grid">
        <aside class="form-palette">
          <h3>字段组件库</h3>
          <div class="form-palette-list">
            ${FIELD_TYPES.map((ft) => `
              <button type="button" class="palette-item" data-add-type="${ft.type}" ${readonly ? 'disabled' : ''}>
                <span>${esc(ft.label)}</span><span class="muted">+</span>
              </button>`).join('')}
          </div>
        </aside>

        <section class="form-canvas">
          ${canvasMode === 'PREVIEW' ? renderPreviewPane(fields) : (fields.length ? fields.map((f, idx) => `
            <div class="form-canvas-item ${idx === selectedIdx ? 'selected' : ''}" data-select-idx="${idx}">
              <div>
                <strong>${esc(f.label)}</strong>${f.required ? ' <span class="text-danger">*</span>' : ''}
                <div class="muted small-text"><code>${esc(f.key)}</code> · ${esc(f.type)}${f.formula ? ` · = ${esc(f.formula)}` : ''}${f.visibleWhen ? ` · 显隐: ${esc(f.visibleWhen)}` : ''}</div>
              </div>
              ${readonly ? '' : `<div class="row gap">
                <button type="button" class="btn ghost small" data-move-up="${idx}" ${idx === 0 ? 'disabled' : ''}>↑</button>
                <button type="button" class="btn ghost small" data-move-down="${idx}" ${idx === fields.length - 1 ? 'disabled' : ''}>↓</button>
                <button type="button" class="btn danger small" data-del-idx="${idx}">删</button>
              </div>`}
            </div>`).join('') : emptyState('画布为空', '点击左侧组件添加表单字段。'))}
        </section>

        <aside class="form-inspector">
          <h3>字段属性</h3>
          ${sel ? renderInspector(sel, readonly) : '<p class="muted small-text">在画布中选择一个字段编辑属性。</p>'}
        </aside>
      </div>
    </div>`;

  view.querySelector('#btn-back-forms')?.addEventListener('click', () => {
    editing = null;
    render();
  });
  view.querySelectorAll('[data-mode]').forEach((btn) => {
    btn.addEventListener('click', () => {
      canvasMode = btn.dataset.mode;
      renderView(view);
    });
  });
  view.querySelector('#btn-derive-draft')?.addEventListener('click', async () => {
    try {
      const next = await post(`/api/v1/forms/${encodeURIComponent(editing.formKey)}/versions`, {});
      success(`已派生草稿 v${next.version}`);
      editing = cloneForm(next);
      await render();
    } catch (err) { fail(err); }
  });
  view.querySelector('#btn-save-draft')?.addEventListener('click', async () => {
    try {
      const saved = await api(`/api/v1/forms/${editing.id}`, {
        method: 'PUT',
        body: JSON.stringify({
          formKey: editing.formKey,
          name: editing.name,
          description: editing.description,
          schema: editing.schema,
        }),
      });
      editing = cloneForm(saved);
      success('草稿已保存');
      renderView(view);
    } catch (err) { fail(err); }
  });
  view.querySelector('#btn-publish-form')?.addEventListener('click', async () => {
    try {
      await api(`/api/v1/forms/${editing.id}`, {
        method: 'PUT',
        body: JSON.stringify({
          formKey: editing.formKey,
          name: editing.name,
          description: editing.description,
          schema: editing.schema,
        }),
      });
      const published = await post(`/api/v1/forms/${editing.id}/publish`, {});
      editing = cloneForm(published);
      success('表单已发布（发布后不可修改）');
      await render();
    } catch (err) { fail(err); }
  });

  view.querySelectorAll('[data-add-type]').forEach((btn) => {
    btn.addEventListener('click', () => {
      const type = btn.dataset.addType;
      const idx = editing.schema.fields.length + 1;
      const def = {
        key: `field_${idx}`,
        label: FIELD_TYPES.find((t) => t.type === type)?.label || type,
        type,
        required: false,
        defaultValue: null,
        placeholder: '',
        scale: type === 'CURRENCY' ? 2 : null,
        options: ['RADIO', 'CHECKBOX', 'SELECT'].includes(type) ? [{ label: '选项A', value: 'A' }, { label: '选项B', value: 'B' }] : [],
        columns: type === 'SUB_TABLE' ? [{ key: 'name', label: '名称', type: 'TEXT', required: true }, { key: 'amount', label: '金额', type: 'CURRENCY', required: true, scale: 2 }] : [],
        maxRows: type === 'SUB_TABLE' ? 20 : null,
        maxFiles: type === 'ATTACHMENT' ? 5 : null,
        maxSizeBytes: type === 'ATTACHMENT' ? 5 * 1024 * 1024 : null,
        formula: type === 'COMPUTED' ? '' : null,
        visibleWhen: null,
        boundVariableKey: type === 'VARIABLE_VIEW' ? '' : null,
        spanFull: ['TEXTAREA', 'SUB_TABLE', 'ATTACHMENT'].includes(type),
      };
      editing.schema.fields.push(def);
      selectedIdx = editing.schema.fields.length - 1;
      canvasMode = 'EDIT';
      renderView(view);
    });
  });

  view.querySelectorAll('[data-select-idx]').forEach((el) => {
    el.addEventListener('click', (e) => {
      if (e.target.closest('button')) return;
      selectedIdx = Number(el.dataset.selectIdx);
      renderView(view);
    });
  });
  view.querySelectorAll('[data-move-up]').forEach((btn) => {
    btn.addEventListener('click', () => {
      const i = Number(btn.dataset.moveUp);
      if (i <= 0) return;
      const arr = editing.schema.fields;
      [arr[i - 1], arr[i]] = [arr[i], arr[i - 1]];
      selectedIdx = i - 1;
      renderView(view);
    });
  });
  view.querySelectorAll('[data-move-down]').forEach((btn) => {
    btn.addEventListener('click', () => {
      const i = Number(btn.dataset.moveDown);
      const arr = editing.schema.fields;
      if (i >= arr.length - 1) return;
      [arr[i], arr[i + 1]] = [arr[i + 1], arr[i]];
      selectedIdx = i + 1;
      renderView(view);
    });
  });
  view.querySelectorAll('[data-del-idx]').forEach((btn) => {
    btn.addEventListener('click', () => {
      const i = Number(btn.dataset.delIdx);
      editing.schema.fields.splice(i, 1);
      selectedIdx = Math.min(selectedIdx, editing.schema.fields.length - 1);
      renderView(view);
    });
  });

  view.querySelector('#btn-eval-preview')?.addEventListener('click', async () => {
    try {
      const raw = view.querySelector('#preview-sample-json')?.value?.trim() || '{}';
      previewData = JSON.parse(raw);
      previewResult = await post('/api/v1/forms/evaluate-preview', { schema: editing.schema, data: previewData });
      success('服务端预览求值完成');
      renderView(view);
    } catch (err) {
      fail(err);
    }
  });

  if (sel && !readonly) bindInspector(view, sel);
}

function renderPreviewPane(fields) {
  return `
    <div class="page-stack">
      <p class="muted small-text">输入示例数据 JSON，调用后端 <code>/api/v1/forms/evaluate-preview</code> 验证计算字段与显隐联动：</p>
      <textarea id="preview-sample-json" class="code-input" rows="8">${esc(JSON.stringify(previewData || {}, null, 2))}</textarea>
      <div class="row gap"><button type="button" class="btn primary small" id="btn-eval-preview">服务端试算</button></div>
      ${previewResult ? `<pre class="json-block">${esc(JSON.stringify(previewResult, null, 2))}</pre>` : ''}
      ${!fields.length ? '<p class="muted small-text">当前表单尚无字段。</p>' : ''}
    </div>`;
}

function renderInspector(sel, ro) {
  const dis = ro ? 'disabled' : '';
  return `
    <div class="form-grid" style="grid-template-columns:1fr;">
      <label class="field"><span>字段 Key（对应流程变量根名）</span><input id="fi-key" value="${esc(sel.key)}" ${dis}></label>
      <label class="field"><span>字段标题</span><input id="fi-label" value="${esc(sel.label)}" ${dis}></label>
      <label class="check-inline"><input id="fi-required" type="checkbox" ${sel.required ? 'checked' : ''} ${dis}><span>必填</span></label>
      <label class="check-inline"><input id="fi-span" type="checkbox" ${sel.spanFull ? 'checked' : ''} ${dis}><span>占满整行</span></label>
      <label class="field"><span>默认值（可选）</span><input id="fi-default" value="${esc(sel.defaultValue ?? '')}" ${dis}></label>
      <label class="field"><span>显隐条件 visibleWhen（FEEL 布尔表达式）</span><input id="fi-visible" value="${esc(sel.visibleWhen || '')}" placeholder="如 amount > 1000" ${dis}></label>
      ${sel.type === 'COMPUTED' ? `<label class="field"><span>计算公式 formula（FEEL 值表达式）</span><input id="fi-formula" value="${esc(sel.formula || '')}" placeholder="如 sum(items.price * items.qty)" ${dis}></label>` : ''}
      ${sel.type === 'VARIABLE_VIEW' ? `<label class="field"><span>绑定只读流程变量名</span><input id="fi-bound-var" value="${esc(sel.boundVariableKey || '')}" placeholder="如 riskScore" ${dis}></label>` : ''}
      ${['NUMBER', 'CURRENCY', 'COMPUTED'].includes(sel.type) ? `<label class="field"><span>小数位数 scale</span><input id="fi-scale" type="number" min="0" max="8" value="${esc(sel.scale ?? 2)}" ${dis}></label>` : ''}
      ${['RADIO', 'CHECKBOX', 'SELECT'].includes(sel.type) ? `<label class="field"><span>选项 JSON</span><textarea id="fi-options" rows="4" ${dis}>${esc(JSON.stringify(sel.options || [], null, 2))}</textarea></label>` : ''}
      ${sel.type === 'SUB_TABLE' ? `
        <label class="field"><span>最大行数（硬上限 20）</span><input id="fi-max-rows" type="number" min="1" max="20" value="${esc(sel.maxRows ?? 20)}" ${dis}></label>
        <label class="field"><span>子表列定义 JSON</span><textarea id="fi-columns" rows="6" ${dis}>${esc(JSON.stringify(sel.columns || [], null, 2))}</textarea></label>` : ''}
      ${sel.type === 'ATTACHMENT' ? `
        <label class="field"><span>最大附件数（≤5）</span><input id="fi-max-files" type="number" min="1" max="5" value="${esc(sel.maxFiles ?? 5)}" ${dis}></label>
        <label class="field"><span>单附件字节上限（≤5242880）</span><input id="fi-max-size" type="number" max="5242880" value="${esc(sel.maxSizeBytes ?? 5242880)}" ${dis}></label>` : ''}
    </div>`;
}

function bindInspector(view, sel) {
  const bindText = (id, setter) => {
    view.querySelector(id)?.addEventListener('change', (e) => {
      setter(e.target.value);
      renderView(view);
    });
  };
  bindText('#fi-key', (v) => { sel.key = v.trim(); });
  bindText('#fi-label', (v) => { sel.label = v.trim(); });
  bindText('#fi-default', (v) => { sel.defaultValue = v === '' ? null : v; });
  bindText('#fi-visible', (v) => { sel.visibleWhen = v.trim() || null; });
  bindText('#fi-formula', (v) => { sel.formula = v.trim() || null; });
  bindText('#fi-bound-var', (v) => { sel.boundVariableKey = v.trim() || null; });
  bindText('#fi-scale', (v) => { sel.scale = v === '' ? null : Number(v); });
  bindText('#fi-max-rows', (v) => { sel.maxRows = Math.min(20, Math.max(1, Number(v) || 20)); });
  bindText('#fi-max-files', (v) => { sel.maxFiles = Math.min(5, Math.max(1, Number(v) || 5)); });
  bindText('#fi-max-size', (v) => { sel.maxSizeBytes = Math.min(5 * 1024 * 1024, Math.max(1, Number(v) || 5 * 1024 * 1024)); });
  view.querySelector('#fi-required')?.addEventListener('change', (e) => { sel.required = e.target.checked; renderView(view); });
  view.querySelector('#fi-span')?.addEventListener('change', (e) => { sel.spanFull = e.target.checked; });
  view.querySelector('#fi-options')?.addEventListener('change', (e) => {
    try { sel.options = JSON.parse(e.target.value); } catch { toast('选项 JSON 格式错误', 'error'); }
  });
  view.querySelector('#fi-columns')?.addEventListener('change', (e) => {
    try { sel.columns = JSON.parse(e.target.value); } catch { toast('子表列定义 JSON 格式错误', 'error'); }
  });
}
