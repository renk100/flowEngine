/** 模块说明：表单提交协调器（标题模板渲染、路径裁剪投影、HIDDEN 服务端裁剪、权限/必填校验与字段级三方合并）。 */
package com.workflow.form;

import com.workflow.common.enums.VariableMode;
import com.workflow.definition.compiler.VariableUsageAnalyzer;
import com.workflow.definition.model.CompiledDefinition;
import com.workflow.definition.model.ExecutionGraphNode;
import com.workflow.definition.model.FieldAccess;
import com.workflow.definition.model.NodeFormConfig;
import com.workflow.definition.model.ProcessFormBinding;
import com.workflow.runtime.token.ExecutionTokenConflictException;
import com.workflow.runtime.variable.VariableScopeFilter;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * 连接表单模型、流程变量投影与审批提交的核心协调器。
 *
 * <p>关键安全与一致性约束：</p>
 * <ul>
 *   <li>{@code HIDDEN} 字段在服务端彻底从响应 {@code data} 和 {@code schema} 中剥离；</li>
 *   <li>提交 {@code formPatch} 时服务端强制校验每个键均具有 {@code EDITABLE} 权限；</li>
 *   <li>驳回动作默认不校验必填，仅当节点显式配置 {@code validateOnReject=true} 时校验；</li>
 *   <li>并发会签审批修改同一表单时，不重叠字段自动执行字段级三方合并，重叠字段明确抛出 {@link ExecutionTokenConflictException}（409 WF-3201）。</li>
 * </ul>
 */
public class FormSubmissionCoordinator {
    private static final Pattern TEMPLATE_VAR = Pattern.compile("\\{\\{\\s*([a-zA-Z0-9_.]+)\\s*}}");
    private static final int MAX_SUMMARY_TITLE_LENGTH = 200;

    private final FormDefinitionService definitionService;
    private final FormDataService dataService;

    /** 字段权限视图（返回给前端表单渲染器）。 */
    public record FieldPermissionView(String access, boolean required, boolean pendingBackfill) {
    }

    /** 发起表单或任务审批表单的统一响应视图。 */
    public record FormRenderView(
            boolean hasForm,
            String formKey,
            Integer formVersion,
            Long currentRevisionId,
            String approvalLayout,
            boolean validateOnReject,
            FormModels.FormSchema schema,
            Map<String, Object> data,
            Map<String, FieldPermissionView> permissions,
            List<String> pendingBackfillVariables) {

        public static FormRenderView none() {
            return new FormRenderView(false, null, null, null, "SPLIT", false,
                    FormModels.FormSchema.empty(), Map.of(), Map.of(), List.of());
        }
    }

    /** 表单暂存准备结果（进入 WAL 之前完成）。 */
    public record StagedSubmission(
            String formKey,
            int formVersion,
            long revisionId,
            Long baseRevisionId,
            String summaryTitle,
            Map<String, Object> projectedVariables,
            List<String> ignoredVariableKeys,
            Set<String> changedFields,
            Map<String, Object> fullData) {
    }

    public FormSubmissionCoordinator(FormDefinitionService definitionService, FormDataService dataService) {
        this.definitionService = definitionService;
        this.dataService = dataService;
    }

    /** 方法说明：构建发起表单视图。 */
    public FormRenderView buildStartFormView(CompiledDefinition compiled) {
        if (compiled == null || !compiled.formBinding().isBound()) {
            return FormRenderView.none();
        }
        ProcessFormBinding binding = compiled.formBinding();
        var defView = definitionService.getByKey(binding.startFormKey(), binding.startFormVersion());
        Map<String, Object> defaults = new LinkedHashMap<>();
        Map<String, FieldPermissionView> perms = new LinkedHashMap<>();
        for (FormModels.FormFieldDef f : defView.schema().fields()) {
            if (f.type() == FormFieldType.VARIABLE_VIEW) {
                continue;
            }
            if (f.defaultValue() != null) {
                defaults.put(f.key(), f.defaultValue());
            }
            boolean editable = f.type() != FormFieldType.COMPUTED;
            perms.put(f.key(), new FieldPermissionView(
                    editable ? FieldAccess.EDITABLE.name() : FieldAccess.READONLY.name(),
                    editable && f.required(),
                    false));
        }
        return new FormRenderView(true, defView.formKey(), defView.version(), null,
                binding.approvalLayout(), false, defView.schema(), defaults, perms, List.of());
    }

    /** 方法说明：构建任务审批表单视图（服务端剥离 HIDDEN 字段、注入只读 VARIABLE_VIEW 变量、已办任务全只读）。 */
    public FormRenderView buildTaskFormView(String tenantId,
                                            Long instanceId,
                                            Long taskId,
                                            boolean taskPending,
                                            CompiledDefinition compiled,
                                            ExecutionGraphNode nodeDef,
                                            Map<String, Object> instanceVariables,
                                            List<String> pendingBackfillVars) {
        if (compiled == null) {
            return FormRenderView.none();
        }
        NodeFormConfig nodeCfg = resolveEffectiveNodeFormConfig(nodeDef);
        FormDataService.HeadSnapshot head = dataService.resolveCurrentHead(tenantId, instanceId);
        String formKey = firstNonBlank(nodeCfg.formKey(), head == null ? null : head.formKey(),
                compiled.formBinding().startFormKey());
        if (formKey == null) {
            return FormRenderView.none();
        }
        Integer formVersion = nodeCfg.formVersion() != null ? nodeCfg.formVersion()
                : (head != null && formKey.equals(head.formKey()) ? head.formVersion()
                : compiled.formBinding().startFormVersion());
        var defView = definitionService.getByKey(formKey, formVersion);

        Long revisionId = null;
        Map<String, Object> rawData;
        if (taskPending) {
            revisionId = head == null ? null : head.currentRevisionId();
            rawData = revisionId == null ? Map.of() : dataService.loadRevisionData(tenantId, revisionId);
        } else {
            var taskRev = dataService.loadRevisionForDoneTask(tenantId, instanceId, taskId);
            revisionId = taskRev == null ? null : taskRev.getRevisionId();
            rawData = revisionId == null ? Map.of() : dataService.loadRevisionData(tenantId, revisionId);
        }

        Set<String> backfillSet = pendingBackfillVars == null ? Set.of() : Set.copyOf(pendingBackfillVars);
        List<FormModels.FormFieldDef> visibleSchemaFields = new ArrayList<>();
        Map<String, Object> sanitizedData = new LinkedHashMap<>();
        Map<String, FieldPermissionView> perms = new LinkedHashMap<>();

        for (FormModels.FormFieldDef f : defView.schema().fields()) {
            FieldAccess effectiveAccess = nodeCfg.accessOf(f.key());
            // 服务端强裁 HIDDEN 字段：既不返回数据值，也脱敏移除 Schema 定义
            if (effectiveAccess == FieldAccess.HIDDEN) {
                continue;
            }
            visibleSchemaFields.add(f);
            if (!taskPending || f.type() == FormFieldType.COMPUTED || f.type() == FormFieldType.VARIABLE_VIEW) {
                effectiveAccess = FieldAccess.READONLY;
            }
            boolean isPendingBackfill = backfillSet.contains(f.key());
            boolean required = taskPending && (nodeCfg.isRequired(f.key(), f.required()) || (isPendingBackfill && effectiveAccess == FieldAccess.EDITABLE));
            perms.put(f.key(), new FieldPermissionView(effectiveAccess.name(), required, isPendingBackfill));

            if (f.type() == FormFieldType.VARIABLE_VIEW) {
                Object varVal = instanceVariables == null ? null : instanceVariables.get(f.boundVariableKey());
                if (varVal != null) {
                    sanitizedData.put(f.key(), varVal);
                }
            } else if (rawData.containsKey(f.key())) {
                sanitizedData.put(f.key(), rawData.get(f.key()));
            } else if (f.defaultValue() != null) {
                sanitizedData.put(f.key(), f.defaultValue());
            }
        }
        return new FormRenderView(true, defView.formKey(), defView.version(), revisionId,
                compiled.formBinding().approvalLayout(), nodeCfg.validateOnReject(),
                new FormModels.FormSchema(visibleSchemaFields), sanitizedData, perms,
                backfillSet.isEmpty() ? List.of() : List.copyOf(backfillSet));
    }

    /** 方法说明：校验并暂存发起表单数据，渲染摘要标题并按引用路径裁剪投影热层变量。 */
    public StagedSubmission prepareStartSubmission(String tenantId,
                                                   Long instanceId,
                                                   CompiledDefinition compiled,
                                                   Map<String, Object> rawFormData,
                                                   Map<String, Object> rawExtraVariables,
                                                   Long startedBy) {
        ProcessFormBinding binding = compiled.formBinding();
        if (!binding.isBound()) {
            return null;
        }
        var defView = definitionService.getByKey(binding.startFormKey(), binding.startFormVersion());
        FormSchemaValidator.ValidatedFormSchema validated =
                definitionService.getCompiledSchema(tenantId, defView.formKey(), defView.version());

        Map<String, Object> merged = new LinkedHashMap<>();
        Set<String> requiredKeys = new LinkedHashSet<>();
        for (FormModels.FormFieldDef f : validated.schema().fields()) {
            if (f.defaultValue() != null && f.type() != FormFieldType.VARIABLE_VIEW && f.type() != FormFieldType.COMPUTED) {
                merged.put(f.key(), f.defaultValue());
            }
            if (f.required() && f.type() != FormFieldType.VARIABLE_VIEW && f.type() != FormFieldType.COMPUTED) {
                requiredKeys.add(f.key());
            }
        }
        if (rawFormData != null) {
            merged.putAll(rawFormData);
        }
        Map<String, Object> computed = FormPayloadEvaluator.normalizeAndCompute(validated, merged);
        FormPayloadEvaluator.validateRequired(validated, computed, requiredKeys);

        Set<String> changedFields = new LinkedHashSet<>(computed.keySet());
        long revisionId = dataService.stageRevision(
                tenantId, instanceId, defView.formKey(), defView.version(),
                null, computed, changedFields, null, compiled.startNodeKey(), startedBy);

        Map<String, Object> combinedForTitle = new LinkedHashMap<>(computed);
        if (rawExtraVariables != null) {
            combinedForTitle.putAll(rawExtraVariables);
        }
        String summaryTitle = renderTitleTemplate(binding.titleTemplate(), combinedForTitle);
        ProjectionResult projected = projectVariables(compiled, validated, computed, rawExtraVariables, "start:" + instanceId);
        return new StagedSubmission(defView.formKey(), defView.version(), revisionId, null,
                summaryTitle, projected.variables(), projected.ignoredKeys(), changedFields, computed);
    }

    /** 方法说明：校验并暂存审批/重新提交/驳回时的表单 patch（含服务端 EDITABLE 权限校验与驳回必填开关）。 */
    public StagedSubmission prepareTaskPatchSubmission(String tenantId,
                                                       Long instanceId,
                                                       Long taskId,
                                                       CompiledDefinition compiled,
                                                       ExecutionGraphNode nodeDef,
                                                       Map<String, Object> formPatch,
                                                       Long clientBaseRevisionId,
                                                       boolean isReject,
                                                       Long operatorId,
                                                       List<String> pendingBackfillVars) {
        NodeFormConfig nodeCfg = resolveEffectiveNodeFormConfig(nodeDef);
        FormDataService.HeadSnapshot head = dataService.resolveCurrentHead(tenantId, instanceId);
        String formKey = firstNonBlank(nodeCfg.formKey(), head == null ? null : head.formKey(),
                compiled.formBinding().startFormKey());
        if (formKey == null) {
            return null;
        }
        Integer formVersion = nodeCfg.formVersion() != null ? nodeCfg.formVersion()
                : (head != null && formKey.equals(head.formKey()) ? head.formVersion()
                : compiled.formBinding().startFormVersion());
        var defView = definitionService.getByKey(formKey, formVersion);
        FormSchemaValidator.ValidatedFormSchema validated =
                definitionService.getCompiledSchema(tenantId, defView.formKey(), defView.version());

        // ① 严格校验客户端提交的每一个 patch 字段都具备 EDITABLE 权限
        Set<String> patchKeys = new LinkedHashSet<>();
        if (formPatch != null && !formPatch.isEmpty()) {
            for (String key : formPatch.keySet()) {
                FormModels.FormFieldDef fieldDef = validated.fieldsByKey().get(key);
                if (fieldDef == null) {
                    throw new IllegalArgumentException("未知的表单字段: " + key);
                }
                if (fieldDef.type() == FormFieldType.COMPUTED || fieldDef.type() == FormFieldType.VARIABLE_VIEW) {
                    throw new IllegalArgumentException("字段为只读计算/变量透视字段，禁止修改: " + key);
                }
                if (nodeCfg.accessOf(key) != FieldAccess.EDITABLE) {
                    throw new IllegalArgumentException("字段无编辑权限: " + key);
                }
                patchKeys.add(key);
            }
        }

        // ② 合并到基准修订并重算计算字段
        Long baseRevId = clientBaseRevisionId != null ? clientBaseRevisionId : (head == null ? null : head.currentRevisionId());
        Map<String, Object> baseData = baseRevId == null ? Map.of() : dataService.loadRevisionData(tenantId, baseRevId);
        Map<String, Object> merged = new LinkedHashMap<>(baseData);
        if (formPatch != null && !formPatch.isEmpty()) {
            merged.putAll(formPatch);
        }
        Map<String, Object> computed = FormPayloadEvaluator.normalizeAndCompute(validated, merged);

        // ③ 必填校验：通过/重新提交必校验；驳回默认跳过，仅节点显式开启 validateOnReject=true 时校验
        boolean shouldValidateRequired = !isReject || nodeCfg.validateOnReject();
        if (shouldValidateRequired) {
            Set<String> backfillSet = pendingBackfillVars == null ? Set.of() : Set.copyOf(pendingBackfillVars);
            Set<String> requiredKeys = new LinkedHashSet<>();
            for (FormModels.FormFieldDef f : validated.schema().fields()) {
                if (nodeCfg.isRequired(f.key(), f.required())
                        || (backfillSet.contains(f.key()) && nodeCfg.accessOf(f.key()) == FieldAccess.EDITABLE)) {
                    requiredKeys.add(f.key());
                }
            }
            FormPayloadEvaluator.validateRequired(validated, computed, requiredKeys);
        }

        // 无实质变更且无修订基线变化时跳过冗余写库
        if (patchKeys.isEmpty() && head != null && Objects.equals(head.formKey(), defView.formKey())
                && Objects.equals(head.formVersion(), defView.version())) {
            return null;
        }
        Set<String> changedFields = new LinkedHashSet<>(patchKeys);
        for (String computedKey : validated.computedOrder()) {
            if (!Objects.equals(baseData.get(computedKey), computed.get(computedKey))) {
                changedFields.add(computedKey);
            }
        }
        long revisionId = dataService.stageRevision(
                tenantId, instanceId, defView.formKey(), defView.version(),
                baseRevId, computed, changedFields, taskId, nodeDef == null ? null : nodeDef.nodeDefKey(), operatorId);
        ProjectionResult projected = projectVariables(compiled, validated, computed, Map.of(), "task:" + taskId);
        return new StagedSubmission(defView.formKey(), defView.version(), revisionId, baseRevId,
                null, projected.variables(), projected.ignoredKeys(), changedFields, computed);
    }

    /**
     * 方法说明：分片串行区内执行字段级三方合并校验。
     * <ul>
     *   <li>若 {@code currentHead == baseRevisionId}：直接采用已暂存的修订；</li>
     *   <li>若并发前进且修改字段<b>不重叠</b>：合并到最新 {@code currentHead}、重算计算字段并暂存合并修订；</li>
     *   <li>若并发前进且修改字段<b>重叠</b>：抛出 {@link ExecutionTokenConflictException}（409 WF-3201）。</li>
     * </ul>
     */
    public StagedSubmission reconcileInShard(String tenantId,
                                             Long instanceId,
                                             Long taskId,
                                             CompiledDefinition compiled,
                                             ExecutionGraphNode nodeDef,
                                             StagedSubmission staged,
                                             Map<String, Object> formPatch,
                                             Long operatorId) {
        FormDataService.HeadSnapshot head = dataService.resolveCurrentHead(tenantId, instanceId);
        Long headRevId = head == null ? null : head.currentRevisionId();
        if (Objects.equals(headRevId, staged.baseRevisionId())) {
            return staged;
        }
        // head 已前进：检查 (baseRevisionId, headRevId] 内已改字段是否与本次 patch 重叠
        Set<String> concurrentChanged = dataService.collectChangedFieldsBetween(
                tenantId, instanceId, staged.baseRevisionId(), headRevId);
        Set<String> overlap = new LinkedHashSet<>();
        Set<String> patchKeys = formPatch == null ? Set.of() : formPatch.keySet();
        for (String k : patchKeys) {
            if (concurrentChanged.contains(k)) {
                overlap.add(k);
            }
        }
        if (!overlap.isEmpty()) {
            throw new ExecutionTokenConflictException(
                    "表单字段存在并发修改冲突，请刷新后重试：" + overlap);
        }
        // 不重叠：基于最新 head 执行字段级三方合并
        Map<String, Object> headData = dataService.loadRevisionData(tenantId, headRevId);
        Map<String, Object> merged = new LinkedHashMap<>(headData);
        if (formPatch != null) {
            merged.putAll(formPatch);
        }
        FormSchemaValidator.ValidatedFormSchema validated =
                definitionService.getCompiledSchema(tenantId, staged.formKey(), staged.formVersion());
        Map<String, Object> recomputed = FormPayloadEvaluator.normalizeAndCompute(validated, merged);
        Set<String> mergedChanged = new LinkedHashSet<>(patchKeys);
        for (String computedKey : validated.computedOrder()) {
            if (!Objects.equals(headData.get(computedKey), recomputed.get(computedKey))) {
                mergedChanged.add(computedKey);
            }
        }
        long mergedRevId = dataService.stageRevision(
                tenantId, instanceId, staged.formKey(), staged.formVersion(),
                headRevId, recomputed, mergedChanged, taskId,
                nodeDef == null ? null : nodeDef.nodeDefKey(), operatorId);
        ProjectionResult projected = projectVariables(compiled, validated, recomputed, Map.of(), "merge:" + taskId);
        return new StagedSubmission(staged.formKey(), staged.formVersion(), mergedRevId, headRevId,
                null, projected.variables(), projected.ignoredKeys(), mergedChanged, recomputed);
    }

    /** 方法说明：判断指定任务在批量审批时是否因缺少必填 EDITABLE 表单字段而需单条拒绝。 */
    public String checkBatchApprovalRequiredError(String tenantId,
                                                  Long instanceId,
                                                  CompiledDefinition compiled,
                                                  ExecutionGraphNode nodeDef,
                                                  List<String> pendingBackfillVars) {
        NodeFormConfig nodeCfg = resolveEffectiveNodeFormConfig(nodeDef);
        FormDataService.HeadSnapshot head = dataService.resolveCurrentHead(tenantId, instanceId);
        String formKey = firstNonBlank(nodeCfg.formKey(), head == null ? null : head.formKey(),
                compiled == null ? null : compiled.formBinding().startFormKey());
        if (formKey == null) {
            return null;
        }
        Integer formVersion = nodeCfg.formVersion() != null ? nodeCfg.formVersion()
                : (head != null && formKey.equals(head.formKey()) ? head.formVersion()
                : (compiled == null ? null : compiled.formBinding().startFormVersion()));
        var defView = definitionService.getByKey(formKey, formVersion);
        FormSchemaValidator.ValidatedFormSchema validated =
                definitionService.getCompiledSchema(tenantId, defView.formKey(), defView.version());
        Map<String, Object> data = head == null ? Map.of() : dataService.loadRevisionData(tenantId, head.currentRevisionId());
        Set<String> backfillSet = pendingBackfillVars == null ? Set.of() : Set.copyOf(pendingBackfillVars);
        Set<String> requiredKeys = new LinkedHashSet<>();
        for (FormModels.FormFieldDef f : validated.schema().fields()) {
            if (nodeCfg.isRequired(f.key(), f.required())
                    || (backfillSet.contains(f.key()) && nodeCfg.accessOf(f.key()) == FieldAccess.EDITABLE)) {
                requiredKeys.add(f.key());
            }
        }
        try {
            FormPayloadEvaluator.validateRequired(validated, data, requiredKeys);
            return null;
        } catch (IllegalArgumentException missing) {
            return "节点包含必填表单字段，请在审批页填写后提交（" + missing.getMessage() + "）";
        }
    }

    /** 方法说明：按目标编译定义裁剪单个根变量（供版本升级从温层 form_data 回填使用）。 */
    public static Object projectRootOrKeep(String rootKey, Object value, CompiledDefinition compiled) {
        if (value == null || compiled == null) {
            return value;
        }
        if (compiled.variableMode() == VariableMode.USED_ONLY) {
            return VariableUsageAnalyzer.pruneSingleRoot(rootKey, value, compiled.usedVariablePaths());
        }
        return VariableUsageAnalyzer.pruneSingleRoot(rootKey, value, compiled.usedVariablePaths());
    }

    /** 方法说明：按路径裁剪规则从表单修订投影热层流程变量（超大未引用字段永不进入 WAL）。 */
    public static ProjectionResult projectVariables(CompiledDefinition compiled,
                                                    FormSchemaValidator.ValidatedFormSchema validated,
                                                    Map<String, Object> formData,
                                                    Map<String, Object> extraVariables,
                                                    String scene) {
        Map<String, Object> candidate = new LinkedHashMap<>();
        if (extraVariables != null) {
            candidate.putAll(extraVariables);
        }
        Set<String> usedRoots = compiled == null ? Set.of() : compiled.usedVariableRoots();
        Set<String> usedPaths = compiled == null ? Set.of() : compiled.usedVariablePaths();
        boolean usedOnly = compiled != null && compiled.variableMode() == VariableMode.USED_ONLY;

        List<String> ignored = new ArrayList<>();
        if (usedOnly) {
            for (FormModels.FormFieldDef f : validated.schema().fields()) {
                if (f.type() == FormFieldType.VARIABLE_VIEW) {
                    continue;
                }
                if (!usedRoots.contains(f.key())) {
                    if (formData.containsKey(f.key()) && formData.get(f.key()) != null) {
                        ignored.add(f.key());
                    }
                    continue;
                }
                Object pruned = VariableUsageAnalyzer.pruneSingleRoot(f.key(), formData.get(f.key()), usedPaths);
                if (pruned != null) {
                    candidate.put(f.key(), pruned);
                }
            }
            var filtered = VariableScopeFilter.filter(compiled, candidate, scene);
            Set<String> allIgnored = new LinkedHashSet<>(ignored);
            allIgnored.addAll(filtered.ignoredKeys());
            return new ProjectionResult(filtered.kept(), List.copyOf(allIgnored));
        }

        // LENIENT 模式：仅投影被流程引用的字段 + ≤4KB 的小标量字段（避免大子表/长文本撑爆 WAL）
        for (FormModels.FormFieldDef f : validated.schema().fields()) {
            if (f.type() == FormFieldType.VARIABLE_VIEW || !formData.containsKey(f.key())) {
                continue;
            }
            Object val = formData.get(f.key());
            if (val == null) {
                continue;
            }
            if (usedRoots.contains(f.key())) {
                candidate.put(f.key(), VariableUsageAnalyzer.pruneSingleRoot(f.key(), val, usedPaths));
            } else {
                String encoded = com.workflow.common.VariableCodec.encode(val);
                if (encoded != null && encoded.getBytes(java.nio.charset.StandardCharsets.UTF_8).length <= VariableScopeFilter.MAX_SINGLE_VALUE_BYTES) {
                    candidate.put(f.key(), val);
                }
            }
        }
        return new ProjectionResult(candidate, List.of());
    }

    /** 方法说明：安全渲染列表摘要标题模板（如 {{applicant}} 的请假申请 ({{days}}天)）。 */
    public static String renderTitleTemplate(String template, Map<String, Object> data) {
        if (template == null || template.isBlank()) {
            return null;
        }
        Matcher matcher = TEMPLATE_VAR.matcher(template);
        StringBuilder sb = new StringBuilder();
        while (matcher.find()) {
            String path = matcher.group(1);
            Object val = resolvePath(data, path);
            matcher.appendReplacement(sb, Matcher.quoteReplacement(val == null ? "" : String.valueOf(val)));
        }
        matcher.appendTail(sb);
        String rendered = sb.toString().trim();
        if (rendered.isEmpty()) {
            return null;
        }
        return rendered.length() > MAX_SUMMARY_TITLE_LENGTH
                ? rendered.substring(0, MAX_SUMMARY_TITLE_LENGTH) : rendered;
    }

    /** 方法说明：解析节点生效表单配置（退回 START 的重提任务默认全部字段可编辑）。 */
    private NodeFormConfig resolveEffectiveNodeFormConfig(ExecutionGraphNode nodeDef) {
        if (nodeDef == null) {
            return NodeFormConfig.empty();
        }
        NodeFormConfig cfg = nodeDef.formConfig();
        if (nodeDef.nodeType() == com.workflow.common.enums.NodeType.START
                && cfg.formKey() == null && cfg.fieldPermissions().isEmpty()) {
            return new NodeFormConfig(null, null, FieldAccess.EDITABLE, Map.of(), false);
        }
        return cfg;
    }

    private static Object resolvePath(Map<String, Object> data, String path) {
        if (data == null || path == null) return null;
        String[] parts = path.split("\\.");
        Object cur = data.get(parts[0]);
        for (int i = 1; i < parts.length && cur != null; i++) {
            if (cur instanceof Map<?, ?> m) cur = m.get(parts[i]);
            else return null;
        }
        return cur;
    }

    private static String firstNonBlank(String... values) {
        for (String v : values) {
            if (v != null && !v.isBlank()) return v;
        }
        return null;
    }

    public record ProjectionResult(Map<String, Object> variables, List<String> ignoredKeys) {
    }
}
