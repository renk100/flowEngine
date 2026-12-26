/** 模块说明：表单定义服务（版本化草稿编辑、发布不可变校验、派生新版本与 Schema 缓存）。 */
package com.workflow.form;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.workflow.persistence.entity.FormDefinitionEntity;
import com.workflow.persistence.mapper.FormDefinitionMapper;
import com.workflow.tenant.TenantContext;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;
import java.util.function.LongSupplier;
import java.util.regex.Pattern;

/**
 * 表单建模管理服务：发布后不可变（修改须派生 {@code version + 1} 草稿）。
 */
public class FormDefinitionService {
    private static final Pattern FORM_KEY_PATTERN = Pattern.compile("^[a-zA-Z_][a-zA-Z0-9_-]{0,63}$");
    private final FormDefinitionMapper mapper;
    private final LongSupplier idGenerator;
    private final ObjectMapper objectMapper;
    private final Cache<String, FormSchemaValidator.ValidatedFormSchema> schemaCache = Caffeine.newBuilder()
            .maximumSize(5_000)
            .expireAfterWrite(Duration.ofMinutes(30))
            .build();

    /** 对外返回视图（不包含冗余内部状态）。 */
    public record FormDefinitionView(
            Long id,
            String formKey,
            String name,
            int version,
            int status,
            FormModels.FormSchema schema,
            String description,
            Long createdBy,
            LocalDateTime createdAt,
            LocalDateTime updatedAt) {
    }

    /** 表单创建/更新请求。 */
    public record UpsertFormRequest(
            String formKey,
            String name,
            FormModels.FormSchema schema,
            String description) {
    }

    public FormDefinitionService(FormDefinitionMapper mapper,
                                 LongSupplier idGenerator,
                                 ObjectMapper objectMapper) {
        this.mapper = mapper;
        this.idGenerator = idGenerator;
        this.objectMapper = objectMapper;
    }

    /** 方法说明：查询当前租户下全部未归档表单版本。 */
    public List<FormDefinitionView> listAll() {
        String tenantId = TenantContext.currentOrLegacy();
        return mapper.selectAll(tenantId).stream().map(this::toView).toList();
    }

    /** 方法说明：按 ID 查询表单定义。 */
    public FormDefinitionView getById(Long id) {
        String tenantId = TenantContext.currentOrLegacy();
        FormDefinitionEntity entity = mapper.selectById(tenantId, id);
        if (entity == null || ObjectsStatusArchived(entity)) {
            throw new IllegalArgumentException("表单定义不存在: " + id);
        }
        return toView(entity);
    }

    /** 方法说明：按 formKey 与可选版本号查询表单（未传版本号返回最新已发布版本）。 */
    public FormDefinitionView getByKey(String formKey, Integer version) {
        String tenantId = TenantContext.currentOrLegacy();
        FormDefinitionEntity entity = version != null
                ? mapper.selectByKeyAndVersion(tenantId, formKey, version)
                : mapper.selectLatestPublishedByKey(tenantId, formKey);
        if (entity == null) {
            throw new IllegalArgumentException("未找到表单定义: " + formKey + (version == null ? "" : " v" + version));
        }
        return toView(entity);
    }

    /** 方法说明：获取并缓存已校验编译的表单 Schema（计算字段拓扑顺序与表达式已预编译）。 */
    public FormSchemaValidator.ValidatedFormSchema getCompiledSchema(String tenantId, String formKey, int version) {
        String cacheKey = tenantId + ":" + formKey + ":" + version;
        FormSchemaValidator.ValidatedFormSchema cached = schemaCache.getIfPresent(cacheKey);
        if (cached != null) {
            return cached;
        }
        FormDefinitionEntity entity = mapper.selectByKeyAndVersion(tenantId, formKey, version);
        if (entity == null) {
            throw new IllegalArgumentException("未找到表单定义: " + formKey + " v" + version);
        }
        FormSchemaValidator.ValidatedFormSchema validated = FormSchemaValidator.validate(parseSchema(entity.getSchemaJson()));
        if (Integer.valueOf(1).equals(entity.getStatus())) {
            schemaCache.put(cacheKey, validated);
        }
        return validated;
    }

    /** 方法说明：创建新表单草稿（v1）。 */
    public FormDefinitionView createDraft(UpsertFormRequest request, Long operatorId) {
        if (request == null || request.formKey() == null || !FORM_KEY_PATTERN.matcher(request.formKey().trim()).matches()) {
            throw new IllegalArgumentException("formKey 仅支持字母、数字、下划线和连字符，且不以数字开头（≤64位）");
        }
        if (request.name() == null || request.name().isBlank()) {
            throw new IllegalArgumentException("表单名称不能为空");
        }
        String formKey = request.formKey().trim();
        String tenantId = TenantContext.currentOrLegacy();
        int nextVersion = mapper.selectMaxVersionByKey(tenantId, formKey) + 1;
        // 草稿保存允许初步结构校验（发布时再强制全量校验）
        FormModels.FormSchema schema = request.schema() == null ? FormModels.FormSchema.empty() : request.schema();
        if (!schema.fields().isEmpty()) {
            FormSchemaValidator.validate(schema);
        }
        FormDefinitionEntity entity = new FormDefinitionEntity();
        entity.setId(idGenerator.getAsLong());
        entity.setTenantId(tenantId);
        entity.setFormKey(formKey);
        entity.setName(request.name().trim());
        entity.setVersion(nextVersion);
        entity.setStatus(0);
        entity.setSchemaJson(writeSchema(schema));
        entity.setDescription(request.description());
        entity.setCreatedBy(operatorId);
        mapper.insert(entity);
        return getById(entity.getId());
    }

    /** 方法说明：更新草稿表单；已发布版本禁止原地修改（抛出 IllegalStateException → 409 WF-3204）。 */
    public FormDefinitionView updateDraft(Long id, UpsertFormRequest request) {
        String tenantId = TenantContext.currentOrLegacy();
        FormDefinitionEntity existing = mapper.selectById(tenantId, id);
        if (existing == null || ObjectsStatusArchived(existing)) {
            throw new IllegalArgumentException("表单定义不存在: " + id);
        }
        if (existing.getStatus() != null && existing.getStatus() == 1) {
            throw new IllegalStateException("已发布的表单版本不可修改，请派生新版本草稿: " + existing.getFormKey() + " v" + existing.getVersion());
        }
        FormModels.FormSchema schema = request.schema() == null ? FormModels.FormSchema.empty() : request.schema();
        if (!schema.fields().isEmpty()) {
            FormSchemaValidator.validate(schema);
        }
        existing.setName(request.name() == null || request.name().isBlank() ? existing.getName() : request.name().trim());
        existing.setSchemaJson(writeSchema(schema));
        existing.setDescription(request.description());
        int updated = mapper.updateDraft(existing);
        if (updated == 0) {
            throw new IllegalStateException("表单状态已变化，无法更新草稿: " + id);
        }
        schemaCache.invalidate(tenantId + ":" + existing.getFormKey() + ":" + existing.getVersion());
        return getById(id);
    }

    /** 方法说明：发布表单草稿（强制全量 Schema、计算公式无环、子表≤20、附件≤5MB 校验），发布后不可变。 */
    public FormDefinitionView publish(Long id) {
        String tenantId = TenantContext.currentOrLegacy();
        FormDefinitionEntity existing = mapper.selectById(tenantId, id);
        if (existing == null || ObjectsStatusArchived(existing)) {
            throw new IllegalArgumentException("表单定义不存在: " + id);
        }
        if (existing.getStatus() != null && existing.getStatus() == 1) {
            return toView(existing);
        }
        FormSchemaValidator.ValidatedFormSchema validated = FormSchemaValidator.validate(parseSchema(existing.getSchemaJson()));
        int updated = mapper.updateStatus(tenantId, id, 1);
        if (updated == 0) {
            throw new IllegalStateException("表单发布失败，状态已变更: " + id);
        }
        schemaCache.put(tenantId + ":" + existing.getFormKey() + ":" + existing.getVersion(), validated);
        return getById(id);
    }

    /** 方法说明：基于指定表单 key 的最新版本克隆出 version+1 草稿，供平滑迭代。 */
    public FormDefinitionView createNextDraftVersion(String formKey, Long operatorId) {
        String tenantId = TenantContext.currentOrLegacy();
        List<FormDefinitionEntity> all = mapper.selectAll(tenantId).stream()
                .filter(e -> formKey.equals(e.getFormKey()))
                .toList();
        if (all.isEmpty()) {
            throw new IllegalArgumentException("未找到表单定义: " + formKey);
        }
        FormDefinitionEntity latest = all.getFirst();
        return createDraft(new UpsertFormRequest(
                formKey, latest.getName(), parseSchema(latest.getSchemaJson()), latest.getDescription()), operatorId);
    }

    /** 方法说明：表单设计器无状态预览求值（重算计算字段并返回字段可见性）。 */
    public Map<String, Object> evaluatePreview(FormModels.FormSchema schema, Map<String, Object> sampleData) {
        FormSchemaValidator.ValidatedFormSchema validated = FormSchemaValidator.validate(schema);
        Map<String, Object> computed = FormPayloadEvaluator.normalizeAndCompute(validated, sampleData);
        Map<String, Boolean> visibility = new java.util.LinkedHashMap<>();
        for (FormModels.FormFieldDef f : validated.schema().fields()) {
            visibility.put(f.key(), FormPayloadEvaluator.isVisible(f, computed));
        }
        return Map.of("data", computed, "visibility", visibility);
    }

    private FormDefinitionView toView(FormDefinitionEntity e) {
        return new FormDefinitionView(
                e.getId(), e.getFormKey(), e.getName(),
                e.getVersion() == null ? 1 : e.getVersion(),
                e.getStatus() == null ? 0 : e.getStatus(),
                parseSchema(e.getSchemaJson()),
                e.getDescription(), e.getCreatedBy(), e.getCreatedAt(), e.getUpdatedAt());
    }

    private FormModels.FormSchema parseSchema(String json) {
        if (json == null || json.isBlank()) {
            return FormModels.FormSchema.empty();
        }
        try {
            return objectMapper.readValue(json, FormModels.FormSchema.class);
        } catch (JacksonException e) {
            throw new IllegalStateException("表单 Schema JSON 解析失败", e);
        }
    }

    private String writeSchema(FormModels.FormSchema schema) {
        try {
            return objectMapper.writeValueAsString(schema == null ? FormModels.FormSchema.empty() : schema);
        } catch (JacksonException e) {
            throw new IllegalArgumentException("表单 Schema JSON 序列化失败", e);
        }
    }

    private static boolean ObjectsStatusArchived(FormDefinitionEntity e) {
        return e.getStatus() != null && e.getStatus() == 2;
    }
}
