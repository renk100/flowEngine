/** 模块说明：表单数据运行时校验、服务端重算计算字段与大小/行数/附件元数据边界检查。 */
package com.workflow.form;

import com.workflow.definition.compiler.ExpressionParser;
import com.workflow.definition.model.ValueExpressionIR;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * 服务端表单数据求值与校验引擎：
 * <ul>
 *   <li>单修订 JSON UTF-8 字节上限 512KB；</li>
 *   <li>子表硬上限 ≤20 行；</li>
 *   <li>附件仅接收 URL/文件中心路径元数据，单文件 ≤5MB、每字段 ≤5 个（无文件上传）；</li>
 *   <li>所有 {@code COMPUTED} 字段强制由服务端按拓扑顺序重算覆盖，防前端篡改；</li>
 *   <li>仅对当前 {@code visibleWhen} 为真的字段执行必填校验。</li>
 * </ul>
 */
public final class FormPayloadEvaluator {
    public static final int MAX_REVISION_BYTES = 512 * 1024;
    private static final ObjectMapper MAPPER = tools.jackson.databind.json.JsonMapper.builder().findAndAddModules().build();

    private FormPayloadEvaluator() {
    }

    /** 方法说明：规范化字段类型、校验约束、服务端重算计算字段，并校验最终 JSON 不超过 512KB。 */
    public static Map<String, Object> normalizeAndCompute(FormSchemaValidator.ValidatedFormSchema validated,
                                                          Map<String, Object> inputData) {
        Map<String, Object> working = new LinkedHashMap<>();
        if (inputData != null) {
            working.putAll(inputData);
        }
        // ① 按 Schema 逐字段做类型规整与硬限制校验（保留未知的历史字段，以兼容表单升级）
        for (FormModels.FormFieldDef field : validated.schema().fields()) {
            String key = field.key();
            if (field.type() == FormFieldType.COMPUTED || field.type() == FormFieldType.VARIABLE_VIEW) {
                continue;
            }
            Object raw = working.get(key);
            if (raw == null) {
                continue;
            }
            working.put(key, normalizeFieldValue(field, raw));
        }
        // ② 强制按拓扑顺序重算所有计算字段，忽略客户端提交值
        for (String computedKey : validated.computedOrder()) {
            ValueExpressionIR expr = validated.computedExpressions().get(computedKey);
            Object result = expr == null ? null : expr.evaluateValue(working);
            FormModels.FormFieldDef def = validated.fieldsByKey().get(computedKey);
            if (result instanceof BigDecimal bd && def != null && def.scale() != null) {
                result = bd.setScale(Math.max(0, Math.min(8, def.scale())), RoundingMode.HALF_UP);
            }
            working.put(computedKey, result);
        }
        // ③ 检查序列化后的温层修订大小上限（512KB）
        String json = serializeJson(working);
        if (json.getBytes(StandardCharsets.UTF_8).length > MAX_REVISION_BYTES) {
            throw new IllegalArgumentException("表单数据超出单修订上限(" + MAX_REVISION_BYTES + "B)");
        }
        return working;
    }

    /** 方法说明：校验给定字段集合中所有当前可见的必填字段均已填写（驳回默认跳过由调用方控制）。 */
    public static void validateRequired(FormSchemaValidator.ValidatedFormSchema validated,
                                        Map<String, Object> data,
                                        Set<String> requiredFieldKeys) {
        if (requiredFieldKeys == null || requiredFieldKeys.isEmpty()) {
            return;
        }
        Map<String, Object> safeData = data == null ? Map.of() : data;
        for (FormModels.FormFieldDef field : validated.schema().fields()) {
            if (!requiredFieldKeys.contains(field.key())) {
                continue;
            }
            if (field.type() == FormFieldType.COMPUTED || field.type() == FormFieldType.VARIABLE_VIEW) {
                continue;
            }
            if (!isVisible(field, safeData)) {
                continue;
            }
            Object val = safeData.get(field.key());
            if (isEmpty(val)) {
                throw new IllegalArgumentException("必填表单字段未填写: " + field.label() + " (" + field.key() + ")");
            }
        }
    }

    /** 方法说明：判断字段在当前数据下是否可见（无 visibleWhen 默认可见）。 */
    public static boolean isVisible(FormModels.FormFieldDef field, Map<String, Object> data) {
        if (field.visibleWhen() == null || field.visibleWhen().isBlank()) {
            return true;
        }
        return ExpressionParser.compile(field.visibleWhen()).evaluate(data == null ? Map.of() : data);
    }

    /** 方法说明：序列化表单数据为 JSON 字符串。 */
    public static String serializeJson(Map<String, Object> data) {
        try {
            return MAPPER.writeValueAsString(data == null ? Map.of() : data);
        } catch (JacksonException e) {
            throw new IllegalArgumentException("表单数据无法序列化为 JSON", e);
        }
    }

    private static Object normalizeFieldValue(FormModels.FormFieldDef field, Object raw) {
        return switch (field.type()) {
            case NUMBER -> parseDecimal(field.key(), raw, null);
            case CURRENCY -> parseDecimal(field.key(), raw, field.scale() == null ? 2 : field.scale());
            case SWITCH -> raw instanceof Boolean b ? b : Boolean.parseBoolean(String.valueOf(raw));
            case SUB_TABLE -> normalizeSubTable(field, raw);
            case ATTACHMENT -> normalizeAttachments(field, raw);
            default -> raw;
        };
    }

    private static BigDecimal parseDecimal(String key, Object raw, Integer scale) {
        if (raw instanceof String s && s.isBlank()) {
            return null;
        }
        try {
            BigDecimal bd = raw instanceof BigDecimal d ? d : new BigDecimal(String.valueOf(raw).trim());
            return scale == null ? bd : bd.setScale(Math.max(0, Math.min(8, scale)), RoundingMode.HALF_UP);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("字段数值格式非法: " + key);
        }
    }

    private static List<Map<String, Object>> normalizeSubTable(FormModels.FormFieldDef field, Object raw) {
        if (!(raw instanceof List<?> rows)) {
            throw new IllegalArgumentException("子表字段必须为数组: " + field.key());
        }
        int limit = Math.min(FormSchemaValidator.MAX_SUB_TABLE_ROWS,
                field.maxRows() == null ? FormSchemaValidator.MAX_SUB_TABLE_ROWS : field.maxRows());
        if (rows.size() > limit) {
            throw new IllegalArgumentException("子表行数超过上限(" + limit + "): " + field.key());
        }
        List<Map<String, Object>> normalized = new ArrayList<>(rows.size());
        for (int i = 0; i < rows.size(); i++) {
            Object rowObj = rows.get(i);
            if (!(rowObj instanceof Map<?, ?> rowMap)) {
                throw new IllegalArgumentException("子表第 " + (i + 1) + " 行必须为对象: " + field.key());
            }
            Map<String, Object> copy = new LinkedHashMap<>();
            rowMap.forEach((k, v) -> copy.put(String.valueOf(k), v));
            for (FormModels.FormSubColumnDef col : field.columns()) {
                Object cell = copy.get(col.key());
                if (cell != null && (col.type() == FormFieldType.NUMBER || col.type() == FormFieldType.CURRENCY)) {
                    Integer sc = col.type() == FormFieldType.CURRENCY ? (col.scale() == null ? 2 : col.scale()) : col.scale();
                    copy.put(col.key(), parseDecimal(field.key() + "." + col.key(), cell, sc));
                }
            }
            normalized.add(copy);
        }
        return normalized;
    }

    /** 方法说明：校验附件元数据引用（仅接收 URL 或文件中心 path + 文件名 + sizeBytes ≤ 5MB，不模拟文件上传）。 */
    private static List<Map<String, Object>> normalizeAttachments(FormModels.FormFieldDef field, Object raw) {
        if (!(raw instanceof List<?> items)) {
            throw new IllegalArgumentException("附件字段必须为引用数组: " + field.key());
        }
        int maxFiles = Math.min(FormSchemaValidator.MAX_ATTACHMENT_FILES,
                field.maxFiles() == null ? FormSchemaValidator.MAX_ATTACHMENT_FILES : field.maxFiles());
        long maxSize = Math.min(FormSchemaValidator.MAX_ATTACHMENT_SIZE_BYTES,
                field.maxSizeBytes() == null ? FormSchemaValidator.MAX_ATTACHMENT_SIZE_BYTES : field.maxSizeBytes());
        if (items.size() > maxFiles) {
            throw new IllegalArgumentException("附件数量超过上限(" + maxFiles + "): " + field.key());
        }
        List<Map<String, Object>> normalized = new ArrayList<>(items.size());
        for (int i = 0; i < items.size(); i++) {
            Object itemObj = items.get(i);
            if (!(itemObj instanceof Map<?, ?> map)) {
                throw new IllegalArgumentException("附件第 " + (i + 1) + " 项必须为对象: " + field.key());
            }
            String url = stringOrNull(map.get("url"));
            String path = stringOrNull(map.get("path"));
            String name = stringOrNull(map.get("name"));
            if ((url == null || url.isBlank()) && (path == null || path.isBlank())) {
                throw new IllegalArgumentException("附件必须提供 url 或 file-center path: " + field.key());
            }
            long sizeBytes = 0L;
            Object rawSize = map.get("sizeBytes");
            if (rawSize != null && !String.valueOf(rawSize).isBlank()) {
                try {
                    sizeBytes = Long.parseLong(String.valueOf(rawSize).trim());
                } catch (NumberFormatException e) {
                    throw new IllegalArgumentException("附件 sizeBytes 非法: " + field.key());
                }
            }
            if (sizeBytes < 0 || sizeBytes > maxSize) {
                throw new IllegalArgumentException(
                        "单个附件大小超出上限(" + maxSize + "B): " + field.key());
            }
            Map<String, Object> ref = new LinkedHashMap<>();
            ref.put("name", name == null || name.isBlank() ? (url != null ? url : path) : name);
            if (url != null && !url.isBlank()) {
                ref.put("url", url);
            }
            if (path != null && !path.isBlank()) {
                ref.put("path", path);
            }
            ref.put("sizeBytes", sizeBytes);
            normalized.add(ref);
        }
        return normalized;
    }

    private static String stringOrNull(Object val) {
        return val == null ? null : String.valueOf(val).trim();
    }

    private static boolean isEmpty(Object val) {
        if (val == null) return true;
        if (val instanceof CharSequence s) return s.toString().isBlank();
        if (val instanceof java.util.Collection<?> c) return c.isEmpty();
        if (val instanceof Map<?, ?> m) return m.isEmpty();
        return false;
    }
}
