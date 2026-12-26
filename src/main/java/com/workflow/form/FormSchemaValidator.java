/** 模块说明：表单定义 Schema 校验器（键名唯一、子表≤20行、附件≤5MB/≤5个、计算字段无环）。 */
package com.workflow.form;

import com.workflow.definition.compiler.ExpressionParser;
import com.workflow.definition.model.ValueExpressionIR;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * 表单 Schema 编译与发布校验器；同时输出计算字段的拓扑求值顺序。
 */
public final class FormSchemaValidator {
    public static final int MAX_SUB_TABLE_ROWS = 20;
    public static final int MAX_ATTACHMENT_FILES = 5;
    public static final long MAX_ATTACHMENT_SIZE_BYTES = 5L * 1024L * 1024L;
    private static final Pattern KEY_PATTERN = Pattern.compile("^[a-zA-Z_][a-zA-Z0-9_]{0,63}$");

    private FormSchemaValidator() {
    }

    /** 校验并编译后的表单制品（计算字段已按拓扑顺序编译）。 */
    public record ValidatedFormSchema(
            FormModels.FormSchema schema,
            Map<String, FormModels.FormFieldDef> fieldsByKey,
            List<String> computedOrder,
            Map<String, ValueExpressionIR> computedExpressions) {
    }

    /** 方法说明：校验表单 Schema 合法性并编译计算字段与显隐规则，任何非法配置立即抛 IllegalArgumentException。 */
    public static ValidatedFormSchema validate(FormModels.FormSchema schema) {
        if (schema == null || schema.fields() == null || schema.fields().isEmpty()) {
            throw new IllegalArgumentException("表单至少需要包含一个字段");
        }
        Map<String, FormModels.FormFieldDef> byKey = new LinkedHashMap<>();
        Map<String, ValueExpressionIR> computedExprs = new LinkedHashMap<>();
        Map<String, Set<String>> computedDeps = new LinkedHashMap<>();

        for (FormModels.FormFieldDef field : schema.fields()) {
            if (field == null || field.key() == null || !KEY_PATTERN.matcher(field.key()).matches()) {
                throw new IllegalArgumentException("非法字段 key（仅允许字母/数字/下划线且不以数字开头，≤64位）: "
                        + (field == null ? "null" : field.key()));
            }
            if (field.label() == null || field.label().isBlank()) {
                throw new IllegalArgumentException("字段标题不能为空: " + field.key());
            }
            if (field.type() == null) {
                throw new IllegalArgumentException("字段类型不能为空: " + field.key());
            }
            if (byKey.putIfAbsent(field.key(), field) != null) {
                throw new IllegalArgumentException("存在重复字段 key: " + field.key());
            }
            if (field.visibleWhen() != null && !field.visibleWhen().isBlank()) {
                ExpressionParser.compile(field.visibleWhen());
            }
            validateFieldByType(field, computedExprs, computedDeps);
        }

        // 仅保留对其他计算字段的依赖并执行拓扑排序，拒绝循环引用
        Map<String, Set<String>> filteredDeps = new LinkedHashMap<>();
        for (var entry : computedDeps.entrySet()) {
            Set<String> cDeps = new LinkedHashSet<>();
            for (String root : entry.getValue()) {
                if (root.equals(entry.getKey())) {
                    throw new IllegalArgumentException("计算字段存在自引用: " + entry.getKey());
                }
                if (computedExprs.containsKey(root)) {
                    cDeps.add(root);
                }
            }
            filteredDeps.put(entry.getKey(), cDeps);
        }
        List<String> order = topologicalOrder(filteredDeps);
        return new ValidatedFormSchema(schema, Map.copyOf(byKey), order, Map.copyOf(computedExprs));
    }

    private static void validateFieldByType(FormModels.FormFieldDef field,
                                            Map<String, ValueExpressionIR> computedExprs,
                                            Map<String, Set<String>> computedDeps) {
        switch (field.type()) {
            case SUB_TABLE -> {
                if (field.columns().isEmpty()) {
                    throw new IllegalArgumentException("子表字段至少需要定义一列: " + field.key());
                }
                int maxRows = field.maxRows() == null ? MAX_SUB_TABLE_ROWS : field.maxRows();
                if (maxRows < 1 || maxRows > MAX_SUB_TABLE_ROWS) {
                    throw new IllegalArgumentException(
                            "子表最大行数必须在 1.." + MAX_SUB_TABLE_ROWS + " 之间: " + field.key());
                }
                Set<String> colKeys = new HashSet<>();
                for (FormModels.FormSubColumnDef col : field.columns()) {
                    if (col == null || col.key() == null || !KEY_PATTERN.matcher(col.key()).matches()) {
                        throw new IllegalArgumentException("子表列 key 非法: " + field.key());
                    }
                    if (!colKeys.add(col.key())) {
                        throw new IllegalArgumentException("子表列 key 重复: " + field.key() + "." + col.key());
                    }
                    if (col.type() == FormFieldType.SUB_TABLE || col.type() == FormFieldType.COMPUTED
                            || col.type() == FormFieldType.VARIABLE_VIEW || col.type() == FormFieldType.ATTACHMENT) {
                        throw new IllegalArgumentException(
                                "子表不支持嵌套子表/计算/附件/变量透视列: " + field.key() + "." + col.key());
                    }
                }
            }
            case ATTACHMENT -> {
                int maxFiles = field.maxFiles() == null ? MAX_ATTACHMENT_FILES : field.maxFiles();
                long maxSize = field.maxSizeBytes() == null ? MAX_ATTACHMENT_SIZE_BYTES : field.maxSizeBytes();
                if (maxFiles < 1 || maxFiles > MAX_ATTACHMENT_FILES) {
                    throw new IllegalArgumentException(
                            "附件最大数量必须在 1.." + MAX_ATTACHMENT_FILES + " 之间: " + field.key());
                }
                if (maxSize < 1 || maxSize > MAX_ATTACHMENT_SIZE_BYTES) {
                    throw new IllegalArgumentException(
                            "单附件大小上限不能超过 5MB(" + MAX_ATTACHMENT_SIZE_BYTES + "B): " + field.key());
                }
            }
            case COMPUTED -> {
                if (field.formula() == null || field.formula().isBlank()) {
                    throw new IllegalArgumentException("计算字段缺少公式 formula: " + field.key());
                }
                ValueExpressionIR ir = ExpressionParser.compileValue(field.formula());
                computedExprs.put(field.key(), ir);
                computedDeps.put(field.key(), ir.referencedVariables());
            }
            case VARIABLE_VIEW -> {
                if (field.boundVariableKey() == null || field.boundVariableKey().isBlank()) {
                    throw new IllegalArgumentException("变量透视字段缺少 boundVariableKey: " + field.key());
                }
            }
            case RADIO, CHECKBOX, SELECT -> {
                if (field.options().isEmpty()) {
                    throw new IllegalArgumentException("选项型字段至少需要一个选项: " + field.key());
                }
            }
            default -> {
            }
        }
    }

    private static List<String> topologicalOrder(Map<String, Set<String>> deps) {
        Map<String, Integer> inDegree = new LinkedHashMap<>();
        Map<String, Set<String>> dependents = new HashMap<>();
        for (String key : deps.keySet()) {
            inDegree.put(key, deps.get(key).size());
            dependents.put(key, new LinkedHashSet<>());
        }
        for (var entry : deps.entrySet()) {
            for (String dep : entry.getValue()) {
                dependents.get(dep).add(entry.getKey());
            }
        }
        Deque<String> queue = new ArrayDeque<>();
        for (var entry : inDegree.entrySet()) {
            if (entry.getValue() == 0) {
                queue.add(entry.getKey());
            }
        }
        List<String> order = new java.util.ArrayList<>(deps.size());
        while (!queue.isEmpty()) {
            String cur = queue.poll();
            order.add(cur);
            for (String next : dependents.getOrDefault(cur, Set.of())) {
                int rem = inDegree.merge(next, -1, Integer::sum);
                if (rem == 0) {
                    queue.add(next);
                }
            }
        }
        if (order.size() != deps.size()) {
            throw new IllegalArgumentException("计算字段存在循环依赖: " + deps.keySet());
        }
        return List.copyOf(order);
    }
}
