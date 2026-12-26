/** 模块说明：USED_ONLY 模式下的变量白名单过滤与热层体积上限校验。 */
package com.workflow.runtime.variable;

import com.workflow.common.VariableCodec;
import com.workflow.common.enums.VariableMode;
import com.workflow.definition.compiler.VariableUsageAnalyzer;
import com.workflow.definition.model.CompiledDefinition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 热层流程变量作用域过滤器：
 * <ul>
 *   <li>{@code LENIENT}：保留全部变量（仍校验单值/总大小上限，防超大表单字段误灌入 WAL）；</li>
 *   <li>{@code USED_ONLY}：仅保留编译期引用/显式声明/回写变量并做路径裁剪，被丢弃键记入 {@code ignoredKeys} 并打 WARN。</li>
 * </ul>
 */
public final class VariableScopeFilter {
    private static final Logger log = LoggerFactory.getLogger(VariableScopeFilter.class);
    /** 单个投影变量编码后最大字节数（4KB）。 */
    public static final int MAX_SINGLE_VALUE_BYTES = 4 * 1024;
    /** 单实例热层变量总量上限（64KB）。 */
    public static final int MAX_TOTAL_VARIABLES_BYTES = 64 * 1024;

    private VariableScopeFilter() {
    }

    /** 过滤结果：保留的变量 Map + 被忽略的根键列表。 */
    public record FilterResult(Map<String, Object> kept, List<String> ignoredKeys) {
        public FilterResult {
            kept = kept == null ? Map.of() : kept;
            ignoredKeys = List.copyOf(ignoredKeys == null ? List.of() : ignoredKeys);
        }
    }

    /** 方法说明：按定义级 variableMode 过滤启动或提交变量 Map。 */
    public static FilterResult filter(CompiledDefinition compiled,
                                      Map<String, Object> incoming,
                                      String scene) {
        if (incoming == null || incoming.isEmpty()) {
            return new FilterResult(Map.of(), List.of());
        }
        if (compiled == null || compiled.variableMode() != VariableMode.USED_ONLY) {
            return new FilterResult(incoming, List.of());
        }
        List<String> ignored = new ArrayList<>();
        Map<String, Object> rawKept = new LinkedHashMap<>();
        for (Map.Entry<String, Object> entry : incoming.entrySet()) {
            String key = entry.getKey();
            if (key == null || key.isBlank()) {
                continue;
            }
            if (!compiled.usedVariableRoots().contains(key)) {
                ignored.add(key);
                continue;
            }
            rawKept.put(key, entry.getValue());
        }
        Map<String, Object> pruned = VariableUsageAnalyzer.pruneToUsedPaths(rawKept, compiled.usedVariablePaths());
        validateThermalBudget(pruned, scene);
        if (!ignored.isEmpty()) {
            log.warn("USED_ONLY 模式忽略未引用变量 scene={} ignoredKeys={}", scene, ignored);
        }
        return new FilterResult(pruned, ignored);
    }

    /** 方法说明：校验单变量与总量热层字节预算，防止大对象混入 WAL / form_variable。 */
    public static void validateThermalBudget(Map<String, Object> variables, String scene) {
        if (variables == null || variables.isEmpty()) {
            return;
        }
        int totalBytes = 0;
        for (Map.Entry<String, Object> entry : variables.entrySet()) {
            Object val = entry.getValue();
            if (val == null) {
                continue;
            }
            String encoded = VariableCodec.encode(val);
            int bytes = encoded == null ? 0 : encoded.getBytes(StandardCharsets.UTF_8).length;
            if (bytes > MAX_SINGLE_VALUE_BYTES) {
                throw new IllegalArgumentException(
                        "流程变量超出单值大小上限(" + MAX_SINGLE_VALUE_BYTES + "B): " + entry.getKey() + " (" + scene + ")");
            }
            totalBytes += bytes;
        }
        if (totalBytes > MAX_TOTAL_VARIABLES_BYTES) {
            throw new IllegalArgumentException(
                    "流程变量总大小超出热层上限(" + MAX_TOTAL_VARIABLES_BYTES + "B) (" + scene + ")");
        }
    }
}
