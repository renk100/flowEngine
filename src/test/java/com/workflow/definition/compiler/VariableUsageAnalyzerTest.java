/** 模块说明：验证编译期变量路径分析、路径裁剪投影与 USED_ONLY 变量过滤语义。 */
package com.workflow.definition.compiler;

import com.workflow.common.enums.VariableMode;
import com.workflow.definition.model.CompiledDefinition;
import com.workflow.runtime.variable.VariableScopeFilter;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class VariableUsageAnalyzerTest {

    /** 方法说明：编译 USED_ONLY 流程定义时，准确提取边条件路径、子流程回写与自动节点读写变量。 */
    @Test
    void analyzesUsedPathsAcrossEdgesSubProcessAndAutomaticNodes() {
        String json = """
                {
                  "processDefId": 900,
                  "version": 1,
                  "startNodeKey": "start",
                  "variableMode": "USED_ONLY",
                  "declaredVariables": ["explicitFlag"],
                  "nodes": [
                    {
                      "key": "start",
                      "type": "START",
                      "edges": [
                        { "target": "svc", "condition": "customer.level == 'VIP' and sum(items.amount) > 1000" },
                        { "target": "end" }
                      ]
                    },
                    {
                      "key": "svc",
                      "type": "SERVICE_TASK",
                      "automatic": { "mode": "AUTO", "reads": ["dept.code"], "writes": ["riskScore"] },
                      "edges": [{ "target": "sub" }]
                    },
                    {
                      "key": "sub",
                      "type": "SUBPROCESS",
                      "subProcessKeys": ["childFlow"],
                      "writebackVariables": ["subResult"],
                      "edges": [{ "target": "end" }]
                    },
                    { "key": "end", "type": "END", "edges": [] }
                  ]
                }
                """;

        CompiledDefinition compiled = new JsonDefinitionCompiler().compileArtifacts(json);
        assertEquals(VariableMode.USED_ONLY, compiled.variableMode());
        assertTrue(compiled.usedVariablePaths().containsAll(
                Set.of("customer.level", "items.amount", "dept.code", "riskScore", "subResult", "explicitFlag")));
        assertTrue(compiled.usedVariableRoots().containsAll(
                Set.of("customer", "items", "dept", "riskScore", "subResult", "explicitFlag")));

        // 路径裁剪投影：只保留 customer.level 和 items.amount，丢弃无关字段与未引用根变量
        Map<String, Object> raw = Map.of(
                "customer", Map.of("level", "VIP", "address", "秘密地址", "phone", "13800000000"),
                "items", List.of(
                        Map.of("amount", 600, "desc", "忽略列1"),
                        Map.of("amount", 800, "desc", "忽略列2")),
                "unusedBigText", "不需要进变量的冗余文本",
                "explicitFlag", true);
        VariableScopeFilter.FilterResult filtered = VariableScopeFilter.filter(compiled, raw, "test");
        assertEquals(List.of("unusedBigText"), filtered.ignoredKeys());
        assertFalse(filtered.kept().containsKey("unusedBigText"));
        assertEquals(Map.of("level", "VIP"), filtered.kept().get("customer"));
        assertEquals(List.of(Map.of("amount", 600), Map.of("amount", 800)), filtered.kept().get("items"));
        assertEquals(true, filtered.kept().get("explicitFlag"));
    }

    /** 方法说明：默认 LENIENT 模式保留所有传入变量，确保老流程零破坏。 */
    @Test
    void lenientModeRetainsAllVariables() {
        String json = """
                {
                  "processDefId": 901,
                  "version": 1,
                  "startNodeKey": "start",
                  "nodes": [
                    { "key": "start", "type": "START", "edges": [{ "target": "end" }] },
                    { "key": "end", "type": "END", "edges": [] }
                  ]
                }
                """;
        CompiledDefinition compiled = new JsonDefinitionCompiler().compileArtifacts(json);
        assertEquals(VariableMode.LENIENT, compiled.variableMode());
        Map<String, Object> raw = Map.of("foo", "bar", "extra", 123);
        VariableScopeFilter.FilterResult filtered = VariableScopeFilter.filter(compiled, raw, "test");
        assertEquals(raw, filtered.kept());
        assertTrue(filtered.ignoredKeys().isEmpty());
    }

    /** 方法说明：USED_ONLY 下单变量超过 4KB 热层上限时必须明确拒绝，防止大对象混入 WAL。 */
    @Test
    void rejectsOversizedSingleVariableInThermalBudget() {
        String huge = "x".repeat(5000);
        assertThrows(IllegalArgumentException.class,
                () -> VariableScopeFilter.validateThermalBudget(Map.of("note", huge), "test"));
    }
}
