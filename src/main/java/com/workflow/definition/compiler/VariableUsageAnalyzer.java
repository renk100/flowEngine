/** 模块说明：编译期流程变量路径使用分析与按路径裁剪投影工具。 */
package com.workflow.definition.compiler;

import com.workflow.definition.model.AutomaticNodeConfig;
import com.workflow.definition.model.Edge;
import com.workflow.definition.model.ExecutionGraphNode;
import com.workflow.definition.model.SubProcessNodeConfig;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * 静态分析流程定义真正引用到的变量路径集合，用于：
 * <ul>
 *   <li>{@code USED_ONLY} 模式下过滤未引用变量；</li>
 *   <li>表单 → 流程变量的路径裁剪投影（如只投影 {@code customer.level} 或 {@code items.amount}）；</li>
 *   <li>版本升级时计算 {@code usedVariables(v2) - usedVariables(v1)} 新增待回填集合。</li>
 * </ul>
 */
public final class VariableUsageAnalyzer {

    private VariableUsageAnalyzer() {
    }

    /** 分析结果：完整路径集合与根变量名集合。 */
    public record UsageReport(Set<String> usedPaths, Set<String> usedRoots) {
        public UsageReport {
            usedPaths = Collections.unmodifiableSet(new LinkedHashSet<>(usedPaths == null ? Set.of() : usedPaths));
            usedRoots = Collections.unmodifiableSet(new LinkedHashSet<>(usedRoots == null ? Set.of() : usedRoots));
        }

        public static UsageReport empty() {
            return new UsageReport(Set.of(), Set.of());
        }
    }

    /** 方法说明：汇总可达节点、编译后边条件、子流程回写、自动节点读写及显式声明的变量路径。 */
    public static UsageReport analyze(Map<String, ExecutionGraphNode> graphNodes,
                                      Map<String, List<Edge>> edgesByNode,
                                      Set<String> declaredVariables,
                                      Map<String, Object> variableDefaults) {
        Set<String> paths = new LinkedHashSet<>();
        if (declaredVariables != null) {
            declaredVariables.stream().filter(VariableUsageAnalyzer::isValid).map(String::trim).forEach(paths::add);
        }
        if (variableDefaults != null) {
            variableDefaults.keySet().stream().filter(VariableUsageAnalyzer::isValid).map(String::trim).forEach(paths::add);
        }
        if (edgesByNode != null) {
            for (List<Edge> edges : edgesByNode.values()) {
                for (Edge edge : edges) {
                    if (edge.condition() != null) {
                        edge.condition().referencedPaths().stream()
                                .filter(VariableUsageAnalyzer::isValid)
                                .forEach(paths::add);
                    }
                }
            }
        }
        if (graphNodes != null) {
            for (ExecutionGraphNode node : graphNodes.values()) {
                SubProcessNodeConfig sub = node.subProcessConfig();
                if (sub != null && sub.writebackVariables() != null) {
                    sub.writebackVariables().stream()
                            .filter(VariableUsageAnalyzer::isValid)
                            .map(String::trim)
                            .forEach(paths::add);
                }
                AutomaticNodeConfig auto = node.automaticConfig();
                if (auto != null) {
                    auto.reads().stream().filter(VariableUsageAnalyzer::isValid).forEach(paths::add);
                    auto.writes().stream().filter(VariableUsageAnalyzer::isValid).forEach(paths::add);
                }
            }
        }
        return fromPaths(paths);
    }

    /** 方法说明：由路径集合派生对应的根变量名集合。 */
    public static UsageReport fromPaths(Set<String> paths) {
        Set<String> roots = new LinkedHashSet<>();
        for (String p : paths) {
            int dot = p.indexOf('.');
            roots.add(dot > 0 ? p.substring(0, dot) : p);
        }
        return new UsageReport(paths, roots);
    }

    /**
     * 方法说明：按 {@code usedPaths} 对原始变量 Map 进行路径级裁剪。
     * <ul>
     *   <li>若 {@code usedPaths} 包含精确根键 {@code customer}，保留完整值；</li>
     *   <li>若只包含子路径 {@code customer.level} 或 {@code items.amount}，则裁剪 Map / List&lt;Map&gt; 仅留被引用的列。</li>
     * </ul>
     */
    public static Map<String, Object> pruneToUsedPaths(Map<String, Object> rawVariables, Set<String> usedPaths) {
        if (rawVariables == null || rawVariables.isEmpty() || usedPaths == null || usedPaths.isEmpty()) {
            return Map.of();
        }
        Map<String, Set<String>> subPathsByRoot = groupByRoot(usedPaths);
        Map<String, Object> pruned = new LinkedHashMap<>();
        for (Map.Entry<String, Object> entry : rawVariables.entrySet()) {
            String key = entry.getKey();
            Set<String> subs = subPathsByRoot.get(key);
            if (subs == null) {
                continue;
            }
            Object value = entry.getValue();
            if (subs.contains("")) {
                pruned.put(key, value);
            } else {
                pruned.put(key, pruneValue(value, subs));
            }
        }
        return pruned;
    }

    /** 方法说明：按指定根变量及其引用路径集合裁剪单个变量值。 */
    public static Object pruneSingleRoot(String rootKey, Object value, Set<String> usedPaths) {
        if (rootKey == null || usedPaths == null || usedPaths.isEmpty()) {
            return null;
        }
        Set<String> subs = new LinkedHashSet<>();
        String prefix = rootKey + ".";
        for (String p : usedPaths) {
            if (p.equals(rootKey)) {
                return value;
            }
            if (p.startsWith(prefix)) {
                subs.add(p.substring(prefix.length()));
            }
        }
        return subs.isEmpty() ? null : pruneValue(value, subs);
    }

    private static Object pruneValue(Object value, Set<String> relPaths) {
        if (value == null) {
            return null;
        }
        if (relPaths.contains("")) {
            return value;
        }
        if (value instanceof Map<?, ?> map) {
            Map<String, Set<String>> grouped = groupByRoot(relPaths);
            Map<String, Object> out = new LinkedHashMap<>();
            for (Map.Entry<String, Set<String>> entry : grouped.entrySet()) {
                String childKey = entry.getKey();
                if (!map.containsKey(childKey)) {
                    continue;
                }
                Object childVal = map.get(childKey);
                out.put(childKey, entry.getValue().contains("") ? childVal : pruneValue(childVal, entry.getValue()));
            }
            return out;
        }
        if (value instanceof Collection<?> col) {
            List<Object> out = new ArrayList<>(col.size());
            for (Object item : col) {
                out.add(pruneValue(item, relPaths));
            }
            return out;
        }
        return value;
    }

    private static Map<String, Set<String>> groupByRoot(Set<String> paths) {
        Map<String, Set<String>> grouped = new LinkedHashMap<>();
        for (String p : paths) {
            if (!isValid(p)) {
                continue;
            }
            int dot = p.indexOf('.');
            if (dot < 0) {
                grouped.computeIfAbsent(p, k -> new LinkedHashSet<>()).add("");
            } else {
                grouped.computeIfAbsent(p.substring(0, dot), k -> new LinkedHashSet<>()).add(p.substring(dot + 1));
            }
        }
        return grouped;
    }

    private static boolean isValid(String s) {
        return s != null && !s.isBlank();
    }
}
