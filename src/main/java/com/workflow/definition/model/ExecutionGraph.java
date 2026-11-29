/** 模块说明：流程引擎源码文件 ExecutionGraph.java。 */
package com.workflow.definition.model;

import java.util.Map;
import java.util.Optional;

/**
 * Minimal compiled process graph for JSON DSL-backed engine routing.
 */
public record ExecutionGraph(Long processDefId, int version, Map<String, ExecutionGraphNode> nodes) {

/** 方法说明：按节点定义键查询执行图中的节点定义。 */
    public Optional<ExecutionGraphNode> node(String nodeDefKey) {
        // Map.of 对 null 键直接抛 NPE，且信息不可读；显式判空让上游得到"节点定义缺失"的可诊断错误
        return nodeDefKey == null ? Optional.empty() : Optional.ofNullable(nodes.get(nodeDefKey));
    }
}
