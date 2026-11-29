/** 模块说明：定义语义检查完成后的流程定义和可达性元数据。 */
package com.workflow.definition.compiler.pipeline;

import com.workflow.common.enums.TransitionMode;
import com.workflow.definition.compiler.ast.DefinitionAst;

import java.util.List;
import java.util.Set;

/**
 * Semantically checked compiler document.
 *
 * 依赖说明：
 * - 保留规范化节点。
 * - reachableNodeKeys 供优化阶段生成执行制品和清理死节点。
 */
public record SemanticDefinition(
        Long processDefId,
        int version,
        String startNodeKey,
        List<DefinitionAst.NodeAst> nodes,
        Set<String> reachableNodeKeys,
        boolean allowImplicitPassEnd,
        TransitionMode transitionMode,
        boolean allowRecallAfterComplete) {

    /** 兼容旧构造函数：流转模式默认为同步。 */
    public SemanticDefinition(
            Long processDefId, int version, String startNodeKey,
            List<DefinitionAst.NodeAst> nodes, Set<String> reachableNodeKeys,
            boolean allowImplicitPassEnd) {
        this(processDefId, version, startNodeKey, nodes, reachableNodeKeys, allowImplicitPassEnd,
                TransitionMode.SYNC, false);
    }

    /** 兼容旧构造函数：未声明终态撤回开关，默认 false。 */
    public SemanticDefinition(
            Long processDefId, int version, String startNodeKey,
            List<DefinitionAst.NodeAst> nodes, Set<String> reachableNodeKeys,
            boolean allowImplicitPassEnd, TransitionMode transitionMode) {
        this(processDefId, version, startNodeKey, nodes, reachableNodeKeys, allowImplicitPassEnd,
                transitionMode, false);
    }

    /** 方法说明：复制节点和可达集合，避免优化阶段外的代码修改语义结果。 */
    public SemanticDefinition {
        nodes = List.copyOf(nodes == null ? List.of() : nodes);
        reachableNodeKeys = Set.copyOf(reachableNodeKeys == null ? Set.of() : reachableNodeKeys);
        if (transitionMode == null) {
            transitionMode = TransitionMode.SYNC;
        }
    }
}