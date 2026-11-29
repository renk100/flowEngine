/** 模块说明：定义 Normalize 阶段之后的流程定义。 */
package com.workflow.definition.compiler.pipeline;

import com.workflow.common.enums.TransitionMode;
import com.workflow.definition.compiler.ast.DefinitionAst;

import java.util.List;

/**
 * Normalized compiler document.
 *
 * 依赖说明：
 * - 保留 AST 的结构化节点，补齐默认 start node。
 * - 后续语义检查阶段在该模型上完成键和边校验。
 */
public record NormalizedDefinition(
        Long processDefId,
        int version,
        String startNodeKey,
        List<DefinitionAst.NodeAst> nodes,
        boolean allowImplicitPassEnd,
        TransitionMode transitionMode,
        boolean allowRecallAfterComplete) {

    /** 兼容旧构造函数：流转模式默认为同步。 */
    public NormalizedDefinition(
            Long processDefId, int version, String startNodeKey,
            List<DefinitionAst.NodeAst> nodes, boolean allowImplicitPassEnd) {
        this(processDefId, version, startNodeKey, nodes, allowImplicitPassEnd, TransitionMode.SYNC, false);
    }

    /** 兼容旧构造函数：未声明终态撤回开关，默认 false。 */
    public NormalizedDefinition(
            Long processDefId, int version, String startNodeKey,
            List<DefinitionAst.NodeAst> nodes, boolean allowImplicitPassEnd, TransitionMode transitionMode) {
        this(processDefId, version, startNodeKey, nodes, allowImplicitPassEnd, transitionMode, false);
    }

    /** 方法说明：复制节点列表，保证规范化产物不可变。 */
    public NormalizedDefinition {
        nodes = List.copyOf(nodes == null ? List.of() : nodes);
        if (transitionMode == null) {
            transitionMode = TransitionMode.SYNC;
        }
    }
}