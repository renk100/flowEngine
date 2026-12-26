/** 模块说明：定义语义检查完成后的流程定义和可达性元数据。 */
package com.workflow.definition.compiler.pipeline;

import com.workflow.common.enums.TransitionMode;
import com.workflow.common.enums.VariableMode;
import com.workflow.definition.compiler.ast.DefinitionAst;
import com.workflow.definition.model.ProcessFormBinding;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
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
        boolean allowRecallAfterComplete,
        VariableMode variableMode,
        Set<String> declaredVariables,
        Map<String, Object> variableDefaults,
        ProcessFormBinding formBinding) {

    /** 兼容 11 参构造函数（无表单绑定）。 */
    public SemanticDefinition(
            Long processDefId, int version, String startNodeKey,
            List<DefinitionAst.NodeAst> nodes, Set<String> reachableNodeKeys,
            boolean allowImplicitPassEnd, TransitionMode transitionMode, boolean allowRecallAfterComplete,
            VariableMode variableMode, Set<String> declaredVariables,
            Map<String, Object> variableDefaults) {
        this(processDefId, version, startNodeKey, nodes, reachableNodeKeys, allowImplicitPassEnd,
                transitionMode, allowRecallAfterComplete, variableMode, declaredVariables, variableDefaults,
                ProcessFormBinding.empty());
    }

    /** 兼容旧构造函数：流转模式默认为同步。 */
    public SemanticDefinition(
            Long processDefId, int version, String startNodeKey,
            List<DefinitionAst.NodeAst> nodes, Set<String> reachableNodeKeys,
            boolean allowImplicitPassEnd) {
        this(processDefId, version, startNodeKey, nodes, reachableNodeKeys, allowImplicitPassEnd,
                TransitionMode.SYNC, false, VariableMode.LENIENT, Set.of(), Map.of());
    }

    /** 兼容旧构造函数：未声明终态撤回开关，默认 false。 */
    public SemanticDefinition(
            Long processDefId, int version, String startNodeKey,
            List<DefinitionAst.NodeAst> nodes, Set<String> reachableNodeKeys,
            boolean allowImplicitPassEnd, TransitionMode transitionMode) {
        this(processDefId, version, startNodeKey, nodes, reachableNodeKeys, allowImplicitPassEnd,
                transitionMode, false, VariableMode.LENIENT, Set.of(), Map.of());
    }

    /** 兼容 8 参构造函数（默认 LENIENT）。 */
    public SemanticDefinition(
            Long processDefId, int version, String startNodeKey,
            List<DefinitionAst.NodeAst> nodes, Set<String> reachableNodeKeys,
            boolean allowImplicitPassEnd, TransitionMode transitionMode, boolean allowRecallAfterComplete) {
        this(processDefId, version, startNodeKey, nodes, reachableNodeKeys, allowImplicitPassEnd,
                transitionMode, allowRecallAfterComplete, VariableMode.LENIENT, Set.of(), Map.of());
    }

    /** 方法说明：复制节点、可达集合与变量配置，避免优化阶段外的代码修改语义结果。 */
    public SemanticDefinition {
        nodes = List.copyOf(nodes == null ? List.of() : nodes);
        reachableNodeKeys = Set.copyOf(reachableNodeKeys == null ? Set.of() : reachableNodeKeys);
        if (transitionMode == null) {
            transitionMode = TransitionMode.SYNC;
        }
        if (variableMode == null) {
            variableMode = VariableMode.LENIENT;
        }
        declaredVariables = Set.copyOf(declaredVariables == null ? Set.of() : declaredVariables);
        variableDefaults = (variableDefaults == null || variableDefaults.isEmpty())
                ? Map.of() : Collections.unmodifiableMap(new LinkedHashMap<>(variableDefaults));
        if (formBinding == null) {
            formBinding = ProcessFormBinding.empty();
        }
    }
}