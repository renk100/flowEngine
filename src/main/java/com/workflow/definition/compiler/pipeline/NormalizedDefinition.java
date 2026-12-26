/** 模块说明：定义 Normalize 阶段之后的流程定义。 */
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
        boolean allowRecallAfterComplete,
        VariableMode variableMode,
        Set<String> declaredVariables,
        Map<String, Object> variableDefaults,
        ProcessFormBinding formBinding) {

    /** 兼容 10 参构造函数（无表单绑定）。 */
    public NormalizedDefinition(
            Long processDefId, int version, String startNodeKey,
            List<DefinitionAst.NodeAst> nodes, boolean allowImplicitPassEnd,
            TransitionMode transitionMode, boolean allowRecallAfterComplete,
            VariableMode variableMode, Set<String> declaredVariables,
            Map<String, Object> variableDefaults) {
        this(processDefId, version, startNodeKey, nodes, allowImplicitPassEnd, transitionMode,
                allowRecallAfterComplete, variableMode, declaredVariables, variableDefaults,
                ProcessFormBinding.empty());
    }

    /** 兼容旧构造函数：流转模式默认为同步。 */
    public NormalizedDefinition(
            Long processDefId, int version, String startNodeKey,
            List<DefinitionAst.NodeAst> nodes, boolean allowImplicitPassEnd) {
        this(processDefId, version, startNodeKey, nodes, allowImplicitPassEnd, TransitionMode.SYNC, false,
                VariableMode.LENIENT, Set.of(), Map.of());
    }

    /** 兼容旧构造函数：未声明终态撤回开关，默认 false。 */
    public NormalizedDefinition(
            Long processDefId, int version, String startNodeKey,
            List<DefinitionAst.NodeAst> nodes, boolean allowImplicitPassEnd, TransitionMode transitionMode) {
        this(processDefId, version, startNodeKey, nodes, allowImplicitPassEnd, transitionMode, false,
                VariableMode.LENIENT, Set.of(), Map.of());
    }

    /** 兼容 7 参构造函数（默认 LENIENT）。 */
    public NormalizedDefinition(
            Long processDefId, int version, String startNodeKey,
            List<DefinitionAst.NodeAst> nodes, boolean allowImplicitPassEnd,
            TransitionMode transitionMode, boolean allowRecallAfterComplete) {
        this(processDefId, version, startNodeKey, nodes, allowImplicitPassEnd, transitionMode,
                allowRecallAfterComplete, VariableMode.LENIENT, Set.of(), Map.of());
    }

    /** 方法说明：复制节点列表与变量配置，保证规范化产物不可变。 */
    public NormalizedDefinition {
        nodes = List.copyOf(nodes == null ? List.of() : nodes);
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