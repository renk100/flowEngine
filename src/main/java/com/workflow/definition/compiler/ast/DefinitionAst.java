/** 模块说明：定义 Workflow Compiler 的输入 AST。 */
package com.workflow.definition.compiler.ast;

import com.workflow.common.enums.DesignationTriggerMode;
import com.workflow.common.enums.EdgeTrigger;
import com.workflow.common.enums.NodeType;
import com.workflow.common.enums.RecallStrategy;
import com.workflow.common.enums.SignStrategyType;
import com.workflow.common.enums.TransitionMode;
import com.workflow.common.enums.VariableMode;
import com.workflow.definition.model.AutomaticNodeConfig;
import com.workflow.definition.model.DesignationRuleConfig;
import com.workflow.definition.model.NodeFormConfig;
import com.workflow.definition.model.ProcessFormBinding;
import com.workflow.definition.model.ReturnPolicyConfig;
import com.workflow.definition.model.TimeoutPolicy;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import com.workflow.definition.model.SubProcessNodeConfig;
import com.workflow.runtime.model.ForkGroupInfo;


/**
 * 解析后的流程定义 AST。
 *
 * <p>连线统一用 {@link EdgeAst} 表达，替代原先分散的 {@code transitions}（状态转移表）
 * 与 {@code branches}（条件分支表）两种写法。</p>
 */
public record DefinitionAst(
        Long processDefId,
        int version,
        String startNodeKey,
        List<NodeAst> nodes,
        boolean allowImplicitPassEnd,
        TransitionMode transitionMode,
        boolean allowRecallAfterComplete,
        VariableMode variableMode,
        Set<String> declaredVariables,
        Map<String, Object> variableDefaults,
        ProcessFormBinding formBinding) {

    /** 兼容 10 参构造函数（无表单绑定）。 */
    public DefinitionAst(Long processDefId, int version, String startNodeKey,
                         List<NodeAst> nodes, boolean allowImplicitPassEnd,
                         TransitionMode transitionMode, boolean allowRecallAfterComplete,
                         VariableMode variableMode, Set<String> declaredVariables,
                         Map<String, Object> variableDefaults) {
        this(processDefId, version, startNodeKey, nodes, allowImplicitPassEnd, transitionMode,
                allowRecallAfterComplete, variableMode, declaredVariables, variableDefaults,
                ProcessFormBinding.empty());
    }

    /** 兼容旧构造函数：默认不允许 PASS 无出线隐式补 END。 */
    public DefinitionAst(Long processDefId, int version, String startNodeKey, List<NodeAst> nodes) {
        this(processDefId, version, startNodeKey, nodes, false, TransitionMode.SYNC, false,
                VariableMode.LENIENT, Set.of(), Map.of());
    }

    /** 兼容旧构造函数（未声明流转模式，默认同步，保持既有测试/扩展方调用不变）。 */
    public DefinitionAst(Long processDefId, int version, String startNodeKey,
                         List<NodeAst> nodes, boolean allowImplicitPassEnd) {
        this(processDefId, version, startNodeKey, nodes, allowImplicitPassEnd, TransitionMode.SYNC, false,
                VariableMode.LENIENT, Set.of(), Map.of());
    }

    /** 兼容旧构造函数（未声明终态撤回开关，默认 false）。 */
    public DefinitionAst(Long processDefId, int version, String startNodeKey,
                         List<NodeAst> nodes, boolean allowImplicitPassEnd, TransitionMode transitionMode) {
        this(processDefId, version, startNodeKey, nodes, allowImplicitPassEnd, transitionMode, false,
                VariableMode.LENIENT, Set.of(), Map.of());
    }

    /** 兼容 7 参构造函数（默认 LENIENT 变量模式）。 */
    public DefinitionAst(Long processDefId, int version, String startNodeKey,
                         List<NodeAst> nodes, boolean allowImplicitPassEnd,
                         TransitionMode transitionMode, boolean allowRecallAfterComplete) {
        this(processDefId, version, startNodeKey, nodes, allowImplicitPassEnd, transitionMode,
                allowRecallAfterComplete, VariableMode.LENIENT, Set.of(), Map.of());
    }

    /** 方法说明：复制 AST 节点列表与变量配置，避免后续编译阶段被外部修改。 */
    public DefinitionAst {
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

    /**
     * 解析后的节点 AST。
     *
     * <p>连线经 {@code edges} 表达：无条件线、驳回线（trigger=REJECT）、条件线（condition）。</p>
     */
    public record NodeAst(
            String key,
            NodeType nodeType,
            SignStrategyType signStrategyType,
            double percentageThreshold,
            int defaultChainDepth,
            List<EdgeAst> edges,
            String subProcessStartNodeKey,
            List<String> multiInstanceTargets,
            List<Long> assigneeIds,
            int loopGuard,
            TimeoutPolicy timeoutPolicy,
            SubProcessNodeConfig subProcessConfig,
            ForkGroupInfo.JoinMode joinMode,
            String routeStrategy,
            RecallStrategy recallStrategy,
            ReturnPolicyConfig returnPolicy,
            DesignationTriggerMode designationTriggerMode,
            List<DesignationRuleConfig> designations,
            AutomaticNodeConfig automaticConfig,
            NodeFormConfig formConfig) {

        /** 方法说明：复制连线与集合字段，确保 AST 节点不可变。 */
        public NodeAst {
            // 校验节点标识与循环上限，复制集合字段并为缺省配置补默认值
            if (key == null || key.isBlank()) {
                throw new IllegalArgumentException("node key is required");
            }
            if (nodeType == null) {
                nodeType = NodeType.APPROVAL;
            }
            edges = List.copyOf(edges == null ? List.of() : edges);
            multiInstanceTargets = List.copyOf(multiInstanceTargets == null ? List.of() : multiInstanceTargets);
            assigneeIds = List.copyOf(assigneeIds == null ? List.of() : assigneeIds);
            timeoutPolicy = timeoutPolicy == null ? TimeoutPolicy.disabled() : timeoutPolicy;
            if (joinMode == null) {
                joinMode = ForkGroupInfo.JoinMode.WAIT_ALL;
            }
            routeStrategy = routeStrategy == null ? null : routeStrategy.trim();
            if (recallStrategy == null) {
                recallStrategy = RecallStrategy.SELF_ONLY;
            }
            if (returnPolicy == null) {
                returnPolicy = ReturnPolicyConfig.defaultPolicy();
            }
            if (designationTriggerMode == null) {
                designationTriggerMode = DesignationTriggerMode.LAST_APPROVER_ONLY;
            }
            designations = List.copyOf(designations == null ? List.of() : designations);
            if (automaticConfig == null) {
                automaticConfig = AutomaticNodeConfig.empty();
            }
            if (formConfig == null) {
                formConfig = NodeFormConfig.empty();
            }
            if (loopGuard < 0) {
                throw new IllegalArgumentException("loopGuard cannot be negative");
            }
        }

        /** 兼容 19 参构造器（无节点级表单权限配置）。 */
        public NodeAst(
                String key,
                NodeType nodeType,
                SignStrategyType signStrategyType,
                double percentageThreshold,
                int defaultChainDepth,
                List<EdgeAst> edges,
                String subProcessStartNodeKey,
                List<String> multiInstanceTargets,
                List<Long> assigneeIds,
                int loopGuard,
                TimeoutPolicy timeoutPolicy,
                SubProcessNodeConfig subProcessConfig,
                ForkGroupInfo.JoinMode joinMode,
                String routeStrategy,
                RecallStrategy recallStrategy,
                ReturnPolicyConfig returnPolicy,
                DesignationTriggerMode designationTriggerMode,
                List<DesignationRuleConfig> designations,
                AutomaticNodeConfig automaticConfig) {
            this(key, nodeType, signStrategyType, percentageThreshold, defaultChainDepth,
                    edges, subProcessStartNodeKey, multiInstanceTargets, assigneeIds,
                    loopGuard, timeoutPolicy, subProcessConfig, joinMode, routeStrategy, recallStrategy,
                    returnPolicy, designationTriggerMode, designations, automaticConfig, NodeFormConfig.empty());
        }

        /** 兼容 18 参构造器（无自动节点扩展配置，默认 AUTO/空）。 */
        public NodeAst(
                String key,
                NodeType nodeType,
                SignStrategyType signStrategyType,
                double percentageThreshold,
                int defaultChainDepth,
                List<EdgeAst> edges,
                String subProcessStartNodeKey,
                List<String> multiInstanceTargets,
                List<Long> assigneeIds,
                int loopGuard,
                TimeoutPolicy timeoutPolicy,
                SubProcessNodeConfig subProcessConfig,
                ForkGroupInfo.JoinMode joinMode,
                String routeStrategy,
                RecallStrategy recallStrategy,
                ReturnPolicyConfig returnPolicy,
                DesignationTriggerMode designationTriggerMode,
                List<DesignationRuleConfig> designations) {
            this(key, nodeType, signStrategyType, percentageThreshold, defaultChainDepth,
                    edges, subProcessStartNodeKey, multiInstanceTargets, assigneeIds,
                    loopGuard, timeoutPolicy, subProcessConfig, joinMode, routeStrategy, recallStrategy,
                    returnPolicy, designationTriggerMode, designations, AutomaticNodeConfig.empty());
        }

        /** 兼容 15 参构造器（无退回策略与动态指派配置）。 */
        public NodeAst(
                String key,
                NodeType nodeType,
                SignStrategyType signStrategyType,
                double percentageThreshold,
                int defaultChainDepth,
                List<EdgeAst> edges,
                String subProcessStartNodeKey,
                List<String> multiInstanceTargets,
                List<Long> assigneeIds,
                int loopGuard,
                TimeoutPolicy timeoutPolicy,
                SubProcessNodeConfig subProcessConfig,
                ForkGroupInfo.JoinMode joinMode,
                String routeStrategy,
                RecallStrategy recallStrategy) {
            this(key, nodeType, signStrategyType, percentageThreshold, defaultChainDepth,
                    edges, subProcessStartNodeKey, multiInstanceTargets, assigneeIds,
                    loopGuard, timeoutPolicy, subProcessConfig, joinMode, routeStrategy, recallStrategy,
                    ReturnPolicyConfig.defaultPolicy(), DesignationTriggerMode.LAST_APPROVER_ONLY, List.of());
        }

        /** 兼容 14 参构造器（无 recallStrategy，默认 SELF_ONLY）。 */
        public NodeAst(
                String key,
                NodeType nodeType,
                SignStrategyType signStrategyType,
                double percentageThreshold,
                int defaultChainDepth,
                List<EdgeAst> edges,
                String subProcessStartNodeKey,
                List<String> multiInstanceTargets,
                List<Long> assigneeIds,
                int loopGuard,
                TimeoutPolicy timeoutPolicy,
                SubProcessNodeConfig subProcessConfig,
                ForkGroupInfo.JoinMode joinMode,
                String routeStrategy) {
            this(key, nodeType, signStrategyType, percentageThreshold, defaultChainDepth,
                    edges, subProcessStartNodeKey, multiInstanceTargets, assigneeIds,
                    loopGuard, timeoutPolicy, subProcessConfig, joinMode, routeStrategy, RecallStrategy.SELF_ONLY);
        }

        /** 兼容 12 参构造器（无 joinMode / 无路由策略 / 无撤回策略，默认 WAIT_ALL 与 SELF_ONLY）。 */
        public NodeAst(
                String key,
                NodeType nodeType,
                SignStrategyType signStrategyType,
                double percentageThreshold,
                int defaultChainDepth,
                List<EdgeAst> edges,
                String subProcessStartNodeKey,
                List<String> multiInstanceTargets,
                List<Long> assigneeIds,
                int loopGuard,
                TimeoutPolicy timeoutPolicy,
                SubProcessNodeConfig subProcessConfig) {
            this(key, nodeType, signStrategyType, percentageThreshold, defaultChainDepth,
                    edges, subProcessStartNodeKey, multiInstanceTargets, assigneeIds,
                    loopGuard, timeoutPolicy, subProcessConfig,
                    ForkGroupInfo.JoinMode.WAIT_ALL, null, RecallStrategy.SELF_ONLY);
        }
    }

    /**
     * 连线 AST，保存原始条件表达式字符串与目标节点 key。
     *
     * <p>条件表达式在 GraphOptimize 阶段才编译为 ExpressionIR。</p>
     */
    public record EdgeAst(String targetNodeKey, EdgeTrigger trigger, String condition) {

        /** 方法说明：校验目标非空。 */
        public EdgeAst {
            if (targetNodeKey == null || targetNodeKey.isBlank()) {
                throw new IllegalArgumentException("edge targetNodeKey is required");
            }
        }

        /** 方法说明：是否无条件线（无触发词且无变量条件）。 */
        public boolean isUnconditional() {
            return trigger == null && (condition == null || condition.isBlank());
        }

        /** 方法说明：是否驳回线。 */
        public boolean isReject() {
            return trigger == EdgeTrigger.REJECT;
        }

        /** 方法说明：是否条件线。 */
        public boolean isConditional() {
            return condition != null && !condition.isBlank();
        }
    }
}
