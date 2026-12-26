/** 模块说明：定义编译后的执行图节点定义。 */
package com.workflow.definition.model;

import com.workflow.common.enums.DesignationTriggerMode;
import com.workflow.common.enums.NodeType;
import com.workflow.common.enums.RecallStrategy;
import com.workflow.common.enums.SignStrategyType;

import java.util.List;

/**
 * 编译后的执行图节点定义，供 NodeExecutor 和 Kernel 查表使用。
 *
 * <p>连线信息已移出本节点，统一由 {@link RouteTable} 按节点 key 索引；
 * 本节点只保留节点自身的元数据（类型、签核策略、处理人、链深、自环上限、超时、子流程/多实例配置）。</p>
 */
public record ExecutionGraphNode(
         String nodeDefKey,
         NodeType nodeType,
         SignStrategyType signStrategyType,
         double percentageThreshold,
         int defaultChainDepth,
         String subProcessStartNodeKey,
         List<String> multiInstanceTargets,
         List<Long> assigneeIds,
         int loopGuard,
         TimeoutPolicy timeoutPolicy,
         SubProcessNodeConfig subProcessConfig,
         String routeStrategy,
         RecallStrategy recallStrategy,
         ReturnPolicyConfig returnPolicy,
         DesignationTriggerMode designationTriggerMode,
         List<DesignationRuleConfig> designations,
         AutomaticNodeConfig automaticConfig,
         NodeFormConfig formConfig) {

    /** 方法说明：校验并复制所有集合字段，保证编译产物不可变。 */
    public ExecutionGraphNode {
        if (nodeDefKey == null || nodeDefKey.isBlank()) {
            throw new IllegalArgumentException("nodeDefKey is required");
        }
        if (nodeType == null) {
            nodeType = NodeType.APPROVAL;
        }
        multiInstanceTargets = List.copyOf(multiInstanceTargets == null ? List.of() : multiInstanceTargets);
        assigneeIds = List.copyOf(assigneeIds == null ? List.of() : assigneeIds);
        timeoutPolicy = timeoutPolicy == null ? TimeoutPolicy.disabled() : timeoutPolicy;
        subProcessConfig = subProcessConfig == null ? SubProcessNodeConfig.empty() : subProcessConfig;
        // routeStrategy 可空：null 表示按节点类型回退到内置默认流向策略（start/并行/排他/包容/汇聚…）。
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

    /** 兼容 17 参构造器（无节点级表单权限配置）。 */
    public ExecutionGraphNode(
            String nodeDefKey,
            NodeType nodeType,
            SignStrategyType signStrategyType,
            double percentageThreshold,
            int defaultChainDepth,
            String subProcessStartNodeKey,
            List<String> multiInstanceTargets,
            List<Long> assigneeIds,
            int loopGuard,
            TimeoutPolicy timeoutPolicy,
            SubProcessNodeConfig subProcessConfig,
            String routeStrategy,
            RecallStrategy recallStrategy,
            ReturnPolicyConfig returnPolicy,
            DesignationTriggerMode designationTriggerMode,
            List<DesignationRuleConfig> designations,
            AutomaticNodeConfig automaticConfig) {
        this(nodeDefKey, nodeType, signStrategyType, percentageThreshold, defaultChainDepth,
                subProcessStartNodeKey, multiInstanceTargets, assigneeIds, loopGuard,
                timeoutPolicy, subProcessConfig, routeStrategy, recallStrategy,
                returnPolicy, designationTriggerMode, designations, automaticConfig, NodeFormConfig.empty());
    }

    /** 兼容 16 参构造器（无自动节点扩展配置，默认 AUTO/空）。 */
    public ExecutionGraphNode(
            String nodeDefKey,
            NodeType nodeType,
            SignStrategyType signStrategyType,
            double percentageThreshold,
            int defaultChainDepth,
            String subProcessStartNodeKey,
            List<String> multiInstanceTargets,
            List<Long> assigneeIds,
            int loopGuard,
            TimeoutPolicy timeoutPolicy,
            SubProcessNodeConfig subProcessConfig,
            String routeStrategy,
            RecallStrategy recallStrategy,
            ReturnPolicyConfig returnPolicy,
            DesignationTriggerMode designationTriggerMode,
            List<DesignationRuleConfig> designations) {
        this(nodeDefKey, nodeType, signStrategyType, percentageThreshold, defaultChainDepth,
                subProcessStartNodeKey, multiInstanceTargets, assigneeIds, loopGuard,
                timeoutPolicy, subProcessConfig, routeStrategy, recallStrategy,
                returnPolicy, designationTriggerMode, designations, AutomaticNodeConfig.empty());
    }

    /** 兼容 13 参构造器（无退回策略与动态指派配置）。 */
    public ExecutionGraphNode(
            String nodeDefKey,
            NodeType nodeType,
            SignStrategyType signStrategyType,
            double percentageThreshold,
            int defaultChainDepth,
            String subProcessStartNodeKey,
            List<String> multiInstanceTargets,
            List<Long> assigneeIds,
            int loopGuard,
            TimeoutPolicy timeoutPolicy,
            SubProcessNodeConfig subProcessConfig,
            String routeStrategy,
            RecallStrategy recallStrategy) {
        this(nodeDefKey, nodeType, signStrategyType, percentageThreshold, defaultChainDepth,
                subProcessStartNodeKey, multiInstanceTargets, assigneeIds, loopGuard,
                timeoutPolicy, subProcessConfig, routeStrategy, recallStrategy,
                ReturnPolicyConfig.defaultPolicy(), DesignationTriggerMode.LAST_APPROVER_ONLY, List.of());
    }

    /** 兼容 12 参构造器（无撤回策略，默认 SELF_ONLY）。 */
    public ExecutionGraphNode(
            String nodeDefKey,
            NodeType nodeType,
            SignStrategyType signStrategyType,
            double percentageThreshold,
            int defaultChainDepth,
            String subProcessStartNodeKey,
            List<String> multiInstanceTargets,
            List<Long> assigneeIds,
            int loopGuard,
            TimeoutPolicy timeoutPolicy,
            SubProcessNodeConfig subProcessConfig,
            String routeStrategy) {
        this(nodeDefKey, nodeType, signStrategyType, percentageThreshold, defaultChainDepth,
                subProcessStartNodeKey, multiInstanceTargets, assigneeIds, loopGuard,
                timeoutPolicy, subProcessConfig, routeStrategy, RecallStrategy.SELF_ONLY);
    }

    /** 兼容 11 参构造器（无路由策略，缺省按节点类型推断默认策略）。 */
    public ExecutionGraphNode(
            String nodeDefKey,
            NodeType nodeType,
            SignStrategyType signStrategyType,
            double percentageThreshold,
            int defaultChainDepth,
            String subProcessStartNodeKey,
            List<String> multiInstanceTargets,
            List<Long> assigneeIds,
            int loopGuard,
            TimeoutPolicy timeoutPolicy,
            SubProcessNodeConfig subProcessConfig) {
        this(nodeDefKey, nodeType, signStrategyType, percentageThreshold, defaultChainDepth,
                subProcessStartNodeKey, multiInstanceTargets, assigneeIds, loopGuard,
                timeoutPolicy, subProcessConfig, null, RecallStrategy.SELF_ONLY);
    }

    /** 方法说明：创建审批节点定义。 */
    public static ExecutionGraphNode approval(
            String nodeDefKey,
            SignStrategyType signStrategyType,
            double percentageThreshold,
            int defaultChainDepth,
            List<Long> assigneeIds) {
        return new ExecutionGraphNode(nodeDefKey, NodeType.APPROVAL, signStrategyType,
                percentageThreshold, defaultChainDepth, null, List.of(), assigneeIds, 0, null, null);
    }

    /** 方法说明：创建起始节点定义。 */
    public static ExecutionGraphNode start(String nodeDefKey, int defaultChainDepth) {
        return new ExecutionGraphNode(nodeDefKey, NodeType.START, null,
                1.0, defaultChainDepth, null, List.of(), List.of(), 0, null, null);
    }

    /** 方法说明：创建终止节点定义。 */
    public static ExecutionGraphNode end(String nodeDefKey) {
        return new ExecutionGraphNode(nodeDefKey, NodeType.END, null,
                1.0, 0, null, List.of(), List.of(), 0, null, null);
    }

    /** 方法说明：创建网关节点定义。 */
    public static ExecutionGraphNode gateway(String nodeDefKey, NodeType gatewayType) {
        return new ExecutionGraphNode(nodeDefKey, gatewayType, null,
                1.0, 0, null, List.of(), List.of(), 0, null, null);
    }

    /** 方法说明：创建子流程节点定义。 */
    public static ExecutionGraphNode subProcess(String nodeDefKey, String subProcessStartNodeKey) {
        return new ExecutionGraphNode(nodeDefKey, NodeType.SUBPROCESS, null,
                1.0, 0, subProcessStartNodeKey, List.of(), List.of(), 0, null, null);
    }

    /** 方法说明：创建多实例节点定义。 */
    public static ExecutionGraphNode multiInstance(String nodeDefKey, List<String> multiInstanceTargets) {
        return new ExecutionGraphNode(nodeDefKey, NodeType.MULTI_INSTANCE, null,
                1.0, 0, null, multiInstanceTargets, List.of(), 0, null, null);
    }

    /** 方法说明：判断当前节点是否为网关类型。 */
    public boolean isGateway() {
        return nodeType == NodeType.EXCLUSIVE_GATEWAY
                || nodeType == NodeType.INCLUSIVE_GATEWAY
                || nodeType == NodeType.PARALLEL_GATEWAY
                || nodeType == NodeType.JOIN_GATEWAY;
    }
}
