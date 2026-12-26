/** 模块说明：实现 Workflow Compiler 的语义检查阶段。 */
package com.workflow.definition.compiler.pipeline;

import com.workflow.common.enums.AutomaticHandlerMode;
import com.workflow.common.enums.DesignationType;
import com.workflow.common.enums.NodeType;
import com.workflow.common.enums.TransitionMode;
import com.workflow.definition.compiler.DefinitionCompileException;
import com.workflow.definition.compiler.ast.DefinitionAst;
import com.workflow.definition.model.AutomaticNodeConfig;
import com.workflow.definition.model.DesignationRuleConfig;
import com.workflow.definition.model.ReturnPolicyConfig;
import com.workflow.runtime.node.AutomaticHandlerRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * 执行语义检查和可达性分析。
 *
 * <p>连线统一由 {@link DefinitionAst.EdgeAst} 表达，校验目标存在性、排他网关唯一无条件线、
 * 正常完成（PASS）出线覆盖性，并做可达性与环路分析。</p>
 *
 * <p>同步模式（SYNC）额外校验"任意路径连续自动节点 ≤ {@link #SYNC_MAX_CONSECUTIVE_AUTO_NODES}"：
 * 运行时一次命令把整条自动链原子跑完，链长必须被内核链深预算（MAX_CHAIN_DEPTH）覆盖，
 * 否则合法定义也会在运行时撞预算卡死；该约束在画图/发布期拦截，而不是等到运行期。</p>
 */
public class SemanticCheckStage implements CompilerStage<NormalizedDefinition, SemanticDefinition> {
    private static final Logger log = LoggerFactory.getLogger(SemanticCheckStage.class);

    /**
     * 同步模式允许的最大连续自动节点数（沿任意路径）。
     * 为什么是"15 跳预算 - 1"：DefaultWorkflowKernel.MAX_CHAIN_DEPTH=16 是同步链的
     * 跟随预算（初始 dispatch 不计预算），连续 R 个自动节点需要 R 次跟随——第 16 个
     * 跟随节点自身发出的 MOVE 已无预算可跟，其目标节点会被静默搁置（同步模式卡死）。
     * 因此允许游程 ≤ 15，即游程 ≥ 16 时拒绝发布。两处常量必须保持一致。
     */
    static final int SYNC_MAX_CONSECUTIVE_AUTO_NODES = 16;

    /** 方法说明：返回当前编译阶段名称。 */
    @Override
    public String name() {
        return "SemanticCheck";
    }

    /** 方法说明：执行节点唯一性、连线目标、类型约束、PASS 出线和可达性检查。 */
    @Override
    public SemanticDefinition apply(NormalizedDefinition input) {
        Set<String> keys = new HashSet<>();
        for (DefinitionAst.NodeAst node : input.nodes()) {
            if (node.key() == null || node.key().isBlank()) {
                throw new DefinitionCompileException("node key is required");
            }
            if (!keys.add(node.key())) {
                throw new DefinitionCompileException("duplicate node key: " + node.key());
            }
            validateNodeType(node);
        }
        if (!keys.contains(input.startNodeKey())) {
            throw new DefinitionCompileException("start node not found: " + input.startNodeKey());
        }
        Map<String, DefinitionAst.NodeAst> nodeByKey = input.nodes().stream()
                .collect(Collectors.toUnmodifiableMap(DefinitionAst.NodeAst::key, node -> node));
        for (DefinitionAst.NodeAst node : input.nodes()) {
            validateEdges(node, keys, input.allowImplicitPassEnd());
            validateReturnPolicy(node, nodeByKey);
            validateDesignations(node, nodeByKey);
            validateAutomaticConfig(node);
        }
        rejectCycles(input.startNodeKey(), nodeByKey, new HashSet<>(), new HashSet<>());
        // 同步模式：任意路径连续自动节点必须被运行时链深预算覆盖，超限拒绝发布。
        // 异步模式下游由异步驱动分段续跑，不受单段链深约束，无需此校验（结构性检查仍全量执行）。
        if (input.transitionMode() == TransitionMode.SYNC) {
            rejectExcessiveAutoSegment(input.startNodeKey(), nodeByKey);
        }
        Set<String> reachable = reachableFrom(input.startNodeKey(), nodeByKey);
        log.debug("语义检查完成 reachableCount={}/{}", reachable.size(), input.nodes().size());
        return new SemanticDefinition(
                input.processDefId(),
                input.version(),
                input.startNodeKey(),
                input.nodes(),
                reachable,
                input.allowImplicitPassEnd(),
                input.transitionMode(),
                input.allowRecallAfterComplete(),
                input.variableMode(),
                input.declaredVariables(),
                input.variableDefaults(),
                input.formBinding());
    }

    /** 方法说明：校验自动节点（SCRIPT / SERVICE_TASK / TIMER）的 Java SPI / Bean / Class 扩展配置。 */
    private void validateAutomaticConfig(DefinitionAst.NodeAst node) {
        AutomaticNodeConfig cfg = node.automaticConfig();
        if (cfg == null || !cfg.isConfigured()) {
            return;
        }
        if (node.nodeType() != NodeType.SCRIPT
                && node.nodeType() != NodeType.SERVICE_TASK
                && node.nodeType() != NodeType.TIMER) {
            throw new DefinitionCompileException(
                    "automatic handler config is only supported on SCRIPT/SERVICE_TASK/TIMER nodes at node: " + node.key());
        }
        AutomaticHandlerMode mode = cfg.mode();
        if (mode != AutomaticHandlerMode.AUTO && (cfg.handler() == null || cfg.handler().isBlank())) {
            throw new DefinitionCompileException(
                    "automatic.handler is required for mode=" + mode + " at node: " + node.key());
        }
        if (mode == AutomaticHandlerMode.CLASS) {
            try {
                AutomaticHandlerRegistry.validateClassNameFormat(cfg.handler(), node.key());
            } catch (IllegalArgumentException invalid) {
                throw new DefinitionCompileException(invalid.getMessage(), invalid);
            }
        }
    }

    /** 方法说明：校验连线目标存在性、排他网关唯一无条件线、PASS 出线覆盖性。 */
    private void validateEdges(DefinitionAst.NodeAst node, Set<String> keys, boolean allowImplicitPassEnd) {
        for (DefinitionAst.EdgeAst edge : node.edges()) {
            if (!keys.contains(edge.targetNodeKey())) {
                throw new DefinitionCompileException(
                        "edge target not found: " + node.key() + " -> " + edge.targetNodeKey());
            }
        }
        // 多实例目标节点必须存在，自环时要求声明 loopGuard
        if (node.nodeType() == NodeType.MULTI_INSTANCE) {
            for (String target : node.multiInstanceTargets()) {
                if (target == null || target.isBlank() || !keys.contains(target)) {
                    throw new DefinitionCompileException(
                            "multiInstance target node not found: " + node.key() + " -> " + target);
                }
                if (target.equals(node.key()) && node.loopGuard() <= 0) {
                    throw new DefinitionCompileException(
                            "self loop requires loopGuard at node: " + node.key());
                }
            }
        }
        if (node.nodeType() == NodeType.SUBPROCESS
                && node.subProcessStartNodeKey() != null
                && !node.subProcessStartNodeKey().isBlank()) {
            if (!keys.contains(node.subProcessStartNodeKey())) {
                throw new DefinitionCompileException(
                        "subprocess start node not found: " + node.key() + " -> " + node.subProcessStartNodeKey());
            }
            if (node.subProcessStartNodeKey().equals(node.key()) && node.loopGuard() <= 0) {
                throw new DefinitionCompileException(
                        "self loop requires loopGuard at node: " + node.key());
            }
        }
        // 排他网关最多只能有一条无条件出线，保证路由目标唯一
        long unconditional = node.edges().stream().filter(DefinitionAst.EdgeAst::isUnconditional).count();
        if (node.nodeType() == NodeType.EXCLUSIVE_GATEWAY && unconditional > 1) {
            throw new DefinitionCompileException(
                    "EXCLUSIVE_GATEWAY cannot have multiple unconditional edges: " + node.key());
        }
        // END 无出线合法；MULTI_INSTANCE 用 multiInstanceTargets 表达出线，不要求 edges。
        if (node.nodeType() == NodeType.END || node.nodeType() == NodeType.MULTI_INSTANCE) {
            return;
        }
        boolean isGateway = node.nodeType() == NodeType.EXCLUSIVE_GATEWAY
                || node.nodeType() == NodeType.INCLUSIVE_GATEWAY
                || node.nodeType() == NodeType.PARALLEL_GATEWAY
                || node.nodeType() == NodeType.JOIN_GATEWAY;
        // START 与网关同规则：条件线也是合法出口（start 按排他语义求值表单字段路由，
        // 运行时要求字段命中；无任何出线仍拒绝发布）。
        boolean hasExit;
        if (isGateway || node.nodeType() == NodeType.START) {
            hasExit = !node.edges().isEmpty();
        } else {
            hasExit = unconditional > 0;
        }
        if (!hasExit && !allowImplicitPassEnd) {
            throw new DefinitionCompileException(
                    "node has no PASS (normal completion) outgoing edge: " + node.key()
                            + "（可配置 allowImplicitPassEnd=true 放宽为隐式 END）");
        }
    }

    /** 方法说明：校验退回策略配置的目标节点存在性、类型合法性与非自指约束。 */
    private void validateReturnPolicy(DefinitionAst.NodeAst node, Map<String, DefinitionAst.NodeAst> nodeByKey) {
        ReturnPolicyConfig policy = node.returnPolicy();
        if (policy == null) {
            return;
        }
        // ① 校验退回目标策略（若配置固定目标或手动白名单，均需存在、非自指且目标为审批/开始节点）
        if (policy.fixedTargetNodeKey() != null) {
            validateReturnTarget(node.key(), policy.fixedTargetNodeKey(), nodeByKey, "returnPolicy.fixedTargetNodeKey");
        }
        for (String targetKey : policy.allowedTargetNodeKeys()) {
            validateReturnTarget(node.key(), targetKey, nodeByKey, "returnPolicy.allowedTargetNodeKeys");
        }
    }

    /** 方法说明：校验退回目标不能是自身、必须存在且只能为审批节点或开始节点。 */
    private void validateReturnTarget(String sourceKey, String targetKey,
                                      Map<String, DefinitionAst.NodeAst> nodeByKey, String field) {
        if (sourceKey.equals(targetKey)) {
            throw new DefinitionCompileException(field + " cannot reference self node: " + sourceKey);
        }
        DefinitionAst.NodeAst target = nodeByKey.get(targetKey);
        if (target == null) {
            throw new DefinitionCompileException(field + " target not found: " + sourceKey + " -> " + targetKey);
        }
        if (target.nodeType() != NodeType.APPROVAL && target.nodeType() != NodeType.START) {
            throw new DefinitionCompileException(field + " target must be APPROVAL or START: "
                    + sourceKey + " -> " + targetKey + " (" + target.nodeType() + ")");
        }
    }

    /** 方法说明：校验动态指派规则的目标节点存在性、类型匹配、重复规则与排他网关单选约束。 */
    private void validateDesignations(DefinitionAst.NodeAst node, Map<String, DefinitionAst.NodeAst> nodeByKey) {
        if (node.designations() == null || node.designations().isEmpty()) {
            return;
        }
        if (node.nodeType() != NodeType.APPROVAL) {
            throw new DefinitionCompileException("designations are only supported on APPROVAL nodes: " + node.key());
        }
        Set<String> seenTargets = new HashSet<>();
        // 逐条校验指派目标：必填、非自指、不可重复且目标节点必须存在
        for (DesignationRuleConfig rule : node.designations()) {
            String targetKey = rule.targetNodeKey();
            if (targetKey == null || targetKey.isBlank()) {
                throw new DefinitionCompileException("designation targetNodeKey is required at node: " + node.key());
            }
            if (targetKey.equals(node.key())) {
                throw new DefinitionCompileException("designation cannot target self node: " + node.key());
            }
            if (!seenTargets.add(targetKey)) {
                throw new DefinitionCompileException(
                        "duplicate designation rule for target node: " + node.key() + " -> " + targetKey);
            }
            DefinitionAst.NodeAst target = nodeByKey.get(targetKey);
            if (target == null) {
                throw new DefinitionCompileException(
                        "designation target node not found: " + node.key() + " -> " + targetKey);
            }
            // 审批人指派只能指向审批节点；网关分支指派只能指向排他/包容网关，且排他网关必须单选
            if (rule.type() == DesignationType.ASSIGNEE) {
                if (target.nodeType() != NodeType.APPROVAL) {
                    throw new DefinitionCompileException(
                            "ASSIGNEE designation target must be APPROVAL: "
                                    + node.key() + " -> " + targetKey + " (" + target.nodeType() + ")");
                }
            } else if (rule.type() == DesignationType.GATEWAY_BRANCH) {
                if (target.nodeType() != NodeType.EXCLUSIVE_GATEWAY
                        && target.nodeType() != NodeType.INCLUSIVE_GATEWAY) {
                    throw new DefinitionCompileException(
                            "GATEWAY_BRANCH designation target must be EXCLUSIVE_GATEWAY or INCLUSIVE_GATEWAY: "
                                    + node.key() + " -> " + targetKey + " (" + target.nodeType() + ")");
                }
                if (target.nodeType() == NodeType.EXCLUSIVE_GATEWAY && rule.multiple()) {
                    throw new DefinitionCompileException(
                            "EXCLUSIVE_GATEWAY designation cannot allow multiple branches: "
                                    + node.key() + " -> " + targetKey);
                }
            }
        }
    }

    /** 方法说明：按节点类型校验类型特定字段是否完整。 */
    private void validateNodeType(DefinitionAst.NodeAst node) {
        switch (node.nodeType()) {
            case APPROVAL -> {
                if (node.signStrategyType() == null) {
                    throw new DefinitionCompileException(
                            "APPROVAL node requires strategy: " + node.key());
                }
            }
            case SUBPROCESS -> {
                boolean instanceMode = node.subProcessConfig() != null && node.subProcessConfig().isInstanceMode();
                if (!instanceMode && (node.subProcessStartNodeKey() == null || node.subProcessStartNodeKey().isBlank())) {
                    throw new DefinitionCompileException(
                            "SUBPROCESS node requires subProcessStartNodeKey or instance mode config: " + node.key());
                }
            }
            case MULTI_INSTANCE -> {
                if (node.multiInstanceTargets() == null || node.multiInstanceTargets().isEmpty()) {
                    throw new DefinitionCompileException(
                            "MULTI_INSTANCE node requires multiInstanceTargets: " + node.key());
                }
            }
            default -> {
                // 条件线必须带非空条件由 GraphOptimize 编译期校验；此处对无分支节点不做额外要求。
            }
        }
    }

    /** 方法说明：从开始节点遍历所有可达节点，为后续死节点清理提供依据。 */
    private Set<String> reachableFrom(String startNodeKey, Map<String, DefinitionAst.NodeAst> nodeByKey) {
        Set<String> reachable = new LinkedHashSet<>();
        visit(startNodeKey, nodeByKey, reachable);
        return reachable;
    }

    /** 方法说明：递归访问节点出线目标；重复节点直接跳过以支持后续合法循环分析。 */
    private void visit(String key, Map<String, DefinitionAst.NodeAst> nodeByKey, Set<String> reachable) {
        if (!reachable.add(key)) {
            return;
        }
        DefinitionAst.NodeAst node = nodeByKey.get(key);
        if (node != null) {
            node.edges().forEach(edge -> visit(edge.targetNodeKey(), nodeByKey, reachable));
            if (node.subProcessStartNodeKey() != null) {
                visit(node.subProcessStartNodeKey(), nodeByKey, reachable);
            }
            node.multiInstanceTargets().forEach(target -> visit(target, nodeByKey, reachable));
        }
    }

    /** 方法说明：使用递归访问栈检测静态环路，当前先拒绝所有自动流转环。 */
    private void rejectCycles(
            String key,
            Map<String, DefinitionAst.NodeAst> nodeByKey,
            Set<String> visiting,
            Set<String> visited) {
        if (visited.contains(key)) {
            return;
        }
        // 发现回环：仅当环节点声明了 loopGuard 循环上限时放行，否则拒绝编译
        if (!visiting.add(key)) {
            DefinitionAst.NodeAst cycleNode = nodeByKey.get(key);
            if (cycleNode == null || cycleNode.loopGuard() <= 0) {
                throw new DefinitionCompileException("static cycle detected at node: " + key);
            }
            return;
        }
        DefinitionAst.NodeAst node = nodeByKey.get(key);
        if (node != null) {
            node.edges().forEach(edge -> {
                // 自环单独校验 loopGuard，避免递归回访自身
                if (edge.targetNodeKey().equals(key)) {
                    requireLoopGuard(key, node);
                    return;
                }
                rejectCycles(edge.targetNodeKey(), nodeByKey, visiting, visited);
            });
        }
        visiting.remove(key);
        visited.add(key);
    }

    /** 方法说明：自环节点必须声明 loopGuard 循环上限，否则运行时无限循环。 */
    private void requireLoopGuard(String key, DefinitionAst.NodeAst node) {
        if (node.loopGuard() <= 0) {
            throw new DefinitionCompileException(
                    "self loop requires loopGuard at node: " + key);
        }
    }

    /**
     * 方法说明：校验同步模式自动段长度——沿所有路径计算连续"自动流转节点"的最大游程，
     * 超过 {@link #SYNC_MAX_CONSECUTIVE_AUTO_NODES} 即拒绝发布。
     *
     * <p>游程语义与运行时链深预算对齐：只有"dispatch 即自动发出 MOVE 信号"的节点
     * （排他/包容/汇聚网关、服务/脚本/定时任务）持续消耗链深；阻断节点（审批等人、
     * END 终止、并行网关/子流程/多实例走独立子 Token 预算）重置游程。
     * 自环节点按 loopGuard 折算（每转一圈多消耗一跳）。</p>
     */
    private void rejectExcessiveAutoSegment(
            String startNodeKey, Map<String, DefinitionAst.NodeAst> nodeByKey) {
        dfsAutoSegment(startNodeKey, nodeByKey, 0, new HashSet<>());
    }

    /** 方法说明：DFS 累计当前路径的连续自动节点游程；自环折算 loopGuard 后不递归（防死循环）。 */
    private void dfsAutoSegment(String key, Map<String, DefinitionAst.NodeAst> nodeByKey,
                                int currentRun, Set<String> onPath) {
        DefinitionAst.NodeAst node = nodeByKey.get(key);
        // 图中已无环（rejectCycles 保证除自环外无环），onPath 仅作防御性兜底
        if (node == null || !onPath.add(key)) {
            return;
        }
        try {
            boolean emitsMove = emitsMoveOnDispatch(node);
            int contribution = 0;
            if (emitsMove) {
                // 自环节点每次回流多消耗一跳：经过次数 = 1（首访）+ loopGuard（允许的回合数）
                contribution = hasSelfLoop(node) ? 1 + node.loopGuard() : 1;
            }
            int run = currentRun + contribution;
            if (run >= SYNC_MAX_CONSECUTIVE_AUTO_NODES) {
                throw new DefinitionCompileException(
                        "consecutive auto-flow nodes exceed limit: " + (SYNC_MAX_CONSECUTIVE_AUTO_NODES - 1)
                                + " at node: " + key + "（连续自动节点/网关过多，请拆分审批点或改为 ASYNC 模式）");
            }
            // 非 MOVE 节点（审批/并行网关/子流程等）打断游程：下游子 Token 各有独立预算
            int childRun = emitsMove ? run : 0;
            for (DefinitionAst.EdgeAst edge : node.edges()) {
                if (edge.targetNodeKey().equals(key)) {
                    // 自环贡献已在 contribution 折算，不再递归
                    continue;
                }
                dfsAutoSegment(edge.targetNodeKey(), nodeByKey, childRun, onPath);
            }
        } finally {
            onPath.remove(key);
        }
    }

    /** 方法说明：判断节点 dispatch 后是否自动发出 MOVE 信号（持续消耗主链链深）。
     * 注意：START 不计入游程——它是每次调度的免费初始 dispatch，从不消耗跟随预算；
     * 若把 START 计入，会把"start + 15 网关"这类合法定义误判超限。 */
    private boolean emitsMoveOnDispatch(DefinitionAst.NodeAst node) {
        return switch (node.nodeType()) {
            // 排他/包容网关单目标、汇聚网关汇聚完成、服务/脚本/定时任务：dispatch 即 MOVE
            case EXCLUSIVE_GATEWAY, INCLUSIVE_GATEWAY, JOIN_GATEWAY,
                 SERVICE_TASK, SCRIPT, TIMER -> true;
            // 审批（等人）、END（终止）、并行网关/子流程/多实例（FORK/SPAWN 走独立子预算）、
            // START（免费初始 dispatch）：打断或不计入游程
            case APPROVAL, END, PARALLEL_GATEWAY, SUBPROCESS, MULTI_INSTANCE, START -> false;
        };
    }

    /** 方法说明：判断节点是否有指向自身的连线（自环，编译期已要求声明 loopGuard）。 */
    private boolean hasSelfLoop(DefinitionAst.NodeAst node) {
        return node.edges().stream().anyMatch(edge -> edge.targetNodeKey().equals(node.key()));
    }
}
