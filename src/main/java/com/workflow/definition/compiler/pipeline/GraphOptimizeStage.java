/** 模块说明：实现 Workflow Compiler 的图优化和执行制品生成阶段。 */
package com.workflow.definition.compiler.pipeline;

import com.workflow.common.enums.EdgeTrigger;
import com.workflow.common.enums.NodeType;
import com.workflow.common.enums.RecallStrategy;
import com.workflow.definition.compiler.DefinitionCompileException;
import com.workflow.definition.compiler.ExpressionParser;
import com.workflow.definition.compiler.VariableUsageAnalyzer;
import com.workflow.definition.compiler.ast.DefinitionAst;
import com.workflow.definition.model.CapabilityTable;
import com.workflow.definition.model.CompiledDefinition;
import com.workflow.definition.model.Edge;
import com.workflow.definition.model.ExecutionGraph;
import com.workflow.definition.model.ExecutionGraphNode;
import com.workflow.definition.model.JoinDependency;
import com.workflow.definition.model.RouteTable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import com.workflow.definition.model.ExpressionIR;
import com.workflow.runtime.model.ForkGroupInfo;


/**
 * 从语义检查后的流程定义生成不可变执行制品。
 *
 * <p>连线统一编译为 {@link Edge}，产出 {@link RouteTable}；审批节点驳回无显式线时隐式补 END
 * （END 选取=可达 END 按 key 序第一个），显式拒绝线优先；PASS 无出线且定义允许时隐式补 END；
 * Join 汇聚依赖由入边统计推导。</p>
 */
public class GraphOptimizeStage implements CompilerStage<SemanticDefinition, CompiledDefinition> {
    private static final Logger log = LoggerFactory.getLogger(GraphOptimizeStage.class);

    /** 方法说明：返回当前编译阶段名称。 */
    @Override
    public String name() {
        return "GraphOptimize";
    }

    /** 方法说明：按节点类型生成执行图、路由决策表与 Join 依赖，并完成隐式 END 补线。 */
    @Override
    public CompiledDefinition apply(SemanticDefinition input) {
        Map<String, ExecutionGraphNode> graphNodes = new HashMap<>();
        Map<String, List<Edge>> edgesByNode = new HashMap<>();
        Map<String, List<String>> capabilities = new HashMap<>();
        JoinDependency joinDependency = JoinDependency.empty();
        Map<String, JoinDependency> joinDependencies = new HashMap<>();

        // 只为可达节点构建执行图、能力表与编译后出边，不可达死节点直接跳过
        for (DefinitionAst.NodeAst node : input.nodes()) {
            if (!input.reachableNodeKeys().contains(node.key())) {
                log.debug("跳过不可达死节点 key={}", node.key());
                continue;
            }
            graphNodes.put(node.key(), buildGraphNode(node));
            capabilities.put(node.key(), capabilitiesFor(node));
            edgesByNode.put(node.key(), new ArrayList<>(compileEdges(node)));
        }

        // 选取隐式 END 并补齐缺失的驳回/正常完成出线
        String implicitEndKey = implicitEndKey(input.reachableNodeKeys(), graphNodes);
        injectImplicitEdges(input, graphNodes, edgesByNode, implicitEndKey);

        // 为汇聚网关生成入边计数与等待模式，并记录首个 Join 依赖作为主依赖
        for (DefinitionAst.NodeAst node : input.nodes()) {
            if (node.nodeType() == NodeType.JOIN_GATEWAY) {
                int required = countIncomingEdges(node.key(), input.nodes());
                JoinDependency dependency = new JoinDependency(node.key(), required, joinMode(node));
                joinDependencies.put(node.key(), dependency);
                if (joinDependency.targetNodeKey() == null) {
                    joinDependency = dependency;
                }
                log.debug("生成 Join 依赖 nodeKey={} requiredCount={} joinMode={} totalJoinNodes={}",
                        node.key(), required, dependency.joinMode(), joinDependencies.size());
            }
        }

        // 冻结节点映射、路由表与能力表，执行编译期变量路径静态分析，输出不可变编译制品
        Map<String, List<Edge>> immutableEdges = new HashMap<>();
        edgesByNode.forEach((key, list) -> immutableEdges.put(key, List.copyOf(list)));
        VariableUsageAnalyzer.UsageReport usage = VariableUsageAnalyzer.analyze(
                graphNodes, immutableEdges, input.declaredVariables(), input.variableDefaults());
        return new CompiledDefinition(
                new ExecutionGraph(input.processDefId(), input.version(), Map.copyOf(graphNodes)),
                input.startNodeKey(),
                new RouteTable(Map.copyOf(immutableEdges)),
                joinDependency,
                Map.copyOf(joinDependencies),
                input.reachableNodeKeys(),
                List.of("Normalize", "SemanticCheck", "GraphOptimize"),
                new CapabilityTable(Map.copyOf(capabilities)),
                implicitEndKey,
                input.transitionMode(),
                input.allowRecallAfterComplete(),
                input.variableMode(),
                input.declaredVariables(),
                input.variableDefaults(),
                usage.usedPaths(),
                usage.usedRoots(),
                input.formBinding());
    }

    /** 方法说明：将连线 AST 编译为 Edge，条件表达式解析为 ExpressionIR。 */
    private List<Edge> compileEdges(DefinitionAst.NodeAst node) {
        List<Edge> edges = new ArrayList<>();
        for (DefinitionAst.EdgeAst edgeAst : node.edges()) {
            ExpressionIR ir =
                    edgeAst.isConditional() ? ExpressionParser.compile(edgeAst.condition()) : null;
            edges.add(new Edge(edgeAst.targetNodeKey(), edgeAst.trigger(), ir));
        }
        return edges;
    }

    /** 方法说明：计算隐式 END 目标（可达 END 节点按 key 序第一个）。 */
    private String implicitEndKey(Set<String> reachable, Map<String, ExecutionGraphNode> nodes) {
        return reachable.stream()
                .filter(key -> nodes.get(key) != null && nodes.get(key).nodeType() == NodeType.END)
                .sorted()
                .findFirst()
                .orElse(null);
    }

    /** 方法说明：为审批节点驳回无显式线时隐式补 END（WARN），为 PASS 无出线（允许时）隐式补 END。 */
    private void injectImplicitEdges(
            SemanticDefinition input,
            Map<String, ExecutionGraphNode> graphNodes,
            Map<String, List<Edge>> edgesByNode,
            String implicitEndKey) {
        for (DefinitionAst.NodeAst node : input.nodes()) {
            if (!input.reachableNodeKeys().contains(node.key())) {
                continue;
            }
            List<Edge> edges = edgesByNode.get(node.key());
            if (edges == null) {
                continue;
            }
            // 审批节点驳回无显式线 → 隐式 END + WARN
            if (node.nodeType() == NodeType.APPROVAL
                    && edges.stream().noneMatch(Edge::isReject)) {
                if (implicitEndKey == null) {
                    throw new DefinitionCompileException(
                            "APPROVAL node has no REJECT edge and no END node to default to: " + node.key());
                }
                edges.add(new Edge(implicitEndKey, EdgeTrigger.REJECT, null));
                log.debug("审批节点驳回无显式线，隐式补 REJECT->{} node={}", implicitEndKey, node.key());
            }
            // PASS 无出线（仅当 allowImplicitPassEnd）→ 隐式 END
            boolean hasExit = hasPassExit(node, edges);
            if (!hasExit && input.allowImplicitPassEnd()) {
                if (implicitEndKey == null) {
                    throw new DefinitionCompileException(
                            "node has no PASS edge and no END node to default to: " + node.key());
                }
                edges.add(new Edge(implicitEndKey, null, null));
                log.debug("节点正常完成无出线，隐式补 PASS->{} node={}", implicitEndKey, node.key());
            }
        }
    }

    /** 方法说明：判断节点是否有正常完成（PASS）出线（网关看全部出线，非网关看无条件线）。 */
    private boolean hasPassExit(DefinitionAst.NodeAst node, List<Edge> edges) {
        if (node.nodeType() == NodeType.END || node.nodeType() == NodeType.MULTI_INSTANCE) {
            return true;
        }
        boolean isGateway = node.nodeType() == NodeType.EXCLUSIVE_GATEWAY
                || node.nodeType() == NodeType.INCLUSIVE_GATEWAY
                || node.nodeType() == NodeType.PARALLEL_GATEWAY
                || node.nodeType() == NodeType.JOIN_GATEWAY;
        if (isGateway) {
            return !edges.isEmpty();
        }
        return edges.stream().anyMatch(Edge::isUnconditional);
    }

    /** 方法说明：按节点类型生成编译期能力标签，运行时无需重新解释 DSL。 */
    private List<String> capabilitiesFor(DefinitionAst.NodeAst node) {
        return switch (node.nodeType()) {
            case START -> List.of("START", "AUTO_TRANSITION");
            case END -> List.of("END", "TERMINAL");
            case APPROVAL -> List.of("APPROVAL", "TASK", "PLANNER", "EXECUTOR");
            case EXCLUSIVE_GATEWAY, INCLUSIVE_GATEWAY, PARALLEL_GATEWAY, JOIN_GATEWAY ->
                    List.of("GATEWAY", "ROUTING");
            case SUBPROCESS -> List.of("SCOPE", "SUB_PROCESS");
            case MULTI_INSTANCE -> List.of("SCOPE", "MULTI_INSTANCE", "FORK", "JOIN");
            case SERVICE_TASK, SCRIPT, TIMER -> List.of(node.nodeType().name(), "AUTO_TRANSITION");
        };
    }

    /** 方法说明：按节点类型构建对应的 ExecutionGraphNode（不含连线信息）。 */
    private ExecutionGraphNode buildGraphNode(DefinitionAst.NodeAst node) {
        return switch (node.nodeType()) {
            case START -> new ExecutionGraphNode(node.key(), NodeType.START, null, 1.0,
                    node.defaultChainDepth(), null, List.of(), List.of(), node.loopGuard(), node.timeoutPolicy(),
                    null, node.routeStrategy());
            case END -> ExecutionGraphNode.end(node.key());
            case APPROVAL -> new ExecutionGraphNode(node.key(), NodeType.APPROVAL, node.signStrategyType(),
                    node.percentageThreshold(), node.defaultChainDepth(), null,
                    List.of(), node.assigneeIds(), node.loopGuard(), node.timeoutPolicy(),
                    null, node.routeStrategy(), node.recallStrategy(),
                    node.returnPolicy(), node.designationTriggerMode(), node.designations(),
                    node.automaticConfig(), node.formConfig());
            case EXCLUSIVE_GATEWAY, INCLUSIVE_GATEWAY, PARALLEL_GATEWAY, JOIN_GATEWAY ->
                    new ExecutionGraphNode(node.key(), node.nodeType(), null, 1.0,
                            node.defaultChainDepth(), null, List.of(), List.of(), node.loopGuard(), node.timeoutPolicy(),
                            null, node.routeStrategy());
            case SERVICE_TASK, SCRIPT, TIMER -> new ExecutionGraphNode(node.key(), node.nodeType(), null, 1.0,
                    node.defaultChainDepth(), null, List.of(), List.of(), node.loopGuard(), node.timeoutPolicy(),
                    null, node.routeStrategy(), node.recallStrategy(), node.returnPolicy(),
                    node.designationTriggerMode(), node.designations(), node.automaticConfig());
            case SUBPROCESS -> new ExecutionGraphNode(node.key(), NodeType.SUBPROCESS, null, 1.0,
                    node.defaultChainDepth(), node.subProcessStartNodeKey(), List.of(), List.of(),
                    node.loopGuard(), node.timeoutPolicy(), node.subProcessConfig(), node.routeStrategy());
            case MULTI_INSTANCE -> new ExecutionGraphNode(node.key(), NodeType.MULTI_INSTANCE, null, 1.0,
                    0, null, node.multiInstanceTargets(), List.of(), node.loopGuard(), node.timeoutPolicy(),
                    null, node.routeStrategy());
        };
    }

    /** 方法说明：取 JOIN 节点汇聚模式（缺省 WAIT_ALL）。 */
    private ForkGroupInfo.JoinMode joinMode(DefinitionAst.NodeAst node) {
        return node.joinMode() == null ? ForkGroupInfo.JoinMode.WAIT_ALL
                : node.joinMode();
    }

    /** 方法说明：统计指向目标节点的入边数量，用于 Join 依赖计算。 */
    private int countIncomingEdges(String targetKey, List<DefinitionAst.NodeAst> nodes) {
        Map<String, DefinitionAst.NodeAst> conditionalGateways = new HashMap<>();
        for (DefinitionAst.NodeAst node : nodes) {
            if (node.nodeType() == NodeType.EXCLUSIVE_GATEWAY
                    || node.nodeType() == NodeType.INCLUSIVE_GATEWAY) {
                conditionalGateways.put(node.key(), node);
            }
        }
        int count = 0;
        for (DefinitionAst.NodeAst node : nodes) {
            int hits = edgeHits(node, targetKey);
            if (hits == 0) {
                continue;
            }
            if (conditionalGateways.containsKey(node.key())) {
                // 条件网关自身直连 Join：所有出边合计只算一次（排他/包容运行时最多激活一条/一组）
                count += 1;
                continue;
            }
            // 普通节点指向 Join：每个源节点代表一个分支 Token，到达 Join 恰好一次——
            // APPROVED 与 REJECT 出边指向同一 Join 只算一次到达，不能按出边数累加；
            // 多条无条件线（PASS 扇出）时按无条件线数计（每个分支 Token 各到一次）。
            int unconditionalToJoin = (int) node.edges().stream()
                    .filter(e -> e.targetNodeKey().equals(targetKey) && e.isUnconditional())
                    .count();
            int contribution = Math.max(1, unconditionalToJoin);
            // 普通节点指向 Join：若它属于某条件网关的分支目标，且该网关还有其他分支也汇入 Join，
            // 则由网关卡一次配额，普通节点不再重复计数
            boolean covered = false;
            for (DefinitionAst.NodeAst gateway : conditionalGateways.values()) {
                List<String> branchTargets = conditionalTargets(gateway);
                if (!branchTargets.contains(node.key())) {
                    continue;
                }
                for (String sibling : branchTargets) {
                    if (sibling.equals(node.key())) {
                        continue;
                    }
                    if (edgeHits(nodeByKey(nodes, sibling), targetKey) > 0) {
                        covered = true;
                        break;
                    }
                }
                if (covered) {
                    break;
                }
            }
            count += covered ? 0 : contribution;
        }
        // 条件网关自身不直连 Join、但多个分支目标都汇入 Join 时，整组分支仍只算一次到达
        for (DefinitionAst.NodeAst gateway : conditionalGateways.values()) {
            if (edgeHits(gateway, targetKey) > 0) {
                continue;
            }
            int joined = 0;
            for (String target : conditionalTargets(gateway)) {
                if (edgeHits(nodeByKey(nodes, target), targetKey) > 0) {
                    joined++;
                }
            }
            if (joined >= 2) {
                count += 1;
            }
        }
        return Math.max(count, 1);
    }

    /** 方法说明：统计单个节点指向目标节点的出边数（全部连线，含无条件/条件/驳回）。 */
    private int edgeHits(DefinitionAst.NodeAst node, String targetKey) {
        if (node == null) {
            return 0;
        }
        int hits = 0;
        for (DefinitionAst.EdgeAst edge : node.edges()) {
            if (edge.targetNodeKey().equals(targetKey)) {
                hits++;
            }
        }
        return hits;
    }

    /** 方法说明：返回条件网关的条件出边目标节点 key 列表。 */
    private List<String> conditionalTargets(DefinitionAst.NodeAst gateway) {
        List<String> targets = new ArrayList<>();
        for (DefinitionAst.EdgeAst edge : gateway.edges()) {
            if (edge.isConditional()) {
                targets.add(edge.targetNodeKey());
            }
        }
        return targets;
    }

    /** 方法说明：按 key 查找节点定义，不存在时返回 null。 */
    private DefinitionAst.NodeAst nodeByKey(List<DefinitionAst.NodeAst> nodes, String key) {
        for (DefinitionAst.NodeAst node : nodes) {
            if (node.key().equals(key)) {
                return node;
            }
        }
        return null;
    }
}
