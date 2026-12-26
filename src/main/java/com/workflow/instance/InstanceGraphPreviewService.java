/** 模块说明：构建实例运行图全景预览服务（节点三态/五态、子流程阻塞等待汇总与下游路径/审批人预测）。 */
package com.workflow.instance;

import com.workflow.changeset.ChangeSet;
import com.workflow.changeset.NewTask;
import com.workflow.changeset.TaskStatusChange;
import com.workflow.changeset.TransitionLogChange;
import com.workflow.common.NodeIdCodec;
import com.workflow.common.enums.DesignationType;
import com.workflow.common.enums.NodeType;
import com.workflow.common.enums.ReturnAssigneeMode;
import com.workflow.common.enums.ReturnMode;
import com.workflow.common.enums.SignStrategyType;
import com.workflow.common.enums.TaskStatus;
import com.workflow.definition.model.CompiledDefinition;
import com.workflow.definition.model.DesignationRuleConfig;
import com.workflow.definition.model.Edge;
import com.workflow.definition.model.ExecutionGraphNode;
import com.workflow.definition.model.SubProcessNodeConfig;
import com.workflow.definition.registry.ProcessDefinitionRegistry;
import com.workflow.definition.repository.ProcessDefinitionRepository;
import com.workflow.instance.InstanceGraphPreviewView.ChildPendingTask;
import com.workflow.instance.InstanceGraphPreviewView.NodeGraphPreview;
import com.workflow.instance.InstanceGraphPreviewView.PredictedEdge;
import com.workflow.instance.InstanceGraphPreviewView.SubProcessChildSnapshot;
import com.workflow.instance.InstanceGraphPreviewView.SubProcessNodeSummary;
import com.workflow.persistence.entity.ProcessDefinitionEntity;
import com.workflow.persistence.entity.TaskInstanceEntity;
import com.workflow.persistence.mapper.TaskInstanceMapper;
import com.workflow.runtime.cache.PendingChangeStore;
import com.workflow.runtime.kernel.RuntimeOverrideLoader;
import com.workflow.runtime.node.RouteTableReader;
import com.workflow.runtime.node.RuntimeExecutionOverrides;
import com.workflow.runtime.node.RuntimeExecutionOverrides.ActiveReturnRoute;
import com.workflow.runtime.token.ExecutionTokenRepository;
import com.workflow.runtime.token.StoredExecutionToken;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * 实例运行图全景预览服务。
 *
 * <p>核心原则：严格复用引擎真实的变量帧（含表单变量与未刷盘增量）、动态指派、退回路由栈
 * 与表达式求值器（{@link Edge#condition()}），确保预测结果与运行时路由口径完全一致；
 * 若遇到变量缺失、待前置指派或动态解析器等不确定场景，如实标记 {@code predictable=false}。</p>
 */
public class InstanceGraphPreviewService {
    private static final Logger log = LoggerFactory.getLogger(InstanceGraphPreviewService.class);
    private static final int MAX_PREDICTION_HOPS = 64;
    private static final Set<String> TERMINAL_INSTANCE_STATUSES = Set.of(
            "COMPLETED", "REJECTED", "CANCELED", "TERMINATED");
    private static final Set<String> RUNNING_CHILD_STATUSES = Set.of(
            "CREATED", "RUNNING", "ACTIVE", "WAITING", "JOINING");

    private final InstanceQueryService instanceQueryService;
    private final WorkflowInstanceService instanceService;
    private final ProcessDefinitionRegistry definitionRegistry;
    private ProcessDefinitionRepository definitionRepository;
    private RuntimeOverrideLoader overrideLoader;
    private TaskInstanceMapper taskInstanceMapper;
    private PendingChangeStore pendingChangeStore;
    private ExecutionTokenRepository executionTokenRepository;

    /** 方法说明：注入实例查询、实例服务与定义注册表等核心依赖。 */
    public InstanceGraphPreviewService(InstanceQueryService instanceQueryService,
                                       WorkflowInstanceService instanceService,
                                       ProcessDefinitionRegistry definitionRegistry) {
        this.instanceQueryService = instanceQueryService;
        this.instanceService = instanceService;
        this.definitionRegistry = definitionRegistry;
    }

    /** 注入可选依赖（定义元数据、动态覆盖、任务表、未落盘缓存、Token 仓库）。 */
    public void setDependencies(ProcessDefinitionRepository definitionRepository,
                                RuntimeOverrideLoader overrideLoader,
                                TaskInstanceMapper taskInstanceMapper,
                                PendingChangeStore pendingChangeStore,
                                ExecutionTokenRepository executionTokenRepository) {
        this.definitionRepository = definitionRepository;
        this.overrideLoader = overrideLoader;
        this.taskInstanceMapper = taskInstanceMapper;
        this.pendingChangeStore = pendingChangeStore;
        this.executionTokenRepository = executionTokenRepository;
    }

    /** 构建指定流程实例的运行图预览与下游预测视图。 */
    public InstanceGraphPreviewView preview(Long instanceId) {
        WorkflowInstanceView detail = instanceQueryService.queryDetail(instanceId)
                .orElseThrow(() -> new WorkflowInstanceNotFoundException(instanceId));
        String instanceStatus = detail.status() == null ? "RUNNING" : detail.status().toUpperCase(Locale.ROOT);
        boolean isRunning = "RUNNING".equals(instanceStatus);

        List<CurrentNodeView> currentNodes = instanceQueryService.queryCurrentNodes(instanceId);
        Map<String, Object> variables = new HashMap<>(instanceQueryService.queryVariables(instanceId));
        CompiledDefinition compiled = definitionRegistry == null ? null
                : definitionRegistry.find(detail.processDefId(), detail.definitionVersion()).orElse(null);

        if (compiled == null || compiled.graph() == null) {
            return new InstanceGraphPreviewView(instanceId, instanceStatus, Map.of(),
                    List.of(), List.of(), List.of(),
                    currentNodes.stream().map(CurrentNodeView::nodeDefKey).filter(Objects::nonNull).toList());
        }

        // ① 叠加 DB 与 PendingChangeStore 中的流转边、任务状态和活跃 Token 节点映射
        List<ChangeSet> pendingChanges = pendingChangeStore == null
                ? List.of() : pendingChangeStore.getAll(instanceId);
        Map<Long, String> nodeKeyByNodeId = buildNodeKeyMap(instanceId, compiled, pendingChanges);
        Set<String> traversedEdgeSet = new LinkedHashSet<>();
        Set<String> completedNodeSet = new LinkedHashSet<>();
        collectHistoryAndEdges(instanceId, compiled, pendingChanges, nodeKeyByNodeId, traversedEdgeSet, completedNodeSet);

        // ② 汇总当前在途节点状态（WAITING / JOINING 统一归类为 WAITING）
        Map<String, String> activeStateByKey = new LinkedHashMap<>();
        for (CurrentNodeView cn : currentNodes) {
            if (cn.nodeDefKey() == null || cn.nodeDefKey().isBlank()) {
                continue;
            }
            String st = cn.status() == null ? "ACTIVE" : cn.status().toUpperCase(Locale.ROOT);
            String visual = ("WAITING".equals(st) || "JOINING".equals(st)) ? "WAITING" : "ACTIVE";
            activeStateByKey.merge(cn.nodeDefKey(), visual,
                    (oldVal, newVal) -> "ACTIVE".equals(oldVal) || "ACTIVE".equals(newVal) ? "ACTIVE" : newVal);
        }

        // 若实例已进入终态，将已到达的 END 节点或最后停留节点标为已完成
        if (TERMINAL_INSTANCE_STATUSES.contains(instanceStatus)) {
            activeStateByKey.clear();
            for (String edge : traversedEdgeSet) {
                int arrow = edge.indexOf("->");
                if (arrow > 0) {
                    String toKey = edge.substring(arrow + 2);
                    compiled.graph().node(toKey).ifPresent(n -> {
                        if (n.nodeType() == NodeType.END) {
                            completedNodeSet.add(toKey);
                        }
                    });
                }
            }
        }
        // 在途节点优先级高于历史已完成（例如退回到前面节点后，该节点重新处于在途态）
        completedNodeSet.removeAll(activeStateByKey.keySet());

        // ③ 构建子流程节点汇总（按 parentNodeKey 精准归属，并计算 blockingParent）
        List<SubProcessLinkView> subLinks = safeLoadSubProcessLinks(instanceId);
        Map<String, SubProcessNodeSummary> subSummaries = buildSubProcessSummaries(compiled, subLinks);
        // 若子流程节点当前存在正在阻塞等待的子实例且主流程仍在运行，确保该节点标记为 WAITING
        if (isRunning) {
            for (var entry : subSummaries.entrySet()) {
                if (entry.getValue().remainingRequired() > 0 && !activeStateByKey.containsKey(entry.getKey())) {
                    activeStateByKey.put(entry.getKey(), "WAITING");
                    completedNodeSet.remove(entry.getKey());
                } else if (entry.getValue().remainingRequired() > 0
                        && "ACTIVE".equals(activeStateByKey.get(entry.getKey()))) {
                    activeStateByKey.put(entry.getKey(), "WAITING");
                }
            }
        }

        // ④ 加载动态覆盖上下文（指派审批人、指派网关分支、退回直送路由栈）
        long rootTokenId = detail.rootTokenId() == null ? instanceId : detail.rootTokenId();
        RuntimeExecutionOverrides overrides = overrideLoader == null
                ? RuntimeExecutionOverrides.empty()
                : overrideLoader.loadOverrides(instanceId, rootTokenId, compiled, detail, false);

        // ⑤ 仅对运行中实例执行下游前向预测 BFS
        Map<String, RoutePrediction> routePredictions = new LinkedHashMap<>();
        List<PredictedEdge> predictedEdges = new ArrayList<>();
        Set<String> predictedNodeKeys = new LinkedHashSet<>();
        Set<String> awaitingAssigneeNodes = new HashSet<>();
        Set<String> awaitingGatewayNodes = new HashSet<>();

        Set<String> pendingBackfillSet = detail.pendingBackfillVars() == null
                ? Set.of() : Set.copyOf(detail.pendingBackfillVars());
        if (isRunning && !activeStateByKey.isEmpty()) {
            collectPendingDesignationTargets(activeStateByKey.keySet(), compiled, overrides,
                    awaitingAssigneeNodes, awaitingGatewayNodes);
            runForwardPrediction(compiled, activeStateByKey.keySet(), completedNodeSet,
                    variables, pendingBackfillSet, overrides, rootTokenId,
                    awaitingAssigneeNodes, awaitingGatewayNodes,
                    routePredictions, predictedEdges, predictedNodeKeys);
        }

        // ⑥ 组装每个节点的最终预览视图
        Map<String, NodeGraphPreview> nodeViews = new LinkedHashMap<>();
        for (var entry : compiled.graph().nodes().entrySet()) {
            String key = entry.getKey();
            ExecutionGraphNode node = entry.getValue();
            String state;
            if (activeStateByKey.containsKey(key)) {
                state = activeStateByKey.get(key);
            } else if (completedNodeSet.contains(key)) {
                state = "COMPLETED";
            } else if (predictedNodeKeys.contains(key)) {
                state = "PREDICTED";
            } else {
                state = "UNSTARTED";
            }
            nodeViews.put(key, buildNodePreview(instanceId, rootTokenId, node, state,
                    overrides, routePredictions.get(key),
                    awaitingAssigneeNodes.contains(key),
                    subSummaries.get(key)));
        }

        log.debug("运行图预览生成完成 instanceId={} status={} active={} completed={} predicted={}",
                instanceId, instanceStatus, activeStateByKey.size(), completedNodeSet.size(), predictedNodeKeys.size());
        return new InstanceGraphPreviewView(
                instanceId,
                instanceStatus,
                nodeViews,
                predictedEdges,
                List.copyOf(traversedEdgeSet),
                List.copyOf(completedNodeSet),
                List.copyOf(activeStateByKey.keySet()));
    }

    /** 前向预测 BFS：从当前在途节点出发，复用引擎真实表达式与指派优先级推导后续路径。 */
    private void runForwardPrediction(CompiledDefinition compiled,
                                      Set<String> activeKeys,
                                      Set<String> completedKeys,
                                      Map<String, Object> variables,
                                      Set<String> pendingBackfillVars,
                                      RuntimeExecutionOverrides overrides,
                                      long rootTokenId,
                                      Set<String> awaitingAssigneeNodes,
                                      Set<String> awaitingGatewayNodes,
                                      Map<String, RoutePrediction> routePredictions,
                                      List<PredictedEdge> predictedEdges,
                                      Set<String> predictedNodeKeys) {
        ArrayDeque<String> queue = new ArrayDeque<>(activeKeys);
        Set<String> visited = new HashSet<>(activeKeys);
        Set<String> seenEdge = new HashSet<>();
        int hops = 0;

        // BFS 前向遍历在途/预测节点，限制跳数防止循环流程无限展开
        while (!queue.isEmpty() && hops < MAX_PREDICTION_HOPS) {
            String currentKey = queue.poll();
            hops++;
            ExecutionGraphNode node = compiled.graph().node(currentKey).orElse(null);
            if (node == null || node.nodeType() == NodeType.END) {
                continue;
            }
            // 每发现一个新的预计审批节点，继续登记其未落定的必填/动态指派目标
            if (!activeKeys.contains(currentKey) && node.nodeType() == NodeType.APPROVAL) {
                collectPendingDesignationTargets(Set.of(currentKey), compiled, overrides,
                        awaitingAssigneeNodes, awaitingGatewayNodes);
            }
            // 复用运行时路由预测下一跳；不可预测或目标为空时停止该分支
            RoutePrediction pred = predictOutgoing(node, compiled, variables, pendingBackfillVars,
                    overrides, rootTokenId, awaitingGatewayNodes);
            routePredictions.put(currentKey, pred);
            if (!pred.predictable() || pred.targets().isEmpty()) {
                continue;
            }
            // 仅对图中存在的目标记录预测边并继续入队，避免重复访问
            for (String target : pred.targets()) {
                if (target == null || target.isBlank() || compiled.graph().node(target).isEmpty()) {
                    continue;
                }
                String edgeKey = currentKey + "->" + target;
                if (seenEdge.add(edgeKey)) {
                    predictedEdges.add(new PredictedEdge(currentKey, target, pred.source(), pred.label()));
                }
                if (!activeKeys.contains(target) && !completedKeys.contains(target)) {
                    predictedNodeKeys.add(target);
                }
                if (visited.add(target)) {
                    queue.add(target);
                }
            }
        }
    }

    /** 预测单个节点的下一跳出口与来源说明。 */
    private RoutePrediction predictOutgoing(ExecutionGraphNode node,
                                            CompiledDefinition compiled,
                                            Map<String, Object> variables,
                                            Set<String> pendingBackfillVars,
                                            RuntimeExecutionOverrides overrides,
                                            long rootTokenId,
                                            Set<String> awaitingGatewayNodes) {
        String key = node.nodeDefKey();
        // ⓪ 最高优先级：活跃的退回后直送路由（DIRECT_RETURN）
        Optional<ActiveReturnRoute> directRoute = overrides.topReturnRouteFor(rootTokenId, key)
                .filter(r -> r.returnMode() == ReturnMode.DIRECT_RETURN
                        && r.returnFromNodeKey() != null && !r.returnFromNodeKey().isBlank());
        if (directRoute.isPresent()) {
            String target = directRoute.get().returnFromNodeKey();
            return new RoutePrediction(true, List.of(target), "DIRECT_RETURN", "退回直送");
        }

        List<Edge> outgoing = RouteTableReader.outgoing(key, compiled.routeTable());
        if (outgoing.isEmpty()) {
            return new RoutePrediction(false, List.of(), "NONE", "");
        }

        return switch (node.nodeType()) {
            case EXCLUSIVE_GATEWAY -> predictExclusiveGateway(key, outgoing, variables, pendingBackfillVars, overrides, awaitingGatewayNodes);
            case INCLUSIVE_GATEWAY -> predictInclusiveGateway(key, outgoing, variables, pendingBackfillVars, overrides, awaitingGatewayNodes);
            case PARALLEL_GATEWAY -> new RoutePrediction(true,
                    outgoing.stream().map(Edge::targetNodeKey).distinct().toList(),
                    "PARALLEL_ALL", "并行全部");
            default -> predictLinearOrConditional(outgoing, variables, pendingBackfillVars);
        };
    }

    /** 预测排他网关：动态指派 > 待上游指派 > 条件求值（缺变量则不可预测）> 默认无条件线。 */
    private RoutePrediction predictExclusiveGateway(String nodeKey,
                                                    List<Edge> outgoing,
                                                    Map<String, Object> variables,
                                                    Set<String> pendingBackfillVars,
                                                    RuntimeExecutionOverrides overrides,
                                                    Set<String> awaitingGatewayNodes) {
        // 动态网关指派优先于条件求值，目标必须为合法出边
        List<String> designated = overrides.gatewayDesignations().get(nodeKey);
        if (designated != null && !designated.isEmpty()) {
            String target = designated.getFirst();
            boolean valid = outgoing.stream().anyMatch(e -> e.targetNodeKey().equals(target));
            if (valid) {
                return new RoutePrediction(true, List.of(target), "GATEWAY_DESIGNATION", "网关指派");
            }
        }
        // 上游存在尚未落定的必填指派时标记不可预测
        if (awaitingGatewayNodes.contains(nodeKey)) {
            return new RoutePrediction(false, List.of(), "UNKNOWN", "待上游指派分支");
        }
        List<String> missingVars = new ArrayList<>();
        for (Edge edge : outgoing) {
            if (!edge.isConditional()) {
                continue;
            }
            if (hasMissingVariable(edge, variables, missingVars)) {
                continue;
            }
            try {
                if (edge.condition().evaluate(variables)) {
                    return new RoutePrediction(true, List.of(edge.targetNodeKey()), "CONDITION_EVAL", "条件命中");
                }
            } catch (Exception error) {
                return new RoutePrediction(false, List.of(), "UNKNOWN", "条件求值异常");
            }
        }
        // 有未命中的条件边引用了缺失变量时，绝不误判为走默认线
        if (!missingVars.isEmpty()) {
            return new RoutePrediction(false, List.of(), "UNKNOWN", formatMissingVarsReason(missingVars, pendingBackfillVars));
        }
        for (Edge edge : outgoing) {
            if (edge.isUnconditional()) {
                return new RoutePrediction(true, List.of(edge.targetNodeKey()), "DEFAULT_EDGE", "默认分支");
            }
        }
        return new RoutePrediction(false, List.of(), "UNKNOWN", "无命中条件且无默认分支");
    }

    /** 预测包容网关：动态指派 > 待上游指派 > 缺变量不可预测 > 全部命中条件（无命中回退全部出边）。 */
    private RoutePrediction predictInclusiveGateway(String nodeKey,
                                                    List<Edge> outgoing,
                                                    Map<String, Object> variables,
                                                    Set<String> pendingBackfillVars,
                                                    RuntimeExecutionOverrides overrides,
                                                    Set<String> awaitingGatewayNodes) {
        // 动态指定多个分支时仅保留合法出边
        List<String> designated = overrides.gatewayDesignations().get(nodeKey);
        if (designated != null && !designated.isEmpty()) {
            List<String> validTargets = designated.stream()
                    .filter(t -> outgoing.stream().anyMatch(e -> e.targetNodeKey().equals(t)))
                    .distinct()
                    .toList();
            if (!validTargets.isEmpty()) {
                return new RoutePrediction(true, validTargets, "GATEWAY_DESIGNATION", "网关指派");
            }
        }
        if (awaitingGatewayNodes.contains(nodeKey)) {
            return new RoutePrediction(false, List.of(), "UNKNOWN", "待上游指派分支");
        }
        // 汇总缺失变量与命中条件，缺少变量时不误判为全部出边
        List<String> missingVars = new ArrayList<>();
        List<String> matched = new ArrayList<>();
        for (Edge edge : outgoing) {
            if (!edge.isConditional()) {
                continue;
            }
            if (hasMissingVariable(edge, variables, missingVars)) {
                continue;
            }
            try {
                if (edge.condition().evaluate(variables)) {
                    matched.add(edge.targetNodeKey());
                }
            } catch (Exception error) {
                return new RoutePrediction(false, List.of(), "UNKNOWN", "条件求值异常");
            }
        }
        if (!missingVars.isEmpty()) {
            return new RoutePrediction(false, List.of(), "UNKNOWN", formatMissingVarsReason(missingVars, pendingBackfillVars));
        }
        if (!matched.isEmpty()) {
            return new RoutePrediction(true, matched.stream().distinct().toList(), "CONDITION_EVAL", "条件命中");
        }
        List<String> allTargets = outgoing.stream().map(Edge::targetNodeKey).distinct().toList();
        return new RoutePrediction(true, allTargets, "DEFAULT_EDGE", "全部默认分支");
    }

    /** 预测普通审批/子流程/汇聚/服务/起始节点的正向出口（过滤 REJECT 边）。 */
    private RoutePrediction predictLinearOrConditional(List<Edge> outgoing,
                                                       Map<String, Object> variables,
                                                       Set<String> pendingBackfillVars) {
        List<Edge> passEdges = outgoing.stream().filter(e -> !e.isReject()).toList();
        if (passEdges.isEmpty()) {
            return new RoutePrediction(false, List.of(), "NONE", "");
        }
        List<String> conditionalMatched = new ArrayList<>();
        List<String> missingVars = new ArrayList<>();
        List<String> unconditional = new ArrayList<>();
        for (Edge edge : passEdges) {
            if (edge.isConditional()) {
                if (!hasMissingVariable(edge, variables, missingVars)) {
                    try {
                        if (edge.condition().evaluate(variables)) {
                            conditionalMatched.add(edge.targetNodeKey());
                        }
                    } catch (Exception error) {
                        return new RoutePrediction(false, List.of(), "UNKNOWN", "条件求值异常");
                    }
                }
            } else {
                unconditional.add(edge.targetNodeKey());
            }
        }
        if (!missingVars.isEmpty()) {
            return new RoutePrediction(false, List.of(), "UNKNOWN", formatMissingVarsReason(missingVars, pendingBackfillVars));
        }
        if (!conditionalMatched.isEmpty()) {
            List<String> targets = new ArrayList<>(conditionalMatched);
            targets.addAll(unconditional);
            return new RoutePrediction(true, targets.stream().distinct().toList(), "CONDITION_EVAL", "条件命中");
        }
        if (!unconditional.isEmpty()) {
            return new RoutePrediction(true, unconditional.stream().distinct().toList(), "STATIC_EDGE", "预计流转");
        }
        return new RoutePrediction(false, List.of(), "UNKNOWN", "无命中条件分支");
    }

    private static String formatMissingVarsReason(List<String> missingVars, Set<String> pendingBackfillVars) {
        List<String> distinct = missingVars.stream().distinct().toList();
        boolean hasBackfill = pendingBackfillVars != null && !pendingBackfillVars.isEmpty()
                && distinct.stream().anyMatch(pendingBackfillVars::contains);
        if (hasBackfill) {
            return "待补充升级变量: " + String.join("、", distinct);
        }
        return "缺少变量 " + String.join("、", distinct);
    }

    /** 方法说明：检查边条件引用的变量是否缺失或为空，并将缺失变量名收集到列表。 */
    private boolean hasMissingVariable(Edge edge, Map<String, Object> variables, List<String> missingVars) {
        if (edge.condition() == null) {
            return false;
        }
        Set<String> refs = edge.condition().referencedVariables();
        boolean missing = false;
        for (String ref : refs) {
            if (!variables.containsKey(ref) || variables.get(ref) == null) {
                missingVars.add(ref);
                missing = true;
            }
        }
        return missing;
    }

    /** 扫描源节点的动态指派规则，标记尚未落定指派结果的下游节点。 */
    private void collectPendingDesignationTargets(Set<String> sourceNodeKeys,
                                                  CompiledDefinition compiled,
                                                  RuntimeExecutionOverrides overrides,
                                                  Set<String> awaitingAssigneeNodes,
                                                  Set<String> awaitingGatewayNodes) {
        for (String sourceKey : sourceNodeKeys) {
            ExecutionGraphNode sourceNode = compiled.graph().node(sourceKey).orElse(null);
            if (sourceNode == null || sourceNode.designations() == null) {
                continue;
            }
            for (DesignationRuleConfig rule : sourceNode.designations()) {
                String targetKey = rule.targetNodeKey();
                if (targetKey == null || targetKey.isBlank()) {
                    continue;
                }
                if (rule.type() == DesignationType.GATEWAY_BRANCH) {
                    List<String> existing = overrides.gatewayDesignations().get(targetKey);
                    if (existing == null || existing.isEmpty()) {
                        awaitingGatewayNodes.add(targetKey);
                    }
                } else if (rule.type() == DesignationType.ASSIGNEE) {
                    List<Long> existing = overrides.assigneeDesignations().get(targetKey);
                    if (existing == null || existing.isEmpty()) {
                        ExecutionGraphNode targetNode = compiled.graph().node(targetKey).orElse(null);
                        if (rule.required() || targetNode == null || targetNode.assigneeIds().isEmpty()) {
                            awaitingAssigneeNodes.add(targetKey);
                        }
                    }
                }
            }
        }
    }

    /** 组装单个节点的运行态与预测摘要。 */
    private NodeGraphPreview buildNodePreview(Long instanceId,
                                              long rootTokenId,
                                              ExecutionGraphNode node,
                                              String state,
                                              RuntimeExecutionOverrides overrides,
                                              RoutePrediction routePred,
                                              boolean awaitingDesignation,
                                              SubProcessNodeSummary subSummary) {
        String key = node.nodeDefKey();
        String strategy = node.signStrategyType() == null ? null : node.signStrategyType().name();
        double threshold = node.percentageThreshold();
        List<String> targets = routePred == null ? List.of() : routePred.targets();
        String routeSource = routePred == null ? "NONE" : routePred.source();

        if (node.nodeType() == NodeType.APPROVAL) {
            // 审批人优先级：动态指派 > 退回历史审批人 > 待上游指派 > 节点静态配置
            List<Long> designated = overrides.assigneeDesignations().get(key);
            if (designated != null && !designated.isEmpty()) {
                String summary = formatAssigneeSummary(designated.size(), node.signStrategyType(), threshold, "动态指派");
                return new NodeGraphPreview(key, state, true, node.nodeType().name(), strategy, threshold,
                        designated, designated.size(), "DESIGNATION", targets, routeSource, summary, subSummary);
            }
            // 若该节点是某条退回路由的目标且策略为原审批人，尝试预测上一轮实际通过人
            Optional<ActiveReturnRoute> returnRoute = overrides.topReturnRouteFor(rootTokenId, key);
            if (returnRoute.isPresent() && returnRoute.get().assigneeMode() == ReturnAssigneeMode.HISTORICAL_APPROVERS
                    && overrideLoader != null) {
                List<Long> hist = overrideLoader.resolveHistoricalApprovers(instanceId, rootTokenId, key);
                if (!hist.isEmpty()) {
                    String summary = formatAssigneeSummary(hist.size(), node.signStrategyType(), threshold, "原审批人");
                    return new NodeGraphPreview(key, state, true, node.nodeType().name(), strategy, threshold,
                            hist, hist.size(), "RETURN_ORIGINAL", targets, routeSource, summary, subSummary);
                }
            }
            if (awaitingDesignation && ("PREDICTED".equals(state) || "UNSTARTED".equals(state))) {
                return new NodeGraphPreview(key, state, false, node.nodeType().name(), strategy, threshold,
                        List.of(), -1, "DYNAMIC_UNKNOWN", targets, routeSource,
                        "待前置节点指派审批人，暂无法预测", subSummary);
            }
            if (!node.assigneeIds().isEmpty()) {
                String summary = formatAssigneeSummary(node.assigneeIds().size(), node.signStrategyType(), threshold, "节点配置");
                return new NodeGraphPreview(key, state, true, node.nodeType().name(), strategy, threshold,
                        node.assigneeIds(), node.assigneeIds().size(), "STATIC_CONFIG", targets, routeSource, summary, subSummary);
            }
            return new NodeGraphPreview(key, state, false, node.nodeType().name(), strategy, threshold,
                    List.of(), -1, "DYNAMIC_UNKNOWN", targets, routeSource,
                    "未配置固定审批人，暂无法预测", subSummary);
        }

        // 网关节点展示分支预测是否确定及命中/待定摘要
        if (node.nodeType() == NodeType.EXCLUSIVE_GATEWAY || node.nodeType() == NodeType.INCLUSIVE_GATEWAY) {
            boolean predictable = routePred != null && routePred.predictable();
            String summary = routePred == null ? "" : (predictable
                    ? routePred.label() + " → " + String.join("、", targets)
                    : "分支待定：" + routePred.label());
            return new NodeGraphPreview(key, state, predictable, node.nodeType().name(), null, 0,
                    List.of(), 0, "NONE", targets, routeSource, summary, subSummary);
        }

        // 子流程节点优先使用关联子实例汇总，否则按静态/动态配置给出预计启动说明
        if (node.nodeType() == NodeType.SUBPROCESS) {
            SubProcessNodeConfig cfg = node.subProcessConfig();
            boolean isAsync = subSummary != null
                    ? !subSummary.waitForCompletion()
                    : (cfg != null && !cfg.waitForCompletion());
            String summary;
            if (subSummary != null && subSummary.totalCount() > 0) {
                if (isAsync) {
                    summary = "异步已触发 " + subSummary.totalCount() + " 个子流程（已完成 "
                            + subSummary.completedCount() + "/" + subSummary.totalCount() + "，不阻塞主流程）";
                } else {
                    summary = subSummary.remainingRequired() > 0
                            ? "等待中 " + subSummary.completedCount() + "/" + subSummary.totalCount()
                            + "（还需 " + subSummary.remainingRequired() + " 个）"
                            : "子流程已满足（" + subSummary.completedCount() + "/" + subSummary.totalCount() + "）";
                }
            } else {
                if (isAsync) {
                    summary = cfg != null && !cfg.keys().isEmpty()
                            ? "预计异步触发 " + cfg.keys().size() + " 个子流程（不阻塞主流程）"
                            : "动态解析异步子流程（不阻塞主流程）";
                } else {
                    summary = cfg != null && !cfg.keys().isEmpty()
                            ? "预计启动 " + cfg.keys().size() + " 个子流程（" + cfg.completionCondition().name() + "）"
                            : (cfg != null && cfg.resolverName() != null && !cfg.resolverName().isBlank()
                            ? "动态解析子流程，暂无法预测" : "子流程");
                }
            }
            boolean predictable = subSummary != null || (cfg != null && cfg.isStatic());
            return new NodeGraphPreview(key, state, predictable, node.nodeType().name(), null, 0,
                    List.of(), 0, "NONE", targets, routeSource, summary, subSummary);
        }

        if (node.nodeType() == NodeType.SCRIPT
                || node.nodeType() == NodeType.SERVICE_TASK
                || node.nodeType() == NodeType.TIMER) {
            var autoCfg = node.automaticConfig();
            String summary;
            if (autoCfg != null && autoCfg.handler() != null) {
                String modeLabel = switch (autoCfg.mode()) {
                    case BEAN -> "Java Bean";
                    case SPI -> "Java SPI";
                    case CLASS -> "Java Class";
                    case AUTO -> "Java 处理器";
                };
                summary = modeLabel + ": " + autoCfg.handler()
                        + (autoCfg.params().isEmpty() ? "" : "（" + autoCfg.params().size() + " 项静态参数）");
            } else {
                summary = "按节点 Key 匹配 Java SPI（" + key + "）";
            }
            boolean predictable = routePred == null || routePred.predictable();
            return new NodeGraphPreview(key, state, predictable, node.nodeType().name(), null, 0,
                    List.of(), 0, "NONE", targets, routeSource, summary, subSummary);
        }

        return new NodeGraphPreview(key, state, true, node.nodeType().name(), null, 0,
                List.of(), 0, "NONE", targets, routeSource, "", subSummary);
    }

    /** 方法说明：格式化审批人预测摘要，包含预计人数、签核策略与阈值及来源标签。 */
    private String formatAssigneeSummary(int count, SignStrategyType strategy, double threshold, String sourceLabel) {
        String strategyText = switch (strategy == null ? SignStrategyType.COUNTERSIGN : strategy) {
            case OR_SIGN -> "或签";
            case PERCENTAGE -> "比例签 " + Math.round((threshold > 0 ? threshold : 0.6) * 100) + "%";
            case COUNTERSIGN, GATEWAY -> "会签";
        };
        return "预计 " + count + " 人" + strategyText + "（" + sourceLabel + "）";
    }

    /** 按 parentNodeKey 精准汇总各子流程节点下的全部子实例、完成进度、阻塞标记与当前待办处理人。 */
    private Map<String, SubProcessNodeSummary> buildSubProcessSummaries(CompiledDefinition compiled,
                                                                        List<SubProcessLinkView> links) {
        if (links == null || links.isEmpty()) {
            return Map.of();
        }
        List<String> subNodeKeys = compiled.graph().nodes().values().stream()
                .filter(n -> n.nodeType() == NodeType.SUBPROCESS)
                .map(ExecutionGraphNode::nodeDefKey)
                .toList();
        String fallbackSingleSubNode = subNodeKeys.size() == 1 ? subNodeKeys.getFirst() : null;

        // 按父节点 key 分组子流程关系，缺失时仅在存在唯一子流程节点时回退归属
        Map<String, List<SubProcessLinkView>> grouped = new LinkedHashMap<>();
        for (SubProcessLinkView link : links) {
            String pKey = (link.parentNodeKey() != null && !link.parentNodeKey().isBlank())
                    ? link.parentNodeKey() : fallbackSingleSubNode;
            if (pKey == null || pKey.isBlank()) {
                continue;
            }
            grouped.computeIfAbsent(pKey, ignored -> new ArrayList<>()).add(link);
        }

        Map<String, SubProcessNodeSummary> result = new LinkedHashMap<>();
        Map<Long, String> defNameCache = new HashMap<>();
        for (var entry : grouped.entrySet()) {
            String nodeKey = entry.getKey();
            List<SubProcessLinkView> nodeLinks = entry.getValue();
            SubProcessNodeConfig cfg = compiled.graph().node(nodeKey)
                    .map(ExecutionGraphNode::subProcessConfig).orElse(SubProcessNodeConfig.empty());
            boolean waitForCompletion = cfg.waitForCompletion();

            // 单次扫描同时提取完成条件、所需数量及完成/等待计数；异步模式不阻塞主流程（remainingRequired 恒为 0）
            String rawCondition = null;
            int required = 0;
            int total = nodeLinks.size();
            int completed = 0;
            int waiting = 0;
            for (SubProcessLinkView link : nodeLinks) {
                if (rawCondition == null && link.completionCondition() != null && !link.completionCondition().isBlank()) {
                    rawCondition = link.completionCondition();
                }
                if (required <= 0 && link.requiredCount() > 0) {
                    required = link.requiredCount();
                }
                String st = normalizeStatus(link.status());
                if ("COMPLETED".equals(st)) {
                    completed++;
                } else if (RUNNING_CHILD_STATUSES.contains(st)) {
                    waiting++;
                }
            }
            String condition = (rawCondition != null ? rawCondition : cfg.completionCondition().name()).toUpperCase(Locale.ROOT);
            if (required <= 0) {
                required = cfg.requiredCount();
            }
            int remainingRequired = !waitForCompletion ? 0 : switch (condition) {
                case "ANY" -> completed >= 1 ? 0 : (waiting > 0 ? 1 : 0);
                case "M_OF_N", "N_OF_M" -> Math.max(0, Math.min(Math.max(1, required), total) - completed);
                default -> Math.max(0, total - completed);
            };

            // 为每个子实例补充当前活跃节点与待办任务明细（按 childProcessDefId 缓存定义名称，避免 N+1）
            List<SubProcessChildSnapshot> children = new ArrayList<>(nodeLinks.size());
            for (SubProcessLinkView link : nodeLinks) {
                String st = normalizeStatus(link.status());
                boolean blocking = waitForCompletion && remainingRequired > 0 && RUNNING_CHILD_STATUSES.contains(st);
                Long childDefId = link.childProcessDefId();
                String defName = (childDefId != null && childDefId > 0)
                        ? defNameCache.computeIfAbsent(childDefId, id -> resolveDefinitionName(id, link.childProcessKey()))
                        : resolveDefinitionName(childDefId, link.childProcessKey());
                List<String> childCurrentNodes = List.of();
                List<ChildPendingTask> childPendingTasks = List.of();
                if (link.childInstanceId() != null && link.childInstanceId() > 0) {
                    childCurrentNodes = instanceQueryService.queryCurrentNodes(link.childInstanceId()).stream()
                            .map(CurrentNodeView::nodeDefKey)
                            .filter(Objects::nonNull)
                            .distinct()
                            .toList();
                    childPendingTasks = loadPendingTasksForInstance(link.childInstanceId());
                } else if (link.currentNodeKey() != null && !link.currentNodeKey().isBlank()) {
                    childCurrentNodes = List.of(link.currentNodeKey());
                }
                children.add(new SubProcessChildSnapshot(
                        link.childInstanceId(),
                        link.childProcessDefId(),
                        link.childProcessKey(),
                        defName,
                        st,
                        link.mode(),
                        blocking,
                        childCurrentNodes,
                        childPendingTasks));
            }
            result.put(nodeKey, new SubProcessNodeSummary(
                    condition, required, total, completed, waiting, remainingRequired, children, waitForCompletion));
        }
        return result;
    }

    /** 加载指定子实例当前全部待办任务（DB + PendingChangeStore 实时叠加）。 */
    private List<ChildPendingTask> loadPendingTasksForInstance(Long childInstanceId) {
        Map<Long, TaskInstanceEntity> tasksById = new LinkedHashMap<>();
        List<ChangeSet> prePending = pendingChangeStore == null
                ? List.of() : pendingChangeStore.getAll(childInstanceId);
        if (taskInstanceMapper != null) {
            List<TaskInstanceEntity> dbTasks = taskInstanceMapper.selectByInstanceId(childInstanceId);
            if (dbTasks != null) {
                for (TaskInstanceEntity row : dbTasks) {
                    tasksById.put(row.getId(), copyTask(row));
                }
            }
        }
        for (ChangeSet cs : prePending) {
            // 叠加未刷盘新任务与状态变更；实例终态时把残留待办统一视为已作废
            for (NewTask nt : cs.getNewTasks()) {
                TaskInstanceEntity te = new TaskInstanceEntity();
                te.setId(nt.id());
                te.setInstanceId(childInstanceId);
                te.setNodeId(nt.nodeId());
                te.setAssigneeId(nt.assigneeId());
                te.setStatus(0);
                tasksById.putIfAbsent(nt.id(), te);
            }
            for (TaskStatusChange tc : cs.getTaskChanges()) {
                TaskInstanceEntity existing = tasksById.get(tc.taskId());
                if (existing != null && tc.newStatus() != null) {
                    existing.setStatus(tc.newStatus());
                }
            }
            if (cs.getInstanceStatusChange() != null
                    && TERMINAL_INSTANCE_STATUSES.contains(normalizeStatus(cs.getInstanceStatusChange().newStatus()))) {
                for (TaskInstanceEntity existing : tasksById.values()) {
                    if (Objects.equals(existing.getStatus(), TaskStatus.PENDING.code)) {
                        existing.setStatus(TaskStatus.VOIDED.code);
                    }
                }
            }
        }
        List<TaskInstanceEntity> pending = tasksById.values().stream()
                .filter(t -> t.getStatus() != null && t.getStatus() == TaskStatus.PENDING.code)
                .sorted(Comparator.comparingLong(TaskInstanceEntity::getId))
                .toList();
        if (pending.isEmpty()) {
            return List.of();
        }
        WorkflowInstanceView childDetail = instanceQueryService.queryDetail(childInstanceId).orElse(null);
        CompiledDefinition childDef = (childDetail != null && definitionRegistry != null)
                ? definitionRegistry.find(childDetail.processDefId(), childDetail.definitionVersion()).orElse(null)
                : null;
        Map<Long, String> childNodeKeys = buildNodeKeyMap(childInstanceId, childDef, prePending);
        return pending.stream()
                .map(t -> new ChildPendingTask(
                        t.getId(),
                        childInstanceId,
                        childNodeKeys.getOrDefault(t.getNodeId(), null),
                        t.getAssigneeId(),
                        t.getStatus()))
                .toList();
    }

    /** 汇总已走过的节点与流转边（DB records + PendingChangeStore 未刷盘 TransitionLogChange / 终态任务）。 */
    private void collectHistoryAndEdges(Long instanceId,
                                        CompiledDefinition compiled,
                                        List<ChangeSet> pendingChanges,
                                        Map<Long, String> nodeKeyByNodeId,
                                        Set<String> traversedEdges,
                                        Set<String> completedNodes) {
        if (compiled.startNodeKey() != null && !compiled.startNodeKey().isBlank()) {
            completedNodes.add(compiled.startNodeKey());
        }
        List<WorkflowRecordView> records = safeLoadRecords(instanceId);
        for (WorkflowRecordView rec : records) {
            appendTransition(rec.fromNodeDefKey(), rec.toNodeDefKey(), traversedEdges, completedNodes);
        }
        for (ChangeSet cs : pendingChanges) {
            for (TransitionLogChange tc : cs.getTransitionLogChanges()) {
                appendTransition(tc.fromNodeDefKey(), tc.toNodeDefKey(), traversedEdges, completedNodes);
            }
        }
        // 已终态的任务所属节点也视为已完成过（覆盖未写 transition_log 的极端情况）
        if (taskInstanceMapper != null) {
            List<TaskInstanceEntity> dbTasks = taskInstanceMapper.selectByInstanceId(instanceId);
            if (dbTasks != null) {
                for (TaskInstanceEntity t : dbTasks) {
                    if (t.getStatus() != null && t.getStatus() != TaskStatus.PENDING.code) {
                        String nk = nodeKeyByNodeId.get(t.getNodeId());
                        if (nk != null && !nk.isBlank()) {
                            completedNodes.add(nk);
                        }
                    }
                }
            }
        }
    }

    /** 方法说明：记录一条流转轨迹的起点/终点节点，并把每条目标边加入已遍历边集合。 */
    private void appendTransition(String from, String to, Set<String> traversedEdges, Set<String> completedNodes) {
        if (from != null && !from.isBlank()) {
            completedNodes.add(from);
        }
        if (from != null && !from.isBlank() && to != null && !to.isBlank()) {
            for (String raw : to.split(",")) {
                String toKey = raw.trim();
                if (!toKey.isEmpty()) {
                    traversedEdges.add(from + "->" + toKey);
                }
            }
        }
    }

    /** 方法说明：基于实例根 Token、持久化 Token 与未刷盘 Token 快照构建 nodeId 到节点 key 的映射。 */
    private Map<Long, String> buildNodeKeyMap(Long instanceId, CompiledDefinition compiled, List<ChangeSet> pending) {
        if (compiled == null || compiled.graph() == null) {
            return Map.of();
        }
        Set<Long> tokenIds = new LinkedHashSet<>();
        tokenIds.add(instanceId);
        if (executionTokenRepository != null) {
            for (StoredExecutionToken stored : executionTokenRepository.findByInstanceId(instanceId)) {
                if (stored.token() != null) {
                    tokenIds.add(stored.token().tokenId());
                }
            }
        }
        for (ChangeSet cs : pending) {
            cs.getTokenSnapshots().forEach(snap -> {
                if (snap != null) {
                    tokenIds.add(snap.tokenId());
                }
            });
        }
        Map<Long, String> map = new HashMap<>();
        for (Long tid : tokenIds) {
            for (String nodeKey : compiled.graph().nodes().keySet()) {
                map.put(NodeIdCodec.nodeIdFor(tid, nodeKey), nodeKey);
            }
        }
        return map;
    }

    /** 方法说明：查询流程定义名称用于展示，查询失败或名称为空时回退业务 key 或定义 ID。 */
    private String resolveDefinitionName(Long processDefId, String fallbackKey) {
        if (definitionRepository != null && processDefId != null && processDefId > 0) {
            try {
                Optional<ProcessDefinitionEntity> entity = definitionRepository.findById(processDefId);
                if (entity.isPresent() && entity.get().getName() != null && !entity.get().getName().isBlank()) {
                    return entity.get().getName();
                }
            } catch (Exception error) {
                log.debug("解析子流程定义名称失败 processDefId={} error={}", processDefId, error.getMessage());
            }
        }
        return fallbackKey == null || fallbackKey.isBlank() ? String.valueOf(processDefId) : fallbackKey;
    }

    /** 方法说明：安全加载子流程关系，异常时记录调试日志并返回空列表。 */
    private List<SubProcessLinkView> safeLoadSubProcessLinks(Long instanceId) {
        try {
            return instanceService.subProcessLinks(instanceId);
        } catch (Exception error) {
            log.debug("加载子流程关系失败 instanceId={} error={}", instanceId, error.getMessage());
            return List.of();
        }
    }

    /** 方法说明：安全加载实例流转记录，异常时记录调试日志并返回空列表。 */
    private List<WorkflowRecordView> safeLoadRecords(Long instanceId) {
        try {
            return instanceService.records(instanceId);
        } catch (Exception error) {
            log.debug("加载实例流转记录失败 instanceId={} error={}", instanceId, error.getMessage());
            return List.of();
        }
    }

    /** 方法说明：将状态字符串去除首尾空白并转为大写，空值返回空串。 */
    private static String normalizeStatus(String status) {
        return status == null ? "" : status.trim().toUpperCase(Locale.ROOT);
    }

    /** 方法说明：复制任务实体关键字段，避免视图构造过程修改查询结果。 */
    private static TaskInstanceEntity copyTask(TaskInstanceEntity src) {
        TaskInstanceEntity copy = new TaskInstanceEntity();
        copy.setId(src.getId());
        copy.setInstanceId(src.getInstanceId());
        copy.setProcessDefId(src.getProcessDefId());
        copy.setNodeId(src.getNodeId());
        copy.setAssigneeId(src.getAssigneeId());
        copy.setStatus(src.getStatus());
        copy.setVersion(src.getVersion());
        return copy;
    }

    /** 方法说明：下游路径预测结果：是否可预测、目标节点集合与预测说明。 */
    private record RoutePrediction(boolean predictable, List<String> targets, String source, String label) {
    }
}
