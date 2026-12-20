/** 模块说明：定义起始节点执行器 (StartNodeExecutor)，支持普通发起路由与退回至开始节点后的发起人重提/终止语义。 */
package com.workflow.runtime.node;

import com.workflow.api.dto.Command;
import com.workflow.changeset.AuditEntry;
import com.workflow.changeset.ChangeSet;
import com.workflow.changeset.EventChange;
import com.workflow.changeset.FormVariableChange;
import com.workflow.changeset.InstanceStatusChange;
import com.workflow.changeset.NewTask;
import com.workflow.changeset.NodeStatusChange;
import com.workflow.changeset.ReturnRouteChange;
import com.workflow.changeset.TaskStatusChange;
import com.workflow.common.VariableCodec;
import com.workflow.common.enums.ActionType;
import com.workflow.common.enums.NodeStatus;
import com.workflow.common.enums.ReturnMode;
import com.workflow.common.enums.TaskStatus;
import com.workflow.definition.model.CompiledDefinition;
import com.workflow.definition.model.ExecutionGraphNode;
import com.workflow.definition.model.RouteTable;
import com.workflow.runtime.kernel.WorkflowNodeTerminalException;
import com.workflow.runtime.node.RuntimeExecutionOverrides.ActiveReturnRoute;
import com.workflow.runtime.route.RouteContext;
import com.workflow.runtime.route.RouteDecision;
import com.workflow.runtime.route.RouteSignals;
import com.workflow.runtime.route.RouteStrategy;
import com.workflow.runtime.route.StartRouteStrategy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.LongSupplier;
import java.util.stream.Collectors;

/**
 * 起始节点执行器。
 *
 * <p>三种运行模式：</p>
 * <ul>
 *   <li><b>普通发起</b>：委托给 {@link StartRouteStrategy} 自动推进 Token 到第一个真实节点，不产生任务。</li>
 *   <li><b>退回至开始节点重入</b>：当 {@code overrides.returningToStart()} 或存在活跃退回路由指向 START 时，
 *       暂停在 START 节点并为原发起人 ({@code startedBy}) 创建一条待办任务（返回 {@link KernelSignal#none()}）。</li>
 *   <li><b>停留在开始节点接收人工命令</b>：仅允许 {@link ActionType#RESUBMIT}（重新提交，按退回策略直送或顺序执行）
 *       和 {@link ActionType#WITHDRAW}（终止流程）；其余一切动作直接拒绝。</li>
 * </ul>
 */
public class StartNodeExecutor implements NodeExecutor {
    private static final Logger log = LoggerFactory.getLogger(StartNodeExecutor.class);

    private final NodeDefinitionProvider nodeDefinitionProvider;
    private final RouteStrategy routeStrategy;
    private final LongSupplier taskIdGenerator;

    /** 方法说明：注入节点定义提供者，组成起始节点执行器（使用默认 start 流向策略）。 */
    public StartNodeExecutor(NodeDefinitionProvider nodeDefinitionProvider) {
        this(nodeDefinitionProvider, new StartRouteStrategy(), null);
    }

    /** 方法说明：注入节点定义提供者与自定义流向策略，创建支持自定义路由的起始节点执行器。 */
    public StartNodeExecutor(NodeDefinitionProvider nodeDefinitionProvider, RouteStrategy routeStrategy) {
        this(nodeDefinitionProvider, routeStrategy, null);
    }

    /** 方法说明：注入节点定义提供者、流向策略与任务 ID 生成器（支持退回至开始节点时生成发起人待办任务）。 */
    public StartNodeExecutor(NodeDefinitionProvider nodeDefinitionProvider,
                             RouteStrategy routeStrategy,
                             LongSupplier taskIdGenerator) {
        if (nodeDefinitionProvider == null) {
            throw new IllegalArgumentException("nodeDefinitionProvider is required");
        }
        this.nodeDefinitionProvider = nodeDefinitionProvider;
        this.routeStrategy = routeStrategy == null ? new StartRouteStrategy() : routeStrategy;
        this.taskIdGenerator = taskIdGenerator;
    }

    /** 方法说明：执行起始节点——区分退回重入、重提/终止命令与普通发起三种路径。 */
    @Override
    public NodeExecutionResult execute(NodeExecutionCommand command) {
        String currentNodeKey = command.token().currentNodeKey();
        long tokenId = command.token().tokenId();
        RuntimeExecutionOverrides overrides = command.overrides();

        ChangeSet changeSet = new ChangeSet();
        changeSet.setInstanceId(command.nodeState().getInstanceId());
        changeSet.setNodeId(command.nodeState().getNodeId());

        NodeDefinitionProvider provider = command.nodeDefinitionProvider() != null
                ? command.nodeDefinitionProvider() : nodeDefinitionProvider;
        ExecutionGraphNode nodeDef = provider.resolve(currentNodeKey);
        CompiledDefinition compiledDef = command.compiledDefinition();

        // 分支 B：停留在开始节点接收人工命令——仅允许 RESUBMIT 与 WITHDRAW
        if (!command.commands().isEmpty()) {
            return handleReturnedStartCommands(command, changeSet, nodeDef, compiledDef, currentNodeKey, tokenId, overrides);
        }

        // 分支 A：被退回至开始节点（首次重入且无任务）→ 创建发起人待办任务并暂停在 START
        boolean returnedToStart = overrides.returningToStart()
                || overrides.hasActiveReturnTo(tokenId, currentNodeKey);
        if (returnedToStart && command.nodeState().getTaskCount() == 0) {
            return activateReturnedStart(command, changeSet, currentNodeKey, overrides);
        }

        // 分支 C：普通首次发起流程，按 StartRouteStrategy 自动推进
        RouteContext ctx = new RouteContext(
                command.nodeState().getInstanceId(),
                currentNodeKey,
                nodeDef,
                command.variables(),
                compiledDef == null ? RouteTable.empty() : compiledDef.routeTable(),
                null, null, 0,
                overrides.gatewayDesignations());
        RouteDecision decision = routeStrategy.resolve(ctx);
        log.debug("StartNode 策略决策 nodeKey={} decision={} targets={}",
                currentNodeKey, decision.kind(), decision.targets());
        return new NodeExecutionResult(changeSet, RouteSignals.toSignals(decision, null));
    }

    /**
     * 方法说明：退回至 START 后为原发起人生成待办任务，流程暂停等待重新提交或终止。
     * <p>为什么不自动流转：退回开始节点语义要求业务方重新确认/修改表单后再提交，因此返回 {@link KernelSignal#none()}。</p>
     */
    private NodeExecutionResult activateReturnedStart(NodeExecutionCommand command,
                                                      ChangeSet changeSet,
                                                      String currentNodeKey,
                                                      RuntimeExecutionOverrides overrides) {
        if (taskIdGenerator == null) {
            throw new IllegalStateException("taskIdGenerator is required when returning to START node " + currentNodeKey);
        }
        Long instanceId = command.nodeState().getInstanceId();
        Long nodeId = command.nodeState().getNodeId();
        long taskId = taskIdGenerator.getAsLong();
        // 退回开始节点必须派发给原流程发起人（startedBy），缺失时兜底 0L 避免阻断流转
        long assigneeId = overrides.startedBy() != null ? overrides.startedBy() : 0L;
        changeSet.getNewTasks().add(new NewTask(taskId, nodeId, assigneeId));
        changeSet.addEventChange(new EventChange("NODE_STARTED", instanceId, nodeId, List.of(taskId),
                Map.of("nodeDefKey", currentNodeKey, "returnedToStart", true)));
        changeSet.addEventChange(new EventChange("TASKS_CREATED", instanceId, nodeId, List.of(taskId),
                Map.of("count", 1, "returnedToStart", true)));
        log.info("流程退回至开始节点并创建发起人待办 instanceId={} nodeKey={} taskId={} assigneeId={}",
                instanceId, currentNodeKey, taskId, assigneeId);
        return new NodeExecutionResult(changeSet, List.of(KernelSignal.none()));
    }

    /**
     * 方法说明：处理停留在 START 节点上的人工命令——严格执行动作白名单（仅允许 {@code RESUBMIT} 与 {@code WITHDRAW}）。
     * <p>RESUBMIT 时叠加更新后的表单变量，并根据活跃退回记录的流向模式决定直送回发起退回节点或按正常开始出边顺序执行。</p>
     */
    private NodeExecutionResult handleReturnedStartCommands(NodeExecutionCommand command,
                                                              ChangeSet changeSet,
                                                              ExecutionGraphNode nodeDef,
                                                              CompiledDefinition compiledDef,
                                                              String currentNodeKey,
                                                              long tokenId,
                                                              RuntimeExecutionOverrides overrides) {
        Long instanceId = command.nodeState().getInstanceId();
        Long nodeId = command.nodeState().getNodeId();
        // ① 动作白名单拦截：停留在开始节点时禁止审批通过/驳回/转办/加签/退回/跳审
        for (Command item : command.commands()) {
            ActionType action = item.getAction();
            if (action != ActionType.RESUBMIT && action != ActionType.WITHDRAW) {
                throw new IllegalArgumentException(
                        "流程已退回至开始节点，仅允许重新提交（RESUBMIT）或终止流程（WITHDRAW），当前动作不被允许: " + action);
            }
        }

        Command first = command.commands().getFirst();
        // ② 终止流程：作废待办、清空该 Token 上悬空的退回路由并终结实例为 CANCELED
        if (first.getAction() == ActionType.WITHDRAW) {
            for (Long pendingTaskId : command.nodeState().pendingTaskIds()) {
                changeSet.getTaskChanges().add(new TaskStatusChange(
                        pendingTaskId, TaskStatus.PENDING.code, TaskStatus.VOIDED.code,
                        command.nodeState().getTaskVersion(pendingTaskId)));
            }
            changeSet.setNodeStatusChange(new NodeStatusChange(
                    NodeStatus.PENDING, NodeStatus.VOIDED, command.nodeState().getVersion(), currentNodeKey, nodeId));
            changeSet.setInstanceStatusChange(new InstanceStatusChange("RUNNING", "CANCELED"));
            changeSet.addReturnRouteChange(new ReturnRouteChange(
                    0L, instanceId, tokenId, currentNodeKey, currentNodeKey,
                    ReturnMode.SEQUENTIAL.name(), "CONFIGURED_ASSIGNEES", "CANCELED", true));
            changeSet.getAuditEntries().add(new AuditEntry(
                    nodeId, first.getTaskId(), first.getOperatorId(),
                    ActionType.WITHDRAW.name(), formatOpinion(first.getOpinion(), "发起人终止流程"), true));
            log.info("开始节点退回待办被发起人终止 instanceId={} tokenId={} taskId={} operatorId={}",
                    instanceId, tokenId, first.getTaskId(), first.getOperatorId());
            return new NodeExecutionResult(changeSet, List.of(KernelSignal.none()));
        }

        // ③ 重新提交（RESUBMIT）：校验目标任务仍处于 PENDING（防重复提交）并推进任务与节点为 APPROVED
        Long taskId = first.getTaskId();
        if (taskId == null) {
            List<Long> pending = command.nodeState().pendingTaskIds();
            if (pending.size() == 1) {
                taskId = pending.getFirst();
            } else {
                throw new IllegalArgumentException("taskId is required for RESUBMIT at START node");
            }
        }
        if (command.nodeState().hasTask(taskId)) {
            TaskStatus currentStatus = command.nodeState().getStatus(taskId);
            if (currentStatus != TaskStatus.PENDING) {
                throw new WorkflowNodeTerminalException(
                        "workflow task is already completed, taskId=" + taskId + ", status=" + currentStatus);
            }
            changeSet.getTaskChanges().add(new TaskStatusChange(
                    taskId, TaskStatus.PENDING.code, TaskStatus.APPROVED.code,
                    command.nodeState().getTaskVersion(taskId)));
        }
        changeSet.setNodeStatusChange(new NodeStatusChange(
                NodeStatus.PENDING, NodeStatus.APPROVED, command.nodeState().getVersion(), currentNodeKey, nodeId));

        // ④ 叠加重新提交携带的变量变更到当前变量帧，使随后的顺序路由立即看到新值
        Map<String, Object> effectiveVariables = new HashMap<>(command.variables());
        String varSummary = null;
        Object rawVars = first.getExtra().get("variables");
        if (rawVars instanceof Map<?, ?> vars && !vars.isEmpty()) {
            for (Map.Entry<?, ?> entry : vars.entrySet()) {
                String key = String.valueOf(entry.getKey()).replaceAll("\\p{Cntrl}", "");
                if (key.isEmpty() || entry.getValue() == null) {
                    continue;
                }
                Object oldVal = command.variables().get(key);
                Object newVal = entry.getValue();
                effectiveVariables.put(key, newVal);
                changeSet.addFormVariableChange(new FormVariableChange(
                        key,
                        oldVal == null ? null : VariableCodec.encode(oldVal),
                        VariableCodec.encode(newVal),
                        null));
            }
            String keys = vars.keySet().stream().map(String::valueOf).limit(6).collect(Collectors.joining(", "));
            varSummary = "（更新变量：" + keys + (vars.size() > 6 ? " 等 " + vars.size() + " 项" : "") + "）";
        }

        // ⑤ 消费退回至 START 的活跃路由记录，按 DIRECT_RETURN 直送或 SEQUENTIAL 顺序重新计算下游信号
        ActiveReturnRoute activeRoute = overrides.topReturnRouteFor(tokenId, currentNodeKey).orElse(null);
        String routeNote;
        List<KernelSignal> signals;
        int depth = nodeDef == null ? 8 : Math.max(1, nodeDef.defaultChainDepth());
        if (activeRoute != null) {
            changeSet.addReturnRouteChange(new ReturnRouteChange(
                    activeRoute.id(), instanceId, tokenId,
                    activeRoute.returnFromNodeKey(), activeRoute.returnToNodeKey(),
                    activeRoute.returnMode().name(), activeRoute.assigneeMode().name(),
                    "CONSUMED", false));
            if (activeRoute.returnMode() == ReturnMode.DIRECT_RETURN
                    && activeRoute.returnFromNodeKey() != null
                    && !activeRoute.returnFromNodeKey().isBlank()) {
                routeNote = "重新提交并直送至节点 " + activeRoute.returnFromNodeKey();
                signals = List.of(KernelSignal.moveTo(activeRoute.returnFromNodeKey(), depth));
                log.info("发起人重新提交触发退回直送 instanceId={} taskId={} -> targetNode={}",
                        instanceId, taskId, activeRoute.returnFromNodeKey());
            } else {
                routeNote = "重新提交并按流程顺序执行";
                RouteContext ctx = new RouteContext(
                        instanceId, currentNodeKey, nodeDef, effectiveVariables,
                        compiledDef == null ? RouteTable.empty() : compiledDef.routeTable(),
                        null, null, 0, overrides.gatewayDesignations());
                signals = RouteSignals.toSignals(routeStrategy.resolve(ctx), null);
                log.info("发起人重新提交按顺序流转 instanceId={} taskId={} targets={}",
                        instanceId, taskId, signals.stream().map(KernelSignal::targetNodeKey).toList());
            }
        } else {
            // 无活跃路由兜底：按开始节点正常出边路由重新推进
            routeNote = "重新提交";
            RouteContext ctx = new RouteContext(
                    instanceId, currentNodeKey, nodeDef, effectiveVariables,
                    compiledDef == null ? RouteTable.empty() : compiledDef.routeTable(),
                    null, null, 0, overrides.gatewayDesignations());
            signals = RouteSignals.toSignals(routeStrategy.resolve(ctx), null);
            log.info("发起人重新提交（兜底顺序路由） instanceId={} taskId={}", instanceId, taskId);
        }

        // ⑥ 写入带流向与变量更新说明的 RESUBMIT 审计记录
        String auditText = routeNote;
        if (first.getOpinion() != null && !first.getOpinion().isBlank()) {
            auditText += " · " + first.getOpinion().trim();
        }
        if (varSummary != null) {
            auditText += " " + varSummary;
        }
        if (auditText.length() > 500) {
            auditText = auditText.substring(0, 497) + "...";
        }
        Long delegatorId = first.getExtra().get("delegationPrincipalUserId") instanceof Number n ? n.longValue() : null;
        Long delegationRuleId = first.getExtra().get("delegationRuleId") instanceof Number n ? n.longValue() : null;
        changeSet.getAuditEntries().add(new AuditEntry(
                nodeId, taskId, first.getOperatorId(), ActionType.RESUBMIT.name(), auditText, true,
                delegatorId, delegationRuleId));
        return new NodeExecutionResult(changeSet, signals);
    }

    /** 方法说明：拼接审计前缀与用户意见，超长按 500 字符截断以匹配数据库列宽。 */
    private static String formatOpinion(String opinion, String prefix) {
        if (opinion == null || opinion.isBlank()) {
            return prefix;
        }
        String text = prefix + " · " + opinion.trim();
        return text.length() > 500 ? text.substring(0, 497) + "..." : text;
    }
}
