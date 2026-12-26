/** 模块说明：将现有审批 Planner / PlannedActionApplier 适配为 Node Executor。 */
package com.workflow.runtime.node;

import com.workflow.changeset.ChangeSet;
import com.workflow.changeset.NodeActivationRecord;
import com.workflow.changeset.NodeDesignationChange;
import com.workflow.changeset.ReturnRouteChange;
import com.workflow.changeset.AuditEntry;
import com.workflow.changeset.EventChange;
import com.workflow.changeset.FormVariableChange;
import com.workflow.changeset.ScheduledJobChange;
import com.workflow.changeset.InstanceStatusChange;
import com.workflow.common.enums.DesignationTriggerMode;
import com.workflow.common.enums.DesignationType;
import com.workflow.common.enums.ReturnMode;
import com.workflow.delegation.DelegationResolver;
import com.workflow.delegation.DelegationRule;
import com.workflow.tenant.TenantContext;
import com.workflow.common.enums.TimeoutAction;
import com.workflow.common.enums.NodeType;
import com.workflow.common.enums.ActionType;
import com.workflow.common.enums.AddSignStrategy;
import com.workflow.common.enums.AddSignRejectPolicy;
import com.workflow.common.enums.NodeStatus;
import com.workflow.definition.model.CompiledDefinition;
import com.workflow.definition.model.DesignationRuleConfig;
import com.workflow.definition.model.Edge;
import com.workflow.definition.model.ExecutionGraphNode;
import com.workflow.definition.model.ReturnPolicyConfig;
import com.workflow.api.dto.DesignationInput;
import com.workflow.runtime.node.RuntimeExecutionOverrides.ActiveReturnRoute;
import java.util.concurrent.atomic.AtomicLong;
import com.workflow.runtime.applier.PlannedActionApplier;
import com.workflow.runtime.action.PlannedAction;
import com.workflow.runtime.node.RouteTableReader;
import com.workflow.runtime.planner.Planner;

import java.util.ArrayList;
import java.util.List;
import java.util.function.LongSupplier;
import java.util.Map;
import java.time.LocalDateTime;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import java.util.HashMap;
import java.util.Locale;
import com.workflow.common.VariableCodec;
import com.workflow.api.dto.Command;
import com.workflow.common.enums.TaskStatus;
import com.workflow.runtime.kernel.WorkflowNodeTerminalException;
import com.workflow.runtime.subprocess.SubProcessCoordinator;
import java.util.HashSet;
import java.util.Set;


/**
 * Approval node executor adapter.
 *
 * 依赖说明：
 * - 复用现有 `Planner` 和 `PlannedActionApplier`，不访问数据库或外部服务。
 * - 编译后的节点定义由 `NodeDefinitionProvider` 提供（优先使用命令上下文）。
 * - 节点激活时（无任何已登记任务）按定义中的 assignees 生成审批任务。
 * - 跨节点 ChangeSet 命令转换为 KernelSignal，由 Workflow Kernel 统一调度。
 */
public class ApprovalNodeExecutor implements NodeExecutor {
    private static final Logger log = LoggerFactory.getLogger(ApprovalNodeExecutor.class);
    private static final AtomicLong FALLBACK_ID_SEQ = new AtomicLong(1_000_000L);
    private final Planner planner;
    private final PlannedActionApplier applier;
    private final NodeDefinitionProvider nodeDefinitionProvider;
    private final LongSupplier taskIdGenerator;
    private final ObjectMapper objectMapper;
    private DelegationResolver delegationResolver;

    /** 方法说明：注入单跳委托解析器（可选）；节点激活创建任务时按生效委托规则同步派发待办。 */
    public void setDelegationResolver(DelegationResolver delegationResolver) {
        this.delegationResolver = delegationResolver;
    }

    /** 方法说明：注入规划器、执行器和节点定义提供者，组成审批节点执行器。 */
    public ApprovalNodeExecutor(
            Planner planner,
            PlannedActionApplier applier,
            NodeDefinitionProvider nodeDefinitionProvider) {
        this(planner, applier, nodeDefinitionProvider, null);
    }

    /** 方法说明：注入规划器、执行器、节点定义提供者和任务 ID 生成器，组成审批节点执行器。 */
    public ApprovalNodeExecutor(
            Planner planner,
            PlannedActionApplier applier,
            NodeDefinitionProvider nodeDefinitionProvider,
        LongSupplier taskIdGenerator) {
        this(planner, applier, nodeDefinitionProvider, taskIdGenerator, tools.jackson.databind.json.JsonMapper.builder().findAndAddModules().build());
    }

    /** 方法说明：注入 JSON 编码器，用于把节点级超时任务写入持久化调度载荷。 */
    public ApprovalNodeExecutor(
            Planner planner,
            PlannedActionApplier applier,
            NodeDefinitionProvider nodeDefinitionProvider,
            LongSupplier taskIdGenerator,
            ObjectMapper objectMapper) {
        if (planner == null) {
            throw new IllegalArgumentException("planner is required");
        }
        if (applier == null) {
            throw new IllegalArgumentException("applier is required");
        }
        if (nodeDefinitionProvider == null) {
            throw new IllegalArgumentException("nodeDefinitionProvider is required");
        }
        this.planner = planner;
        this.applier = applier;
        this.nodeDefinitionProvider = nodeDefinitionProvider;
        this.taskIdGenerator = taskIdGenerator;
        this.objectMapper = objectMapper == null ? tools.jackson.databind.json.JsonMapper.builder().findAndAddModules().build() : objectMapper;
    }

    /** 动作规划结果：携带跨实例退回终态、退回路由变更及动态目标解析，避免单例执行器使用可变实例字段。 */
    private record ActionPlan(List<PlannedAction> actions,
                              String parentReturnInstanceStatus,
                              List<ReturnRouteChange> returnRouteChanges,
                              Map<Long, String> resolvedReturnModes,
                              Set<Long> handoffRejectTaskIds) {
    }

    /** 方法说明：执行审批节点命令批次，并输出 ChangeSet 与 Kernel 调度信号。
     *  核心逻辑：
     *  - 一个审批节点的一批命令（approve/reject/转办/加签/跳转/退回/撤回/超时）统一走
     *    "Planner 规划 → PlannedActionApplier 落 ChangeSet → 转 KernelSignal" 三步，一次 WAL 提交。
     *  - ① 首次激活（无任务）先按 assignees 生成任务；② 常规动作由 Planner 在副本状态上
     *    评估签核策略产出计划动作；③ 跨节点激活计划动作转成 MOVE/FORK 信号交给 Kernel 推进。
     *  - 节点自身不直接调度 Token，只产出"下一步去哪"的信号——这是 Run-to-completion
     *    的关键：审批通过后的自动流转由 Kernel.scheduleBranch 负责。 */
    @Override
    public NodeExecutionResult execute(NodeExecutionCommand command) {
        // ① 解析当前审批节点的编译定义（命令携带的定义提供者优先，回退共享固定提供者）
        NodeDefinitionProvider provider = command.nodeDefinitionProvider() != null
                ? command.nodeDefinitionProvider() : nodeDefinitionProvider;
        ExecutionGraphNode nodeDef = provider.resolve(command.nodeState().getNodeDefKey());
        // ② 判断是否首次激活（任务数 0 且有 assignees）——首次激活要为每个处理人生成任务
        boolean freshActivation = isFreshActivation(command, nodeDef);
        validateTasksPending(command);

        List<PlannedAction> plannedActions = new ArrayList<>();
        if (freshActivation) {
            plannedActions.addAll(activationIntents(command, nodeDef));
        }
        // ③ 过滤出真正的审批动作（approve/reject），其余动作（转办/加签/跳转/撤回）走 actionPlannedActions
        List<Command> approvalCommands = command.commands().stream()
                .filter(item -> item.getAction() == ActionType.APPROVE || item.getAction() == ActionType.REJECT)
                .toList();
        ActionPlan actionPlan = actionPlannedActions(command, nodeDef);
        plannedActions.addAll(actionPlan.actions());
        List<Command> effectiveCommands = new ArrayList<>(approvalCommands);
        // ④ 展开节点级超时批次为逐个任务命令，AUTO_APPROVE/AUTO_REJECT 折算成真实审批动作，
        //    与人工审批同一路径求值（保证签核策略对"超时通过"同样生效）
        List<Command> timeoutCommands = expandTimeoutCommands(command.commands(), command.nodeState()).stream()
                .filter(item -> item.getAction() == ActionType.TIMEOUT_TRIGGER)
                .filter(item -> item.getTaskId() != null
                        && command.nodeState().pendingTaskIds().contains(item.getTaskId()))
                .toList();
        for (var timeout : timeoutCommands) {
            TimeoutAction timeoutAction = timeoutAction(timeout);
            if (timeoutAction == TimeoutAction.AUTO_APPROVE || timeoutAction == TimeoutAction.AUTO_REJECT) {
                timeout.setAction(timeoutAction == TimeoutAction.AUTO_APPROVE
                        ? ActionType.APPROVE : ActionType.REJECT);
                effectiveCommands.add(timeout);
            }
        }
        List<Command> finalDecisionCommands = effectiveCommands.stream()
                .filter(item -> item.getTaskId() != null && command.nodeState().isAddSignDecisionTask(item.getTaskId()))
                .toList();
        if (finalDecisionCommands.size() > 1) {
            throw new IllegalArgumentException("only one add-sign final decision may be handled in a command batch");
        }
        // ⑤ 最终决定任务不再交给普通会签/或签策略：它拥有当前节点的明确终态决定权。
        if (!finalDecisionCommands.isEmpty()) {
            if (effectiveCommands.size() != 1) {
                throw new IllegalArgumentException("add-sign final decision cannot be mixed with other approval actions");
            }
            Command decision = finalDecisionCommands.getFirst();
            NodeStatus terminalStatus = decision.getAction() == ActionType.APPROVE
                    ? NodeStatus.APPROVED : NodeStatus.REJECTED;
            decision.getExtra().put("addSignFinalDecision", true);
            plannedActions.add(PlannedAction.markTaskDone(decision.getTaskId(),
                    terminalStatus == NodeStatus.APPROVED ? TaskStatus.APPROVED : TaskStatus.REJECTED));
            plannedActions.add(PlannedAction.terminateNode(terminalStatus));
            appendTerminalRouteActions(plannedActions, command, nodeDef, terminalStatus);
        } else if (!actionPlan.handoffRejectTaskIds().isEmpty()) {
            // 创建最终决定任务的同一批次只落任务状态，不允许普通签核策略提前结束节点。
            for (Command item : effectiveCommands) {
                if (!actionPlan.handoffRejectTaskIds().contains(item.getTaskId())) {
                    plannedActions.add(PlannedAction.markTaskDone(item.getTaskId(),
                            item.getAction() == ActionType.APPROVE ? TaskStatus.APPROVED : TaskStatus.REJECTED));
                }
            }
        // ⑥ 核心：Planner 在 NodeState 副本上评估常规会签/或签/比例签。
        } else if (!effectiveCommands.isEmpty()) {
            plannedActions.addAll(planner.plan(command.nodeState(), effectiveCommands, nodeDef,
                    command.compiledDefinition()));
        }

        // ⑥ PlannedActionApplier 把全部计划动作落成 ChangeSet（任务状态/节点状态/激活记录/加签关系等）
        ChangeSet changeSet = applier.execute(command.nodeState(), plannedActions);
        // ⑦ 撤回命令额外把实例置为 CANCELED（审批节点是唯一能承接撤回动作的入口）；
        //    跨实例退回/跳转同样以实例终态收口（REJECTED/CANCELED），控制权交回主流程。
        if (command.commands().stream().anyMatch(item -> item.getAction() == ActionType.WITHDRAW)) {
            changeSet.setInstanceStatusChange(new InstanceStatusChange("RUNNING", "CANCELED"));
        } else if (actionPlan.parentReturnInstanceStatus() != null) {
            changeSet.setInstanceStatusChange(new InstanceStatusChange("RUNNING", actionPlan.parentReturnInstanceStatus()));
        }
        // ⑦.1 写入退回路由变更（直送栈推入/顺序清栈/退回开始节点等待态）
        if (actionPlan.returnRouteChanges() != null && !actionPlan.returnRouteChanges().isEmpty()) {
            actionPlan.returnRouteChanges().forEach(changeSet::addReturnRouteChange);
        }
        // ⑧ 附加能力：节点级超时调度登记 / 生命周期事件 / 审计 / 命令携带变量落库 / 动态指派 / 条件线与直送覆盖
        appendTimeoutSchedule(changeSet, command, nodeDef, freshActivation);
        appendLifecycleEvents(changeSet, command, nodeDef, timeoutCommands, freshActivation);
        String designationSummary = applyDesignations(changeSet, command, nodeDef);
        appendAuditEntries(changeSet, command, timeoutCommands, actionPlan.resolvedReturnModes(), designationSummary);
        applyCommandVariables(changeSet, command);
        applyConditionalTarget(changeSet, command);
        applyDirectReturnIfActive(changeSet, command);
        cancelDanglingReturnRoutesOnTerminal(changeSet, command);
        // ⑨ 把跨节点激活计划动作转成调度信号（单目标 MOVE / 多目标 FORK 扇出），返回给 Kernel
        return new NodeExecutionResult(changeSet, signalsFrom(changeSet));
    }

    /** 方法说明：把一个节点级超时批次展开为内存命令，仍由一次 Kernel/WAL 统一提交。
     *  核心逻辑：TIMEOUT_TRIGGER 命令的 extra.timeoutTaskIds 是"该批次超时的初始任务 ID"；
     *  仅当至少一个种子任务属于当前节点周期时才展开，同时纳入同周期转办后继或未完成加签任务；
     *  上一周期滞后定时器不匹配当前 NodeState，静默忽略以避免误写空审计。 */
    private List<Command> expandTimeoutCommands(List<Command> commands,
                                                com.workflow.runtime.state.NodeState nodeState) {
        List<Command> expanded = new ArrayList<>();
        for (var command : commands) {
            // 非超时命令或缺少种子任务列表时原样保留
            Object rawTaskIds = command.getExtra().get("timeoutTaskIds");
            if (command.getAction() != ActionType.TIMEOUT_TRIGGER || !(rawTaskIds instanceof List<?> ids)) {
                expanded.add(command);
                continue;
            }
            Set<Long> seedIds = new java.util.LinkedHashSet<>();
            for (Object rawTaskId : ids) {
                if (!(rawTaskId instanceof Number number)) {
                    throw new IllegalArgumentException("timeoutTaskIds must contain numeric task IDs");
                }
                seedIds.add(number.longValue());
            }
            // 种子任务均不属于当前激活周期（滞后定时器），静默丢弃本次超时批次
            if (seedIds.stream().noneMatch(nodeState::hasTask)) {
                continue;
            }
            Set<Long> targetIds = new java.util.LinkedHashSet<>();
            boolean anySeedTransferred = false;
            for (Long seedId : seedIds) {
                if (!nodeState.hasTask(seedId)) {
                    continue;
                }
                TaskStatus st = nodeState.getStatus(seedId);
                if (st == TaskStatus.PENDING) {
                    targetIds.add(seedId);
                } else if (st == TaskStatus.TRANSFERRED) {
                    anySeedTransferred = true;
                }
            }
            // 种子已转办时覆盖整个节点待办；否则仅纳入该种子的未完成加签任务
            if (anySeedTransferred) {
                targetIds.addAll(nodeState.pendingTaskIds());
            } else {
                targetIds.addAll(nodeState.pendingAddSignTaskIdsFor(seedIds));
            }
            // 为每个目标待办展开独立的 TIMEOUT_TRIGGER 命令并携带原批次额外属性
            for (Long targetTaskId : targetIds) {
                var item = new Command();
                item.setAction(ActionType.TIMEOUT_TRIGGER);
                item.setTaskId(targetTaskId);
                item.setExpectedVersion(command.getExpectedVersion());
                item.setOperatorId(command.getOperatorId());
                item.setExtra(new HashMap<>(command.getExtra()));
                item.getExtra().remove("timeoutTaskIds");
                expanded.add(item);
            }
        }
        return expanded;
    }

    /** 方法说明：解析内部超时动作；不接受未知策略，防止调度数据静默改变业务语义。 */
    private TimeoutAction timeoutAction(Command command) {
        Object raw = command.getExtra().get("timeoutStrategy");
        if (raw == null) {
            throw new IllegalArgumentException("timeoutStrategy is required");
        }
        return TimeoutAction.valueOf(String.valueOf(raw).toUpperCase(Locale.ROOT));
    }

    /** 方法说明：在任务创建同一 ChangeSet 中登记一个节点级超时任务，所有任务共用一个调度载荷。
     *  核心逻辑：首次激活且超时策略启用时，把"该节点所有新任务 + 策略 + 触发时间"打包成
     *  ScheduledJobChange，由 JobScheduler 到点回调 TIMEOUT_TRIGGER；一个节点一个调度任务。 */
    private void appendTimeoutSchedule(ChangeSet changeSet, NodeExecutionCommand command,
                                       ExecutionGraphNode nodeDef, boolean freshActivation) {
        if (!freshActivation || changeSet.getNewTasks().isEmpty()
                || !nodeDef.timeoutPolicy().enabled()) {
            return;
        }
        var policy = nodeDef.timeoutPolicy();
        try {
            String payload = objectMapper.writeValueAsString(Map.of(
                    "instanceId", command.nodeState().getInstanceId(),
                    "nodeId", command.nodeState().getNodeId(),
                    "taskIds", changeSet.getNewTasks().stream().map(item -> item.id()).toList(),
                    "strategy", policy.action().name(),
                    "notify", policy.notifyEnabled()));
            changeSet.addScheduledJobChange(new ScheduledJobChange(
                    "TIMEOUT", payload, LocalDateTime.now().plusSeconds(policy.afterSeconds()), 5));
        } catch (JacksonException error) {
            throw new IllegalStateException("failed to serialize timeout payload", error);
        }
    }

    /** 方法说明：把生命周期事件按节点聚合写入 Outbox，一次事件携带全部任务 ID。
     *  核心逻辑：NODE_STARTED/TASKS_CREATED（首次激活）、NODE_COMPLETED/NODE_LEFT（节点终态）、
     *  TASK_TIMEOUT_NOTIFICATION（超时通知）；事件随同一 ChangeSet/WAL 落库，重启不丢。 */
    private void appendLifecycleEvents(ChangeSet changeSet, NodeExecutionCommand command,
                                       ExecutionGraphNode nodeDef,
                                       List<Command> timeoutCommands,
                                       boolean freshActivation) {
        Long instanceId = command.nodeState().getInstanceId();
        Long nodeId = command.nodeState().getNodeId();
        if (freshActivation && !changeSet.getNewTasks().isEmpty()) {
            List<Long> taskIds = changeSet.getNewTasks().stream().map(item -> item.id()).toList();
            changeSet.addEventChange(new EventChange("NODE_STARTED", instanceId, nodeId, taskIds,
                    Map.of("nodeDefKey", nodeDef.nodeDefKey())));
            changeSet.addEventChange(new EventChange("TASKS_CREATED", instanceId, nodeId, taskIds,
                    Map.of("count", taskIds.size())));
        }
        if (changeSet.getNodeStatusChange() != null) {
            var status = changeSet.getNodeStatusChange().newStatus().name();
            changeSet.addEventChange(new EventChange("NODE_COMPLETED", instanceId, nodeId,
                    command.nodeState().pendingTaskIds(), Map.of("status", status)));
            changeSet.addEventChange(new EventChange("NODE_LEFT", instanceId, nodeId,
                    List.<Long>of(), Map.of("status", status)));
        }
        if (!timeoutCommands.isEmpty()) {
            List<Long> taskIds = timeoutCommands.stream().map(item -> item.getTaskId()).toList();
            boolean notify = timeoutCommands.stream().anyMatch(item -> Boolean.parseBoolean(
                    String.valueOf(item.getExtra().getOrDefault("timeoutNotify", "false"))));
            if (notify || timeoutCommands.stream().anyMatch(item -> timeoutAction(item) == TimeoutAction.NOTIFY)) {
                changeSet.addEventChange(new EventChange("TASK_TIMEOUT_NOTIFICATION", instanceId, nodeId,
                        taskIds, Map.of("count", taskIds.size())));
            }
        }
    }

    /** 方法说明：审批通过时若有条件线且命中，用命中目标覆盖默认出口（支持自环回到自身重新激活）。
     *  核心逻辑：
     *  - "审批改量 + 条件路由"必须同命令生效：用本批次 FormVarChanges 覆盖命令变量帧后再求值条件。
     *  - 命中条件线 → 用命中目标替换全部默认出口（含 PASS 扇出的多目标），支持 count<3→自身 的自环。 */
    private void applyConditionalTarget(ChangeSet changeSet, NodeExecutionCommand command) {
        if (command.compiledDefinition() == null || changeSet.getNodeActivationRecords().isEmpty()) {
            return;
        }
        if (changeSet.getNodeStatusChange() == null
                || changeSet.getNodeStatusChange().newStatus() != NodeStatus.APPROVED) {
            return;
        }
        String nodeKey = command.nodeState().getNodeDefKey();
        // 变量帧叠加本次命令刚改的变量（尚未落库），经 VariableCodec 解码还原原始类型，保证"审批改量 + 条件路由"同命令生效
        Map<String, Object> effectiveVariables = new HashMap<>(command.variables());
        changeSet.getFormVarChanges().forEach((key, change) -> effectiveVariables.put(key, VariableCodec.decode(change.newValue())));
        String matched = RouteTableReader.firstMatchingConditionalTarget(nodeKey,
                command.compiledDefinition().routeTable(), effectiveVariables).orElse(null);
        if (matched == null || matched.isBlank()) {
            return;
        }
        // 条件线命中 → 替换全部默认出口（含 PASS 扇出的多目标），与既有"命中覆盖默认出口"语义一致
        NodeActivationRecord original = changeSet.getNodeActivationRecords().getFirst();
        changeSet.getNodeActivationRecords().clear();
        changeSet.getNodeActivationRecords().add(new NodeActivationRecord(
                original.instanceId(), matched, original.chainDepth()));
        log.debug("审批通过条件分支命中 nodeKey={} -> target={} variables={}",
                nodeKey, matched, effectiveVariables);
    }

    /**
     * 方法说明：若当前 Token 在本节点存在活跃的 DIRECT_RETURN 退回记录且本次节点审批通过，
     * 消费该记录并将出口重定向到退回发起节点（跳过中间节点，优先级高于常规/条件出边）。
     */
    private void applyDirectReturnIfActive(ChangeSet changeSet, NodeExecutionCommand command) {
        if (changeSet.getNodeStatusChange() == null
                || changeSet.getNodeStatusChange().newStatus() != NodeStatus.APPROVED
                || changeSet.getNodeActivationRecords().isEmpty()) {
            return;
        }
        long tokenId = command.token().tokenId();
        String nodeKey = command.nodeState().getNodeDefKey();
        ActiveReturnRoute route = command.overrides().topReturnRouteFor(tokenId, nodeKey).orElse(null);
        if (route == null || route.returnMode() != ReturnMode.DIRECT_RETURN
                || route.returnFromNodeKey() == null || route.returnFromNodeKey().isBlank()) {
            return;
        }
        changeSet.addReturnRouteChange(new ReturnRouteChange(
                route.id(),
                command.nodeState().getInstanceId(),
                tokenId,
                route.returnFromNodeKey(),
                route.returnToNodeKey(),
                route.returnMode().name(),
                route.assigneeMode().name(),
                "CONSUMED",
                false));
        NodeActivationRecord original = changeSet.getNodeActivationRecords().getFirst();
        changeSet.getNodeActivationRecords().clear();
        changeSet.getNodeActivationRecords().add(new NodeActivationRecord(
                original.instanceId(), route.returnFromNodeKey(), original.chainDepth()));
        log.info("审批通过触发退回直送 instanceId={} tokenId={} fromNode={} -> directReturnTarget={}",
                command.nodeState().getInstanceId(), tokenId, nodeKey, route.returnFromNodeKey());
    }

    /** 方法说明：节点被 REJECT 或 WITHDRAW 终结时取消当前 Token 上悬空的退回直送栈。 */
    private void cancelDanglingReturnRoutesOnTerminal(ChangeSet changeSet, NodeExecutionCommand command) {
        if (changeSet.getNodeStatusChange() == null) {
            return;
        }
        NodeStatus status = changeSet.getNodeStatusChange().newStatus();
        if (status != NodeStatus.REJECTED && status != NodeStatus.VOIDED) {
            return;
        }
        long tokenId = command.token().tokenId();
        boolean hasActive = command.overrides().activeReturnRoutes().stream()
                .anyMatch(r -> r.tokenId() == tokenId);
        if (hasActive) {
            changeSet.addReturnRouteChange(new ReturnRouteChange(
                    0L, command.nodeState().getInstanceId(), tokenId,
                    command.nodeState().getNodeDefKey(), command.nodeState().getNodeDefKey(),
                    ReturnMode.SEQUENTIAL.name(), "CONFIGURED_ASSIGNEES", "CANCELED", true));
        }
    }

    /**
     * 方法说明：校验并处理审批通过时提交的动态指派规则（审批人指派 / 网关分支指派）。
     * 返回简明指派摘要供审计记录拼接。
     */
    private String applyDesignations(ChangeSet changeSet, NodeExecutionCommand command, ExecutionGraphNode nodeDef) {
        List<DesignationRuleConfig> rules = nodeDef.designations();
        List<Command> approveCommands = command.commands().stream()
                .filter(c -> c.getAction() == ActionType.APPROVE)
                .toList();
        if (approveCommands.isEmpty()) {
            return null;
        }
        boolean nodeCompleted = changeSet.getNodeStatusChange() != null
                && changeSet.getNodeStatusChange().newStatus() == NodeStatus.APPROVED;
        boolean everyApprover = nodeDef.designationTriggerMode() == DesignationTriggerMode.EVERY_APPROVER;
        CompiledDefinition compiledDef = command.compiledDefinition();
        Long instanceId = command.nodeState().getInstanceId();
        String sourceNodeKey = command.nodeState().getNodeDefKey();

        Map<String, DesignationRuleConfig> ruleByTarget = new HashMap<>();
        if (rules != null) {
            for (DesignationRuleConfig rule : rules) {
                if (rule.targetNodeKey() != null) {
                    ruleByTarget.put(rule.targetNodeKey(), rule);
                }
            }
        }

        List<String> summaryParts = new ArrayList<>();
        Set<String> submittedTargets = new HashSet<>();
        for (Command item : approveCommands) {
            List<DesignationInput> inputs = parseDesignationInputs(item.getExtra().get("designations"));
            if (inputs.isEmpty()) {
                continue;
            }
            for (DesignationInput input : inputs) {
                if (input == null || input.targetNodeKey() == null || input.targetNodeKey().isBlank()) {
                    throw new IllegalArgumentException("designation targetNodeKey is required");
                }
                DesignationRuleConfig rule = ruleByTarget.get(input.targetNodeKey());
                if (rule == null) {
                    throw new IllegalArgumentException(
                            "node " + sourceNodeKey + " does not configure designation rule for target: "
                                    + input.targetNodeKey());
                }
                List<String> normalizedValues = validateDesignationValues(rule, input.values(), compiledDef, sourceNodeKey);
                if (normalizedValues.isEmpty()) {
                    continue;
                }
                submittedTargets.add(rule.targetNodeKey());
                changeSet.addNodeDesignationChange(new NodeDesignationChange(
                        nextId(),
                        instanceId,
                        sourceNodeKey,
                        item.getTaskId(),
                        item.getOperatorId() == null ? 0L : item.getOperatorId(),
                        rule.targetNodeKey(),
                        rule.type().name(),
                        normalizedValues));
                if (rule.type() == DesignationType.ASSIGNEE) {
                    summaryParts.add("指派 " + rule.targetNodeKey() + " 处理人: " + String.join(",", normalizedValues));
                } else {
                    summaryParts.add("指派 " + rule.targetNodeKey() + " 分支: " + String.join(",", normalizedValues));
                }
            }
        }

        // 必填校验：EVERY_APPROVER 每次审批检查；LAST_APPROVER_ONLY 仅在节点本次审批将完成时检查
        // 系统超时自动通过不强制要求人工填写动态指派
        boolean onlyTimeoutApproves = approveCommands.stream()
                .allMatch(c -> c.getExtra().containsKey("timeoutStrategy"));
        if (!onlyTimeoutApproves && rules != null && !rules.isEmpty() && (everyApprover || nodeCompleted)) {
            for (DesignationRuleConfig rule : rules) {
                if (!rule.required()) {
                    continue;
                }
                if (submittedTargets.contains(rule.targetNodeKey())) {
                    continue;
                }
                boolean hasExisting = rule.type() == DesignationType.ASSIGNEE
                        ? !command.overrides().assigneeDesignations().getOrDefault(rule.targetNodeKey(), List.of()).isEmpty()
                        : !command.overrides().gatewayDesignations().getOrDefault(rule.targetNodeKey(), List.of()).isEmpty();
                if (!hasExisting) {
                    throw new IllegalArgumentException(
                            "必须先指派后续节点 " + rule.targetNodeKey()
                                    + (rule.type() == DesignationType.ASSIGNEE ? " 的审批人" : " 的分支"));
                }
            }
        }
        // ④ 对本次提交的指派摘要记录关键流转日志，便于排查后续节点审批人或网关分支被覆盖的原因
        if (!summaryParts.isEmpty()) {
            log.info("审批写入动态指派 instanceId={} sourceNode={} summary={}",
                    instanceId, sourceNodeKey, String.join("；", summaryParts));
        }
        return summaryParts.isEmpty() ? null : String.join("；", summaryParts);
    }

    /**
     * 方法说明：校验并归一化动态指派值：审批人需为正数且在候选范围内，
     * 网关分支需为目标网关出边目标，并遵守单选/多选与互斥网关约束。
     */
    private List<String> validateDesignationValues(DesignationRuleConfig rule,
                                                   List<String> rawValues,
                                                   CompiledDefinition compiledDef,
                                                   String sourceNodeKey) {
        if (rawValues == null || rawValues.isEmpty()) {
            return List.of();
        }
        List<String> distinct = rawValues.stream()
                .filter(v -> v != null && !v.isBlank())
                .map(String::trim)
                .distinct()
                .toList();
        if (distinct.isEmpty()) {
            return List.of();
        }
        // 审批人指派：去重后解析为正数并校验单选与候选范围
        if (rule.type() == DesignationType.ASSIGNEE) {
            if (!rule.multiple() && distinct.size() > 1) {
                throw new IllegalArgumentException(
                        "designation rule for " + rule.targetNodeKey() + " at node " + sourceNodeKey
                                + " only allows a single assignee");
            }
            Set<Long> candidates = resolveDesignationCandidates(rule, compiledDef);
            boolean candidateRestricted = rule.useTargetNodeAssignees()
                    || !rule.candidateAssigneeIds().isEmpty();
            List<String> normalized = new ArrayList<>(distinct.size());
            for (String raw : distinct) {
                long uid;
                try {
                    uid = Long.parseLong(raw);
                } catch (NumberFormatException error) {
                    throw new IllegalArgumentException("invalid designated assigneeId: " + raw);
                }
                if (uid <= 0) {
                    throw new IllegalArgumentException("designated assigneeId must be positive: " + raw);
                }
                if (candidateRestricted && !candidates.contains(uid)) {
                    throw new IllegalArgumentException(
                            "designated assigneeId " + uid + " is not in allowed candidates for " + rule.targetNodeKey());
                }
                normalized.add(String.valueOf(uid));
            }
            return List.copyOf(normalized);
        }

        // 网关分支指派：校验目标为条件网关、出边合法，且满足单选/互斥网关约束
        // GATEWAY_BRANCH
        if (compiledDef != null && compiledDef.graph() != null) {
            ExecutionGraphNode targetNode = compiledDef.graph().node(rule.targetNodeKey()).orElse(null);
            if (targetNode == null) {
                throw new IllegalArgumentException("designated gateway node not found: " + rule.targetNodeKey());
            }
            if (targetNode.nodeType() != NodeType.EXCLUSIVE_GATEWAY
                    && targetNode.nodeType() != NodeType.INCLUSIVE_GATEWAY) {
                throw new IllegalArgumentException("designated node is not a conditional gateway: " + rule.targetNodeKey());
            }
            if (targetNode.nodeType() == NodeType.EXCLUSIVE_GATEWAY && distinct.size() > 1) {
                throw new IllegalArgumentException(
                        "EXCLUSIVE_GATEWAY " + rule.targetNodeKey() + " only allows a single designated branch");
            }
            if (!rule.multiple() && distinct.size() > 1) {
                throw new IllegalArgumentException(
                        "designation rule for gateway " + rule.targetNodeKey() + " only allows a single branch");
            }
            Set<String> validTargets = new HashSet<>();
            for (Edge edge : RouteTableReader.outgoing(rule.targetNodeKey(), compiledDef.routeTable())) {
                validTargets.add(edge.targetNodeKey());
            }
            for (String branch : distinct) {
                if (!validTargets.contains(branch)) {
                    throw new IllegalArgumentException(
                            "branch target " + branch + " is not an outgoing edge of gateway " + rule.targetNodeKey());
                }
            }
        } else if (!rule.multiple() && distinct.size() > 1) {
            throw new IllegalArgumentException(
                    "designation rule for gateway " + rule.targetNodeKey() + " only allows a single branch");
        }
        return distinct;
    }

    /**
     * 方法说明：合并动态指派候选来源。手工候选与目标节点静态审批人取并集；
     * 两者都未启用时返回空集合，保持历史“可输入任意合法用户 ID”的语义。
     */
    private Set<Long> resolveDesignationCandidates(DesignationRuleConfig rule,
                                                    CompiledDefinition compiledDef) {
        Set<Long> candidates = new HashSet<>(rule.candidateAssigneeIds());
        if (rule.useTargetNodeAssignees() && compiledDef != null && compiledDef.graph() != null) {
            compiledDef.graph().node(rule.targetNodeKey())
                    .ifPresent(target -> candidates.addAll(target.assigneeIds()));
        }
        return Set.copyOf(candidates);
    }

    /** 方法说明：解析命令 extra 中的动态指派输入，兼容 DesignationInput 对象与 Map 结构。 */
    private List<DesignationInput> parseDesignationInputs(Object raw) {
        if (!(raw instanceof List<?> list) || list.isEmpty()) {
            return List.of();
        }
        List<DesignationInput> result = new ArrayList<>(list.size());
        for (Object elem : list) {
            if (elem instanceof DesignationInput input) {
                result.add(input);
            } else if (elem instanceof Map<?, ?> map) {
                Object target = map.get("targetNodeKey");
                Object type = map.get("designationType");
                Object rawVals = map.get("values");
                List<String> vals = new ArrayList<>();
                if (rawVals instanceof List<?> vl) {
                    for (Object v : vl) {
                        if (v != null && !String.valueOf(v).isBlank()) {
                            vals.add(String.valueOf(v).trim());
                        }
                    }
                }
                result.add(new DesignationInput(
                        target == null ? null : String.valueOf(target).trim(),
                        type == null ? null : String.valueOf(type).trim(),
                        vals));
            }
        }
        return result;
    }

    /** 方法说明：把审批命令携带的流程变量转为 FormVariableChange，旧值取变量帧快照用于撤回冲突判断。 */
    private void applyCommandVariables(ChangeSet changeSet, NodeExecutionCommand command) {
        for (Command item : command.commands()) {
            if (item.getAction() != ActionType.APPROVE) {
                continue;
            }
            Object raw = item.getExtra().get("variables");
            if (!(raw instanceof Map<?, ?> vars) || vars.isEmpty()) {
                continue;
            }
            for (Map.Entry<?, ?> entry : vars.entrySet()) {
                String key = String.valueOf(entry.getKey()).replaceAll("\\p{Cntrl}", "");
                if (key.isEmpty()) {
                    continue;
                }
                Object newValue = entry.getValue();
                if (newValue == null) {
                    continue;
                }
                Object oldValue = command.variables().get(key);
                changeSet.addFormVariableChange(new FormVariableChange(
                        key,
                        oldValue == null ? null : encodeVariable(oldValue),
                        encodeVariable(newValue),
                        null));
            }
        }
    }

    /** 方法说明：把变量值编码为落库字符串——统一 JSON（读侧可无损还原类型，见 VariableCodec）。 */
    private String encodeVariable(Object value) {
        return VariableCodec.encode(value);
    }

    /** 方法说明：为每个命令写入稳定审计项，保留目标节点/目标处理人等上下文并随同一 ChangeSet/WAL 落库；
     *  空转的超时触发（无任何匹配待办任务可处理）不写入误导性审计。 */
    private void appendAuditEntries(ChangeSet changeSet, NodeExecutionCommand command,
                                    List<Command> timeoutCommands,
                                    Map<Long, String> resolvedReturnModes,
                                    String designationSummary) {
        for (Command item : command.commands()) {
            if (item.getAction() == ActionType.TIMEOUT_TRIGGER && timeoutCommands.isEmpty()) {
                continue;
            }
            String opinion = item.getAction() == ActionType.TIMEOUT_TRIGGER
                    ? formatTimeoutAuditOpinion(item, timeoutCommands.size())
                    : formatAuditOpinion(item, resolvedReturnModes, designationSummary);
            Long delegatorId = extractLongExtra(item, "delegationPrincipalUserId");
            Long delegationRuleId = extractLongExtra(item, "delegationRuleId");
            changeSet.getAuditEntries().add(new AuditEntry(
                    command.nodeState().getNodeId(), item.getTaskId(), item.getOperatorId(),
                    item.getAction() == null ? "UNKNOWN" : item.getAction().name(),
                    opinion, true, delegatorId, delegationRuleId));
        }
    }

    /** 方法说明：从命令扩展字段安全提取长整型值（用于写入委托被代理人与规则 ID）。 */
    private static Long extractLongExtra(Command item, String key) {
        Object raw = item.getExtra().get(key);
        if (raw instanceof Number number) {
            return number.longValue();
        }
        return null;
    }

    /** 方法说明：按超时策略生成超时触发审计意见文本。 */
    private String formatTimeoutAuditOpinion(Command item, int affectedCount) {
        TimeoutAction timeoutAction = timeoutAction(item);
        return switch (timeoutAction) {
            case AUTO_APPROVE -> "超时自动通过（处理 " + affectedCount + " 条待办任务）";
            case AUTO_REJECT -> "超时自动驳回（处理 " + affectedCount + " 条待办任务）";
            case NOTIFY -> "超时触发提醒（涉及 " + affectedCount + " 条待办任务）";
        };
    }

    /** 方法说明：拼装人工审批动作的审计意见，补充转办/加签/退回/跳审摘要、变量更新与动态指派信息。 */
    private static String formatAuditOpinion(Command item,
                                             Map<Long, String> resolvedReturnModes,
                                             String designationSummary) {
        ActionType action = item.getAction();
        String rawOpinion = item.getOpinion() == null || item.getOpinion().isBlank()
                ? null : item.getOpinion().trim();
        String summary = null;
        // 转办/加签/退回/跳审生成对应动作摘要，随后与原始意见拼接
        if (Boolean.TRUE.equals(item.getExtra().get("addSignFinalDecision"))) {
            summary = "加签最终决定：" + (action == ActionType.APPROVE ? "通过" : "拒绝");
        } else if (action == ActionType.TRANSFER && item.getTargetAssigneeId() != null) {
            summary = "转办给处理人 " + item.getTargetAssigneeId();
        } else if (action == ActionType.ADD_SIGN && item.getTargetAssigneeId() != null) {
            AddSignStrategy strategy = AddSignStrategy.parse(
                    String.valueOf(item.getExtra().getOrDefault("addSignStrategy", "PARALLEL")));
            String label = switch (strategy) {
                case BEFORE -> "前加签";
                case AFTER -> "后加签";
                case PARALLEL -> "并行加签";
            };
            summary = label
                    + "处理人 " + item.getTargetAssigneeId();
        } else if (action == ActionType.REJECT_TO_NODE
                && item.getTargetNodeDefKey() != null && !item.getTargetNodeDefKey().isBlank()) {
            String modeLabel = "";
            if (resolvedReturnModes != null && item.getTaskId() != null) {
                String mode = resolvedReturnModes.get(item.getTaskId());
                if ("DIRECT_RETURN".equals(mode)) {
                    modeLabel = "（退回后直送）";
                } else if ("SEQUENTIAL".equals(mode)) {
                    modeLabel = "（退回后顺序执行）";
                }
            }
            summary = "退回至节点 " + item.getTargetNodeDefKey().trim() + modeLabel;
        } else if (action == ActionType.JUMP_TO_NODE
                && item.getTargetNodeDefKey() != null && !item.getTargetNodeDefKey().isBlank()) {
            summary = "跳审至节点 " + item.getTargetNodeDefKey().trim();
        } else if (action == ActionType.APPROVE) {
            // 审批通过时附带变量更新键名与动态指派摘要
            StringBuilder note = new StringBuilder();
            if (item.getExtra().get("variables") instanceof Map<?, ?> vars && !vars.isEmpty()) {
                String keys = vars.keySet().stream().map(String::valueOf).limit(6)
                        .collect(java.util.stream.Collectors.joining(", "));
                if (vars.size() > 6) {
                    keys += " 等 " + vars.size() + " 项";
                }
                note.append("（更新变量：").append(keys).append("）");
            }
            if (designationSummary != null && !designationSummary.isBlank()) {
                if (!note.isEmpty()) {
                    note.append(" ");
                }
                note.append("（").append(designationSummary).append("）");
            }
            if (!note.isEmpty()) {
                return truncateAuditOpinion(rawOpinion == null ? note.toString() : rawOpinion + " " + note);
            }
        }
        if (summary != null) {
            return truncateAuditOpinion(rawOpinion == null ? summary : summary + " · " + rawOpinion);
        }
        return truncateAuditOpinion(rawOpinion);
    }

    /** 方法说明：将审计意见截断到 500 字符以内，超长时以省略号结尾。 */
    private static String truncateAuditOpinion(String text) {
        if (text == null || text.length() <= 500) {
            return text;
        }
        return text.substring(0, 497) + "...";
    }

    /** 方法说明：把转办、加签、跳审、退回和撤回转换为可落 WAL 的内部意图。
     *  核心逻辑：
     *  - ADD_SIGN/TRANSFER：为源任务派生新任务（加签 BEFORE/AFTER 位置或转给他人），
     *    需要目标处理人 + 任务 ID 生成器。
     *  - JUMP_TO_NODE/REJECT_TO_NODE：作废/驳回源任务 → 节点置 JUMPED → 激活目标节点
     *    （跳转/退回的本质 = 结束当前节点并激活指定节点）。
     *  - WITHDRAW：节点置 VOIDED（实例 CANCELED 由 execute 里统一补 InstanceStatusChange）。 */
    private ActionPlan actionPlannedActions(NodeExecutionCommand command, ExecutionGraphNode nodeDef) {
        List<PlannedAction> plannedActions = new ArrayList<>();
        List<ReturnRouteChange> returnRouteChanges = new ArrayList<>();
        Map<Long, String> resolvedReturnModes = new HashMap<>();
        Set<Long> handoffRejectTaskIds = new HashSet<>();
        String parentReturnInstanceStatus = null;
        for (Command item : command.commands()) {
            ActionType action = item.getAction();
            if (action == ActionType.ADD_SIGN || action == ActionType.TRANSFER) {
                // ① 加签/转办：新建一个任务实例，挂到源任务的关系链
                Long sourceTaskId = requireSourceTask(command, item);
                Long targetAssignee = item.getTargetAssigneeId();
                if (targetAssignee == null || taskIdGenerator == null) {
                    throw new IllegalArgumentException("add-sign/transfer requires targetAssigneeId and task generator");
                }
                long newTaskId = taskIdGenerator.getAsLong();
                String position = String.valueOf(item.getExtra().getOrDefault("position", "AFTER"));
                if (!position.equals("BEFORE") && !position.equals("AFTER")) {
                    throw new IllegalArgumentException("position must be BEFORE or AFTER");
                }
                AddSignStrategy strategy = AddSignStrategy.parse(
                        String.valueOf(item.getExtra().getOrDefault("addSignStrategy", "PARALLEL")));
                AddSignRejectPolicy rejectPolicy = AddSignRejectPolicy.parse(
                        String.valueOf(item.getExtra().getOrDefault("addSignRejectPolicy", "TERMINATE")));
                if (action == ActionType.ADD_SIGN && rejectPolicy == AddSignRejectPolicy.HANDOFF_TO_ADDER) {
                    if (strategy == AddSignStrategy.PARALLEL) {
                        throw new IllegalArgumentException("HANDOFF_TO_ADDER requires BEFORE or AFTER add-sign strategy");
                    }
                    if (command.nodeState().hasHandoffAddSignForParent(sourceTaskId)) {
                        throw new IllegalArgumentException("only one HANDOFF_TO_ADDER add-sign is allowed for the same source task");
                    }
                }
                Long delegatorId = extractLongExtra(item, "delegationPrincipalUserId");
                Long delegationRuleId = extractLongExtra(item, "delegationRuleId");
                plannedActions.add(action == ActionType.ADD_SIGN
                        ? PlannedAction.addSignTask(sourceTaskId, newTaskId, targetAssignee, position,
                        strategy.name(), rejectPolicy.name())
                        : PlannedAction.transferTask(sourceTaskId, newTaskId, targetAssignee,
                        delegatorId, delegationRuleId));
            } else if (action == ActionType.REJECT && item.getTaskId() != null) {
                command.nodeState().handoffForRejectedTask(item.getTaskId()).ifPresent(handoff -> {
                    if (taskIdGenerator == null) {
                        throw new IllegalStateException("task generator is required for add-sign final decision");
                    }
                    long finalDecisionTaskId = taskIdGenerator.getAsLong();
                    plannedActions.add(PlannedAction.markTaskDone(item.getTaskId(), TaskStatus.REJECTED));
                    if (handoff.supersededTaskId() != item.getTaskId()
                            && command.nodeState().getStatus(handoff.supersededTaskId()) == TaskStatus.PENDING) {
                        plannedActions.add(PlannedAction.markTaskDone(handoff.supersededTaskId(), TaskStatus.VOIDED));
                    }
                    plannedActions.add(PlannedAction.addSignDecisionTask(handoff.rejectedAddSignTaskId(),
                            finalDecisionTaskId, handoff.decisionAssigneeId()));
                    handoffRejectTaskIds.add(item.getTaskId());
                    log.info("加签拒绝转交最终决定 instanceId={} nodeId={} rejectedTaskId={} decisionTaskId={} assigneeId={}",
                            command.nodeState().getInstanceId(), command.nodeState().getNodeId(), item.getTaskId(),
                            finalDecisionTaskId, handoff.decisionAssigneeId());
                });
            } else if (action == ActionType.JUMP_TO_NODE || action == ActionType.REJECT_TO_NODE) {
                boolean isParentReturn = item.getExtra().containsKey(SubProcessCoordinator.EXTRA_PARENT_RETURN_TARGET);
                String targetKey = item.getTargetNodeDefKey() == null ? null : item.getTargetNodeDefKey().trim();
                ReturnMode effectiveReturnMode = null;
                if (action == ActionType.REJECT_TO_NODE) {
                    ReturnPolicyConfig policy = nodeDef.returnPolicy();
                    if (policy.hasFixedTarget()) {
                        if (targetKey == null || targetKey.isBlank()) {
                            targetKey = policy.fixedTargetNodeKey();
                            item.setTargetNodeDefKey(targetKey);
                        } else if (!policy.fixedTargetNodeKey().equals(targetKey) && !isParentReturn) {
                            throw new IllegalArgumentException(
                                    "该节点已配置固定退回目标: " + policy.fixedTargetNodeKey());
                        }
                    }
                    if (targetKey == null || targetKey.isBlank()) {
                        throw new IllegalArgumentException("targetNodeDefKey is required");
                    }
                    if (!isParentReturn) {
                        validateReturnTargetRuntime(command, nodeDef, policy, targetKey);
                    }
                    effectiveReturnMode = resolveEffectiveReturnMode(policy, item.getExtra().get("returnMode"));
                } else {
                    if (targetKey == null || targetKey.isBlank()) {
                        throw new IllegalArgumentException("targetNodeDefKey is required");
                    }
                }
                Long sourceTaskId = requireSourceTask(command, item);
                plannedActions.add(PlannedAction.markTaskDone(sourceTaskId,
                        action == ActionType.JUMP_TO_NODE ? TaskStatus.VOIDED
                                : TaskStatus.REJECTED));
                plannedActions.add(PlannedAction.terminateNode(NodeStatus.JUMPED));
                if (action == ActionType.REJECT_TO_NODE && !isParentReturn) {
                    resolvedReturnModes.put(sourceTaskId, effectiveReturnMode.name());
                    long tokenId = command.token().tokenId();
                    Long instanceId = command.nodeState().getInstanceId();
                    String fromKey = command.nodeState().getNodeDefKey();
                    String startNodeKey = command.compiledDefinition() == null
                            ? null : command.compiledDefinition().startNodeKey();
                    boolean targetIsStart = startNodeKey != null && startNodeKey.equals(targetKey);
                    String assigneeMode = nodeDef.returnPolicy().assigneeMode().name();
                    if (effectiveReturnMode == ReturnMode.DIRECT_RETURN) {
                        // 直送模式：推入栈顶（支持嵌套退回直送）
                        returnRouteChanges.add(new ReturnRouteChange(
                                nextId(), instanceId, tokenId, fromKey, targetKey,
                                ReturnMode.DIRECT_RETURN.name(), assigneeMode, "ACTIVE", false));
                    } else if (targetIsStart) {
                        // 顺序退回开始节点：先清空旧直送栈，再写入等待发起人重提的记录
                        returnRouteChanges.add(new ReturnRouteChange(
                                nextId(), instanceId, tokenId, fromKey, targetKey,
                                ReturnMode.SEQUENTIAL.name(), assigneeMode, "ACTIVE", true));
                    } else {
                        // 顺序退回普通审批节点：若该 Token 存在未消费的直送栈则清空
                        boolean hasActive = command.overrides().activeReturnRoutes().stream()
                                .anyMatch(r -> r.tokenId() == tokenId);
                        if (hasActive) {
                            returnRouteChanges.add(new ReturnRouteChange(
                                    0L, instanceId, tokenId, fromKey, targetKey,
                                    ReturnMode.SEQUENTIAL.name(), assigneeMode, "CANCELED", true));
                        }
                    }
                }
                // ②.1 退回/跳转到主流程（目标节点不属于本子流程定义）：不在子流程内激活目标，
                //     而是把子实例置终态，由终态事件携带父目标节点、恢复链把父 Token 移动到该节点。
                if (isParentReturn) {
                    parentReturnInstanceStatus = action == ActionType.JUMP_TO_NODE ? "CANCELED" : "REJECTED";
                } else {
                    plannedActions.add(PlannedAction.activateTargetNode(targetKey, nodeDef.defaultChainDepth()));
                }
            } else if (action == ActionType.WITHDRAW) {
                // ③ 撤回：当前节点作废（实例 CANCELED 由 execute 补充）
                plannedActions.add(PlannedAction.terminateNode(NodeStatus.VOIDED));
            }
        }
        return new ActionPlan(plannedActions, parentReturnInstanceStatus, returnRouteChanges,
                resolvedReturnModes, Set.copyOf(handoffRejectTaskIds));
    }

    /** 方法说明：最终决定任务结束节点后，沿普通审批节点相同的通过/驳回路由继续执行。 */
    private void appendTerminalRouteActions(List<PlannedAction> plannedActions, NodeExecutionCommand command,
                                            ExecutionGraphNode nodeDef, NodeStatus terminalStatus) {
        if (command.compiledDefinition() == null) {
            return;
        }
        if (terminalStatus == NodeStatus.REJECTED) {
            RouteTableReader.rejectTarget(nodeDef.nodeDefKey(), command.compiledDefinition().routeTable())
                    .ifPresent(target -> plannedActions.add(PlannedAction.activateTargetNode(target, nodeDef.defaultChainDepth())));
            return;
        }
        for (String target : RouteTableReader.passTargets(nodeDef.nodeDefKey(), command.compiledDefinition().routeTable())) {
            plannedActions.add(PlannedAction.activateTargetNode(target, nodeDef.defaultChainDepth()));
        }
    }

    /** 方法说明：运行时校验退回目标不是当前节点、存在且类型合法、位于白名单内且为已流转过的历史节点。 */
    private void validateReturnTargetRuntime(NodeExecutionCommand command,
                                             ExecutionGraphNode nodeDef,
                                             ReturnPolicyConfig policy,
                                             String targetKey) {
        if (targetKey.equals(nodeDef.nodeDefKey())) {
            throw new IllegalArgumentException("不能退回到当前节点自身: " + targetKey);
        }
        CompiledDefinition def = command.compiledDefinition();
        if (def != null && def.graph() != null) {
            ExecutionGraphNode target = def.graph().node(targetKey).orElse(null);
            if (target == null) {
                throw new IllegalArgumentException("退回目标节点不存在: " + targetKey);
            }
            if (target.nodeType() != NodeType.APPROVAL && target.nodeType() != NodeType.START) {
                throw new IllegalArgumentException("退回目标必须是审批节点或开始节点: " + targetKey);
            }
        }
        if (!policy.allowedTargetNodeKeys().isEmpty() && !policy.allowedTargetNodeKeys().contains(targetKey)) {
            throw new IllegalArgumentException("目标节点不在当前节点允许退回的白名单内: " + targetKey);
        }
        Set<String> visited = command.overrides().visitedNodeKeys();
        if (visited != null && !visited.contains(targetKey)) {
            throw new IllegalArgumentException("只能退回到当前实例已流转过的历史节点或开始节点: " + targetKey);
        }
    }

    /** 方法说明：结合节点退回策略与请求参数确定实际退回模式，USER_SELECT 时必须显式传入合法模式。 */
    private ReturnMode resolveEffectiveReturnMode(ReturnPolicyConfig policy, Object rawRequestMode) {
        if (policy.mode() != ReturnMode.USER_SELECT) {
            return policy.mode();
        }
        if (rawRequestMode == null || String.valueOf(rawRequestMode).isBlank()) {
            throw new IllegalArgumentException("该节点退回策略为 USER_SELECT，必须指定 returnMode（DIRECT_RETURN 或 SEQUENTIAL）");
        }
        String str = String.valueOf(rawRequestMode).trim().toUpperCase(Locale.ROOT);
        if (ReturnMode.DIRECT_RETURN.name().equals(str)) {
            return ReturnMode.DIRECT_RETURN;
        }
        if (ReturnMode.SEQUENTIAL.name().equals(str)) {
            return ReturnMode.SEQUENTIAL;
        }
        throw new IllegalArgumentException("非法的 returnMode: " + rawRequestMode + "，仅允许 DIRECT_RETURN 或 SEQUENTIAL");
    }

    /** 方法说明：生成新的 ID，优先使用注入的 ID 生成器，缺失时使用本地兜底序列。 */
    private long nextId() {
        return taskIdGenerator != null ? taskIdGenerator.getAsLong() : FALLBACK_ID_SEQ.incrementAndGet();
    }

    /** 方法说明：解析动作源任务；未指定时仅允许节点恰好有一个待办任务。 */
    private Long requireSourceTask(NodeExecutionCommand command, Command item) {
        if (item.getTaskId() != null) {
            return item.getTaskId();
        }
        List<Long> pending = command.nodeState().pendingTaskIds();
        if (pending.size() == 1) {
            return pending.getFirst();
        }
        throw new IllegalArgumentException("taskId is required when node has multiple pending tasks");
    }

    /** 方法说明：校验人工操作类命令的目标任务必须仍处于 PENDING，且同一批次内不能对同一任务重复动作。 */
    private void validateTasksPending(NodeExecutionCommand command) {
        Set<Long> seenTaskIds = new HashSet<>();
        for (Command item : command.commands()) {
            ActionType action = item.getAction();
            if (action != ActionType.APPROVE && action != ActionType.REJECT
                    && action != ActionType.TRANSFER && action != ActionType.ADD_SIGN
                    && action != ActionType.REJECT_TO_NODE && action != ActionType.JUMP_TO_NODE) {
                continue;
            }
            Long taskId = item.getTaskId();
            if (taskId == null || !command.nodeState().hasTask(taskId)) {
                continue;
            }
            TaskStatus status = command.nodeState().getStatus(taskId);
            if (status != TaskStatus.PENDING) {
                throw new WorkflowNodeTerminalException(
                        "workflow task is already completed, taskId=" + taskId + ", status=" + status);
            }
            if (!command.nodeState().canActOnTask(taskId)) {
                throw new WorkflowNodeTerminalException(
                        "task is waiting for add-sign dependency, taskId=" + taskId);
            }
            if (!seenTaskIds.add(taskId)) {
                throw new WorkflowNodeTerminalException(
                        "duplicate task action in same batch, taskId=" + taskId);
            }
        }
    }

    /** 方法说明：判断节点是否为首次激活（无任何已登记任务且可解析出审批人）。 */
    private boolean isFreshActivation(NodeExecutionCommand command, ExecutionGraphNode nodeDef) {
        return nodeDef.nodeType() == NodeType.APPROVAL
                && command.nodeState().getTaskCount() == 0
                && !resolveActivationAssignees(command, nodeDef).isEmpty();
    }

    /**
     * 方法说明：按优先级解析首次激活审批人列表：
     * ① 退回目标历史实际审批通过人（HISTORICAL_APPROVERS 策略注入）
     * ② 上游动态指派的审批人（最新生效）
     * ③ 节点静态配置的 assigneeIds
     */
    private List<Long> resolveActivationAssignees(NodeExecutionCommand command, ExecutionGraphNode nodeDef) {
        String key = nodeDef.nodeDefKey();
        List<Long> returnAssignees = command.overrides().returnTargetAssignees().get(key);
        if (returnAssignees != null && !returnAssignees.isEmpty()) {
            return returnAssignees;
        }
        List<Long> designated = command.overrides().assigneeDesignations().get(key);
        if (designated != null && !designated.isEmpty()) {
            return designated;
        }
        return nodeDef.assigneeIds();
    }

    /** 方法说明：为首次激活的审批节点生成任务创建意图，支持按生效中的单跳委托规则派发代理待办。 */
    private List<PlannedAction> activationIntents(NodeExecutionCommand command, ExecutionGraphNode nodeDef) {
        if (taskIdGenerator == null) {
            throw new IllegalStateException("taskIdGenerator is required to activate approval node "
                    + command.nodeState().getNodeDefKey());
        }
        List<Long> baseAssignees = resolveActivationAssignees(command, nodeDef);
        if (delegationResolver == null) {
            return baseAssignees.stream()
                    .map(assignee -> PlannedAction.addTask(taskIdGenerator.getAsLong(), assignee))
                    .toList();
        }
        String tenantId = TenantContext.currentOrLegacy();
        Long processDefId = command.compiledDefinition() != null
                // 流程定义 ID 属于不可变执行图；CompiledDefinition 本身不重复保存该字段。
                ? command.compiledDefinition().graph().processDefId()
                : (command.token() != null ? command.token().processDefId() : null);
        List<PlannedAction> intents = new ArrayList<>();
        for (Long principalId : baseAssignees) {
            DelegationRule rule = (principalId != null && principalId > 0L)
                    ? delegationResolver.findActiveDispatchRule(tenantId, principalId, processDefId).orElse(null)
                    : null;
            if (rule == null) {
                intents.add(PlannedAction.addTask(taskIdGenerator.getAsLong(), principalId));
            } else if (!rule.principalCanAct()) {
                // 独占委托：原审批人不生成待办，仅向代理人派发并保留被代理人与规则 ID
                intents.add(PlannedAction.addTask(
                        taskIdGenerator.getAsLong(), rule.delegateUserId(), principalId, rule.id(), null));
                log.info("节点激活独占委托派发 nodeKey={} principal={} -> delegate={} ruleId={}",
                        nodeDef.nodeDefKey(), principalId, rule.delegateUserId(), rule.id());
            } else {
                // 双方均可处理：为委托人与代理人各派发一条互斥配对待办，任一方完成/转办时自动作废另一方
                long principalTaskId = taskIdGenerator.getAsLong();
                long delegateTaskId = taskIdGenerator.getAsLong();
                intents.add(PlannedAction.addTask(
                        principalTaskId, principalId, null, rule.id(), delegateTaskId));
                intents.add(PlannedAction.addTask(
                        delegateTaskId, rule.delegateUserId(), principalId, rule.id(), principalTaskId));
                log.info("节点激活双发委托配对待办 nodeKey={} principal={} delegate={} ruleId={}",
                        nodeDef.nodeDefKey(), principalId, rule.delegateUserId(), rule.id());
            }
        }
        return intents;
    }

    /** 方法说明：将跨节点激活命令转换为 Kernel 调度信号，节点自身不直接调度 Token。
     *  核心逻辑：
     *  - 无跨节点命令 → NONE（等人，审批未终态时节点停在原地）。
     *  - 单目标 → MOVE（Token 走向下一节点，Kernel 自动流转）。
     *  - 多目标 = PASS 扇出 → FORK（子 Token 进 forkedChildren、join_arrival 可重建、恢复可重放），
     *    与网关并行扇出语义一致（多条无条件线并行分支）。 */
    private List<KernelSignal> signalsFrom(ChangeSet changeSet) {
        if (!changeSet.hasCrossNodeCommands()) {
            return List.of(KernelSignal.none());
        }
        List<NodeActivationRecord> commands = changeSet.getNodeActivationRecords();
        if (commands.size() > 1) {
            // 多激活目标 = PASS 扇出：走真 fork 路径（子 Token 进 forkedChildren、join_arrival 可重建、
            // 恢复可重放），与网关并行扇出语义一致
            return List.of(KernelSignal.fork(
                    commands.stream().map(NodeActivationRecord::targetNodeDefKey).toList(),
                    null,
                    commands.getFirst().chainDepth()));
        }
        NodeActivationRecord command = commands.getFirst();
        return List.of(KernelSignal.moveTo(command.targetNodeDefKey(), command.chainDepth()));
    }
}
