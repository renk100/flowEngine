/** 模块说明：将现有审批 Planner / PlannedActionApplier 适配为 Node Executor。 */
package com.workflow.runtime.node;

import com.workflow.changeset.ChangeSet;
import com.workflow.changeset.NodeActivationRecord;
import com.workflow.changeset.AuditEntry;
import com.workflow.changeset.EventChange;
import com.workflow.changeset.FormVariableChange;
import com.workflow.changeset.ScheduledJobChange;
import com.workflow.changeset.InstanceStatusChange;
import com.workflow.common.enums.TimeoutAction;
import com.workflow.common.enums.NodeType;
import com.workflow.common.enums.ActionType;
import com.workflow.common.enums.NodeStatus;
import com.workflow.definition.model.ExecutionGraphNode;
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
    private final Planner planner;
    private final PlannedActionApplier applier;
    private final NodeDefinitionProvider nodeDefinitionProvider;
    private final LongSupplier taskIdGenerator;
    private final ObjectMapper objectMapper;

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

    /** 动作规划结果：同时携带跨实例退回/跳转时的实例终态，避免单例执行器使用可变实例字段。 */
    private record ActionPlan(List<PlannedAction> actions, String parentReturnInstanceStatus) {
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
        // ⑤ 核心：Planner 在 NodeState 副本上评估签核策略（会签/或签/比例签），
        //    产出任务终态、节点终态、以及可能的目标节点激活计划动作
        if (!effectiveCommands.isEmpty()) {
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
        // ⑧ 附加能力：节点级超时调度登记 / 生命周期事件 / 审计 / 命令携带变量落库 / 条件线覆盖默认出口
        appendTimeoutSchedule(changeSet, command, nodeDef, freshActivation);
        appendLifecycleEvents(changeSet, command, nodeDef, timeoutCommands, freshActivation);
        appendAuditEntries(changeSet, command, timeoutCommands);
        applyCommandVariables(changeSet, command);
        applyConditionalTarget(changeSet, command);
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
            if (anySeedTransferred) {
                targetIds.addAll(nodeState.pendingTaskIds());
            } else {
                targetIds.addAll(nodeState.pendingAddSignTaskIdsFor(seedIds));
            }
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
        // 变量帧叠加本次命令刚改的变量（尚未落库），保证"审批改量 + 条件路由"同命令生效
        Map<String, Object> effectiveVariables = new HashMap<>(command.variables());
        changeSet.getFormVarChanges().forEach((key, change) -> effectiveVariables.put(key, change.newValue()));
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
                                    List<Command> timeoutCommands) {
        for (Command item : command.commands()) {
            if (item.getAction() == ActionType.TIMEOUT_TRIGGER && timeoutCommands.isEmpty()) {
                continue;
            }
            String opinion = item.getAction() == ActionType.TIMEOUT_TRIGGER
                    ? formatTimeoutAuditOpinion(item, timeoutCommands.size())
                    : formatAuditOpinion(item);
            changeSet.getAuditEntries().add(new AuditEntry(
                    command.nodeState().getNodeId(), item.getTaskId(), item.getOperatorId(),
                    item.getAction() == null ? "UNKNOWN" : item.getAction().name(),
                    opinion, true));
        }
    }

    private String formatTimeoutAuditOpinion(Command item, int affectedCount) {
        TimeoutAction timeoutAction = timeoutAction(item);
        return switch (timeoutAction) {
            case AUTO_APPROVE -> "超时自动通过（处理 " + affectedCount + " 条待办任务）";
            case AUTO_REJECT -> "超时自动驳回（处理 " + affectedCount + " 条待办任务）";
            case NOTIFY -> "超时触发提醒（涉及 " + affectedCount + " 条待办任务）";
        };
    }

    private static String formatAuditOpinion(Command item) {
        ActionType action = item.getAction();
        String rawOpinion = item.getOpinion() == null || item.getOpinion().isBlank()
                ? null : item.getOpinion().trim();
        String summary = null;
        if (action == ActionType.TRANSFER && item.getTargetAssigneeId() != null) {
            summary = "转办给处理人 " + item.getTargetAssigneeId();
        } else if (action == ActionType.ADD_SIGN && item.getTargetAssigneeId() != null) {
            String pos = String.valueOf(item.getExtra().getOrDefault("position", "AFTER"));
            summary = ("BEFORE".equalsIgnoreCase(pos) ? "前加签" : "后加签")
                    + "处理人 " + item.getTargetAssigneeId();
        } else if (action == ActionType.REJECT_TO_NODE
                && item.getTargetNodeDefKey() != null && !item.getTargetNodeDefKey().isBlank()) {
            summary = "退回至节点 " + item.getTargetNodeDefKey().trim();
        } else if (action == ActionType.JUMP_TO_NODE
                && item.getTargetNodeDefKey() != null && !item.getTargetNodeDefKey().isBlank()) {
            summary = "跳审至节点 " + item.getTargetNodeDefKey().trim();
        } else if (action == ActionType.APPROVE
                && item.getExtra().get("variables") instanceof Map<?, ?> vars && !vars.isEmpty()) {
            String keys = vars.keySet().stream().map(String::valueOf).limit(6)
                    .collect(java.util.stream.Collectors.joining(", "));
            if (vars.size() > 6) {
                keys += " 等 " + vars.size() + " 项";
            }
            String varNote = "（更新变量：" + keys + "）";
            return truncateAuditOpinion(rawOpinion == null ? varNote : rawOpinion + " " + varNote);
        }
        if (summary != null) {
            return truncateAuditOpinion(rawOpinion == null ? summary : summary + " · " + rawOpinion);
        }
        return truncateAuditOpinion(rawOpinion);
    }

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
                plannedActions.add(action == ActionType.ADD_SIGN
                        ? PlannedAction.addSignTask(sourceTaskId, newTaskId, targetAssignee, position)
                        : PlannedAction.transferTask(sourceTaskId, newTaskId, targetAssignee));
            } else if (action == ActionType.JUMP_TO_NODE || action == ActionType.REJECT_TO_NODE) {
                // ② 跳转/退回指定节点：结束当前任务 + 节点终态 + 直接激活目标节点
                if (item.getTargetNodeDefKey() == null || item.getTargetNodeDefKey().isBlank()) {
                    throw new IllegalArgumentException("targetNodeDefKey is required");
                }
                Long sourceTaskId = requireSourceTask(command, item);
                plannedActions.add(PlannedAction.markTaskDone(sourceTaskId,
                        action == ActionType.JUMP_TO_NODE ? TaskStatus.VOIDED
                                : TaskStatus.REJECTED));
                plannedActions.add(PlannedAction.terminateNode(NodeStatus.JUMPED));
                // ②.1 退回/跳转到主流程（目标节点不属于本子流程定义）：不在子流程内激活目标，
                //     而是把子实例置终态，由终态事件携带父目标节点、恢复链把父 Token 移动到该节点。
                if (item.getExtra().containsKey(
                        SubProcessCoordinator.EXTRA_PARENT_RETURN_TARGET)) {
                    parentReturnInstanceStatus = action == ActionType.JUMP_TO_NODE ? "CANCELED" : "REJECTED";
                } else {
                    plannedActions.add(PlannedAction.activateTargetNode(item.getTargetNodeDefKey(), nodeDef.defaultChainDepth()));
                }
            } else if (action == ActionType.WITHDRAW) {
                // ③ 撤回：当前节点作废（实例 CANCELED 由 execute 补充）
                plannedActions.add(PlannedAction.terminateNode(NodeStatus.VOIDED));
            }
        }
        return new ActionPlan(plannedActions, parentReturnInstanceStatus);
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
            if (!seenTaskIds.add(taskId)) {
                throw new WorkflowNodeTerminalException(
                        "duplicate task action in same batch, taskId=" + taskId);
            }
        }
    }

    /** 方法说明：判断节点是否为首次激活（无任何已登记任务）。
     *  核心逻辑：节点从"无任务"被调度进来（Token 首次进入）→ 需要按 assignees 建任务；
     *  后续命令（已有任务）进入则复用既有任务，不再重复创建。 */
    private boolean isFreshActivation(NodeExecutionCommand command, ExecutionGraphNode nodeDef) {
        return nodeDef.nodeType() == NodeType.APPROVAL
                && command.nodeState().getTaskCount() == 0
                && !nodeDef.assigneeIds().isEmpty();
    }

    /** 方法说明：为首次激活的审批节点生成任务创建意图，每个处理人一个任务。 */
    private List<PlannedAction> activationIntents(NodeExecutionCommand command, ExecutionGraphNode nodeDef) {
        if (taskIdGenerator == null) {
            throw new IllegalStateException("taskIdGenerator is required to activate approval node "
                    + command.nodeState().getNodeDefKey());
        }
        // 每个 assignee 一个待办任务；会签=多人同批审，或签=任一通过即可，比例签=阈值判定
        return nodeDef.assigneeIds().stream()
                .map(assignee -> PlannedAction.addTask(taskIdGenerator.getAsLong(), assignee))
                .toList();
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
