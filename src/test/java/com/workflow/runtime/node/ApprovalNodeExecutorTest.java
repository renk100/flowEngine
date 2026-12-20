/** 模块说明：验证审批 Node Executor 对现有 Planner / PlannedActionApplier 的适配。 */
package com.workflow.runtime.node;

import com.workflow.api.dto.Command;
import com.workflow.common.enums.ActionType;
import com.workflow.common.enums.NodeStatus;
import com.workflow.common.enums.SignStrategyType;
import com.workflow.common.enums.TimeoutAction;
import com.workflow.common.enums.DesignationTriggerMode;
import com.workflow.common.enums.DesignationType;
import com.workflow.common.enums.NodeType;
import com.workflow.common.enums.RecallStrategy;
import com.workflow.common.enums.ReturnAssigneeMode;
import com.workflow.common.enums.ReturnMode;
import com.workflow.api.dto.DesignationInput;
import com.workflow.definition.model.CompiledDefinition;
import com.workflow.definition.model.Edge;
import com.workflow.definition.model.ExecutionGraph;
import com.workflow.definition.model.ExecutionGraphNode;
import com.workflow.definition.model.JoinDependency;
import com.workflow.definition.model.RouteTable;
import com.workflow.definition.model.TimeoutPolicy;
import com.workflow.definition.model.DesignationRuleConfig;
import com.workflow.definition.model.ReturnPolicyConfig;
import com.workflow.definition.model.SubProcessNodeConfig;
import com.workflow.runtime.applier.DefaultPlannedActionApplier;
import com.workflow.runtime.kernel.WorkflowNodeTerminalException;
import com.workflow.runtime.model.ExecutionToken;
import com.workflow.runtime.planner.ApprovalPlanner;
import com.workflow.runtime.planner.strategy.CountersignStrategy;
import com.workflow.runtime.planner.strategy.OrSignStrategy;
import com.workflow.runtime.state.NodeState;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ApprovalNodeExecutorTest {

    @Test
    /** 方法说明：会签只完成一个任务时节点必须保持等待，不能提前向下流转。 */
    void countersignWaitsUntilAllTasksAreDone() {
        ExecutionGraphNode nodeDef = ExecutionGraphNode.approval(
                "approve", SignStrategyType.COUNTERSIGN, 1.0, 8, List.of());
        NodeExecutor executor = new ApprovalNodeExecutor(
                new ApprovalPlanner(Map.of(SignStrategyType.COUNTERSIGN, new CountersignStrategy())),
                new DefaultPlannedActionApplier(), key -> nodeDef);
        NodeState state = NodeState.freshInit(1001L, 11L, "approve", 2);
        state.registerTask(101L);
        state.registerTask(102L);
        Command command = new Command();
        command.setTaskId(101L);
        command.setAction(ActionType.APPROVE);

        NodeExecutionResult result = executor.execute(new NodeExecutionCommand(
                ExecutionToken.root(9001L, "approve"), state, List.of(command), Map.of()));

        assertEquals(1, result.changeSet().getTaskChanges().size());
        assertEquals(null, result.changeSet().getNodeStatusChange());
        assertEquals(1, result.signals().size());
        assertEquals(false, result.signals().getFirst().requiresScheduling());
    }

    @Test
    /** 方法说明：或签完成任一任务时节点必须终止并发出向下流转信号。 */
    void orSignMovesOnAfterFirstApproval() {
        ExecutionGraphNode nodeDef = ExecutionGraphNode.approval(
                "approve", SignStrategyType.OR_SIGN, 1.0, 8, List.of());
        CompiledDefinition definition = definitionWithEdge(nodeDef, "end");
        NodeExecutor executor = new ApprovalNodeExecutor(
                new ApprovalPlanner(Map.of(SignStrategyType.OR_SIGN, new OrSignStrategy())),
                new DefaultPlannedActionApplier(), key -> nodeDef);
        NodeState state = NodeState.freshInit(1001L, 11L, "approve", 2);
        state.registerTask(101L);
        state.registerTask(102L);
        Command command = new Command();
        command.setTaskId(101L);
        command.setAction(ActionType.APPROVE);

        NodeExecutionResult result = executor.execute(new NodeExecutionCommand(
                ExecutionToken.root(9001L, "approve"), state, List.of(command), Map.of(),
                definition, key -> definition.graph().node(key).orElseThrow()));

        assertEquals(NodeStatus.APPROVED, result.changeSet().getNodeStatusChange().newStatus());
        assertEquals("end", result.signals().getFirst().targetNodeKey());
    }

    @Test
    /** 方法说明：验证审批 Node Executor 复用 Planner/PlannedActionApplier，并将跨节点命令转换为 KernelSignal。 */
    void approvalNodeExecutorProducesChangeSetAndKernelSignals() {
        ExecutionGraphNode nodeDef = ExecutionGraphNode.approval(
                "approve", SignStrategyType.COUNTERSIGN, 1.0, 8, List.of());
        CompiledDefinition definition = definitionWithEdge(nodeDef, "finance");
        ApprovalPlanner planner = new ApprovalPlanner(Map.of(SignStrategyType.COUNTERSIGN, new CountersignStrategy()));
        NodeExecutor executor = new ApprovalNodeExecutor(planner, new DefaultPlannedActionApplier(), key -> nodeDef);
        NodeState nodeState = NodeState.freshInit(1001L, 11L, "approve", 1);
        nodeState.registerTask(101L);
        Command command = new Command();
        command.setTaskId(101L);
        command.setAction(ActionType.APPROVE);

        NodeExecutionResult result = executor.execute(new NodeExecutionCommand(
                ExecutionToken.root(9001L, "approve"),
                nodeState,
                List.of(command),
                Map.of(),
                definition,
                key -> definition.graph().node(key).orElseThrow()));

        assertEquals(1, result.changeSet().getTaskChanges().size());
        assertEquals(NodeStatus.APPROVED, result.changeSet().getNodeStatusChange().newStatus());
        assertEquals("finance", result.signals().getFirst().targetNodeKey());
        assertEquals(8, result.signals().getFirst().chainDepth());
    }

    @Test
    /** 方法说明：验证审批节点首次激活时按定义处理人列表创建任务。 */
    void approvalNodeExecutorCreatesTasksOnFreshActivation() {
        ExecutionGraphNode nodeDef = ExecutionGraphNode.approval(
                "approve", SignStrategyType.COUNTERSIGN, 1.0, 8, List.of(201L, 202L));
        ApprovalPlanner planner = new ApprovalPlanner(Map.of(SignStrategyType.COUNTERSIGN, new CountersignStrategy()));
        long[] generatedTaskIds = {9001L, 9002L};
        int[] index = {0};
        NodeExecutor executor = new ApprovalNodeExecutor(planner, new DefaultPlannedActionApplier(), key -> nodeDef,
                () -> generatedTaskIds[index[0]++]);
        NodeState nodeState = NodeState.freshInit(1001L, 11L, "approve", 1);

        NodeExecutionResult result = executor.execute(new NodeExecutionCommand(
                ExecutionToken.root(9001L, "approve"),
                nodeState,
                List.of(),
                Map.of()));

        assertEquals(2, result.changeSet().getNewTasks().size());
        assertEquals(201L, result.changeSet().getNewTasks().get(0).assigneeId());
        assertEquals(202L, result.changeSet().getNewTasks().get(1).assigneeId());
        assertEquals(9001L, result.changeSet().getNewTasks().get(0).id());
        assertEquals(9002L, result.changeSet().getNewTasks().get(1).id());
    }

    @Test
    /** 方法说明：验证重复激活不会重复创建任务（任务已登记时跳过激活意图）。 */
    void approvalNodeExecutorSkipsActivationWhenTasksExist() {
        ExecutionGraphNode nodeDef = ExecutionGraphNode.approval(
                "approve", SignStrategyType.COUNTERSIGN, 1.0, 8, List.of(201L));
        ApprovalPlanner planner = new ApprovalPlanner(Map.of(SignStrategyType.COUNTERSIGN, new CountersignStrategy()));
        NodeExecutor executor = new ApprovalNodeExecutor(planner, new DefaultPlannedActionApplier(), key -> nodeDef,
                () -> 9001L);
        NodeState nodeState = NodeState.freshInit(1001L, 11L, "approve", 1);
        nodeState.registerTask(9001L);

        NodeExecutionResult result = executor.execute(new NodeExecutionCommand(
                ExecutionToken.root(9001L, "approve"),
                nodeState,
                List.of(),
                Map.of()));

        assertEquals(0, result.changeSet().getNewTasks().size());
    }

    @Test
    /** 方法说明：验证前加签生成新任务、关系变更和 AFTER/BEFORE 位置语义。 */
    void addSignCreatesTaskRelationAndNewTask() {
        ExecutionGraphNode nodeDef = ExecutionGraphNode.approval(
                "approve", SignStrategyType.COUNTERSIGN, 1.0, 8, List.of());
        ApprovalPlanner planner = new ApprovalPlanner(Map.of(SignStrategyType.COUNTERSIGN, new CountersignStrategy()));
        NodeExecutor executor = new ApprovalNodeExecutor(planner, new DefaultPlannedActionApplier(), key -> nodeDef, () -> 902L);
        NodeState nodeState = NodeState.freshInit(1001L, 11L, "approve", 1);
        nodeState.registerTask(901L);
        Command command = new Command();
        command.setTaskId(901L);
        command.setAction(ActionType.ADD_SIGN);
        command.setTargetAssigneeId(3001L);
        command.getExtra().put("position", "BEFORE");

        NodeExecutionResult result = executor.execute(new NodeExecutionCommand(
                ExecutionToken.root(9001L, "approve"), nodeState, List.of(command), Map.of()));

        assertEquals(1, result.changeSet().getNewTasks().size());
        assertEquals(1, result.changeSet().getTaskRelationChanges().size());
        assertEquals("ADD_SIGN", result.changeSet().getTaskRelationChanges().getFirst().relationType());
        assertEquals("BEFORE", result.changeSet().getTaskRelationChanges().getFirst().position());
        assertEquals("PARALLEL", result.changeSet().getTaskRelationChanges().getFirst().strategy(),
                "旧 position 不应改变历史并行加签语义");
    }

    @Test
    /** 方法说明：前加签必须由加签人先通过，随后才允许原审批人操作。 */
    void beforeAddSignBlocksParentUntilChildApproves() {
        NodeExecutor executor = addSignExecutor(902L);
        NodeState state = NodeState.freshInit(1001L, 11L, "approve", 1);
        state.registerTask(901L);
        executeAddSign(executor, state, "BEFORE");

        assertFalse(state.canActOnTask(901L));
        assertTrue(state.canActOnTask(902L));
        assertThrows(WorkflowNodeTerminalException.class,
                () -> executeApproval(executor, state, 901L));

        executeApproval(executor, state, 902L);
        assertTrue(state.canActOnTask(901L));
        NodeExecutionResult completed = executeApproval(executor, state, 901L);
        assertEquals(NodeStatus.APPROVED, completed.changeSet().getNodeStatusChange().newStatus());
    }

    @Test
    /** 方法说明：后加签必须由原审批人先通过，随后才允许加签人操作并完成节点。 */
    void afterAddSignBlocksChildUntilParentApproves() {
        NodeExecutor executor = addSignExecutor(902L);
        NodeState state = NodeState.freshInit(1001L, 11L, "approve", 1);
        state.registerTask(901L);
        executeAddSign(executor, state, "AFTER");

        assertTrue(state.canActOnTask(901L));
        assertFalse(state.canActOnTask(902L));
        assertThrows(WorkflowNodeTerminalException.class,
                () -> executeApproval(executor, state, 902L));

        NodeExecutionResult parentResult = executeApproval(executor, state, 901L);
        assertEquals(null, parentResult.changeSet().getNodeStatusChange());
        assertTrue(state.canActOnTask(902L));
        NodeExecutionResult completed = executeApproval(executor, state, 902L);
        assertEquals(NodeStatus.APPROVED, completed.changeSet().getNodeStatusChange().newStatus());
    }

    @Test
    /** 方法说明：前加签拒绝转交时，原任务作废并由原加签人通过新的最终决定任务收口节点。 */
    void beforeAddSignRejectCanHandoffToAdderForFinalDecision() {
        NodeExecutor executor = handoffExecutor(902L, 903L);
        NodeState state = NodeState.freshInit(1001L, 11L, "approve", 1);
        state.registerTask(901L);
        executeAddSign(executor, state, "BEFORE", "HANDOFF_TO_ADDER");

        NodeExecutionResult handoff = executeReject(executor, state, 902L);
        assertEquals(1, handoff.changeSet().getNewTasks().size());
        assertEquals(903L, handoff.changeSet().getNewTasks().getFirst().id());
        assertEquals(com.workflow.common.enums.TaskStatus.VOIDED, state.getStatus(901L));
        assertTrue(state.isAddSignDecisionTask(903L));
        assertTrue(state.canActOnTask(903L));

        NodeExecutionResult completed = executeApproval(executor, state, 903L);
        assertEquals(NodeStatus.APPROVED, completed.changeSet().getNodeStatusChange().newStatus());
    }

    @Test
    /** 方法说明：后加签场景当前人拒绝可转交，最终决定人拒绝才结束节点并走拒绝结果。 */
    void afterAddSignRejectCanHandoffToAdderForFinalDecision() {
        NodeExecutor executor = handoffExecutor(902L, 903L);
        NodeState state = NodeState.freshInit(1001L, 11L, "approve", 1);
        state.registerTask(901L);
        executeAddSign(executor, state, "AFTER", "HANDOFF_TO_ADDER");

        NodeExecutionResult handoff = executeReject(executor, state, 901L);
        assertEquals(com.workflow.common.enums.TaskStatus.VOIDED, state.getStatus(902L));
        assertTrue(state.isAddSignDecisionTask(903L));
        assertTrue(state.canActOnTask(903L));

        NodeExecutionResult completed = executeReject(executor, state, 903L);
        assertEquals(NodeStatus.REJECTED, completed.changeSet().getNodeStatusChange().newStatus());
    }

    @Test
    /**
     * 方法说明：最终决定通过必须与普通审批完整叠加：写入动态指派、消费直送退回路由，
     * 且直送退回优先级高于节点默认出线，避免加签能力绕开既有的退回/指派语义。
     */
    void finalDecisionComposesWithDesignationAndDirectReturn() {
        ExecutionGraphNode approve = new ExecutionGraphNode(
                "approve", NodeType.APPROVAL, SignStrategyType.COUNTERSIGN, 1.0, 8,
                null, List.of(), List.of(), 0, TimeoutPolicy.disabled(), SubProcessNodeConfig.empty(),
                null, RecallStrategy.SELF_ONLY, ReturnPolicyConfig.defaultPolicy(),
                DesignationTriggerMode.LAST_APPROVER_ONLY,
                List.of(new DesignationRuleConfig("return-to", DesignationType.ASSIGNEE,
                        true, false, List.of(3001L), false)));
        ExecutionGraphNode returnTo = ExecutionGraphNode.approval(
                "return-to", SignStrategyType.OR_SIGN, 1.0, 8, List.of());
        CompiledDefinition definition = new CompiledDefinition(
                new ExecutionGraph(1L, 1, Map.of("approve", approve, "return-to", returnTo)),
                "approve", new RouteTable(Map.of("approve", List.of(new Edge("normal-next", null, null)))),
                JoinDependency.empty(), Set.of("approve", "return-to"), List.of());
        NodeExecutor executor = new ApprovalNodeExecutor(
                new ApprovalPlanner(Map.of(SignStrategyType.COUNTERSIGN, new CountersignStrategy())),
                new DefaultPlannedActionApplier(), key -> definition.graph().node(key).orElseThrow());
        NodeState state = NodeState.freshInit(1001L, 11L, "approve", 3);
        state.registerTask(901L);
        state.registerTask(902L);
        state.registerTask(903L);
        state.setStatus(901L, com.workflow.common.enums.TaskStatus.VOIDED);
        state.setStatus(902L, com.workflow.common.enums.TaskStatus.REJECTED);
        state.registerAddSignRelation(901L, 902L, "BEFORE", "HANDOFF_TO_ADDER", 3001L);
        state.registerAddSignDecisionRelation(902L, 903L);

        Command decision = new Command();
        decision.setTaskId(903L);
        decision.setAction(ActionType.APPROVE);
        decision.getExtra().put("designations", List.of(
                new DesignationInput("return-to", "ASSIGNEE", List.of("3001"))));
        RuntimeExecutionOverrides overrides = new RuntimeExecutionOverrides(
                Map.of(), Map.of(), List.of(new RuntimeExecutionOverrides.ActiveReturnRoute(
                71L, 9001L, "return-to", "approve", ReturnMode.DIRECT_RETURN,
                ReturnAssigneeMode.CONFIGURED_ASSIGNEES)), Map.of(), null, false, null);

        NodeExecutionResult result = executor.execute(new NodeExecutionCommand(
                ExecutionToken.root(9001L, "approve"), state, List.of(decision), Map.of(), definition,
                key -> definition.graph().node(key).orElseThrow(), overrides));

        assertEquals(NodeStatus.APPROVED, result.changeSet().getNodeStatusChange().newStatus());
        assertEquals("return-to", result.changeSet().getNodeActivationRecords().getFirst().targetNodeDefKey(),
                "直送退回应覆盖默认 normal-next 出线");
        assertEquals(1, result.changeSet().getNodeDesignationChanges().size());
        assertEquals("return-to", result.changeSet().getNodeDesignationChanges().getFirst().targetNodeKey());
        assertEquals("CONSUMED", result.changeSet().getReturnRouteChanges().getFirst().status());
    }

    /** 方法说明：构造带确定性任务 ID 的会签执行器，供三种加签策略回归。 */
    private static NodeExecutor addSignExecutor(long childTaskId) {
        ExecutionGraphNode nodeDef = ExecutionGraphNode.approval(
                "approve", SignStrategyType.COUNTERSIGN, 1.0, 8, List.of());
        return new ApprovalNodeExecutor(
                new ApprovalPlanner(Map.of(SignStrategyType.COUNTERSIGN, new CountersignStrategy())),
                new DefaultPlannedActionApplier(), key -> nodeDef, () -> childTaskId);
    }

    /** 方法说明：构造连续任务 ID 的执行器，覆盖拒绝后新建最终决定任务的链路。 */
    private static NodeExecutor handoffExecutor(long... taskIds) {
        ExecutionGraphNode nodeDef = ExecutionGraphNode.approval(
                "approve", SignStrategyType.COUNTERSIGN, 1.0, 8, List.of());
        int[] index = {0};
        return new ApprovalNodeExecutor(
                new ApprovalPlanner(Map.of(SignStrategyType.COUNTERSIGN, new CountersignStrategy())),
                new DefaultPlannedActionApplier(), key -> nodeDef, () -> taskIds[index[0]++]);
    }

    /** 方法说明：提交明确 strategy 的加签命令。 */
    private static void executeAddSign(NodeExecutor executor, NodeState state, String strategy) {
        executeAddSign(executor, state, strategy, "TERMINATE");
    }

    /** 方法说明：提交带拒绝处置策略的加签命令。 */
    private static void executeAddSign(NodeExecutor executor, NodeState state, String strategy, String rejectPolicy) {
        Command addSign = new Command();
        addSign.setTaskId(901L);
        addSign.setAction(ActionType.ADD_SIGN);
        addSign.setTargetAssigneeId(3001L);
        addSign.getExtra().put("position", "AFTER");
        addSign.getExtra().put("addSignStrategy", strategy);
        addSign.getExtra().put("addSignRejectPolicy", rejectPolicy);
        executor.execute(new NodeExecutionCommand(ExecutionToken.root(9001L, "approve"), state, List.of(addSign), Map.of()));
    }

    /** 方法说明：提交单个审批通过命令并返回节点执行结果。 */
    private static NodeExecutionResult executeApproval(NodeExecutor executor, NodeState state, long taskId) {
        Command approve = new Command();
        approve.setTaskId(taskId);
        approve.setAction(ActionType.APPROVE);
        return executor.execute(new NodeExecutionCommand(
                ExecutionToken.root(9001L, "approve"), state, List.of(approve), Map.of()));
    }

    /** 方法说明：提交单个驳回命令并返回节点执行结果。 */
    private static NodeExecutionResult executeReject(NodeExecutor executor, NodeState state, long taskId) {
        Command reject = new Command();
        reject.setTaskId(taskId);
        reject.setAction(ActionType.REJECT);
        return executor.execute(new NodeExecutionCommand(
                ExecutionToken.root(9001L, "approve"), state, List.of(reject), Map.of()));
    }

    @Test
    /** 方法说明：验证转办会关闭原任务、创建目标任务并写入 TRANSFER 关系。 */
    void transferCreatesReplacementTaskAndClosesSource() {
        ExecutionGraphNode nodeDef = ExecutionGraphNode.approval(
                "approve", SignStrategyType.COUNTERSIGN, 1.0, 8, List.of());
        ApprovalPlanner planner = new ApprovalPlanner(Map.of(SignStrategyType.COUNTERSIGN, new CountersignStrategy()));
        NodeExecutor executor = new ApprovalNodeExecutor(planner, new DefaultPlannedActionApplier(), key -> nodeDef, () -> 903L);
        NodeState nodeState = NodeState.freshInit(1001L, 11L, "approve", 1);
        nodeState.registerTask(901L);
        Command command = new Command();
        command.setTaskId(901L);
        command.setAction(ActionType.TRANSFER);
        command.setTargetAssigneeId(3002L);

        NodeExecutionResult result = executor.execute(new NodeExecutionCommand(
                ExecutionToken.root(9001L, "approve"), nodeState, List.of(command), Map.of()));

        assertEquals(1, result.changeSet().getTaskChanges().size());
        assertEquals(com.workflow.common.enums.TaskStatus.TRANSFERRED.code,
                result.changeSet().getTaskChanges().getFirst().newStatus());
        assertEquals("TRANSFER", result.changeSet().getTaskRelationChanges().getFirst().relationType());
    }

    @Test
    /** 方法说明：验证节点超时 AUTO_REJECT 与人工审批共用同一 Planner/CAS 变更语义。 */
    void timeoutAutoRejectCompletesNodeAndEmitsLifecycleEvent() {
        ExecutionGraphNode nodeDef = new ExecutionGraphNode("approve", com.workflow.common.enums.NodeType.APPROVAL, SignStrategyType.COUNTERSIGN, 1.0, 8, null, List.of(), List.of(), 0, null, null);
        ApprovalPlanner planner = new ApprovalPlanner(Map.of(SignStrategyType.COUNTERSIGN, new CountersignStrategy()));
        NodeExecutor executor = new ApprovalNodeExecutor(planner, new DefaultPlannedActionApplier(), key -> nodeDef);
        NodeState nodeState = NodeState.freshInit(1001L, 11L, "approve", 1);
        nodeState.registerTask(901L);
        Command timeout = new Command();
        timeout.setAction(ActionType.TIMEOUT_TRIGGER);
        timeout.setTaskId(901L);
        timeout.getExtra().put("timeoutStrategy", "AUTO_REJECT");
        timeout.getExtra().put("timeoutNotify", true);

        NodeExecutionResult result = executor.execute(new NodeExecutionCommand(
                ExecutionToken.root(9001L, "approve"), nodeState, List.of(timeout), Map.of()));

        assertEquals(1, result.changeSet().getTaskChanges().size());
        assertEquals(com.workflow.common.enums.TaskStatus.REJECTED.code,
                result.changeSet().getTaskChanges().getFirst().newStatus());
        assertEquals(NodeStatus.REJECTED, result.changeSet().getNodeStatusChange().newStatus());
        assertEquals(1, result.changeSet().getEventChanges().stream()
                .filter(event -> event.eventType().equals("TASK_TIMEOUT_NOTIFICATION")).count());
    }

    @Test
    /** 方法说明：验证首次创建多个任务只生成一个批量任务事件和一个节点超时调度任务。 */
    void freshActivationBatchesTasksAndSchedulesOneTimeoutJob() {
        ExecutionGraphNode nodeDef = new ExecutionGraphNode("approve", com.workflow.common.enums.NodeType.APPROVAL, SignStrategyType.COUNTERSIGN, 1.0, 8, null, List.of(), List.of(201L, 202L), 0, new TimeoutPolicy(60, TimeoutAction.NOTIFY, true), null);
        ApprovalPlanner planner = new ApprovalPlanner(Map.of(SignStrategyType.COUNTERSIGN, new CountersignStrategy()));
        NodeExecutor executor = new ApprovalNodeExecutor(planner, new DefaultPlannedActionApplier(), key -> nodeDef,
                () -> 9001L);
        NodeState nodeState = NodeState.freshInit(1001L, 11L, "approve", 1);

        NodeExecutionResult result = executor.execute(new NodeExecutionCommand(
                ExecutionToken.root(9001L, "approve"), nodeState, List.of(), Map.of()));

        assertEquals(2, result.changeSet().getNewTasks().size());
        assertEquals(1, result.changeSet().getScheduledJobChanges().size());
        assertEquals(1, result.changeSet().getEventChanges().stream()
                .filter(event -> event.eventType().equals("TASKS_CREATED")
                        && event.subjectIds().size() == 2).count());
    }

    @Test
    /** 方法说明：多人会签节点尚未终态时，已完成任务（非 PENDING）不得再次被 APPROVE/REJECT/TRANSFER 覆盖。 */
    void rejectsDuplicateActionOnAlreadyCompletedTaskInPendingCountersignNode() {
        ExecutionGraphNode nodeDef = ExecutionGraphNode.approval(
                "approve", SignStrategyType.COUNTERSIGN, 1.0, 8, List.of());
        ApprovalPlanner planner = new ApprovalPlanner(Map.of(SignStrategyType.COUNTERSIGN, new CountersignStrategy()));
        NodeExecutor executor = new ApprovalNodeExecutor(planner, new DefaultPlannedActionApplier(), key -> nodeDef, () -> 905L);
        NodeState nodeState = NodeState.freshInit(1001L, 11L, "approve", 2);
        nodeState.registerTask(901L);
        nodeState.registerTask(902L);
        // 901L 已审批通过，902L 仍 PENDING，节点整体仍处于运行态
        nodeState.setStatus(901L, com.workflow.common.enums.TaskStatus.APPROVED);

        for (ActionType action : List.of(ActionType.APPROVE, ActionType.REJECT, ActionType.TRANSFER)) {
            Command duplicate = new Command();
            duplicate.setTaskId(901L);
            duplicate.setAction(action);
            duplicate.setTargetAssigneeId(3001L);
            org.junit.jupiter.api.Assertions.assertThrows(
                    com.workflow.runtime.kernel.WorkflowNodeTerminalException.class,
                    () -> executor.execute(new NodeExecutionCommand(
                            ExecutionToken.root(9001L, "approve"), nodeState, List.of(duplicate), Map.of())));
        }

        // 902L 仍处于 PENDING，应正常通过并使节点终态
        Command approveSecond = new Command();
        approveSecond.setTaskId(902L);
        approveSecond.setAction(ActionType.APPROVE);
        NodeExecutionResult result = executor.execute(new NodeExecutionCommand(
                ExecutionToken.root(9001L, "approve"), nodeState, List.of(approveSecond), Map.of()));
        assertEquals(NodeStatus.APPROVED, result.changeSet().getNodeStatusChange().newStatus());
    }

    @Test
    /** 方法说明：超时回调到达时若任务已审批完成，应静默忽略而不抛节点终态异常。 */
    void timeoutTriggerOnAlreadyApprovedTaskGracefullyNoOps() {
        ExecutionGraphNode nodeDef = ExecutionGraphNode.approval(
                "approve", SignStrategyType.COUNTERSIGN, 1.0, 8, List.of());
        ApprovalPlanner planner = new ApprovalPlanner(Map.of(SignStrategyType.COUNTERSIGN, new CountersignStrategy()));
        NodeExecutor executor = new ApprovalNodeExecutor(planner, new DefaultPlannedActionApplier(), key -> nodeDef);
        NodeState nodeState = NodeState.freshInit(1001L, 11L, "approve", 2);
        nodeState.registerTask(901L);
        nodeState.registerTask(902L);
        nodeState.setStatus(901L, com.workflow.common.enums.TaskStatus.APPROVED);

        Command timeout = new Command();
        timeout.setAction(ActionType.TIMEOUT_TRIGGER);
        timeout.setTaskId(901L);
        timeout.getExtra().put("timeoutStrategy", "AUTO_REJECT");
        timeout.getExtra().put("timeoutTaskIds", List.of(901L));

        NodeExecutionResult result = executor.execute(new NodeExecutionCommand(
                ExecutionToken.root(9001L, "approve"), nodeState, List.of(timeout), Map.of()));
        assertEquals(0, result.changeSet().getTaskChanges().size());
        assertEquals(0, result.changeSet().getAuditEntries().size());
    }

    @Test
    /** 方法说明：会签节点发生转办与加签后触发超时自动通过，必须覆盖转办后继与加签子任务并记录清晰审计摘要。 */
    void timeoutAutoApproveCoversTransferredAndAddSignTasks() {
        ExecutionGraphNode nodeDef = ExecutionGraphNode.approval(
                "approve", SignStrategyType.COUNTERSIGN, 1.0, 8, List.of());
        CompiledDefinition definition = definitionWithEdge(nodeDef, "nextNode");
        ApprovalPlanner planner = new ApprovalPlanner(Map.of(SignStrategyType.COUNTERSIGN, new CountersignStrategy()));
        NodeExecutor executor = new ApprovalNodeExecutor(planner, new DefaultPlannedActionApplier(), key -> nodeDef);
        NodeState nodeState = NodeState.freshInit(1001L, 11L, "approve", 4);
        // 初始任务 901（已转办 -> 903）与 902（前加签 -> 904）
        nodeState.registerTask(901L);
        nodeState.registerTask(902L);
        nodeState.setStatus(901L, com.workflow.common.enums.TaskStatus.TRANSFERRED);
        nodeState.registerTask(903L);
        nodeState.registerTask(904L);
        nodeState.registerAddSignRelation(902L, 904L, "BEFORE");

        Command timeout = new Command();
        timeout.setAction(ActionType.TIMEOUT_TRIGGER);
        timeout.getExtra().put("timeoutStrategy", "AUTO_APPROVE");
        timeout.getExtra().put("timeoutTaskIds", List.of(901L, 902L));

        NodeExecutionResult result = executor.execute(new NodeExecutionCommand(
                ExecutionToken.root(9001L, "approve"), nodeState, List.of(timeout), Map.of(),
                definition, key -> definition.graph().node(key).orElseThrow()));

        assertEquals(NodeStatus.APPROVED, result.changeSet().getNodeStatusChange().newStatus());
        assertEquals(3, result.changeSet().getTaskChanges().size());
        assertEquals("nextNode", result.signals().getFirst().targetNodeKey());
        assertEquals(1, result.changeSet().getAuditEntries().size());
        assertEquals("超时自动通过（处理 3 条待办任务）", result.changeSet().getAuditEntries().getFirst().opinion());
    }

    @Test
    /** 方法说明：上一周期残留定时器的 taskIds 与当前重入周期无关时，应直接忽略且不写空 TIMEOUT_TRIGGER 审计。 */
    void staleCycleTimeoutTaskIdsAreIgnoredWithoutPollutingAudit() {
        ExecutionGraphNode nodeDef = ExecutionGraphNode.approval(
                "approve", SignStrategyType.COUNTERSIGN, 1.0, 8, List.of());
        ApprovalPlanner planner = new ApprovalPlanner(Map.of(SignStrategyType.COUNTERSIGN, new CountersignStrategy()));
        NodeExecutor executor = new ApprovalNodeExecutor(planner, new DefaultPlannedActionApplier(), key -> nodeDef);
        NodeState nodeState = NodeState.freshInit(1001L, 11L, "approve", 2);
        nodeState.registerTask(2001L);
        nodeState.registerTask(2002L);

        Command staleTimeout = new Command();
        staleTimeout.setAction(ActionType.TIMEOUT_TRIGGER);
        staleTimeout.getExtra().put("timeoutStrategy", "AUTO_APPROVE");
        staleTimeout.getExtra().put("timeoutTaskIds", List.of(901L, 902L));

        NodeExecutionResult result = executor.execute(new NodeExecutionCommand(
                ExecutionToken.root(9001L, "approve"), nodeState, List.of(staleTimeout), Map.of()));

        assertEquals(0, result.changeSet().getTaskChanges().size());
        assertEquals(null, result.changeSet().getNodeStatusChange());
        assertEquals(0, result.changeSet().getAuditEntries().size());
    }

    /** 方法说明：构建单条无条件出线的编译制品（节点即图中唯一节点）。 */
    private static CompiledDefinition definitionWithEdge(ExecutionGraphNode node, String target) {
        ExecutionGraph graph = new ExecutionGraph(1L, 1, Map.of(node.nodeDefKey(), node));
        return new CompiledDefinition(graph, node.nodeDefKey(),
                new RouteTable(Map.of(node.nodeDefKey(), List.of(new Edge(target, null, null)))),
                JoinDependency.empty(), Set.of(node.nodeDefKey()), List.of());
    }
}
