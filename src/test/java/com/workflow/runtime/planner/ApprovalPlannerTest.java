/** 模块说明：流程引擎源码文件 ApprovalPlannerTest.java。 */
package com.workflow.runtime.planner;

import com.workflow.api.dto.Command;
import com.workflow.common.enums.ActionType;
import com.workflow.common.enums.NodeStatus;
import com.workflow.common.enums.SignStrategyType;
import com.workflow.common.enums.TaskStatus;
import com.workflow.definition.model.CompiledDefinition;
import com.workflow.definition.model.Edge;
import com.workflow.definition.model.ExecutionGraph;
import com.workflow.definition.model.ExecutionGraphNode;
import com.workflow.definition.model.JoinDependency;
import com.workflow.definition.model.RouteTable;
import com.workflow.runtime.action.PlannedAction;
import com.workflow.runtime.planner.strategy.CountersignStrategy;
import com.workflow.runtime.planner.strategy.OrSignStrategy;
import com.workflow.runtime.state.NodeState;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ApprovalPlannerTest {

    @Test
    /** 方法说明：验证节点终态后按路由决策表自动流转到下一节点。 */
    void terminatedNodePlansTaskUpdateNodeTerminationAndAutoTransition() {
        NodeState state = NodeState.freshInit(1L, 10L, "approve", 1);
        state.registerTask(101L);
        ExecutionGraphNode node = ExecutionGraphNode.approval(
                "approve", SignStrategyType.COUNTERSIGN, 1.0, 8, List.of());
        ApprovalPlanner planner = new ApprovalPlanner(Map.of(SignStrategyType.COUNTERSIGN, new CountersignStrategy()));

        Command command = new Command();
        command.setTaskId(101L);
        command.setAction(ActionType.APPROVE);

        List<PlannedAction> intents = planner.plan(state, List.of(command), node, definitionWithEdge("approve", "next"));

        assertEquals(TaskStatus.APPROVED, intents.get(0).taskStatus());
        assertEquals(NodeStatus.APPROVED, intents.get(1).nodeStatus());
        assertEquals("next", intents.get(2).targetNodeDefKey());
        assertEquals(TaskStatus.PENDING, state.getStatus(101L));
    }

    @Test
    /** 方法说明：PASS 多条无条件线时扇出——每条线各产生一个激活意图。 */
    void passFanOutEmitsActivateIntentPerUnconditionalEdge() {
        NodeState state = NodeState.freshInit(1L, 10L, "approve", 1);
        state.registerTask(101L);
        ExecutionGraphNode node = ExecutionGraphNode.approval(
                "approve", SignStrategyType.COUNTERSIGN, 1.0, 8, List.of());
        ApprovalPlanner planner = new ApprovalPlanner(Map.of(SignStrategyType.COUNTERSIGN, new CountersignStrategy()));
        CompiledDefinition definition = definitionWithEdges("approve", List.of("nextA", "nextB"));

        Command command = new Command();
        command.setTaskId(101L);
        command.setAction(ActionType.APPROVE);

        List<PlannedAction> intents = planner.plan(state, List.of(command), node, definition);

        assertEquals(NodeStatus.APPROVED, intents.get(1).nodeStatus());
        assertEquals(4, intents.size(), "PASS 扇出：任务完成 + 终态 + 两条激活意图");
        assertEquals("nextA", intents.get(2).targetNodeDefKey());
        assertEquals("nextB", intents.get(3).targetNodeDefKey());
    }

    @Test
    /** 方法说明：驳回时走显式驳回线，不扇出无条件线。 */
    void rejectUsesExplicitRejectEdgeOnly() {
        NodeState state = NodeState.freshInit(1L, 10L, "approve", 1);
        state.registerTask(101L);
        ExecutionGraphNode node = ExecutionGraphNode.approval(
                "approve", SignStrategyType.COUNTERSIGN, 1.0, 8, List.of());
        ApprovalPlanner planner = new ApprovalPlanner(Map.of(SignStrategyType.COUNTERSIGN, new CountersignStrategy()));
        CompiledDefinition definition = new CompiledDefinition(
                new ExecutionGraph(1L, 1, Map.of("approve", node)),
                "approve",
                new RouteTable(Map.of("approve", List.of(
                        new Edge("next", null, null),
                        new Edge("end", com.workflow.common.enums.EdgeTrigger.REJECT, null)))),
                JoinDependency.empty(), Set.of("approve"), List.of());

        Command command = new Command();
        command.setTaskId(101L);
        command.setAction(ActionType.REJECT);

        List<PlannedAction> intents = planner.plan(state, List.of(command), node, definition);

        assertEquals(NodeStatus.REJECTED, intents.get(1).nodeStatus());
        assertEquals(3, intents.size(), "驳回只走驳回线，不扇出无条件线");
        assertEquals("end", intents.get(2).targetNodeDefKey());
    }

    @Test
    /** 方法说明：未闭环动作必须明确拒绝，不能生成空 ChangeSet 后返回假成功。 */
    void rejectsActionsWithoutRequiredNodeSemantics() {
        NodeState state = NodeState.freshInit(1L, 10L, "approve", 1);
        ExecutionGraphNode node = ExecutionGraphNode.approval(
                "approve", SignStrategyType.COUNTERSIGN, 1.0, 8, List.of());
        ApprovalPlanner planner = new ApprovalPlanner(Map.of(SignStrategyType.COUNTERSIGN, new CountersignStrategy()));
        Command command = new Command();
        command.setAction(ActionType.ADD_SIGN);

        assertThrows(IllegalArgumentException.class,
                () -> planner.plan(state, List.of(command), node, null));
    }

    @Test
    /** 方法说明：或签节点存在未完成的加签任务时，原审批人通过不得提前终态，必须等待加签人完成。 */
    void orSignApproveWaitsForPendingAddSignTask() {
        NodeState state = NodeState.freshInit(1L, 10L, "approve", 2);
        state.registerTask(101L);
        state.registerTask(102L);
        state.registerAddSignRelation(101L, 102L, "BEFORE");
        ExecutionGraphNode node = ExecutionGraphNode.approval(
                "approve", SignStrategyType.OR_SIGN, 1.0, 8, List.of());
        ApprovalPlanner planner = new ApprovalPlanner(Map.of(SignStrategyType.OR_SIGN, new OrSignStrategy()));

        Command approve = new Command();
        approve.setTaskId(101L);
        approve.setAction(ActionType.APPROVE);

        List<PlannedAction> intents = planner.plan(state, List.of(approve), node, null);

        assertEquals(TaskStatus.APPROVED, intents.get(0).taskStatus());
        assertEquals(1, intents.size(), "加签任务未完成时不允许产生终态意图");
    }

    @Test
    /** 方法说明：加签任务完成后，或签节点按原策略正常终态并自动流转下一节点。 */
    void orSignTerminatesAfterAddSignTaskResolved() {
        NodeState state = NodeState.freshInit(1L, 10L, "approve", 2);
        state.registerTask(101L);
        state.registerTask(102L);
        state.registerAddSignRelation(101L, 102L, "BEFORE");
        ExecutionGraphNode node = ExecutionGraphNode.approval(
                "approve", SignStrategyType.OR_SIGN, 1.0, 8, List.of());
        ApprovalPlanner planner = new ApprovalPlanner(Map.of(SignStrategyType.OR_SIGN, new OrSignStrategy()));

        Command approveChild = new Command();
        approveChild.setTaskId(102L);
        approveChild.setAction(ActionType.APPROVE);
        List<PlannedAction> first = planner.plan(state, List.of(approveChild), node, definitionWithEdge("approve", "next"));
        assertEquals(3, first.size(), "加签人完成后按或签规则正常终态");
        assertEquals(NodeStatus.APPROVED, first.get(1).nodeStatus());
        assertEquals("next", first.get(2).targetNodeDefKey());

        Command approveParent = new Command();
        approveParent.setTaskId(101L);
        approveParent.setAction(ActionType.APPROVE);
        state.setStatus(102L, TaskStatus.APPROVED);
        List<PlannedAction> second = planner.plan(state, List.of(approveParent), node, definitionWithEdge("approve", "next"));

        assertEquals(TaskStatus.APPROVED, second.get(0).taskStatus());
        assertEquals(NodeStatus.APPROVED, second.get(1).nodeStatus());
        assertEquals("next", second.get(2).targetNodeDefKey());
    }

    @Test
    /** 方法说明：会签节点存在未完成的加签任务时，单一驳回不得提前终态。 */
    void countersignRejectWaitsForPendingAddSignTask() {
        NodeState state = NodeState.freshInit(1L, 10L, "approve", 2);
        state.registerTask(101L);
        state.registerTask(102L);
        state.registerAddSignRelation(101L, 102L, "BEFORE");
        ExecutionGraphNode node = ExecutionGraphNode.approval(
                "approve", SignStrategyType.COUNTERSIGN, 1.0, 8, List.of());
        ApprovalPlanner planner = new ApprovalPlanner(Map.of(SignStrategyType.COUNTERSIGN, new CountersignStrategy()));

        Command reject = new Command();
        reject.setTaskId(101L);
        reject.setAction(ActionType.REJECT);

        List<PlannedAction> intents = planner.plan(state, List.of(reject), node, null);

        assertEquals(TaskStatus.REJECTED, intents.get(0).taskStatus());
        assertEquals(1, intents.size(), "加签任务未完成时不允许以单一驳回结束节点");
        assertTrue(state.hasPendingAddSignTask());
    }

    @Test
    /** 方法说明：前加签在或签节点被驳回时必须结束节点，不能留下被锁住的原任务。 */
    void orSignRejectsWhenBeforeAddSignIsRejected() {
        NodeState state = NodeState.freshInit(1L, 10L, "approve", 2);
        state.registerTask(101L);
        state.registerTask(102L);
        state.registerAddSignRelation(101L, 102L, "BEFORE");
        ExecutionGraphNode node = ExecutionGraphNode.approval(
                "approve", SignStrategyType.OR_SIGN, 1.0, 8, List.of());
        ApprovalPlanner planner = new ApprovalPlanner(Map.of(SignStrategyType.OR_SIGN, new OrSignStrategy()));
        Command rejectChild = new Command();
        rejectChild.setTaskId(102L);
        rejectChild.setAction(ActionType.REJECT);

        List<PlannedAction> actions = planner.plan(state, List.of(rejectChild), node, null);

        assertEquals(NodeStatus.REJECTED, actions.get(1).nodeStatus());
    }

    /** 方法说明：构建单条无条件出线的编译制品。 */
    private static CompiledDefinition definitionWithEdge(String from, String to) {
        return definitionWithEdges(from, List.of(to));
    }

    /** 方法说明：构建多条无条件出线的编译制品（扇出场景）。 */
    private static CompiledDefinition definitionWithEdges(String from, List<String> targets) {
        ExecutionGraphNode node = ExecutionGraphNode.approval(from, SignStrategyType.COUNTERSIGN, 1.0, 8, List.of());
        ExecutionGraph graph = new ExecutionGraph(1L, 1, Map.of(from, node));
        return new CompiledDefinition(graph, from,
                new RouteTable(Map.of(from, targets.stream()
                        .map(target -> new Edge(target, null, null))
                        .toList())),
                JoinDependency.empty(), Set.of(from), List.of());
    }
}
