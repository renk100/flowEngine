/** 模块说明：流程引擎源码文件 SignStrategyTest.java。 */
package com.workflow.runtime.planner.strategy;

import com.workflow.api.dto.Command;
import com.workflow.common.enums.ActionType;
import com.workflow.common.enums.NodeStatus;
import com.workflow.runtime.planner.StrategyResult;
import com.workflow.runtime.state.NodeState;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SignStrategyTest {

    @Test
    /** 方法说明：验证 `countersignRejectShortCircuitsLaterCommands` 场景下的业务结果和边界行为。 */
    void countersignRejectShortCircuitsLaterCommands() {
        NodeState state = nodeWithTasks(1L, 10L, "n1", 101L, 102L, 103L);

        StrategyResult result = new CountersignStrategy().evaluate(state, List.of(
                command(101L, ActionType.APPROVE),
                command(102L, ActionType.REJECT),
                command(103L, ActionType.APPROVE)));

        assertTrue(result.terminated());
        assertEquals(NodeStatus.REJECTED, result.terminalStatus());
        assertEquals(List.of(103L), result.lateIneffectiveTaskIds());
        assertEquals(1, state.doneCount(com.workflow.common.enums.TaskStatus.APPROVED));
    }

    @Test
    /** 方法说明：验证 `orSignApproveShortCircuitsLaterCommands` 场景下的业务结果和边界行为。 */
    void orSignApproveShortCircuitsLaterCommands() {
        NodeState state = nodeWithTasks(1L, 10L, "n1", 101L, 102L, 103L);

        StrategyResult result = new OrSignStrategy().evaluate(state, List.of(
                command(101L, ActionType.REJECT),
                command(102L, ActionType.APPROVE),
                command(103L, ActionType.REJECT)));

        assertTrue(result.terminated());
        assertEquals(NodeStatus.APPROVED, result.terminalStatus());
        assertEquals(List.of(103L), result.lateIneffectiveTaskIds());
    }

    @Test
    /** 方法说明：验证 `percentageTerminatesWhenApprovalRatioReachesThresholdInclusively` 场景下的业务结果和边界行为。 */
    void percentageTerminatesWhenApprovalRatioReachesThresholdInclusively() {
        NodeState state = nodeWithTasks(1L, 10L, "n1", 101L, 102L, 103L, 104L);

        StrategyResult result = new PercentageSignStrategy(0.5).evaluate(state, List.of(
                command(101L, ActionType.APPROVE),
                command(102L, ActionType.APPROVE)));

        assertTrue(result.terminated());
        assertEquals(NodeStatus.APPROVED, result.terminalStatus());
    }

    @Test
    /** 方法说明：验证 `percentageRejectsWhenAllTasksFinishBelowThreshold` 场景下的业务结果和边界行为。 */
    void percentageRejectsWhenAllTasksFinishBelowThreshold() {
        NodeState state = nodeWithTasks(1L, 10L, "n1", 101L, 102L, 103L);

        StrategyResult result = new PercentageSignStrategy(0.67).evaluate(state, List.of(
                command(101L, ActionType.APPROVE),
                command(102L, ActionType.REJECT),
                command(103L, ActionType.REJECT)));

        assertTrue(result.terminated());
        assertEquals(NodeStatus.REJECTED, result.terminalStatus());
    }

    @Test
    /** 方法说明：验证 `gatewayUsesConditionEvaluator` 场景下的业务结果和边界行为。 */
    void gatewayUsesConditionEvaluator() {
        NodeState state = nodeWithTasks(1L, 10L, "gateway", 101L);

        StrategyResult result = new GatewayStrategy(s -> true).evaluate(state, List.of());

        assertTrue(result.terminated());
        assertEquals(NodeStatus.APPROVED, result.terminalStatus());
        assertFalse(result.lateIneffectiveTaskIds().contains(101L));
    }

/** 方法说明：验证 `nodeWithTasks` 场景下的业务结果和边界行为。 */
    private static NodeState nodeWithTasks(Long instanceId, Long nodeId, String nodeDefKey, Long... taskIds) {
        NodeState state = NodeState.freshInit(instanceId, nodeId, nodeDefKey, taskIds.length);
        for (Long taskId : taskIds) {
            state.registerTask(taskId);
        }
        return state;
    }

/** 方法说明：验证 `command` 场景下的业务结果和边界行为。 */
    private static Command command(Long taskId, ActionType action) {
        Command command = new Command();
        command.setTaskId(taskId);
        command.setAction(action);
        return command;
    }
}
