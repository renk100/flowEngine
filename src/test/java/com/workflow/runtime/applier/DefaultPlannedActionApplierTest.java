/** 模块说明：流程引擎源码文件 DefaultPlannedActionApplierTest.java。 */
package com.workflow.runtime.applier;

import com.workflow.changeset.ChangeSet;
import com.workflow.common.enums.NodeStatus;
import com.workflow.common.enums.TaskStatus;
import com.workflow.runtime.action.PlannedAction;
import com.workflow.runtime.state.NodeState;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DefaultPlannedActionApplierTest {

    @Test
    /** 方法说明：验证 `markTaskDoneProducesChangeSetAndUpdatesStateByAssignment` 场景下的业务结果和边界行为。 */
    void markTaskDoneProducesChangeSetAndUpdatesStateByAssignment() {
        NodeState state = NodeState.freshInit(1L, 10L, "approve", 1);
        state.registerTask(101L);

        ChangeSet changeSet = new DefaultPlannedActionApplier().execute(state, List.of(
                PlannedAction.markTaskDone(101L, TaskStatus.APPROVED)));

        assertEquals(TaskStatus.APPROVED, state.getStatus(101L));
        assertEquals(1L, changeSet.getInstanceId());
        assertEquals(10L, changeSet.getNodeId());
        assertEquals(1, changeSet.getTaskChanges().size());
        assertEquals(TaskStatus.PENDING.code, changeSet.getTaskChanges().get(0).oldStatus());
        assertEquals(TaskStatus.APPROVED.code, changeSet.getTaskChanges().get(0).newStatus());
    }

    @Test
    /** 方法说明：验证 `terminateNodeProducesNodeStatusChange` 场景下的业务结果和边界行为。 */
    void terminateNodeProducesNodeStatusChange() {
        NodeState state = NodeState.freshInit(1L, 10L, "approve", 1);

        ChangeSet changeSet = new DefaultPlannedActionApplier().execute(state, List.of(
                PlannedAction.terminateNode(NodeStatus.APPROVED)));

        assertTrue(state.isTerminated());
        assertEquals(NodeStatus.APPROVED, changeSet.getNodeStatusChange().newStatus());
    }

    @Test
    /** 方法说明：验证 `activateTargetNodeProducesCrossNodeCommandWithDepth` 场景下的业务结果和边界行为。 */
    void activateTargetNodeProducesCrossNodeCommandWithDepth() {
        NodeState state = NodeState.freshInit(1L, 10L, "approve", 1);

        ChangeSet changeSet = new DefaultPlannedActionApplier().execute(state, List.of(
                PlannedAction.activateTargetNode("next", 8)));

        assertEquals(1, changeSet.getNodeActivationRecords().size());
        assertEquals("next", changeSet.getNodeActivationRecords().get(0).targetNodeDefKey());
        assertEquals(8, changeSet.getNodeActivationRecords().get(0).chainDepth());
    }
}
