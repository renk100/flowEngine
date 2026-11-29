/** 模块说明：流程引擎源码文件 NodeStateTest.java。 */
package com.workflow.runtime.state;

import com.workflow.common.enums.TaskStatus;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class NodeStateTest {

    @Test
    /** 方法说明：验证 `repeatedStatusAssignmentDoesNotDoubleCount` 场景下的业务结果和边界行为。 */
    void repeatedStatusAssignmentDoesNotDoubleCount() {
        NodeState state = NodeState.freshInit(1L, 10L, "approve", 2);

        state.registerTask(101L);
        state.setStatus(101L, TaskStatus.APPROVED);
        state.setStatus(101L, TaskStatus.APPROVED);

        assertEquals(1, state.doneCount(TaskStatus.APPROVED));
    }

    @Test
    /** 方法说明：验证 `supportsAllTaskStatusesWithThreeBitEncoding` 场景下的业务结果和边界行为。 */
    void supportsAllTaskStatusesWithThreeBitEncoding() {
        NodeState state = NodeState.freshInit(1L, 10L, "approve", 1);

        state.registerTask(101L);
        state.setStatus(101L, TaskStatus.TIMEOUT_HANDLED);

        assertEquals(TaskStatus.TIMEOUT_HANDLED, state.getStatus(101L));
    }

    @Test
    /** 方法说明：验证 `threeBitEncodingWorksAcrossLongWordBoundary` 场景下的业务结果和边界行为。 */
    void threeBitEncodingWorksAcrossLongWordBoundary() {
        NodeState state = NodeState.freshInit(1L, 10L, "approve", 24);
        for (long taskId = 1000L; taskId < 1024L; taskId++) {
            state.registerTask(taskId);
        }

        state.setStatus(1021L, TaskStatus.TIMEOUT_HANDLED);
        state.setStatus(1022L, TaskStatus.VOIDED);

        assertEquals(TaskStatus.TIMEOUT_HANDLED, state.getStatus(1021L));
        assertEquals(TaskStatus.VOIDED, state.getStatus(1022L));
    }

    @Test
    /** 方法说明：验证 `lsnGuardSkipsAlreadyAppliedChangeSets` 场景下的业务结果和边界行为。 */
    void lsnGuardSkipsAlreadyAppliedChangeSets() {
        NodeState state = NodeState.freshInit(1L, 10L, "approve", 1);

        state.advanceLsn(99L);

        assertTrue(state.shouldSkip(99L));
        assertTrue(state.shouldSkip(98L));
        assertFalse(state.shouldSkip(100L));
    }
}
