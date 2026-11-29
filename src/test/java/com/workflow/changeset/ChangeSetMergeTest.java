/** 模块说明：验证 ChangeSet 合并对实例状态变更的幂等与冲突语义。 */
package com.workflow.changeset;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class ChangeSetMergeTest {

    @Test
    /** 方法说明：并行分支同批到达 END 时，相同终态变更应幂等合并而不是报冲突。 */
    void mergesIdenticalInstanceStatusChangeIdempotently() {
        ChangeSet first = new ChangeSet();
        first.setInstanceStatusChange(new InstanceStatusChange("RUNNING", "COMPLETED"));
        ChangeSet second = new ChangeSet();
        second.setInstanceStatusChange(new InstanceStatusChange("RUNNING", "COMPLETED"));

        first.merge(second);

        assertEquals(new InstanceStatusChange("RUNNING", "COMPLETED"), first.getInstanceStatusChange());
    }

    @Test
    /** 方法说明：不同终态变更仍必须 fail-fast，避免 COMPLETED 与 CANCELED 静默互相覆盖。 */
    void rejectsConflictingInstanceStatusChange() {
        ChangeSet first = new ChangeSet();
        first.setInstanceStatusChange(new InstanceStatusChange("RUNNING", "COMPLETED"));
        ChangeSet second = new ChangeSet();
        second.setInstanceStatusChange(new InstanceStatusChange("RUNNING", "CANCELED"));

        assertThrows(IllegalStateException.class, () -> first.merge(second));
    }
}
