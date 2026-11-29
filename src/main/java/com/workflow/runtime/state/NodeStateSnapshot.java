/** 模块说明：流程引擎源码文件 NodeStateSnapshot.java。 */
package com.workflow.runtime.state;

import java.util.Arrays;
import java.util.Map;
import java.util.Objects;

/**
 * Immutable comparison view used by recovery tests and future snapshot storage.
 */
public record NodeStateSnapshot(
        Long nodeId,
        Long instanceId,
        String nodeDefKey,
        long version,
        long lastAppliedLsn,
        long[] statusBitmap,
        Map<Integer, Long> ordinalToTaskId,
        int taskCount,
        boolean terminated) {

    @Override
/** 方法说明：比较两个节点快照的业务状态是否完全一致。 */
    public boolean equals(Object other) {
        if (this == other) {
            return true;
        }
        if (!(other instanceof NodeStateSnapshot that)) {
            return false;
        }
        return version == that.version
                && lastAppliedLsn == that.lastAppliedLsn
                && taskCount == that.taskCount
                && terminated == that.terminated
                && Objects.equals(nodeId, that.nodeId)
                && Objects.equals(instanceId, that.instanceId)
                && Objects.equals(nodeDefKey, that.nodeDefKey)
                && Arrays.equals(statusBitmap, that.statusBitmap)
                && Objects.equals(ordinalToTaskId, that.ordinalToTaskId);
    }

    @Override
/** 方法说明：判断 `hashCode` 对应的流程或对象状态，为后续分支决策提供依据。 */
public int hashCode() {
        int result = Objects.hash(nodeId, instanceId, nodeDefKey, version, lastAppliedLsn, ordinalToTaskId, taskCount, terminated);
        result = 31 * result + Arrays.hashCode(statusBitmap);
        return result;
    }
}
