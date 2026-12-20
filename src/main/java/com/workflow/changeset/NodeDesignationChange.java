/** 模块说明：定义动态指派变更条目，随 ChangeSet/WAL 原子提交。 */
package com.workflow.changeset;

import java.util.List;

/** 动态指派变更记录（审批人指派或网关分支指派）。 */
public record NodeDesignationChange(
        long id,
        Long instanceId,
        String sourceNodeKey,
        Long sourceTaskId,
        Long operatorId,
        String targetNodeKey,
        String designationType,
        List<String> values) {

    public NodeDesignationChange {
        values = values == null ? List.of() : List.copyOf(values);
    }
}
