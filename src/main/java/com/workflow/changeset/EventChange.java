/** 模块说明：定义与业务 ChangeSet 同 WAL 的批量流程事件。 */
package com.workflow.changeset;

import java.util.List;
import java.util.Map;

/**
 * 一个事件代表一个业务动作批次，例如一个节点同时创建 20 个任务时只写一条
 * TASKS_CREATED 事件，subjectIds 携带 20 个任务 ID。
 */
public record EventChange(String eventType, Long instanceId, Long nodeId,
                          List<Long> subjectIds, Map<String, Object> payload) {
    /** 方法说明：复制集合并校验事件类型。 */
    public EventChange {
        if (eventType == null || eventType.isBlank() || instanceId == null) {
            throw new IllegalArgumentException("eventType and instanceId are required");
        }
        subjectIds = List.copyOf(subjectIds == null ? List.of() : subjectIds);
        payload = Map.copyOf(payload == null ? Map.of() : payload);
    }
}
