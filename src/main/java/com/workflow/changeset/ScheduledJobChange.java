/** 模块说明：定义与业务 ChangeSet 同事务落库的持久化调度任务。 */
package com.workflow.changeset;

import java.time.LocalDateTime;

/** 一个节点超时任务可携带该节点全部任务 ID，避免逐任务创建调度器负担。 */
public record ScheduledJobChange(String jobType, String payloadJson, LocalDateTime scheduledAt, int maxAttempts) {
    /** 方法说明：校验调度任务的持久化字段。 */
    public ScheduledJobChange {
        if (jobType == null || jobType.isBlank() || payloadJson == null || payloadJson.isBlank()
                || scheduledAt == null || maxAttempts < 1) {
            throw new IllegalArgumentException("invalid scheduled job change");
        }
    }
}
