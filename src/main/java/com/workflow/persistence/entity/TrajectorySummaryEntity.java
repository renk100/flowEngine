/** 模块说明：定义流程定义轨迹聚合的摘要行。 */
package com.workflow.persistence.entity;

import java.time.LocalDateTime;

/**
 * node_transition_log 按流程定义聚合后的汇总统计。
 */
public class TrajectorySummaryEntity {
    private long instanceCount;
    private long totalTransitions;
    private LocalDateTime firstOccurredAt;
    private LocalDateTime lastOccurredAt;

    /** 方法说明：创建空的轨迹摘要行。 */
    public TrajectorySummaryEntity() {
    }

    /** 方法说明：读取参与统计的实例数。 */
    public long getInstanceCount() { return instanceCount; }
    /** 方法说明：写入参与统计的实例数。 */
    public void setInstanceCount(long instanceCount) { this.instanceCount = instanceCount; }
    /** 方法说明：读取流转记录总数。 */
    public long getTotalTransitions() { return totalTransitions; }
    /** 方法说明：写入流转记录总数。 */
    public void setTotalTransitions(long totalTransitions) { this.totalTransitions = totalTransitions; }
    /** 方法说明：读取最早流转时间。 */
    public LocalDateTime getFirstOccurredAt() { return firstOccurredAt; }
    /** 方法说明：写入最早流转时间。 */
    public void setFirstOccurredAt(LocalDateTime firstOccurredAt) { this.firstOccurredAt = firstOccurredAt; }
    /** 方法说明：读取最近流转时间。 */
    public LocalDateTime getLastOccurredAt() { return lastOccurredAt; }
    /** 方法说明：写入最近流转时间。 */
    public void setLastOccurredAt(LocalDateTime lastOccurredAt) { this.lastOccurredAt = lastOccurredAt; }
}
