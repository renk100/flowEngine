/** 模块说明：流程引擎源码文件 ScheduledJobRepository.java。 */
package com.workflow.job;

import com.workflow.persistence.entity.ScheduledJobEntity;

import java.time.LocalDateTime;
import java.util.List;

/**
 * Durable job repository boundary; production adapter delegates to MyBatis.
 */
public interface ScheduledJobRepository {
    /** 方法说明：查询当前时间之前到期且可处理的后台任务。 */
    List<ScheduledJobEntity> selectDue(int limit, LocalDateTime now);

    /** 方法说明：将后台任务标记为已完成。 */
    void markDone(Long id);

    /** 方法说明：为可重试任务写入下一次执行时间和等待状态。 */
    void scheduleRetry(Long id, LocalDateTime nextRetryAt);

    /** 方法说明：超过最大重试次数后，将后台任务标记为放弃。 */
    void markAbandoned(Long id);

    /** 方法说明：批量将后台任务标记为已完成，避免一轮扫描逐条 UPDATE。 */
    default void markDoneBatch(List<Long> ids) {
        ids.forEach(this::markDone);
    }

    /** 方法说明：批量安排重试（共用一个下次执行时间），避免一轮扫描逐条 UPDATE。 */
    default void scheduleRetryBatch(List<Long> ids, LocalDateTime nextRetryAt) {
        ids.forEach(id -> scheduleRetry(id, nextRetryAt));
    }

    /** 方法说明：批量标记放弃，避免一轮扫描逐条 UPDATE。 */
    default void markAbandonedBatch(List<Long> ids) {
        ids.forEach(this::markAbandoned);
    }

    /** 方法说明：回收超时未完成的领取（RUNNING 租约超时）——重置为待处理重新调度。
     * 覆盖"节点领取后崩溃"的卡死场景；默认返回 0（内存/测试实现可不实现）。 */
    default int reclaimStaleClaims(LocalDateTime staleBefore) {
        return 0;
    }
}
