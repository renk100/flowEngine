/** 模块说明：流程引擎源码文件 ScheduledJobMapper.java。 */
package com.workflow.persistence.mapper;

import com.workflow.persistence.entity.ScheduledJobEntity;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

import java.time.LocalDateTime;
import java.util.List;

/**
 * MyBatis mapper for scheduled_job.
 */
@Mapper
public interface ScheduledJobMapper {
    @Insert("INSERT INTO scheduled_job(job_type, payload, scheduled_at, status, attempt_count, max_attempts, created_at) "
            + "VALUES(#{jobType}, #{payloadJson}, #{scheduledAt}, #{status}, #{attemptCount}, #{maxAttempts}, NOW())")
    /** 方法说明：插入超时、重试或补偿后台任务。 */
    int insert(ScheduledJobEntity entity);

    /** 方法说明：跨 ChangeSet 批量插入调度任务，保证超时高峰不产生逐条 INSERT。 */
    @Insert("<script>INSERT INTO scheduled_job(id, job_type, payload, scheduled_at, status, attempt_count, max_attempts, created_at) VALUES "
            + "<foreach collection='list' item='item' separator=','>"
            + "(#{item.id}, #{item.jobType}, #{item.payloadJson}, #{item.scheduledAt}, #{item.status}, #{item.attemptCount}, #{item.maxAttempts}, NOW())"
            + "</foreach> ON DUPLICATE KEY UPDATE id=id</script>")
    int batchInsert(@Param("list") List<ScheduledJobEntity> entities);

    /** 方法说明：批量幂等插入调度任务，WAL replay 重复执行不会创建重复任务。 */
    @Insert("<script>INSERT IGNORE INTO scheduled_job(id, job_type, payload, scheduled_at, status, attempt_count, max_attempts, created_at) VALUES "
            + "<foreach collection='list' item='item' separator=','>"
            + "(#{item.id}, #{item.jobType}, #{item.payloadJson}, #{item.scheduledAt}, #{item.status}, #{item.attemptCount}, #{item.maxAttempts}, NOW())"
            + "</foreach></script>")
    int batchInsertIgnore(@Param("list") List<ScheduledJobEntity> entities);

    @Select("SELECT id, job_type, payload AS payload_json, scheduled_at, status, attempt_count, max_attempts, next_retry_at, created_at "
            + "FROM scheduled_job WHERE status IN (0,3) AND scheduled_at<=#{now} "
            + "AND (next_retry_at IS NULL OR next_retry_at<=#{now}) "
            + "ORDER BY scheduled_at ASC LIMIT #{limit}")
    /** 方法说明：普通快照读查询到期任务（无 FOR UPDATE，避免锁交互开销）；
     * 多实例互斥由 claimBatch 的 status IN (0,3) 条件更新完成（CAS）。 */
    List<ScheduledJobEntity> selectDue(@Param("limit") int limit, @Param("now") LocalDateTime now);

    /** 方法说明：CAS 抢占：仅当任务仍为待处理/可重试（status IN (0,3)）时置为运行中（RUNNING）并记录领取时间；
     * 返回实际抢占行数。多实例并发时同一批候选只有抢占成功者获得影响行。 */
    @Update("<script>UPDATE scheduled_job SET status=1, claimed_at=NOW(), attempt_count=attempt_count+1 WHERE id IN "
            + "<foreach collection='ids' item='id' open='(' separator=',' close=')'>#{id}</foreach>"
            + " AND status IN (0,3)</script>")
    int claimBatch(@Param("ids") List<Long> ids);

    /** 方法说明：回收超时未完成的领取（RUNNING 且领取时间早于阈值）——重置为 PENDING 重新调度。
     * 覆盖"节点领取后崩溃"的卡死场景；attempt_count 回退 1（该次尝试未完成，不应计入重试上限）。 */
    @Update("UPDATE scheduled_job SET status=0, claimed_at=NULL, attempt_count=GREATEST(attempt_count-1,0) "
            + "WHERE status=1 AND (claimed_at IS NULL OR claimed_at < #{staleBefore})")
    int reclaimStaleClaims(@Param("staleBefore") LocalDateTime staleBefore);

    @Update("UPDATE scheduled_job SET status=2 WHERE id=#{id}")
    /** 方法说明：将后台任务标记为已完成。 */
    int markDone(@Param("id") Long id);

    /** 方法说明：批量将后台任务标记为已完成，一条 SQL 更新多条。 */
    @Update("<script>UPDATE scheduled_job SET status=2 WHERE id IN "
            + "<foreach collection='ids' item='id' open='(' separator=',' close=')'>#{id}</foreach>"
            + "</script>")
    int markDoneBatch(@Param("ids") List<Long> ids);

    @Update("UPDATE scheduled_job SET status=3, attempt_count=attempt_count+1, next_retry_at=#{nextRetryAt} WHERE id=#{id}")
    /** 方法说明：为可重试任务写入下一次执行时间和等待状态。 */
    int scheduleRetry(@Param("id") Long id, @Param("nextRetryAt") LocalDateTime nextRetryAt);

    /** 方法说明：批量安排重试（共用一个下次执行时间），一条 SQL 更新多条。 */
    @Update("<script>UPDATE scheduled_job SET status=3, attempt_count=attempt_count+1, next_retry_at=#{nextRetryAt} WHERE id IN "
            + "<foreach collection='ids' item='id' open='(' separator=',' close=')'>#{id}</foreach>"
            + "</script>")
    int scheduleRetryBatch(@Param("ids") List<Long> ids, @Param("nextRetryAt") LocalDateTime nextRetryAt);

    @Update("UPDATE scheduled_job SET status=4 WHERE id=#{id}")
    /** 方法说明：超过最大重试次数后，将后台任务标记为放弃。 */
    int markAbandoned(@Param("id") Long id);

    /** 方法说明：批量标记放弃，一条 SQL 更新多条。 */
    @Update("<script>UPDATE scheduled_job SET status=4 WHERE id IN "
            + "<foreach collection='ids' item='id' open='(' separator=',' close=')'>#{id}</foreach>"
            + "</script>")
    int markAbandonedBatch(@Param("ids") List<Long> ids);
}
