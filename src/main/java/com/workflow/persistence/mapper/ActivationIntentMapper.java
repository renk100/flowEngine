/** 模块说明：定义异步流转激活意图 Mapper（落库 + 领取 + 状态推进 + 恢复扫描）。 */
package com.workflow.persistence.mapper;

import com.workflow.persistence.entity.ActivationIntentEntity;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

import java.time.LocalDateTime;
import java.util.List;

/**
 * activation_intent 表访问层。
 *
 * 写入走 WAL 异步落库（ChangeSet → WriteBuffer → Sink），重放幂等（确定性 ID）；
 * 消费走"按实例领取 + CAS 抢占 + 状态推进"，与事件 Outbox 同模式但独立队列——
 * 意图是引擎内部工作项（重试/管理员语义与对外消息完全不同），不能与 event_outbox 混用。
 */
@Mapper
public interface ActivationIntentMapper {
    /** 方法说明：批量幂等插入激活意图，重复 WAL 重放不会复制行。 */
    @Insert("<script>INSERT INTO activation_intent(id, instance_id, token_id, node_key, budget, status, attempt_count, created_at, updated_at) VALUES "
            + "<foreach collection='list' item='item' separator=','>"
            + "(#{item.id}, #{item.instanceId}, #{item.tokenId}, #{item.nodeKey}, #{item.budget}, #{item.status}, #{item.attemptCount}, NOW(), NOW())"
            + "</foreach> ON DUPLICATE KEY UPDATE id=id</script>")
    int batchInsertIgnore(@Param("list") List<ActivationIntentEntity> entities);

    /** 方法说明：按实例领取待处理意图（PENDING + 已过退避期的 ERROR，按 ID 升序保证同实例有序续跑）。 */
    @Select("SELECT id, instance_id, token_id, node_key, budget, status, attempt_count, "
            + "last_error, next_retry_at, created_at, updated_at "
            + "FROM activation_intent WHERE instance_id=#{instanceId} "
            + "AND (status=0 OR (status=3 AND next_retry_at<=#{now})) "
            + "ORDER BY id ASC LIMIT #{limit}")
    List<ActivationIntentEntity> selectPendingByInstance(@Param("instanceId") Long instanceId,
                                                         @Param("now") LocalDateTime now,
                                                         @Param("limit") int limit);

    /** 方法说明：CAS 抢占：PENDING 或已过退避期的 ERROR 均可置 PROCESSING，返回实际抢占行数。
     * 内存即时触发与恢复扫描并发时，只有抢占成功者获得处理权，保证单次执行。 */
    @Update("UPDATE activation_intent SET status=1, updated_at=NOW() WHERE id=#{id} AND (status=0 OR status=3)")
    int claimById(@Param("id") Long id);

    /** 方法说明：标记意图处理完成。 */
    @Update("UPDATE activation_intent SET status=2, updated_at=NOW() WHERE id=#{id} AND status=1")
    int markDone(@Param("id") Long id);

    /** 方法说明：标记意图处理失败——累加尝试次数并进入 ERROR 退避；
     * 超过最大尝试次数时由调用方另行置 FAILED 交管理员。 */
    @Update("UPDATE activation_intent SET status=3, attempt_count=attempt_count+1, "
            + "last_error=#{error}, next_retry_at=#{nextRetryAt}, updated_at=NOW() "
            + "WHERE id=#{id} AND status=1")
    int markError(@Param("id") Long id, @Param("error") String error,
                  @Param("nextRetryAt") LocalDateTime nextRetryAt);

    /** 方法说明：标记意图最终失败（重试耗尽），交管理员人工处理；尝试次数一并累加供管理面排查。 */
    @Update("UPDATE activation_intent SET status=4, attempt_count=attempt_count+1, updated_at=NOW() "
            + "WHERE id=#{id} AND status=1")
    int markFailed(@Param("id") Long id);

    /** 方法说明：恢复扫描领取可重试意图（PENDING + 已过退避期的 ERROR），
     * 返回去重后的实例 ID 集合供补投。 */
    @Select("SELECT DISTINCT instance_id FROM activation_intent "
            + "WHERE (status=0 OR (status=3 AND next_retry_at<=#{now})) "
            + "AND created_at<=#{now} ORDER BY instance_id LIMIT #{limit}")
    List<Long> selectRetryableInstanceIds(@Param("limit") int limit,
                                          @Param("now") LocalDateTime now);

    /** 方法说明：按主键查询单条激活意图（供运维精确重试，避免扫列表再内存过滤）。 */
    @Select("SELECT id, instance_id, token_id, node_key, budget, status, attempt_count, "
            + "last_error, next_retry_at, created_at, updated_at "
            + "FROM activation_intent WHERE id=#{id}")
    ActivationIntentEntity selectById(@Param("id") Long id);

    /** 方法说明：管理面查询——按实例/状态过滤意图列表（动态 SQL 消除 OR 导致的索引失效）。 */
    @Select("<script>SELECT id, instance_id, token_id, node_key, budget, status, attempt_count, "
            + "last_error, next_retry_at, created_at, updated_at "
            + "FROM activation_intent "
            + "<where>"
            + "<if test='instanceId != null'> AND instance_id=#{instanceId} </if>"
            + "<if test='status != null'> AND status=#{status} </if>"
            + "</where>"
            + " ORDER BY id DESC LIMIT #{limit}</script>")
    List<ActivationIntentEntity> selectByFilter(@Param("instanceId") Long instanceId,
                                                @Param("status") Integer status,
                                                @Param("limit") int limit);

    /** 方法说明：管理面重试——FAILED 意图重置为 PENDING 重新排队。 */
    @Update("UPDATE activation_intent SET status=0, attempt_count=0, last_error=NULL, "
            + "next_retry_at=NULL, updated_at=NOW() WHERE id=#{id} AND status=4")
    int resetForRetry(@Param("id") Long id);

    /** 方法说明：按租户和状态精确统计激活意图数量（不受列表 LIMIT 200 截断）。 */
    @Select("SELECT COUNT(*) FROM activation_intent ai "
            + "INNER JOIN process_instance p ON p.id = ai.instance_id "
            + "WHERE ai.status = #{status} "
            + "AND p.tenant_id='${@com.workflow.tenant.TenantContext@currentOrLegacy()}'")
    long countByStatus(@Param("status") int status);
}