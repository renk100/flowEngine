/** 模块说明：定义批量流程事件 Outbox Mapper（落库 + 批量领取 + 批量状态推进 + 租约回收）。 */
package com.workflow.persistence.mapper;

import com.workflow.persistence.entity.EventOutboxEntity;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

import java.time.LocalDateTime;
import java.util.List;

/**
 * 事件 Outbox 表访问层。
 *
 * <p>状态机：0 PENDING →（领取）3 PROCESSING →（成功）1 SENT /（失败）2 FAILED。
 * 为什么领取用独立的 PROCESSING(3)：SENT(1) 必须与"已派发"严格区分——
 * 否则崩溃在"领取后、派发完成前"的事件会永久卡在 SENT 且无法区分是否真正发送；
 * 有了 PROCESSING，回收扫描可安全把超时未完成的行重置回 PENDING 重投。</p>
 *
 * <p>外部发送不阻塞 Workflow Kernel，由 EventDispatcher 批量派发。</p>
 */
@Mapper
public interface EventOutboxMapper {
    /** 方法说明：批量幂等插入事件 Outbox，重复 WAL 重放不会复制事件。 */
    @Insert("<script>INSERT INTO event_outbox(id, instance_id, node_id, event_type, subject_ids, payload, trigger_lsn, status, created_at) VALUES "
            + "<foreach collection='list' item='item' separator=','>"
            + "(#{item.id}, #{item.instanceId}, #{item.nodeId}, #{item.eventType}, #{item.subjectIdsJson}, #{item.payloadJson}, #{item.triggerLsn}, #{item.status}, NOW())"
            + "</foreach> ON DUPLICATE KEY UPDATE id=id</script>")
    int batchInsertIgnore(@Param("list") List<EventOutboxEntity> entities);

    /** 方法说明：普通快照读领取候选（无 FOR UPDATE）。
     * FORCE INDEX (idx_event_claim)：`status=0 ORDER BY id` 与索引 (status,id) 完全匹配，
     * 索引正序扫描取前 N 条即止；不固定索引时 MariaDB 会误选 (status,created_at,id) 做
     * 20 万行 filesort（实测单次领取 5.2 秒，派发吞吐从 2000/s 崩到 38/s）。 */
    @Select("SELECT id, instance_id, node_id, event_type, "
            + "CAST(subject_ids AS CHAR) AS subject_ids_json, "
            + "CAST(payload AS CHAR) AS payload_json, trigger_lsn, status, created_at "
            + "FROM event_outbox FORCE INDEX (idx_event_claim) "
            + "WHERE status=0 AND created_at<=#{now} "
            + "ORDER BY id ASC LIMIT #{limit}")
    List<EventOutboxEntity> selectPending(@Param("limit") int limit, @Param("now") LocalDateTime now);

    /** 方法说明：CAS 抢占：仅当行仍为 PENDING 时置 PROCESSING(3) 并记录领取时间；
     * 多节点并发时同一批候选只有抢占成功者获得影响行，保证单次派发。 */
    @Update("<script>UPDATE event_outbox SET status=3, claimed_at=NOW() WHERE id IN "
            + "<foreach collection='ids' item='id' open='(' separator=',' close=')'>#{id}</foreach>"
            + " AND status=0</script>")
    int claimBatch(@Param("ids") List<Long> ids);

    /** 方法说明：部分竞争时确认本轮实际抢占成功（status=3）的行，按领取顺序返回。 */
    @Select("<script>SELECT id, instance_id, node_id, event_type, "
            + "CAST(subject_ids AS CHAR) AS subject_ids_json, "
            + "CAST(payload AS CHAR) AS payload_json, trigger_lsn, status, created_at "
            + "FROM event_outbox WHERE id IN "
            + "<foreach collection='ids' item='id' open='(' separator=',' close=')'>#{id}</foreach>"
            + " AND status=3 ORDER BY id</script>")
    List<EventOutboxEntity> selectClaimedByIds(@Param("ids") List<Long> ids);

    /** 方法说明：批量把已领取（PROCESSING）事件标记为已派发（SENT）。 */
    @Update("<script>UPDATE event_outbox SET status=1 WHERE id IN "
            + "<foreach collection='ids' item='id' open='(' separator=',' close=')'>#{id}</foreach>"
            + " AND status=3</script>")
    int markSentBatch(@Param("ids") List<Long> ids);

    /** 方法说明：批量把已领取（PROCESSING）事件标记为 FAILED，供外部监控重驱。 */
    @Update("<script>UPDATE event_outbox SET status=2 WHERE id IN "
            + "<foreach collection='ids' item='id' open='(' separator=',' close=')'>#{id}</foreach>"
            + " AND status=3</script>")
    int markFailedBatch(@Param("ids") List<Long> ids);

    /** 方法说明：回收超时未完成的领取（PROCESSING 且领取时间早于阈值）——重置为 PENDING 重新投递。
     * 覆盖"节点领取后崩溃"的卡死场景；重复投递由监听器幂等消费兜底（at-least-once 语义）。
     * ORDER BY id LIMIT：分批回收缩小锁范围——多实例并存时回收 UPDATE 与领取 UPDATE
     * 曾以不同顺序触达同一批行导致死锁（历史日志：Deadlock found when trying to get lock）。 */
    @Update("UPDATE event_outbox SET status=0, claimed_at=NULL "
            + "WHERE status=3 AND (claimed_at IS NULL OR claimed_at < #{staleBefore}) "
            + "ORDER BY id LIMIT #{limit}")
    int reclaimStaleClaims(@Param("staleBefore") LocalDateTime staleBefore, @Param("limit") int limit);
}