/** 模块说明：定义 WAL pending_change 表的 MyBatis Mapper 契约。 */
package com.workflow.persistence.mapper;

import com.workflow.persistence.entity.PendingChangeEntity;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Options;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

import java.util.List;

/**
 * WAL 日志表 Mapper。
 *
 * 依赖说明：
 * - insert 单条插入，用于低频场景。
 * - batchInsert 批量插入，用于 WAL Group Commit 高频批量写入。
 * - 生产路径使用本地 WAL 分配的 Snowflake ID 作为主键和 LSN；MySQL 只保存镜像。
 */
@Mapper
public interface PendingChangeMapper {

    /** 方法说明：只查询存在未刷 WAL 的活跃分片，避免启动恢复逐个扫描全部 4096 分片。 */
    @Select("SELECT DISTINCT shard_key FROM pending_change WHERE status=0 ORDER BY shard_key")
    List<Integer> selectUnflushedShardKeys();

    /** 方法说明：单条插入 WAL 日志记录，返回自增主键作为 LSN。 */
    @Insert("INSERT INTO pending_change(instance_id, shard_key, trace_id, group_commit_channel, change_set, status, cross_node_dispatched, created_at) "
            + "VALUES(#{instanceId}, #{shardKey}, #{traceId}, #{groupCommitChannel}, #{changeSetJson}, 0, #{crossNodeDispatched}, NOW())")
    @Options(useGeneratedKeys = true, keyProperty = "id")
    int insert(PendingChangeEntity entity);

    /** 方法说明：批量插入 WAL 日志记录，一条 SQL 写入多条，自增主键回填到 entity.id。 */
    @Insert("<script>"
            + "INSERT INTO pending_change(instance_id, shard_key, trace_id, group_commit_channel, change_set, status, cross_node_dispatched, created_at) VALUES "
            + "<foreach collection='list' item='item' separator=','>"
            + "(#{item.instanceId}, #{item.shardKey}, #{item.traceId}, #{item.groupCommitChannel}, #{item.changeSetJson}, 0, #{item.crossNodeDispatched}, NOW())"
            + "</foreach>"
            + "</script>")
    @Options(useGeneratedKeys = true, keyProperty = "id")
    int batchInsert(@Param("list") List<PendingChangeEntity> entities);

    /** 方法说明：查询指定分片在给定 LSN 之后且尚未落库的 WAL 日志记录。 */
    @Select("SELECT id, instance_id, shard_key, trace_id, group_commit_channel, CAST(change_set AS CHAR) AS change_set_json, status, cross_node_dispatched, created_at, flushed_at "
            + "FROM pending_change WHERE shard_key=#{shardKey} AND status=0 AND id>#{sinceLsn} ORDER BY id ASC")
    List<PendingChangeEntity> selectUnflushedSinceLsn(@Param("shardKey") int shardKey, @Param("sinceLsn") long sinceLsn);

    /**
     * 方法说明：在业务表与 pending_change 同一事务内提交时，一次写入已刷盘状态。
     *
     * <p>StorageSink 只有在本地 WAL 已持久化（ASYNC）或当前 MySQL 事务即将作为
     * 强一致 ACK（MYSQL）时才调用此方法。事务提交前外部不可见，提交后业务表、
     * pending_change 和 checkpoint 同时可见，因此不需要再执行一次
     * {@code UPDATE pending_change ... status=1} 的往返。重复回放旧的 status=0
     * 记录时只推进到 1，不覆盖死信状态 2。</p>
     */
    @Insert("<script>INSERT INTO pending_change(id, instance_id, shard_key, trace_id, group_commit_channel, change_set, status, cross_node_dispatched, created_at, flushed_at) VALUES "
            + "<foreach collection='list' item='item' separator=','>"
            + "(#{item.id}, #{item.instanceId}, #{item.shardKey}, #{item.traceId}, #{item.groupCommitChannel}, #{item.changeSetJson}, 1, #{item.crossNodeDispatched}, NOW(), NOW())"
            + "</foreach> ON DUPLICATE KEY UPDATE "
            + "flushed_at=IF(status=0, NOW(), flushed_at), status=IF(status=0, 1, status)</script>")
    int batchInsertCommittedMirror(@Param("list") List<PendingChangeEntity> entities);

    /** 方法说明：标记 WAL 日志记录为已落库。 */
    @Update("UPDATE pending_change SET status=1, flushed_at=NOW() WHERE id=#{id}")
    int markFlushed(@Param("id") Long id);

    /** 方法说明：标记 WAL 日志记录为死信状态，供运维定位无法落库的变更集。 */
    @Update("UPDATE pending_change SET status=2 WHERE id=#{id}")
    int markDead(@Param("id") Long id);
}
