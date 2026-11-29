/** 模块说明：定义网关 fork 组汇聚配额表的 MyBatis Mapper 契约。 */
package com.workflow.persistence.mapper;

import com.workflow.persistence.entity.ForkGroupEntity;
import org.apache.ibatis.annotations.Delete;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;

import java.time.LocalDateTime;
import java.util.List;

/**
 * fork_group_state 表访问层。
 *
 * <p>写入走 WAL 异步落库（ChangeSet → WriteBuffer → Sink），按 forkTokenId 幂等 upsert；
 * 读取只在启动恢复时全量加载（表只保留在途 fork 组，通常很小）。</p>
 *
 * <p>清理策略：Join 收敛时立即删除；启动恢复时额外清理"已终态/不存在实例"且超过保留期的
 * 残留行，覆盖实例撤销、异常终止等未走正常收敛路径的情况。在途实例的行永不清理。</p>
 */
@Mapper
public interface ForkGroupMapper {

    /** 方法说明：批量幂等 upsert fork 组；后到的 ChangeSet 覆盖 expected/dropped。 */
    @Insert("<script>"
            + "INSERT INTO fork_group_state(fork_token_id, instance_id, expected_count, dropped_count, created_at, updated_at) VALUES "
            + "<foreach collection='list' item='item' separator=','>"
            + "(#{item.forkTokenId}, #{item.instanceId}, #{item.expectedCount}, #{item.droppedCount}, NOW(), NOW())"
            + "</foreach> "
            + "ON DUPLICATE KEY UPDATE instance_id=VALUES(instance_id), "
            + "expected_count=VALUES(expected_count), dropped_count=VALUES(dropped_count), updated_at=NOW()"
            + "</script>")
    int batchUpsert(@Param("list") List<ForkGroupEntity> entities);

    /** 方法说明：批量删除已收敛的 fork 组，保持表只含在途数据。 */
    @Delete("<script>"
            + "DELETE FROM fork_group_state WHERE fork_token_id IN "
            + "<foreach collection='list' item='id' open='(' separator=',' close=')'>#{id}</foreach>"
            + "</script>")
    int batchDeleteByForkTokenIds(@Param("list") List<Long> forkTokenIds);

    /** 方法说明：启动恢复时加载全部在途 fork 组。 */
    @Select("SELECT fork_token_id, instance_id, expected_count, dropped_count FROM fork_group_state")
    List<ForkGroupEntity> selectAll();

    /**
     * 方法说明：清理终态实例（或实例行已不存在）的残留 fork 组。
     *
     * <p>只按 updated_at 过滤终态实例，RUNNING（status=0）实例无论等待多久都保留，
     * 避免误删长时间停在审批/Join 的活跃实例。</p>
     */
    @Delete("DELETE fg FROM fork_group_state fg "
            + "LEFT JOIN process_instance pi ON pi.id = fg.instance_id "
            + "WHERE fg.updated_at < #{cutoff} AND (pi.id IS NULL OR pi.status <> 0)")
    int deleteTerminalInstancesBefore(@Param("cutoff") LocalDateTime cutoff);
}
