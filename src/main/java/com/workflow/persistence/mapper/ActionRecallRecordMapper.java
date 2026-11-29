/** 模块说明：定义动作级撤回台账表的 MyBatis 访问契约。 */
package com.workflow.persistence.mapper;

import com.workflow.persistence.entity.ActionRecallRecordEntity;
import org.apache.ibatis.annotations.Delete;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

import java.time.LocalDateTime;
import java.util.List;

/** action_recall_record 表 Mapper，随 WriteBuffer 批量异步落库并在撤回查询时回源。 */
@Mapper
public interface ActionRecallRecordMapper {

    /** 方法说明：跨 ChangeSet 批量幂等插入动作级撤回台账，主键由 Snowflake 预分配。 */
    @Insert("<script>"
            + "INSERT INTO action_recall_record(id, instance_id, task_id, node_id, node_def_key, token_id, "
            + "action, operator_id, status, payload_json, action_lsn, created_at) VALUES "
            + "<foreach collection='list' item='item' separator=','>"
            + "(#{item.id}, #{item.instanceId}, #{item.taskId}, #{item.nodeId}, #{item.nodeDefKey}, #{item.tokenId}, "
            + "#{item.action}, #{item.operatorId}, #{item.status}, #{item.payloadJson}, #{item.actionLsn}, #{item.createdAt})"
            + "</foreach> ON DUPLICATE KEY UPDATE id = id"
            + "</script>")
    int batchInsertIgnore(@Param("list") List<ActionRecallRecordEntity> entities);

    /** 方法说明：批量将已撤回源动作台账标记为 RECALLED，防止重复撤回。 */
    @Update("<script>"
            + "UPDATE action_recall_record SET status='RECALLED', recalled_at=NOW() "
            + "WHERE status='ACTIVE' AND id IN "
            + "<foreach collection='ids' item='id' open='(' separator=',' close=')'>#{id}</foreach>"
            + "</script>")
    int batchMarkRecalled(@Param("ids") List<Long> ids);

    /** 方法说明：按任务 ID 查询最新一条仍处于 ACTIVE 的可撤回动作台账。 */
    @Select("SELECT id, instance_id AS instanceId, task_id AS taskId, node_id AS nodeId, node_def_key AS nodeDefKey, "
            + "token_id AS tokenId, action, operator_id AS operatorId, status, CAST(payload_json AS CHAR) AS payloadJson, "
            + "action_lsn AS actionLsn, created_at AS createdAt, recalled_at AS recalledAt "
            + "FROM action_recall_record WHERE task_id=#{taskId} AND status='ACTIVE' ORDER BY id DESC LIMIT 1")
    ActionRecallRecordEntity selectLatestActiveByTaskId(@Param("taskId") Long taskId);

    /** 方法说明：按任务 ID 查询最新一条动作台账（无论 ACTIVE/RECALLED），用于区分“已撤回”和“无记录”。 */
    @Select("SELECT id, instance_id AS instanceId, task_id AS taskId, node_id AS nodeId, node_def_key AS nodeDefKey, "
            + "token_id AS tokenId, action, operator_id AS operatorId, status, CAST(payload_json AS CHAR) AS payloadJson, "
            + "action_lsn AS actionLsn, created_at AS createdAt, recalled_at AS recalledAt "
            + "FROM action_recall_record WHERE task_id=#{taskId} ORDER BY id DESC LIMIT 1")
    ActionRecallRecordEntity selectLatestByTaskId(@Param("taskId") Long taskId);

    /** 方法说明：按流程实例查询全部 ACTIVE 动作台账，用于判断下游任务/节点/子流程是否已被操作。 */
    @Select("SELECT id, instance_id AS instanceId, task_id AS taskId, node_id AS nodeId, node_def_key AS nodeDefKey, "
            + "token_id AS tokenId, action, operator_id AS operatorId, status, CAST(payload_json AS CHAR) AS payloadJson, "
            + "action_lsn AS actionLsn, created_at AS createdAt, recalled_at AS recalledAt "
            + "FROM action_recall_record WHERE instance_id=#{instanceId} AND status='ACTIVE' ORDER BY id ASC")
    List<ActionRecallRecordEntity> selectActiveByInstanceId(@Param("instanceId") Long instanceId);

    /** 方法说明：按父实例与子实例 ID 查询最新一条 ACTIVE 的子流程恢复台账。 */
    @Select("SELECT id, instance_id AS instanceId, task_id AS taskId, node_id AS nodeId, node_def_key AS nodeDefKey, "
            + "token_id AS tokenId, action, operator_id AS operatorId, status, CAST(payload_json AS CHAR) AS payloadJson, "
            + "action_lsn AS actionLsn, created_at AS createdAt, recalled_at AS recalledAt "
            + "FROM action_recall_record "
            + "WHERE instance_id=#{parentInstanceId} AND task_id=#{childInstanceId} "
            + "AND action='SUB_PROCESS_RESUME' AND status='ACTIVE' ORDER BY id DESC LIMIT 1")
    ActionRecallRecordEntity selectLatestActiveSubProcessResume(
            @Param("parentInstanceId") Long parentInstanceId, @Param("childInstanceId") Long childInstanceId);

    /** 方法说明：查询实例已被撤回记录的最大 action_lsn，用于重启/缓存淘汰后识别陈旧子流程完成事件。 */
    @Select("SELECT COALESCE(MAX(action_lsn), 0) FROM action_recall_record "
            + "WHERE instance_id=#{instanceId} AND status='RECALLED'")
    Long selectMaxRecalledActionLsnByInstanceId(@Param("instanceId") Long instanceId);

    /** 方法说明：跨分片补偿时批量将已标记 RECALLED 的台账恢复为 ACTIVE，与业务补偿同事务落库。 */
    @Update("<script>"
            + "UPDATE action_recall_record SET status='ACTIVE', recalled_at=NULL "
            + "WHERE status='RECALLED' AND id IN "
            + "<foreach collection='ids' item='id' open='(' separator=',' close=')'>#{id}</foreach>"
            + "</script>")
    int batchReactivateByIds(@Param("ids") List<Long> ids);

    /** 方法说明：按索引分批清理过期且已撤回（RECALLED）的台账，避免 OR 扫描引发全表/锁范围扩大。 */
    @Delete("DELETE FROM action_recall_record "
            + "WHERE status='RECALLED' AND created_at < #{recalledBefore} "
            + "LIMIT #{batchSize}")
    int deleteExpiredRecalledBatch(@Param("recalledBefore") LocalDateTime recalledBefore,
                                   @Param("batchSize") int batchSize);

    /**
     * 方法说明：按索引分批清理超期未撤回且所属实例已终态（非 RUNNING）的台账；
     * 仍在审批中的长周期流程（process_instance.status = 0）永远受保护不删除。
     */
    @Delete("DELETE FROM action_recall_record "
            + "WHERE status='ACTIVE' AND created_at < #{activeBefore} "
            + "AND NOT EXISTS (SELECT 1 FROM process_instance p "
            + "WHERE p.id = action_recall_record.instance_id AND p.status = 0) "
            + "LIMIT #{batchSize}")
    int deleteExpiredTerminalActiveBatch(@Param("activeBefore") LocalDateTime activeBefore,
                                         @Param("batchSize") int batchSize);
}
