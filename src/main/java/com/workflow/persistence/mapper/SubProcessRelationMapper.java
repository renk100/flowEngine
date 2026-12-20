/** 模块说明：定义父子流程关系表的 MyBatis Mapper 契约。 */
package com.workflow.persistence.mapper;

import com.workflow.persistence.entity.SubProcessRelationEntity;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

import java.util.List;
import java.time.LocalDateTime;


/**
 * 父子流程关系 Mapper，支持批量插入与终态 CAS 更新。
 */
@Mapper
public interface SubProcessRelationMapper {

    /** 方法说明：批量插入父子流程等待关系，主键为子流程实例 ID（重放幂等）。 */
    @Insert("<script>"
            + "INSERT INTO sub_process_relation(id, parent_instance_id, parent_token_id, parent_node_id,"
            + " parent_node_def_key, child_instance_id, child_process_def_id, child_process_def_version,"
            + " child_process_key, completion_condition, required_count, on_error_policy, writeback_variables,"
            + " status, created_at, completed_at, updated_at) VALUES "
            + "<foreach collection='list' item='item' separator=','>"
            + "(#{item.id}, #{item.parentInstanceId}, #{item.parentTokenId}, #{item.parentNodeId},"
            + " #{item.parentNodeDefKey}, #{item.childInstanceId}, #{item.childProcessDefId}, #{item.childProcessDefVersion},"
            + " #{item.childProcessKey}, #{item.completionCondition}, #{item.requiredCount}, #{item.onErrorPolicy},"
            + " #{item.writebackVariablesJson}, #{item.status}, #{item.createdAt}, #{item.completedAt}, NOW())"
            + "</foreach>"
            + " ON DUPLICATE KEY UPDATE id = id"
            + "</script>")
    int batchInsert(@Param("list") List<SubProcessRelationEntity> entities);

    /** 方法说明：单条插入父子流程等待关系（降级路径）。 */
    @Insert("INSERT INTO sub_process_relation(id, parent_instance_id, parent_token_id, parent_node_id,"
            + " parent_node_def_key, child_instance_id, child_process_def_id, child_process_def_version,"
            + " child_process_key, completion_condition, required_count, on_error_policy, writeback_variables,"
            + " status, created_at, completed_at, updated_at) "
            + "VALUES(#{id}, #{parentInstanceId}, #{parentTokenId}, #{parentNodeId}, #{parentNodeDefKey},"
            + " #{childInstanceId}, #{childProcessDefId}, #{childProcessDefVersion}, #{childProcessKey},"
            + " #{completionCondition}, #{requiredCount}, #{onErrorPolicy}, #{writebackVariablesJson},"
            + " #{status}, #{createdAt}, #{completedAt}, NOW()) "
            + "ON DUPLICATE KEY UPDATE id = id")
    int insert(SubProcessRelationEntity entity);

    /** 方法说明：仅当关系仍非终态时更新子流程终态，防止重复回调覆盖已完成、已取消或已撤回状态（幂等）。 */
    @Update("UPDATE sub_process_relation "
            + "SET status=#{status}, completed_at=#{completedAt}, updated_at=NOW() "
            + "WHERE id=#{id} AND status NOT IN ('COMPLETED','TERMINATED','FAILED','RECALLED','CANCELED')")
    int markTerminal(@Param("id") Long id, @Param("status") String status,
                     @Param("completedAt") LocalDateTime completedAt);

    /** 方法说明：子流程终态撤回复活时，将父子关系重置为 CREATED 等待态并清空完成时间。 */
    @Update("UPDATE sub_process_relation "
            + "SET status='CREATED', completed_at=NULL, updated_at=NOW() "
            + "WHERE id=#{id} AND status IN ('COMPLETED','TERMINATED','FAILED')")
    int resetToCreated(@Param("id") Long id);

    /** 方法说明：跨实例撤回失败触发补偿时，仅将刚被标记为 RECALLED 的子流程关系恢复为 CREATED 等待态。 */
    @Update("UPDATE sub_process_relation "
            + "SET status='CREATED', completed_at=NULL, updated_at=NOW() "
            + "WHERE id=#{id} AND status='RECALLED'")
    int restoreFromRecalled(@Param("id") Long id);

    /** 方法说明：查询父流程某个子流程节点下的全部等待关系，用于完成条件判定。 */
    @Select("SELECT id, parent_instance_id AS parentInstanceId, parent_token_id AS parentTokenId,"
            + " parent_node_id AS parentNodeId, parent_node_def_key AS parentNodeDefKey,"
            + " child_instance_id AS childInstanceId, child_process_def_id AS childProcessDefId,"
            + " child_process_def_version AS childProcessDefVersion, child_process_key AS childProcessKey,"
            + " completion_condition AS completionCondition, required_count AS requiredCount,"
            + " on_error_policy AS onErrorPolicy, writeback_variables AS writebackVariablesJson,"
            + " status, created_at AS createdAt, completed_at AS completedAt, updated_at AS updatedAt"
            + " FROM sub_process_relation"
            + " WHERE parent_instance_id=#{parentInstanceId} AND parent_node_id=#{parentNodeId}"
            + " ORDER BY id")
    List<SubProcessRelationEntity> findByParentNode(@Param("parentInstanceId") Long parentInstanceId,
                                                    @Param("parentNodeId") Long parentNodeId);

    /** 方法说明：查询父流程实例下全部子流程关系（按节点分组），供关联查询与恢复。 */
    @Select("SELECT id, parent_instance_id AS parentInstanceId, parent_token_id AS parentTokenId,"
            + " parent_node_id AS parentNodeId, parent_node_def_key AS parentNodeDefKey,"
            + " child_instance_id AS childInstanceId, child_process_def_id AS childProcessDefId,"
            + " child_process_def_version AS childProcessDefVersion, child_process_key AS childProcessKey,"
            + " completion_condition AS completionCondition, required_count AS requiredCount,"
            + " on_error_policy AS onErrorPolicy, writeback_variables AS writebackVariablesJson,"
            + " status, created_at AS createdAt, completed_at AS completedAt, updated_at AS updatedAt"
            + " FROM sub_process_relation"
            + " WHERE parent_instance_id=#{parentInstanceId} ORDER BY id")
    List<SubProcessRelationEntity> findByParentInstance(@Param("parentInstanceId") Long parentInstanceId);

    /** 方法说明：键集分页查询尚未启动完成的挂起关系（子实例缺失），供启动恢复扫描。
     * 为什么用键集分页（id > afterId）：多节点各自扫描时，全局 LIMIT 会被他节点的记录占满，
     * 导致本节点归属的孤儿永远扫不到；键集分页保证全表可遍历且不随 offset 退化。 */
    @Select("SELECT id, parent_instance_id AS parentInstanceId, parent_token_id AS parentTokenId,"
            + " parent_node_id AS parentNodeId, parent_node_def_key AS parentNodeDefKey,"
            + " child_instance_id AS childInstanceId, child_process_def_id AS childProcessDefId,"
            + " child_process_def_version AS childProcessDefVersion, child_process_key AS childProcessKey,"
            + " completion_condition AS completionCondition, required_count AS requiredCount,"
            + " on_error_policy AS onErrorPolicy, writeback_variables AS writebackVariablesJson,"
            + " status, created_at AS createdAt, completed_at AS completedAt, updated_at AS updatedAt"
            + " FROM sub_process_relation"
            + " WHERE status='CREATED' AND id NOT IN (SELECT id FROM process_instance) AND id > #{afterId}"
            + " ORDER BY id LIMIT #{limit}")
    List<SubProcessRelationEntity> findOrphanCreatedAfterId(@Param("afterId") Long afterId,
                                                           @Param("limit") int limit);

    /** 方法说明：键集分页查询子流程实例已终态但关系仍为 CREATED 的挂起关系（恢复命令丢失/失败），供启动补投。 */
    @Select("SELECT r.id, r.parent_instance_id AS parentInstanceId, r.parent_token_id AS parentTokenId,"
            + " r.parent_node_id AS parentNodeId, r.parent_node_def_key AS parentNodeDefKey,"
            + " r.child_instance_id AS childInstanceId, r.child_process_def_id AS childProcessDefId,"
            + " r.child_process_def_version AS childProcessDefVersion, r.child_process_key AS childProcessKey,"
            + " r.completion_condition AS completionCondition, r.required_count AS requiredCount,"
            + " r.on_error_policy AS onErrorPolicy, r.writeback_variables AS writebackVariablesJson,"
            + " r.status, r.created_at AS createdAt, r.completed_at AS completedAt, r.updated_at AS updatedAt"
            + " FROM sub_process_relation r"
            + " JOIN process_instance p ON p.id = r.child_instance_id"
            + " WHERE r.status='CREATED' AND p.status <> 0 AND r.id > #{afterId}"
            + " ORDER BY r.id LIMIT #{limit}")
    List<SubProcessRelationEntity> findCreatedWithTerminalChildAfterId(@Param("afterId") Long afterId,
                                                                      @Param("limit") int limit);

    /** 方法说明：按子流程实例 ID 反查父流程关系，供"子流程属于哪个父流程"关联查询。 */
    @Select("SELECT id, parent_instance_id AS parentInstanceId, parent_token_id AS parentTokenId,"
            + " parent_node_id AS parentNodeId, parent_node_def_key AS parentNodeDefKey,"
            + " child_instance_id AS childInstanceId, child_process_def_id AS childProcessDefId,"
            + " child_process_def_version AS childProcessDefVersion, child_process_key AS childProcessKey,"
            + " completion_condition AS completionCondition, required_count AS requiredCount,"
            + " on_error_policy AS onErrorPolicy, writeback_variables AS writebackVariablesJson,"
            + " status, created_at AS createdAt, completed_at AS completedAt, updated_at AS updatedAt"
            + " FROM sub_process_relation WHERE child_instance_id=#{childInstanceId}")
    SubProcessRelationEntity findByChildInstance(@Param("childInstanceId") Long childInstanceId);
}