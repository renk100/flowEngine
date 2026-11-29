/** 模块说明：定义 Token 的 MyBatis 访问契约。 */
package com.workflow.persistence.mapper;

import com.workflow.persistence.entity.ExecutionTokenEntity;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

import java.util.List;

/**
 * Mapper for execution_token rows.
 *
 * 依赖说明：
 * - Entity 负责 ExecutionToken 和 JSON 字段转换。
 * - Mapper 只表达 SQL 契约，后续可迁移到 XML 批量语句。
 */
@Mapper
public interface ExecutionTokenMapper {

    /** 方法说明：跨 ChangeSet 批量插入或按 LSN 更新 ExecutionToken 快照，供异步 WriteBuffer 刷盘。 */
    @org.apache.ibatis.annotations.Insert({
            "<script>",
            "INSERT INTO execution_token(token_id, instance_id, process_def_id, definition_version, parent_token_id, child_token_ids, current_node_key, token_state, scope_type, join_counter, loop_counter, last_applied_lsn, created_at, updated_at)",
            "VALUES",
            "<foreach collection='list' item='item' separator=','>",
            "(#{item.tokenId}, #{item.instanceId}, #{item.processDefId}, #{item.definitionVersion}, #{item.parentTokenId}, #{item.childTokenIdsJson}, #{item.currentNodeKey}, #{item.tokenState}, #{item.scopeType}, #{item.joinCounter}, #{item.loopCounter}, #{item.lastAppliedLsn}, NOW(), NOW())",
            "</foreach>",
            "ON DUPLICATE KEY UPDATE",
            "process_def_id=IF(last_applied_lsn &lt; VALUES(last_applied_lsn), VALUES(process_def_id), process_def_id),",
            "definition_version=IF(last_applied_lsn &lt; VALUES(last_applied_lsn), VALUES(definition_version), definition_version),",
            "parent_token_id=IF(last_applied_lsn &lt; VALUES(last_applied_lsn), VALUES(parent_token_id), parent_token_id),",
            "child_token_ids=IF(last_applied_lsn &lt; VALUES(last_applied_lsn), VALUES(child_token_ids), child_token_ids),",
            "current_node_key=IF(last_applied_lsn &lt; VALUES(last_applied_lsn), VALUES(current_node_key), current_node_key),",
            "token_state=IF(last_applied_lsn &lt; VALUES(last_applied_lsn), VALUES(token_state), token_state),",
            "scope_type=IF(last_applied_lsn &lt; VALUES(last_applied_lsn), VALUES(scope_type), scope_type),",
            "join_counter=IF(last_applied_lsn &lt; VALUES(last_applied_lsn), VALUES(join_counter), join_counter),",
            "loop_counter=IF(last_applied_lsn &lt; VALUES(last_applied_lsn), VALUES(loop_counter), loop_counter),",
            "last_applied_lsn=GREATEST(last_applied_lsn, VALUES(last_applied_lsn)), updated_at=IF(last_applied_lsn &lt; VALUES(last_applied_lsn), NOW(), updated_at)",
            "</script>"
    })
    int batchUpsertSnapshots(@Param("list") List<ExecutionTokenEntity> entities);

    @Insert("INSERT INTO execution_token(token_id, instance_id, process_def_id, definition_version, parent_token_id, child_token_ids, current_node_key, "
            + "token_state, scope_type, join_counter, loop_counter, last_applied_lsn, created_at, updated_at) "
            + "VALUES(#{tokenId}, #{instanceId}, #{processDefId}, #{definitionVersion}, #{parentTokenId}, #{childTokenIdsJson}, #{currentNodeKey}, "
            + "#{tokenState}, #{scopeType}, #{joinCounter}, #{loopCounter}, #{lastAppliedLsn}, NOW(), NOW())")
    /** 方法说明：插入新的 Token 快照，供 Kernel 创建 Token 时持久化。 */
    int insert(ExecutionTokenEntity entity);

    @Select("SELECT token_id, instance_id, process_def_id, definition_version, parent_token_id, child_token_ids AS childTokenIdsJson, current_node_key, "
            + "token_state, scope_type, join_counter, loop_counter, last_applied_lsn, created_at, updated_at "
            + "FROM execution_token WHERE token_id=#{tokenId}")
    /** 方法说明：按 Token ID 查询单个 Token 运行态。 */
    ExecutionTokenEntity selectById(@Param("tokenId") Long tokenId);

    @Select("SELECT token_id, instance_id, process_def_id, definition_version, parent_token_id, child_token_ids AS childTokenIdsJson, current_node_key, "
            + "token_state, scope_type, join_counter, loop_counter, last_applied_lsn, created_at, updated_at "
            + "FROM execution_token WHERE instance_id=#{instanceId} ORDER BY token_id ASC")
    /** 方法说明：查询流程实例下的全部 Token，用于实例级恢复。 */
    List<ExecutionTokenEntity> selectByInstanceId(@Param("instanceId") Long instanceId);

    @Select("<script>SELECT token_id, instance_id, process_def_id, definition_version, parent_token_id, "
            + "child_token_ids AS childTokenIdsJson, current_node_key, token_state, scope_type, "
            + "join_counter, loop_counter, last_applied_lsn, created_at, updated_at "
            + "FROM execution_token WHERE instance_id IN "
            + "<foreach collection='ids' item='id' open='(' separator=',' close=')'>#{id}</foreach> "
            + "ORDER BY instance_id, token_id ASC</script>")
    /** 方法说明：批量按实例查询 Token（任务列表批量反解节点 key 用，消除逐实例 N+1）。 */
    List<ExecutionTokenEntity> selectByInstanceIds(@Param("ids") List<Long> ids);

    @Update("UPDATE execution_token SET process_def_id=#{processDefId}, definition_version=#{definitionVersion}, "
            + "child_token_ids=#{childTokenIdsJson}, current_node_key=#{currentNodeKey}, "
            + "token_state=#{tokenState}, scope_type=#{scopeType}, join_counter=#{joinCounter}, loop_counter=#{loopCounter}, "
            + "last_applied_lsn=#{lastAppliedLsn}, updated_at=NOW() WHERE token_id=#{tokenId}")
    /** 方法说明：更新 Token 快照，供恢复重放或 WriteBuffer 推进状态。 */
    int updateSnapshot(ExecutionTokenEntity entity);

    @Update("UPDATE execution_token SET process_def_id=#{processDefId}, definition_version=#{definitionVersion}, "
            + "child_token_ids=#{childTokenIdsJson}, current_node_key=#{currentNodeKey}, "
            + "token_state=#{tokenState}, scope_type=#{scopeType}, join_counter=#{joinCounter}, loop_counter=#{loopCounter}, "
            + "last_applied_lsn=#{lastAppliedLsn}, updated_at=NOW() WHERE token_id=#{tokenId} "
            + "AND last_applied_lsn < #{lastAppliedLsn}")
    /** 方法说明：仅当传入 LSN 更大时更新 ExecutionToken 快照，形成数据库级 CAS。 */
    int updateSnapshotIfLsnIsNewer(ExecutionTokenEntity entity);
}
