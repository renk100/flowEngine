/** 模块说明：定义动态指派记录表（node_designation）的 MyBatis Mapper 契约。 */
package com.workflow.persistence.mapper;

import com.workflow.persistence.entity.NodeDesignationEntity;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;

import java.util.List;

/** 动态指派记录表 Mapper：随 WriteBuffer 幂等批量写入，读取按 LSN/ID 升序方便叠加 PendingChangeStore。 */
@Mapper
public interface NodeDesignationMapper {

    /** 方法说明：跨 ChangeSet 批量幂等插入指派历史记录。 */
    @Insert("<script>"
            + "INSERT INTO node_designation(id, instance_id, source_node_key, source_task_id, operator_id, "
            + "target_node_key, designation_type, values_json, trigger_lsn, created_at) VALUES "
            + "<foreach collection='list' item='item' separator=','>"
            + "(#{item.id}, #{item.instanceId}, #{item.sourceNodeKey}, #{item.sourceTaskId}, #{item.operatorId}, "
            + "#{item.targetNodeKey}, #{item.designationType}, #{item.valuesJson}, #{item.triggerLsn}, #{item.createdAt})"
            + "</foreach> ON DUPLICATE KEY UPDATE id = id"
            + "</script>")
    int batchInsert(@Param("list") List<NodeDesignationEntity> list);

    /** 方法说明：按实例查询全部指派记录（升序），便于上层折叠得到每个目标的最新生效值。 */
    @Select("SELECT id, instance_id AS instanceId, source_node_key AS sourceNodeKey, source_task_id AS sourceTaskId, "
            + "operator_id AS operatorId, target_node_key AS targetNodeKey, designation_type AS designationType, "
            + "values_json AS valuesJson, trigger_lsn AS triggerLsn, created_at AS createdAt "
            + "FROM node_designation WHERE instance_id=#{instanceId} ORDER BY trigger_lsn ASC, id ASC")
    List<NodeDesignationEntity> selectByInstanceId(@Param("instanceId") Long instanceId);
}
