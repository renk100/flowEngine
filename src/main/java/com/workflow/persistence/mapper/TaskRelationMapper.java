/** 模块说明：定义加签/转办任务关系的 MyBatis Mapper。 */
package com.workflow.persistence.mapper;

import com.workflow.persistence.entity.TaskRelationEntity;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

import java.util.List;

/** 任务关系必须与任务创建、状态变更和审计在同一 StorageSink 事务中落库。 */
@Mapper
public interface TaskRelationMapper {
    /** 方法说明：幂等插入任务关系，重复 WAL 重放不会产生重复关系。 */
    /** 方法说明：跨 ChangeSet 批量幂等插入任务关系，减少加签/转办高峰期 SQL 次数。 */
    @Insert("<script>INSERT INTO task_relation(id, instance_id, node_id, parent_task_id, child_task_id, relation_type, position, created_at) VALUES "
            + "<foreach collection='list' item='item' separator=','>"
            + "(#{item.id}, #{item.instanceId}, #{item.nodeId}, #{item.parentTaskId}, #{item.childTaskId}, #{item.relationType}, #{item.position}, NOW())"
            + "</foreach> ON DUPLICATE KEY UPDATE id=id</script>")
    int batchInsertIgnore(@Param("list") List<TaskRelationEntity> entities);
}
