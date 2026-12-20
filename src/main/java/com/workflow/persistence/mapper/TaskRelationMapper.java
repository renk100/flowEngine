/** 模块说明：定义加签/转办任务关系的 MyBatis Mapper。 */
package com.workflow.persistence.mapper;

import com.workflow.persistence.entity.TaskRelationEntity;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;

import java.util.List;

/** 任务关系必须与任务创建、状态变更和审计在同一 StorageSink 事务中落库。 */
@Mapper
public interface TaskRelationMapper {
    /** 方法说明：幂等插入任务关系，重复 WAL 重放不会产生重复关系。 */
    /** 方法说明：跨 ChangeSet 批量幂等插入任务关系，减少加签/转办高峰期 SQL 次数。 */
    @Insert("<script>INSERT INTO task_relation(id, instance_id, node_id, parent_task_id, child_task_id, relation_type, position, strategy, reject_policy, decision_assignee_id, created_at) VALUES "
            + "<foreach collection='list' item='item' separator=','>"
            + "(#{item.id}, #{item.instanceId}, #{item.nodeId}, #{item.parentTaskId}, #{item.childTaskId}, #{item.relationType}, #{item.position}, #{item.strategy}, #{item.rejectPolicy}, #{item.decisionAssigneeId}, NOW())"
            + "</foreach> ON DUPLICATE KEY UPDATE id=id</script>")
    int batchInsertIgnore(@Param("list") List<TaskRelationEntity> entities);

    /** 方法说明：按实例与节点读取加签关系，供重启后的 NodeState 恢复顺序依赖。 */
    @Select("SELECT tr.* FROM task_relation tr INNER JOIN process_instance pi ON pi.id=tr.instance_id "
            + "WHERE tr.instance_id=#{instanceId} AND tr.node_id=#{nodeId} "
            + "AND pi.tenant_id='${@com.workflow.tenant.TenantContext@currentOrLegacy()}'")
    List<TaskRelationEntity> selectByInstanceAndNode(@Param("instanceId") Long instanceId,
                                                      @Param("nodeId") Long nodeId);
}
