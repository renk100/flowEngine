/** 模块说明：定义审计日志表的 MyBatis Mapper 契约，支持批量插入。 */
package com.workflow.persistence.mapper;

import com.workflow.persistence.entity.AuditLogEntity;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;

import java.util.List;

/**
 * 审计日志 Mapper，支持单条插入和批量插入。
 */
@Mapper
public interface AuditLogMapper {

    /** 方法说明：单条插入审计日志。 */
    @Insert("INSERT INTO audit_log(id, instance_id, node_id, task_id, operator_id, action, opinion, effective, trace_id, created_at) "
            + "VALUES(#{id}, #{instanceId}, #{nodeId}, #{taskId}, #{operatorId}, #{action}, #{opinion}, #{effective}, #{traceId}, NOW()) "
            + "ON DUPLICATE KEY UPDATE id=id")
    int insert(AuditLogEntity entity);

    /** 方法说明：批量插入审计日志，一条 SQL 写入多条记录。 */
    @Insert("<script>"
            + "INSERT INTO audit_log(id, instance_id, node_id, task_id, operator_id, action, opinion, effective, trace_id, created_at) VALUES "
            + "<foreach collection='list' item='item' separator=','>"
            + "(#{item.id}, #{item.instanceId}, #{item.nodeId}, #{item.taskId}, #{item.operatorId}, #{item.action}, #{item.opinion}, #{item.effective}, #{item.traceId}, NOW())"
            + "</foreach> ON DUPLICATE KEY UPDATE id=id"
            + "</script>")
    int batchInsert(@Param("list") List<AuditLogEntity> entities);

    /** 方法说明：按实例查询审计日志（控台记录页），按时间倒序限制返回条数。 */
    @Select("SELECT id, instance_id AS instanceId, node_id AS nodeId, task_id AS taskId, "
            + "operator_id AS operatorId, action, opinion, effective, trace_id AS traceId, created_at AS createdAt "
            + "FROM audit_log WHERE instance_id=#{instanceId} ORDER BY created_at DESC, id DESC LIMIT #{limit}")
    List<AuditLogEntity> findByInstanceId(@Param("instanceId") Long instanceId,
                                          @Param("limit") int limit);

    /** 方法说明：按多个实例（主流程+子流程）批量查询审计日志，按时间与 ID 倒序限制返回条数。 */
    @Select("<script>"
            + "SELECT id, instance_id AS instanceId, node_id AS nodeId, task_id AS taskId, "
            + "operator_id AS operatorId, action, opinion, effective, trace_id AS traceId, created_at AS createdAt "
            + "FROM audit_log WHERE instance_id IN "
            + "<foreach collection='instanceIds' item='id' open='(' separator=',' close=')'>#{id}</foreach> "
            + "ORDER BY created_at DESC, id DESC LIMIT #{limit}"
            + "</script>")
    List<AuditLogEntity> findByInstanceIds(@Param("instanceIds") List<Long> instanceIds,
                                           @Param("limit") int limit);
}
