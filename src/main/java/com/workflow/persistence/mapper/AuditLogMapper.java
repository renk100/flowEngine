/** 模块说明：定义审计日志表的 MyBatis Mapper 契约，支持批量插入与委托记录查询。 */
package com.workflow.persistence.mapper;

import com.workflow.persistence.entity.AuditLogEntity;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;

import java.util.List;

/**
 * 审计日志 Mapper，支持单条插入、批量插入与委托代办审计查询。
 */
@Mapper
public interface AuditLogMapper {

    /** 方法说明：单条插入审计日志。 */
    @Insert("INSERT INTO audit_log(id, instance_id, node_id, task_id, operator_id, action, opinion, effective, "
            + "trace_id, delegator_id, delegation_rule_id, created_at) "
            + "VALUES(#{id}, #{instanceId}, #{nodeId}, #{taskId}, #{operatorId}, #{action}, #{opinion}, #{effective}, "
            + "#{traceId}, #{delegatorId}, #{delegationRuleId}, NOW()) "
            + "ON DUPLICATE KEY UPDATE id=id")
    int insert(AuditLogEntity entity);

    /** 方法说明：批量插入审计日志，一条 SQL 写入多条记录。 */
    @Insert("<script>"
            + "INSERT INTO audit_log(id, instance_id, node_id, task_id, operator_id, action, opinion, effective, "
            + "trace_id, delegator_id, delegation_rule_id, created_at) VALUES "
            + "<foreach collection='list' item='item' separator=','>"
            + "(#{item.id}, #{item.instanceId}, #{item.nodeId}, #{item.taskId}, #{item.operatorId}, #{item.action}, "
            + "#{item.opinion}, #{item.effective}, #{item.traceId}, #{item.delegatorId}, #{item.delegationRuleId}, NOW())"
            + "</foreach> ON DUPLICATE KEY UPDATE id=id"
            + "</script>")
    int batchInsert(@Param("list") List<AuditLogEntity> entities);

    /** 方法说明：按实例查询审计日志（控台记录页），按时间倒序限制返回条数。 */
    @Select("SELECT id, instance_id AS instanceId, node_id AS nodeId, task_id AS taskId, "
            + "operator_id AS operatorId, action, opinion, effective, trace_id AS traceId, "
            + "delegator_id AS delegatorId, delegation_rule_id AS delegationRuleId, created_at AS createdAt "
            + "FROM audit_log WHERE instance_id=#{instanceId} ORDER BY created_at DESC, id DESC LIMIT #{limit}")
    List<AuditLogEntity> findByInstanceId(@Param("instanceId") Long instanceId,
                                          @Param("limit") int limit);

    /** 方法说明：按多个实例（主流程+子流程）批量查询审计日志，按时间与 ID 倒序限制返回条数。 */
    @Select("<script>"
            + "SELECT id, instance_id AS instanceId, node_id AS nodeId, task_id AS taskId, "
            + "operator_id AS operatorId, action, opinion, effective, trace_id AS traceId, "
            + "delegator_id AS delegatorId, delegation_rule_id AS delegationRuleId, created_at AS createdAt "
            + "FROM audit_log WHERE instance_id IN "
            + "<foreach collection='instanceIds' item='id' open='(' separator=',' close=')'>#{id}</foreach> "
            + "ORDER BY created_at DESC, id DESC LIMIT #{limit}"
            + "</script>")
    List<AuditLogEntity> findByInstanceIds(@Param("instanceIds") List<Long> instanceIds,
                                           @Param("limit") int limit);

    /** 方法说明：按租户查询委托代办审计记录（支持按被代理人、实际操作人、规则 ID 筛选）。 */
    @Select("<script>"
            + "SELECT a.id, a.instance_id AS instanceId, a.node_id AS nodeId, a.task_id AS taskId, "
            + "a.operator_id AS operatorId, a.action, a.opinion, a.effective, a.trace_id AS traceId, "
            + "a.delegator_id AS delegatorId, a.delegation_rule_id AS delegationRuleId, a.created_at AS createdAt "
            + "FROM audit_log a "
            + "INNER JOIN process_instance p ON p.id = a.instance_id "
            + "WHERE p.tenant_id = #{tenantId} AND a.delegator_id IS NOT NULL "
            + "<if test='delegatorId != null'>AND a.delegator_id = #{delegatorId} </if>"
            + "<if test='operatorId != null'>AND a.operator_id = #{operatorId} </if>"
            + "<if test='delegationRuleId != null'>AND a.delegation_rule_id = #{delegationRuleId} </if>"
            + "ORDER BY a.created_at DESC, a.id DESC LIMIT #{limit}"
            + "</script>")
    List<AuditLogEntity> findDelegatedRecords(@Param("tenantId") String tenantId,
                                              @Param("delegatorId") Long delegatorId,
                                              @Param("operatorId") Long operatorId,
                                              @Param("delegationRuleId") Long delegationRuleId,
                                              @Param("limit") int limit);

    /** 方法说明：按租户查询指定操作人实际处理过的历史任务 ID（覆盖虚拟代理模式下任务 assignee 仍为原审批人的已办场景）。 */
    @Select("<script>"
            + "SELECT DISTINCT a.task_id "
            + "FROM audit_log a "
            + "INNER JOIN process_instance p ON p.id = a.instance_id "
            + "WHERE p.tenant_id = #{tenantId} "
            + "AND a.operator_id = #{operatorId} "
            + "AND a.task_id IS NOT NULL "
            + "AND a.effective = 1 "
            + "<if test='beforeTaskId != null'>AND a.task_id &lt; #{beforeTaskId} </if>"
            + "ORDER BY a.task_id DESC LIMIT #{limit}"
            + "</script>")
    List<Long> findHandledTaskIdsByOperator(@Param("tenantId") String tenantId,
                                            @Param("operatorId") Long operatorId,
                                            @Param("beforeTaskId") Long beforeTaskId,
                                            @Param("limit") int limit);
}
