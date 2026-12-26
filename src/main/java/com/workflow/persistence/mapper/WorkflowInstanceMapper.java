/** 模块说明：定义流程实例控制面数据库 Mapper（实例、当前节点、跳转记录）。 */
package com.workflow.persistence.mapper;

import com.workflow.persistence.entity.CurrentNodeEntity;
import com.workflow.persistence.entity.NodeTransitionLogEntity;
import com.workflow.persistence.entity.ProcessInstanceEntity;
import com.workflow.persistence.entity.TrajectoryEdgeCountEntity;
import com.workflow.persistence.entity.TrajectorySummaryEntity;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

import java.util.List;
import java.util.Optional;
import java.time.LocalDateTime;

/**
 * MyBatis mapper for process_instance / current_nodes / node_transition_log tables.
 */
@Mapper
public interface WorkflowInstanceMapper {

    @Insert("""
            INSERT INTO process_instance(id, tenant_id, process_def_id, process_def_version, status, started_by, business_key, summary_title, variables,
                                         parent_process_instance_id, parent_activity_id, sub_process_depth, started_at, finished_at)
            VALUES(#{id}, #{tenantId}, #{processDefId}, #{processDefVersion}, #{status}, #{startedBy}, #{businessKey}, #{summaryTitle}, #{variablesJson},
                   #{parentProcessInstanceId}, #{parentActivityId}, #{subProcessDepth}, #{startedAt}, #{finishedAt})
            ON DUPLICATE KEY UPDATE id = id
            """)
    /** 方法说明：插入流程实例控制面元数据。 */
    int insertInstance(ProcessInstanceEntity entity);

    @Insert("""
            <script>
            INSERT INTO process_instance(id, tenant_id, process_def_id, process_def_version, status, started_by, business_key, summary_title, variables,
                                         parent_process_instance_id, parent_activity_id, sub_process_depth, started_at, finished_at)
            VALUES
            <foreach collection='list' item='item' separator=','>
            (#{item.id}, #{item.tenantId}, #{item.processDefId}, #{item.processDefVersion}, #{item.status}, #{item.startedBy}, #{item.businessKey}, #{item.summaryTitle}, #{item.variablesJson},
             #{item.parentProcessInstanceId}, #{item.parentActivityId}, #{item.subProcessDepth}, #{item.startedAt}, #{item.finishedAt})
            </foreach>
            ON DUPLICATE KEY UPDATE id = id
            </script>
            """)
    /** 方法说明：跨 ChangeSet 批量插入流程实例控制面元数据。 */
    int batchInsertInstances(@Param("list") List<ProcessInstanceEntity> entities);

    @Insert("""
            INSERT INTO current_nodes(instance_id, node_id, node_def_key, status, activated_at)
            VALUES(#{instanceId}, #{nodeId}, #{nodeDefKey}, #{status}, #{activatedAt})
            ON DUPLICATE KEY UPDATE node_def_key = VALUES(node_def_key), status = VALUES(status), activated_at = VALUES(activated_at)
            """)
    /** 方法说明：写入或更新实例当前活动节点索引。 */
    int insertCurrentNode(CurrentNodeEntity entity);

    @Insert("""
            <script>
            INSERT INTO current_nodes(instance_id, node_id, node_def_key, status, activated_at)
            VALUES
            <foreach collection='list' item='item' separator=','>
            (#{item.instanceId}, #{item.nodeId}, #{item.nodeDefKey}, #{item.status}, #{item.activatedAt})
            </foreach>
            ON DUPLICATE KEY UPDATE node_def_key = VALUES(node_def_key), status = VALUES(status), activated_at = VALUES(activated_at)
            </script>
            """)
    /** 方法说明：跨 ChangeSet 批量写入当前节点索引。 */
    int batchInsertCurrentNodes(@Param("list") List<CurrentNodeEntity> entities);

    @Insert("""
            INSERT INTO node_transition_log(id, instance_id, from_node_def_key, to_node_def_key, transition_type, trigger_lsn, occurred_at)
            VALUES(#{id}, #{instanceId}, #{fromNodeDefKey}, #{toNodeDefKey}, #{transitionType}, #{triggerLsn}, #{occurredAt})
            ON DUPLICATE KEY UPDATE id = id
            """)
    /** 方法说明：记录节点间流转，供历史查询和审计追踪。 */
    int insertTransitionLog(NodeTransitionLogEntity entity);

    @Insert("""
            <script>
            INSERT INTO node_transition_log(id, instance_id, from_node_def_key, to_node_def_key, transition_type, trigger_lsn, occurred_at)
            VALUES
            <foreach collection='list' item='item' separator=','>
            (#{item.id}, #{item.instanceId}, #{item.fromNodeDefKey}, #{item.toNodeDefKey}, #{item.transitionType}, #{item.triggerLsn}, #{item.occurredAt})
            </foreach>
            ON DUPLICATE KEY UPDATE id = id
            </script>
            """)
    /** 方法说明：跨 ChangeSet 批量插入节点流转记录，保持每条记录的 LSN 和确定性 ID。 */
    int batchInsertTransitionLogs(@Param("list") List<NodeTransitionLogEntity> entities);

    @Select("""
            SELECT id, process_def_id AS processDefId, process_def_version AS processDefVersion,
                   status, started_by AS startedBy, business_key AS businessKey, summary_title AS summaryTitle,
                   pending_backfill_vars AS pendingBackfillVars, variables AS variablesJson,
                   parent_process_instance_id AS parentProcessInstanceId,
                   parent_activity_id AS parentActivityId,
                   sub_process_depth AS subProcessDepth,
                   started_at AS startedAt, finished_at AS finishedAt
            FROM process_instance
            WHERE id = #{instanceId} AND tenant_id = '${@com.workflow.tenant.TenantContext@currentOrLegacy()}'
            """)
    /** 方法说明：按实例 ID 查询流程定义绑定、状态和变量基线。 */
    Optional<ProcessInstanceEntity> findInstanceById(@Param("instanceId") Long instanceId);

    @Select("""
            SELECT id, process_def_id AS processDefId, process_def_version AS processDefVersion,
                   status, started_by AS startedBy, business_key AS businessKey, summary_title AS summaryTitle,
                   pending_backfill_vars AS pendingBackfillVars, variables AS variablesJson,
                   parent_process_instance_id AS parentProcessInstanceId,
                   parent_activity_id AS parentActivityId,
                   sub_process_depth AS subProcessDepth,
                   started_at AS startedAt, finished_at AS finishedAt
            FROM process_instance
            WHERE business_key = #{businessKey} AND tenant_id = '${@com.workflow.tenant.TenantContext@currentOrLegacy()}'
            LIMIT 1
            """)
    /** 方法说明：按客户端传入的唯一业务幂等键查询已创建的流程实例。 */
    Optional<ProcessInstanceEntity> findInstanceByBusinessKey(@Param("businessKey") String businessKey);

    @Select("""
            <script>
            SELECT id, business_key AS businessKey
            FROM process_instance
            WHERE tenant_id = '${@com.workflow.tenant.TenantContext@currentOrLegacy()}' AND business_key IN
            <foreach collection='businessKeys' item='key' open='(' separator=',' close=')'>#{key}</foreach>
            </script>
            """)
    /** 方法说明：按 business_key 批量反查已落库实例归属，供 StorageSink 拦截跨实例重复启动。 */
    List<ProcessInstanceEntity> findInstancesByBusinessKeys(@Param("businessKeys") List<String> businessKeys);

    /** 方法说明：批量按实例 ID 查询轻量定义绑定与生命周期时间（不拉取 variables 大字段，供任务列表预热与审计里程碑组装）。 */
    @Select("""
            <script>
            SELECT id, process_def_id AS processDefId, process_def_version AS processDefVersion,
                   status, started_by AS startedBy, summary_title AS summaryTitle,
                   pending_backfill_vars AS pendingBackfillVars, started_at AS startedAt, finished_at AS finishedAt
            FROM process_instance WHERE tenant_id = '${@com.workflow.tenant.TenantContext@currentOrLegacy()}' AND id IN
            <foreach collection='ids' item='id' open='(' separator=',' close=')'>#{id}</foreach>
            </script>
            """)
    List<ProcessInstanceEntity> findInstancesByIds(@Param("ids") List<Long> ids);

    /** 方法说明：按发起人查询轻量流程实例列表（不拉取 variables 大字段），供用户端“我发起的”分页展示。 */
    @Select("""
            <script>
            SELECT id, process_def_id AS processDefId, process_def_version AS processDefVersion,
                   status, started_by AS startedBy, business_key AS businessKey, summary_title AS summaryTitle,
                   pending_backfill_vars AS pendingBackfillVars, started_at AS startedAt, finished_at AS finishedAt
            FROM process_instance
            <choose>
            <when test='status != null'>FORCE INDEX (idx_instance_tenant_starter_status_id)</when>
            <otherwise>FORCE INDEX (idx_instance_tenant_starter_id)</otherwise>
            </choose>
            WHERE tenant_id = '${@com.workflow.tenant.TenantContext@currentOrLegacy()}'
              AND started_by = #{startedBy}
            <if test='status != null'> AND status = #{status}</if>
            <if test='beforeId != null'> AND id &lt; #{beforeId}</if>
            ORDER BY id DESC LIMIT #{limit}
            </script>
            """)
    List<ProcessInstanceEntity> findInstancesByStartedBy(@Param("startedBy") Long startedBy,
                                                         @Param("status") Integer status,
                                                         @Param("beforeId") Long beforeId,
                                                         @Param("limit") int limit);

    /** 方法说明：按租户、发起人及可选状态精确统计流程实例数（强制命中覆盖索引，零回表，不受列表 LIMIT 截断）。 */
    @Select("""
            <script>
            SELECT COUNT(*) FROM process_instance
            <choose>
            <when test='status != null'>FORCE INDEX (idx_instance_tenant_starter_status_id)</when>
            <otherwise>FORCE INDEX (idx_instance_tenant_starter_id)</otherwise>
            </choose>
            WHERE tenant_id = '${@com.workflow.tenant.TenantContext@currentOrLegacy()}'
              AND started_by = #{startedBy}
            <if test='status != null'> AND status = #{status}</if>
            </script>
            """)
    long countByStartedByAndStatus(@Param("startedBy") Long startedBy,
                                   @Param("status") Integer status);

    @Select("""
            SELECT id, process_def_id AS processDefId, process_def_version AS processDefVersion,
                   status, started_by AS startedBy, business_key AS businessKey, summary_title AS summaryTitle,
                   pending_backfill_vars AS pendingBackfillVars, variables AS variablesJson,
                   parent_process_instance_id AS parentProcessInstanceId,
                   parent_activity_id AS parentActivityId,
                   sub_process_depth AS subProcessDepth,
                   started_at AS startedAt, finished_at AS finishedAt
            FROM process_instance
            WHERE process_def_id = #{processDefId} AND tenant_id = '${@com.workflow.tenant.TenantContext@currentOrLegacy()}'
            ORDER BY started_at DESC, id DESC
            LIMIT 200
            """)
    /** 方法说明：按流程定义查询最近实例，限制返回数量避免控台一次加载过大结果集。 */
    List<ProcessInstanceEntity> findInstancesByProcessDefId(@Param("processDefId") Long processDefId);

    @Select("""
            SELECT id, process_def_id AS processDefId, process_def_version AS processDefVersion,
                   status, started_by AS startedBy, business_key AS businessKey, variables AS variablesJson,
                   parent_process_instance_id AS parentProcessInstanceId,
                   parent_activity_id AS parentActivityId,
                   sub_process_depth AS subProcessDepth,
                   started_at AS startedAt, finished_at AS finishedAt
            FROM process_instance
            WHERE parent_process_instance_id = #{parentInstanceId} AND tenant_id = '${@com.workflow.tenant.TenantContext@currentOrLegacy()}'
            ORDER BY started_at, id
            """)
    /** 方法说明：按父流程实例查询全部子流程实例，供父子关联查询与执行轨迹追踪。 */
    List<ProcessInstanceEntity> findInstancesByParent(@Param("parentInstanceId") Long parentInstanceId);

    @Select("""
            SELECT instance_id AS instanceId, node_id AS nodeId, node_def_key AS nodeDefKey, status, activated_at AS activatedAt
            FROM current_nodes
            WHERE instance_id = #{instanceId} AND EXISTS (SELECT 1 FROM process_instance p WHERE p.id=current_nodes.instance_id AND p.tenant_id='${@com.workflow.tenant.TenantContext@currentOrLegacy()}')
            ORDER BY node_id
            """)
    /** 方法说明：查询实例全部当前活动节点。 */
    List<CurrentNodeEntity> findCurrentNodes(@Param("instanceId") Long instanceId);

    @Select("""
            SELECT id, instance_id AS instanceId, from_node_def_key AS fromNodeDefKey, to_node_def_key AS toNodeDefKey,
                   transition_type AS transitionType, trigger_lsn AS triggerLsn, occurred_at AS occurredAt
            FROM node_transition_log
            WHERE instance_id = #{instanceId} AND EXISTS (SELECT 1 FROM process_instance p WHERE p.id=node_transition_log.instance_id AND p.tenant_id='${@com.workflow.tenant.TenantContext@currentOrLegacy()}')
            ORDER BY occurred_at ASC, trigger_lsn ASC, id ASC
            """)
    /** 方法说明：查询实例节点流转记录，按发生时间与 LSN 升序排列（避免 nanoTime 与 Snowflake ID 混排倒置）。 */
    List<NodeTransitionLogEntity> findTransitionLogs(@Param("instanceId") Long instanceId);

    @Select("""
            SELECT t.from_node_def_key AS fromNodeDefKey, t.to_node_def_key AS toNodeDefKey,
                   COUNT(*) AS traversalCount
            FROM node_transition_log t
            JOIN (
                SELECT id
                FROM process_instance
                WHERE process_def_id = #{processDefId}
                ORDER BY started_at DESC, id DESC
                LIMIT #{instanceLimit}
            ) recent ON recent.id = t.instance_id
            GROUP BY t.from_node_def_key, t.to_node_def_key
            ORDER BY traversalCount DESC, t.from_node_def_key, t.to_node_def_key
            """)
    /** 方法说明：按流程定义聚合最近实例的边流转次数，限制实例数避免全历史扫描。
     * 先物化最近 N 个实例，再按 idx_transition_instance_time 回表统计。 */
    List<TrajectoryEdgeCountEntity> findTrajectoryEdges(@Param("processDefId") Long processDefId,
                                                        @Param("instanceLimit") int instanceLimit);

    @Select("""
            SELECT COUNT(DISTINCT t.instance_id) AS instanceCount, COUNT(*) AS totalTransitions,
                   MIN(t.occurred_at) AS firstOccurredAt, MAX(t.occurred_at) AS lastOccurredAt
            FROM node_transition_log t
            JOIN (
                SELECT id
                FROM process_instance
                WHERE process_def_id = #{processDefId}
                ORDER BY started_at DESC, id DESC
                LIMIT #{instanceLimit}
            ) recent ON recent.id = t.instance_id
            """)
    /** 方法说明：按流程定义聚合最近实例的轨迹摘要。 */
    TrajectorySummaryEntity findTrajectorySummary(@Param("processDefId") Long processDefId,
                                                  @Param("instanceLimit") int instanceLimit);

    /** 方法说明：跨 ChangeSet 批量实例状态 CAS（CASE WHEN 多行），返回命中行数；任一行不命中即整批回滚二分。
     * 终态时间取落库时刻 NOW()，复活回到 RUNNING(0) 时清空 finished_at。 */
    @Update("<script>UPDATE process_instance SET "
            + "status = CASE id "
            + "<foreach collection='items' item='it'>WHEN #{it.instanceId} THEN #{it.newStatus}</foreach>"
            + " ELSE status END, "
            + "finished_at = CASE id "
            + "<foreach collection='items' item='it'>WHEN #{it.instanceId} THEN IF(#{it.newStatus} = 0, NULL, NOW())</foreach>"
            + " ELSE finished_at END "
            + "WHERE id IN "
            + "<foreach collection='items' item='it' open='(' separator=',' close=')'>#{it.instanceId}</foreach>"
            + " AND ("
            + "<foreach collection='items' item='it' separator=' OR '>"
            + "(id = #{it.instanceId} AND status = #{it.expectedStatus})"
            + "</foreach>"
            + ")</script>")
    int batchUpdateStatusesIfCurrent(@Param("items") List<?> items);

    /** 方法说明：批量将已升级的实例重绑定至新流程定义版本并更新 pending_backfill_vars。 */
    @Update("<script>UPDATE process_instance SET "
            + "process_def_id = CASE id "
            + "<foreach collection='items' item='it'>WHEN #{it.instanceId} THEN #{it.newProcessDefId}</foreach>"
            + " ELSE process_def_id END, "
            + "process_def_version = CASE id "
            + "<foreach collection='items' item='it'>WHEN #{it.instanceId} THEN #{it.newVersion}</foreach>"
            + " ELSE process_def_version END, "
            + "pending_backfill_vars = CASE id "
            + "<foreach collection='items' item='it'>WHEN #{it.instanceId} THEN #{it.pendingJson}</foreach>"
            + " ELSE pending_backfill_vars END "
            + "WHERE tenant_id='${@com.workflow.tenant.TenantContext@currentOrLegacy()}' AND id IN "
            + "<foreach collection='items' item='it' open='(' separator=',' close=')'>#{it.instanceId}</foreach>"
            + "</script>")
    int batchRebindDefinitions(@Param("items") List<?> items);

    /** 方法说明：批量重绑定入参视图（供 MyBatisStorageSink 与 SQL 语法校验共用）。 */
    record RebindRow(Long instanceId, Long newProcessDefId, int newVersion, String pendingJson) { }

    /** 流程实例按状态分组计数行。 */
    record StatusCountRow(Integer status, long count) { }

    /** 方法说明：按租户精确统计各状态流程实例数量（强制命中覆盖索引，避免全表回表扫描）。 */
    @Select("SELECT status, COUNT(*) AS count FROM process_instance "
            + "FORCE INDEX (idx_instance_tenant_status) "
            + "WHERE tenant_id='${@com.workflow.tenant.TenantContext@currentOrLegacy()}' "
            + "GROUP BY status")
    List<StatusCountRow> countByStatus();

    /** 方法说明：按租户精确统计存在待处理异常标志（has_pending_error=1）的流程实例数量。 */
    @Select("SELECT COUNT(*) FROM instance_flag f "
            + "INNER JOIN process_instance p ON p.id = f.instance_id "
            + "WHERE f.has_pending_error = 1 "
            + "AND p.tenant_id='${@com.workflow.tenant.TenantContext@currentOrLegacy()}'")
    long countAbnormalInstances();
}
