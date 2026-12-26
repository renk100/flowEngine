/** 模块说明：定义任务实例表的 MyBatis Mapper 契约，支持批量插入。 */
package com.workflow.persistence.mapper;

import com.workflow.persistence.entity.TaskInstanceEntity;
import com.workflow.changeset.TaskStatusChange;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

import java.util.List;

/**
 * 任务实例 Mapper，支持单条插入、批量插入和乐观锁更新。
 */
@Mapper
public interface TaskInstanceMapper {

    /** 方法说明：单条插入任务实例。 */
    @Insert("INSERT INTO task_instance(id, tenant_id, instance_id, process_def_id, node_id, assignee_id, status, version, "
            + "delegator_id, delegation_rule_id, delegation_peer_task_id, created_at) "
            + "VALUES(#{id}, (SELECT tenant_id FROM process_instance WHERE id=#{instanceId}), #{instanceId}, #{processDefId}, "
            + "#{nodeId}, #{assigneeId}, #{status}, #{version}, #{delegatorId}, #{delegationRuleId}, #{delegationPeerTaskId}, NOW())")
    /** 方法说明：插入单个审批任务实例。 */
    int insert(TaskInstanceEntity entity);

    /** 方法说明：批量插入任务实例，一条 SQL 写入多条记录。 */
    @Insert("<script>"
            + "INSERT INTO task_instance(id, tenant_id, instance_id, process_def_id, node_id, assignee_id, status, version, "
            + "delegator_id, delegation_rule_id, delegation_peer_task_id, created_at) VALUES "
            + "<foreach collection='list' item='item' separator=','>"
            + "(#{item.id}, (SELECT tenant_id FROM process_instance WHERE id=#{item.instanceId}), #{item.instanceId}, #{item.processDefId}, "
            + "#{item.nodeId}, #{item.assigneeId}, #{item.status}, #{item.version}, "
            + "#{item.delegatorId}, #{item.delegationRuleId}, #{item.delegationPeerTaskId}, NOW())"
            + "</foreach> ON DUPLICATE KEY UPDATE id=id"
            + "</script>")
    /** 方法说明：批量插入审批任务，供 WriteBuffer 高吞吐落库。 */
    int batchInsert(@Param("list") List<TaskInstanceEntity> entities);

    /** 方法说明：按任务 ID 查询路由信息（instance_id + node_id）。 */
    @Select("SELECT instance_id, node_id FROM task_instance WHERE id=#{taskId} AND tenant_id='${@com.workflow.tenant.TenantContext@currentOrLegacy()}'")
    /** 方法说明：按任务 ID 查询实例和节点路由信息。 */
    TaskInstanceEntity selectRouteInfoById(@Param("taskId") Long taskId);

    /** 方法说明：按实例查询仍活跃的 Token（Token 所在节点），供实例级命令路由兜底。 */
    @Select("SELECT token_id, current_node_key FROM execution_token"
            + " WHERE instance_id=#{instanceId} AND token_state IN ('ACTIVE','WAITING','JOINING')"
            + " ORDER BY token_id")
    List<ActiveNodeRow> selectActiveNodeRows(@Param("instanceId") Long instanceId);

    /** 活动节点行：tokenId 与 Token 当前节点 key。 */
    record ActiveNodeRow(long tokenId, String currentNodeKey) { }

    /** 方法说明：按任务 ID 查询单条任务，供控台任务详情与深链打开。 */
    @Select("SELECT * FROM task_instance WHERE id=#{taskId} AND tenant_id='${@com.workflow.tenant.TenantContext@currentOrLegacy()}'")
    TaskInstanceEntity selectById(@Param("taskId") Long taskId);

    /** 方法说明：按节点 ID 查询全部任务。 */
    @Select("SELECT * FROM task_instance WHERE node_id=#{nodeId} AND tenant_id='${@com.workflow.tenant.TenantContext@currentOrLegacy()}'")
    /** 方法说明：按节点查询任务，NodeState 恢复时还会二次过滤 instanceId。 */
    List<TaskInstanceEntity> selectByNodeId(@Param("nodeId") Long nodeId);

    /** 方法说明：按流程定义查询任务（主键 UNION ALL：常规分支直命中 idx_task_def_id/status_id；rolling 兼容分支扫描 process_def_id IS NULL 旧版本写入行）。 */
    @Select("<script>"
            + "SELECT * FROM ("
            + "(SELECT id, instance_id, process_def_id, node_id, assignee_id, status, version, delegator_id, delegation_rule_id, delegation_peer_task_id, created_at, finished_at "
            + "FROM task_instance "
            + "WHERE process_def_id = #{processDefId} AND tenant_id='${@com.workflow.tenant.TenantContext@currentOrLegacy()}' "
            + "<if test='assigneeId != null'>AND assignee_id = #{assigneeId} </if>"
            + "<if test='status != null'>AND status = #{status} </if>"
            + "<if test='beforeId != null'>AND id &lt; #{beforeId} </if>"
            + "ORDER BY id DESC LIMIT #{limit}) "
            + "UNION ALL "
            + "(SELECT t.id, t.instance_id, p.process_def_id, t.node_id, t.assignee_id, t.status, t.version, t.delegator_id, t.delegation_rule_id, t.delegation_peer_task_id, t.created_at, t.finished_at "
            + "FROM task_instance t "
            + "INNER JOIN process_instance p ON p.id = t.instance_id "
            + "WHERE t.process_def_id IS NULL AND p.process_def_id = #{processDefId} AND p.tenant_id='${@com.workflow.tenant.TenantContext@currentOrLegacy()}' "
            + "<if test='assigneeId != null'>AND t.assignee_id = #{assigneeId} </if>"
            + "<if test='status != null'>AND t.status = #{status} </if>"
            + "<if test='beforeId != null'>AND t.id &lt; #{beforeId} </if>"
            + "ORDER BY t.id DESC LIMIT #{limit})"
            + ") u ORDER BY u.id DESC LIMIT #{limit}"
            + "</script>")
    List<TaskInstanceEntity> selectByProcessDefId(@Param("processDefId") Long processDefId,
                                                  @Param("assigneeId") Long assigneeId,
                                                  @Param("status") Integer status,
                                                  @Param("beforeId") Long beforeId,
                                                  @Param("limit") int limit);

    /** 方法说明：按任务 ID 列表批量查询任务，供审计日志等视图批量反解处理人。 */
    @Select("<script>"
            + "SELECT id, instance_id, process_def_id, node_id, assignee_id, status, version, delegator_id, delegation_rule_id, delegation_peer_task_id, created_at, finished_at "
            + "FROM task_instance WHERE tenant_id='${@com.workflow.tenant.TenantContext@currentOrLegacy()}' AND id IN "
            + "<foreach collection='ids' item='id' open='(' separator=',' close=')'>#{id}</foreach>"
            + "</script>")
    List<TaskInstanceEntity> selectByIds(@Param("ids") List<Long> ids);

    /** 方法说明：按流程实例查询任务，供运行控台展示待办和历史任务。 */
    @Select("SELECT id, instance_id, process_def_id, node_id, assignee_id, status, version, delegator_id, delegation_rule_id, delegation_peer_task_id, created_at, finished_at "
            + "FROM task_instance WHERE instance_id=#{instanceId} AND tenant_id='${@com.workflow.tenant.TenantContext@currentOrLegacy()}' ORDER BY created_at, id")
    List<TaskInstanceEntity> selectByInstanceId(@Param("instanceId") Long instanceId);

    /** 方法说明：按处理人查询任务（我的待办/已办），status 为空则查全部。
     * ORDER BY id DESC：Snowflake ID 时间单调，等价"最新优先"且命中覆盖索引，LIMIT 时索引反向扫描提前终止。
     * FORCE INDEX 固定执行计划：MariaDB 对 assignee+status 组合会误选 index_merge + filesort（实测 25 万行排序 3.2s），
     * 强制走有序索引后为毫秒级；status 可选时用 (assignee_id, id) 保证 id 有序，status 指定时用 (assignee_id, status, id)。
     * beforeId 为键集游标（翻页）：id &lt; beforeId 稳定翻页，避免 OFFSET 深翻扫描。 */
    @Select("<script>"
            + "SELECT id, instance_id, process_def_id, node_id, assignee_id, status, version, delegator_id, delegation_rule_id, delegation_peer_task_id, created_at, finished_at "
            + "FROM task_instance "
            + "<choose>"
            + "<when test='status != null'>FORCE INDEX (idx_task_assignee_status_id)</when>"
            + "<otherwise>FORCE INDEX (idx_task_assignee_id)</otherwise>"
            + "</choose> "
            + "WHERE assignee_id=#{assigneeId} AND tenant_id='${@com.workflow.tenant.TenantContext@currentOrLegacy()}' "
            + "<if test='status != null'>AND status=#{status}</if> "
            + "<if test='beforeId != null'>AND id &lt; #{beforeId}</if> "
            + "ORDER BY id DESC LIMIT #{limit}"
            + "</script>")
    List<TaskInstanceEntity> selectByAssignee(@Param("assigneeId") Long assigneeId, @Param("status") Integer status,
                                              @Param("beforeId") Long beforeId, @Param("limit") int limit);

    /** 方法说明：查询全量任务，可按状态过滤（0 待办 / 非 0 已完成）；FORCE INDEX 走租户有序索引 + LIMIT 提前终止。 */
    @Select("<script>"
            + "SELECT id, instance_id, process_def_id, node_id, assignee_id, status, version, delegator_id, delegation_rule_id, delegation_peer_task_id, created_at, finished_at "
            + "FROM task_instance "
            + "<choose>"
            + "<when test='status != null'>FORCE INDEX (idx_task_tenant_status_id)</when>"
            + "<otherwise>FORCE INDEX (idx_task_tenant_id)</otherwise>"
            + "</choose> "
            + "WHERE tenant_id='${@com.workflow.tenant.TenantContext@currentOrLegacy()}' "
            + "<if test='status != null'>AND status=#{status} </if>"
            + "<if test='beforeId != null'>AND id &lt; #{beforeId} </if>"
            + "ORDER BY id DESC LIMIT #{limit}"
            + "</script>")
    List<TaskInstanceEntity> selectAll(@Param("status") Integer status,
                                       @Param("beforeId") Long beforeId, @Param("limit") int limit);

    /** 方法说明：乐观锁更新任务状态，version 不匹配时返回 0；重开为待办(status=0)时清空 finished_at。 */
    @Update("UPDATE task_instance SET status=#{status}, version=version+1, "
            + "finished_at=IF(#{status}=0, NULL, NOW()) WHERE id=#{id} AND version=#{expectedVersion}")
    /** 方法说明：按任务版本 CAS 更新状态，返回 0 表示并发冲突。 */
    int updateStatusIfVersionMatch(@Param("id") Long id, @Param("status") Integer status,
                                   @Param("expectedVersion") Long expectedVersion);

    /**
     * 方法说明：单条 SQL 批量乐观锁更新多个任务状态；返回实际更新行数。
     * 任一任务版本不匹配会被 WHERE 排除，调用方按 affected 行数是否等于请求数判定冲突并回滚整批。
     */
    @Update("<script>UPDATE task_instance SET "
            + "status = CASE id "
            + "<foreach collection='items' item='item'>WHEN #{item.taskId} THEN #{item.newStatus}</foreach>"
            + " ELSE status END, "
            + "version = version + 1, "
            + "finished_at = CASE id "
            + "<foreach collection='items' item='item'>WHEN #{item.taskId} THEN IF(#{item.newStatus} = 0, NULL, NOW())</foreach>"
            + " ELSE finished_at END "
            + "WHERE id IN "
            + "<foreach collection='items' item='item' open='(' separator=',' close=')'>#{item.taskId}</foreach>"
            + " AND ("
            + "<foreach collection='items' item='item' separator=' OR '>"
            + "(id = #{item.taskId} AND version = #{item.expectedVersion})"
            + "</foreach>"
            + ")</script>")
    int updateStatusesIfVersionMatch(@Param("items") List<TaskStatusChange> items);

    /** 方法说明：实例进入终态时批量失效剩余待办，避免终态实例残留可操作任务。 */
    @Update("UPDATE task_instance SET status=4, version=version+1, finished_at=NOW() "
            + "WHERE instance_id=#{instanceId} AND status=0")
    int voidPendingByInstance(@Param("instanceId") Long instanceId);

    /** 方法说明：审批节点终止时批量失效该节点尚未生效的任务。 */
    @Update("UPDATE task_instance SET status=4, version=version+1, finished_at=NOW() "
            + "WHERE node_id=#{nodeId} AND status=0")
    int voidPendingByNode(@Param("nodeId") Long nodeId);

    /** 方法说明：审批节点终止时失效该节点尚未生效的任务，但排除本批次刚激活的新任务（自环重新激活周期）。 */
    @Update("<script>UPDATE task_instance SET status=4, version=version+1, finished_at=NOW() "
            + "WHERE node_id=#{nodeId} AND status=0 "
            + "<if test='excludeIds != null and !excludeIds.isEmpty()'>AND id NOT IN "
            + "<foreach collection='excludeIds' item='id' open='(' separator=',' close=')'>#{id}</foreach></if></script>")
    int voidPendingByNodeExcluding(@Param("nodeId") Long nodeId, @Param("excludeIds") List<Long> excludeIds);

    /** 方法说明：批量作废多个节点的待办任务（每个节点排除其新激活任务），一条 SQL 更新全部节点。 */
    @Update("<script>UPDATE task_instance SET status=4, version=version+1, finished_at=NOW() WHERE status=0 AND ("
            + "<foreach collection='items' item='it' separator=' OR '>"
            + "(node_id = #{it.nodeId}"
            + "<if test='it.excludeIds != null and !it.excludeIds.isEmpty()'> AND id NOT IN "
            + "<foreach collection='it.excludeIds' item='eid' open='(' separator=',' close=')'>#{eid}</foreach></if>)"
            + "</foreach>)</script>")
    int batchVoidPendingByNodesExcluding(@Param("items") List<?> items);

    /** 批量更新在途任务互斥配对委托任务 ID 的值对象。 */
    record PeerLinkUpdate(Long instanceId, Long taskId, Long peerTaskId) { }

    /** 方法说明：更新已有在途任务的互斥配对委托任务 ID（基于实例表租户子查询，兼容后台无 ThreadLocal 刷盘线程）。 */
    @Update("UPDATE task_instance SET delegation_peer_task_id=#{peerTaskId} "
            + "WHERE id=#{taskId} AND tenant_id=(SELECT p.tenant_id FROM process_instance p WHERE p.id=task_instance.instance_id)")
    int updateDelegationPeerTaskId(@Param("taskId") Long taskId, @Param("peerTaskId") Long peerTaskId);

    /** 方法说明：批量更新在途任务的互斥配对委托任务 ID，消除异步刷盘逐条 IO 并保持实例租户一致性。 */
    @Update("<script>UPDATE task_instance SET delegation_peer_task_id = CASE id "
            + "<foreach collection='items' item='item'>WHEN #{item.taskId} THEN #{item.peerTaskId}</foreach>"
            + " ELSE delegation_peer_task_id END "
            + "WHERE id IN "
            + "<foreach collection='items' item='item' open='(' separator=',' close=')'>#{item.taskId}</foreach>"
            + " AND tenant_id=(SELECT p.tenant_id FROM process_instance p WHERE p.id=task_instance.instance_id)"
            + " AND ("
            + "<foreach collection='items' item='item' separator=' OR '>"
            + "(id=#{item.taskId}"
            + "<if test='item.instanceId != null'> AND instance_id=#{item.instanceId}</if>)"
            + "</foreach>"
            + ")</script>")
    int batchUpdateDelegationPeerTaskIds(@Param("items") List<PeerLinkUpdate> items);

    /** 方法说明：批量作废多个终态实例的剩余待办任务，一条 SQL 更新全部实例。 */
    @Update("<script>UPDATE task_instance SET status=4, version=version+1, finished_at=NOW() "
            + "WHERE status=0 AND instance_id IN "
            + "<foreach collection='instanceIds' item='iid' open='(' separator=',' close=')'>#{iid}</foreach></script>")
    int batchVoidPendingByInstances(@Param("instanceIds") List<Long> instanceIds);

    /** 任务按状态分组计数行。 */
    record StatusCountRow(Integer status, long count) { }

    /** 方法说明：按处理人查询已办任务（status IN 1,2,3,5），排除待办与系统作废噪音，支持键集翻页。 */
    @Select("<script>"
            + "SELECT id, instance_id, process_def_id, node_id, assignee_id, status, version, delegator_id, delegation_rule_id, delegation_peer_task_id, created_at, finished_at "
            + "FROM task_instance "
            + "WHERE tenant_id='${@com.workflow.tenant.TenantContext@currentOrLegacy()}' "
            + "AND assignee_id=#{assigneeId} "
            + "AND status IN (1, 2, 3, 5) "
            + "<if test='processDefId != null'>AND process_def_id=#{processDefId} </if>"
            + "<if test='beforeId != null'>AND id &lt; #{beforeId} </if>"
            + "ORDER BY id DESC LIMIT #{limit}"
            + "</script>")
    List<TaskInstanceEntity> selectHandledByAssignee(@Param("assigneeId") Long assigneeId,
                                                     @Param("processDefId") Long processDefId,
                                                     @Param("beforeId") Long beforeId,
                                                     @Param("limit") int limit);

    /** 方法说明：按租户精确统计各状态任务数量（强制命中覆盖索引，不受列表 LIMIT 截断）。 */
    @Select("SELECT status, COUNT(*) AS count FROM task_instance "
            + "FORCE INDEX (idx_task_tenant_status_id) "
            + "WHERE tenant_id='${@com.workflow.tenant.TenantContext@currentOrLegacy()}' "
            + "GROUP BY status")
    List<StatusCountRow> countByStatus();

    /** 方法说明：按租户与处理人精确统计当前待办任务总数（强制命中覆盖索引，零回表，不受列表 LIMIT 截断）。 */
    @Select("SELECT COUNT(*) FROM task_instance "
            + "FORCE INDEX (idx_task_tenant_assignee_status_delegator) "
            + "WHERE tenant_id='${@com.workflow.tenant.TenantContext@currentOrLegacy()}' "
            + "AND assignee_id=#{assigneeId} AND status=0")
    long countPendingByAssignee(@Param("assigneeId") Long assigneeId);

    /** 方法说明：按租户与处理人精确统计已落库代理待办数量（强制命中覆盖索引，delegator_id IS NOT NULL 走索引范围定位，零回表）。 */
    @Select("SELECT COUNT(*) FROM task_instance "
            + "FORCE INDEX (idx_task_tenant_assignee_status_delegator) "
            + "WHERE tenant_id='${@com.workflow.tenant.TenantContext@currentOrLegacy()}' "
            + "AND assignee_id=#{assigneeId} AND status=0 AND delegator_id IS NOT NULL")
    long countDelegatedPendingByAssignee(@Param("assigneeId") Long assigneeId);
}
