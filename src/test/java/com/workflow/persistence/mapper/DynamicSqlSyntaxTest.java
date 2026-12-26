/** 模块说明：校验 Mapper 动态 SQL 拼接后的空白分隔，防止相邻条件黏连触发 SQL 语法错误。 */
package com.workflow.persistence.mapper;

import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.mapping.BoundSql;
import org.apache.ibatis.mapping.MappedStatement;
import org.apache.ibatis.session.Configuration;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DynamicSqlSyntaxTest {
    private static Configuration configuration;

    /** 方法说明：初始化 MyBatis Configuration 并加载 TaskInstanceMapper、ActivationIntentMapper 与 DelegationRuleMapper。 */
    @BeforeAll
    static void setUp() {
        configuration = new Configuration();
        configuration.addMapper(TaskInstanceMapper.class);
        configuration.addMapper(ActivationIntentMapper.class);
        configuration.addMapper(DelegationRuleMapper.class);
        configuration.addMapper(AuditLogMapper.class);
        configuration.addMapper(TaskReadStateMapper.class);
        configuration.addMapper(WorkflowInstanceMapper.class);
        configuration.addMapper(FormDefinitionMapper.class);
        configuration.addMapper(FormDataMapper.class);
        configuration.addMapper(DefinitionUpgradeJobMapper.class);
    }

    /** 方法说明：同时传入 status 与 beforeId 时，selectAll 不得拼出 ?AND。 */
    @Test
    void taskSelectAllWithStatusAndBeforeIdHasValidSpacing() {
        Map<String, Object> params = new HashMap<>();
        params.put("status", 0);
        params.put("beforeId", 409944189338386432L);
        params.put("limit", 50);

        String sql = boundSql(TaskInstanceMapper.class.getName() + ".selectAll", params);
        assertFalse(sql.contains("?AND"), "动态 SQL 存在缺空格黏连: " + sql);
        assertTrue(sql.contains("WHERE"), "应包含 WHERE 子句: " + sql);
        assertTrue(sql.contains("AND id < ?"), "应包含带空格的 AND id < ?: " + sql);
    }

    /** 方法说明：selectByAssignee 强制索引子句与 WHERE 之间必须有空格分隔。 */
    @Test
    void taskSelectByAssigneeHasValidSpacingAfterForceIndex() {
        Map<String, Object> params = new HashMap<>();
        params.put("assigneeId", 100L);
        params.put("status", 0);
        params.put("beforeId", 409944189338386432L);
        params.put("limit", 50);

        String sql = boundSql(TaskInstanceMapper.class.getName() + ".selectByAssignee", params);
        assertFalse(sql.contains(")WHERE"), "FORCE INDEX 与 WHERE 之间缺少空格: " + sql);
        assertFalse(sql.contains("?AND"), "动态 SQL 存在缺空格黏连: " + sql);
        assertTrue(sql.contains("WHERE"), "应包含 WHERE 子句: " + sql);
        assertTrue(sql.contains("AND id < ?"), "应包含带空格的 AND id < ?: " + sql);
    }

    /** 方法说明：同时传入 instanceId 与 status 时，selectByFilter 不得拼出 ?AND。 */
    @Test
    void activationIntentSelectByFilterHasValidSpacing() {
        Map<String, Object> params = new HashMap<>();
        params.put("instanceId", 100L);
        params.put("status", 4);
        params.put("limit", 50);

        String sql = boundSql(ActivationIntentMapper.class.getName() + ".selectByFilter", params);
        assertFalse(sql.contains("?AND"), "动态 SQL 存在缺空格黏连: " + sql);
        assertTrue(sql.contains("WHERE"), "应包含 WHERE 子句: " + sql);
        assertTrue(sql.contains("AND status=?"), "应包含带空格的 AND status=?: " + sql);
    }

    /** 方法说明：DelegationRuleMapper 必须带 @Mapper 注解且全部 SQL 均受 tenant_id 约束。 */
    @Test
    void delegationRuleMapperHasAnnotationAndTenantScopedSql() {
        assertTrue(DelegationRuleMapper.class.isAnnotationPresent(Mapper.class),
                "DelegationRuleMapper 必须标记 @Mapper 才能在 Spring Boot 中自动注册");

        Map<String, Object> activeParams = new HashMap<>();
        activeParams.put("tenantId", "tenant-a");
        activeParams.put("delegateUserId", 20L);
        activeParams.put("now", java.time.LocalDateTime.of(2026, 12, 20, 10, 0));
        String activeSql = boundSql(DelegationRuleMapper.class.getName() + ".selectActiveByDelegate", activeParams);
        assertTrue(activeSql.contains("tenant_id=?"), "selectActiveByDelegate 缺少 tenant_id 约束: " + activeSql);
        assertTrue(activeSql.contains("delegate_user_id=?"), "selectActiveByDelegate 缺少 delegate_user_id 约束: " + activeSql);

        Map<String, Object> idParams = new HashMap<>();
        idParams.put("tenantId", "tenant-a");
        idParams.put("id", 1L);
        String byIdSql = boundSql(DelegationRuleMapper.class.getName() + ".selectById", idParams);
        assertTrue(byIdSql.contains("tenant_id=?"), "selectById 缺少 tenant_id 约束: " + byIdSql);

        String disableSql = boundSql(DelegationRuleMapper.class.getName() + ".disable", idParams);
        assertTrue(disableSql.contains("tenant_id=?"), "disable 缺少 tenant_id 约束: " + disableSql);

        com.workflow.persistence.entity.DelegationRuleEntity insertEntity =
                new com.workflow.persistence.entity.DelegationRuleEntity();
        insertEntity.setId(1L);
        insertEntity.setTenantId("tenant-a");
        insertEntity.setPrincipalUserId(10L);
        insertEntity.setDelegateUserId(20L);
        insertEntity.setActions("APPROVE");
        insertEntity.setEnabled(true);
        insertEntity.setValidFrom(java.time.LocalDateTime.of(2026, 12, 20, 9, 0));
        String insertSql = boundSql(DelegationRuleMapper.class.getName() + ".insert", Map.of(
                "id", insertEntity.getId(),
                "tenantId", insertEntity.getTenantId(),
                "principalUserId", insertEntity.getPrincipalUserId(),
                "delegateUserId", insertEntity.getDelegateUserId(),
                "processDefId", 99L,
                "actions", insertEntity.getActions(),
                "principalCanAct", true,
                "enabled", insertEntity.getEnabled(),
                "validFrom", insertEntity.getValidFrom(),
                "validTo", insertEntity.getValidFrom().plusHours(1)));
        assertTrue(insertSql.contains("tenant_id"), "insert 缺少 tenant_id 字段: " + insertSql);
        assertTrue(insertSql.contains("principal_can_act"), "insert 缺少 principal_can_act 字段: " + insertSql);

        String byPrincipalSql = boundSql(DelegationRuleMapper.class.getName() + ".selectActiveByPrincipal", Map.of(
                "tenantId", "tenant-a",
                "principalUserId", 10L,
                "now", java.time.LocalDateTime.of(2026, 12, 20, 10, 0)));
        assertTrue(byPrincipalSql.contains("tenant_id=?"), "selectActiveByPrincipal 缺少 tenant_id 约束: " + byPrincipalSql);

        Map<String, Object> listParams = new HashMap<>();
        listParams.put("tenantId", "tenant-a");
        listParams.put("principalUserId", 10L);
        listParams.put("delegateUserId", 20L);
        listParams.put("processDefId", 99L);
        listParams.put("enabled", true);
        listParams.put("limit", 50);
        String listSql = boundSql(DelegationRuleMapper.class.getName() + ".selectList", listParams);
        assertFalse(listSql.contains("?AND"), "selectList 存在缺空格黏连: " + listSql);
        assertTrue(listSql.contains("tenant_id=?"), "selectList 缺少 tenant_id 约束: " + listSql);

        String enableSql = boundSql(DelegationRuleMapper.class.getName() + ".enable", idParams);
        assertTrue(enableSql.contains("tenant_id=?"), "enable 缺少 tenant_id 约束: " + enableSql);

        Map<String, Object> auditParams = new HashMap<>();
        auditParams.put("tenantId", "tenant-a");
        auditParams.put("delegatorId", 10L);
        auditParams.put("operatorId", 20L);
        auditParams.put("delegationRuleId", 1L);
        auditParams.put("limit", 50);
        String delegatedAuditSql = boundSql(AuditLogMapper.class.getName() + ".findDelegatedRecords", auditParams);
        assertFalse(delegatedAuditSql.contains("?AND"), "findDelegatedRecords 存在缺空格黏连: " + delegatedAuditSql);
        assertTrue(delegatedAuditSql.contains("p.tenant_id = ?"), "findDelegatedRecords 缺少 tenant_id 约束: " + delegatedAuditSql);
        assertTrue(delegatedAuditSql.contains("a.delegator_id IS NOT NULL"), "findDelegatedRecords 缺少委托筛选: " + delegatedAuditSql);

        String singlePeerSql = boundSql(TaskInstanceMapper.class.getName() + ".updateDelegationPeerTaskId", Map.of(
                "taskId", 10L,
                "peerTaskId", 20L));
        assertTrue(singlePeerSql.contains("process_instance"), "updateDelegationPeerTaskId 必须通过实例表校验租户: " + singlePeerSql);
        assertFalse(singlePeerSql.contains("?AND"), "updateDelegationPeerTaskId 存在缺空格黏连: " + singlePeerSql);

        Map<String, Object> batchPeerParams = new HashMap<>();
        batchPeerParams.put("items", java.util.List.of(
                new TaskInstanceMapper.PeerLinkUpdate(100L, 10L, 20L),
                new TaskInstanceMapper.PeerLinkUpdate(101L, 11L, 21L)));
        String batchPeerSql = boundSql(TaskInstanceMapper.class.getName() + ".batchUpdateDelegationPeerTaskIds", batchPeerParams);
        assertTrue(batchPeerSql.contains("CASE id"), "batchUpdateDelegationPeerTaskIds 应为单条 CASE WHEN 批量 SQL: " + batchPeerSql);
        assertTrue(batchPeerSql.contains("process_instance"), "batchUpdateDelegationPeerTaskIds 必须通过实例表校验租户: " + batchPeerSql);
        assertFalse(batchPeerSql.contains("?AND"), "batchUpdateDelegationPeerTaskIds 存在缺空格黏连: " + batchPeerSql);
        assertFalse(batchPeerSql.contains(")AND"), "batchUpdateDelegationPeerTaskIds 存在缺空格黏连: " + batchPeerSql);
    }

    /** 方法说明：B1 个人工作台新增 Mapper（TaskReadStateMapper、已办查询、我发起的实例查询）必须标注 @Mapper 且携带 tenant_id 与合法空白。 */
    @Test
    void portalMappersHaveAnnotationTenantScopeAndValidSpacing() {
        assertTrue(TaskReadStateMapper.class.isAnnotationPresent(Mapper.class),
                "TaskReadStateMapper 必须标记 @Mapper");

        String markSql = boundSql(TaskReadStateMapper.class.getName() + ".markRead", Map.of(
                "tenantId", "tenant-a", "userId", 88L, "taskId", 1001L));
        assertTrue(markSql.contains("task_read_state"), "markRead 应写入 task_read_state: " + markSql);
        assertTrue(markSql.contains("ON DUPLICATE KEY UPDATE"), "markRead 应幂等写入: " + markSql);

        String batchMarkSql = boundSql(TaskReadStateMapper.class.getName() + ".batchMarkRead", Map.of(
                "tenantId", "tenant-a", "userId", 88L, "taskIds", java.util.List.of(1001L, 1002L)));
        assertTrue(batchMarkSql.contains("ON DUPLICATE KEY UPDATE"), "batchMarkRead 应幂等批量写入: " + batchMarkSql);

        String selectReadSql = boundSql(TaskReadStateMapper.class.getName() + ".selectReadStates", Map.of(
                "tenantId", "tenant-a", "userId", 88L, "taskIds", java.util.List.of(1001L, 1002L)));
        assertTrue(selectReadSql.contains("tenant_id = ?"), "selectReadStates 缺少 tenant_id 约束: " + selectReadSql);
        assertFalse(selectReadSql.contains("?AND"), "selectReadStates 存在缺空格黏连: " + selectReadSql);

        Map<String, Object> handledParams = new HashMap<>();
        handledParams.put("assigneeId", 88L);
        handledParams.put("processDefId", 10L);
        handledParams.put("beforeId", 9999L);
        handledParams.put("limit", 50);
        String handledSql = boundSql(TaskInstanceMapper.class.getName() + ".selectHandledByAssignee", handledParams);
        assertTrue(handledSql.contains("tenant_id="), "selectHandledByAssignee 缺少 tenant_id 约束: " + handledSql);
        assertTrue(handledSql.contains("status IN (1, 2, 3, 5)"), "selectHandledByAssignee 应只查已办状态: " + handledSql);
        assertFalse(handledSql.contains("?AND"), "selectHandledByAssignee 存在缺空格黏连: " + handledSql);

        Map<String, Object> auditHandledParams = new HashMap<>();
        auditHandledParams.put("tenantId", "tenant-a");
        auditHandledParams.put("operatorId", 88L);
        auditHandledParams.put("beforeTaskId", 9999L);
        auditHandledParams.put("limit", 50);
        String auditHandledSql = boundSql(AuditLogMapper.class.getName() + ".findHandledTaskIdsByOperator", auditHandledParams);
        assertTrue(auditHandledSql.contains("p.tenant_id = ?"), "findHandledTaskIdsByOperator 缺少 tenant_id 约束: " + auditHandledSql);
        assertFalse(auditHandledSql.contains("?AND"), "findHandledTaskIdsByOperator 存在缺空格黏连: " + auditHandledSql);

        Map<String, Object> startedByParams = new HashMap<>();
        startedByParams.put("startedBy", 88L);
        startedByParams.put("status", 0);
        startedByParams.put("beforeId", 9999L);
        startedByParams.put("limit", 50);
        String startedBySql = boundSql(WorkflowInstanceMapper.class.getName() + ".findInstancesByStartedBy", startedByParams);
        assertTrue(startedBySql.contains("FORCE INDEX (idx_instance_tenant_starter_status_id)"), "findInstancesByStartedBy 应命中状态覆盖索引: " + startedBySql);
        assertTrue(startedBySql.contains("tenant_id ="), "findInstancesByStartedBy 缺少 tenant_id 约束: " + startedBySql);
        assertTrue(startedBySql.contains("AND status = ?"), "findInstancesByStartedBy 缺少带空格 status 条件: " + startedBySql);
        assertTrue(startedBySql.contains("AND id < ?"), "findInstancesByStartedBy 缺少带空格 beforeId 条件: " + startedBySql);
        assertFalse(startedBySql.contains(")WHERE"), "findInstancesByStartedBy FORCE INDEX 与 WHERE 之间缺空格: " + startedBySql);
        assertFalse(startedBySql.contains("?AND"), "findInstancesByStartedBy 存在缺空格黏连: " + startedBySql);

        String countStartedSql = boundSql(WorkflowInstanceMapper.class.getName() + ".countByStartedByAndStatus",
                Map.of("startedBy", 88L, "status", 0));
        assertTrue(countStartedSql.contains("FORCE INDEX (idx_instance_tenant_starter_status_id)"), "countByStartedByAndStatus 应命中覆盖索引: " + countStartedSql);
        assertFalse(countStartedSql.contains(")WHERE"), "countByStartedByAndStatus FORCE INDEX 与 WHERE 之间缺空格: " + countStartedSql);
        assertFalse(countStartedSql.contains("?AND"), "countByStartedByAndStatus 存在缺空格黏连: " + countStartedSql);

        String countPendingSql = boundSql(TaskInstanceMapper.class.getName() + ".countPendingByAssignee", Map.of("assigneeId", 88L));
        assertTrue(countPendingSql.contains("FORCE INDEX (idx_task_tenant_assignee_status_delegator)"), countPendingSql);
        String countDelegatedSql = boundSql(TaskInstanceMapper.class.getName() + ".countDelegatedPendingByAssignee", Map.of("assigneeId", 88L));
        assertTrue(countDelegatedSql.contains("FORCE INDEX (idx_task_tenant_assignee_status_delegator)"), countDelegatedSql);
        String countReadSql = boundSql(TaskReadStateMapper.class.getName() + ".countReadPendingByUser",
                Map.of("tenantId", "tenant-a", "userId", 88L));
        assertTrue(countReadSql.contains("STRAIGHT_JOIN"), countReadSql);
    }

    /** 方法说明：B3 表单定义与温层修订 Mapper 必须标记 @Mapper 且携带 tenant_id 与合法空白。 */
    @Test
    void formMappersHaveAnnotationTenantScopeAndValidSpacing() {
        assertTrue(FormDefinitionMapper.class.isAnnotationPresent(Mapper.class));
        assertTrue(FormDataMapper.class.isAnnotationPresent(Mapper.class));

        String defByKeySql = boundSql(FormDefinitionMapper.class.getName() + ".selectByKeyAndVersion", Map.of(
                "tenantId", "tenant-a", "formKey", "expense", "version", 1));
        assertTrue(defByKeySql.contains("tenant_id = ?"), "selectByKeyAndVersion 缺少 tenant_id: " + defByKeySql);

        String headSql = boundSql(FormDataMapper.class.getName() + ".selectHead", Map.of(
                "tenantId", "tenant-a", "instanceId", 100L));
        assertTrue(headSql.contains("tenant_id = ?"), "selectHead 缺少 tenant_id: " + headSql);

        String commitSql = boundSql(FormDataMapper.class.getName() + ".batchCommitRevisions", Map.of(
                "revisionIds", java.util.List.of(1L, 2L)));
        assertTrue(commitSql.contains("COMMITTED"), commitSql);

        com.workflow.persistence.entity.FormDataHeadEntity h =
                new com.workflow.persistence.entity.FormDataHeadEntity(100L, "tenant-a", "expense", 1, 200L, 10L);
        String upsertHeadSql = boundSql(FormDataMapper.class.getName() + ".batchUpsertHeads", Map.of(
                "heads", java.util.List.of(h)));
        assertTrue(upsertHeadSql.contains("ON DUPLICATE KEY UPDATE"), upsertHeadSql);
        assertTrue(upsertHeadSql.contains("updated_lsn"), upsertHeadSql);

        String delOrphanSql = boundSql(FormDataMapper.class.getName() + ".deleteOrphanStagedRevisions", Map.of(
                "revisionIds", java.util.List.of(1L, 2L)));
        assertTrue(delOrphanSql.contains("NOT EXISTS"), "deleteOrphanStagedRevisions 必须排除被 head 引用的行: " + delOrphanSql);
        assertFalse(delOrphanSql.contains(")AND"), "deleteOrphanStagedRevisions 存在缺空格黏连: " + delOrphanSql);

        String claimStaleSql = boundSql(FormDataMapper.class.getName() + ".claimStaleStagedRevisions", Map.of(
                "createdBefore", java.time.LocalDateTime.now().minusMinutes(30),
                "leaseExpiredBefore", java.time.LocalDateTime.now().minusMinutes(5),
                "claimNow", java.time.LocalDateTime.now(),
                "limit", 50));
        assertFalse(claimStaleSql.contains("&lt;"), "claimStaleStagedRevisions 不得包含未转义的 &lt;: " + claimStaleSql);
        assertTrue(claimStaleSql.contains("created_at < ?"), "claimStaleStagedRevisions 应使用 < 比较: " + claimStaleSql);
    }

    /** 方法说明：校验 DefinitionUpgradeJobMapper 的 @Mapper 注解、tenant_id 隔离与动态 batchRebindDefinitions SQL。 */
    @Test
    void definitionUpgradeJobMapperAndRebindSqlAreValidAndTenantScoped() {
        assertTrue(DefinitionUpgradeJobMapper.class.isAnnotationPresent(Mapper.class),
                "DefinitionUpgradeJobMapper 必须标记 @Mapper");
        String findSql = boundSql(DefinitionUpgradeJobMapper.class.getName() + ".findByJobKey",
                Map.of("tenantId", "tenant-a", "jobKey", "job-1"));
        assertTrue(findSql.contains("tenant_id = ?"), "findByJobKey 缺少 tenant_id 约束: " + findSql);
        String claimSql = boundSql(DefinitionUpgradeJobMapper.class.getName() + ".claimOrReclaimExpiredLease",
                Map.of("tenantId", "tenant-a", "id", 1L,
                        "claimNow", java.time.LocalDateTime.now(),
                        "expiredBefore", java.time.LocalDateTime.now().minusMinutes(5)));
        assertTrue(claimSql.contains("tenant_id = ?"), "claimOrReclaimExpiredLease 缺少 tenant_id 约束: " + claimSql);
        assertTrue(claimSql.contains("claimed_at < ?"), "claimOrReclaimExpiredLease 缺少过期租约回收: " + claimSql);

        String rebindSql = boundSql(WorkflowInstanceMapper.class.getName() + ".batchRebindDefinitions",
                Map.of("items", java.util.List.of(
                        new WorkflowInstanceMapper.RebindRow(100L, 200L, 2, "[\"complianceCode\"]"))));
        assertTrue(rebindSql.contains("pending_backfill_vars"), "batchRebindDefinitions 缺少 pending_backfill_vars: " + rebindSql);
        assertTrue(rebindSql.contains("tenant_id="), "batchRebindDefinitions 缺少 tenant_id 隔离: " + rebindSql);
        assertFalse(rebindSql.contains("?AND"), "batchRebindDefinitions 存在缺空格黏连: " + rebindSql);
    }

    /** 方法说明：获取指定 MappedStatement 的动态 SQL，规范化空白后返回。 */
    private String boundSql(String statementId, Map<String, Object> params) {
        MappedStatement ms = configuration.getMappedStatement(statementId);
        BoundSql bs = ms.getBoundSql(params);
        return bs.getSql().replaceAll("\\s+", " ").trim();
    }
}
