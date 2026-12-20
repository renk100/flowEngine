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
                "enabled", insertEntity.getEnabled(),
                "validFrom", insertEntity.getValidFrom(),
                "validTo", insertEntity.getValidFrom().plusHours(1)));
        assertTrue(insertSql.contains("tenant_id"), "insert 缺少 tenant_id 字段: " + insertSql);
    }

    /** 方法说明：获取指定 MappedStatement 的动态 SQL，规范化空白后返回。 */
    private String boundSql(String statementId, Map<String, Object> params) {
        MappedStatement ms = configuration.getMappedStatement(statementId);
        BoundSql bs = ms.getBoundSql(params);
        return bs.getSql().replaceAll("\\s+", " ").trim();
    }
}
