/** 模块说明：验证 MyBatisDelegationRuleRepository 的实体映射、租户透传与异常枚举 fail-closed 行为。 */
package com.workflow.delegation;

import com.workflow.common.enums.ActionType;
import com.workflow.persistence.entity.DelegationRuleEntity;
import com.workflow.persistence.mapper.DelegationRuleMapper;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class MyBatisDelegationRuleRepositoryTest {

    @Test
    /** 方法说明：save 要求主键 ID 非空，并将领域字段和动作列表正确编码到实体。 */
    void savesRuleAndEncodesActions() {
        DelegationRuleMapper mapper = mock(DelegationRuleMapper.class);
        MyBatisDelegationRuleRepository repo = new MyBatisDelegationRuleRepository(mapper);
        LocalDateTime from = LocalDateTime.of(2026, 12, 20, 9, 0);
        LocalDateTime to = LocalDateTime.of(2026, 12, 21, 9, 0);

        DelegationRule missingId = new DelegationRule(null, "tenant-a", 10L, 20L, 99L,
                List.of(ActionType.APPROVE), true, from, to);
        assertThrows(IllegalArgumentException.class, () -> repo.save(missingId));

        DelegationRule valid = new DelegationRule(1001L, "tenant-a", 10L, 20L, 99L,
                List.of(ActionType.APPROVE, ActionType.REJECT), true, from, to);
        repo.save(valid);

        ArgumentCaptor<DelegationRuleEntity> captor = ArgumentCaptor.forClass(DelegationRuleEntity.class);
        verify(mapper).insert(captor.capture());
        DelegationRuleEntity saved = captor.getValue();
        assertEquals(1001L, saved.getId());
        assertEquals("tenant-a", saved.getTenantId());
        assertEquals(10L, saved.getPrincipalUserId());
        assertEquals(20L, saved.getDelegateUserId());
        assertEquals(99L, saved.getProcessDefId());
        assertEquals("APPROVE,REJECT", saved.getActions());
        assertTrue(saved.getEnabled());
        assertEquals(from, saved.getValidFrom());
        assertEquals(to, saved.getValidTo());
    }

    @Test
    /** 方法说明：save 允许空动作列表（编码为空字符串表示全部人工动作）。 */
    void savesWildcardActionsAsEmptyString() {
        DelegationRuleMapper mapper = mock(DelegationRuleMapper.class);
        MyBatisDelegationRuleRepository repo = new MyBatisDelegationRuleRepository(mapper);
        LocalDateTime from = LocalDateTime.of(2026, 12, 20, 9, 0);

        repo.save(new DelegationRule(1002L, "tenant-a", 10L, 20L, null, List.of(), true, from, null));

        ArgumentCaptor<DelegationRuleEntity> captor = ArgumentCaptor.forClass(DelegationRuleEntity.class);
        verify(mapper).insert(captor.capture());
        assertEquals("", captor.getValue().getActions());
    }

    @Test
    /** 方法说明：查询时正确透传 tenantId，兼容空动作与逗号空白，遇到未知枚举时显式失败。 */
    void readsAndDecodesActionsFailClosed() {
        DelegationRuleMapper mapper = mock(DelegationRuleMapper.class);
        MyBatisDelegationRuleRepository repo = new MyBatisDelegationRuleRepository(mapper);
        LocalDateTime now = LocalDateTime.of(2026, 12, 20, 10, 0);

        DelegationRuleEntity spaced = entity(1L, "tenant-a", " APPROVE , TRANSFER ", now.minusHours(1));
        DelegationRuleEntity wildcard = entity(2L, "tenant-a", "", now.minusHours(1));
        when(mapper.selectActiveByDelegate("tenant-a", 20L, now)).thenReturn(List.of(spaced, wildcard));

        List<DelegationRule> active = repo.findActiveByDelegate("tenant-a", 20L, now);
        assertEquals(2, active.size());
        assertEquals(List.of(ActionType.APPROVE, ActionType.TRANSFER), active.get(0).actions());
        assertTrue(active.get(1).actions().isEmpty());

        DelegationRuleEntity badEnum = entity(3L, "tenant-a", "APPROVE,UNKNOWN_ACTION", now.minusHours(1));
        when(mapper.selectById("tenant-a", 3L)).thenReturn(Optional.of(badEnum));
        assertThrows(IllegalArgumentException.class, () -> repo.findById("tenant-a", 3L));
    }

    @Test
    /** 方法说明：disable 按受影响行数判断成功与否，防止跨租户或重复禁用误报成功。 */
    void disableReturnsTrueOnlyWhenOneRowUpdated() {
        DelegationRuleMapper mapper = mock(DelegationRuleMapper.class);
        MyBatisDelegationRuleRepository repo = new MyBatisDelegationRuleRepository(mapper);

        when(mapper.disable("tenant-a", 10L)).thenReturn(1);
        when(mapper.disable("tenant-b", 10L)).thenReturn(0);

        assertTrue(repo.disable("tenant-a", 10L));
        assertFalse(repo.disable("tenant-b", 10L));
    }

    @Test
    /** 方法说明：正确映射 principalCanAct（null 兼容为 true）并支持按委托人查询、列表与重新启用。 */
    void mapsPrincipalCanActAndSupportsListAndEnable() {
        DelegationRuleMapper mapper = mock(DelegationRuleMapper.class);
        MyBatisDelegationRuleRepository repo = new MyBatisDelegationRuleRepository(mapper);
        LocalDateTime now = LocalDateTime.of(2026, 12, 20, 10, 0);

        DelegationRuleEntity exclusive = entity(5L, "tenant-a", "APPROVE", now.minusHours(1));
        exclusive.setPrincipalCanAct(false);
        DelegationRuleEntity legacyNull = entity(6L, "tenant-a", "", now.minusHours(1));
        legacyNull.setPrincipalCanAct(null);

        when(mapper.selectActiveByPrincipal("tenant-a", 10L, now)).thenReturn(List.of(exclusive, legacyNull));
        List<DelegationRule> byPrincipal = repo.findActiveByPrincipal("tenant-a", 10L, now);
        assertFalse(byPrincipal.get(0).principalCanAct());
        assertTrue(byPrincipal.get(1).principalCanAct());

        when(mapper.selectList("tenant-a", 10L, null, null, true, 50)).thenReturn(List.of(exclusive));
        assertEquals(1, repo.list("tenant-a", 10L, null, null, true, 50).size());

        when(mapper.enable("tenant-a", 5L)).thenReturn(1);
        assertTrue(repo.enable("tenant-a", 5L));
    }

    private static DelegationRuleEntity entity(long id, String tenantId, String actions, LocalDateTime from) {
        DelegationRuleEntity e = new DelegationRuleEntity();
        e.setId(id);
        e.setTenantId(tenantId);
        e.setPrincipalUserId(10L);
        e.setDelegateUserId(20L);
        e.setActions(actions);
        e.setEnabled(true);
        e.setValidFrom(from);
        return e;
    }
}
