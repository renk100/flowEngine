/** 模块说明：验证企业委托规则的有效期、作用域、参数校验、互为委托与单跳安全边界。 */
package com.workflow.delegation;

import com.workflow.common.enums.ActionType;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DelegationResolverTest {
    private static final Clock CLOCK = Clock.fixed(Instant.parse("2026-12-20T10:00:00Z"), ZoneOffset.UTC);

    @Test
    /** 方法说明：同租户、有效期内且动作/流程范围匹配时，代理人可以代原审批人操作。 */
    void authorizesActiveRuleWithinTenantActionAndDefinitionScope() {
        DelegationRule rule = rule(1L, "tenant-a", 10L, 20L, 99L, List.of(ActionType.APPROVE), true,
                LocalDateTime.of(2026, 12, 20, 9, 0), LocalDateTime.of(2026, 12, 20, 11, 0));
        DelegationResolver resolver = new DelegationResolver(new FixedRepository(rule), CLOCK);

        assertTrue(resolver.canAct(new DelegationRequest("tenant-a", 20L, 10L, 99L, ActionType.APPROVE)));
        assertFalse(resolver.canAct(new DelegationRequest("tenant-b", 20L, 10L, 99L, ActionType.APPROVE)));
        assertFalse(resolver.canAct(new DelegationRequest("tenant-a", 20L, 10L, 100L, ActionType.APPROVE)));
        assertFalse(resolver.canAct(new DelegationRequest("tenant-a", 20L, 10L, 99L, ActionType.REJECT)));
    }

    @Test
    /** 方法说明：有效期边界（等于起止时间、长期无结束时间）放行；尚未生效或已过期均拒绝。 */
    void enforcesValidityWindowBoundaries() {
        LocalDateTime now = LocalDateTime.of(2026, 12, 20, 10, 0);

        // 恰好等于 validFrom / validTo 以及 validTo == null 均应生效
        DelegationRule atStart = rule(1L, "tenant-a", 10L, 20L, null, List.of(), true, now, now.plusMinutes(10));
        DelegationRule atEnd = rule(2L, "tenant-a", 11L, 20L, null, List.of(), true, now.minusMinutes(10), now);
        DelegationRule openEnded = rule(3L, "tenant-a", 12L, 20L, null, List.of(), true, now.minusDays(1), null);
        // 尚未生效与已过期均应拒绝
        DelegationRule futureRule = rule(4L, "tenant-a", 13L, 20L, null, List.of(), true, now.plusSeconds(1), null);
        DelegationRule expiredRule = rule(5L, "tenant-a", 14L, 20L, null, List.of(), true, now.minusDays(1), now.minusSeconds(1));

        DelegationResolver resolver = new DelegationResolver(
                new FixedRepository(atStart, atEnd, openEnded, futureRule, expiredRule), CLOCK);

        assertTrue(resolver.canAct(new DelegationRequest("tenant-a", 20L, 10L, 1L, ActionType.APPROVE)));
        assertTrue(resolver.canAct(new DelegationRequest("tenant-a", 20L, 11L, 2L, ActionType.REJECT)));
        assertTrue(resolver.canAct(new DelegationRequest("tenant-a", 20L, 12L, 3L, ActionType.TRANSFER)));
        assertFalse(resolver.canAct(new DelegationRequest("tenant-a", 20L, 13L, 1L, ActionType.APPROVE)));
        assertFalse(resolver.canAct(new DelegationRequest("tenant-a", 20L, 14L, 1L, ActionType.APPROVE)));
    }

    @Test
    /** 方法说明：禁用规则、过期规则、二次转委托链均必须拒绝。 */
    void rejectsExpiredDisabledAndDelegationChains() {
        DelegationRule expired = rule(1L, "tenant-a", 10L, 20L, null, List.of(), true,
                LocalDateTime.of(2026, 12, 20, 7, 0), LocalDateTime.of(2026, 12, 20, 9, 0));
        DelegationRule disabled = rule(2L, "tenant-a", 15L, 20L, null, List.of(), false,
                LocalDateTime.of(2026, 12, 20, 9, 0), LocalDateTime.of(2026, 12, 20, 12, 0));
        DelegationRule secondHop = rule(3L, "tenant-a", 20L, 30L, null, List.of(), true,
                LocalDateTime.of(2026, 12, 20, 9, 0), null);
        DelegationResolver resolver = new DelegationResolver(new FixedRepository(expired, disabled, secondHop), CLOCK);

        assertFalse(resolver.canAct(new DelegationRequest("tenant-a", 20L, 10L, 1L, ActionType.APPROVE)));
        assertFalse(resolver.canAct(new DelegationRequest("tenant-a", 20L, 15L, 1L, ActionType.APPROVE)));
        assertFalse(resolver.canAct(new DelegationRequest("tenant-a", 30L, 10L, 1L, ActionType.APPROVE)));
    }

    @Test
    /** 方法说明：互为委托（10->20 且 20->10）仅允许单跳代办，不产生自代理或循环越权。 */
    void mutualDelegationRemainsStrictlyOneHop() {
        LocalDateTime from = LocalDateTime.of(2026, 12, 20, 9, 0);
        DelegationRule aToB = rule(1L, "tenant-a", 10L, 20L, null, List.of(), true, from, null);
        DelegationRule bToA = rule(2L, "tenant-a", 20L, 10L, null, List.of(), true, from, null);
        DelegationResolver resolver = new DelegationResolver(new FixedRepository(aToB, bToA), CLOCK);

        assertTrue(resolver.canAct(new DelegationRequest("tenant-a", 20L, 10L, 1L, ActionType.APPROVE)));
        assertTrue(resolver.canAct(new DelegationRequest("tenant-a", 10L, 20L, 1L, ActionType.APPROVE)));
        assertFalse(resolver.canAct(new DelegationRequest("tenant-a", 10L, 10L, 1L, ActionType.APPROVE)));
        assertFalse(resolver.canAct(new DelegationRequest("tenant-a", 20L, 20L, 1L, ActionType.APPROVE)));
    }

    @Test
    /** 方法说明：规则、请求与解析器的非法参数必须快速失败。 */
    void validatesRuleRequestAndResolverArguments() {
        LocalDateTime from = LocalDateTime.of(2026, 12, 20, 9, 0);
        assertThrows(IllegalArgumentException.class,
                () -> rule(1L, "tenant-a", 10L, 10L, null, List.of(), true, from, null));
        assertThrows(IllegalArgumentException.class,
                () -> rule(1L, " ", 10L, 20L, null, List.of(), true, from, null));
        assertThrows(IllegalArgumentException.class,
                () -> rule(1L, "tenant-a", 0L, 20L, null, List.of(), true, from, null));
        assertThrows(IllegalArgumentException.class,
                () -> rule(1L, "tenant-a", 10L, -1L, null, List.of(), true, from, null));
        assertThrows(IllegalArgumentException.class,
                () -> rule(1L, "tenant-a", 10L, 20L, null, List.of(), true, from, from.minusMinutes(1)));
        assertThrows(IllegalArgumentException.class,
                () -> new DelegationRequest("", 20L, 10L, 1L, ActionType.APPROVE));
        assertThrows(IllegalArgumentException.class,
                () -> new DelegationRequest("tenant-a", 0L, 10L, 1L, ActionType.APPROVE));
        assertThrows(IllegalArgumentException.class,
                () -> new DelegationRequest("tenant-a", 20L, 10L, 1L, null));
        assertThrows(IllegalArgumentException.class, () -> new DelegationResolver(null, CLOCK));
        assertThrows(IllegalArgumentException.class, () -> new DelegationResolver(new FixedRepository(), null));
    }

    @Test
    /** 方法说明：通配流程定义（null）和空动作列表匹配任意定义与人工动作。 */
    void matchesWildcardDefinitionAndAllActionsWhenEmpty() {
        DelegationRule rule = rule(1L, "tenant-a", 10L, 20L, null, List.of(), true,
                LocalDateTime.of(2026, 12, 20, 9, 0), null);
        DelegationResolver resolver = new DelegationResolver(new FixedRepository(rule), CLOCK);

        assertTrue(resolver.canAct(new DelegationRequest("tenant-a", 20L, 10L, 123L, ActionType.APPROVE)));
        assertTrue(resolver.canAct(new DelegationRequest("tenant-a", 20L, 10L, 456L, ActionType.REJECT)));
        assertTrue(resolver.canAct(new DelegationRequest("tenant-a", 20L, 10L, null, ActionType.ADD_SIGN)));
    }

    @Test
    /** 方法说明：独占委托（principalCanAct=false）在生效范围内阻塞原审批人；双方均可模式不阻塞。 */
    void enforcesExclusiveDelegationAndResolvesMatchedRule() {
        LocalDateTime from = LocalDateTime.of(2026, 12, 20, 9, 0);
        LocalDateTime to = LocalDateTime.of(2026, 12, 20, 11, 0);
        DelegationRule exclusive = new DelegationRule(7L, "tenant-a", 10L, 20L, 99L,
                List.of(ActionType.APPROVE), true, from, to, false);
        DelegationRule both = new DelegationRule(8L, "tenant-a", 11L, 21L, null,
                List.of(), true, from, to, true);
        DelegationResolver resolver = new DelegationResolver(new FixedRepository(exclusive, both), CLOCK);

        assertTrue(resolver.findBlockingExclusiveRule("tenant-a", 10L, 99L, ActionType.APPROVE).isPresent());
        assertTrue(resolver.findBlockingExclusiveRule("tenant-a", 10L, 99L, ActionType.REJECT).isEmpty());
        assertTrue(resolver.findBlockingExclusiveRule("tenant-a", 10L, 100L, ActionType.APPROVE).isEmpty());
        assertTrue(resolver.findBlockingExclusiveRule("tenant-a", 11L, 99L, ActionType.APPROVE).isEmpty());
        assertTrue(resolver.hasAnyActiveRuleAsPrincipal("tenant-a", 11L, 99L, ActionType.APPROVE));
        assertTrue(resolver.resolveMatch(new DelegationRequest("tenant-a", 20L, 10L, 99L, ActionType.APPROVE))
                .map(r -> r.id() == 7L).orElse(false));
    }

    private static DelegationRule rule(long id, String tenantId, long principal, long delegate, Long definitionId,
                                       List<ActionType> actions, boolean enabled, LocalDateTime from, LocalDateTime to) {
        return new DelegationRule(id, tenantId, principal, delegate, definitionId, actions, enabled, from, to);
    }

    private record FixedRepository(List<DelegationRule> rules) implements DelegationRuleRepository {
        private FixedRepository(DelegationRule... rules) { this(List.of(rules)); }
        @Override public List<DelegationRule> findActiveByDelegate(String tenantId, long delegateUserId, LocalDateTime now) {
            return rules.stream().filter(rule -> rule.tenantId().equals(tenantId) && rule.delegateUserId() == delegateUserId).toList();
        }
        @Override public List<DelegationRule> findActiveByPrincipal(String tenantId, long principalUserId, LocalDateTime now) {
            return rules.stream().filter(rule -> rule.tenantId().equals(tenantId) && rule.principalUserId() == principalUserId).toList();
        }
        @Override public Optional<DelegationRule> findById(String tenantId, long ruleId) { return Optional.empty(); }
        @Override public void save(DelegationRule rule) { throw new UnsupportedOperationException(); }
        @Override public boolean disable(String tenantId, long ruleId) { return false; }
    }
}
