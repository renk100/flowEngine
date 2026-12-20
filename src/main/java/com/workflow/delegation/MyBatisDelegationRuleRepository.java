/** 模块说明：将委托领域模型映射到 MyBatis 持久化。 */
package com.workflow.delegation;

import com.workflow.common.enums.ActionType;
import com.workflow.persistence.entity.DelegationRuleEntity;
import com.workflow.persistence.mapper.DelegationRuleMapper;
import org.springframework.stereotype.Repository;

import java.time.LocalDateTime;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.stream.Collectors;

/** MyBatis 实现；枚举编码在此集中处理，未知数据库枚举会显式失败而不会扩大授权。 */
@Repository
public class MyBatisDelegationRuleRepository implements DelegationRuleRepository {
    private final DelegationRuleMapper mapper;

    public MyBatisDelegationRuleRepository(DelegationRuleMapper mapper) {
        this.mapper = mapper;
    }

    @Override
    public List<DelegationRule> findActiveByDelegate(String tenantId, long delegateUserId, LocalDateTime now) {
        return mapper.selectActiveByDelegate(tenantId, delegateUserId, now).stream().map(this::toDomain).toList();
    }

    @Override
    public List<DelegationRule> findActiveByPrincipal(String tenantId, long principalUserId, LocalDateTime now) {
        return mapper.selectActiveByPrincipal(tenantId, principalUserId, now).stream().map(this::toDomain).toList();
    }

    @Override
    public Optional<DelegationRule> findById(String tenantId, long ruleId) {
        return mapper.selectById(tenantId, ruleId).map(this::toDomain);
    }

    @Override
    public List<DelegationRule> list(String tenantId, Long principalUserId, Long delegateUserId,
                                     Long processDefinitionId, Boolean enabled, int limit) {
        int safeLimit = Math.max(1, Math.min(limit, 500));
        return mapper.selectList(tenantId, principalUserId, delegateUserId, processDefinitionId, enabled, safeLimit)
                .stream().map(this::toDomain).toList();
    }

    @Override
    public void save(DelegationRule rule) {
        if (rule.id() == null) {
            throw new IllegalArgumentException("delegation rule id is required");
        }
        mapper.insert(toEntity(rule));
    }

    @Override
    public boolean disable(String tenantId, long ruleId) {
        return mapper.disable(tenantId, ruleId) == 1;
    }

    @Override
    public boolean enable(String tenantId, long ruleId) {
        return mapper.enable(tenantId, ruleId) == 1;
    }

    private DelegationRule toDomain(DelegationRuleEntity entity) {
        List<ActionType> actions = entity.getActions() == null || entity.getActions().isBlank() ? List.of()
                : Arrays.stream(entity.getActions().split(","))
                        .map(String::trim)
                        .filter(token -> !token.isEmpty())
                        .map(ActionType::valueOf)
                        .toList();
        boolean principalCanAct = entity.getPrincipalCanAct() == null || Boolean.TRUE.equals(entity.getPrincipalCanAct());
        return new DelegationRule(entity.getId(), entity.getTenantId(), entity.getPrincipalUserId(),
                entity.getDelegateUserId(), entity.getProcessDefId(), actions,
                Boolean.TRUE.equals(entity.getEnabled()), entity.getValidFrom(), entity.getValidTo(), principalCanAct);
    }

    private DelegationRuleEntity toEntity(DelegationRule rule) {
        DelegationRuleEntity entity = new DelegationRuleEntity();
        entity.setId(rule.id());
        entity.setTenantId(rule.tenantId());
        entity.setPrincipalUserId(rule.principalUserId());
        entity.setDelegateUserId(rule.delegateUserId());
        entity.setProcessDefId(rule.processDefinitionId());
        entity.setActions(rule.actions().stream().map(Enum::name).collect(Collectors.joining(",")));
        entity.setPrincipalCanAct(rule.principalCanAct());
        entity.setEnabled(rule.enabled());
        entity.setValidFrom(rule.validFrom());
        entity.setValidTo(rule.validTo());
        return entity;
    }
}
