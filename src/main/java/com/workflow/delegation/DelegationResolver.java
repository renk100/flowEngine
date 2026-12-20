/** 模块说明：集中判定单跳委托是否可代办与独占拦截。 */
package com.workflow.delegation;

import com.workflow.common.enums.ActionType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Clock;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Optional;

/**
 * 委托规则解析器。
 *
 * <p>通过候选规则一次查询后精确匹配，且不递归查询，因此天然拒绝委托链和循环代理。
 * 当规则配置 {@code principalCanAct=false} 时，同步支持识别对原审批人的独占拦截。</p>
 */
public final class DelegationResolver {
    private static final Logger log = LoggerFactory.getLogger(DelegationResolver.class);
    private final DelegationRuleRepository repository;
    private final Clock clock;

    /** 方法说明：创建使用系统默认时区的解析器（与本地 DATETIME/前端 datetime-local 一致）。 */
    public DelegationResolver(DelegationRuleRepository repository) {
        this(repository, Clock.systemDefaultZone());
    }

    /** 方法说明：注入时钟，便于确定性测试规则有效期。 */
    public DelegationResolver(DelegationRuleRepository repository, Clock clock) {
        if (repository == null || clock == null) {
            throw new IllegalArgumentException("repository and clock are required");
        }
        this.repository = repository;
        this.clock = clock;
    }

    /** 方法说明：返回当前时钟（供控制面统一计算规则状态）。 */
    public Clock clock() {
        return clock;
    }

    /** 方法说明：在当前时钟下判定代理权限；拒绝自代理和任何递归代理。 */
    public boolean canAct(DelegationRequest request) {
        return resolveMatch(request).isPresent();
    }

    /** 方法说明：查找命中的单跳委托规则；自代理或未命中时返回 empty。 */
    public Optional<DelegationRule> resolveMatch(DelegationRequest request) {
        if (request.actorUserId() == request.principalUserId()) {
            return Optional.empty();
        }
        LocalDateTime now = LocalDateTime.now(clock);
        Optional<DelegationRule> matched = repository
                .findActiveByDelegate(request.tenantId(), request.actorUserId(), now)
                .stream()
                .filter(rule -> rule.matches(request, now))
                .findFirst();
        if (matched.isPresent()) {
            log.info("委托授权通过 tenantId={} actorUserId={} principalUserId={} ruleId={} action={}",
                    request.tenantId(), request.actorUserId(), request.principalUserId(),
                    matched.get().id(), request.action());
        } else {
            // 未命中委托规则可能是正常的白名单/管理员操作，仅记 DEBUG；真正的授权拒绝由调用方在拒收处打 WARN。
            log.debug("未命中有效委托规则 tenantId={} actorUserId={} principalUserId={} action={}",
                    request.tenantId(), request.actorUserId(), request.principalUserId(), request.action());
        }
        return matched;
    }

    /** 方法说明：检查原审批人当前是否被独占委托规则阻塞。 */
    public Optional<DelegationRule> findBlockingExclusiveRule(String tenantId, long principalUserId,
                                                              Long processDefinitionId, ActionType action) {
        LocalDateTime now = LocalDateTime.now(clock);
        return repository.findActiveByPrincipal(tenantId, principalUserId, now).stream()
                .filter(rule -> rule.blocksPrincipal(tenantId, principalUserId, processDefinitionId, action, now))
                .findFirst();
    }

    /** 方法说明：检查原审批人当前是否参与任意有效委托规则（用于非白名单委托人双方均可模式下仍可自办）。 */
    public boolean hasAnyActiveRuleAsPrincipal(String tenantId, long principalUserId,
                                               Long processDefinitionId, ActionType action) {
        LocalDateTime now = LocalDateTime.now(clock);
        return repository.findActiveByPrincipal(tenantId, principalUserId, now).stream()
                .anyMatch(rule -> rule.isActiveAt(now)
                        && tenantId.equals(rule.tenantId())
                        && rule.principalUserId() == principalUserId
                        && rule.scopeMatches(processDefinitionId, action));
    }

    /** 方法说明：查询某用户在当前租户下作为代理人正在生效的全部委托规则。 */
    public List<DelegationRule> findActiveRulesForDelegate(String tenantId, long delegateUserId) {
        LocalDateTime now = LocalDateTime.now(clock);
        return repository.findActiveByDelegate(tenantId, delegateUserId, now).stream()
                .filter(rule -> rule.isActiveAt(now) && tenantId.equals(rule.tenantId()))
                .toList();
    }

    /** 方法说明：查询某用户在当前租户下作为原审批人正在生效的独占委托规则。 */
    public List<DelegationRule> findActiveExclusiveRulesForPrincipal(String tenantId, long principalUserId) {
        LocalDateTime now = LocalDateTime.now(clock);
        return repository.findActiveByPrincipal(tenantId, principalUserId, now).stream()
                .filter(rule -> !rule.principalCanAct() && rule.isActiveAt(now) && tenantId.equals(rule.tenantId()))
                .toList();
    }

    /**
     * 方法说明：查询节点激活派发待办时应命中的最新有效委托规则（优先匹配具体流程定义且最新创建的规则）。
     * 仅考虑动作范围覆盖 APPROVE（或空列表=全部人工动作）的生效规则。
     */
    public Optional<DelegationRule> findActiveDispatchRule(String tenantId, long principalUserId,
                                                           Long processDefinitionId) {
        LocalDateTime now = LocalDateTime.now(clock);
        return repository.findActiveByPrincipal(tenantId, principalUserId, now).stream()
                .filter(rule -> rule.isActiveAt(now)
                        && tenantId.equals(rule.tenantId())
                        && rule.principalUserId() == principalUserId
                        && rule.scopeMatches(processDefinitionId, ActionType.APPROVE))
                .max(java.util.Comparator
                        .comparing((DelegationRule r) -> r.processDefinitionId() != null ? 1 : 0)
                        .thenComparing(r -> r.id() == null ? 0L : r.id()));
    }
}
