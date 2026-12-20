/** 模块说明：集中判定单跳委托是否可代办。 */
package com.workflow.delegation;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Clock;
import java.time.LocalDateTime;

/**
 * 委托规则解析器。
 *
 * <p>直接审批人不需要经过本类；本类仅用于 actor 与 principal 不同的情况。通过候选规则一次查询后
 * 精确匹配，且不递归查询，因此天然拒绝委托链和循环代理。</p>
 */
public final class DelegationResolver {
    private static final Logger log = LoggerFactory.getLogger(DelegationResolver.class);
    private final DelegationRuleRepository repository;
    private final Clock clock;

    /** 方法说明：创建使用系统时钟的解析器。 */
    public DelegationResolver(DelegationRuleRepository repository) {
        this(repository, Clock.systemUTC());
    }

    /** 方法说明：注入时钟，便于确定性测试规则有效期。 */
    public DelegationResolver(DelegationRuleRepository repository, Clock clock) {
        if (repository == null || clock == null) {
            throw new IllegalArgumentException("repository and clock are required");
        }
        this.repository = repository;
        this.clock = clock;
    }

    /** 方法说明：在当前时钟下判定代理权限；拒绝自代理和任何递归代理。 */
    public boolean canAct(DelegationRequest request) {
        if (request.actorUserId() == request.principalUserId()) {
            return false;
        }
        LocalDateTime now = LocalDateTime.now(clock);
        boolean granted = repository.findActiveByDelegate(request.tenantId(), request.actorUserId(), now).stream()
                .anyMatch(rule -> rule.matches(request, now));
        if (granted) {
            log.info("委托授权通过 tenantId={} actorUserId={} principalUserId={} action={}",
                    request.tenantId(), request.actorUserId(), request.principalUserId(), request.action());
        } else {
            log.warn("委托授权拒绝 tenantId={} actorUserId={} principalUserId={} action={}",
                    request.tenantId(), request.actorUserId(), request.principalUserId(), request.action());
        }
        return granted;
    }
}
