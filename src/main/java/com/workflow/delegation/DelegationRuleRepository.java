/** 模块说明：委托规则的持久化边界。 */
package com.workflow.delegation;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Optional;

/**
 * 租户显式的规则仓库接口。
 *
 * <p>读取接口按代理人和当前时间收窄候选集，剩余定义/动作作用域由领域层统一判断，确保不同实现
 * （MyBatis、测试内存库、未来 IAM 插件）具有一致语义。</p>
 */
public interface DelegationRuleRepository {
    List<DelegationRule> findActiveByDelegate(String tenantId, long delegateUserId, LocalDateTime now);
    Optional<DelegationRule> findById(String tenantId, long ruleId);
    void save(DelegationRule rule);
    boolean disable(String tenantId, long ruleId);
}
