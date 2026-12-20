/** 模块说明：定义一条可审计的单跳委托规则。 */
package com.workflow.delegation;

import com.workflow.common.enums.ActionType;

import java.time.LocalDateTime;
import java.util.List;

/**
 * 企业委托规则。
 *
 * <p>actions 为空代表所有人工动作；definitionId 为空代表所有流程定义。规则永远只允许
 * principal -> delegate 一跳，解析器不会把 delegate 再作为 principal 继续查找。</p>
 */
public record DelegationRule(Long id, String tenantId, long principalUserId, long delegateUserId,
                             Long processDefinitionId, List<ActionType> actions, boolean enabled,
                             LocalDateTime validFrom, LocalDateTime validTo) {
    public DelegationRule {
        if (tenantId == null || tenantId.isBlank() || principalUserId <= 0 || delegateUserId <= 0
                || principalUserId == delegateUserId || validFrom == null
                || validTo != null && validTo.isBefore(validFrom)) {
            throw new IllegalArgumentException("invalid delegation rule");
        }
        actions = List.copyOf(actions == null ? List.of() : actions);
    }

    /** 方法说明：判断规则是否覆盖给定定义、动作和时间点。 */
    public boolean matches(DelegationRequest request, LocalDateTime now) {
        return enabled && tenantId.equals(request.tenantId()) && delegateUserId == request.actorUserId()
                && principalUserId == request.principalUserId() && !now.isBefore(validFrom)
                && (validTo == null || !now.isAfter(validTo))
                && (processDefinitionId == null || processDefinitionId.equals(request.processDefinitionId()))
                && (actions.isEmpty() || actions.contains(request.action()));
    }
}
