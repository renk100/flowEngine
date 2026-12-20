/** 模块说明：定义一条可审计的单跳委托规则。 */
package com.workflow.delegation;

import com.workflow.common.enums.ActionType;

import java.time.LocalDateTime;
import java.util.List;

/**
 * 企业委托规则。
 *
 * <p>actions 为空代表所有人工动作；definitionId 为空代表所有流程定义。
 * {@code principalCanAct=true} 表示委托生效期间双方均可处理；{@code false} 表示独占委托，原审批人不可操作。
 * 规则永远只允许 principal -> delegate 一跳，解析器不会把 delegate 再作为 principal 继续查找。</p>
 */
public record DelegationRule(Long id, String tenantId, long principalUserId, long delegateUserId,
                             Long processDefinitionId, List<ActionType> actions, boolean enabled,
                             LocalDateTime validFrom, LocalDateTime validTo, boolean principalCanAct) {
    /** 兼容旧 9 参构造：默认委托期间原审批人与代理人双方均可处理。 */
    public DelegationRule(Long id, String tenantId, long principalUserId, long delegateUserId,
                          Long processDefinitionId, List<ActionType> actions, boolean enabled,
                          LocalDateTime validFrom, LocalDateTime validTo) {
        this(id, tenantId, principalUserId, delegateUserId, processDefinitionId, actions, enabled,
                validFrom, validTo, true);
    }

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
        return isActiveAt(now) && tenantId.equals(request.tenantId()) && delegateUserId == request.actorUserId()
                && principalUserId == request.principalUserId()
                && scopeMatches(request.processDefinitionId(), request.action());
    }

    /** 方法说明：判断该规则是否以独占模式阻塞原审批人执行指定动作。 */
    public boolean blocksPrincipal(String requestTenantId, long requestPrincipalUserId,
                                   Long requestProcessDefId, ActionType action, LocalDateTime now) {
        return !principalCanAct && isActiveAt(now) && tenantId.equals(requestTenantId)
                && principalUserId == requestPrincipalUserId
                && scopeMatches(requestProcessDefId, action);
    }

    /** 方法说明：判断规则在指定时间点是否处于生效窗口内。 */
    public boolean isActiveAt(LocalDateTime now) {
        return enabled && !now.isBefore(validFrom) && (validTo == null || !now.isAfter(validTo));
    }

    /** 方法说明：判断规则的流程定义范围与动作白名单是否覆盖目标操作。 */
    public boolean scopeMatches(Long requestProcessDefId, ActionType action) {
        boolean defMatch = processDefinitionId == null
                || (requestProcessDefId != null && processDefinitionId.equals(requestProcessDefId));
        boolean actionMatch = actions.isEmpty() || (action != null && actions.contains(action));
        return defMatch && actionMatch;
    }

    /** 方法说明：返回用于控制台展示的运行态状态码。 */
    public String runtimeStatus(LocalDateTime now) {
        if (!enabled) {
            return "DISABLED";
        }
        if (now.isBefore(validFrom)) {
            return "SCHEDULED";
        }
        if (validTo != null && now.isAfter(validTo)) {
            return "EXPIRED";
        }
        return "ACTIVE";
    }
}
