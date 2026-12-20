/** 模块说明：描述一次待判断的代理操作上下文。 */
package com.workflow.delegation;

import com.workflow.common.enums.ActionType;

/**
 * 委托授权的最小输入。
 *
 * <p>tenantId 为必填，避免调用方在多租户接入后误把规则作为全局数据读取。</p>
 */
public record DelegationRequest(String tenantId, long actorUserId, long principalUserId,
                                Long processDefinitionId, ActionType action) {
    public DelegationRequest {
        if (tenantId == null || tenantId.isBlank() || actorUserId <= 0 || principalUserId <= 0 || action == null) {
            throw new IllegalArgumentException("tenantId, positive actor/principal user IDs and action are required");
        }
    }
}
