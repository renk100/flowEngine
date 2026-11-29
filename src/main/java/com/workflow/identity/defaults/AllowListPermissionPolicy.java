/** 模块说明：提供生产安全默认的操作人白名单策略。 */
package com.workflow.identity.defaults;

import com.workflow.common.enums.ActionType;
import com.workflow.identity.PermissionPolicy;

import java.util.Set;

/**
 * 基于显式操作人白名单的权限策略。
 *
 * 依赖说明：不引入 IAM/权限组件；白名单由配置中心或环境变量注入。
 * 空白名单默认拒绝，避免生产环境因忘记接入授权而意外放行。
 */
public final class AllowListPermissionPolicy implements PermissionPolicy {
    private final Set<Long> allowedOperatorIds;

    /** 方法说明：创建不可变操作人白名单策略。 */
    public AllowListPermissionPolicy(Set<Long> allowedOperatorIds) {
        this.allowedOperatorIds = Set.copyOf(allowedOperatorIds == null ? Set.of() : allowedOperatorIds);
    }

    /** 方法说明：仅允许白名单中的非空操作人执行动作。 */
    @Override
    public boolean canExecute(Long operatorId, ActionType action) {
        return operatorId != null && action != null && allowedOperatorIds.contains(operatorId);
    }

    /** 方法说明：默认白名单策略只保证操作人已授权，目标用户必须由业务侧提供非空 ID。 */
    @Override
    public boolean canAssign(Long operatorId, Long targetAssigneeId, ActionType action) {
        return targetAssigneeId != null && canExecute(operatorId, action);
    }
}
