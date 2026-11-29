/** 模块说明：流程引擎源码文件 PermissionPolicy.java。 */
package com.workflow.identity;

import com.workflow.common.enums.ActionType;

/** Permission boundary evaluated before a command enters a Worker queue. */
@FunctionalInterface
public interface PermissionPolicy {
    /** 方法说明：判断指定操作人是否被本地权限策略授权执行该动作。 */
    boolean canExecute(Long operatorId, ActionType action);

    /** 方法说明：校验系统调度动作；仅允许内部引擎动作，避免空操作人绕过业务权限。 */
    default boolean canSystemExecute(ActionType action) {
        return action == ActionType.TIMEOUT_TRIGGER
                || action == ActionType.SUB_PROCESS_RESUME;
    }

    /**
     * 方法说明：校验操作人是否可以把任务交给目标用户；默认沿用动作权限，
     * 生产系统可在不引入外部 IAM 的前提下覆盖为组织/岗位/代理规则。
     */
    default boolean canAssign(Long operatorId, Long targetAssigneeId, ActionType action) {
        return targetAssigneeId != null && canExecute(operatorId, action);
    }
}
