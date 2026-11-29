/** 模块说明：验证生产默认权限策略空白拒绝和显式白名单行为。 */
package com.workflow.identity;

import com.workflow.common.enums.ActionType;
import com.workflow.identity.defaults.AllowListPermissionPolicy;
import org.junit.jupiter.api.Test;

import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AllowListPermissionPolicyTest {
    @Test
    void deniesByDefaultAndAllowsOnlyConfiguredOperator() {
        PermissionPolicy policy = new AllowListPermissionPolicy(Set.of(1001L));
        assertFalse(policy.canExecute(null, ActionType.APPROVE));
        assertFalse(policy.canExecute(1002L, ActionType.APPROVE));
        assertTrue(policy.canExecute(1001L, ActionType.APPROVE));
    }

    @Test
    /** 方法说明：内部引擎动作（超时触发/子流程恢复）无需操作人授权即可执行。 */
    void allowsInternalEngineActionsWithoutOperator() {
        PermissionPolicy policy = new AllowListPermissionPolicy(Set.of());
        assertTrue(policy.canSystemExecute(ActionType.TIMEOUT_TRIGGER));
        assertTrue(policy.canSystemExecute(ActionType.SUB_PROCESS_RESUME));
        assertFalse(policy.canSystemExecute(ActionType.APPROVE));
        assertFalse(policy.canSystemExecute(ActionType.WITHDRAW));
    }
}
