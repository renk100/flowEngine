/** 模块说明：委托规则拒绝异常（保留用户可理解的授权拒绝提示）。 */
package com.workflow.delegation;

/** 委托权限校验失败时抛出，由全局异常处理器映射为 403 WF-3403 并保留原因文本。 */
public class DelegationForbiddenException extends SecurityException {
    public DelegationForbiddenException(String message) {
        super(message);
    }
}
