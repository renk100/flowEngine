/** 模块说明：流程实例已进入终态时拒绝后续命令。 */
package com.workflow.runtime.kernel;

/** 终态实例不可继续审批、加签、转办或跳审。 */
public class WorkflowInstanceTerminalException extends RuntimeException {
    /** 方法说明：创建终态实例命令异常。 */
    public WorkflowInstanceTerminalException(String message) {
        super(message);
    }
}
