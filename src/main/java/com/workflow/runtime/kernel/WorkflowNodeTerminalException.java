/** 模块说明：审批节点已经终止时拒绝继续操作该节点任务。 */
package com.workflow.runtime.kernel;

/** 节点终态或任务已处理完成后，只能查询审计，不能再次提交变更命令。 */
public class WorkflowNodeTerminalException extends RuntimeException {
    /** 方法说明：创建节点终态命令异常。 */
    public WorkflowNodeTerminalException(Long nodeId) {
        super("workflow node is already terminal, nodeId=" + nodeId);
    }

    /** 方法说明：创建带明确原因的任务/节点终态命令异常。 */
    public WorkflowNodeTerminalException(String message) {
        super(message);
    }
}
