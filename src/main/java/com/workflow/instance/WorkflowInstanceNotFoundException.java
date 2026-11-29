/** 模块说明：定义流程实例不存在异常。 */
package com.workflow.instance;

/**
 * Raised when querying a missing workflow instance.
 *
 * 依赖说明：
 * - Service 抛出该异常。
 * - Controller 将其转换为稳定 API 错误响应。
 */
public class WorkflowInstanceNotFoundException extends RuntimeException {

    /** 方法说明：创建带实例编号的不存在异常。 */
    public WorkflowInstanceNotFoundException(Long instanceId) {
        super("workflow instance not found: " + instanceId);
    }
}
