/** 模块说明：批量审批中单条任务的处理结果 DTO。 */
package com.workflow.api.dto;

/**
 * 批量审批单条任务执行结果（保序返回，支持部分成功/失败精准反馈）。
 */
public record BatchTaskItemResult(
        Long taskId,
        Long instanceId,
        Long nodeId,
        boolean success,
        String errorCode,
        String errorMessage,
        boolean retryable) {

    /** 方法说明：构造成功处理的批量任务结果项。 */
    public static BatchTaskItemResult ok(Long taskId, Long instanceId, Long nodeId) {
        return new BatchTaskItemResult(taskId, instanceId, nodeId, true, null, null, false);
    }

    /** 方法说明：构造失败处理的批量任务结果项，携带错误码、错误信息与是否可重试。 */
    public static BatchTaskItemResult fail(Long taskId, Long instanceId, Long nodeId,
                                           String errorCode, String errorMessage, boolean retryable) {
        return new BatchTaskItemResult(taskId, instanceId, nodeId, false, errorCode, errorMessage, retryable);
    }
}
