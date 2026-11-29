/** 模块说明：流程引擎源码文件 ApiResponse.java。 */
package com.workflow.api.dto;

/**
 * Stable API envelope. Internal stack traces stay in logs, not in responses.
 */
public record ApiResponse<T>(
        boolean success,
        T data,
        String errorCode,
        String errorMessage,
        boolean retryable) {

    /** 方法说明：创建成功的统一 API 响应，并携带业务数据。 */
    public static <T> ApiResponse<T> ok(T data) {
        return new ApiResponse<>(true, data, null, null, false);
    }

    /** 方法说明：创建失败的统一 API 响应，并标记错误码和是否可重试。 */
    public static <T> ApiResponse<T> error(String code, String message, boolean retryable) {
        return new ApiResponse<>(false, null, code, message, retryable);
    }
}
