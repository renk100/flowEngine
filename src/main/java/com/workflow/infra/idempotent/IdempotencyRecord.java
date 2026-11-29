/** 模块说明：流程引擎源码文件 IdempotencyRecord.java。 */
package com.workflow.infra.idempotent;

import com.workflow.api.dto.ApiResponse;

/**
 * Cached idempotency state with request hash protection.
 *
 * @param payloadHash commandId 绑定的请求摘要
 * @param status 幂等状态机
 * @param response 已固化的 API 结果
 */
public record IdempotencyRecord(String payloadHash, IdempotencyStatus status, ApiResponse<?> response) {
}
