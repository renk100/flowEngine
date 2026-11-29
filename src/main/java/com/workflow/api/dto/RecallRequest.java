/** 模块说明：任务级撤回（取回）请求 DTO；commandId 用于请求防重幂等。 */
package com.workflow.api.dto;

import jakarta.validation.constraints.NotBlank;

/**
 * 任务级撤回请求。
 *
 * @param commandId 客户端幂等命令号
 * @param operatorId 发起撤回的操作人 ID（空时按系统/默认 0L 处理）
 * @param reason 撤回原因（写入审计日志）
 */
public record RecallRequest(@NotBlank String commandId, Long operatorId, String reason)
        implements CommandRequest {

    /** 兼容仅传 commandId 的简化构造。 */
    public RecallRequest(String commandId) {
        this(commandId, null, null);
    }
}
