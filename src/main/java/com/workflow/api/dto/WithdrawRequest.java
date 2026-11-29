/** 模块说明：流程引擎源码文件 WithdrawRequest.java。 */
package com.workflow.api.dto;

import jakarta.validation.constraints.NotBlank;

/** 撤回请求；实际撤回必须依靠版本化变更和历史快照避免覆盖后续操作，operatorId 可选（优先以网关 X-Operator-Id 头为准）。 */
public record WithdrawRequest(@NotBlank String commandId, Long operatorId) implements CommandRequest {
    /** 兼容既有单参构造。 */
    public WithdrawRequest(String commandId) {
        this(commandId, null);
    }
}
