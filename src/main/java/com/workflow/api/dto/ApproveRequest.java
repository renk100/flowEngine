/** 模块说明：审批通过或驳回请求；commandId 是幂等键，opinion 会进入审计记录。 */
package com.workflow.api.dto;

import jakarta.validation.constraints.NotBlank;

import java.util.Map;

/** 审批通过或驳回请求；commandId 是幂等键，opinion 会进入审计记录，variables 可选用于审批时更新流程变量，operatorId 可选（优先以网关 X-Operator-Id 头为准）。 */
public record ApproveRequest(@NotBlank String commandId, String opinion, Map<String, Object> variables,
                             Long operatorId) implements CommandRequest {
    /** 兼容既有三参构造。 */
    public ApproveRequest(String commandId, String opinion, Map<String, Object> variables) {
        this(commandId, opinion, variables, null);
    }
}