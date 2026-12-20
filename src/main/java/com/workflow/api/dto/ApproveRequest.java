/** 模块说明：审批通过或驳回请求；commandId 是幂等键，opinion 会进入审计记录。 */
package com.workflow.api.dto;

import jakarta.validation.constraints.NotBlank;

import java.util.List;
import java.util.Map;

/** 审批通过/驳回/重新提交请求；commandId 是幂等键，opinion 会进入审计记录，variables 可选用于更新流程变量，designations 可选用于动态指派后续节点审批人或网关分支。 */
public record ApproveRequest(@NotBlank String commandId,
                             String opinion,
                             Map<String, Object> variables,
                             Long operatorId,
                             List<DesignationInput> designations) implements CommandRequest {
    /** 兼容既有三参构造。 */
    public ApproveRequest(String commandId, String opinion, Map<String, Object> variables) {
        this(commandId, opinion, variables, null, null);
    }

    /** 兼容既有四参构造。 */
    public ApproveRequest(String commandId, String opinion, Map<String, Object> variables, Long operatorId) {
        this(commandId, opinion, variables, operatorId, null);
    }
}