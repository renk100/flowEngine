/** 模块说明：流程引擎源码文件 TargetNodeRequest.java。 */
package com.workflow.api.dto;

import jakarta.validation.constraints.NotBlank;

/** 退回或人工跳审请求；固定退回目标可省略 targetNodeDefKey；USER_SELECT 退回需传入 returnMode（DIRECT_RETURN / SEQUENTIAL）。 */
public record TargetNodeRequest(@NotBlank String commandId,
                                String targetNodeDefKey,
                                Long operatorId,
                                String opinion,
                                String returnMode) implements CommandRequest {
    /** 兼容既有双参构造。 */
    public TargetNodeRequest(String commandId, String targetNodeDefKey) {
        this(commandId, targetNodeDefKey, null, null, null);
    }

    /** 兼容既有三参构造。 */
    public TargetNodeRequest(String commandId, String targetNodeDefKey, Long operatorId) {
        this(commandId, targetNodeDefKey, operatorId, null, null);
    }

    /** 兼容既有四参构造。 */
    public TargetNodeRequest(String commandId, String targetNodeDefKey, Long operatorId, String opinion) {
        this(commandId, targetNodeDefKey, operatorId, opinion, null);
    }
}
