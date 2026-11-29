/** 模块说明：流程引擎源码文件 TargetNodeRequest.java。 */
package com.workflow.api.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

/** 退回或人工跳审请求；目标节点必须经过定义图、权限和循环保护校验，operatorId 可选（优先以网关 X-Operator-Id 头为准）。 */
public record TargetNodeRequest(@NotBlank String commandId, @NotNull String targetNodeDefKey,
                                Long operatorId, String opinion) implements CommandRequest {
    /** 兼容既有双参构造。 */
    public TargetNodeRequest(String commandId, String targetNodeDefKey) {
        this(commandId, targetNodeDefKey, null, null);
    }

    /** 兼容既有三参构造。 */
    public TargetNodeRequest(String commandId, String targetNodeDefKey, Long operatorId) {
        this(commandId, targetNodeDefKey, operatorId, null);
    }
}
