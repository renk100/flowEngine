/** 模块说明：流程引擎源码文件 TargetAssigneeRequest.java。 */
package com.workflow.api.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

/** 转办或加签请求；加签必须携带被加签的源任务 taskId，position 缺省为 AFTER，operatorId 可选（优先以网关 X-Operator-Id 头为准）。 */
public record TargetAssigneeRequest(@NotBlank String commandId, @NotNull Long targetAssigneeId,
                                    Long nodeId, String position, Long taskId, Long operatorId)
        implements CommandRequest {
    /** 兼容旧请求格式，默认加签追加到原任务之后。 */
    public TargetAssigneeRequest(String commandId, Long targetAssigneeId, Long nodeId) {
        this(commandId, targetAssigneeId, nodeId, "AFTER", null, null);
    }

    /** 兼容已有四字段请求；新接口推荐显式传 taskId。 */
    public TargetAssigneeRequest(String commandId, Long targetAssigneeId, Long nodeId, String position) {
        this(commandId, targetAssigneeId, nodeId, position, null, null);
    }

    /** 兼容已有五字段请求。 */
    public TargetAssigneeRequest(String commandId, Long targetAssigneeId, Long nodeId, String position, Long taskId) {
        this(commandId, targetAssigneeId, nodeId, position, taskId, null);
    }
}
