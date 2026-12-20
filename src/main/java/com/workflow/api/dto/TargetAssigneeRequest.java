/** 模块说明：流程引擎源码文件 TargetAssigneeRequest.java。 */
package com.workflow.api.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

/** 转办或加签请求；strategy 为三种加签执行策略，缺省 PARALLEL 以兼容历史行为。 */
public record TargetAssigneeRequest(@NotBlank String commandId, @NotNull Long targetAssigneeId,
                                    Long nodeId, String position, Long taskId, Long operatorId, String strategy,
                                    String rejectPolicy)
        implements CommandRequest {
    /** 兼容旧请求格式，默认加签追加到原任务之后。 */
    public TargetAssigneeRequest(String commandId, Long targetAssigneeId, Long nodeId) {
        this(commandId, targetAssigneeId, nodeId, "AFTER", null, null, null, null);
    }

    /** 兼容已有四字段请求；新接口推荐显式传 taskId。 */
    public TargetAssigneeRequest(String commandId, Long targetAssigneeId, Long nodeId, String position) {
        this(commandId, targetAssigneeId, nodeId, position, null, null, null, null);
    }

    /** 兼容已有五字段请求。 */
    public TargetAssigneeRequest(String commandId, Long targetAssigneeId, Long nodeId, String position, Long taskId) {
        this(commandId, targetAssigneeId, nodeId, position, taskId, null, null, null);
    }

    /** 兼容既有六字段 Java 调用方。 */
    public TargetAssigneeRequest(String commandId, Long targetAssigneeId, Long nodeId, String position,
                                 Long taskId, Long operatorId) {
        this(commandId, targetAssigneeId, nodeId, position, taskId, operatorId, null, null);
    }

    /** 兼容首版三策略接口调用方（尚未携带 rejectPolicy）。 */
    public TargetAssigneeRequest(String commandId, Long targetAssigneeId, Long nodeId, String position,
                                 Long taskId, Long operatorId, String strategy) {
        this(commandId, targetAssigneeId, nodeId, position, taskId, operatorId, strategy, null);
    }
}
