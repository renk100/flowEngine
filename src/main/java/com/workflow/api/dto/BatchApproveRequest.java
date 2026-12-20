/** 模块说明：批量审批通过或驳回请求；commandId 为整批幂等键，单次最多支持 100 条任务。 */
package com.workflow.api.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;

import java.util.List;
import java.util.Map;

/**
 * 批量审批通过/驳回请求 DTO。
 *
 * @param commandId  整批幂等命令 ID（子任务会自动派生 {@code commandId:taskId}）
 * @param taskIds    待处理任务 ID 列表（最多 100 条，服务端自动去重保序）
 * @param opinion    统一审批意见（可选，写入各任务审计记录）
 * @param variables  通过时统一更新的流程变量（仅批量通过生效，批量驳回忽略）
 * @param operatorId 可选（优先以认证网关头 {@code X-Operator-Id} 为准）
 */
public record BatchApproveRequest(
        @NotBlank String commandId,
        @NotEmpty @Size(max = 100) List<@NotNull Long> taskIds,
        String opinion,
        Map<String, Object> variables,
        Long operatorId) implements CommandRequest {

    /** 兼容三参便捷构造（无变量与显式操作人）。 */
    public BatchApproveRequest(String commandId, List<Long> taskIds, String opinion) {
        this(commandId, taskIds, opinion, null, null);
    }

    /** 兼容四参便捷构造（无显式操作人）。 */
    public BatchApproveRequest(String commandId, List<Long> taskIds, String opinion, Map<String, Object> variables) {
        this(commandId, taskIds, opinion, variables, null);
    }
}
