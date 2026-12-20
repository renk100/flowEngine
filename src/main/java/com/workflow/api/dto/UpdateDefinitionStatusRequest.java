/** 模块说明：定义流程定义启用状态更新请求 DTO。 */
package com.workflow.api.dto;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;

/**
 * 流程定义启用状态切换请求。
 *
 * @param status 目标状态：0=停用（禁止发起新实例），1=启用（允许发起实例）
 */
public record UpdateDefinitionStatusRequest(
        @NotNull(message = "status is required")
        @Min(value = 0, message = "status must be 0 or 1")
        @Max(value = 1, message = "status must be 0 or 1")
        Integer status) {
}
