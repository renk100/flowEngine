/** 模块说明：定义发起流程实例的 HTTP 请求 DTO。 */
package com.workflow.api.dto;

import com.workflow.instance.StartWorkflowRequest;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;

import java.util.Map;

/**
 * 发起流程实例的 HTTP 请求体。
 *
 * 依赖说明：
 * - 调用方只需提供流程定义 ID、版本、发起人和变量；可选传入唯一 businessKey 做发起幂等。
 * - 开始节点由引擎从流程定义注册中心自动解析，调用方无需关心。
 */
public record StartWorkflowHttpRequest(
        @NotNull(message = "processDefId is required")
        @Min(value = 1, message = "processDefId must be positive")
        Long processDefId,

        @Min(value = 1, message = "definitionVersion must be positive")
        int definitionVersion,

        @NotNull(message = "startedBy is required")
        Long startedBy,

        Map<String, Object> variables,

        @Size(max = 128, message = "businessKey length must not exceed 128")
        String businessKey) {

    /** 兼容旧构造函数：不传 businessKey。 */
    public StartWorkflowHttpRequest(
            Long processDefId,
            int definitionVersion,
            Long startedBy,
            Map<String, Object> variables) {
        this(processDefId, definitionVersion, startedBy, variables, null);
    }

    /** 方法说明：转换为服务层 StartWorkflowRequest 请求对象。 */
    public StartWorkflowRequest toServiceRequest() {
        return new StartWorkflowRequest(processDefId, definitionVersion, startedBy, variables, businessKey);
    }
}
