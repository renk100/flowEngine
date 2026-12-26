/** 模块说明：定义发起流程实例的 HTTP 请求 DTO（支持可选 formData）。 */
package com.workflow.api.dto;

import com.workflow.instance.StartWorkflowRequest;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;

import java.util.Map;

/**
 * 发起流程实例的 HTTP 请求体。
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
        String businessKey,

        Map<String, Object> formData) {

    /** 兼容旧构造函数：不传 businessKey 与 formData。 */
    public StartWorkflowHttpRequest(
            Long processDefId,
            int definitionVersion,
            Long startedBy,
            Map<String, Object> variables) {
        this(processDefId, definitionVersion, startedBy, variables, null, null);
    }

    /** 兼容五参构造函数：不传 formData。 */
    public StartWorkflowHttpRequest(
            Long processDefId,
            int definitionVersion,
            Long startedBy,
            Map<String, Object> variables,
            String businessKey) {
        this(processDefId, definitionVersion, startedBy, variables, businessKey, null);
    }

    /** 方法说明：转换为服务层 StartWorkflowRequest 请求对象。 */
    public StartWorkflowRequest toServiceRequest() {
        return new StartWorkflowRequest(processDefId, definitionVersion, startedBy, variables, businessKey, formData);
    }
}
