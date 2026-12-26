/** 模块说明：定义发起流程实例的服务层请求（支持可选 formData 与 summaryTitle）。 */
package com.workflow.instance;

import java.util.Map;

/**
 * 发起流程实例的服务层请求。
 */
public record StartWorkflowRequest(
        Long processDefId,
        int definitionVersion,
        Long startedBy,
        Map<String, Object> variables,
        String businessKey,
        Map<String, Object> formData) {

    /** 兼容旧构造函数：未传业务幂等键与表单数据。 */
    public StartWorkflowRequest(
            Long processDefId,
            int definitionVersion,
            Long startedBy,
            Map<String, Object> variables) {
        this(processDefId, definitionVersion, startedBy, variables, null, null);
    }

    /** 兼容五参构造函数：未传表单数据。 */
    public StartWorkflowRequest(
            Long processDefId,
            int definitionVersion,
            Long startedBy,
            Map<String, Object> variables,
            String businessKey) {
        this(processDefId, definitionVersion, startedBy, variables, businessKey, null);
    }

    /** 方法说明：校验发起流程所需的流程定义、版本、业务幂等键和变量帧。 */
    public StartWorkflowRequest {
        if (processDefId == null || processDefId <= 0) {
            throw new IllegalArgumentException("processDefId must be positive");
        }
        if (definitionVersion <= 0) {
            throw new IllegalArgumentException("definitionVersion must be positive");
        }
        if (businessKey != null) {
            String trimmed = businessKey.trim();
            if (trimmed.isEmpty()) {
                businessKey = null;
            } else if (trimmed.length() > 128) {
                throw new IllegalArgumentException("businessKey length must not exceed 128");
            } else {
                businessKey = trimmed;
            }
        }
        variables = Map.copyOf(variables == null ? Map.of() : variables);
        formData = formData == null ? null : Map.copyOf(formData);
    }
}
