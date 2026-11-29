/** 模块说明：定义发起流程实例的服务层请求。 */
package com.workflow.instance;

import java.util.Map;

/**
 * 发起流程实例的服务层请求。
 *
 * 依赖说明：
 * - 调用方只需提供流程定义 ID、版本、发起人和变量，不需要知道开始节点。
 * - 可选提供全局唯一 businessKey，避免网络超时或重复提交产生多个实例。
 * - 开始节点由引擎从 CompiledDefinition 中自动解析。
 */
public record StartWorkflowRequest(
        Long processDefId,
        int definitionVersion,
        Long startedBy,
        Map<String, Object> variables,
        String businessKey) {

    /** 兼容旧构造函数：未传业务幂等键。 */
    public StartWorkflowRequest(
            Long processDefId,
            int definitionVersion,
            Long startedBy,
            Map<String, Object> variables) {
        this(processDefId, definitionVersion, startedBy, variables, null);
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
    }
}
