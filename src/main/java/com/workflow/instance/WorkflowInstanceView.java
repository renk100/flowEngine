/** 模块说明：定义流程实例详情视图。 */
package com.workflow.instance;

import java.time.LocalDateTime;
import java.util.Map;

/**
 * Read model for workflow instance information.
 *
 * 依赖说明：
 * - 供 API 查询和测试使用。
 * - variables 使用不可变 Map，避免查询结果被调用方改写。
 */
public record WorkflowInstanceView(
        Long instanceId,
        Long processDefId,
        int definitionVersion,
        Long rootTokenId,
        String status,
        Long startedBy,
        Map<String, Object> variables,
        LocalDateTime startedAt,
        LocalDateTime finishedAt,
        Long parentProcessInstanceId,
        Long parentActivityId,
        int subProcessDepth,
        String businessKey) {

    /** 兼容旧构造函数：非子流程实例，父链路为空、深度为 0、无 businessKey。 */
    public WorkflowInstanceView(
            Long instanceId,
            Long processDefId,
            int definitionVersion,
            Long rootTokenId,
            String status,
            Long startedBy,
            Map<String, Object> variables,
            LocalDateTime startedAt,
            LocalDateTime finishedAt) {
        this(instanceId, processDefId, definitionVersion, rootTokenId, status, startedBy,
                variables, startedAt, finishedAt, null, null, 0, null);
    }

    /** 兼容 12 参构造函数：无 businessKey。 */
    public WorkflowInstanceView(
            Long instanceId,
            Long processDefId,
            int definitionVersion,
            Long rootTokenId,
            String status,
            Long startedBy,
            Map<String, Object> variables,
            LocalDateTime startedAt,
            LocalDateTime finishedAt,
            Long parentProcessInstanceId,
            Long parentActivityId,
            int subProcessDepth) {
        this(instanceId, processDefId, definitionVersion, rootTokenId, status, startedBy,
                variables, startedAt, finishedAt, parentProcessInstanceId, parentActivityId,
                subProcessDepth, null);
    }

    /** 方法说明：复制变量帧，保证实例视图不可变。 */
    public WorkflowInstanceView {
        variables = Map.copyOf(variables == null ? Map.of() : variables);
    }
}
