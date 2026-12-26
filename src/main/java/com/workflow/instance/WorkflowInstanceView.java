/** 模块说明：定义流程实例详情视图。 */
package com.workflow.instance;

import java.time.LocalDateTime;
import java.util.List;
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
        String businessKey,
        String summaryTitle,
        List<String> ignoredVariableKeys,
        List<String> pendingBackfillVars) {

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
                variables, startedAt, finishedAt, null, null, 0, null, null, List.of(), List.of());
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
                subProcessDepth, null, null, List.of(), List.of());
    }

    /** 兼容 13 参构造函数：无 summaryTitle / ignoredVariableKeys / pendingBackfillVars。 */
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
            int subProcessDepth,
            String businessKey) {
        this(instanceId, processDefId, definitionVersion, rootTokenId, status, startedBy,
                variables, startedAt, finishedAt, parentProcessInstanceId, parentActivityId,
                subProcessDepth, businessKey, null, List.of(), List.of());
    }

    /** 兼容 14 参构造函数（带 summaryTitle）。 */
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
            int subProcessDepth,
            String businessKey,
            String summaryTitle) {
        this(instanceId, processDefId, definitionVersion, rootTokenId, status, startedBy,
                variables, startedAt, finishedAt, parentProcessInstanceId, parentActivityId,
                subProcessDepth, businessKey, summaryTitle, List.of(), List.of());
    }

    /** 方法说明：派生附加被忽略变量键列表的不可变视图。 */
    public WorkflowInstanceView withIgnoredVariableKeys(List<String> ignored) {
        return new WorkflowInstanceView(instanceId, processDefId, definitionVersion, rootTokenId, status,
                startedBy, variables, startedAt, finishedAt, parentProcessInstanceId, parentActivityId,
                subProcessDepth, businessKey, summaryTitle, ignored, pendingBackfillVars);
    }

    /** 方法说明：复制变量帧与列表字段，保证实例视图不可变。 */
    public WorkflowInstanceView {
        variables = Map.copyOf(variables == null ? Map.of() : variables);
        ignoredVariableKeys = List.copyOf(ignoredVariableKeys == null ? List.of() : ignoredVariableKeys);
        pendingBackfillVars = List.copyOf(pendingBackfillVars == null ? List.of() : pendingBackfillVars);
    }
}
