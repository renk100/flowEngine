/** 模块说明：定义流程启动控制面元数据变更，确保实例创建随启动 WAL 原子确认。 */
package com.workflow.changeset;

import java.time.LocalDateTime;
import java.util.Map;

/** process_instance 首次创建所需的不可变启动数据。 */
public record InstanceStartChange(Long instanceId, Long processDefId, int definitionVersion,
                                  Long startedBy, String status, Map<String, Object> variables,
                                  LocalDateTime startedAt, Long rootTokenId,
                                  Long parentProcessInstanceId, Long parentActivityId,
                                  int subProcessDepth, String businessKey, String tenantId) {

    /** 兼容旧构造函数（非子流程实例，父链路为空、深度为 0、无 businessKey）。 */
    public InstanceStartChange(Long instanceId, Long processDefId, int definitionVersion,
                               Long startedBy, String status, Map<String, Object> variables,
                               LocalDateTime startedAt, Long rootTokenId) {
        this(instanceId, processDefId, definitionVersion, startedBy, status, variables,
                startedAt, rootTokenId, null, null, 0, null, null);
    }

    /** 兼容 11 参构造函数（无 businessKey）。 */
    public InstanceStartChange(Long instanceId, Long processDefId, int definitionVersion,
                               Long startedBy, String status, Map<String, Object> variables,
                               LocalDateTime startedAt, Long rootTokenId,
                               Long parentProcessInstanceId, Long parentActivityId, int subProcessDepth) {
        this(instanceId, processDefId, definitionVersion, startedBy, status, variables,
                startedAt, rootTokenId, parentProcessInstanceId, parentActivityId, subProcessDepth, null, null);
    }

    /** 兼容租户字段引入前的完整构造形式。 */
    public InstanceStartChange(Long instanceId, Long processDefId, int definitionVersion,
                               Long startedBy, String status, Map<String, Object> variables,
                               LocalDateTime startedAt, Long rootTokenId,
                               Long parentProcessInstanceId, Long parentActivityId,
                               int subProcessDepth, String businessKey) {
        this(instanceId, processDefId, definitionVersion, startedBy, status, variables,
                startedAt, rootTokenId, parentProcessInstanceId, parentActivityId, subProcessDepth, businessKey, null);
    }

    public InstanceStartChange {
        variables = Map.copyOf(variables == null ? Map.of() : variables);
    }
}
