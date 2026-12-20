/** 模块说明：运行控台使用的任务查询视图。 */
package com.workflow.api.dto;

import java.time.LocalDateTime;

/** 对外隐藏 MyBatis Entity，只暴露任务操作所需字段（含委托代办与独占委托标记）。 */
public record TaskView(
        Long id,
        Long instanceId,
        Long nodeId,
        String nodeDefKey,
        /** 流程设计图中配置的节点名称（定义 JSON 的 nodes[].name）；定义不可用时为 null，前端退化显示 key。 */
        String nodeName,
        Long assigneeId,
        Integer status,
        Long version,
        LocalDateTime createdAt,
        LocalDateTime finishedAt,
        /** 任务所属流程定义 ID。 */
        Long processDefId,
        /** 任务所属流程定义 Key。 */
        String processDefKey,
        /** 任务所属流程定义名称。 */
        String processDefName,
        /** 任务所属实例绑定的流程定义版本号。 */
        Integer definitionVersion,
        /** 是否为通过单跳委托代办可见的任务。 */
        Boolean delegated,
        /** 委托代办时的原审批人（被代理人）ID。 */
        Long delegatedFromUserId,
        /** 命中的委托规则 ID。 */
        Long delegationRuleId,
        /** 原审批人是否被生效中的独占委托阻塞操作。 */
        Boolean lockedByExclusiveDelegation,
        /** 独占委托的目标代理人 ID。 */
        Long exclusiveDelegateUserId) {

    /** 兼容旧构造函数（无节点名称与流程定义元数据）。 */
    public TaskView(Long id, Long instanceId, Long nodeId, String nodeDefKey, Long assigneeId,
                    Integer status, Long version, LocalDateTime createdAt, LocalDateTime finishedAt) {
        this(id, instanceId, nodeId, nodeDefKey, null, assigneeId, status, version, createdAt, finishedAt,
                null, null, null, null, false, null, null, false, null);
    }

    /** 兼容旧构造函数（有节点名称、无流程定义元数据）。 */
    public TaskView(Long id, Long instanceId, Long nodeId, String nodeDefKey, String nodeName, Long assigneeId,
                    Integer status, Long version, LocalDateTime createdAt, LocalDateTime finishedAt) {
        this(id, instanceId, nodeId, nodeDefKey, nodeName, assigneeId, status, version, createdAt, finishedAt,
                null, null, null, null, false, null, null, false, null);
    }

    /** 兼容 14 参旧构造函数（无委托元数据）。 */
    public TaskView(Long id, Long instanceId, Long nodeId, String nodeDefKey, String nodeName, Long assigneeId,
                    Integer status, Long version, LocalDateTime createdAt, LocalDateTime finishedAt,
                    Long processDefId, String processDefKey, String processDefName, Integer definitionVersion) {
        this(id, instanceId, nodeId, nodeDefKey, nodeName, assigneeId, status, version, createdAt, finishedAt,
                processDefId, processDefKey, processDefName, definitionVersion, false, null, null, false, null);
    }

    /** 方法说明：基于当前视图派生带委托代办信息的任务视图。 */
    public TaskView withDelegation(long fromUserId, Long ruleId) {
        return new TaskView(id, instanceId, nodeId, nodeDefKey, nodeName, assigneeId, status, version,
                createdAt, finishedAt, processDefId, processDefKey, processDefName, definitionVersion,
                true, fromUserId, ruleId, false, null);
    }

    /** 方法说明：基于当前视图派生带独占委托锁定提示的任务视图。 */
    public TaskView withExclusiveLock(long delegateUserId, Long ruleId) {
        return new TaskView(id, instanceId, nodeId, nodeDefKey, nodeName, assigneeId, status, version,
                createdAt, finishedAt, processDefId, processDefKey, processDefName, definitionVersion,
                delegated, delegatedFromUserId, ruleId != null ? ruleId : delegationRuleId, true, delegateUserId);
    }
}
