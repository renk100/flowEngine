/** 模块说明：流程引擎源码文件 TaskInstanceEntity.java。 */
package com.workflow.persistence.entity;

import java.time.LocalDateTime;

/**
 * MyBatis entity mapped to task_instance.
 */
public class TaskInstanceEntity {
    private Long id;
    private Long instanceId;
    /** 冗余所属流程定义 ID（消除按流程查任务的 JOIN 与 filesort）。 */
    private Long processDefId;
    private Long nodeId;
    private Long assigneeId;
    private Integer status;
    private Long version;
    private LocalDateTime createdAt;
    private LocalDateTime finishedAt;
    private Long delegatorId;
    private Long delegationRuleId;
    private Long delegationPeerTaskId;

/** 方法说明：读取对象的 `id` 属性，向调用方提供当前运行时数据。 */
public Long getId() { return id; }
/** 方法说明：更新对象的 `id` 属性，保持后续处理使用最新运行时状态。 */
public void setId(Long id) { this.id = id; }
/** 方法说明：读取对象的 `instanceId` 属性，向调用方提供当前运行时数据。 */
public Long getInstanceId() { return instanceId; }
/** 方法说明：更新对象的 `instanceId` 属性，保持后续处理使用最新运行时状态。 */
public void setInstanceId(Long instanceId) { this.instanceId = instanceId; }
/** 方法说明：读取任务冗余的所属流程定义 ID。 */
public Long getProcessDefId() { return processDefId; }
/** 方法说明：设置任务冗余的所属流程定义 ID。 */
public void setProcessDefId(Long processDefId) { this.processDefId = processDefId; }
/** 方法说明：读取对象的 `nodeId` 属性，向调用方提供当前运行时数据。 */
public Long getNodeId() { return nodeId; }
/** 方法说明：更新对象的 `nodeId` 属性，保持后续处理使用最新运行时状态。 */
public void setNodeId(Long nodeId) { this.nodeId = nodeId; }
/** 方法说明：读取对象的 `assigneeId` 属性，向调用方提供当前运行时数据。 */
public Long getAssigneeId() { return assigneeId; }
/** 方法说明：更新对象的 `assigneeId` 属性，保持后续处理使用最新运行时状态。 */
public void setAssigneeId(Long assigneeId) { this.assigneeId = assigneeId; }
/** 方法说明：读取任务当前状态；未登记任务返回默认状态。 */
public Integer getStatus() { return status; }
/** 方法说明：更新任务状态，并同步维护状态计数。 */
public void setStatus(Integer status) { this.status = status; }
/** 方法说明：读取对象的 `version` 属性，向调用方提供当前运行时数据。 */
public Long getVersion() { return version; }
/** 方法说明：更新对象的 `version` 属性，保持后续处理使用最新运行时状态。 */
public void setVersion(Long version) { this.version = version; }
/** 方法说明：读取对象的 `createdAt` 属性，向调用方提供当前运行时数据。 */
public LocalDateTime getCreatedAt() { return createdAt; }
/** 方法说明：更新对象的 `createdAt` 属性，保持后续处理使用最新运行时状态。 */
public void setCreatedAt(LocalDateTime createdAt) { this.createdAt = createdAt; }
/** 方法说明：读取对象的 `finishedAt` 属性，向调用方提供当前运行时数据。 */
public LocalDateTime getFinishedAt() { return finishedAt; }
/** 方法说明：更新对象的 `finishedAt` 属性，保持后续处理使用最新运行时状态。 */
public void setFinishedAt(LocalDateTime finishedAt) { this.finishedAt = finishedAt; }
/** 方法说明：读取委托代办的原审批人 ID。 */
public Long getDelegatorId() { return delegatorId; }
/** 方法说明：设置委托代办的原审批人 ID。 */
public void setDelegatorId(Long delegatorId) { this.delegatorId = delegatorId; }
/** 方法说明：读取派发该代理任务命中的委托规则 ID。 */
public Long getDelegationRuleId() { return delegationRuleId; }
/** 方法说明：设置派发该代理任务命中的委托规则 ID。 */
public void setDelegationRuleId(Long delegationRuleId) { this.delegationRuleId = delegationRuleId; }
/** 方法说明：读取双方均可处理模式下互斥配对的对端任务 ID。 */
public Long getDelegationPeerTaskId() { return delegationPeerTaskId; }
/** 方法说明：设置双方均可处理模式下互斥配对的对端任务 ID。 */
public void setDelegationPeerTaskId(Long delegationPeerTaskId) { this.delegationPeerTaskId = delegationPeerTaskId; }
}
