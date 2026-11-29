/** 模块说明：流程引擎源码文件 AuditLogEntity.java。 */
package com.workflow.persistence.entity;

import java.time.LocalDateTime;

/** MyBatis entity mapped to audit_log. */
public class AuditLogEntity {
    private Long id;
    private Long instanceId;
    private Long nodeId;
    private Long taskId;
    private Long operatorId;
    private String action;
    private String opinion;
    private Boolean effective;
    private String traceId;
    private LocalDateTime createdAt;

/** 方法说明：读取对象的 `id` 属性，向调用方提供当前运行时数据。 */
public Long getId() { return id; }
/** 方法说明：更新对象的 `id` 属性，保持后续处理使用最新运行时状态。 */
public void setId(Long id) { this.id = id; }
/** 方法说明：读取对象的 `instanceId` 属性，向调用方提供当前运行时数据。 */
public Long getInstanceId() { return instanceId; }
/** 方法说明：更新对象的 `instanceId` 属性，保持后续处理使用最新运行时状态。 */
public void setInstanceId(Long instanceId) { this.instanceId = instanceId; }
/** 方法说明：读取对象的 `nodeId` 属性，向调用方提供当前运行时数据。 */
public Long getNodeId() { return nodeId; }
/** 方法说明：更新对象的 `nodeId` 属性，保持后续处理使用最新运行时状态。 */
public void setNodeId(Long nodeId) { this.nodeId = nodeId; }
/** 方法说明：读取对象的 `taskId` 属性，向调用方提供当前运行时数据。 */
public Long getTaskId() { return taskId; }
/** 方法说明：更新对象的 `taskId` 属性，保持后续处理使用最新运行时状态。 */
public void setTaskId(Long taskId) { this.taskId = taskId; }
/** 方法说明：读取对象的 `operatorId` 属性，向调用方提供当前运行时数据。 */
public Long getOperatorId() { return operatorId; }
/** 方法说明：更新对象的 `operatorId` 属性，保持后续处理使用最新运行时状态。 */
public void setOperatorId(Long operatorId) { this.operatorId = operatorId; }
/** 方法说明：读取对象的 `action` 属性，向调用方提供当前运行时数据。 */
public String getAction() { return action; }
/** 方法说明：更新对象的 `action` 属性，保持后续处理使用最新运行时状态。 */
public void setAction(String action) { this.action = action; }
/** 方法说明：读取对象的 `opinion` 属性，向调用方提供当前运行时数据。 */
public String getOpinion() { return opinion; }
/** 方法说明：更新对象的 `opinion` 属性，保持后续处理使用最新运行时状态。 */
public void setOpinion(String opinion) { this.opinion = opinion; }
/** 方法说明：读取对象的 `effective` 属性，向调用方提供当前运行时数据。 */
public Boolean getEffective() { return effective; }
/** 方法说明：更新对象的 `effective` 属性，保持后续处理使用最新运行时状态。 */
public void setEffective(Boolean effective) { this.effective = effective; }
/** 方法说明：读取对象的 `traceId` 属性，向调用方提供当前运行时数据。 */
public String getTraceId() { return traceId; }
/** 方法说明：更新对象的 `traceId` 属性，保持后续处理使用最新运行时状态。 */
public void setTraceId(String traceId) { this.traceId = traceId; }
/** 方法说明：读取对象的 `createdAt` 属性，向调用方提供当前运行时数据。 */
public LocalDateTime getCreatedAt() { return createdAt; }
/** 方法说明：更新对象的 `createdAt` 属性，保持后续处理使用最新运行时状态。 */
public void setCreatedAt(LocalDateTime createdAt) { this.createdAt = createdAt; }
}
