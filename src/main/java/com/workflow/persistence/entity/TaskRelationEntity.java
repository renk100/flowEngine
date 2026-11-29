/** 模块说明：定义 task_relation 表持久化实体。 */
package com.workflow.persistence.entity;

import java.time.LocalDateTime;

/** 加签/转办任务关系数据库实体。 */
public class TaskRelationEntity {
    private Long id;
    private Long instanceId;
    private Long nodeId;
    private Long parentTaskId;
    private Long childTaskId;
    private String relationType;
    private String position;
    private LocalDateTime createdAt;

    public Long getId() { return id; }
    public void setId(Long id) { this.id = id; }
    public Long getInstanceId() { return instanceId; }
    public void setInstanceId(Long instanceId) { this.instanceId = instanceId; }
    public Long getNodeId() { return nodeId; }
    public void setNodeId(Long nodeId) { this.nodeId = nodeId; }
    public Long getParentTaskId() { return parentTaskId; }
    public void setParentTaskId(Long parentTaskId) { this.parentTaskId = parentTaskId; }
    public Long getChildTaskId() { return childTaskId; }
    public void setChildTaskId(Long childTaskId) { this.childTaskId = childTaskId; }
    public String getRelationType() { return relationType; }
    public void setRelationType(String relationType) { this.relationType = relationType; }
    public String getPosition() { return position; }
    public void setPosition(String position) { this.position = position; }
    public LocalDateTime getCreatedAt() { return createdAt; }
    public void setCreatedAt(LocalDateTime createdAt) { this.createdAt = createdAt; }
}
