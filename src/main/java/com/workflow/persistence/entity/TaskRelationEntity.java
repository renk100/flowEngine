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

    /** 方法说明：获取任务关系主键。 */
    public Long getId() { return id; }
    /** 方法说明：设置任务关系主键。 */
    public void setId(Long id) { this.id = id; }
    /** 方法说明：获取所属流程实例 ID。 */
    public Long getInstanceId() { return instanceId; }
    /** 方法说明：设置所属流程实例 ID。 */
    public void setInstanceId(Long instanceId) { this.instanceId = instanceId; }
    /** 方法说明：获取节点运行 ID。 */
    public Long getNodeId() { return nodeId; }
    /** 方法说明：设置节点运行 ID。 */
    public void setNodeId(Long nodeId) { this.nodeId = nodeId; }
    /** 方法说明：获取父任务 ID。 */
    public Long getParentTaskId() { return parentTaskId; }
    /** 方法说明：设置父任务 ID。 */
    public void setParentTaskId(Long parentTaskId) { this.parentTaskId = parentTaskId; }
    /** 方法说明：获取子任务 ID。 */
    public Long getChildTaskId() { return childTaskId; }
    /** 方法说明：设置子任务 ID。 */
    public void setChildTaskId(Long childTaskId) { this.childTaskId = childTaskId; }
    /** 方法说明：获取任务关系类型。 */
    public String getRelationType() { return relationType; }
    /** 方法说明：设置任务关系类型。 */
    public void setRelationType(String relationType) { this.relationType = relationType; }
    /** 方法说明：获取加签位置。 */
    public String getPosition() { return position; }
    /** 方法说明：设置加签位置。 */
    public void setPosition(String position) { this.position = position; }
    /** 方法说明：获取创建时间。 */
    public LocalDateTime getCreatedAt() { return createdAt; }
    /** 方法说明：设置创建时间。 */
    public void setCreatedAt(LocalDateTime createdAt) { this.createdAt = createdAt; }
}
