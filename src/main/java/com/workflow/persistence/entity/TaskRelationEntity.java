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
    /** 新版三种加签策略；历史记录为空时按 PARALLEL 解释。 */
    private String strategy;
    /** 加签被拒绝后的处置策略。 */
    private String rejectPolicy;
    /** 最终决定任务的候选处理人（原加签人）。 */
    private Long decisionAssigneeId;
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
    /** 方法说明：获取加签顺序策略。 */
    public String getStrategy() { return strategy; }
    /** 方法说明：设置加签顺序策略。 */
    public void setStrategy(String strategy) { this.strategy = strategy; }
    /** 方法说明：获取加签拒绝处置策略。 */
    public String getRejectPolicy() { return rejectPolicy; }
    /** 方法说明：设置加签拒绝处置策略。 */
    public void setRejectPolicy(String rejectPolicy) { this.rejectPolicy = rejectPolicy; }
    /** 方法说明：获取最终决定任务处理人。 */
    public Long getDecisionAssigneeId() { return decisionAssigneeId; }
    /** 方法说明：设置最终决定任务处理人。 */
    public void setDecisionAssigneeId(Long decisionAssigneeId) { this.decisionAssigneeId = decisionAssigneeId; }
    /** 方法说明：获取创建时间。 */
    public LocalDateTime getCreatedAt() { return createdAt; }
    /** 方法说明：设置创建时间。 */
    public void setCreatedAt(LocalDateTime createdAt) { this.createdAt = createdAt; }
}
