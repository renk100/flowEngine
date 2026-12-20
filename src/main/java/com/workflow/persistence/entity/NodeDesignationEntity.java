/** 模块说明：动态指派记录表（node_designation）持久化实体。 */
package com.workflow.persistence.entity;

import java.time.LocalDateTime;

/** 存储前置节点对后续审批节点审批人或网关分支的指派历史，读取时按 (trigger_lsn, id) 最新生效。 */
public class NodeDesignationEntity {
    private Long id;
    private Long instanceId;
    private String sourceNodeKey;
    private Long sourceTaskId;
    private Long operatorId;
    private String targetNodeKey;
    private String designationType;
    private String valuesJson;
    private Long triggerLsn;
    private LocalDateTime createdAt;

    /** 方法说明：获取指派记录主键。 */
    public Long getId() { return id; }
    /** 方法说明：设置指派记录主键。 */
    public void setId(Long id) { this.id = id; }

    /** 方法说明：获取所属流程实例 ID。 */
    public Long getInstanceId() { return instanceId; }
    /** 方法说明：设置所属流程实例 ID。 */
    public void setInstanceId(Long instanceId) { this.instanceId = instanceId; }

    /** 方法说明：获取发起指派的源节点 Key。 */
    public String getSourceNodeKey() { return sourceNodeKey; }
    /** 方法说明：设置发起指派的源节点 Key。 */
    public void setSourceNodeKey(String sourceNodeKey) { this.sourceNodeKey = sourceNodeKey; }

    /** 方法说明：获取发起指派的源任务 ID。 */
    public Long getSourceTaskId() { return sourceTaskId; }
    /** 方法说明：设置发起指派的源任务 ID。 */
    public void setSourceTaskId(Long sourceTaskId) { this.sourceTaskId = sourceTaskId; }

    /** 方法说明：获取提交指派的操作人 ID。 */
    public Long getOperatorId() { return operatorId; }
    /** 方法说明：设置提交指派的操作人 ID。 */
    public void setOperatorId(Long operatorId) { this.operatorId = operatorId; }

    /** 方法说明：获取被指派的目标节点 Key。 */
    public String getTargetNodeKey() { return targetNodeKey; }
    /** 方法说明：设置被指派的目标节点 Key。 */
    public void setTargetNodeKey(String targetNodeKey) { this.targetNodeKey = targetNodeKey; }

    /** 方法说明：获取指派类型。 */
    public String getDesignationType() { return designationType; }
    /** 方法说明：设置指派类型。 */
    public void setDesignationType(String designationType) { this.designationType = designationType; }

    /** 方法说明：获取指派值 JSON。 */
    public String getValuesJson() { return valuesJson; }
    /** 方法说明：设置指派值 JSON。 */
    public void setValuesJson(String valuesJson) { this.valuesJson = valuesJson; }

    /** 方法说明：获取触发指派的 LSN。 */
    public Long getTriggerLsn() { return triggerLsn; }
    /** 方法说明：设置触发指派的 LSN。 */
    public void setTriggerLsn(Long triggerLsn) { this.triggerLsn = triggerLsn; }

    /** 方法说明：获取创建时间。 */
    public LocalDateTime getCreatedAt() { return createdAt; }
    /** 方法说明：设置创建时间。 */
    public void setCreatedAt(LocalDateTime createdAt) { this.createdAt = createdAt; }
}