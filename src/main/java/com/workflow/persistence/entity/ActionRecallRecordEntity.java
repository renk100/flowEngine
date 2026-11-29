/** 模块说明：动作级撤回可逆台账持久化实体（对应 action_recall_record 表）。 */
package com.workflow.persistence.entity;

import java.time.LocalDateTime;

/** action_recall_record 表实体。 */
public class ActionRecallRecordEntity {
    private Long id;
    private Long instanceId;
    private Long taskId;
    private Long nodeId;
    private String nodeDefKey;
    private Long tokenId;
    private String action;
    private Long operatorId;
    private String status;
    private String payloadJson;
    private Long actionLsn;
    private LocalDateTime createdAt;
    private LocalDateTime recalledAt;

    public Long getId() { return id; }
    public void setId(Long id) { this.id = id; }

    public Long getInstanceId() { return instanceId; }
    public void setInstanceId(Long instanceId) { this.instanceId = instanceId; }

    public Long getTaskId() { return taskId; }
    public void setTaskId(Long taskId) { this.taskId = taskId; }

    public Long getNodeId() { return nodeId; }
    public void setNodeId(Long nodeId) { this.nodeId = nodeId; }

    public String getNodeDefKey() { return nodeDefKey; }
    public void setNodeDefKey(String nodeDefKey) { this.nodeDefKey = nodeDefKey; }

    public Long getTokenId() { return tokenId; }
    public void setTokenId(Long tokenId) { this.tokenId = tokenId; }

    public String getAction() { return action; }
    public void setAction(String action) { this.action = action; }

    public Long getOperatorId() { return operatorId; }
    public void setOperatorId(Long operatorId) { this.operatorId = operatorId; }

    public String getStatus() { return status; }
    public void setStatus(String status) { this.status = status; }

    public String getPayloadJson() { return payloadJson; }
    public void setPayloadJson(String payloadJson) { this.payloadJson = payloadJson; }

    public Long getActionLsn() { return actionLsn; }
    public void setActionLsn(Long actionLsn) { this.actionLsn = actionLsn; }

    public LocalDateTime getCreatedAt() { return createdAt; }
    public void setCreatedAt(LocalDateTime createdAt) { this.createdAt = createdAt; }

    public LocalDateTime getRecalledAt() { return recalledAt; }
    public void setRecalledAt(LocalDateTime recalledAt) { this.recalledAt = recalledAt; }
}
