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

    /** 方法说明：获取撤回记录主键。 */
    public Long getId() { return id; }
    /** 方法说明：设置撤回记录主键。 */
    public void setId(Long id) { this.id = id; }

    /** 方法说明：获取所属流程实例 ID。 */
    public Long getInstanceId() { return instanceId; }
    /** 方法说明：设置所属流程实例 ID。 */
    public void setInstanceId(Long instanceId) { this.instanceId = instanceId; }

    /** 方法说明：获取被撤回动作对应的任务 ID。 */
    public Long getTaskId() { return taskId; }
    /** 方法说明：设置被撤回动作对应的任务 ID。 */
    public void setTaskId(Long taskId) { this.taskId = taskId; }

    /** 方法说明：获取节点运行 ID。 */
    public Long getNodeId() { return nodeId; }
    /** 方法说明：设置节点运行 ID。 */
    public void setNodeId(Long nodeId) { this.nodeId = nodeId; }

    /** 方法说明：获取节点定义 Key。 */
    public String getNodeDefKey() { return nodeDefKey; }
    /** 方法说明：设置节点定义 Key。 */
    public void setNodeDefKey(String nodeDefKey) { this.nodeDefKey = nodeDefKey; }

    /** 方法说明：获取执行令牌 ID。 */
    public Long getTokenId() { return tokenId; }
    /** 方法说明：设置执行令牌 ID。 */
    public void setTokenId(Long tokenId) { this.tokenId = tokenId; }

    /** 方法说明：获取被撤回的动作类型。 */
    public String getAction() { return action; }
    /** 方法说明：设置被撤回的动作类型。 */
    public void setAction(String action) { this.action = action; }

    /** 方法说明：获取执行撤回的操作人 ID。 */
    public Long getOperatorId() { return operatorId; }
    /** 方法说明：设置执行撤回的操作人 ID。 */
    public void setOperatorId(Long operatorId) { this.operatorId = operatorId; }

    /** 方法说明：获取撤回台账状态。 */
    public String getStatus() { return status; }
    /** 方法说明：设置撤回台账状态。 */
    public void setStatus(String status) { this.status = status; }

    /** 方法说明：获取撤回所需的动作快照 JSON。 */
    public String getPayloadJson() { return payloadJson; }
    /** 方法说明：设置撤回所需的动作快照 JSON。 */
    public void setPayloadJson(String payloadJson) { this.payloadJson = payloadJson; }

    /** 方法说明：获取动作日志序号 LSN。 */
    public Long getActionLsn() { return actionLsn; }
    /** 方法说明：设置动作日志序号 LSN。 */
    public void setActionLsn(Long actionLsn) { this.actionLsn = actionLsn; }

    /** 方法说明：获取创建时间。 */
    public LocalDateTime getCreatedAt() { return createdAt; }
    /** 方法说明：设置创建时间。 */
    public void setCreatedAt(LocalDateTime createdAt) { this.createdAt = createdAt; }

    /** 方法说明：获取实际撤回完成时间。 */
    public LocalDateTime getRecalledAt() { return recalledAt; }
    /** 方法说明：设置实际撤回完成时间。 */
    public void setRecalledAt(LocalDateTime recalledAt) { this.recalledAt = recalledAt; }
}
