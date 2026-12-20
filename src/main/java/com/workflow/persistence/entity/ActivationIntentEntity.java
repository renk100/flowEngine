/** 模块说明：定义异步流转激活意图持久化实体。 */
package com.workflow.persistence.entity;

import java.time.LocalDateTime;

/**
 * activation_intent 表实体：异步流转（ASYNC）模式下"决策单元已提交、节点待激活"
 * 的续跑锚点。状态流转：PENDING → PROCESSING → DONE；失败 → ERROR（退避重试），
 * 超限 → FAILED（交管理员人工处理）。
 */
public class ActivationIntentEntity {
    private Long id;
    private Long instanceId;
    private Long tokenId;
    private String nodeKey;
    private Integer budget;
    private Integer status;
    private Integer attemptCount;
    private String lastError;
    private LocalDateTime nextRetryAt;
    private LocalDateTime createdAt;
    private LocalDateTime updatedAt;

    /** 方法说明：获取激活意图主键。 */
    public Long getId() { return id; }
    /** 方法说明：设置激活意图主键。 */
    public void setId(Long id) { this.id = id; }
    /** 方法说明：获取所属流程实例 ID。 */
    public Long getInstanceId() { return instanceId; }
    /** 方法说明：设置所属流程实例 ID。 */
    public void setInstanceId(Long instanceId) { this.instanceId = instanceId; }
    /** 方法说明：获取执行令牌 ID。 */
    public Long getTokenId() { return tokenId; }
    /** 方法说明：设置执行令牌 ID。 */
    public void setTokenId(Long tokenId) { this.tokenId = tokenId; }
    /** 方法说明：获取待激活节点 Key。 */
    public String getNodeKey() { return nodeKey; }
    /** 方法说明：设置待激活节点 Key。 */
    public void setNodeKey(String nodeKey) { this.nodeKey = nodeKey; }
    /** 方法说明：获取续跑预算。 */
    public Integer getBudget() { return budget; }
    /** 方法说明：设置续跑预算。 */
    public void setBudget(Integer budget) { this.budget = budget; }
    /** 方法说明：获取意图状态码。 */
    public Integer getStatus() { return status; }
    /** 方法说明：设置意图状态码。 */
    public void setStatus(Integer status) { this.status = status; }
    /** 方法说明：获取已尝试次数。 */
    public Integer getAttemptCount() { return attemptCount; }
    /** 方法说明：设置已尝试次数。 */
    public void setAttemptCount(Integer attemptCount) { this.attemptCount = attemptCount; }
    /** 方法说明：获取最近一次失败原因。 */
    public String getLastError() { return lastError; }
    /** 方法说明：设置最近一次失败原因。 */
    public void setLastError(String lastError) { this.lastError = lastError; }
    /** 方法说明：获取下次重试时间。 */
    public LocalDateTime getNextRetryAt() { return nextRetryAt; }
    /** 方法说明：设置下次重试时间。 */
    public void setNextRetryAt(LocalDateTime nextRetryAt) { this.nextRetryAt = nextRetryAt; }
    /** 方法说明：获取创建时间。 */
    public LocalDateTime getCreatedAt() { return createdAt; }
    /** 方法说明：设置创建时间。 */
    public void setCreatedAt(LocalDateTime createdAt) { this.createdAt = createdAt; }
    /** 方法说明：获取更新时间。 */
    public LocalDateTime getUpdatedAt() { return updatedAt; }
    /** 方法说明：设置更新时间。 */
    public void setUpdatedAt(LocalDateTime updatedAt) { this.updatedAt = updatedAt; }
}