/** 模块说明：退回路由状态表（return_route_state）持久化实体。 */
package com.workflow.persistence.entity;

import java.time.LocalDateTime;

/** 记录退回后直送栈及退回至开始节点的等待重提状态。 */
public class ReturnRouteStateEntity {
    private Long id;
    private Long instanceId;
    private Long tokenId;
    private String returnFromNodeKey;
    private String returnToNodeKey;
    private String returnMode;
    private String assigneeMode;
    private String status;
    private Long triggerLsn;
    private LocalDateTime createdAt;
    private LocalDateTime consumedAt;

    /** 方法说明：获取退回路由状态主键。 */
    public Long getId() { return id; }
    /** 方法说明：设置退回路由状态主键。 */
    public void setId(Long id) { this.id = id; }

    /** 方法说明：获取所属流程实例 ID。 */
    public Long getInstanceId() { return instanceId; }
    /** 方法说明：设置所属流程实例 ID。 */
    public void setInstanceId(Long instanceId) { this.instanceId = instanceId; }

    /** 方法说明：获取执行令牌 ID。 */
    public Long getTokenId() { return tokenId; }
    /** 方法说明：设置执行令牌 ID。 */
    public void setTokenId(Long tokenId) { this.tokenId = tokenId; }

    /** 方法说明：获取退回发起节点 Key。 */
    public String getReturnFromNodeKey() { return returnFromNodeKey; }
    /** 方法说明：设置退回发起节点 Key。 */
    public void setReturnFromNodeKey(String returnFromNodeKey) { this.returnFromNodeKey = returnFromNodeKey; }

    /** 方法说明：获取退回目标节点 Key。 */
    public String getReturnToNodeKey() { return returnToNodeKey; }
    /** 方法说明：设置退回目标节点 Key。 */
    public void setReturnToNodeKey(String returnToNodeKey) { this.returnToNodeKey = returnToNodeKey; }

    /** 方法说明：获取退回模式。 */
    public String getReturnMode() { return returnMode; }
    /** 方法说明：设置退回模式。 */
    public void setReturnMode(String returnMode) { this.returnMode = returnMode; }

    /** 方法说明：获取退回后任务处理人模式。 */
    public String getAssigneeMode() { return assigneeMode; }
    /** 方法说明：设置退回后任务处理人模式。 */
    public void setAssigneeMode(String assigneeMode) { this.assigneeMode = assigneeMode; }

    /** 方法说明：获取退回路由状态。 */
    public String getStatus() { return status; }
    /** 方法说明：设置退回路由状态。 */
    public void setStatus(String status) { this.status = status; }

    /** 方法说明：获取触发退回的 LSN。 */
    public Long getTriggerLsn() { return triggerLsn; }
    /** 方法说明：设置触发退回的 LSN。 */
    public void setTriggerLsn(Long triggerLsn) { this.triggerLsn = triggerLsn; }

    /** 方法说明：获取创建时间。 */
    public LocalDateTime getCreatedAt() { return createdAt; }
    /** 方法说明：设置创建时间。 */
    public void setCreatedAt(LocalDateTime createdAt) { this.createdAt = createdAt; }

    /** 方法说明：获取状态被消费的时间。 */
    public LocalDateTime getConsumedAt() { return consumedAt; }
    /** 方法说明：设置状态被消费的时间。 */
    public void setConsumedAt(LocalDateTime consumedAt) { this.consumedAt = consumedAt; }
}