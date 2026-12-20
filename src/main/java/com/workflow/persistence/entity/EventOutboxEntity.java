/** 模块说明：定义批量流程事件 Outbox 持久化实体。 */
package com.workflow.persistence.entity;

import java.time.LocalDateTime;

/** 外部通知/事件系统的可靠投递边界；事件先落 MySQL，再由独立消费者发送。 */
public class EventOutboxEntity {
    private Long id;
    private Long instanceId;
    private Long nodeId;
    private String eventType;
    private String subjectIdsJson;
    private String payloadJson;
    private Long triggerLsn;
    private Integer status;
    /** 领取时间（PROCESSING 状态下的租约起点）；由 claimBatch 的 claimed_at=NOW() 维护，回收扫描据此判定超时。 */
    private LocalDateTime claimedAt;
    private LocalDateTime createdAt;

    /** 方法说明：获取事件记录主键。 */
    public Long getId() { return id; }
    /** 方法说明：设置事件记录主键。 */
    public void setId(Long id) { this.id = id; }
    /** 方法说明：获取所属流程实例 ID。 */
    public Long getInstanceId() { return instanceId; }
    /** 方法说明：设置所属流程实例 ID。 */
    public void setInstanceId(Long instanceId) { this.instanceId = instanceId; }
    /** 方法说明：获取产生事件的节点运行 ID。 */
    public Long getNodeId() { return nodeId; }
    /** 方法说明：设置产生事件的节点运行 ID。 */
    public void setNodeId(Long nodeId) { this.nodeId = nodeId; }
    /** 方法说明：获取事件类型。 */
    public String getEventType() { return eventType; }
    /** 方法说明：设置事件类型。 */
    public void setEventType(String eventType) { this.eventType = eventType; }
    /** 方法说明：获取事件订阅主体 ID 列表 JSON。 */
    public String getSubjectIdsJson() { return subjectIdsJson; }
    /** 方法说明：设置事件订阅主体 ID 列表 JSON。 */
    public void setSubjectIdsJson(String subjectIdsJson) { this.subjectIdsJson = subjectIdsJson; }
    /** 方法说明：获取事件负载 JSON。 */
    public String getPayloadJson() { return payloadJson; }
    /** 方法说明：设置事件负载 JSON。 */
    public void setPayloadJson(String payloadJson) { this.payloadJson = payloadJson; }
    /** 方法说明：获取触发事件的 LSN。 */
    public Long getTriggerLsn() { return triggerLsn; }
    /** 方法说明：设置触发事件的 LSN。 */
    public void setTriggerLsn(Long triggerLsn) { this.triggerLsn = triggerLsn; }
    /** 方法说明：获取投递状态码。 */
    public Integer getStatus() { return status; }
    /** 方法说明：设置投递状态码。 */
    public void setStatus(Integer status) { this.status = status; }
    /** 方法说明：获取领取时间（处理中租约起点）。 */
    public LocalDateTime getClaimedAt() { return claimedAt; }
    /** 方法说明：设置领取时间（处理中租约起点）。 */
    public void setClaimedAt(LocalDateTime claimedAt) { this.claimedAt = claimedAt; }
    /** 方法说明：获取创建时间。 */
    public LocalDateTime getCreatedAt() { return createdAt; }
    /** 方法说明：设置创建时间。 */
    public void setCreatedAt(LocalDateTime createdAt) { this.createdAt = createdAt; }
}
