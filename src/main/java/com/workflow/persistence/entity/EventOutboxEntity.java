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

    public Long getId() { return id; }
    public void setId(Long id) { this.id = id; }
    public Long getInstanceId() { return instanceId; }
    public void setInstanceId(Long instanceId) { this.instanceId = instanceId; }
    public Long getNodeId() { return nodeId; }
    public void setNodeId(Long nodeId) { this.nodeId = nodeId; }
    public String getEventType() { return eventType; }
    public void setEventType(String eventType) { this.eventType = eventType; }
    public String getSubjectIdsJson() { return subjectIdsJson; }
    public void setSubjectIdsJson(String subjectIdsJson) { this.subjectIdsJson = subjectIdsJson; }
    public String getPayloadJson() { return payloadJson; }
    public void setPayloadJson(String payloadJson) { this.payloadJson = payloadJson; }
    public Long getTriggerLsn() { return triggerLsn; }
    public void setTriggerLsn(Long triggerLsn) { this.triggerLsn = triggerLsn; }
    public Integer getStatus() { return status; }
    public void setStatus(Integer status) { this.status = status; }
    public LocalDateTime getClaimedAt() { return claimedAt; }
    public void setClaimedAt(LocalDateTime claimedAt) { this.claimedAt = claimedAt; }
    public LocalDateTime getCreatedAt() { return createdAt; }
    public void setCreatedAt(LocalDateTime createdAt) { this.createdAt = createdAt; }
}
