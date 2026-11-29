/** 模块说明：定义流程节点跳转记录的持久化实体。 */
package com.workflow.persistence.entity;

import java.time.LocalDateTime;

/**
 * Entity mapped to node_transition_log database table.
 */
public class NodeTransitionLogEntity {
    private Long id;
    private Long instanceId;
    private String fromNodeDefKey;
    private String toNodeDefKey;
    private String transitionType;
    private Long triggerLsn;
    private LocalDateTime occurredAt;

    /** 方法说明：创建空的节点跳转记录实体。 */
    public NodeTransitionLogEntity() {
    }

    /** 方法说明：创建全字段节点跳转记录实体。 */
    public NodeTransitionLogEntity(Long id, Long instanceId, String fromNodeDefKey, String toNodeDefKey,
                                   String transitionType, Long triggerLsn, LocalDateTime occurredAt) {
        this.id = id;
        this.instanceId = instanceId;
        this.fromNodeDefKey = fromNodeDefKey;
        this.toNodeDefKey = toNodeDefKey;
        this.transitionType = transitionType;
        this.triggerLsn = triggerLsn;
        this.occurredAt = occurredAt;
    }

    /** 方法说明：读取对象的 `id` 属性，向调用方提供当前运行时数据。 */
    public Long getId() { return id; }
    /** 方法说明：更新对象的 `id` 属性，保持后续处理使用最新运行时数据。 */
    public void setId(Long id) { this.id = id; }
    /** 方法说明：读取对象的 `instanceId` 属性，向调用方提供当前运行时数据。 */
    public Long getInstanceId() { return instanceId; }
    /** 方法说明：更新对象的 `instanceId` 属性，保持后续处理使用最新运行时数据。 */
    public void setInstanceId(Long instanceId) { this.instanceId = instanceId; }
    /** 方法说明：读取对象的 `fromNodeDefKey` 属性，向调用方提供当前运行时数据。 */
    public String getFromNodeDefKey() { return fromNodeDefKey; }
    /** 方法说明：更新对象的 `fromNodeDefKey` 属性，保持后续处理使用最新运行时数据。 */
    public void setFromNodeDefKey(String fromNodeDefKey) { this.fromNodeDefKey = fromNodeDefKey; }
    /** 方法说明：读取对象的 `toNodeDefKey` 属性，向调用方提供当前运行时数据。 */
    public String getToNodeDefKey() { return toNodeDefKey; }
    /** 方法说明：更新对象的 `toNodeDefKey` 属性，保持后续处理使用最新运行时数据。 */
    public void setToNodeDefKey(String toNodeDefKey) { this.toNodeDefKey = toNodeDefKey; }
    /** 方法说明：读取对象的 `transitionType` 属性，向调用方提供当前运行时数据。 */
    public String getTransitionType() { return transitionType; }
    /** 方法说明：更新对象的 `transitionType` 属性，保持后续处理使用最新运行时数据。 */
    public void setTransitionType(String transitionType) { this.transitionType = transitionType; }
    /** 方法说明：读取对象的 `triggerLsn` 属性，向调用方提供当前运行时数据。 */
    public Long getTriggerLsn() { return triggerLsn; }
    /** 方法说明：更新对象的 `triggerLsn` 属性，保持后续处理使用最新运行时数据。 */
    public void setTriggerLsn(Long triggerLsn) { this.triggerLsn = triggerLsn; }
    /** 方法说明：读取对象的 `occurredAt` 属性，向调用方提供当前运行时数据。 */
    public LocalDateTime getOccurredAt() { return occurredAt; }
    /** 方法说明：更新对象的 `occurredAt` 属性，保持后续处理使用最新运行时数据。 */
    public void setOccurredAt(LocalDateTime occurredAt) { this.occurredAt = occurredAt; }
}
