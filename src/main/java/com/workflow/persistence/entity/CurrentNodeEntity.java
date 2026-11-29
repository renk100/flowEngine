/** 模块说明：定义流程实例当前活动节点的持久化实体。 */
package com.workflow.persistence.entity;

import java.time.LocalDateTime;

/**
 * Entity mapped to current_nodes database table.
 */
public class CurrentNodeEntity {
    private Long instanceId;
    private Long nodeId;
    private String nodeDefKey;
    private String status;
    private LocalDateTime activatedAt;

    /** 方法说明：创建空的当前节点实体。 */
    public CurrentNodeEntity() {
    }

    /** 方法说明：创建全字段当前节点实体。 */
    public CurrentNodeEntity(Long instanceId, Long nodeId, String nodeDefKey, String status, LocalDateTime activatedAt) {
        this.instanceId = instanceId;
        this.nodeId = nodeId;
        this.nodeDefKey = nodeDefKey;
        this.status = status;
        this.activatedAt = activatedAt;
    }

    /** 方法说明：读取对象的 `instanceId` 属性，向调用方提供当前运行时数据。 */
    public Long getInstanceId() { return instanceId; }
    /** 方法说明：更新对象的 `instanceId` 属性，保持后续处理使用最新运行时数据。 */
    public void setInstanceId(Long instanceId) { this.instanceId = instanceId; }
    /** 方法说明：读取对象的 `nodeId` 属性，向调用方提供当前运行时数据。 */
    public Long getNodeId() { return nodeId; }
    /** 方法说明：更新对象的 `nodeId` 属性，保持后续处理使用最新运行时数据。 */
    public void setNodeId(Long nodeId) { this.nodeId = nodeId; }
    /** 方法说明：读取对象的 `nodeDefKey` 属性，向调用方提供当前运行时数据。 */
    public String getNodeDefKey() { return nodeDefKey; }
    /** 方法说明：更新对象的 `nodeDefKey` 属性，保持后续处理使用最新运行时数据。 */
    public void setNodeDefKey(String nodeDefKey) { this.nodeDefKey = nodeDefKey; }
    /** 方法说明：读取对象的 `status` 属性，向调用方提供当前运行时数据。 */
    public String getStatus() { return status; }
    /** 方法说明：更新对象的 `status` 属性，保持后续处理使用最新运行时数据。 */
    public void setStatus(String status) { this.status = status; }
    /** 方法说明：读取对象的 `activatedAt` 属性，向调用方提供当前运行时数据。 */
    public LocalDateTime getActivatedAt() { return activatedAt; }
    /** 方法说明：更新对象的 `activatedAt` 属性，保持后续处理使用最新运行时数据。 */
    public void setActivatedAt(LocalDateTime activatedAt) { this.activatedAt = activatedAt; }
}
