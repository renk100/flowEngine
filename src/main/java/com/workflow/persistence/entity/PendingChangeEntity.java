/** 模块说明：流程引擎源码文件 PendingChangeEntity.java。 */
package com.workflow.persistence.entity;

import java.time.LocalDateTime;

/**
 * MyBatis entity mapped to pending_change; id is global LSN.
 */
public class PendingChangeEntity {
    private Long id;
    private Long instanceId;
    private Integer shardKey;
    private String traceId;
    private Integer groupCommitChannel;
    private String changeSetJson;
    private Integer status;
    private Integer crossNodeDispatched;
    private LocalDateTime createdAt;
    private LocalDateTime flushedAt;

/** 方法说明：读取对象的 `id` 属性，向调用方提供当前运行时数据。 */
public Long getId() { return id; }
/** 方法说明：更新对象的 `id` 属性，保持后续处理使用最新运行时状态。 */
public void setId(Long id) { this.id = id; }
/** 方法说明：读取对象的 `instanceId` 属性，向调用方提供当前运行时数据。 */
public Long getInstanceId() { return instanceId; }
/** 方法说明：更新对象的 `instanceId` 属性，保持后续处理使用最新运行时状态。 */
public void setInstanceId(Long instanceId) { this.instanceId = instanceId; }
/** 方法说明：读取对象的 `shardKey` 属性，向调用方提供当前运行时数据。 */
public Integer getShardKey() { return shardKey; }
/** 方法说明：更新对象的 `shardKey` 属性，保持后续处理使用最新运行时状态。 */
public void setShardKey(Integer shardKey) { this.shardKey = shardKey; }
/** 方法说明：读取对象的 `traceId` 属性，向调用方提供当前运行时数据。 */
public String getTraceId() { return traceId; }
/** 方法说明：更新对象的 `traceId` 属性，保持后续处理使用最新运行时状态。 */
public void setTraceId(String traceId) { this.traceId = traceId; }
/** 方法说明：读取对象的 `groupCommitChannel` 属性，向调用方提供当前运行时数据。 */
public Integer getGroupCommitChannel() { return groupCommitChannel; }
/** 方法说明：更新对象的 `groupCommitChannel` 属性，保持后续处理使用最新运行时状态。 */
public void setGroupCommitChannel(Integer groupCommitChannel) { this.groupCommitChannel = groupCommitChannel; }
/** 方法说明：读取对象的 `changeSetJson` 属性，向调用方提供当前运行时数据。 */
public String getChangeSetJson() { return changeSetJson; }
/** 方法说明：更新对象的 `changeSetJson` 属性，保持后续处理使用最新运行时状态。 */
public void setChangeSetJson(String changeSetJson) { this.changeSetJson = changeSetJson; }
/** 方法说明：读取任务当前状态；未登记任务返回默认状态。 */
public Integer getStatus() { return status; }
/** 方法说明：更新任务状态，并同步维护状态计数。 */
public void setStatus(Integer status) { this.status = status; }
/** 方法说明：读取对象的 `crossNodeDispatched` 属性，向调用方提供当前运行时数据。 */
public Integer getCrossNodeDispatched() { return crossNodeDispatched; }
/** 方法说明：更新对象的 `crossNodeDispatched` 属性，保持后续处理使用最新运行时状态。 */
public void setCrossNodeDispatched(Integer crossNodeDispatched) { this.crossNodeDispatched = crossNodeDispatched; }
/** 方法说明：读取对象的 `createdAt` 属性，向调用方提供当前运行时数据。 */
public LocalDateTime getCreatedAt() { return createdAt; }
/** 方法说明：更新对象的 `createdAt` 属性，保持后续处理使用最新运行时状态。 */
public void setCreatedAt(LocalDateTime createdAt) { this.createdAt = createdAt; }
/** 方法说明：读取对象的 `flushedAt` 属性，向调用方提供当前运行时数据。 */
public LocalDateTime getFlushedAt() { return flushedAt; }
/** 方法说明：更新对象的 `flushedAt` 属性，保持后续处理使用最新运行时状态。 */
public void setFlushedAt(LocalDateTime flushedAt) { this.flushedAt = flushedAt; }
}
