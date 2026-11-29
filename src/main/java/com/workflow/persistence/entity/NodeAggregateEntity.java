/** 模块说明：流程引擎源码文件 NodeAggregateEntity.java。 */
package com.workflow.persistence.entity;

import java.time.LocalDateTime;

/**
 * MyBatis entity mapped to node_aggregate.
 */
public class NodeAggregateEntity {
    private Long id;
    private Long instanceId;
    private String nodeDefKey;
    private String signStrategy;
    private Integer expectedCount;
    private Integer status;
    private Long version;
    private Long lastAppliedLsn;
    private LocalDateTime createdAt;
    private LocalDateTime terminatedAt;

/** 方法说明：读取对象的 `id` 属性，向调用方提供当前运行时数据。 */
public Long getId() { return id; }
/** 方法说明：更新对象的 `id` 属性，保持后续处理使用最新运行时状态。 */
public void setId(Long id) { this.id = id; }
/** 方法说明：读取对象的 `instanceId` 属性，向调用方提供当前运行时数据。 */
public Long getInstanceId() { return instanceId; }
/** 方法说明：更新对象的 `instanceId` 属性，保持后续处理使用最新运行时状态。 */
public void setInstanceId(Long instanceId) { this.instanceId = instanceId; }
/** 方法说明：读取对象的 `nodeDefKey` 属性，向调用方提供当前运行时数据。 */
public String getNodeDefKey() { return nodeDefKey; }
/** 方法说明：更新对象的 `nodeDefKey` 属性，保持后续处理使用最新运行时状态。 */
public void setNodeDefKey(String nodeDefKey) { this.nodeDefKey = nodeDefKey; }
/** 方法说明：读取对象的 `signStrategy` 属性，向调用方提供当前运行时数据。 */
public String getSignStrategy() { return signStrategy; }
/** 方法说明：更新对象的 `signStrategy` 属性，保持后续处理使用最新运行时状态。 */
public void setSignStrategy(String signStrategy) { this.signStrategy = signStrategy; }
/** 方法说明：读取对象的 `expectedCount` 属性，向调用方提供当前运行时数据。 */
public Integer getExpectedCount() { return expectedCount; }
/** 方法说明：更新对象的 `expectedCount` 属性，保持后续处理使用最新运行时状态。 */
public void setExpectedCount(Integer expectedCount) { this.expectedCount = expectedCount; }
/** 方法说明：读取任务当前状态；未登记任务返回默认状态。 */
public Integer getStatus() { return status; }
/** 方法说明：更新任务状态，并同步维护状态计数。 */
public void setStatus(Integer status) { this.status = status; }
/** 方法说明：读取对象的 `version` 属性，向调用方提供当前运行时数据。 */
public Long getVersion() { return version; }
/** 方法说明：更新对象的 `version` 属性，保持后续处理使用最新运行时状态。 */
public void setVersion(Long version) { this.version = version; }
/** 方法说明：读取对象的 `lastAppliedLsn` 属性，向调用方提供当前运行时数据。 */
public Long getLastAppliedLsn() { return lastAppliedLsn; }
/** 方法说明：更新对象的 `lastAppliedLsn` 属性，保持后续处理使用最新运行时状态。 */
public void setLastAppliedLsn(Long lastAppliedLsn) { this.lastAppliedLsn = lastAppliedLsn; }
/** 方法说明：读取对象的 `createdAt` 属性，向调用方提供当前运行时数据。 */
public LocalDateTime getCreatedAt() { return createdAt; }
/** 方法说明：更新对象的 `createdAt` 属性，保持后续处理使用最新运行时状态。 */
public void setCreatedAt(LocalDateTime createdAt) { this.createdAt = createdAt; }
/** 方法说明：读取对象的 `terminatedAt` 属性，向调用方提供当前运行时数据。 */
public LocalDateTime getTerminatedAt() { return terminatedAt; }
/** 方法说明：更新对象的 `terminatedAt` 属性，保持后续处理使用最新运行时状态。 */
public void setTerminatedAt(LocalDateTime terminatedAt) { this.terminatedAt = terminatedAt; }
}
