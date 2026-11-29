/** 模块说明：定义父子流程等待关系表的持久化实体。 */
package com.workflow.persistence.entity;

import java.time.LocalDateTime;

/** MyBatis entity mapped to sub_process_relation. */
public class SubProcessRelationEntity {
    private Long id;
    private Long parentInstanceId;
    private Long parentTokenId;
    private Long parentNodeId;
    private String parentNodeDefKey;
    private Long childInstanceId;
    private Long childProcessDefId;
    private Integer childProcessDefVersion;
    private String childProcessKey;
    private String completionCondition;
    private Integer requiredCount;
    private String onErrorPolicy;
    private String writebackVariablesJson;
    private String status;
    private LocalDateTime createdAt;
    private LocalDateTime completedAt;
    private LocalDateTime updatedAt;

    /** 方法说明：读取对象的 `id` 属性，向调用方提供当前运行时数据。 */
    public Long getId() { return id; }
    /** 方法说明：更新对象的 `id` 属性，保持后续处理使用最新运行时状态。 */
    public void setId(Long id) { this.id = id; }
    /** 方法说明：读取对象的 `parentInstanceId` 属性，向调用方提供当前运行时数据。 */
    public Long getParentInstanceId() { return parentInstanceId; }
    /** 方法说明：更新对象的 `parentInstanceId` 属性，保持后续处理使用最新运行时状态。 */
    public void setParentInstanceId(Long parentInstanceId) { this.parentInstanceId = parentInstanceId; }
    /** 方法说明：读取对象的 `parentTokenId` 属性，向调用方提供当前运行时数据。 */
    public Long getParentTokenId() { return parentTokenId; }
    /** 方法说明：更新对象的 `parentTokenId` 属性，保持后续处理使用最新运行时状态。 */
    public void setParentTokenId(Long parentTokenId) { this.parentTokenId = parentTokenId; }
    /** 方法说明：读取对象的 `parentNodeId` 属性，向调用方提供当前运行时数据。 */
    public Long getParentNodeId() { return parentNodeId; }
    /** 方法说明：更新对象的 `parentNodeId` 属性，保持后续处理使用最新运行时状态。 */
    public void setParentNodeId(Long parentNodeId) { this.parentNodeId = parentNodeId; }
    /** 方法说明：读取对象的 `parentNodeDefKey` 属性，向调用方提供当前运行时数据。 */
    public String getParentNodeDefKey() { return parentNodeDefKey; }
    /** 方法说明：更新对象的 `parentNodeDefKey` 属性，保持后续处理使用最新运行时状态。 */
    public void setParentNodeDefKey(String parentNodeDefKey) { this.parentNodeDefKey = parentNodeDefKey; }
    /** 方法说明：读取对象的 `childInstanceId` 属性，向调用方提供当前运行时数据。 */
    public Long getChildInstanceId() { return childInstanceId; }
    /** 方法说明：更新对象的 `childInstanceId` 属性，保持后续处理使用最新运行时状态。 */
    public void setChildInstanceId(Long childInstanceId) { this.childInstanceId = childInstanceId; }
    /** 方法说明：读取对象的 `childProcessDefId` 属性，向调用方提供当前运行时数据。 */
    public Long getChildProcessDefId() { return childProcessDefId; }
    /** 方法说明：更新对象的 `childProcessDefId` 属性，保持后续处理使用最新运行时状态。 */
    public void setChildProcessDefId(Long childProcessDefId) { this.childProcessDefId = childProcessDefId; }
    /** 方法说明：读取对象的 `childProcessDefVersion` 属性，向调用方提供当前运行时数据。 */
    public Integer getChildProcessDefVersion() { return childProcessDefVersion; }
    /** 方法说明：更新对象的 `childProcessDefVersion` 属性，保持后续处理使用最新运行时状态。 */
    public void setChildProcessDefVersion(Integer childProcessDefVersion) { this.childProcessDefVersion = childProcessDefVersion; }
    /** 方法说明：读取对象的 `childProcessKey` 属性，向调用方提供当前运行时数据。 */
    public String getChildProcessKey() { return childProcessKey; }
    /** 方法说明：更新对象的 `childProcessKey` 属性，保持后续处理使用最新运行时状态。 */
    public void setChildProcessKey(String childProcessKey) { this.childProcessKey = childProcessKey; }
    /** 方法说明：读取对象的 `completionCondition` 属性，向调用方提供当前运行时数据。 */
    public String getCompletionCondition() { return completionCondition; }
    /** 方法说明：更新对象的 `completionCondition` 属性，保持后续处理使用最新运行时状态。 */
    public void setCompletionCondition(String completionCondition) { this.completionCondition = completionCondition; }
    /** 方法说明：读取对象的 `requiredCount` 属性，向调用方提供当前运行时数据。 */
    public Integer getRequiredCount() { return requiredCount; }
    /** 方法说明：更新对象的 `requiredCount` 属性，保持后续处理使用最新运行时状态。 */
    public void setRequiredCount(Integer requiredCount) { this.requiredCount = requiredCount; }
    /** 方法说明：读取对象的 `onErrorPolicy` 属性，向调用方提供当前运行时数据。 */
    public String getOnErrorPolicy() { return onErrorPolicy; }
    /** 方法说明：更新对象的 `onErrorPolicy` 属性，保持后续处理使用最新运行时状态。 */
    public void setOnErrorPolicy(String onErrorPolicy) { this.onErrorPolicy = onErrorPolicy; }
    /** 方法说明：读取对象的 `writebackVariablesJson` 属性，向调用方提供当前运行时数据。 */
    public String getWritebackVariablesJson() { return writebackVariablesJson; }
    /** 方法说明：更新对象的 `writebackVariablesJson` 属性，保持后续处理使用最新运行时状态。 */
    public void setWritebackVariablesJson(String writebackVariablesJson) { this.writebackVariablesJson = writebackVariablesJson; }
    /** 方法说明：读取对象的 `status` 属性，向调用方提供当前运行时数据。 */
    public String getStatus() { return status; }
    /** 方法说明：更新对象的 `status` 属性，保持后续处理使用最新运行时状态。 */
    public void setStatus(String status) { this.status = status; }
    /** 方法说明：读取对象的 `createdAt` 属性，向调用方提供当前运行时数据。 */
    public LocalDateTime getCreatedAt() { return createdAt; }
    /** 方法说明：更新对象的 `createdAt` 属性，保持后续处理使用最新运行时状态。 */
    public void setCreatedAt(LocalDateTime createdAt) { this.createdAt = createdAt; }
    /** 方法说明：读取对象的 `completedAt` 属性，向调用方提供当前运行时数据。 */
    public LocalDateTime getCompletedAt() { return completedAt; }
    /** 方法说明：更新对象的 `completedAt` 属性，保持后续处理使用最新运行时状态。 */
    public void setCompletedAt(LocalDateTime completedAt) { this.completedAt = completedAt; }
    /** 方法说明：读取对象的 `updatedAt` 属性，向调用方提供当前运行时数据。 */
    public LocalDateTime getUpdatedAt() { return updatedAt; }
    /** 方法说明：更新对象的 `updatedAt` 属性，保持后续处理使用最新运行时状态。 */
    public void setUpdatedAt(LocalDateTime updatedAt) { this.updatedAt = updatedAt; }
}