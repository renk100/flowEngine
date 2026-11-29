/** 模块说明：流程引擎源码文件 ScheduledJobEntity.java。 */
package com.workflow.persistence.entity;

import java.time.LocalDateTime;

/**
 * MyBatis entity mapped to scheduled_job.
 */
public class ScheduledJobEntity {
    private Long id;
    private String jobType;
    private String payloadJson;
    private LocalDateTime scheduledAt;
    private Integer status;
    private Integer attemptCount;
    private Integer maxAttempts;
    private LocalDateTime nextRetryAt;
    /** 领取时间（RUNNING 状态下的租约起点）；claimBatch 的 claimed_at=NOW() 维护，回收扫描据此判定超时。 */
    private LocalDateTime claimedAt;
    private LocalDateTime createdAt;

/** 方法说明：读取对象的 `id` 属性，向调用方提供当前运行时数据。 */
public Long getId() { return id; }
/** 方法说明：更新对象的 `id` 属性，保持后续处理使用最新运行时状态。 */
public void setId(Long id) { this.id = id; }
/** 方法说明：读取对象的 `jobType` 属性，向调用方提供当前运行时数据。 */
public String getJobType() { return jobType; }
/** 方法说明：更新对象的 `jobType` 属性，保持后续处理使用最新运行时状态。 */
public void setJobType(String jobType) { this.jobType = jobType; }
/** 方法说明：读取对象的 `payloadJson` 属性，向调用方提供当前运行时数据。 */
public String getPayloadJson() { return payloadJson; }
/** 方法说明：更新对象的 `payloadJson` 属性，保持后续处理使用最新运行时状态。 */
public void setPayloadJson(String payloadJson) { this.payloadJson = payloadJson; }
/** 方法说明：读取对象的 `scheduledAt` 属性，向调用方提供当前运行时数据。 */
public LocalDateTime getScheduledAt() { return scheduledAt; }
/** 方法说明：更新对象的 `scheduledAt` 属性，保持后续处理使用最新运行时状态。 */
public void setScheduledAt(LocalDateTime scheduledAt) { this.scheduledAt = scheduledAt; }
/** 方法说明：读取任务当前状态；未登记任务返回默认状态。 */
public Integer getStatus() { return status; }
/** 方法说明：更新任务状态，并同步维护状态计数。 */
public void setStatus(Integer status) { this.status = status; }
/** 方法说明：读取对象的 `attemptCount` 属性，向调用方提供当前运行时数据。 */
public Integer getAttemptCount() { return attemptCount; }
/** 方法说明：更新对象的 `attemptCount` 属性，保持后续处理使用最新运行时状态。 */
public void setAttemptCount(Integer attemptCount) { this.attemptCount = attemptCount; }
/** 方法说明：读取对象的 `maxAttempts` 属性，向调用方提供当前运行时数据。 */
public Integer getMaxAttempts() { return maxAttempts; }
/** 方法说明：更新对象的 `maxAttempts` 属性，保持后续处理使用最新运行时状态。 */
public void setMaxAttempts(Integer maxAttempts) { this.maxAttempts = maxAttempts; }
    /** 方法说明：读取对象的 `nextRetryAt` 属性，向调用方提供当前运行时数据。 */
    public LocalDateTime getNextRetryAt() { return nextRetryAt; }
    /** 方法说明：更新对象的 `nextRetryAt` 属性，保持后续处理使用最新运行时状态。 */
    public void setNextRetryAt(LocalDateTime nextRetryAt) { this.nextRetryAt = nextRetryAt; }
    /** 方法说明：读取领取时间（RUNNING 租约起点）。 */
    public LocalDateTime getClaimedAt() { return claimedAt; }
    /** 方法说明：更新领取时间（RUNNING 租约起点）。 */
    public void setClaimedAt(LocalDateTime claimedAt) { this.claimedAt = claimedAt; }
/** 方法说明：读取对象的 `createdAt` 属性，向调用方提供当前运行时数据。 */
public LocalDateTime getCreatedAt() { return createdAt; }
/** 方法说明：更新对象的 `createdAt` 属性，保持后续处理使用最新运行时状态。 */
public void setCreatedAt(LocalDateTime createdAt) { this.createdAt = createdAt; }
}
