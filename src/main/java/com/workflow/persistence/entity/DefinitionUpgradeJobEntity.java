/** 模块说明：流程定义版本升级任务实体（映射 definition_upgrade_job 表）。 */
package com.workflow.persistence.entity;

import java.time.LocalDateTime;

/** 持久化记录一次 dry-run 预检或正式在途实例迁移任务及其逐实例结果。 */
public class DefinitionUpgradeJobEntity {
    private Long id;
    private String tenantId;
    private String jobKey;
    private Long sourceDefId;
    private int sourceVersion;
    private Long targetDefId;
    private int targetVersion;
    private boolean dryRun;
    private String status;
    private int totalCount;
    private int succeededCount;
    private int failedCount;
    private int incompatibleCount;
    private String resultsJson;
    private Long operatorId;
    private LocalDateTime claimedAt;
    private LocalDateTime createdAt;
    private LocalDateTime finishedAt;

    public Long getId() { return id; }
    public void setId(Long id) { this.id = id; }

    public String getTenantId() { return tenantId; }
    public void setTenantId(String tenantId) { this.tenantId = tenantId; }

    public String getJobKey() { return jobKey; }
    public void setJobKey(String jobKey) { this.jobKey = jobKey; }

    public Long getSourceDefId() { return sourceDefId; }
    public void setSourceDefId(Long sourceDefId) { this.sourceDefId = sourceDefId; }

    public int getSourceVersion() { return sourceVersion; }
    public void setSourceVersion(int sourceVersion) { this.sourceVersion = sourceVersion; }

    public Long getTargetDefId() { return targetDefId; }
    public void setTargetDefId(Long targetDefId) { this.targetDefId = targetDefId; }

    public int getTargetVersion() { return targetVersion; }
    public void setTargetVersion(int targetVersion) { this.targetVersion = targetVersion; }

    public boolean isDryRun() { return dryRun; }
    public void setDryRun(boolean dryRun) { this.dryRun = dryRun; }

    public String getStatus() { return status; }
    public void setStatus(String status) { this.status = status; }

    public int getTotalCount() { return totalCount; }
    public void setTotalCount(int totalCount) { this.totalCount = totalCount; }

    public int getSucceededCount() { return succeededCount; }
    public void setSucceededCount(int succeededCount) { this.succeededCount = succeededCount; }

    public int getFailedCount() { return failedCount; }
    public void setFailedCount(int failedCount) { this.failedCount = failedCount; }

    public int getIncompatibleCount() { return incompatibleCount; }
    public void setIncompatibleCount(int incompatibleCount) { this.incompatibleCount = incompatibleCount; }

    public String getResultsJson() { return resultsJson; }
    public void setResultsJson(String resultsJson) { this.resultsJson = resultsJson; }

    public Long getOperatorId() { return operatorId; }
    public void setOperatorId(Long operatorId) { this.operatorId = operatorId; }

    public LocalDateTime getClaimedAt() { return claimedAt; }
    public void setClaimedAt(LocalDateTime claimedAt) { this.claimedAt = claimedAt; }

    public LocalDateTime getCreatedAt() { return createdAt; }
    public void setCreatedAt(LocalDateTime createdAt) { this.createdAt = createdAt; }

    public LocalDateTime getFinishedAt() { return finishedAt; }
    public void setFinishedAt(LocalDateTime finishedAt) { this.finishedAt = finishedAt; }
}
