/** 模块说明：表单数据不可变修订持久化实体（温层存储，不进入 WAL 大包）。 */
package com.workflow.persistence.entity;

import java.time.LocalDateTime;

/** 映射 {@code form_data} 表。 */
public class FormDataEntity {
    private Long revisionId;
    private String tenantId;
    private Long instanceId;
    private String formKey;
    private Integer formVersion;
    private Long baseRevisionId;
    private String status;
    private String dataJson;
    private String changedFieldsJson;
    private Long taskId;
    private String nodeDefKey;
    private Long createdBy;
    private LocalDateTime claimedAt;
    private LocalDateTime createdAt;
    private LocalDateTime committedAt;

    public Long getRevisionId() { return revisionId; }
    public void setRevisionId(Long revisionId) { this.revisionId = revisionId; }
    public String getTenantId() { return tenantId; }
    public void setTenantId(String tenantId) { this.tenantId = tenantId; }
    public Long getInstanceId() { return instanceId; }
    public void setInstanceId(Long instanceId) { this.instanceId = instanceId; }
    public String getFormKey() { return formKey; }
    public void setFormKey(String formKey) { this.formKey = formKey; }
    public Integer getFormVersion() { return formVersion; }
    public void setFormVersion(Integer formVersion) { this.formVersion = formVersion; }
    public Long getBaseRevisionId() { return baseRevisionId; }
    public void setBaseRevisionId(Long baseRevisionId) { this.baseRevisionId = baseRevisionId; }
    public String getStatus() { return status; }
    public void setStatus(String status) { this.status = status; }
    public String getDataJson() { return dataJson; }
    public void setDataJson(String dataJson) { this.dataJson = dataJson; }
    public String getChangedFieldsJson() { return changedFieldsJson; }
    public void setChangedFieldsJson(String changedFieldsJson) { this.changedFieldsJson = changedFieldsJson; }
    public Long getTaskId() { return taskId; }
    public void setTaskId(Long taskId) { this.taskId = taskId; }
    public String getNodeDefKey() { return nodeDefKey; }
    public void setNodeDefKey(String nodeDefKey) { this.nodeDefKey = nodeDefKey; }
    public Long getCreatedBy() { return createdBy; }
    public void setCreatedBy(Long createdBy) { this.createdBy = createdBy; }
    public LocalDateTime getClaimedAt() { return claimedAt; }
    public void setClaimedAt(LocalDateTime claimedAt) { this.claimedAt = claimedAt; }
    public LocalDateTime getCreatedAt() { return createdAt; }
    public void setCreatedAt(LocalDateTime createdAt) { this.createdAt = createdAt; }
    public LocalDateTime getCommittedAt() { return committedAt; }
    public void setCommittedAt(LocalDateTime committedAt) { this.committedAt = committedAt; }
}
