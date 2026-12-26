/** 模块说明：流程实例当前生效的表单修订指针实体。 */
package com.workflow.persistence.entity;

import java.time.LocalDateTime;

/** 映射 {@code form_data_head} 表。 */
public class FormDataHeadEntity {
    private Long instanceId;
    private String tenantId;
    private String formKey;
    private Integer formVersion;
    private Long currentRevisionId;
    private Long updatedLsn;
    private LocalDateTime updatedAt;

    public FormDataHeadEntity() {
    }

    public FormDataHeadEntity(Long instanceId, String tenantId, String formKey,
                              Integer formVersion, Long currentRevisionId, Long updatedLsn) {
        this.instanceId = instanceId;
        this.tenantId = tenantId;
        this.formKey = formKey;
        this.formVersion = formVersion;
        this.currentRevisionId = currentRevisionId;
        this.updatedLsn = updatedLsn;
    }

    public Long getInstanceId() { return instanceId; }
    public void setInstanceId(Long instanceId) { this.instanceId = instanceId; }
    public String getTenantId() { return tenantId; }
    public void setTenantId(String tenantId) { this.tenantId = tenantId; }
    public String getFormKey() { return formKey; }
    public void setFormKey(String formKey) { this.formKey = formKey; }
    public Integer getFormVersion() { return formVersion; }
    public void setFormVersion(Integer formVersion) { this.formVersion = formVersion; }
    public Long getCurrentRevisionId() { return currentRevisionId; }
    public void setCurrentRevisionId(Long currentRevisionId) { this.currentRevisionId = currentRevisionId; }
    public Long getUpdatedLsn() { return updatedLsn; }
    public void setUpdatedLsn(Long updatedLsn) { this.updatedLsn = updatedLsn; }
    public LocalDateTime getUpdatedAt() { return updatedAt; }
    public void setUpdatedAt(LocalDateTime updatedAt) { this.updatedAt = updatedAt; }
}
