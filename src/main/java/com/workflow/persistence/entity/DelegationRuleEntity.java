/** 模块说明：MyBatis 映射的委托规则持久化实体。 */
package com.workflow.persistence.entity;

import java.time.LocalDateTime;

/**
 * 委托规则数据实体。
 *
 * <p>actions 使用逗号分隔的枚举名称存储，转换与合法性判断留在 delegation 领域层，避免 SQL 中
 * 拼接可执行表达式。</p>
 */
public class DelegationRuleEntity {
    private Long id;
    private String tenantId;
    private Long principalUserId;
    private Long delegateUserId;
    private Long processDefId;
    private String actions;
    private Boolean principalCanAct;
    private Boolean enabled;
    private LocalDateTime validFrom;
    private LocalDateTime validTo;
    private LocalDateTime createdAt;
    private LocalDateTime updatedAt;

    public Long getId() { return id; }
    public void setId(Long id) { this.id = id; }
    public String getTenantId() { return tenantId; }
    public void setTenantId(String tenantId) { this.tenantId = tenantId; }
    public Long getPrincipalUserId() { return principalUserId; }
    public void setPrincipalUserId(Long principalUserId) { this.principalUserId = principalUserId; }
    public Long getDelegateUserId() { return delegateUserId; }
    public void setDelegateUserId(Long delegateUserId) { this.delegateUserId = delegateUserId; }
    public Long getProcessDefId() { return processDefId; }
    public void setProcessDefId(Long processDefId) { this.processDefId = processDefId; }
    public String getActions() { return actions; }
    public void setActions(String actions) { this.actions = actions; }
    public Boolean getPrincipalCanAct() { return principalCanAct; }
    public void setPrincipalCanAct(Boolean principalCanAct) { this.principalCanAct = principalCanAct; }
    public Boolean getEnabled() { return enabled; }
    public void setEnabled(Boolean enabled) { this.enabled = enabled; }
    public LocalDateTime getValidFrom() { return validFrom; }
    public void setValidFrom(LocalDateTime validFrom) { this.validFrom = validFrom; }
    public LocalDateTime getValidTo() { return validTo; }
    public void setValidTo(LocalDateTime validTo) { this.validTo = validTo; }
    public LocalDateTime getCreatedAt() { return createdAt; }
    public void setCreatedAt(LocalDateTime createdAt) { this.createdAt = createdAt; }
    public LocalDateTime getUpdatedAt() { return updatedAt; }
    public void setUpdatedAt(LocalDateTime updatedAt) { this.updatedAt = updatedAt; }
}
