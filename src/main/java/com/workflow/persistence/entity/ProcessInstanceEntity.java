/** 模块说明：定义流程实例的持久化实体。 */
package com.workflow.persistence.entity;

import java.time.LocalDateTime;

/**
 * Entity mapped to process_instance database table.
 */
public class ProcessInstanceEntity {
    private Long id;
    /** 所属租户；实例及其所有子表的授权锚点。 */
    private String tenantId;
    private Long processDefId;
    private Integer processDefVersion;
    private Integer status;
    private Long startedBy;
    private String businessKey;
    /** 轻量实例摘要标题（titleTemplate 渲染结果，列表免读 form_data）。 */
    private String summaryTitle;
    /** 流程定义升级后仍缺失待补录的变量列表 JSON。 */
    private String pendingBackfillVars;
    private String variablesJson;
    private Long parentProcessInstanceId;
    private Long parentActivityId;
    private Integer subProcessDepth;
    private LocalDateTime startedAt;
    private LocalDateTime finishedAt;

    /** 方法说明：创建空的流程实例实体。 */
    public ProcessInstanceEntity() {
    }

    /** 方法说明：创建全字段流程实例实体。 */
    public ProcessInstanceEntity(Long id, Long processDefId, Integer processDefVersion, Integer status,
                                 Long startedBy, String variablesJson, LocalDateTime startedAt, LocalDateTime finishedAt) {
        this.id = id;
        this.processDefId = processDefId;
        this.processDefVersion = processDefVersion;
        this.status = status;
        this.startedBy = startedBy;
        this.variablesJson = variablesJson;
        this.startedAt = startedAt;
        this.finishedAt = finishedAt;
    }

    /** 方法说明：读取对象的 `id` 属性，向调用方提供当前运行时数据。 */
    public Long getId() { return id; }
    /** 方法说明：更新对象的 `id` 属性，保持后续处理使用最新运行时数据。 */
    public void setId(Long id) { this.id = id; }
    public String getTenantId() { return tenantId; }
    public void setTenantId(String tenantId) { this.tenantId = tenantId; }
    /** 方法说明：读取对象的 `processDefId` 属性，向调用方提供当前运行时数据。 */
    public Long getProcessDefId() { return processDefId; }
    /** 方法说明：更新对象的 `processDefId` 属性，保持后续处理使用最新运行时数据。 */
    public void setProcessDefId(Long processDefId) { this.processDefId = processDefId; }
    /** 方法说明：读取对象的 `processDefVersion` 属性，向调用方提供当前运行时数据。 */
    public Integer getProcessDefVersion() { return processDefVersion; }
    /** 方法说明：更新对象的 `processDefVersion` 属性，保持后续处理使用最新运行时数据。 */
    public void setProcessDefVersion(Integer processDefVersion) { this.processDefVersion = processDefVersion; }
    /** 方法说明：读取对象的 `status` 属性，向调用方提供当前运行时数据。 */
    public Integer getStatus() { return status; }
    /** 方法说明：更新对象的 `status` 属性，保持后续处理使用最新运行时数据。 */
    public void setStatus(Integer status) { this.status = status; }
    /** 方法说明：读取对象的 `startedBy` 属性，向调用方提供当前运行时数据。 */
    public Long getStartedBy() { return startedBy; }
    /** 方法说明：更新对象的 `startedBy` 属性，保持后续处理使用最新运行时数据。 */
    public void setStartedBy(Long startedBy) { this.startedBy = startedBy; }
    /** 方法说明：读取客户端传入的业务幂等键 `businessKey`。 */
    public String getBusinessKey() { return businessKey; }
    /** 方法说明：设置客户端传入的业务幂等键 `businessKey`。 */
    public void setBusinessKey(String businessKey) { this.businessKey = businessKey; }
    /** 方法说明：读取轻量实例摘要标题 `summaryTitle`。 */
    public String getSummaryTitle() { return summaryTitle; }
    /** 方法说明：设置轻量实例摘要标题 `summaryTitle`。 */
    public void setSummaryTitle(String summaryTitle) { this.summaryTitle = summaryTitle; }
    /** 方法说明：读取流程升级后待补录变量列表 JSON。 */
    public String getPendingBackfillVars() { return pendingBackfillVars; }
    /** 方法说明：设置流程升级后待补录变量列表 JSON。 */
    public void setPendingBackfillVars(String pendingBackfillVars) { this.pendingBackfillVars = pendingBackfillVars; }
    /** 方法说明：读取对象的 `variablesJson` 属性，向调用方提供当前运行时数据。 */
    public String getVariablesJson() { return variablesJson; }
    /** 方法说明：更新对象的 `variablesJson` 属性，保持后续处理使用最新运行时状态。 */
    public void setVariablesJson(String variablesJson) { this.variablesJson = variablesJson; }
    /** 方法说明：读取对象的 `parentProcessInstanceId` 属性，向调用方提供当前运行时数据。 */
    public Long getParentProcessInstanceId() { return parentProcessInstanceId; }
    /** 方法说明：更新对象的 `parentProcessInstanceId` 属性，保持后续处理使用最新运行时状态。 */
    public void setParentProcessInstanceId(Long parentProcessInstanceId) { this.parentProcessInstanceId = parentProcessInstanceId; }
    /** 方法说明：读取对象的 `parentActivityId` 属性，向调用方提供当前运行时数据。 */
    public Long getParentActivityId() { return parentActivityId; }
    /** 方法说明：更新对象的 `parentActivityId` 属性，保持后续处理使用最新运行时状态。 */
    public void setParentActivityId(Long parentActivityId) { this.parentActivityId = parentActivityId; }
    /** 方法说明：读取对象的 `subProcessDepth` 属性，向调用方提供当前运行时数据。 */
    public Integer getSubProcessDepth() { return subProcessDepth; }
    /** 方法说明：更新对象的 `subProcessDepth` 属性，保持后续处理使用最新运行时状态。 */
    public void setSubProcessDepth(Integer subProcessDepth) { this.subProcessDepth = subProcessDepth; }
    /** 方法说明：读取对象的 `startedAt` 属性，向调用方提供当前运行时数据。 */
    public LocalDateTime getStartedAt() { return startedAt; }
    /** 方法说明：更新对象的 `startedAt` 属性，保持后续处理使用最新运行时数据。 */
    public void setStartedAt(LocalDateTime startedAt) { this.startedAt = startedAt; }
    /** 方法说明：读取对象的 `finishedAt` 属性，向调用方提供当前运行时数据。 */
    public LocalDateTime getFinishedAt() { return finishedAt; }
    /** 方法说明：更新对象的 `finishedAt` 属性，保持后续处理使用最新运行时数据。 */
    public void setFinishedAt(LocalDateTime finishedAt) { this.finishedAt = finishedAt; }
}
