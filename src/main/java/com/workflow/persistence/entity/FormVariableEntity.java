/** 模块说明：流程引擎源码文件 FormVariableEntity.java。 */
package com.workflow.persistence.entity;

import java.time.LocalDateTime;

/** MyBatis entity mapped to form_variable. */
public class FormVariableEntity {
    private Long instanceId;
    private String varKey;
    private String varValue;
    private Long version;
    private Long expectedVersion;
    private LocalDateTime updatedAt;

/** 方法说明：读取对象的 `instanceId` 属性，向调用方提供当前运行时数据。 */
public Long getInstanceId() { return instanceId; }
/** 方法说明：更新对象的 `instanceId` 属性，保持后续处理使用最新运行时状态。 */
public void setInstanceId(Long instanceId) { this.instanceId = instanceId; }
/** 方法说明：读取对象的 `varKey` 属性，向调用方提供当前运行时数据。 */
public String getVarKey() { return varKey; }
/** 方法说明：更新对象的 `varKey` 属性，保持后续处理使用最新运行时状态。 */
public void setVarKey(String varKey) { this.varKey = varKey; }
/** 方法说明：读取对象的 `varValue` 属性，向调用方提供当前运行时数据。 */
public String getVarValue() { return varValue; }
/** 方法说明：更新对象的 `varValue` 属性，保持后续处理使用最新运行时状态。 */
public void setVarValue(String varValue) { this.varValue = varValue; }
/** 方法说明：读取对象的 `version` 属性，向调用方提供当前运行时数据。 */
public Long getVersion() { return version; }
/** 方法说明：更新对象的 `version` 属性，保持后续处理使用最新运行时状态。 */
public void setVersion(Long version) { this.version = version; }
/** 方法说明：读取对象的 `expectedVersion` 属性，向调用方提供 CAS 期望版本（为空表示无条件覆盖）。 */
public Long getExpectedVersion() { return expectedVersion; }
/** 方法说明：更新对象的 `expectedVersion` 属性，保持后续处理使用最新运行时状态。 */
public void setExpectedVersion(Long expectedVersion) { this.expectedVersion = expectedVersion; }
/** 方法说明：读取对象的 `updatedAt` 属性，向调用方提供当前运行时数据。 */
public LocalDateTime getUpdatedAt() { return updatedAt; }
/** 方法说明：更新对象的 `updatedAt` 属性，保持后续处理使用最新运行时状态。 */
public void setUpdatedAt(LocalDateTime updatedAt) { this.updatedAt = updatedAt; }
}
