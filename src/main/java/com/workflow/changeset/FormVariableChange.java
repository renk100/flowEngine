/** 模块说明：流程引擎源码文件 FormVariableChange.java。 */
package com.workflow.changeset;

/**
 * Field-level form variable mutation with old value for conflict-aware withdraw.
 *
 * @param key 变量名
 * @param oldValue 旧值，用于撤回和冲突判断
 * @param newValue 新值
 * @param expectedVersion 变量版本 CAS 期望值
 */
public record FormVariableChange(String key, String oldValue, String newValue, Long expectedVersion) {
}
