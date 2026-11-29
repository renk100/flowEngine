/** 模块说明：定义流程实例状态 CAS 变更，供撤回和终止动作进入 WAL。 */
package com.workflow.changeset;

/** 实例状态变更；oldStatus 用于阻止重复撤回或旧命令覆盖新状态。 */
public record InstanceStatusChange(String oldStatus, String newStatus) {
}
