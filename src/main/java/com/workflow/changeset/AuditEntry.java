/** 模块说明：流程引擎源码文件 AuditEntry.java。 */
package com.workflow.changeset;

/**
 * User-visible audit item emitted by executor.
 *
 * @param nodeId 发生动作的节点
 * @param taskId 关联任务，可为空
 * @param operatorId 操作人，可为空（系统动作）
 * @param action 稳定的审计动作名
 * @param opinion 操作意见
 * @param effective 是否真正改变流程状态
 */
public record AuditEntry(
        Long nodeId,
        Long taskId,
        Long operatorId,
        String action,
        String opinion,
        boolean effective) {
}
