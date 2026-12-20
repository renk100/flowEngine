/** 模块说明：流程引擎源码文件 AuditEntry.java。 */
package com.workflow.changeset;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

/**
 * User-visible audit item emitted by executor.
 *
 * @param nodeId 发生动作的节点
 * @param taskId 关联任务，可为空
 * @param operatorId 实际操作人，可为空（系统动作）
 * @param action 稳定的审计动作名
 * @param opinion 操作意见
 * @param effective 是否真正改变流程状态
 * @param delegatorId 被代理人用户 ID（委托代办时记录原审批人，可为空）
 * @param delegationRuleId 命中的委托规则 ID（可为空）
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record AuditEntry(
        Long nodeId,
        Long taskId,
        Long operatorId,
        String action,
        String opinion,
        boolean effective,
        Long delegatorId,
        Long delegationRuleId) {

    /** 兼容旧 6 参构造（非委托操作）。 */
    public AuditEntry(Long nodeId, Long taskId, Long operatorId, String action, String opinion, boolean effective) {
        this(nodeId, taskId, operatorId, action, opinion, effective, null, null);
    }
}
