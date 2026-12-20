/** 模块说明：审计日志对外 API 视图，兼容原实体字段并补充节点 key、节点名称、处理人与委托代办元数据。 */
package com.workflow.api.dto;

import java.time.LocalDateTime;

/** 实例审计/审批操作记录视图。 */
public record AuditLogView(
        Long id,
        Long instanceId,
        Long nodeId,
        Long taskId,
        Long operatorId,
        String action,
        String opinion,
        Boolean effective,
        String traceId,
        LocalDateTime createdAt,
        String nodeDefKey,
        String nodeName,
        Long assigneeId,
        Long delegatorId,
        Long delegationRuleId) {

    /** 兼容旧 13 参构造（无委托元数据）。 */
    public AuditLogView(Long id, Long instanceId, Long nodeId, Long taskId, Long operatorId,
                        String action, String opinion, Boolean effective, String traceId,
                        LocalDateTime createdAt, String nodeDefKey, String nodeName, Long assigneeId) {
        this(id, instanceId, nodeId, taskId, operatorId, action, opinion, effective, traceId,
                createdAt, nodeDefKey, nodeName, assigneeId, null, null);
    }
}
