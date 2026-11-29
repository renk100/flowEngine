/** 模块说明：审计日志对外 API 视图，兼容原实体字段并补充节点 key、节点名称与任务处理人。 */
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
        Long assigneeId) {
}
