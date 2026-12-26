/** 模块说明：用户端个人待办/已办任务视图（扁平字段，附带已读状态与轻量实例摘要）。 */
package com.workflow.api.dto;

import java.time.LocalDateTime;

/**
 * 面向当前登录用户的任务视图；在 {@link TaskView} 基础上附加已读/未读状态与实例摘要标题，列表免读 form_data。
 */
public record MyTaskView(
        Long id,
        Long instanceId,
        Long nodeId,
        String nodeDefKey,
        String nodeName,
        Long assigneeId,
        Integer status,
        Long version,
        LocalDateTime createdAt,
        LocalDateTime finishedAt,
        Long processDefId,
        String processDefKey,
        String processDefName,
        Integer definitionVersion,
        Boolean delegated,
        Long delegatedFromUserId,
        Long delegationRuleId,
        Boolean lockedByExclusiveDelegation,
        Long exclusiveDelegateUserId,
        boolean read,
        LocalDateTime readAt,
        String summaryTitle,
        String instanceStatus,
        Long startedBy) {

    /** 方法说明：由通用 TaskView 派生用户端任务视图。 */
    public static MyTaskView from(TaskView view,
                                  boolean read,
                                  LocalDateTime readAt,
                                  String summaryTitle,
                                  String instanceStatus,
                                  Long startedBy) {
        return new MyTaskView(
                view.id(), view.instanceId(), view.nodeId(), view.nodeDefKey(), view.nodeName(),
                view.assigneeId(), view.status(), view.version(), view.createdAt(), view.finishedAt(),
                view.processDefId(), view.processDefKey(), view.processDefName(), view.definitionVersion(),
                view.delegated(), view.delegatedFromUserId(), view.delegationRuleId(),
                view.lockedByExclusiveDelegation(), view.exclusiveDelegateUserId(),
                read, readAt, summaryTitle, instanceStatus, startedBy);
    }
}
