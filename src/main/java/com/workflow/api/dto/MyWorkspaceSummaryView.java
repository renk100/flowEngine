/** 模块说明：用户端个人工作台汇总统计视图（不含轮询，操作后定点刷新）。 */
package com.workflow.api.dto;

/**
 * 个人工作台顶部与角标统计。
 */
public record MyWorkspaceSummaryView(
        Long operatorId,
        String tenantId,
        int todoTotal,
        int todoUnread,
        int todoRead,
        int delegatedTodoCount,
        int initiatedRunningCount,
        int ccUnreadCount) {
}
