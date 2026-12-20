/** 模块说明：定义退回目标节点的审批人解析策略枚举。 */
package com.workflow.common.enums;

/** 退回到前面审批节点时，新任务的审批人来源策略。 */
public enum ReturnAssigneeMode {
    /** 按目标节点静态配置的审批人（若存在动态指派则优先用最新指派）。 */
    CONFIGURED_ASSIGNEES,
    /** 仅派发给目标节点上一轮实际审批通过（APPROVED）的人员；无历史记录时回退配置审批人。 */
    HISTORICAL_APPROVERS
}
