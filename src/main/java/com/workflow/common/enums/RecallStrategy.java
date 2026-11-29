/** 模块说明：定义审批节点跨节点撤回（RECALL）时的任务回滚策略枚举。 */
package com.workflow.common.enums;

/** 审批节点撤回策略（仅作用于会签 COUNTERSIGN / 比例签 PERCENTAGE 跨节点撤回）。 */
public enum RecallStrategy {
    /** 仅撤回发起撤回的操作人本人任务及同批自动作废任务，其余已审人员状态保持（默认）。 */
    SELF_ONLY,
    /** 将该审批节点上已审结（通过/驳回/超时）的全部任务及同批作废任务统一撤回为待办。 */
    ALL_NODE_TASKS
}
