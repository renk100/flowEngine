/** 模块说明：流程引擎源码文件 PlannedActionType.java。 */
package com.workflow.common.enums;

/** Planner 生成、PlannedActionApplier 应用的内部意图；每个意图都必须可序列化进 ChangeSet。 */
public enum PlannedActionType {
    MARK_TASK_DONE,
    ADD_TASK,
    ADD_SIGN_TASK,
    /** 加签拒绝后的最终决定任务；通过/拒绝直接决定节点结果。 */
    ADD_SIGN_DECISION_TASK,
    TRANSFER_TASK,
    TERMINATE_NODE,
    ACTIVATE_TARGET_NODE,
    MARK_TASK_LATE_VOID
}
