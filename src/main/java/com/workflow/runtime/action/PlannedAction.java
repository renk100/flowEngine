/** 模块说明：定义 PlannedAction——Planner 产出、PlannedActionApplier 应用的不可变计划动作。 */
package com.workflow.runtime.action;

import com.workflow.common.enums.NodeStatus;
import com.workflow.common.enums.PlannedActionType;
import com.workflow.common.enums.TaskStatus;

/**
 * Immutable planned action produced by planners and applied by PlannedActionApplier.
 *
 * <p>PlannedAction 只描述“要做什么”（改任务、改节点、激活目标节点），
 * 不直接写数据库；由 PlannedActionApplier 在同一 ChangeSet 中落成持久化变更。</p>
 */
public record PlannedAction(
        PlannedActionType type,
        Long taskId,
        TaskStatus taskStatus,
        Long newTaskId,
        Long assigneeId,
        NodeStatus nodeStatus,
        String targetNodeDefKey,
        int chainDepth,
        Object snapshotPayload) {

    /** 方法说明：执行 `markTaskDone` 对应的状态或持久化更新。 */
    public static PlannedAction markTaskDone(Long taskId, TaskStatus newStatus) {
        return new PlannedAction(PlannedActionType.MARK_TASK_DONE, taskId, newStatus, null, null, null, null, 0, null);
    }

    /** 方法说明：执行 `markTaskLateVoid` 对应的状态或持久化更新。 */
    public static PlannedAction markTaskLateVoid(Long taskId) {
        return new PlannedAction(PlannedActionType.MARK_TASK_LATE_VOID, taskId, TaskStatus.VOIDED, null, null, null, null, 0, null);
    }

    /** 方法说明：创建将节点推进到指定终态的计划动作。 */
    public static PlannedAction terminateNode(NodeStatus status) {
        return new PlannedAction(PlannedActionType.TERMINATE_NODE, null, null, null, null, status, null, 0, null);
    }

    /** 方法说明：创建激活目标节点的跨节点计划动作。 */
    public static PlannedAction activateTargetNode(String targetNodeDefKey, int chainDepth) {
        return new PlannedAction(PlannedActionType.ACTIVATE_TARGET_NODE, null, null, null, null, null, targetNodeDefKey, chainDepth, null);
    }

    /** 方法说明：执行 `addTask` 对应的状态或持久化更新。 */
    public static PlannedAction addTask(Long newTaskId, Long assigneeId) {
        return new PlannedAction(PlannedActionType.ADD_TASK, null, null, newTaskId, assigneeId, null, null, 0, null);
    }

    /** 方法说明：创建带原任务关系的前/后加签计划动作。 */
    public static PlannedAction addSignTask(Long parentTaskId, Long newTaskId, Long assigneeId, String position) {
        return new PlannedAction(PlannedActionType.ADD_SIGN_TASK, parentTaskId, null, newTaskId, assigneeId,
                null, position, 0, new TaskRelationSpec("ADD_SIGN", position));
    }

    /** 方法说明：创建转办计划动作，旧任务变为 TRANSFERRED 并生成目标任务。 */
    public static PlannedAction transferTask(Long taskId, Long newTaskId, Long assigneeId) {
        return new PlannedAction(PlannedActionType.TRANSFER_TASK, taskId, null, newTaskId, assigneeId,
                null, "AFTER", 0, new TaskRelationSpec("TRANSFER", "AFTER"));
    }

    /** 任务关系计划动作附带的持久化关系类型和插入位置。 */
    public record TaskRelationSpec(String relationType, String position) {
    }
}
