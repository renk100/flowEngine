/** 模块说明：定义加签和转办产生的任务关系变更，随 ChangeSet 进入 WAL。 */
package com.workflow.changeset;

/**
 * 任务关系持久化变更。
 *
 * @param relationId 关系记录 ID，必须幂等且全局唯一
 * @param parentTaskId 原任务 ID
 * @param childTaskId 新任务 ID
 * @param relationType ADD_SIGN、ADD_SIGN_DECISION 或 TRANSFER
 * @param position 历史展示字段 BEFORE/AFTER；TRANSFER 使用 AFTER
 * @param strategy 新加签顺序策略 PARALLEL/BEFORE/AFTER；历史关系为 PARALLEL
 * @param rejectPolicy 拒绝处置 TERMINATE/HANDOFF_TO_ADDER；历史关系为 TERMINATE
 * @param decisionAssigneeId 最终决定任务的处理人，即原加签人
 */
public record TaskRelationChange(Long relationId, Long parentTaskId, Long childTaskId,
                                 String relationType, String position, String strategy,
                                 String rejectPolicy, Long decisionAssigneeId) {
    /** 兼容旧 WAL：旧 position 从未参与状态机，必须按并行加签恢复。 */
    public TaskRelationChange(Long relationId, Long parentTaskId, Long childTaskId,
                              String relationType, String position) {
        this(relationId, parentTaskId, childTaskId, relationType, position,
                "PARALLEL", "TERMINATE", null);
    }

    /** 兼容 V27 WAL。 */
    public TaskRelationChange(Long relationId, Long parentTaskId, Long childTaskId,
                              String relationType, String position, String strategy) {
        this(relationId, parentTaskId, childTaskId, relationType, position,
                strategy, "TERMINATE", null);
    }
}
