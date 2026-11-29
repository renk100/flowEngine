/** 模块说明：定义加签和转办产生的任务关系变更，随 ChangeSet 进入 WAL。 */
package com.workflow.changeset;

/**
 * 任务关系持久化变更。
 *
 * @param relationId 关系记录 ID，必须幂等且全局唯一
 * @param parentTaskId 原任务 ID
 * @param childTaskId 新任务 ID
 * @param relationType ADD_SIGN 或 TRANSFER
 * @param position BEFORE/AFTER；TRANSFER 使用 AFTER
 */
public record TaskRelationChange(Long relationId, Long parentTaskId, Long childTaskId,
                                 String relationType, String position) {
}
