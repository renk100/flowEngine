/** 模块说明：任务/动作级撤回执行结果。 */
package com.workflow.runtime.recall;

import java.util.List;

/**
 * 撤回执行结果快照。
 *
 * @param recalled 是否撤回成功
 * @param instanceId 被撤回动作所属的流程实例 ID
 * @param nodeId 恢复到的节点聚合 ID
 * @param taskId 被撤回的源任务 ID
 * @param restoredNodeKey 撤回后 Token 恢复停留的节点 key
 * @param instanceRevived 是否复活了已终态实例（Root End 复活或子流程结束复活）
 * @param canceledChildInstanceIds 级联回滚取消的子流程实例 ID 列表
 */
public record RecallResult(
        boolean recalled,
        long instanceId,
        long nodeId,
        long taskId,
        String restoredNodeKey,
        boolean instanceRevived,
        List<Long> canceledChildInstanceIds) {

    /** 方法说明：确保级联取消的子实例列表不可变。 */
    public RecallResult {
        canceledChildInstanceIds = List.copyOf(canceledChildInstanceIds == null ? List.of() : canceledChildInstanceIds);
    }
}
