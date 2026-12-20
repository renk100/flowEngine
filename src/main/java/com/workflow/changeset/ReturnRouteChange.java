/** 模块说明：定义退回路由状态变更条目，随 ChangeSet/WAL 原子提交。 */
package com.workflow.changeset;

/** 退回路由状态变更（支持直送栈推入/消费、顺序退回清栈、退回开始节点状态记录）。 */
public record ReturnRouteChange(
        long id,
        Long instanceId,
        Long tokenId,
        String returnFromNodeKey,
        String returnToNodeKey,
        String returnMode,
        String assigneeMode,
        String status,
        boolean cancelExistingOnToken) {
}
