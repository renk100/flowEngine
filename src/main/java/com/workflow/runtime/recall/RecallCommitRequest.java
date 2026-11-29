/** 模块说明：封装撤回命令的提交与缓存/路由发布载荷，供 RecallService 复用 KernelCommandSubmitter 管线。 */
package com.workflow.runtime.recall;

import com.workflow.changeset.ChangeSet;
import com.workflow.definition.model.CompiledDefinition;
import com.workflow.runtime.model.ExecutionToken;
import com.workflow.runtime.state.NodeState;

import java.util.List;

/**
 * 撤回事务提交与运行态发布请求。
 */
public record RecallCommitRequest(
        long instanceId,
        ChangeSet changeSet,
        List<NodeState> updatedNodeStates,
        List<ExecutionToken> updatedTokens,
        String newInstanceStatus,
        boolean evictInstanceHolder,
        List<Long> voidedNodeIds,
        List<Long> voidedTaskIds,
        List<RestoredTaskInfo> restoredPendingTasks,
        boolean hasFormVariableChanges,
        CompiledDefinition compiledDefinition) {

    /** 撤回后重新恢复为待办的任务路由与待办源信息。 */
    public record RestoredTaskInfo(long taskId, long nodeId, long tokenId, Long assigneeId) {
    }
}
