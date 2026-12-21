/** 模块说明：在 Holder 未命中时从数据库基线和 WAL 待刷盘变更重建节点状态。 */
package com.workflow.runtime.cache;

import com.workflow.changeset.ChangeSet;
import com.workflow.common.enums.TaskStatus;
import com.workflow.runtime.state.NodeState;
import com.workflow.runtime.state.NodeStateRepository;

import java.util.Objects;

/**
 * Lazy Hydration 的唯一实现边界。
 *
 * 数据库提供已刷盘基线，PendingChangeStore 提供 WAL 已确认但尚未刷盘的增量；
 * 两者按 LSN 顺序合并后才交给 Kernel。Hydrator 不发布 Holder，避免失败命令
 * 在 WAL 确认前污染长期内存状态。
 */
public final class NodeStateHydrator {
    private final NodeStateRepository repository;
    private final PendingChangeStore pendingChangeStore;

    /** 方法说明：创建节点状态懒恢复器。 */
    public NodeStateHydrator(NodeStateRepository repository, PendingChangeStore pendingChangeStore) {
        this.repository = repository;
        this.pendingChangeStore = pendingChangeStore;
    }

    /** 方法说明：恢复数据库基线并追平该实例/节点的待刷盘 ChangeSet。 */
    public NodeState hydrate(Long instanceId, Long nodeId, String nodeDefKey) {
        NodeState state = repository == null
                ? NodeState.freshInit(instanceId, nodeId, nodeDefKey, 1)
                : repository.find(instanceId, nodeId, nodeDefKey)
                .orElseGet(() -> NodeState.freshInit(instanceId, nodeId, nodeDefKey, 1));
        if (pendingChangeStore == null) {
            return state;
        }
        for (ChangeSet pending : pendingChangeStore.getAll(instanceId)) {
            boolean hasPeerLink = false;
            for (var task : pending.getNewTasks()) {
                if (Objects.equals(nodeId, task.nodeId())) {
                    if (!state.hasTask(task.id())) {
                        if (state.isTerminated()) {
                            state.resetTasksForReactivation();
                        }
                        state.registerTask(task.id());
                    }
                    if (task.delegationPeerTaskId() != null) {
                        hasPeerLink = true;
                    }
                }
            }
            if (hasPeerLink) {
                for (var task : pending.getNewTasks()) {
                    if (Objects.equals(nodeId, task.nodeId()) && task.delegationPeerTaskId() != null
                            && state.hasTask(task.id()) && state.hasTask(task.delegationPeerTaskId())) {
                        state.registerDelegationPeer(task.id(), task.delegationPeerTaskId());
                    }
                }
            }
            for (var link : pending.getTaskPeerLinkChanges()) {
                if (link.taskId() != null && link.peerTaskId() != null
                        && state.hasTask(link.taskId()) && state.hasTask(link.peerTaskId())) {
                    state.registerDelegationPeer(link.taskId(), link.peerTaskId());
                }
            }
            for (var change : pending.getTaskChanges()) {
                if (state.hasTask(change.taskId()) || Objects.equals(nodeId, pending.getNodeId())) {
                    if (!state.hasTask(change.taskId())) {
                        state.registerTask(change.taskId());
                    }
                    state.setStatus(change.taskId(), TaskStatus.fromCode(change.newStatus()));
                    state.setTaskVersion(change.taskId(), change.expectedVersion() + 1L);
                }
            }
            for (var relation : pending.getTaskRelationChanges()) {
                if (!Objects.equals(nodeId, pending.getNodeId())
                        || !state.hasTask(relation.parentTaskId()) || !state.hasTask(relation.childTaskId())) {
                    continue;
                }
                if ("ADD_SIGN".equals(relation.relationType())) {
                    state.registerAddSignRelation(relation.parentTaskId(), relation.childTaskId(), relation.strategy(),
                            relation.rejectPolicy(), relation.decisionAssigneeId());
                } else if ("ADD_SIGN_DECISION".equals(relation.relationType())) {
                    state.registerAddSignDecisionRelation(relation.parentTaskId(), relation.childTaskId());
                }
            }
            for (var nodeChange : pending.getNodeStatusChanges()) {
                Long targetNodeId = nodeChange.nodeId() != null ? nodeChange.nodeId() : pending.getNodeId();
                if (Objects.equals(nodeId, targetNodeId)) {
                    state.setVersion(Math.max(state.getVersion(), nodeChange.expectedVersion() + 1L));
                    state.setTerminated(nodeChange.newStatus() != null && nodeChange.newStatus().code != 0);
                }
            }
        }
        return state;
    }
}
