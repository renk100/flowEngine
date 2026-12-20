/** 模块说明：将 PlannedAction 应用到 NodeState 并生成可持久化 ChangeSet。 */
package com.workflow.runtime.applier;

import com.workflow.changeset.AuditEntry;
import com.workflow.changeset.ChangeSet;
import com.workflow.changeset.NodeActivationRecord;
import com.workflow.changeset.NewTask;
import com.workflow.changeset.NodeStatusChange;
import com.workflow.changeset.TaskRelationChange;
import com.workflow.changeset.TaskStatusChange;
import com.workflow.common.enums.NodeStatus;
import com.workflow.common.enums.PlannedActionType;
import com.workflow.common.enums.TaskStatus;
import com.workflow.runtime.action.PlannedAction;
import com.workflow.runtime.state.NodeState;

import java.util.List;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Default PlannedAction applier has no I/O dependency; storage is handled by WAL/WriteBuffer.
 */
public class DefaultPlannedActionApplier implements PlannedActionApplier {
    private static final Logger log = LoggerFactory.getLogger(DefaultPlannedActionApplier.class);

    @Override
    /** 方法说明：按计划动作更新节点内存状态，并生成可写入 WAL 的变更集。 */
    public ChangeSet execute(NodeState state, List<PlannedAction> plannedActions) {
        log.debug("PlannedActionApplier 开始应用计划动作 instanceId={} nodeId={} plannedActionCount={}",
                state.getInstanceId(), state.getNodeId(), plannedActions.size());
        ChangeSet changeSet = new ChangeSet();
        changeSet.setInstanceId(state.getInstanceId());
        changeSet.setNodeId(state.getNodeId());

        for (PlannedAction plannedAction : plannedActions) {
            if (plannedAction.type() == PlannedActionType.MARK_TASK_DONE) {
                TaskStatus oldStatus = state.getStatus(plannedAction.taskId());
                long expectedVersion = state.getTaskVersion(plannedAction.taskId());
                state.setStatus(plannedAction.taskId(), plannedAction.taskStatus());
                state.advanceTaskVersion(plannedAction.taskId());
                changeSet.getTaskChanges().add(new TaskStatusChange(
                        plannedAction.taskId(), oldStatus.code, plannedAction.taskStatus().code, expectedVersion));
                voidDelegationPeerIfPending(state, changeSet, plannedAction.taskId());
            } else if (plannedAction.type() == PlannedActionType.MARK_TASK_LATE_VOID) {
                changeSet.getAuditEntries().add(new AuditEntry(
                        state.getNodeId(), plannedAction.taskId(), null, "LATE_VOID", null, false));
            } else if (plannedAction.type() == PlannedActionType.TERMINATE_NODE) {
                // 节点终态前为同节点仍待办的兄弟任务（OR_SIGN 竞争/REJECT 短路/JUMP/WITHDRAW 等）
                // 生成显式 TaskStatusChange(PENDING -> VOIDED)，保持 NodeState/ChangeSet/DB 一致，
                // 并支持撤回时精准恢复仅因本次终态被自动作废的兄弟任务。
                for (Long siblingId : state.pendingTaskIds()) {
                    long siblingVersion = state.getTaskVersion(siblingId);
                    state.setStatus(siblingId, TaskStatus.VOIDED);
                    state.advanceTaskVersion(siblingId);
                    changeSet.getTaskChanges().add(new TaskStatusChange(
                            siblingId, TaskStatus.PENDING.code, TaskStatus.VOIDED.code, siblingVersion));
                }
                long expectedVersion = state.getVersion();
                state.setTerminated(true);
                state.setVersion(expectedVersion + 1);
                changeSet.setNodeStatusChange(new NodeStatusChange(
                        NodeStatus.PENDING, plannedAction.nodeStatus(), expectedVersion, state.getNodeDefKey(), state.getNodeId()));
            } else if (plannedAction.type() == PlannedActionType.ACTIVATE_TARGET_NODE) {
                changeSet.getNodeActivationRecords().add(new NodeActivationRecord(
                        state.getInstanceId(), plannedAction.targetNodeDefKey(), plannedAction.chainDepth()));
            } else if (plannedAction.type() == PlannedActionType.ADD_TASK) {
                int ordinal = state.registerTask(plannedAction.newTaskId());
                PlannedAction.DelegatedTaskMeta meta = plannedAction.snapshotPayload() instanceof PlannedAction.DelegatedTaskMeta m
                        ? m : null;
                changeSet.getNewTasks().add(new NewTask(
                        plannedAction.newTaskId(), state.getNodeId(), plannedAction.assigneeId(),
                        meta == null ? null : meta.delegatorId(),
                        meta == null ? null : meta.delegationRuleId(),
                        meta == null ? null : meta.peerTaskId()));
                if (meta != null && meta.peerTaskId() != null && state.hasTask(meta.peerTaskId())) {
                    state.registerDelegationPeer(plannedAction.newTaskId(), meta.peerTaskId());
                }
                if (ordinal < 0) {
                    throw new IllegalStateException("Invalid task ordinal");
                }
            } else if (plannedAction.type() == PlannedActionType.ADD_SIGN_TASK
                    || plannedAction.type() == PlannedActionType.ADD_SIGN_DECISION_TASK
                    || plannedAction.type() == PlannedActionType.TRANSFER_TASK) {
                if (plannedAction.taskId() == null || plannedAction.newTaskId() == null || plannedAction.assigneeId() == null) {
                    throw new IllegalArgumentException("task relation plannedAction requires source, target and assignee");
                }
                if (plannedAction.type() == PlannedActionType.TRANSFER_TASK) {
                    TaskStatus oldStatus = state.getStatus(plannedAction.taskId());
                    long expectedVersion = state.getTaskVersion(plannedAction.taskId());
                    state.setStatus(plannedAction.taskId(), TaskStatus.TRANSFERRED);
                    state.advanceTaskVersion(plannedAction.taskId());
                    changeSet.getTaskChanges().add(new TaskStatusChange(
                            plannedAction.taskId(), oldStatus.code, TaskStatus.TRANSFERRED.code, expectedVersion));
                    voidDelegationPeerIfPending(state, changeSet, plannedAction.taskId());
                }
                state.registerTask(plannedAction.newTaskId());
                PlannedAction.TaskRelationSpec spec = (PlannedAction.TaskRelationSpec) plannedAction.snapshotPayload();
                changeSet.getNewTasks().add(new NewTask(
                        plannedAction.newTaskId(), state.getNodeId(), plannedAction.assigneeId(),
                        spec.delegatorId(), spec.delegationRuleId(), null));
                // 加签关系登记进节点状态：策略需要据此等待加签人完成后再终态。
                if (plannedAction.type() == PlannedActionType.ADD_SIGN_TASK) {
                    state.registerAddSignRelation(plannedAction.taskId(), plannedAction.newTaskId(), spec.strategy(),
                            spec.rejectPolicy(), spec.decisionAssigneeId());
                } else if (plannedAction.type() == PlannedActionType.ADD_SIGN_DECISION_TASK) {
                    state.registerAddSignDecisionRelation(plannedAction.taskId(), plannedAction.newTaskId());
                }
                changeSet.addTaskRelationChange(new TaskRelationChange(
                        plannedAction.newTaskId(), plannedAction.taskId(), plannedAction.newTaskId(),
                        spec.relationType(), spec.position(), spec.strategy(),
                        spec.rejectPolicy(), spec.decisionAssigneeId()));
            } else {
                throw new IllegalStateException("Unhandled plannedAction type: " + plannedAction.type());
            }
        }
        log.debug("PlannedActionApplier 应用计划动作完成 instanceId={} nodeId={} taskChanges={} newTasks={} nodeActivationRecords={}",
                state.getInstanceId(), state.getNodeId(), changeSet.getTaskChanges().size(),
                changeSet.getNewTasks().size(), changeSet.getNodeActivationRecords().size());
        return changeSet;
    }

    /** 方法说明：双方均可处理模式下，一方完成/转办时同步将互斥配对的另一条待办作废并写入同一 ChangeSet。 */
    private static void voidDelegationPeerIfPending(NodeState state, ChangeSet changeSet, Long taskId) {
        state.delegationPeerOf(taskId).ifPresent(peerId -> {
            if (state.hasTask(peerId) && state.getStatus(peerId) == TaskStatus.PENDING) {
                long peerExpectedVersion = state.getTaskVersion(peerId);
                state.setStatus(peerId, TaskStatus.VOIDED);
                state.advanceTaskVersion(peerId);
                changeSet.getTaskChanges().add(new TaskStatusChange(
                        peerId, TaskStatus.PENDING.code, TaskStatus.VOIDED.code, peerExpectedVersion));
            }
        });
    }
}
