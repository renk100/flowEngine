/** 模块说明：实现任务/动作级可逆撤回（RECALL）服务，支持同节点、跨节点、父子流程级联回滚及终态复活。 */
package com.workflow.runtime.recall;

import com.workflow.changeset.ActionRecallRecord;
import com.workflow.changeset.AuditEntry;
import com.workflow.changeset.ChangeSet;
import com.workflow.changeset.CurrentNodeChange;
import com.workflow.changeset.EventChange;
import com.workflow.changeset.ForkGroupRemoval;
import com.workflow.changeset.FormVariableChange;
import com.workflow.changeset.InstanceStatusChange;
import com.workflow.changeset.JoinArrivalChange;
import com.workflow.changeset.NewTask;
import com.workflow.changeset.JoinArrivalRemoval;
import com.workflow.changeset.NodeStatusChange;
import com.workflow.changeset.SubProcessRelationChange;
import com.workflow.changeset.TaskStatusChange;
import com.workflow.changeset.TransitionLogChange;
import com.workflow.common.NodeIdCodec;
import com.workflow.common.VariableCodec;
import com.workflow.common.enums.ActionType;
import com.workflow.common.enums.NodeStatus;
import com.workflow.common.enums.NodeType;
import com.workflow.common.enums.RecallStrategy;
import com.workflow.common.enums.SignStrategyType;
import com.workflow.common.enums.SubProcessCompletionCondition;
import com.workflow.common.enums.SubProcessErrorPolicy;
import com.workflow.common.enums.TaskStatus;
import com.workflow.definition.model.CompiledDefinition;
import com.workflow.definition.model.ExecutionGraphNode;
import com.workflow.instance.WorkflowInstanceView;
import com.workflow.persistence.entity.SubProcessRelationEntity;
import com.workflow.persistence.entity.TaskInstanceEntity;
import com.workflow.persistence.mapper.JoinArrivalMapper;
import com.workflow.persistence.mapper.SubProcessRelationMapper;
import com.workflow.persistence.mapper.TaskInstanceMapper;
import com.workflow.runtime.cache.PendingChangeStore;
import com.workflow.runtime.kernel.DefaultWorkflowKernel;
import com.workflow.runtime.kernel.KernelCommandSubmitter;
import com.workflow.runtime.kernel.WorkflowKernel;
import com.workflow.runtime.model.ExecutionToken;
import com.workflow.runtime.model.TokenState;
import com.workflow.runtime.state.NodeState;
import com.workflow.runtime.subprocess.SubProcessCoordinator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;

/**
 * 任务/动作级可逆撤回服务。
 *
 * <p>核心不变量：仅当目标动作之后的下游产物（后续节点任务、转办/加签派生任务、已启动子流程、
 * 已恢复父流程节点）均未被后续人工/系统动作触碰时才允许撤回；跨实例（父子流程）两阶段校验与
 * 回滚均在调用线程按“先下游子/父实例、再上游源实例”顺序触发分片执行，绝不在分片 Worker
 * 内嵌套提交其他分片，消除同分片/互等死锁风险。</p>
 */
public class RecallService {
    private static final Logger log = LoggerFactory.getLogger(RecallService.class);

    private final KernelCommandSubmitter submitter;
    private final RecallRecordStore recallRecordStore;
    private final SubProcessCoordinator subProcessCoordinator;
    private final SubProcessRelationMapper subProcessRelationMapper;
    private final TaskInstanceMapper taskInstanceMapper;
    private final WorkflowKernel workflowKernel;
    private final LongSupplier idGenerator;
    private JoinArrivalMapper joinArrivalMapper;
    private PendingChangeStore pendingChangeStore;

    /** 方法说明：注入 Join 到达表 Mapper，供撤回校验在内存缺失时回表确认未收敛到达记录。 */
    public void setJoinArrivalMapper(JoinArrivalMapper joinArrivalMapper) {
        this.joinArrivalMapper = joinArrivalMapper;
    }

    /** 方法说明：注入 PendingChangeStore，叠加未落库 JoinArrivalChange / Removal，确保刷盘窗口准确一致。 */
    public void setPendingChangeStore(PendingChangeStore pendingChangeStore) {
        this.pendingChangeStore = pendingChangeStore;
    }

    /** 方法说明：构造轻量撤回服务（适用于无子流程测试）。 */
    public RecallService(KernelCommandSubmitter submitter, RecallRecordStore recallRecordStore) {
        this(submitter, recallRecordStore, null, null, null, null, null);
    }

    /** 方法说明：构造完整撤回服务（含跨子流程协调、关系更新、Fork 组清理与唯一 ID 生成）。 */
    public RecallService(KernelCommandSubmitter submitter,
                         RecallRecordStore recallRecordStore,
                         SubProcessCoordinator subProcessCoordinator,
                         SubProcessRelationMapper subProcessRelationMapper,
                         TaskInstanceMapper taskInstanceMapper,
                         WorkflowKernel workflowKernel,
                         LongSupplier idGenerator) {
        this.submitter = Objects.requireNonNull(submitter, "submitter is required");
        this.recallRecordStore = Objects.requireNonNull(recallRecordStore, "recallRecordStore is required");
        this.subProcessCoordinator = subProcessCoordinator;
        this.subProcessRelationMapper = subProcessRelationMapper;
        this.taskInstanceMapper = taskInstanceMapper;
        this.workflowKernel = workflowKernel;
        this.idGenerator = idGenerator == null
                ? new AtomicLong(System.currentTimeMillis() * 1000L)::incrementAndGet
                : idGenerator;
    }

    /**
     * 方法说明：按任务 ID 执行动作级撤回（支持同节点、跨节点、父回滚子、子完结复活及终态复活）。
     */
    public RecallResult recall(long taskId, String commandId, Long operatorId, String reason) {
        long normalizedOperator = operatorId == null ? 0L : operatorId;
        if (normalizedOperator <= 0L) {
            throw new RecallNotAllowedException("撤回操作必须提供有效的非0操作人身份 taskId=" + taskId);
        }
        // ① 定位仍处于 ACTIVE 的最新操作台账，区分“已撤回”和“无操作记录”
        ActionRecallRecord record = recallRecordStore.findLatestActiveByTaskId(taskId)
                .orElseThrow(() -> {
                    Optional<ActionRecallRecord> latest = recallRecordStore.findLatestByTaskId(taskId);
                    if (latest.isPresent() && "RECALLED".equalsIgnoreCase(latest.get().status())) {
                        return new RecallNotAllowedException("该任务操作已撤回，请勿重复撤回 taskId=" + taskId);
                    }
                    return new RecallNotAllowedException("该任务无可撤回的操作记录 taskId=" + taskId);
                });

        // ② 权限与持久化背压前置校验（允许原操作人、原办理人、委托被代理人及有效单跳代理人）
        Long taskAssigneeId = resolveTaskAssignee(record.instanceId(), taskId);
        Long taskDelegatorId = resolveTaskDelegator(record.instanceId(), taskId);
        submitter.validateRecallPermission(normalizedOperator, taskId, record.instanceId());

        // ③ 校验动作类型、操作人资格（原操作人、任务原办理人或派发被代理人均可撤回，满足委托 A2 语义）、不可逆副作用
        ActionType sourceAction = parseAction(record.action());
        if (!ActionRecallRecord.isRecallableUserAction(sourceAction)) {
            throw new RecallNotAllowedException("不支持撤回该动作类型 action=" + record.action());
        }
        if (record.operatorId() == null || record.operatorId() <= 0L) {
            throw new RecallNotAllowedException("原任务操作缺少有效操作人记录(operatorId=0)，禁止撤回 taskId=" + taskId);
        }
        boolean isOriginalOperator = Objects.equals(record.operatorId(), normalizedOperator);
        boolean isPrincipal = taskAssigneeId != null && Objects.equals(taskAssigneeId, normalizedOperator);
        boolean isDelegator = taskDelegatorId != null && Objects.equals(taskDelegatorId, normalizedOperator);
        if (!isOriginalOperator && !isPrincipal && !isDelegator) {
            throw new RecallNotAllowedException("仅原操作人或任务原办理人可撤回该任务操作 taskId=" + taskId);
        }
        if (record.hasIrreversibleSideEffect()) {
            throw new RecallNotAllowedException("下游已触发不可逆自动节点或并行汇聚，无法撤回 taskId=" + taskId);
        }

        // ④ 拓扑分支 A：该动作启动了独立子流程（Parent -> Child），先级联校验并取消未动过的子流程，再回退父流程；
        //    若中途或父流程回滚失败，按逆序自动执行子流程恢复补偿，避免留下子已取消而父永久等待的半完成态
        if (!record.launchedChildInstanceIds().isEmpty()) {
            verifyParentReadyForChildRollback(record);
            verifyChildrenUntouchedRecursive(record.launchedChildInstanceIds());
            List<Long> canceledChildren = new ArrayList<>();
            List<CanceledChildCompensation> compensations = new ArrayList<>();
            try {
                for (Long childId : record.launchedChildInstanceIds()) {
                    rollbackUntouchedChildRecursive(childId, commandId, canceledChildren, compensations);
                }
                return recallInInstanceShard(record.instanceId(), record, normalizedOperator, reason,
                        false, canceledChildren);
            } catch (RuntimeException error) {
                compensateCanceledChildren(compensations, commandId);
                throw error;
            }
        }

        // ⑤ 拓扑分支 B：子流程终态动作（C1 -> end -> Parent B），先回滚父流程（或抑制在途回调），再复活子流程；
        //    若子流程复活失败，清理抑制标记并对已实际回滚的父流程（及级联祖先/下游子流程）执行逆向补偿恢复
        if (record.instanceTerminated()) {
            Long parentId = resolveParentInstanceId(record.instanceId());
            if (parentId != null) {
                verifyChildTerminalStateBeforeParentRollback(record);
                List<ParentRevivalCompensation> parentCompensations = new ArrayList<>();
                try {
                    rollbackParentForChildRevival(
                            parentId, record.instanceId(), record.actionLsn(), commandId, parentCompensations);
                    return recallInInstanceShard(record.instanceId(), record, normalizedOperator, reason,
                            true, List.of());
                } catch (RuntimeException error) {
                    compensateParentRevivalRollbacks(parentCompensations, commandId);
                    throw error;
                }
            }
        }

        // ⑥ 拓扑分支 C：同实例内撤回（同节点 / 跨节点 / 并行分叉 / Root 终态按配置复活）
        return recallInInstanceShard(record.instanceId(), record, normalizedOperator, reason,
                false, List.of());
    }

    // ────────────────────────────────────────────────────────────────
    // 分支 A 辅助：父流程 A -> 子流程(A1) 的子流程校验与无事件取消
    // ────────────────────────────────────────────────────────────────

    /** 方法说明：在父流程实例分片内确认父流程仍在运行、Token 仍等待该子流程且台账仍有效。 */
    private void verifyParentReadyForChildRollback(ActionRecallRecord parentRecord) {
        submitter.executeInInstanceShard(parentRecord.instanceId(), "recall-precheck-" + parentRecord.id(), () -> {
            ensureRecordStillActive(parentRecord);
            String status = submitter.resolveCurrentInstanceStatus(parentRecord.instanceId());
            if (!"RUNNING".equalsIgnoreCase(status)) {
                throw new RecallNotAllowedException("父流程实例已结束，无法撤回子流程 instanceId=" + parentRecord.instanceId());
            }
            Map<Long, ExecutionToken> tokenById = indexById(submitter.loadInstanceTokens(parentRecord.instanceId()));
            ExecutionToken token = tokenById.get(parentRecord.tokenId());
            if (token == null || !Objects.equals(parentRecord.afterNodeKey(), token.currentNodeKey())
                    || token.tokenState() != TokenState.WAITING) {
                throw new RecallNotAllowedException("父流程已离开子流程等待状态，无法撤回 taskId=" + parentRecord.taskId());
            }
            return true;
        });
    }

    /** 方法说明：逐个递归校验所有待取消子流程均未被后续操作触碰。 */
    private void verifyChildrenUntouchedRecursive(List<Long> childInstanceIds) {
        for (Long childId : childInstanceIds) {
            verifyChildUntouchedRecursive(childId);
        }
    }

    /** 方法说明：先递归校验嵌套子流程，再在子流程所属分片内校验自身未被操作。 */
    private void verifyChildUntouchedRecursive(Long childId) {
        List<Long> nestedChildren = directChildInstances(childId);
        if (!nestedChildren.isEmpty()) {
            verifyChildrenUntouchedRecursive(nestedChildren);
        }
        submitter.executeInInstanceShard(childId, "recall-verify-child-" + childId, () -> {
            verifyUntouchedChildInShard(childId);
            return true;
        });
    }

    /** 方法说明：在分片内确认子流程无活动台账、状态可取消且任务均未进入审批结果状态。 */
    private void verifyUntouchedChildInShard(Long childId) {
        List<ActionRecallRecord> childActions = recallRecordStore.findActiveByInstanceId(childId);
        if (!childActions.isEmpty()) {
            throw new RecallNotAllowedException("子流程内已有后续操作，无法撤回 childInstanceId=" + childId);
        }
        String childStatus = submitter.resolveCurrentInstanceStatus(childId);
        if ("CANCELED".equalsIgnoreCase(childStatus)) {
            // 幂等重入容忍：前一次跨分片撤回已将该未操作子流程置为 CANCELED 时，允许重试继续完成父流程回滚
            return;
        }
        if (!"RUNNING".equalsIgnoreCase(childStatus)) {
            throw new RecallNotAllowedException("子流程已进入后续状态或已结束，无法撤回 childInstanceId=" + childId
                    + ", status=" + childStatus);
        }
        for (ExecutionToken token : submitter.loadInstanceTokens(childId)) {
            if (token.tokenState() != TokenState.ACTIVE && token.tokenState() != TokenState.WAITING) {
                continue;
            }
            if (token.currentNodeKey() == null) {
                continue;
            }
            long nodeId = NodeIdCodec.nodeIdFor(token.tokenId(), token.currentNodeKey());
            NodeState nodeState = submitter.loadNodeStateForRecall(childId, nodeId, token.currentNodeKey());
            if (nodeState.isTerminated()) {
                throw new RecallNotAllowedException("子流程节点已处理，无法撤回 childInstanceId=" + childId);
            }
            for (Long tid : nodeState.allTaskIds()) {
                TaskStatus st = nodeState.getStatus(tid);
                if (st != TaskStatus.PENDING && st != TaskStatus.VOIDED) {
                    throw new RecallNotAllowedException("子流程任务已有审批操作，无法撤回 childInstanceId=" + childId
                            + ", taskId=" + tid + ", status=" + st);
                }
            }
        }
    }

    /**
     * 方法说明：递归取消未被操作的目标子流程及其嵌套子流程，作废未处理任务与 Token，
     * 并记录补偿上下文供父流程回滚失败时恢复。
     */
    private void rollbackUntouchedChildRecursive(Long childId,
                                                 String commandId,
                                                 List<Long> canceledCollector,
                                                 List<CanceledChildCompensation> compensations) {
        List<Long> nestedChildren = directChildInstances(childId);
        // 先递归处理嵌套子流程，再取消当前子流程，确保子节点先于父节点收口
        for (Long grandChildId : nestedChildren) {
            rollbackUntouchedChildRecursive(grandChildId, commandId, canceledCollector, compensations);
        }
        submitter.executeInInstanceShard(childId, commandId + "-cancel-" + childId, () -> {
            verifyUntouchedChildInShard(childId);
            if ("CANCELED".equalsIgnoreCase(submitter.resolveCurrentInstanceStatus(childId))) {
                canceledCollector.add(childId);
                return true;
            }

            ChangeSet cancelCs = new ChangeSet();
            cancelCs.setInstanceId(childId);

            List<NodeState> updatedNodes = new ArrayList<>();
            List<NodeState> preCancelNodeCopies = new ArrayList<>();
            List<Long> voidedNodeIds = new ArrayList<>();
            List<Long> voidedTaskIds = new ArrayList<>();
            List<RecallCommitRequest.RestoredTaskInfo> preCancelPendingTasks = new ArrayList<>();
            // 汇总当前轮待作废待办任务、节点与 Token，供撤销后记录补偿上下文
            List<ExecutionToken> currentTokens = submitter.loadInstanceTokens(childId);
            List<ExecutionToken> updatedTokens = new ArrayList<>();
            Long lastNodeId = null;
            String lastNodeKey = "start";

            // 仅作废仍在活跃作用域节点的待办任务，并把 ACTIVE/WAITING/JOINING Token 标记为 CANCELED
            for (ExecutionToken token : currentTokens) {
                if (token.currentNodeKey() != null && (token.tokenState() == TokenState.ACTIVE
                        || token.tokenState() == TokenState.WAITING)) {
                    long nodeId = NodeIdCodec.nodeIdFor(token.tokenId(), token.currentNodeKey());
                    lastNodeId = nodeId;
                    lastNodeKey = token.currentNodeKey();
                    NodeState ns = submitter.loadNodeStateForRecall(childId, nodeId, token.currentNodeKey());
                    if (!ns.isTerminated() && ns.getTaskCount() > 0) {
                        preCancelNodeCopies.add(ns.copy());
                        Set<Long> pendingIds = new LinkedHashSet<>(ns.pendingTaskIds());
                        Map<Long, Long> assignees = resolveAssignees(childId, nodeId, pendingIds);
                        for (Long tid : pendingIds) {
                            preCancelPendingTasks.add(new RecallCommitRequest.RestoredTaskInfo(
                                    tid, nodeId, token.tokenId(), assignees.get(tid)));
                            long tVer = ns.getTaskVersion(tid);
                            ns.setStatus(tid, TaskStatus.VOIDED);
                            ns.advanceTaskVersion(tid);
                            cancelCs.getTaskChanges().add(new TaskStatusChange(
                                    tid, TaskStatus.PENDING.code, TaskStatus.VOIDED.code, tVer));
                            voidedTaskIds.add(tid);
                        }
                        long nVer = ns.getVersion();
                        ns.setTerminated(true);
                        ns.setVersion(nVer + 1);
                        cancelCs.setNodeStatusChange(new NodeStatusChange(
                                NodeStatus.PENDING, NodeStatus.VOIDED, nVer, token.currentNodeKey(), nodeId));
                        updatedNodes.add(ns);
                        voidedNodeIds.add(nodeId);
                    }
                }
                if (token.tokenState() == TokenState.ACTIVE
                        || token.tokenState() == TokenState.WAITING
                        || token.tokenState() == TokenState.JOINING) {
                    ExecutionToken canceledToken = token.withTokenState(TokenState.CANCELED);
                    cancelCs.replaceTokenSnapshot(canceledToken);
                    updatedTokens.add(canceledToken);
                }
            }
            // 同步把嵌套子流程关系标记为 RECALLED，避免父取消后残留活动关系
            List<SubProcessRelationEntity> nestedRelationsBefore = new ArrayList<>();
            if (!nestedChildren.isEmpty()) {
                LocalDateTime now = LocalDateTime.now();
                for (Long nestedId : nestedChildren) {
                    SubProcessRelationEntity rel = findRelationByChildInstance(nestedId, childId);
                    if (rel != null && !"RECALLED".equals(rel.getStatus())) {
                        nestedRelationsBefore.add(rel);
                        cancelCs.addSubProcessRelationChange(relationWithStatus(rel, "RECALLED", now));
                    }
                }
            }
            // 不发射 SUB_PROCESS_COMPLETED 事件：子流程随上游撤回被直接取消，避免反向再触发父流程恢复
            cancelCs.setInstanceStatusChange(new InstanceStatusChange("RUNNING", "CANCELED"));
            if (lastNodeId != null) {
                cancelCs.setNodeId(lastNodeId);
                cancelCs.setCurrentNodeChange(new CurrentNodeChange(
                        childId, lastNodeId, lastNodeKey, "CANCELED", LocalDateTime.now()));
            }
            cancelCs.getAuditEntries().add(new AuditEntry(
                    lastNodeId == null ? 0L : lastNodeId, null, 0L,
                    "RECALL_CANCEL_CHILD", "上游节点撤回并取消未操作子流程", true));

            // 不发射子流程完成事件，直接以 CANCELED 提交并登记补偿快照
            submitter.commitAndPublishRecall(new RecallCommitRequest(
                    childId, cancelCs, updatedNodes, updatedTokens,
                    "CANCELED", true, voidedNodeIds, voidedTaskIds,
                    List.of(), false, null));
            canceledCollector.add(childId);
            if (compensations != null) {
                compensations.add(new CanceledChildCompensation(
                        childId, preCancelNodeCopies, currentTokens, preCancelPendingTasks,
                        lastNodeId, lastNodeKey, nestedRelationsBefore));
            }
            log.info("撤回级联取消未操作子流程成功 childInstanceId={} voidedTasks={}", childId, voidedTaskIds.size());
            return true;
        });
    }

    /**
     * 方法说明：当父流程回滚失败或多子流程级联取消中途异常时，按逆序对已取消的子流程执行补偿恢复（CANCELED -> RUNNING）。
     */
    private void compensateCanceledChildren(List<CanceledChildCompensation> compensations, String commandId) {
        if (compensations == null || compensations.isEmpty()) {
            return;
        }
        for (int i = compensations.size() - 1; i >= 0; i--) {
            CanceledChildCompensation comp = compensations.get(i);
            try {
                // 在子实例分片内按取消前快照恢复节点/任务/Token/关系状态
                submitter.executeInInstanceShard(comp.childId(), commandId + "-compensate-child-" + comp.childId(), () -> {
                    ChangeSet compCs = new ChangeSet();
                    compCs.setInstanceId(comp.childId());
                    compCs.setInstanceStatusChange(new InstanceStatusChange("CANCELED", "RUNNING"));
                    List<NodeState> restoredNodes = new ArrayList<>();
                    for (NodeState preNode : comp.preCancelNodes()) {
                        NodeState currentNode = submitter.loadNodeStateForRecall(
                                comp.childId(), preNode.getNodeId(), preNode.getNodeDefKey());
                        long nVer = currentNode.getVersion();
                        currentNode.setTerminated(false);
                        currentNode.setVersion(nVer + 1);
                        compCs.setNodeStatusChange(new NodeStatusChange(
                                NodeStatus.VOIDED, NodeStatus.PENDING, nVer,
                                preNode.getNodeDefKey(), preNode.getNodeId()));
                        // 恢复被作废待办任务为 PENDING，并递增版本避免与后续命令冲突
                        for (Long tid : preNode.pendingTaskIds()) {
                            long tVer = currentNode.getTaskVersion(tid);
                            currentNode.setStatus(tid, TaskStatus.PENDING);
                            currentNode.advanceTaskVersion(tid);
                            compCs.getTaskChanges().add(new TaskStatusChange(
                                    tid, TaskStatus.VOIDED.code, TaskStatus.PENDING.code, tVer));
                        }
                        restoredNodes.add(currentNode);
                    }
                    List<ExecutionToken> restoredTokens = new ArrayList<>();
                    for (ExecutionToken preToken : comp.preCancelTokens()) {
                        compCs.replaceTokenSnapshot(preToken);
                        restoredTokens.add(preToken);
                    }
                    for (SubProcessRelationEntity nestedRel : comp.preCancelNestedRelations()) {
                        // 使用 COMPENSATED_CREATED（走 restoreFromRecalled）恢复 RECALLED -> CREATED，避免被 resetToCreated 条件拦截
                        compCs.addSubProcessRelationChange(relationWithStatus(nestedRel, "COMPENSATED_CREATED", null));
                    }
                    if (comp.lastNodeId() != null) {
                        compCs.setNodeId(comp.lastNodeId());
                        compCs.setCurrentNodeChange(new CurrentNodeChange(
                                comp.childId(), comp.lastNodeId(), comp.lastNodeKey(),
                                "ACTIVE", LocalDateTime.now()));
                    }
                    compCs.getAuditEntries().add(new AuditEntry(
                            comp.lastNodeId() == null ? 0L : comp.lastNodeId(), null, 0L,
                            "RECALL_COMPENSATE_CHILD", "父流程撤回失败，补偿恢复已取消子流程为 RUNNING", true));
                    // 解析编译定义供缓存回填，随后提交补偿 ChangeSet 并发布
                    CompiledDefinition childDef = restoredTokens.isEmpty()
                            ? null
                            : submitter.resolveCompiledDefinitionForRecall(comp.childId(), restoredTokens.getFirst());
                    submitter.commitAndPublishRecall(new RecallCommitRequest(
                            comp.childId(), compCs, restoredNodes, restoredTokens,
                            "RUNNING", false, List.of(), List.of(),
                            comp.preCancelPendingTasks(), false, childDef));
                    log.warn("父流程撤回失败，已成功补偿恢复子流程为 RUNNING childInstanceId={}", comp.childId());
                    return true;
                });
            } catch (RuntimeException compError) {
                log.error("补偿恢复已取消子流程失败 childInstanceId={}", comp.childId(), compError);
            }
        }
    }

    // ────────────────────────────────────────────────────────────────
    // 分支 B 辅助：子流程 C1 -> end -> 父流程 B 的父流程校验与回滚
    // ────────────────────────────────────────────────────────────────

    /** 方法说明：确认子流程台账仍有效且实例终态未变化，防止并发完成或撤回导致状态错配。 */
    private void verifyChildTerminalStateBeforeParentRollback(ActionRecallRecord childRecord) {
        submitter.executeInInstanceShard(childRecord.instanceId(), "recall-verify-child-end-" + childRecord.id(), () -> {
            ensureRecordStillActive(childRecord);
            String currentStatus = submitter.resolveCurrentInstanceStatus(childRecord.instanceId());
            if (!Objects.equals(currentStatus == null ? "" : currentStatus.toUpperCase(),
                    childRecord.afterInstanceStatus().toUpperCase())) {
                throw new RecallNotAllowedException("子流程状态已变化，无法撤回复活 childInstanceId="
                        + childRecord.instanceId() + ", status=" + currentStatus);
            }
            return true;
        });
    }

    /**
     * 方法说明：从子流程撤回复活时回滚父流程（若子流程恢复尚未抵达父流程，则校验父仍在等待并抑制旧回调 LSN）；
     * 同时收集逆向补偿上下文，一旦后续子流程复活失败可按逆序完整恢复父流程及级联状态。
     */
    private void rollbackParentForChildRevival(long parentId,
                                               long childId,
                                               long childTerminalLsn,
                                               String commandId,
                                               List<ParentRevivalCompensation> parentCompensations) {
        Optional<ActionRecallRecord> resumeOpt =
                recallRecordStore.findLatestActiveSubProcessResume(parentId, childId);

        if (resumeOpt.isEmpty()) {
            // 父流程尚未消费子流程完成回调：只锁定父等待态、恢复非 CREATED 关系并抑制旧回调 LSN
            submitter.executeInInstanceShard(parentId, commandId + "-suppress-parent-" + childId, () -> {
                String parentStatus = submitter.resolveCurrentInstanceStatus(parentId);
                if (!"RUNNING".equalsIgnoreCase(parentStatus)) {
                    throw new RecallNotAllowedException("主流程已结束且无法回退，子流程不可撤回 parentInstanceId=" + parentId);
                }
                List<ExecutionToken> parentTokens = submitter.loadInstanceTokens(parentId);
                SubProcessRelationEntity rel = findRelationByChildInstance(childId, parentId);
                ExecutionToken waitingParent = findWaitingSubProcessToken(parentTokens, rel);
                if (waitingParent == null) {
                    throw new RecallNotAllowedException("父流程已离开子流程等待节点，无法从子流程撤回 parentInstanceId=" + parentId);
                }
                // REOPENED/COMPENSATED_CREATED 统一折叠为 CREATED，避免旧状态阻断后续恢复
                SubProcessRelationEntity restoredFromRel = null;
                if (rel != null && !"CREATED".equalsIgnoreCase(rel.getStatus())) {
                    String restoreStatus = "RECALLED".equalsIgnoreCase(rel.getStatus())
                            ? "COMPENSATED_CREATED" : "REOPENED";
                    ChangeSet parentCs = new ChangeSet();
                    parentCs.setInstanceId(parentId);
                    parentCs.setNodeId(waitingParent.currentNodeKey() != null
                            ? NodeIdCodec.nodeIdFor(waitingParent.tokenId(), waitingParent.currentNodeKey())
                            : rel.getParentNodeId());
                    parentCs.addSubProcessRelationChange(relationWithStatus(rel, restoreStatus, null));
                    submitter.commitAndPublishRecall(new RecallCommitRequest(
                            parentId, parentCs, List.of(), List.of(), null,
                            false, List.of(), List.of(), List.of(), false, null));
                    restoredFromRel = rel;
                    log.info("子流程撤回时恢复非 CREATED 子流程关系 parentInstanceId={} childInstanceId={} relationRestoredFrom={} restoreStatus={}",
                            parentId, childId, rel.getStatus(), restoreStatus);
                }
                // 登记旧终态 LSN 抑制，防止在途异步完成事件误唤醒父流程
                if (subProcessCoordinator != null) {
                    subProcessCoordinator.suppressCompletion(childId, childTerminalLsn);
                }
                if (parentCompensations != null) {
                    parentCompensations.add(ParentRevivalCompensation.suppressedOnly(
                            parentId, childId, childTerminalLsn, restoredFromRel));
                }
                log.info("子流程回调尚未被父流程消费，已抑制旧完成回调 LSN 并锁定父等待态 parentInstanceId={} childInstanceId={} lsn={}",
                        parentId, childId, childTerminalLsn);
                return true;
            });
            return;
        }

        // 父流程已消费过子流程恢复：需要完整回滚父流程恢复动作并准备逆序补偿
        ActionRecallRecord parentResume = resumeOpt.get();
        if (parentResume.hasIrreversibleSideEffect()) {
            throw new RecallNotAllowedException("父流程下游已触发不可逆自动节点或汇聚，无法从子流程撤回 parentInstanceId=" + parentId);
        }
        // 若父流程恢复后顺带进入了新的子流程，先级联校验并取消那些新子流程（记录补偿以便失败回退）
        List<CanceledChildCompensation> downstreamChildCompensations = new ArrayList<>();
        boolean attachedToParentComp = false;
        try {
            // 父恢复后又启动了新子流程时，先级联校验并取消这些下游子流程
            if (!parentResume.launchedChildInstanceIds().isEmpty()) {
                verifyChildrenUntouchedRecursive(parentResume.launchedChildInstanceIds());
                List<Long> dummyCanceled = new ArrayList<>();
                for (Long nextChildId : parentResume.launchedChildInstanceIds()) {
                    rollbackUntouchedChildRecursive(nextChildId, commandId, dummyCanceled, downstreamChildCompensations);
                }
            }
            // 父流程恢复后已到终态时，递归处理祖父流程或校验 Root 终态撤回开关
            // 若子流程直接让父流程到达 END，先检查祖父流程或 Root allowRecallAfterComplete 配置
            if (parentResume.instanceTerminated()) {
                Long grandParentId = resolveParentInstanceId(parentId);
                if (grandParentId != null) {
                    rollbackParentForChildRevival(
                            grandParentId, parentId, parentResume.actionLsn(), commandId, parentCompensations);
                } else {
                    CompiledDefinition parentDef = resolveDefinitionForInstance(parentId, parentResume.tokenId());
                    if (parentDef == null || !parentDef.allowRecallAfterComplete()) {
                        throw new RecallNotAllowedException("主流程已结束且未开启终态撤回(allowRecallAfterComplete=false)，"
                                + "无法从子流程撤回 parentInstanceId=" + parentId);
                    }
                }
            }

            // 在父实例分片内重新校验状态、下游未触碰后，构造父流程回滚 ChangeSet
            boolean committed = submitter.executeInInstanceShard(parentId, commandId + "-rollback-parent-" + childId, () -> {
                ensureRecordStillActive(parentResume);
                String currentParentStatus = submitter.resolveCurrentInstanceStatus(parentId);
                if (parentResume.instanceTerminated()) {
                    if (!Objects.equals(currentParentStatus == null ? "" : currentParentStatus.toUpperCase(),
                            parentResume.afterInstanceStatus().toUpperCase())) {
                        throw new RecallNotAllowedException("父流程终态已变化，无法从子流程撤回 parentInstanceId=" + parentId);
                    }
                } else if (!"RUNNING".equalsIgnoreCase(currentParentStatus)) {
                    throw new RecallNotAllowedException("父流程状态非运行中，无法从子流程撤回 parentInstanceId="
                            + parentId + ", status=" + currentParentStatus);
                }

                List<ActionRecallRecord> parentActiveRecords = recallRecordStore.findActiveByInstanceId(parentId);
                List<ExecutionToken> preRollbackTokens = submitter.loadInstanceTokens(parentId);
                Map<Long, ExecutionToken> tokenById = indexById(preRollbackTokens);
                verifyCrossNodeDownstreamUntouched(parentId, parentResume, tokenById, parentActiveRecords);

                // 采集父流程回滚前的下游节点快照与待办任务，用于子流程复活失败时逆向恢复父流程
                List<NodeState> preRollbackNodeCopies = new ArrayList<>();
                List<RecallCommitRequest.RestoredTaskInfo> preRollbackPendingTasks = new ArrayList<>();
                Map<Long, NodeState> preNodesById = new LinkedHashMap<>();
                for (ActionRecallRecord.SpawnedTask spawned : parentResume.spawnedTasks()) {
                    NodeState ns = preNodesById.computeIfAbsent(spawned.nodeId(),
                            nid -> submitter.loadNodeStateForRecall(parentId, nid, spawned.nodeDefKey()).copy());
                    preRollbackPendingTasks.add(new RecallCommitRequest.RestoredTaskInfo(
                            spawned.taskId(), spawned.nodeId(), parentResume.tokenId(), spawned.assigneeId()));
                }
                preRollbackNodeCopies.addAll(preNodesById.values());

                ChangeSet parentCs = new ChangeSet();
                parentCs.setInstanceId(parentId);
                parentCs.setNodeId(parentResume.nodeId());

                List<NodeState> updatedNodes = new ArrayList<>();
                List<Long> voidedNodeIds = new ArrayList<>();
                List<Long> voidedTaskIds = new ArrayList<>();
                // 依次处理：作废派生下游、移除 Join 到达、回滚变量、恢复 Token 到等待态
                voidSpawnedDownstream(parentId, parentResume, parentCs, updatedNodes, voidedNodeIds, voidedTaskIds);
                appendJoinArrivalRemovals(parentId, parentResume, parentCs);
                rollbackFormVariablesIfNotOverwritten(parentId, parentResume, parentCs);
                Map<String, FormVariableChange> rolledBackVarChanges = Map.copyOf(parentCs.getFormVarChanges());

                List<ExecutionToken> updatedTokens = new ArrayList<>();
                restoreTokensToPreActionState(parentResume, TokenState.WAITING, tokenById, parentCs, updatedTokens);

                // 父流程曾在恢复后终态化时，将其复活为 RUNNING 并作废终态自动节点
                if (parentResume.instanceTerminated()) {
                    parentCs.setInstanceStatusChange(new InstanceStatusChange(
                            parentResume.afterInstanceStatus(), "RUNNING"));
                    voidTerminalAutoNodeIfPresent(parentId, parentResume, parentCs, updatedNodes);
                }
                // 将父子关系重置为 REOPENED，并取消父流程恢复后新启动的下游子流程关系
                SubProcessRelationEntity rel = findRelationByChildInstance(childId, parentId);
                if (rel != null) {
                    parentCs.addSubProcessRelationChange(relationWithStatus(rel, "REOPENED", null));
                }
                List<SubProcessRelationEntity> downstreamRelationsBefore = new ArrayList<>();
                if (!parentResume.launchedChildInstanceIds().isEmpty()) {
                    LocalDateTime now = LocalDateTime.now();
                    for (Long downstreamChildId : parentResume.launchedChildInstanceIds()) {
                        SubProcessRelationEntity downstreamRel =
                                findRelationByChildInstance(downstreamChildId, parentId);
                        if (downstreamRel != null && !"RECALLED".equals(downstreamRel.getStatus())) {
                            downstreamRelationsBefore.add(downstreamRel);
                            parentCs.addSubProcessRelationChange(
                                    relationWithStatus(downstreamRel, "RECALLED", now));
                        }
                    }
                }

                parentCs.addRecalledRecordId(parentResume.id());
                parentCs.setCurrentNodeChange(new CurrentNodeChange(
                        parentId, parentResume.nodeId(), parentResume.beforeNodeKey(),
                        "WAITING", LocalDateTime.now()));
                if (!Objects.equals(parentResume.afterNodeKey(), parentResume.beforeNodeKey())) {
                    parentCs.addTransitionLogChange(new TransitionLogChange(
                            idGenerator.getAsLong(), parentId, parentResume.afterNodeKey(),
                            parentResume.beforeNodeKey(), "RECALL", LocalDateTime.now()));
                }
                parentCs.getAuditEntries().add(new AuditEntry(
                        parentResume.nodeId(), null, 0L,
                        "RECALL_ROLLBACK_PARENT", "子流程撤回复活，父流程回退至子流程等待节点", true));

                ExecutionToken baseToken = tokenById.get(parentResume.tokenId());
                CompiledDefinition parentDef = baseToken == null
                        ? null : submitter.resolveCompiledDefinitionForRecall(parentId, baseToken);
                // 提交父流程回滚并清理 Kernel Join 到达，随后抑制子流程旧完成回调并登记补偿快照
                submitter.commitAndPublishRecall(new RecallCommitRequest(
                        parentId, parentCs, updatedNodes, updatedTokens,
                        parentResume.instanceTerminated() ? "RUNNING" : null,
                        false, voidedNodeIds, voidedTaskIds, List.of(),
                        !parentCs.getFormVarChanges().isEmpty(), parentDef));
                evictJoinArrivalsInKernel(parentId, parentResume);
                if (subProcessCoordinator != null) {
                    subProcessCoordinator.suppressCompletion(childId, childTerminalLsn);
                }
                if (parentCompensations != null) {
                    parentCompensations.add(new ParentRevivalCompensation(
                            parentId, childId, childTerminalLsn, false, parentResume,
                            currentParentStatus, preRollbackNodeCopies, preRollbackTokens,
                            preRollbackPendingTasks, rolledBackVarChanges, rel,
                            downstreamRelationsBefore, downstreamChildCompensations));
                }
                log.info("子流程撤回触发父流程回滚成功 parentInstanceId={} childInstanceId={} backToNode={} parentRevived={}",
                        parentId, childId, parentResume.beforeNodeKey(), parentResume.instanceTerminated());
                return true;
            });
            attachedToParentComp = committed && parentCompensations != null;
        } catch (RuntimeException error) {
            // 父回滚未成功附加补偿上下文时，先补偿已取消的下游子流程再抛出原异常
            if (!attachedToParentComp && !downstreamChildCompensations.isEmpty()) {
                compensateCanceledChildren(downstreamChildCompensations, commandId);
            }
            throw error;
        }
    }

    /**
     * 方法说明：子流程复活失败时，按逆序回退已执行的父流程回滚与完成回调抑制，消除父永久 WAITING 的半完成态。
     */
    private void compensateParentRevivalRollbacks(List<ParentRevivalCompensation> compensations, String commandId) {
        if (compensations == null || compensations.isEmpty()) {
            return;
        }
        // 逆序遍历补偿：先恢复被抑制的回调与关系，再还原完整父流程回滚
        for (int i = compensations.size() - 1; i >= 0; i--) {
            ParentRevivalCompensation comp = compensations.get(i);
            // 清理回调抑制标记，使后续正常完成事件可再次生效
            if (subProcessCoordinator != null) {
                subProcessCoordinator.clearSuppressedCompletion(comp.childId(), comp.childTerminalLsn());
            }
            // 仅抑制场景：仅需恢复之前非 CREATED 的父子关系状态
            if (comp.suppressedOnly()) {
                SubProcessRelationEntity prevRel = comp.previousRelation();
                if (prevRel != null && !"CREATED".equalsIgnoreCase(prevRel.getStatus())) {
                    try {
                        submitter.executeInInstanceShard(comp.parentId(),
                                commandId + "-compensate-parent-rel-" + comp.childId(), () -> {
                            ChangeSet relCompCs = new ChangeSet();
                            relCompCs.setInstanceId(comp.parentId());
                            relCompCs.setNodeId(prevRel.getParentNodeId());
                            LocalDateTime restoredCompletedAt = prevRel.getCompletedAt() != null
                                    ? prevRel.getCompletedAt() : LocalDateTime.now();
                            relCompCs.addSubProcessRelationChange(
                                    relationWithStatus(prevRel, prevRel.getStatus(), restoredCompletedAt));
                            submitter.commitAndPublishRecall(new RecallCommitRequest(
                                    comp.parentId(), relCompCs, List.of(), List.of(), null,
                                    false, List.of(), List.of(), List.of(), false, null));
                            return true;
                        });
                    } catch (RuntimeException relCompError) {
                        log.error("子流程复活失败后回退关系状态失败 parentInstanceId={} childInstanceId={} targetStatus={}",
                                comp.parentId(), comp.childId(), prevRel.getStatus(), relCompError);
                    }
                }
                continue;
            }
            // 完整回滚场景：按回滚前快照恢复节点、任务、变量、Token、状态与关系
            ActionRecallRecord resume = comp.parentResume();
            try {
                submitter.executeInInstanceShard(comp.parentId(),
                        commandId + "-compensate-parent-" + comp.parentId(), () -> {
                    ChangeSet compCs = new ChangeSet();
                    compCs.setInstanceId(comp.parentId());
                    compCs.setNodeId(resume.nodeId());

                    // 重开被回滚关闭的节点并恢复原待办任务与任务版本
                    List<NodeState> restoredNodes = new ArrayList<>();
                    for (NodeState preNode : comp.preRollbackNodes()) {
                        NodeState currentNode = submitter.loadNodeStateForRecall(
                                comp.parentId(), preNode.getNodeId(), preNode.getNodeDefKey());
                        if (currentNode.isTerminated() && !preNode.isTerminated()) {
                            long nVer = currentNode.getVersion();
                            currentNode.setTerminated(false);
                            currentNode.setVersion(nVer + 1);
                            compCs.setNodeStatusChange(new NodeStatusChange(
                                    NodeStatus.VOIDED, NodeStatus.PENDING, nVer,
                                    preNode.getNodeDefKey(), preNode.getNodeId()));
                        }
                        for (Long tid : preNode.pendingTaskIds()) {
                            long tVer = currentNode.getTaskVersion(tid);
                            currentNode.setStatus(tid, TaskStatus.PENDING);
                            currentNode.advanceTaskVersion(tid);
                            compCs.getTaskChanges().add(new TaskStatusChange(
                                    tid, TaskStatus.VOIDED.code, TaskStatus.PENDING.code, tVer));
                        }
                        restoredNodes.add(currentNode);
                    }
                    for (FormVariableChange rolledBack : comp.rolledBackVarChanges().values()) {
                        compCs.addFormVariableChange(new FormVariableChange(
                                rolledBack.key(), rolledBack.newValue(), rolledBack.oldValue(), null));
                    }
                    List<ExecutionToken> restoredTokens = new ArrayList<>();
                    for (ExecutionToken preToken : comp.preRollbackTokens()) {
                        compCs.replaceTokenSnapshot(preToken);
                        restoredTokens.add(preToken);
                    }
                    // 还原父流程原终态及关系完成时间
                    String targetParentStatus = null;
                    if (resume.instanceTerminated() && comp.previousParentStatus() != null) {
                        targetParentStatus = comp.previousParentStatus();
                        compCs.setInstanceStatusChange(new InstanceStatusChange(
                                "RUNNING", comp.previousParentStatus()));
                    }
                    if (comp.previousRelation() != null) {
                        String prevRelStatus = comp.previousRelation().getStatus() == null
                                ? "COMPLETED" : comp.previousRelation().getStatus();
                        LocalDateTime completedAt = comp.previousRelation().getCompletedAt() == null
                                ? LocalDateTime.now() : comp.previousRelation().getCompletedAt();
                        compCs.addSubProcessRelationChange(
                                relationWithStatus(comp.previousRelation(), prevRelStatus, completedAt));
                    }
                    for (SubProcessRelationEntity downstreamRel : comp.downstreamRelationsBefore()) {
                        // 使用 COMPENSATED_CREATED（走 restoreFromRecalled）恢复 RECALLED -> CREATED，避免被 resetToCreated 条件拦截
                        compCs.addSubProcessRelationChange(
                                relationWithStatus(downstreamRel, "COMPENSATED_CREATED", null));
                    }
                    // 回补父流程回滚前的 Join 到达并重新登记撤回台账
                    for (ActionRecallRecord.JoinArrivalSnapshot arrival : resume.joinArrivals()) {
                        compCs.getJoinArrivals().add(new JoinArrivalChange(
                                comp.parentId(), arrival.joinNodeKey(), arrival.tokenId()));
                    }
                    long afterNodeId = NodeIdCodec.nodeIdFor(resume.tokenId(), resume.afterNodeKey());
                    compCs.setCurrentNodeChange(new CurrentNodeChange(
                            comp.parentId(), afterNodeId, resume.afterNodeKey(),
                            resume.instanceTerminated() ? comp.previousParentStatus() : "ACTIVE",
                            LocalDateTime.now()));
                    compCs.addReactivatedRecordId(resume.id());
                    compCs.addActionRecallRecord(resume.withStatus("ACTIVE"));
                    compCs.getAuditEntries().add(new AuditEntry(
                            resume.nodeId(), null, 0L,
                            "RECALL_COMPENSATE_PARENT", "子流程撤回复活失败，补偿还原父流程回滚前状态", true));

                    CompiledDefinition parentDef = restoredTokens.isEmpty()
                            ? null
                            : submitter.resolveCompiledDefinitionForRecall(comp.parentId(), restoredTokens.getFirst());
                    submitter.commitAndPublishRecall(new RecallCommitRequest(
                            comp.parentId(), compCs, restoredNodes, restoredTokens,
                            targetParentStatus, resume.instanceTerminated(),
                            List.of(), List.of(), comp.preRollbackPendingTasks(),
                            !compCs.getFormVarChanges().isEmpty(), parentDef));
                    // 同步恢复内核内存中的 Join 半汇聚到达
                    if (!resume.joinArrivals().isEmpty() && workflowKernel instanceof DefaultWorkflowKernel defaultKernel) {
                        for (ActionRecallRecord.JoinArrivalSnapshot arrival : resume.joinArrivals()) {
                            defaultKernel.seedJoinArrival(
                                    comp.parentId(), arrival.joinNodeKey(), arrival.tokenId());
                        }
                    }
                    log.warn("子流程撤回复活失败，已成功补偿还原父流程状态 parentInstanceId={} childInstanceId={}",
                            comp.parentId(), comp.childId());
                    return true;
                });
            } catch (RuntimeException compError) {
                log.error("补偿还原父流程状态失败 parentInstanceId={} childInstanceId={}",
                        comp.parentId(), comp.childId(), compError);
            }
            // 补偿还原父流程后，再补偿其下游已取消子流程
            compensateCanceledChildren(comp.canceledDownstreamChildren(), commandId);
        }
    }

    // ────────────────────────────────────────────────────────────────
    // 核心单实例分片内撤回（覆盖同节点 / 跨节点 / 复活）
    // ────────────────────────────────────────────────────────────────

    /**
     * 方法说明：在实例所属分片内执行撤回核心流程：重新校验状态与下游未被触碰，
     * 构造还原任务/令牌/变量/关系的原子 ChangeSet 并提交发布。
     */
    private RecallResult recallInInstanceShard(long instanceId,
                                               ActionRecallRecord record,
                                               long operatorId,
                                               String reason,
                                               boolean allowTerminalWithoutFlag,
                                               List<Long> canceledChildren) {
        return submitter.executeInInstanceShard(instanceId, "recall-exec-" + record.id(), () -> {
            // ① 并发安全再校验：分片队列排队期间记录可能已被其他撤回消费
            ensureRecordStillActive(record);

            Map<Long, ExecutionToken> tokenById = indexById(submitter.loadInstanceTokens(instanceId));
            ExecutionToken currentToken = tokenById.get(record.tokenId());
            if (currentToken == null) {
                throw new RecallNotAllowedException("流程 Token 不存在，无法撤回 instanceId=" + instanceId);
            }
            CompiledDefinition compiledDef = submitter.resolveCompiledDefinitionForRecall(instanceId, currentToken);

            // ② 实例状态与终态可撤回配置校验
            String currentStatus = submitter.resolveCurrentInstanceStatus(instanceId);
            if (record.instanceTerminated()) {
                if (!Objects.equals(currentStatus == null ? "" : currentStatus.toUpperCase(),
                        record.afterInstanceStatus().toUpperCase())) {
                    throw new RecallNotAllowedException("流程实例状态已变化，无法撤回 instanceId=" + instanceId
                            + ", status=" + currentStatus);
                }
                if (!allowTerminalWithoutFlag && (compiledDef == null || !compiledDef.allowRecallAfterComplete())) {
                    throw new RecallNotAllowedException(
                            "流程实例已结束，当前流程定义未开启终态撤回(allowRecallAfterComplete=false)");
                }
            } else if (!"RUNNING".equalsIgnoreCase(currentStatus)) {
                throw new RecallNotAllowedException("流程实例已结束，无法撤回当前动作 instanceId=" + instanceId);
            }

            // ③ 下游未被触碰校验（含未完结 downstream task 被转办/加签的 ACTIVE 台账检测）
            List<ActionRecallRecord> activeRecords = recallRecordStore.findActiveByInstanceId(instanceId);
            if (!record.nodeTerminated() && record.launchedChildInstanceIds().isEmpty()) {
                verifySameNodeDownstreamUntouched(instanceId, record, currentToken, activeRecords);
            } else {
                verifyCrossNodeDownstreamUntouched(instanceId, record, tokenById, activeRecords);
            }

            // ④ 构造原子撤回 ChangeSet
            ChangeSet changeSet = new ChangeSet();
            changeSet.setInstanceId(instanceId);
            changeSet.setNodeId(record.nodeId());

            List<NodeState> updatedNodeStates = new ArrayList<>();
            List<Long> voidedNodeIds = new ArrayList<>();
            List<Long> voidedTaskIds = new ArrayList<>();
            List<RecallCommitRequest.RestoredTaskInfo> restoredTasks = new ArrayList<>();

            // (a) 加载源节点状态并在跨节点/节点终态撤回时重开节点
            NodeState sourceState = submitter.loadNodeStateForRecall(instanceId, record.nodeId(), record.nodeDefKey());
            if (record.nodeTerminated()) {
                long expectedNodeVer = sourceState.getVersion();
                NodeStatus oldNodeStatus = inferClosedNodeStatus(record.action());
                sourceState.setTerminated(false);
                sourceState.setVersion(expectedNodeVer + 1);
                changeSet.setNodeStatusChange(new NodeStatusChange(
                        oldNodeStatus, NodeStatus.PENDING, expectedNodeVer,
                        record.nodeDefKey(), record.nodeId()));
            }

            // (b) 反向还原源任务状态及同批被自动作废的兄弟任务；若配置为 ALL_NODE_TASKS 且跨节点撤回，同步回滚同节点其余已审结任务
            Set<Long> tasksNeedingAssignees = new LinkedHashSet<>();
            Set<Long> handledTaskIds = new LinkedHashSet<>();
            for (ActionRecallRecord.TaskTransition t : record.taskTransitions()) {
                TaskStatus expectedCurrent = TaskStatus.fromCode(t.newStatus());
                TaskStatus targetOld = TaskStatus.fromCode(t.oldStatus());
                // 双方可办委托的一方完成时，另一个配对任务会被同一 ChangeSet 自动作废。
                // 撤回不能把该“竞争失败方”也恢复为待办，否则一个签核槽位会重新出现两人可同时办理。
                boolean isAutoVoidedDelegationPeer = t.taskId() != record.taskId()
                        && Objects.equals(resolveDelegationPeerTaskId(instanceId, t.taskId(), sourceState), record.taskId());
                if (isAutoVoidedDelegationPeer) {
                    log.debug("撤回保留委托互斥配对任务作废状态 instanceId={} actionTaskId={} peerTaskId={}",
                            instanceId, record.taskId(), t.taskId());
                    handledTaskIds.add(t.taskId());
                    continue;
                }
                long tVer = sourceState.getTaskVersion(t.taskId());
                if (sourceState.getStatus(t.taskId()) != expectedCurrent) {
                    throw new RecallNotAllowedException("任务当前状态已变化，无法撤回 taskId=" + t.taskId());
                }
                sourceState.setStatus(t.taskId(), targetOld);
                sourceState.advanceTaskVersion(t.taskId());
                changeSet.getTaskChanges().add(new TaskStatusChange(
                        t.taskId(), expectedCurrent.code, targetOld.code, tVer));
                handledTaskIds.add(t.taskId());
                if (targetOld == TaskStatus.PENDING) {
                    tasksNeedingAssignees.add(t.taskId());
                }
            }

            RecallStrategy recallStrategy = resolveNodeRecallStrategy(compiledDef, record.nodeDefKey());
            List<ActionRecallRecord> peerRecordsToRecall = List.of();
            if (record.nodeTerminated() && recallStrategy == RecallStrategy.ALL_NODE_TASKS) {
                Set<Long> extraResetTaskIds = new LinkedHashSet<>();
                for (Long tid : sourceState.allTaskIds()) {
                    if (handledTaskIds.contains(tid)) {
                        continue;
                    }
                    TaskStatus st = sourceState.getStatus(tid);
                    if (st == TaskStatus.APPROVED
                            || st == TaskStatus.REJECTED
                            || st == TaskStatus.TIMEOUT_HANDLED) {
                        long tVer = sourceState.getTaskVersion(tid);
                        sourceState.setStatus(tid, TaskStatus.PENDING);
                        sourceState.advanceTaskVersion(tid);
                        changeSet.getTaskChanges().add(new TaskStatusChange(
                                tid, st.code, TaskStatus.PENDING.code, tVer));
                        tasksNeedingAssignees.add(tid);
                        extraResetTaskIds.add(tid);
                    }
                }
                if (!extraResetTaskIds.isEmpty()) {
                    peerRecordsToRecall = activeRecords.stream()
                            .filter(other -> other.id() != record.id()
                                    && other.nodeId() == record.nodeId()
                                    && extraResetTaskIds.contains(other.taskId()))
                            .sorted(Comparator.comparingLong(ActionRecallRecord::id).reversed())
                            .toList();
                    for (ActionRecallRecord peer : peerRecordsToRecall) {
                        changeSet.addRecalledRecordId(peer.id());
                    }
                }
            }

            // (c) 作废本动作派生的新任务（同节点加签/转办 或 下游新节点任务）
            boolean sameNodeSpawn = !record.nodeTerminated() && record.launchedChildInstanceIds().isEmpty();
            if (sameNodeSpawn) {
                for (ActionRecallRecord.SpawnedTask s : record.spawnedTasks()) {
                    long sVer = sourceState.getTaskVersion(s.taskId());
                    sourceState.setStatus(s.taskId(), TaskStatus.VOIDED);
                    sourceState.advanceTaskVersion(s.taskId());
                    if ("ADD_SIGN".equals(record.action())) {
                        sourceState.removeAddSignRelation(s.taskId());
                    }
                    changeSet.getTaskChanges().add(new TaskStatusChange(
                            s.taskId(), TaskStatus.PENDING.code, TaskStatus.VOIDED.code, sVer));
                    voidedTaskIds.add(s.taskId());
                }
            } else {
                voidSpawnedDownstream(instanceId, record, changeSet,
                        updatedNodeStates, voidedNodeIds, voidedTaskIds);
            }
            updatedNodeStates.add(sourceState);
            appendJoinArrivalRemovals(instanceId, record, changeSet);

            // (d) 恢复待办任务对应的 assigneeId 以刷新 PendingTaskFeed
            Map<Long, Long> assigneeByTaskId = resolveAssignees(instanceId, record.nodeId(), tasksNeedingAssignees);
            for (Long restoredTaskId : tasksNeedingAssignees) {
                restoredTasks.add(new RecallCommitRequest.RestoredTaskInfo(
                        restoredTaskId, record.nodeId(), record.tokenId(), assigneeByTaskId.get(restoredTaskId)));
            }

            // (e) 未被后续覆盖时回滚本次写入（及同批整节点撤回关联动作写入）的流程变量
            List<ActionRecallRecord> varRollbackOrder = new ArrayList<>(1 + peerRecordsToRecall.size());
            varRollbackOrder.add(record);
            varRollbackOrder.addAll(peerRecordsToRecall);
            rollbackFormVariablesIfNotOverwritten(instanceId, varRollbackOrder, changeSet);

            // (f) 恢复 Token 位置与状态（含分叉撤销）
            TokenState targetTokenState = TokenState.valueOf(record.beforeTokenState());
            List<ExecutionToken> updatedTokens = new ArrayList<>();
            restoreTokensToPreActionState(record, targetTokenState, tokenById, changeSet, updatedTokens);

            // (g) 若为子流程父回滚子，标记 sub_process_relation 为 RECALLED（合并未刷盘 PendingChangeStore 关系视图）
            if (!canceledChildren.isEmpty()) {
                LocalDateTime now = LocalDateTime.now();
                for (Long childId : record.launchedChildInstanceIds()) {
                    SubProcessRelationEntity rel = findRelationByChildInstance(childId, instanceId);
                    if (rel != null) {
                        changeSet.addSubProcessRelationChange(relationWithStatus(rel, "RECALLED", now));
                    }
                }
            }

            // (h) 终态实例复活为 RUNNING，并作废终态自动节点以对齐后续重入版本
            String newInstanceStatus = null;
            if (record.instanceTerminated()) {
                newInstanceStatus = "RUNNING";
                changeSet.setInstanceStatusChange(new InstanceStatusChange(
                        record.afterInstanceStatus(), "RUNNING"));
                voidTerminalAutoNodeIfPresent(instanceId, record, changeSet, updatedNodeStates);
            }

            // (i) 标记原操作台账 RECALLED + 记录审计、当前节点、流转轨迹与领域事件
            changeSet.addRecalledRecordId(record.id());
            changeSet.setCurrentNodeChange(new CurrentNodeChange(
                    instanceId, record.nodeId(), record.beforeNodeKey(), "ACTIVE", LocalDateTime.now()));
            if (!Objects.equals(record.afterNodeKey(), record.beforeNodeKey())) {
                changeSet.addTransitionLogChange(new TransitionLogChange(
                        idGenerator.getAsLong(), instanceId, record.afterNodeKey(),
                        record.beforeNodeKey(), "RECALL", LocalDateTime.now()));
            }
            String recallOpinion = formatRecallAuditOpinion(
                    record, recallStrategy, tasksNeedingAssignees.size(), canceledChildren.size(), reason);
            Long recallTaskAssignee = resolveTaskAssignee(instanceId, record.taskId());
            Long recallTaskDelegator = resolveTaskDelegator(instanceId, record.taskId());
            Long recallDelegatorId = null;
            if (recallTaskDelegator != null && !Objects.equals(recallTaskDelegator, operatorId)) {
                recallDelegatorId = recallTaskDelegator;
            } else if (recallTaskAssignee != null && !Objects.equals(recallTaskAssignee, operatorId)) {
                recallDelegatorId = recallTaskAssignee;
            } else if (!Objects.equals(record.operatorId(), operatorId)) {
                recallOpinion = recallOpinion + "（原办理人撤回代理操作）";
            }
            changeSet.getAuditEntries().add(new AuditEntry(
                    record.nodeId(), record.taskId(), operatorId,
                    ActionType.RECALL.name(), recallOpinion, true, recallDelegatorId, null));
            Map<String, Object> recallPayload = new LinkedHashMap<>();
            recallPayload.put("sourceAction", record.action());
            recallPayload.put("restoredNodeKey", record.beforeNodeKey());
            recallPayload.put("instanceRevived", record.instanceTerminated());
            recallPayload.put("recallStrategy", recallStrategy.name());
            recallPayload.put("restoredTaskIds", List.copyOf(tasksNeedingAssignees));
            changeSet.addEventChange(new EventChange(
                    "ACTION_RECALLED", instanceId, record.nodeId(),
                    List.of(record.taskId()),
                    Map.copyOf(recallPayload)));

            // ⑤ 提交前登记子流程实例身份（复活场景防淘汰后再次完成漏发回调并解除重完结拦截）
            if (record.instanceTerminated() && subProcessCoordinator != null
                    && resolveParentInstanceId(instanceId) != null) {
                subProcessCoordinator.markChildRevived(instanceId, record.actionLsn());
            }

            // ⑥ 提交 WAL / WriteBuffer 并同步刷新全部运行时缓存/路由/待办源
            long lsn = submitter.commitAndPublishRecall(new RecallCommitRequest(
                    instanceId, changeSet, updatedNodeStates, updatedTokens,
                    newInstanceStatus, false, voidedNodeIds, voidedTaskIds,
                    restoredTasks, !changeSet.getFormVarChanges().isEmpty(), compiledDef));
            evictJoinArrivalsInKernel(instanceId, record);

            log.info("任务级撤回成功 taskId={} instanceId={} action={} restoredNode={} revived={} canceledChildren={} lsn={}",
                    record.taskId(), instanceId, record.action(), record.beforeNodeKey(),
                    record.instanceTerminated(), canceledChildren, lsn);
            return new RecallResult(true, instanceId, record.nodeId(), record.taskId(),
                    record.beforeNodeKey(), record.instanceTerminated(), canceledChildren);
        });
    }

    // ────────────────────────────────────────────────────────────────
    // 不变量校验与回滚细粒度辅助
    // ────────────────────────────────────────────────────────────────

    /** 方法说明：确认目标动作台账当前仍在实例活动记录中，防止重复撤回。 */
    private void ensureRecordStillActive(ActionRecallRecord record) {
        boolean stillActive = recallRecordStore.findActiveByInstanceId(record.instanceId()).stream()
                .anyMatch(item -> item.id() == record.id());
        if (!stillActive) {
            throw new RecallNotAllowedException("该操作已被撤回或不再有效 recordId=" + record.id());
        }
    }

    /** 方法说明：校验同节点撤回场景下节点未终结、派生任务未被处理且同任务无更晚操作。 */
    private void verifySameNodeDownstreamUntouched(long instanceId,
                                                  ActionRecallRecord record,
                                                  ExecutionToken currentToken,
                                                  List<ActionRecallRecord> activeRecords) {
        if (!Objects.equals(record.beforeNodeKey(), currentToken.currentNodeKey())
                || currentToken.tokenState() != TokenState.ACTIVE) {
            throw new RecallNotAllowedException("当前节点已流转，无法撤回 taskId=" + record.taskId());
        }
        NodeState sourceState = submitter.loadNodeStateForRecall(instanceId, record.nodeId(), record.nodeDefKey());
        if (sourceState.isTerminated()) {
            throw new RecallNotAllowedException("当前节点已完结，无法撤回 taskId=" + record.taskId());
        }
        Set<Long> actedTaskIds = activeTaskIdsExcluding(activeRecords, record.id());
        for (ActionRecallRecord.TaskTransition transition : record.taskTransitions()) {
            TaskStatus currentStatus = sourceState.getStatus(transition.taskId());
            if (currentStatus.code != transition.newStatus()) {
                throw new RecallNotAllowedException("源任务状态已变化，无法撤回 taskId=" + transition.taskId());
            }
        }
        for (ActionRecallRecord.SpawnedTask spawned : record.spawnedTasks()) {
            if (actedTaskIds.contains(spawned.taskId())
                    || sourceState.getStatus(spawned.taskId()) != TaskStatus.PENDING) {
                throw new RecallNotAllowedException("派生任务(转办/加签)已被后续处理，无法撤回 taskId="
                        + spawned.taskId());
            }
        }
        // 同任务上不能有更晚的尚未撤回操作（确保 LIFO 语义，如多次加签）
        boolean hasLaterOnSameTask = activeRecords.stream()
                .anyMatch(other -> other.id() > record.id() && other.taskId() == record.taskId());
        if (hasLaterOnSameTask) {
            throw new RecallNotAllowedException("该任务存在更晚的待撤回操作，请先按顺序撤回最近一次操作 taskId="
                    + record.taskId());
        }
    }

    /** 方法说明：校验跨节点/分叉/终态撤回场景下下游 Token、任务及汇聚到达均未被继续推进。 */
    private void verifyCrossNodeDownstreamUntouched(long instanceId,
                                                    ActionRecallRecord record,
                                                    Map<Long, ExecutionToken> tokenById,
                                                    List<ActionRecallRecord> activeRecords) {
        // 校验主 Token 或全部分叉子 Token 仍停留在动作后位置与状态
        if (record.forkedTokens().isEmpty()) {
            ExecutionToken token = tokenById.get(record.tokenId());
            if (token == null
                    || !Objects.equals(record.afterNodeKey(), token.currentNodeKey())
                    || !Objects.equals(record.afterTokenState(), token.tokenState().name())) {
                throw new RecallNotAllowedException("流程下游已继续流转，无法撤回 taskId=" + record.taskId());
            }
        } else {
            for (ActionRecallRecord.ForkedTokenSnapshot forked : record.forkedTokens()) {
                ExecutionToken live = tokenById.get(forked.tokenId());
                if (live == null
                        || !Objects.equals(forked.nodeDefKey(), live.currentNodeKey())
                        || !Objects.equals(forked.tokenState(), live.tokenState().name())) {
                    throw new RecallNotAllowedException("并行分支下游已发生流转，无法撤回 forkedTokenId="
                            + forked.tokenId());
                }
            }
        }
        // 派生任务不得已有后续活动台账、不得终态且必须仍为 PENDING
        Set<Long> actedTaskIds = activeTaskIdsExcluding(activeRecords, record.id());
        Map<Long, NodeState> targetStates = new HashMap<>();
        for (ActionRecallRecord.SpawnedTask spawned : record.spawnedTasks()) {
            if (actedTaskIds.contains(spawned.taskId())) {
                throw new RecallNotAllowedException("下游任务已被操作(含加签/转办)，无法撤回 downstreamTaskId="
                        + spawned.taskId());
            }
            NodeState targetState = targetStates.computeIfAbsent(spawned.nodeId(),
                    nid -> submitter.loadNodeStateForRecall(instanceId, nid, spawned.nodeDefKey()));
            if (targetState.isTerminated() || targetState.getStatus(spawned.taskId()) != TaskStatus.PENDING) {
                throw new RecallNotAllowedException("下游任务已完成或节点已终态，无法撤回 downstreamTaskId="
                        + spawned.taskId());
            }
        }
        // 未派生任务且未分叉时，要求同一 Token 无更晚操作，并确认 Join 到达尚未收敛
        // 跨节点动作若未产生新任务且未派生分支也非终态（且非 SUB_PROCESS_RESUME 等待场景），检查同 Token 上无更晚操作
        if (record.spawnedTasks().isEmpty() && record.forkedTokens().isEmpty()
                && !record.instanceTerminated() && !"SUB_PROCESS_RESUME".equals(record.action())) {
            boolean hasLaterOnSameToken = activeRecords.stream()
                    .anyMatch(other -> other.id() > record.id() && other.tokenId() == record.tokenId());
            if (hasLaterOnSameToken && record.launchedChildInstanceIds().isEmpty()) {
                throw new RecallNotAllowedException("流程后续已有新操作，无法撤回 taskId=" + record.taskId());
            }
        }
        verifyJoinArrivalsNotCompleted(instanceId, record, tokenById);
    }

    /** 方法说明：确认记录涉及的并行汇聚到达尚未放行，且到达记录在内存或持久层仍存在。 */
    private void verifyJoinArrivalsNotCompleted(long instanceId,
                                                ActionRecallRecord record,
                                                Map<Long, ExecutionToken> tokenById) {
        if (record.joinArrivals().isEmpty()) {
            return;
        }
        for (ActionRecallRecord.JoinArrivalSnapshot arrival : record.joinArrivals()) {
            if (workflowKernel instanceof DefaultWorkflowKernel defaultKernel
                    && defaultKernel.isJoinCompleted(instanceId, arrival.joinNodeKey())) {
                throw new RecallNotAllowedException("并行汇聚已放行，无法撤回 taskId=" + record.taskId());
            }
            ExecutionToken arrivedToken = tokenById == null ? null : tokenById.get(arrival.tokenId());
            if (arrivedToken != null && arrivedToken.tokenState() == TokenState.COMPLETED) {
                throw new RecallNotAllowedException("汇聚分支 Token 已终态放行，无法撤回 taskId=" + record.taskId());
            }
            boolean arrivalExists = !(workflowKernel instanceof DefaultWorkflowKernel defaultKernel)
                    || defaultKernel.hasJoinArrival(instanceId, arrival.joinNodeKey(), arrival.tokenId());
            if (!arrivalExists && (joinArrivalMapper != null || pendingChangeStore != null)) {
                arrivalExists = hasDurableJoinArrival(instanceId, arrival.joinNodeKey(), arrival.tokenId());
            }
            if (!arrivalExists) {
                throw new RecallNotAllowedException("并行汇聚已放行或到达记录已清理，无法撤回 taskId=" + record.taskId());
            }
        }
    }

    /**
     * 方法说明：当 Kernel 内存半汇聚集合未命中（重启窗口或超期清理）时，联合 join_arrival 表与 PendingChangeStore 判断该到达是否仍未收敛。
     */
    private boolean hasDurableJoinArrival(long instanceId, String joinNodeKey, long tokenId) {
        boolean exists = joinArrivalMapper != null
                && joinArrivalMapper.countArrival(instanceId, joinNodeKey, tokenId) > 0;
        if (pendingChangeStore != null) {
            for (ChangeSet cs : pendingChangeStore.getAll(instanceId)) {
                for (JoinArrivalChange arrivalChange : cs.getJoinArrivals()) {
                    if (Objects.equals(arrivalChange.instanceId(), instanceId)
                            && Objects.equals(arrivalChange.joinNodeKey(), joinNodeKey)
                            && arrivalChange.tokenId() == tokenId) {
                        exists = true;
                    }
                }
                for (JoinArrivalRemoval removal : cs.getJoinArrivalRemovals()) {
                    if (Objects.equals(removal.instanceId(), instanceId)
                            && Objects.equals(removal.joinNodeKey(), joinNodeKey)
                            && removal.tokenIds().contains(tokenId)) {
                        exists = false;
                    }
                }
            }
        }
        return exists;
    }

    /** 方法说明：为记录关联的每个 Join 到达追加移除变更，供撤回提交时清理。 */
    private static void appendJoinArrivalRemovals(long instanceId,
                                                  ActionRecallRecord record,
                                                  ChangeSet changeSet) {
        if (record.joinArrivals().isEmpty()) {
            return;
        }
        for (ActionRecallRecord.JoinArrivalSnapshot arrival : record.joinArrivals()) {
            changeSet.getJoinArrivalRemovals().add(new JoinArrivalRemoval(
                    instanceId, arrival.joinNodeKey(), List.of(arrival.tokenId())));
        }
    }

    /** 方法说明：撤回提交后从内核内存集合中移除对应的 Join 到达标记。 */
    private void evictJoinArrivalsInKernel(long instanceId, ActionRecallRecord record) {
        if (record.joinArrivals().isEmpty()) {
            return;
        }
        if (workflowKernel instanceof DefaultWorkflowKernel defaultKernel) {
            for (ActionRecallRecord.JoinArrivalSnapshot arrival : record.joinArrivals()) {
                defaultKernel.removeJoinArrival(instanceId, arrival.joinNodeKey(), arrival.tokenId());
            }
        }
    }

    /** 方法说明：查询节点配置的撤回策略，非会签/比例审批节点默认仅撤回自身任务。 */
    private static RecallStrategy resolveNodeRecallStrategy(CompiledDefinition compiledDef, String nodeDefKey) {
        if (compiledDef == null || compiledDef.graph() == null || nodeDefKey == null) {
            return RecallStrategy.SELF_ONLY;
        }
        return compiledDef.graph().node(nodeDefKey)
                .filter(node -> node.nodeType() == NodeType.APPROVAL
                        && (node.signStrategyType() == SignStrategyType.COUNTERSIGN
                        || node.signStrategyType() == SignStrategyType.PERCENTAGE))
                .map(ExecutionGraphNode::recallStrategy)
                .orElse(RecallStrategy.SELF_ONLY);
    }

    /** 方法说明：作废动作派生的下游任务及其所在节点，并记录节点/任务状态变更。 */
    private void voidSpawnedDownstream(long instanceId,
                                       ActionRecallRecord record,
                                       ChangeSet changeSet,
                                       List<NodeState> updatedNodes,
                                       List<Long> voidedNodeIds,
                                       List<Long> voidedTaskIds) {
        if (record.spawnedTasks().isEmpty()) {
            return;
        }
        Map<Long, NodeState> byNodeId = new LinkedHashMap<>();
        Map<Long, String> keyByNodeId = new LinkedHashMap<>();
        for (ActionRecallRecord.SpawnedTask spawned : record.spawnedTasks()) {
            NodeState targetState = byNodeId.computeIfAbsent(spawned.nodeId(),
                    nid -> submitter.loadNodeStateForRecall(instanceId, nid, spawned.nodeDefKey()));
            keyByNodeId.putIfAbsent(spawned.nodeId(), spawned.nodeDefKey());
            long sVer = targetState.getTaskVersion(spawned.taskId());
            targetState.setStatus(spawned.taskId(), TaskStatus.VOIDED);
            targetState.advanceTaskVersion(spawned.taskId());
            changeSet.getTaskChanges().add(new TaskStatusChange(
                    spawned.taskId(), TaskStatus.PENDING.code, TaskStatus.VOIDED.code, sVer));
            voidedTaskIds.add(spawned.taskId());
        }
        for (Map.Entry<Long, NodeState> entry : byNodeId.entrySet()) {
            Long nid = entry.getKey();
            NodeState targetState = entry.getValue();
            if (!targetState.isTerminated()) {
                long nVer = targetState.getVersion();
                targetState.setTerminated(true);
                targetState.setVersion(nVer + 1);
                changeSet.setNodeStatusChange(new NodeStatusChange(
                        NodeStatus.PENDING, NodeStatus.VOIDED, nVer, keyByNodeId.get(nid), nid));
            }
            updatedNodes.add(targetState);
            voidedNodeIds.add(nid);
        }
    }

    /** 方法说明：解析任务原办理人 ID（优先 PendingChangeStore，未命中再查任务表）。 */
    private Long resolveTaskAssignee(long instanceId, long taskId) {
        if (pendingChangeStore != null) {
            for (ChangeSet cs : pendingChangeStore.getAll(instanceId)) {
                for (NewTask nt : cs.getNewTasks()) {
                    if (nt.id() == taskId) {
                        return nt.assigneeId();
                    }
                }
            }
        }
        if (taskInstanceMapper != null) {
            TaskInstanceEntity entity = taskInstanceMapper.selectById(taskId);
            if (entity != null) {
                return entity.getAssigneeId();
            }
        }
        return null;
    }

    /** 方法说明：解析派发委托任务的原被代理人 ID（优先 PendingChangeStore，未命中再查任务表）。 */
    private Long resolveTaskDelegator(long instanceId, long taskId) {
        if (pendingChangeStore != null) {
            for (ChangeSet cs : pendingChangeStore.getAll(instanceId)) {
                for (NewTask nt : cs.getNewTasks()) {
                    if (nt.id() == taskId && nt.delegatorId() != null) {
                        return nt.delegatorId();
                    }
                }
            }
        }
        if (taskInstanceMapper != null) {
            TaskInstanceEntity entity = taskInstanceMapper.selectById(taskId);
            if (entity != null) {
                return entity.getDelegatorId();
            }
        }
        return null;
    }

    /**
     * 方法说明：解析双方可办委托的互斥配对任务；优先采用已加载聚合，其次叠加 WAL 未刷盘变更，
     * 最后读取任务行，确保缓存淘汰或服务重启后撤回仍不会恢复竞争方待办。
     */
    private Long resolveDelegationPeerTaskId(long instanceId, long taskId, NodeState state) {
        if (state != null) {
            Optional<Long> peer = state.delegationPeerOf(taskId);
            if (peer.isPresent()) {
                return peer.get();
            }
        }
        if (pendingChangeStore != null) {
            for (ChangeSet changeSet : pendingChangeStore.getAll(instanceId)) {
                for (NewTask task : changeSet.getNewTasks()) {
                    if (task.id() == taskId && task.delegationPeerTaskId() != null) {
                        return task.delegationPeerTaskId();
                    }
                }
                for (var link : changeSet.getTaskPeerLinkChanges()) {
                    if (link.taskId() != null && link.taskId() == taskId && link.peerTaskId() != null) {
                        return link.peerTaskId();
                    }
                }
            }
        }
        if (taskInstanceMapper != null) {
            TaskInstanceEntity task = taskInstanceMapper.selectById(taskId);
            if (task != null) {
                return task.getDelegationPeerTaskId();
            }
        }
        return null;
    }

    /** 方法说明：终态复活时同步作废终态自动节点（如 end）并发布其最新版本号到 Holder，防再次流转乐观锁冲突。 */
    private void voidTerminalAutoNodeIfPresent(long instanceId,
                                               ActionRecallRecord record,
                                               ChangeSet changeSet,
                                               List<NodeState> updatedNodes) {
        if (!record.instanceTerminated()
                || record.afterNodeKey() == null
                || record.afterNodeKey().isBlank()
                || Objects.equals(record.afterNodeKey(), record.beforeNodeKey())) {
            return;
        }
        long endNodeId = NodeIdCodec.nodeIdFor(record.tokenId(), record.afterNodeKey());
        NodeState endState = submitter.loadNodeStateForRecall(instanceId, endNodeId, record.afterNodeKey());
        if (endState.getVersion() > 0 || endState.isTerminated()) {
            long endVer = endState.getVersion();
            changeSet.setNodeStatusChange(new NodeStatusChange(
                    inferClosedNodeStatus(record.action()),
                    NodeStatus.VOIDED,
                    endVer,
                    record.afterNodeKey(),
                    endNodeId));
            endState.setVersion(endVer + 1);
            endState.setTerminated(true);
            updatedNodes.add(endState);
        }
    }

    /** 方法说明：单条动作台账的变量回滚入口，委托给按记录倒序回滚的重载。 */
    private void rollbackFormVariablesIfNotOverwritten(long instanceId,
                                                       ActionRecallRecord record,
                                                       ChangeSet changeSet) {
        rollbackFormVariablesIfNotOverwritten(instanceId, List.of(record), changeSet);
    }

    /** 方法说明：按操作倒序依次回滚未被后续改写的变量变更，支持整节点撤回串联回退同节点多次改写；
     *  同时在表单头指针仍匹配撤回记录的 afterFormRevisionId 时，原子回滚 form_data_head。 */
    private void rollbackFormVariablesIfNotOverwritten(long instanceId,
                                                       List<ActionRecallRecord> orderedDescRecords,
                                                       ChangeSet changeSet) {
        rollbackFormRevisionIfNotOverwritten(instanceId, orderedDescRecords, changeSet);
        boolean hasAnyVars = orderedDescRecords.stream()
                .anyMatch(rec -> !rec.variableSnapshots().isEmpty());
        if (!hasAnyVars) {
            return;
        }
        Map<String, Object> currentVariables = submitter.resolveVariablesForRecall(instanceId);
        Map<String, String> workingEncoded = new HashMap<>();
        for (Map.Entry<String, Object> entry : currentVariables.entrySet()) {
            if (entry.getValue() != null) {
                workingEncoded.put(entry.getKey(), VariableCodec.encode(entry.getValue()));
            }
        }
        Map<String, String> initialEncoded = new HashMap<>(workingEncoded);
        Set<String> rolledBackKeys = new LinkedHashSet<>();
        for (ActionRecallRecord rec : orderedDescRecords) {
            for (ActionRecallRecord.VariableSnapshot snap : rec.variableSnapshots()) {
                String currentEncoded = workingEncoded.get(snap.key());
                if (Objects.equals(currentEncoded, snap.newValue())) {
                    workingEncoded.put(snap.key(), snap.oldValue());
                    rolledBackKeys.add(snap.key());
                } else {
                    log.debug("变量已被后续操作覆盖，撤回保留当前新值 instanceId={} key={}", instanceId, snap.key());
                }
            }
        }
        for (String key : rolledBackKeys) {
            String oldVal = initialEncoded.get(key);
            String newVal = workingEncoded.get(key);
            if (!Objects.equals(oldVal, newVal)) {
                changeSet.addFormVariableChange(new FormVariableChange(key, oldVal, newVal, null));
            }
        }
    }

    /** 温层表单数据服务（可选注入）：撤回时同步回滚未发生后续修改的 form_data_head 指针。 */
    private volatile com.workflow.form.FormDataService formDataService;

    /** 方法说明：注入温层表单数据服务（可选，兼容旧构造器与单测）。 */
    public void setFormDataService(com.workflow.form.FormDataService formDataService) {
        this.formDataService = formDataService;
    }

    /** 方法说明：按倒序匹配连续的表单修订链，若当前 head 未被后续操作修改则生成反向 FormRevisionChange。 */
    private void rollbackFormRevisionIfNotOverwritten(long instanceId,
                                                      List<ActionRecallRecord> orderedDescRecords,
                                                      ChangeSet changeSet) {
        com.workflow.form.FormDataService service = this.formDataService;
        if (service == null || orderedDescRecords.isEmpty()) {
            return;
        }
        String tenantId = com.workflow.tenant.TenantContext.currentOrLegacy();
        var head = service.resolveCurrentHead(tenantId, instanceId);
        if (head == null || head.currentRevisionId() == null) {
            return;
        }
        Long cursor = head.currentRevisionId();
        Long targetBefore = null;
        for (ActionRecallRecord rec : orderedDescRecords) {
            if (rec.afterFormRevisionId() != null && Objects.equals(cursor, rec.afterFormRevisionId())) {
                if (rec.beforeFormRevisionId() != null) {
                    cursor = rec.beforeFormRevisionId();
                    targetBefore = rec.beforeFormRevisionId();
                } else {
                    break;
                }
            }
        }
        if (targetBefore != null && !Objects.equals(targetBefore, head.currentRevisionId())) {
            changeSet.setFormRevisionChange(new com.workflow.changeset.FormRevisionChange(
                    instanceId, tenantId, head.formKey(),
                    head.formVersion() == null ? 1 : head.formVersion(),
                    targetBefore, head.currentRevisionId()));
        }
    }

    /** 方法说明：将主 Token 恢复到动作前节点与目标状态，并取消当时的并行分叉子 Token、移除 Fork 组。 */
    private void restoreTokensToPreActionState(ActionRecallRecord record,
                                               TokenState targetTokenState,
                                               Map<Long, ExecutionToken> tokenById,
                                               ChangeSet changeSet,
                                               List<ExecutionToken> updatedTokens) {
        ExecutionToken primary = tokenById.get(record.tokenId());
        if (primary == null) {
            throw new IllegalStateException("找不到待恢复 Token tokenId=" + record.tokenId());
        }
        if (!record.forkedTokens().isEmpty()) {
            for (ActionRecallRecord.ForkedTokenSnapshot forked : record.forkedTokens()) {
                ExecutionToken child = tokenById.get(forked.tokenId());
                if (child != null && child.tokenState() != TokenState.CANCELED) {
                    ExecutionToken canceled = child.withTokenState(TokenState.CANCELED);
                    changeSet.replaceTokenSnapshot(canceled);
                    updatedTokens.add(canceled);
                }
            }
            changeSet.addForkGroupRemoval(new ForkGroupRemoval(record.instanceId(), primary.tokenId()));
            if (workflowKernel instanceof DefaultWorkflowKernel defaultKernel) {
                defaultKernel.removeForkGroup(primary.tokenId());
            }
            primary = primary.withChildren(List.of());
        }
        ExecutionToken restored = new ExecutionToken(
                primary.tokenId(),
                primary.parentTokenId(),
                primary.childTokenIds(),
                record.beforeNodeKey(),
                targetTokenState,
                primary.scopeType(),
                primary.joinCounter(),
                primary.loopCounter(),
                primary.processDefId(),
                primary.definitionVersion());
        changeSet.replaceTokenSnapshot(restored);
        updatedTokens.add(restored);
    }

    /** 方法说明：优先从运行时缓存、缺失时回表补全待办任务的审批人映射。 */
    private Map<Long, Long> resolveAssignees(long instanceId, long nodeId, Set<Long> taskIds) {
        if (taskIds.isEmpty()) {
            return Map.of();
        }
        Map<Long, Long> result = new HashMap<>(submitter.findCachedTaskAssignees(instanceId));
        boolean allFound = taskIds.stream().allMatch(result::containsKey);
        if (!allFound && taskInstanceMapper != null) {
            List<TaskInstanceEntity> dbTasks = taskInstanceMapper.selectByNodeId(nodeId);
            if (dbTasks != null) {
                for (TaskInstanceEntity row : dbTasks) {
                    if (Objects.equals(instanceId, row.getInstanceId()) && row.getAssigneeId() != null) {
                        result.putIfAbsent(row.getId(), row.getAssigneeId());
                    }
                }
            }
        }
        return result;
    }

    /** 方法说明：解析实例的父流程实例 ID，优先取实例视图，缺失时查询子流程关系。 */
    private Long resolveParentInstanceId(long instanceId) {
        WorkflowInstanceView view = submitter.resolveInstanceViewForRecall(instanceId);
        if (view != null && view.parentProcessInstanceId() != null) {
            return view.parentProcessInstanceId();
        }
        SubProcessRelationEntity rel = findRelationByChildInstance(instanceId, null);
        return rel == null ? null : rel.getParentInstanceId();
    }

    /** 方法说明：按实例数据加载 Token 对应的编译流程定义，用于查询终态撤回配置。 */
    private CompiledDefinition resolveDefinitionForInstance(long instanceId, long tokenId) {
        List<ExecutionToken> tokens = submitter.loadInstanceTokens(instanceId);
        ExecutionToken target = tokens.stream()
                .filter(t -> t.tokenId() == tokenId)
                .findFirst()
                .orElse(tokens.isEmpty() ? null : tokens.getFirst());
        return target == null ? null : submitter.resolveCompiledDefinitionForRecall(instanceId, target);
    }

    /**
     * 方法说明：查询指定父实例当前全部非 RECALLED 的直接子流程实例 ID（合并 DB 与 PendingChangeStore 未刷盘关系）。
     */
    private List<Long> directChildInstances(long instanceId) {
        List<SubProcessRelationEntity> rows = findRelationsByParentInstance(instanceId);
        if (rows.isEmpty()) {
            return List.of();
        }
        return rows.stream()
                .filter(row -> !"RECALLED".equalsIgnoreCase(row.getStatus()))
                .map(SubProcessRelationEntity::getChildInstanceId)
                .toList();
    }

    /**
     * 方法说明：合并 DB 已落库关系与 PendingChangeStore 中尚未刷入 DB 的子流程关系变更（按 childInstanceId 后写覆盖）。
     */
    private List<SubProcessRelationEntity> findRelationsByParentInstance(long parentInstanceId) {
        Map<Long, SubProcessRelationEntity> byChild = new LinkedHashMap<>();
        if (subProcessRelationMapper != null) {
            List<SubProcessRelationEntity> dbRows = subProcessRelationMapper.findByParentInstance(parentInstanceId);
            if (dbRows != null) {
                for (SubProcessRelationEntity row : dbRows) {
                    if (row != null && row.getChildInstanceId() != null) {
                        byChild.put(row.getChildInstanceId(), copyRelationEntity(row));
                    }
                }
            }
        }
        for (SubProcessRelationChange change : submitter.findPendingSubProcessRelations(parentInstanceId)) {
            if (change == null || change.childInstanceId() == null) {
                continue;
            }
            SubProcessRelationEntity existing = byChild.get(change.childInstanceId());
            byChild.put(change.childInstanceId(), applyPendingRelationChange(existing, change));
        }
        return List.copyOf(byChild.values());
    }

    /**
     * 方法说明：按子流程实例 ID 查找父子关系，优先合并父实例在 PendingChangeStore 中尚未刷盘的关系变更。
     */
    private SubProcessRelationEntity findRelationByChildInstance(long childInstanceId, Long knownParentInstanceId) {
        SubProcessRelationEntity dbRel = subProcessRelationMapper == null
                ? null : subProcessRelationMapper.findByChildInstance(childInstanceId);
        Long parentId = knownParentInstanceId != null
                ? knownParentInstanceId
                : (dbRel != null ? dbRel.getParentInstanceId() : null);
        if (parentId == null) {
            WorkflowInstanceView childView = submitter.resolveInstanceViewForRecall(childInstanceId);
            if (childView != null) {
                parentId = childView.parentProcessInstanceId();
            }
        }
        if (parentId != null) {
            for (SubProcessRelationEntity merged : findRelationsByParentInstance(parentId)) {
                if (Objects.equals(childInstanceId, merged.getChildInstanceId())) {
                    return merged;
                }
            }
        }
        return dbRel;
    }

    /** 方法说明：复制子流程关系实体，避免合并待刷盘变更时污染数据库查询结果。 */
    private static SubProcessRelationEntity copyRelationEntity(SubProcessRelationEntity src) {
        SubProcessRelationEntity copy = new SubProcessRelationEntity();
        copy.setId(src.getId());
        copy.setParentInstanceId(src.getParentInstanceId());
        copy.setParentTokenId(src.getParentTokenId());
        copy.setParentNodeId(src.getParentNodeId());
        copy.setParentNodeDefKey(src.getParentNodeDefKey());
        copy.setChildInstanceId(src.getChildInstanceId());
        copy.setChildProcessDefId(src.getChildProcessDefId());
        copy.setChildProcessDefVersion(src.getChildProcessDefVersion());
        copy.setChildProcessKey(src.getChildProcessKey());
        copy.setCompletionCondition(src.getCompletionCondition());
        copy.setRequiredCount(src.getRequiredCount());
        copy.setOnErrorPolicy(src.getOnErrorPolicy());
        copy.setWritebackVariablesJson(src.getWritebackVariablesJson());
        copy.setStatus(src.getStatus());
        copy.setCreatedAt(src.getCreatedAt());
        copy.setCompletedAt(src.getCompletedAt());
        copy.setUpdatedAt(src.getUpdatedAt());
        return copy;
    }

    /** 方法说明：将未刷盘子流程关系变更叠加到既有关系实体，并统一 REOPENED/COMPENSATED_CREATED 状态语义。 */
    private static SubProcessRelationEntity applyPendingRelationChange(SubProcessRelationEntity existing,
                                                                       SubProcessRelationChange change) {
        SubProcessRelationEntity entity = existing != null ? copyRelationEntity(existing) : new SubProcessRelationEntity();
        if (change.id() != null) entity.setId(change.id());
        if (change.parentInstanceId() != null) entity.setParentInstanceId(change.parentInstanceId());
        if (change.parentTokenId() != null) entity.setParentTokenId(change.parentTokenId());
        if (change.parentNodeId() != null) entity.setParentNodeId(change.parentNodeId());
        if (change.parentNodeDefKey() != null) entity.setParentNodeDefKey(change.parentNodeDefKey());
        if (change.childInstanceId() != null) entity.setChildInstanceId(change.childInstanceId());
        if (change.childProcessDefId() != null) entity.setChildProcessDefId(change.childProcessDefId());
        entity.setChildProcessDefVersion(change.childProcessDefVersion());
        if (change.childProcessKey() != null) entity.setChildProcessKey(change.childProcessKey());
        if (change.completionCondition() != null) entity.setCompletionCondition(change.completionCondition().name());
        entity.setRequiredCount(change.requiredCount());
        if (change.onErrorPolicy() != null) entity.setOnErrorPolicy(change.onErrorPolicy().name());
        if ("REOPENED".equalsIgnoreCase(change.status())
                || "COMPENSATED_CREATED".equalsIgnoreCase(change.status())) {
            entity.setStatus("CREATED");
            entity.setCompletedAt(null);
        } else if (change.status() != null) {
            entity.setStatus(change.status());
            entity.setCompletedAt(change.completedAt());
        }
        if (entity.getCreatedAt() == null && change.createdAt() != null) {
            entity.setCreatedAt(change.createdAt());
        }
        return entity;
    }

    private record CanceledChildCompensation(
            long childId,
            List<NodeState> preCancelNodes,
            List<ExecutionToken> preCancelTokens,
            List<RecallCommitRequest.RestoredTaskInfo> preCancelPendingTasks,
            Long lastNodeId,
            String lastNodeKey,
            List<SubProcessRelationEntity> preCancelNestedRelations) {
    }

    private record ParentRevivalCompensation(
            long parentId,
            long childId,
            long childTerminalLsn,
            boolean suppressedOnly,
            ActionRecallRecord parentResume,
            String previousParentStatus,
            List<NodeState> preRollbackNodes,
            List<ExecutionToken> preRollbackTokens,
            List<RecallCommitRequest.RestoredTaskInfo> preRollbackPendingTasks,
            Map<String, FormVariableChange> rolledBackVarChanges,
            SubProcessRelationEntity previousRelation,
            List<SubProcessRelationEntity> downstreamRelationsBefore,
            List<CanceledChildCompensation> canceledDownstreamChildren) {

        /** 方法说明：构造仅包含回调抑制标记、无父流程回滚内容的补偿上下文。 */
        static ParentRevivalCompensation suppressedOnly(long parentId, long childId, long childTerminalLsn) {
            return suppressedOnly(parentId, childId, childTerminalLsn, null);
        }

        /** 方法说明：构造仅包含回调抑制标记及可恢复原关系状态的补偿上下文。 */
        static ParentRevivalCompensation suppressedOnly(long parentId, long childId, long childTerminalLsn,
                                                        SubProcessRelationEntity previousRelation) {
            return new ParentRevivalCompensation(parentId, childId, childTerminalLsn, true,
                    null, null, List.of(), List.of(), List.of(), Map.of(), previousRelation, List.of(), List.of());
        }
    }

    /** 方法说明：按关系定位等待中的父子流程 Token，关系缺失时退化为首个 WAITING Token。 */
    private static ExecutionToken findWaitingSubProcessToken(List<ExecutionToken> tokens,
                                                             SubProcessRelationEntity rel) {
        if (rel != null) {
            for (ExecutionToken token : tokens) {
                if (token.tokenId() == rel.getParentTokenId()
                        && token.tokenState() == TokenState.WAITING
                        && Objects.equals(token.currentNodeKey(), rel.getParentNodeDefKey())) {
                    return token;
                }
            }
        }
        return tokens.stream()
                .filter(t -> t.tokenState() == TokenState.WAITING)
                .findFirst()
                .orElse(null);
    }

    /** 方法说明：收集活动台账涉及的 taskId 集合，并排除当前正在撤回的记录。 */
    private static Set<Long> activeTaskIdsExcluding(List<ActionRecallRecord> records, long excludedId) {
        Set<Long> taskIds = new HashSet<>();
        for (ActionRecallRecord rec : records) {
            if (rec.id() != excludedId) {
                taskIds.add(rec.taskId());
            }
        }
        return taskIds;
    }

    /** 方法说明：将 Token 列表按 tokenId 建立有序索引。 */
    private static Map<Long, ExecutionToken> indexById(List<ExecutionToken> tokens) {
        Map<Long, ExecutionToken> map = new LinkedHashMap<>();
        for (ExecutionToken token : tokens) {
            map.put(token.tokenId(), token);
        }
        return map;
    }

    /** 方法说明：根据原动作类型推断节点关闭前的状态（驳回、跳转或通过）。 */
    private static NodeStatus inferClosedNodeStatus(String action) {
        if ("REJECT".equals(action)) {
            return NodeStatus.REJECTED;
        }
        if ("JUMP_TO_NODE".equals(action) || "REJECT_TO_NODE".equals(action)) {
            return NodeStatus.JUMPED;
        }
        return NodeStatus.APPROVED;
    }

    /** 方法说明：安全解析动作枚举名，未知值返回 null。 */
    private static ActionType parseAction(String raw) {
        try {
            return ActionType.valueOf(raw);
        } catch (Exception error) {
            return null;
        }
    }

    /** 方法说明：拼装撤回审计意见，描述原动作、节点回退、恢复任务、取消子流程与原因，并截断到 500 字符内。 */
    private static String formatRecallAuditOpinion(ActionRecallRecord record, RecallStrategy strategy,
                                                   int restoredCount, int canceledChildrenCount, String reason) {
        String actionLabel = switch (record.action() == null ? "" : record.action()) {
            case "APPROVE" -> "审批通过";
            case "REJECT" -> "审批驳回";
            case "REJECT_TO_NODE" -> "退回节点";
            case "JUMP_TO_NODE" -> "人工跳审";
            case "TRANSFER" -> "任务转办";
            case "ADD_SIGN" -> "加签";
            default -> record.action() == null ? "原操作" : record.action();
        };
        StringBuilder sb = new StringBuilder("撤回【").append(actionLabel).append("】");
        if (record.beforeNodeKey() != null && record.afterNodeKey() != null
                && !Objects.equals(record.beforeNodeKey(), record.afterNodeKey())) {
            sb.append("（").append(record.afterNodeKey()).append(" → ").append(record.beforeNodeKey()).append("）");
        }
        if (record.nodeTerminated() && strategy == RecallStrategy.ALL_NODE_TASKS && restoredCount > 1) {
            sb.append("，整节点重置 ").append(restoredCount).append(" 条任务");
        } else if (restoredCount > 0) {
            sb.append("，恢复 ").append(restoredCount).append(" 条任务");
        }
        if (canceledChildrenCount > 0) {
            sb.append("，取消子流程 ").append(canceledChildrenCount).append(" 个");
        }
        if (record.instanceTerminated()) {
            sb.append("，复活终态实例");
        }
        if (reason != null && !reason.isBlank()) {
            sb.append(" · 原因：").append(reason.trim());
        }
        return sb.length() <= 500 ? sb.toString() : sb.substring(0, 497) + "...";
    }

    /** 方法说明：基于既有子流程关系实体构造指定目标状态的关系变更，并容错解析条件与错误策略枚举。 */
    private static SubProcessRelationChange relationWithStatus(SubProcessRelationEntity entity,
                                                              String newStatus,
                                                              LocalDateTime completedAt) {
        SubProcessCompletionCondition condition = SubProcessCompletionCondition.ALL;
        try {
            if (entity.getCompletionCondition() != null) {
                condition = SubProcessCompletionCondition.valueOf(entity.getCompletionCondition());
            }
        } catch (IllegalArgumentException ignored) {
            // 非法/缺失完成条件按默认 ALL 兜底，避免脏数据阻断撤回复活链路
        }
        SubProcessErrorPolicy policy = SubProcessErrorPolicy.WAIT;
        try {
            if (entity.getOnErrorPolicy() != null) {
                policy = SubProcessErrorPolicy.valueOf(entity.getOnErrorPolicy());
            }
        } catch (IllegalArgumentException ignored) {
            // 非法异常策略按默认 WAIT 兜底
        }
        return new SubProcessRelationChange(
                entity.getId(),
                entity.getParentInstanceId(),
                entity.getParentTokenId(),
                entity.getParentNodeId(),
                entity.getParentNodeDefKey(),
                entity.getChildInstanceId(),
                entity.getChildProcessDefId(),
                entity.getChildProcessDefVersion() == null ? 1 : entity.getChildProcessDefVersion(),
                entity.getChildProcessKey(),
                condition,
                entity.getRequiredCount() == null ? 1 : entity.getRequiredCount(),
                policy,
                List.of(),
                newStatus,
                entity.getCreatedAt(),
                completedAt);
    }
}
