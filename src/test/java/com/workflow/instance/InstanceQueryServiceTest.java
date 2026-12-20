/** 模块说明：验证 InstanceQueryService 强一致查询路径在 WAL 落库前返回正确状态。 */
package com.workflow.instance;

import com.workflow.TestDoubles;
import com.workflow.changeset.ChangeSet;
import com.workflow.changeset.NodeStatusChange;
import com.workflow.changeset.TaskStatusChange;
import com.workflow.changeset.InstanceStartChange;
import com.workflow.changeset.CurrentNodeChange;
import com.workflow.changeset.TransitionLogChange;
import com.workflow.common.enums.NodeStatus;
import com.workflow.common.enums.TaskStatus;
import com.workflow.runtime.cache.ExecutionTokenCache;
import com.workflow.runtime.cache.L1ExecutionTokenCache;
import com.workflow.runtime.cache.NodeStateContainerManager;
import com.workflow.runtime.cache.PendingChangeStore;
import com.workflow.runtime.token.ExecutionTokenRepository;
import com.workflow.runtime.token.StoredExecutionToken;
import com.workflow.runtime.model.ExecutionToken;
import com.workflow.runtime.model.ScopeType;
import com.workflow.runtime.model.TokenState;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class InstanceQueryServiceTest {

    @Test
    /** 方法说明：验证强一致查询在 DB 未落库时叠加 ChangeSet 返回最新状态。 */
    void queryStatusOverlaysPendingChangeSetBeforeFlush() {
        ExecutionTokenRepository execRepo = TestDoubles.executionTokenRepository();
        ExecutionTokenCache execCache = new L1ExecutionTokenCache(100);
        PendingChangeStore stateCache = new PendingChangeStore();
        WorkflowInstanceRepository instanceRepo = TestDoubles.workflowInstanceRepository();

        Long instanceId = 1001L;
        instanceRepo.saveInstance(new WorkflowInstanceView(
                instanceId, 100L, 1, 9001L, "RUNNING",
                0L, Map.of(), LocalDateTime.now(), null));

        InstanceQueryService service = new InstanceQueryService(execRepo, execCache, stateCache, instanceRepo);

        ChangeSet pending = new ChangeSet();
        pending.setInstanceId(instanceId);
        pending.setNodeId(10L);
        pending.setLsn(1L);
        pending.setNodeStatusChange(new NodeStatusChange(NodeStatus.PENDING, NodeStatus.APPROVED, 0L));
        stateCache.update(instanceId, pending);

        WorkflowStatusView status = service.queryStatus(instanceId).orElseThrow();

        assertEquals("COMPLETED", status.status());
    }

    @Test
    /** 方法说明：验证无待落库 ChangeSet 时回退 DB 基线。 */
    void queryStatusFallsBackToDbBaselineWhenNoPendingChange() {
        ExecutionTokenRepository execRepo = TestDoubles.executionTokenRepository();
        ExecutionTokenCache execCache = new L1ExecutionTokenCache(100);
        PendingChangeStore stateCache = new PendingChangeStore();
        WorkflowInstanceRepository instanceRepo = TestDoubles.workflowInstanceRepository();

        Long instanceId = 1001L;
        instanceRepo.saveInstance(new WorkflowInstanceView(
                instanceId, 100L, 1, 9001L, "RUNNING",
                0L, Map.of(), LocalDateTime.now(), null));

        InstanceQueryService service = new InstanceQueryService(execRepo, execCache, stateCache, instanceRepo);

        WorkflowStatusView status = service.queryStatus(instanceId).orElseThrow();

        assertEquals("RUNNING", status.status());
    }

    @Test
    /** 方法说明：验证强一致任务状态查询命中待落库 ChangeSet。 */
    void queryTaskStatusHitsPendingChangeSet() {
        ExecutionTokenRepository execRepo = TestDoubles.executionTokenRepository();
        ExecutionTokenCache execCache = new L1ExecutionTokenCache(100);
        PendingChangeStore stateCache = new PendingChangeStore();
        WorkflowInstanceRepository instanceRepo = TestDoubles.workflowInstanceRepository();

        Long instanceId = 1001L;
        instanceRepo.saveInstance(new WorkflowInstanceView(
                instanceId, 100L, 1, 9001L, "RUNNING",
                0L, Map.of(), LocalDateTime.now(), null));

        ChangeSet pending = new ChangeSet();
        pending.setInstanceId(instanceId);
        pending.getTaskChanges().add(new TaskStatusChange(
                101L, TaskStatus.PENDING.code, TaskStatus.APPROVED.code, 0L));
        stateCache.update(instanceId, pending);

        InstanceQueryService service = new InstanceQueryService(execRepo, execCache, stateCache, instanceRepo);

        Integer status = service.queryTaskStatus(instanceId, 101L).orElseThrow();

        assertEquals(TaskStatus.APPROVED.code, status);
    }

    @Test
    /** 方法说明：验证强一致当前节点查询从 Token 仓库读取最新位置。 */
    void queryCurrentNodesReadsFromTokenRepository() {
        ExecutionTokenRepository execRepo = TestDoubles.executionTokenRepository();
        ExecutionTokenCache execCache = new L1ExecutionTokenCache(100);
        PendingChangeStore stateCache = new PendingChangeStore();
        WorkflowInstanceRepository instanceRepo = TestDoubles.workflowInstanceRepository();

        Long instanceId = 1001L;
        instanceRepo.saveInstance(new WorkflowInstanceView(
                instanceId, 100L, 1, 9001L, "RUNNING",
                0L, Map.of(), LocalDateTime.now(), null));

        ExecutionToken exec = ExecutionToken.root(9001L, "leaderApprove");
        execRepo.save(instanceId, 1L, exec);

        InstanceQueryService service = new InstanceQueryService(execRepo, execCache, stateCache, instanceRepo);

        List<CurrentNodeView> nodes = service.queryCurrentNodes(instanceId);

        assertEquals(1, nodes.size());
        assertEquals("leaderApprove", nodes.getFirst().nodeDefKey());
    }

    @Test
    /** 方法说明：验证根 Token 命中缓存时仍返回并行子 Token，避免网关分支被漏报。 */
    void queryCurrentNodesMergesCachedRootWithActiveChildren() {
        ExecutionTokenRepository execRepo = TestDoubles.executionTokenRepository();
        ExecutionTokenCache execCache = new L1ExecutionTokenCache(100);
        PendingChangeStore stateCache = new PendingChangeStore();
        WorkflowInstanceRepository instanceRepo = TestDoubles.workflowInstanceRepository();
        Long instanceId = 1001L;
        instanceRepo.saveInstance(new WorkflowInstanceView(
                instanceId, 100L, 1, 9001L, "RUNNING", 0L, Map.of(), LocalDateTime.now(), null));

        ExecutionToken root = ExecutionToken.root(9001L, "gateway");
        ExecutionToken child = ExecutionToken.child(9002L, 9001L, "parallelApprove", ScopeType.ROOT);
        execRepo.save(instanceId, 1L, child);
        execCache.put(root);

        InstanceQueryService service = new InstanceQueryService(execRepo, execCache, stateCache, instanceRepo);

        List<CurrentNodeView> nodes = service.queryCurrentNodes(instanceId);

        assertEquals(2, nodes.size());
        assertTrue(nodes.stream().anyMatch(node -> node.nodeDefKey().equals("gateway")));
        assertTrue(nodes.stream().anyMatch(node -> node.nodeDefKey().equals("parallelApprove")));
    }

    @Test
    /** 方法说明：验证并行网关 fork 出活跃/等待子分支后，原网关父锚点不再显示为当前活跃节点；子流程等待或撤回回退仍正常显示。 */
    void queryCurrentNodesExcludesForkedGatewayParentWhenChildrenAreActive() {
        ExecutionTokenRepository execRepo = TestDoubles.executionTokenRepository();
        ExecutionTokenCache execCache = new L1ExecutionTokenCache(100);
        PendingChangeStore stateCache = new PendingChangeStore();
        WorkflowInstanceRepository instanceRepo = TestDoubles.workflowInstanceRepository();
        Long instanceId = 1002L;
        instanceRepo.saveInstance(new WorkflowInstanceView(
                instanceId, 100L, 1, 9001L, "RUNNING", 0L, Map.of(), LocalDateTime.now(), null));

        ExecutionToken forkedParent = ExecutionToken.root(9001L, "forkGateway")
                .withChildren(List.of(9002L, 9003L));
        ExecutionToken branchA = ExecutionToken.child(9002L, 9001L, "branchA", ScopeType.ROOT);
        ExecutionToken branchB = ExecutionToken.child(9003L, 9001L, "branchB", ScopeType.ROOT)
                .withTokenState(TokenState.WAITING);
        execRepo.save(instanceId, 1L, forkedParent);
        execRepo.save(instanceId, 1L, branchA);
        execRepo.save(instanceId, 1L, branchB);

        InstanceQueryService service = new InstanceQueryService(execRepo, execCache, stateCache, instanceRepo);

        List<CurrentNodeView> nodes = service.queryCurrentNodes(instanceId);

        assertEquals(2, nodes.size());
        assertFalse(nodes.stream().anyMatch(node -> "forkGateway".equals(node.nodeDefKey())));
        assertTrue(nodes.stream().anyMatch(node -> "branchA".equals(node.nodeDefKey())));
        assertTrue(nodes.stream().anyMatch(node -> "branchB".equals(node.nodeDefKey())));

        // 独立实例子流程父 Token 的 childTokenIds 为空且状态 WAITING，仍应正常返回
        ExecutionToken subProcessWaiting = ExecutionToken.root(9001L, "subCall")
                .withTokenState(TokenState.WAITING);
        ExecutionTokenRepository subRepo = TestDoubles.executionTokenRepository();
        subRepo.save(instanceId, 2L, subProcessWaiting);
        InstanceQueryService subService = new InstanceQueryService(subRepo, execCache, stateCache, instanceRepo);
        List<CurrentNodeView> waitingNodes = subService.queryCurrentNodes(instanceId);
        assertEquals(1, waitingNodes.size());
        assertEquals("subCall", waitingNodes.getFirst().nodeDefKey());
    }

    @Test
    /** 方法说明：验证 WriteBuffer flush 后清理缓存，下次查询回退 DB 基线。 */
    void evictAfterFlushMakesQueryFallBackToDb() {
        ExecutionTokenRepository execRepo = TestDoubles.executionTokenRepository();
        ExecutionTokenCache execCache = new L1ExecutionTokenCache(100);
        PendingChangeStore stateCache = new PendingChangeStore();
        WorkflowInstanceRepository instanceRepo = TestDoubles.workflowInstanceRepository();

        Long instanceId = 1001L;
        instanceRepo.saveInstance(new WorkflowInstanceView(
                instanceId, 100L, 1, 9001L, "RUNNING",
                0L, Map.of(), LocalDateTime.now(), null));

        ChangeSet pending = new ChangeSet();
        pending.setInstanceId(instanceId);
        pending.setNodeStatusChange(new NodeStatusChange(NodeStatus.PENDING, NodeStatus.APPROVED, 0L));
        stateCache.update(instanceId, pending);

        InstanceQueryService service = new InstanceQueryService(execRepo, execCache, stateCache, instanceRepo);

        assertEquals("COMPLETED", service.queryStatus(instanceId).orElseThrow().status());

        stateCache.evict(instanceId);

        assertEquals("RUNNING", service.queryStatus(instanceId).orElseThrow().status());
        assertTrue(stateCache.get(instanceId).isEmpty());
    }

    @Test
    /** 方法说明：验证启动控制面尚未刷入业务表时，强一致查询仍能看到实例和当前节点。 */
    void startupChangeSetProvidesStrongConsistentControlPlaneRead() {
        ExecutionTokenRepository execRepo = TestDoubles.executionTokenRepository();
        ExecutionTokenCache execCache = new L1ExecutionTokenCache(100);
        PendingChangeStore stateCache = new PendingChangeStore();
        WorkflowInstanceRepository instanceRepo = TestDoubles.workflowInstanceRepository();
        Long instanceId = 2001L;
        ChangeSet pending = new ChangeSet();
        pending.setInstanceId(instanceId);
        pending.setInstanceStartChange(new InstanceStartChange(
                instanceId, 100L, 1, 9001L, "RUNNING", Map.of("amount", 10),
                LocalDateTime.now(), 3001L));
        pending.setCurrentNodeChange(new CurrentNodeChange(
                instanceId, 3001L, "leaderApprove", "ACTIVE", LocalDateTime.now()));
        stateCache.update(instanceId, pending);

        InstanceQueryService service = new InstanceQueryService(execRepo, execCache, stateCache, instanceRepo);

        assertEquals("RUNNING", service.queryStatus(instanceId).orElseThrow().status());
        assertEquals("leaderApprove", service.queryCurrentNodes(instanceId).getFirst().nodeDefKey());
        assertEquals(3001L, service.queryDetail(instanceId).orElseThrow().rootTokenId());
    }

    @Test
    /** 方法说明：当前节点查询按节点 key 去重、过滤终态 Token、nodeId 由 Token+节点 key 计算，
     *  activatedAt 取持久化更新时间而非每次查询的当前时间。 */
    void queryCurrentNodesDeduplicatesNodeKeyUsesComputedNodeIdAndPersistedTime() {
        ExecutionTokenCache execCache = new L1ExecutionTokenCache(100);
        PendingChangeStore stateCache = new PendingChangeStore();
        WorkflowInstanceRepository instanceRepo = TestDoubles.workflowInstanceRepository();
        Long instanceId = 1001L;
        LocalDateTime startedAt = LocalDateTime.of(2026, 1, 2, 3, 4, 5);
        LocalDateTime joinArrivedAt = LocalDateTime.of(2026, 1, 2, 3, 10, 0);
        LocalDateTime approvalActivatedAt = LocalDateTime.of(2026, 1, 2, 3, 20, 0);
        LocalDateTime oldCompletedAt = LocalDateTime.of(2026, 1, 2, 3, 5, 0);
        instanceRepo.saveInstance(new WorkflowInstanceView(
                instanceId, 100L, 1, 9001L, "RUNNING", 0L, Map.of(), startedAt, null));

        ExecutionToken waitingA = new ExecutionToken(9001L, null, List.of(), "join_gateway0",
                TokenState.WAITING, ScopeType.ROOT, 0, 0);
        ExecutionToken waitingB = new ExecutionToken(9002L, null, List.of(), "join_gateway0",
                TokenState.WAITING, ScopeType.ROOT, 0, 0);
        ExecutionToken terminalOld = new ExecutionToken(9003L, null, List.of(), "completedNode",
                TokenState.COMPLETED, ScopeType.ROOT, 0, 0);
        ExecutionToken active = new ExecutionToken(9004L, null, List.of(), "approval_5",
                TokenState.ACTIVE, ScopeType.ROOT, 0, 0);
        ExecutionTokenRepository execRepo = new ExecutionTokenRepository() {
            private final List<StoredExecutionToken> stored = List.of(
                    new StoredExecutionToken(instanceId, 5L, waitingA, joinArrivedAt),
                    new StoredExecutionToken(instanceId, 6L, waitingB, joinArrivedAt.plusSeconds(1)),
                    new StoredExecutionToken(instanceId, 4L, terminalOld, oldCompletedAt),
                    new StoredExecutionToken(instanceId, 7L, active, approvalActivatedAt));
            /** 方法说明：保存指定 LSN 的 Token 快照，测试桩空实现。 */
            @Override public void save(Long id, long lsn, ExecutionToken token) { }
            /** 方法说明：按版本比较保存 Token 的桩实现，固定返回 true。 */
            @Override public boolean saveIfNewer(Long id, long lsn, ExecutionToken token) { return true; }
            /** 方法说明：按 tokenId 查询内存中的存储 Token。 */
            @Override public Optional<StoredExecutionToken> findById(Long tokenId) {
                return stored.stream().filter(s -> s.token().tokenId() == tokenId).findFirst();
            }
            /** 方法说明：按实例 ID 返回内存中的全部 Token 快照。 */
            @Override public List<StoredExecutionToken> findByInstanceId(Long id) { return stored; }
        };
        InstanceQueryService service = new InstanceQueryService(execRepo, execCache, stateCache, instanceRepo);

        List<CurrentNodeView> nodes = service.queryCurrentNodes(instanceId);

        assertEquals(2, nodes.size(), "同节点多 Token 应合并、终态 Token 应过滤，实际=" + nodes);
        CurrentNodeView join = nodes.stream().filter(n -> "join_gateway0".equals(n.nodeDefKey()))
                .findFirst().orElseThrow();
        assertEquals("WAITING", join.status());
        assertEquals(com.workflow.common.NodeIdCodec.nodeIdFor(9001L, "join_gateway0"), join.nodeId());
        assertEquals(joinArrivedAt, join.activatedAt(), "应使用持久化 Token 更新时间而非 now()");
        CurrentNodeView approval = nodes.stream().filter(n -> "approval_5".equals(n.nodeDefKey()))
                .findFirst().orElseThrow();
        assertEquals("ACTIVE", approval.status());
        assertEquals(com.workflow.common.NodeIdCodec.nodeIdFor(9004L, "approval_5"), approval.nodeId());
        assertEquals(approvalActivatedAt, approval.activatedAt());
        assertFalse(nodes.stream().anyMatch(n -> "completedNode".equals(n.nodeDefKey())));
        assertTrue(nodes.stream().allMatch(n -> n.activatedAt() != null && n.activatedAt().isBefore(startedAt.plusDays(1))));
    }

    @Test
    /** 方法说明：Token 尚未落库时，当前节点 activatedAt 使用未落库流转日志的进入时间，保持多次查询稳定。 */
    void queryCurrentNodesUsesPendingTransitionTimeWhenTokenNotFlushed() {
        ExecutionTokenRepository execRepo = TestDoubles.executionTokenRepository();
        ExecutionTokenCache execCache = new L1ExecutionTokenCache(100);
        PendingChangeStore stateCache = new PendingChangeStore();
        WorkflowInstanceRepository instanceRepo = TestDoubles.workflowInstanceRepository();
        Long instanceId = 2002L;
        LocalDateTime activatedAt = LocalDateTime.of(2026, 2, 3, 4, 5, 6);
        instanceRepo.saveInstance(new WorkflowInstanceView(
                instanceId, 100L, 1, 9101L, "RUNNING", 0L, Map.of(), activatedAt.minusMinutes(1), null));
        ExecutionToken token = ExecutionToken.root(9101L, "approvalX");
        ChangeSet pending = new ChangeSet();
        pending.setInstanceId(instanceId);
        pending.setLsn(9L);
        pending.addTokenSnapshot(token);
        pending.addTransitionLogChange(new TransitionLogChange(
                1L, instanceId, "start", "approvalX", "NODE_TRANSITION", activatedAt));
        stateCache.update(instanceId, pending);
        InstanceQueryService service = new InstanceQueryService(execRepo, execCache, stateCache, instanceRepo);

        List<CurrentNodeView> first = service.queryCurrentNodes(instanceId);
        List<CurrentNodeView> second = service.queryCurrentNodes(instanceId);

        assertEquals(1, first.size());
        assertEquals(com.workflow.common.NodeIdCodec.nodeIdFor(9101L, "approvalX"), first.getFirst().nodeId());
        assertEquals(activatedAt, first.getFirst().activatedAt());
        assertEquals(first.getFirst().activatedAt(), second.getFirst().activatedAt(),
                "activatedAt 不得随每次查询漂移");
    }

    @Test
    /** 方法说明：变量帧合并启动基线与持久化表单变量，表单变量覆盖基线。 */
    void queryVariablesMergesBaselineAndPersistedFormVariables() {
        ExecutionTokenRepository execRepo = TestDoubles.executionTokenRepository();
        ExecutionTokenCache execCache = new L1ExecutionTokenCache(100);
        PendingChangeStore stateCache = new PendingChangeStore();
        WorkflowInstanceRepository instanceRepo = TestDoubles.workflowInstanceRepository();
        Long instanceId = 1001L;
        instanceRepo.saveInstance(new WorkflowInstanceView(
                instanceId, 100L, 1, 9001L, "RUNNING", 0L,
                Map.of("amount", 100), LocalDateTime.now(), null));
        var formVariableMapper = new com.workflow.persistence.mapper.FormVariableMapper() {
            /** 方法说明：删除表单变量的桩实现，固定返回 0。 */
            @Override public int deleteByInstanceAndKey(Long id, String key) { return 0; }
            /** 方法说明：写入表单变量的桩实现，固定返回 1。 */
            @Override public int upsert(com.workflow.persistence.entity.FormVariableEntity e) { return 1; }
            /** 方法说明：批量写入表单变量的桩实现，返回输入数量。 */
            @Override public int batchUpsert(java.util.List<com.workflow.persistence.entity.FormVariableEntity> l) { return l.size(); }
            /** 方法说明：查询实例表单变量并返回 amount=10 的替身数据。 */
            @Override public java.util.List<com.workflow.persistence.entity.FormVariableEntity> selectByInstanceId(Long id) {
                var e = new com.workflow.persistence.entity.FormVariableEntity();
                e.setInstanceId(id);
                e.setVarKey("amount");
                e.setVarValue("10");
                return java.util.List.of(e);
            }
        };
        InstanceQueryService service = new InstanceQueryService(execRepo, execCache, stateCache, instanceRepo);
        service.setFormVariableMapper(formVariableMapper);

        Map<String, Object> variables = service.queryVariables(instanceId);

        // 落库的 amount=10 必须还原为 Integer（历史实现返回字符串，类型信息丢失）
        assertEquals(10, variables.get("amount"));
        assertTrue(variables.get("amount") instanceof Integer, "变量类型必须保真");
    }

    @Test
    /** 方法说明：验证已发布 Holder 快照时状态查询不依赖数据库基线。 */
    void queryStatusUsesPublishedHolderSnapshot() {
        ExecutionTokenRepository execRepo = TestDoubles.executionTokenRepository();
        ExecutionTokenCache execCache = new L1ExecutionTokenCache(100);
        PendingChangeStore stateCache = new PendingChangeStore();
        WorkflowInstanceRepository instanceRepo = new WorkflowInstanceRepository() {
            /** 方法说明：保存实例视图的空实现，验证不依赖数据库写入。 */
            @Override public void saveInstance(WorkflowInstanceView instance) { }
            /** 方法说明：保存当前节点的空实现。 */
            @Override public void saveCurrentNode(CurrentNodeView currentNode) { }
            @Override public void appendRecord(WorkflowRecordView record) { }
            /** 方法说明：查询实例视图桩实现，调用即断言失败以确保不查数据库。 */
            @Override public java.util.Optional<WorkflowInstanceView> findById(Long instanceId) {
                throw new AssertionError("database must not be queried");
            }
            /** 方法说明：返回当前节点空列表的桩实现。 */
            @Override public List<CurrentNodeView> findCurrentNodes(Long instanceId) { return List.of(); }
            /** 方法说明：返回流转记录空列表的桩实现。 */
            @Override public List<WorkflowRecordView> findRecords(Long instanceId) { return List.of(); }
        };
        NodeStateContainerManager holders = new NodeStateContainerManager(10);
        holders.publishStatus(1001L, "RUNNING");

        InstanceQueryService service = new InstanceQueryService(execRepo, execCache, stateCache, instanceRepo, holders);

        assertEquals("RUNNING", service.queryStatus(1001L).orElseThrow().status());
    }

    @Test
    /** 方法说明：读库期间 PendingChangeStore 被 WriteBuffer 刷盘驱逐时，queryDetail 仍能从 prePending 或 Holder 读到 COMPLETED，且复活后立即恢复 RUNNING。 */
    void queryDetailStaysConsistentAcrossEvictionAndRevival() {
        ExecutionTokenRepository execRepo = TestDoubles.executionTokenRepository();
        ExecutionTokenCache execCache = new L1ExecutionTokenCache(100);
        PendingChangeStore pendingStore = new PendingChangeStore();
        NodeStateContainerManager holders = new NodeStateContainerManager(10);

        WorkflowInstanceView staleRunning = new WorkflowInstanceView(
                1001L, 100L, 1, 9001L, "RUNNING", 88L, Map.of(), LocalDateTime.now(), null);
        WorkflowInstanceView flushedCompleted = new WorkflowInstanceView(
                1001L, 100L, 1, 9001L, "COMPLETED", 88L, Map.of(), LocalDateTime.now(), LocalDateTime.now());
        java.util.concurrent.atomic.AtomicReference<WorkflowInstanceView> dbRow =
                new java.util.concurrent.atomic.AtomicReference<>(staleRunning);

        WorkflowInstanceRepository instanceRepo = new WorkflowInstanceRepository() {
            /** 方法说明：将实例视图写入可变数据库行引用，模拟落库结果。 */
            @Override public void saveInstance(WorkflowInstanceView instance) { dbRow.set(instance); }
            /** 方法说明：保存当前节点的空实现。 */
            @Override public void saveCurrentNode(CurrentNodeView currentNode) { }
            @Override public void appendRecord(WorkflowRecordView record) { }
            /** 方法说明：查询前触发 pendingStore 驱逐模拟刷盘，并从数据库行引用返回实例。 */
            @Override public java.util.Optional<WorkflowInstanceView> findById(Long instanceId) {
                pendingStore.evict(instanceId, 100L);
                return java.util.Optional.ofNullable(dbRow.get());
            }
            /** 方法说明：返回当前节点空列表的桩实现。 */
            @Override public List<CurrentNodeView> findCurrentNodes(Long instanceId) { return List.of(); }
            /** 方法说明：返回流转记录空列表的桩实现。 */
            @Override public List<WorkflowRecordView> findRecords(Long instanceId) { return List.of(); }
        };

        ChangeSet completeCs = new ChangeSet();
        completeCs.setInstanceId(1001L);
        completeCs.setLsn(100L);
        completeCs.setInstanceStatusChange(new com.workflow.changeset.InstanceStatusChange("RUNNING", "COMPLETED"));
        pendingStore.update(1001L, completeCs);

        InstanceQueryService service = new InstanceQueryService(execRepo, execCache, pendingStore, instanceRepo, holders);
        WorkflowInstanceView detail1 = service.queryDetail(1001L).orElseThrow();
        assertEquals("COMPLETED", detail1.status());
        assertTrue(detail1.finishedAt() != null, "终态详情应带 finishedAt");

        // 模拟 DB 已落 COMPLETED，随后撤回复活发布 RUNNING 到 Holder -> queryDetail 立即返回 RUNNING
        dbRow.set(flushedCompleted);
        holders.publishStatus(1001L, "RUNNING");
        WorkflowInstanceView detail2 = service.queryDetail(1001L).orElseThrow();
        assertEquals("RUNNING", detail2.status());
        assertEquals(null, detail2.finishedAt());
    }
}
