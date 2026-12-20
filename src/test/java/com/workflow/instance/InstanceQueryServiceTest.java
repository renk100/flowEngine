/** 模块说明：验证 InstanceQueryService 强一致查询路径在 WAL 落库前返回正确状态。 */
package com.workflow.instance;

import com.workflow.TestDoubles;
import com.workflow.changeset.ChangeSet;
import com.workflow.changeset.NodeStatusChange;
import com.workflow.changeset.TaskStatusChange;
import com.workflow.changeset.InstanceStartChange;
import com.workflow.changeset.CurrentNodeChange;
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
            @Override public int deleteByInstanceAndKey(Long id, String key) { return 0; }
            @Override public int upsert(com.workflow.persistence.entity.FormVariableEntity e) { return 1; }
            @Override public int batchUpsert(java.util.List<com.workflow.persistence.entity.FormVariableEntity> l) { return l.size(); }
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
            @Override public void saveInstance(WorkflowInstanceView instance) { }
            @Override public void saveCurrentNode(CurrentNodeView currentNode) { }
            @Override public void appendRecord(WorkflowRecordView record) { }
            @Override public java.util.Optional<WorkflowInstanceView> findById(Long instanceId) {
                throw new AssertionError("database must not be queried");
            }
            @Override public List<CurrentNodeView> findCurrentNodes(Long instanceId) { return List.of(); }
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
            @Override public void saveInstance(WorkflowInstanceView instance) { dbRow.set(instance); }
            @Override public void saveCurrentNode(CurrentNodeView currentNode) { }
            @Override public void appendRecord(WorkflowRecordView record) { }
            @Override public java.util.Optional<WorkflowInstanceView> findById(Long instanceId) {
                pendingStore.evict(instanceId, 100L);
                return java.util.Optional.ofNullable(dbRow.get());
            }
            @Override public List<CurrentNodeView> findCurrentNodes(Long instanceId) { return List.of(); }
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
