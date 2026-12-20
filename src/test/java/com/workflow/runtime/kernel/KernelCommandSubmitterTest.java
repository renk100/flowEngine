/** 模块说明：验证 KernelCommandSubmitter 命令调配与执行。 */
package com.workflow.runtime.kernel;

import com.workflow.TestDoubles;
import com.workflow.api.dto.Command;
import com.workflow.common.enums.ActionType;
import com.workflow.common.enums.SignStrategyType;
import com.workflow.definition.model.ExecutionGraphNode;
import com.workflow.runtime.cache.L1ExecutionTokenCache;
import com.workflow.runtime.applier.DefaultPlannedActionApplier;
import com.workflow.runtime.node.ApprovalNodeExecutor;
import com.workflow.runtime.node.KernelSignal;
import com.workflow.runtime.model.ScopeType;
import com.workflow.runtime.model.TokenState;
import com.workflow.runtime.model.ExecutionToken;
import com.workflow.runtime.node.NodeExecutionCommand;
import com.workflow.runtime.node.NodeExecutionResult;
import com.workflow.changeset.ChangeSet;
import com.workflow.changeset.InstanceStatusChange;
import com.workflow.runtime.planner.ApprovalPlanner;
import com.workflow.runtime.planner.strategy.CountersignStrategy;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.util.Map;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class KernelCommandSubmitterTest {

    @Test
    /** 方法说明：提交命令经 Kernel 执行后持久化 Token 快照并写入 L1 缓存。 */
    void submitterExecutesCommandThroughKernelAndUpdatesCacheAndRepository() {
        var nodeExecutor = new ApprovalNodeExecutor(
                new ApprovalPlanner(Map.of(SignStrategyType.COUNTERSIGN, new CountersignStrategy())),
                new DefaultPlannedActionApplier(),
                key -> ExecutionGraphNode.approval(key, SignStrategyType.COUNTERSIGN, 1.0, 8, List.of()));
        var kernel = new DefaultWorkflowKernel(nodeExecutor);
        var repository = TestDoubles.executionTokenRepository();
        var cache = new L1ExecutionTokenCache(100);
        // 装配真实 Kernel、内存 Token 仓库与 L1 缓存
        var submitter = new KernelCommandSubmitter(kernel, repository, cache);

        Command command = new Command();
        command.setCommandId("cmd-101");
        command.setInstanceId(1001L);
        command.setTaskId(11L);
        command.setAction(ActionType.APPROVE);

        // 提交命令后应持久化 Token 快照并回填缓存
        boolean submitted = submitter.submit(command);

        assertTrue(submitted);
        assertEquals(1, repository.findByInstanceId(1001L).size());
        assertTrue(cache.get(11L).isPresent());
    }

    @Test
    /** 方法说明：子 Scope 完成后提交器移除子 Token 并完成父 Scope。 */
    void submitterCompletesParentScopeAfterChildCompletion() {
        var repository = TestDoubles.executionTokenRepository();
        var parent = com.workflow.runtime.model.ExecutionToken.root(7000L, "subProcess");
        var child = com.workflow.runtime.model.ExecutionToken.child(8001L, 7000L, "end", ScopeType.SUB_PROCESS)
                .withTokenState(TokenState.COMPLETED);
        repository.save(1001L, 0L, parent.withChildren(java.util.List.of(8001L)));
        repository.save(1001L, 0L, child);
        WorkflowKernel kernel = command -> new KernelResult(
                child,
                List.of(),
                new ChangeSet(),
                List.of(KernelSignal.none()),
                null,
                new ScopeCompletion(8001L, 7000L));
        var submitter = new KernelCommandSubmitter(kernel, repository, new L1ExecutionTokenCache(10));
        Command command = new Command();
        command.setCommandId("scope-complete");
        command.setInstanceId(1001L);
        command.setTaskId(8001L);
        command.setAction(ActionType.APPROVE);

        assertTrue(submitter.submit(command));
        assertEquals(TokenState.COMPLETED, repository.findById(7000L).orElseThrow().token().tokenState());
        assertTrue(repository.findById(7000L).orElseThrow().token().childTokenIds().isEmpty());
    }

    @Test
    /** 方法说明：ROOT END 终止实例时，同一实例中未完成的兄弟分支必须置 CANCELED。 */
    void submitterCancelsUnfinishedSiblingsWhenRootEndTerminatesInstance() {
        var repository = TestDoubles.executionTokenRepository();
        ExecutionToken parent = ExecutionToken.root(7000L, "parallelGateway");
        ExecutionToken sibling = ExecutionToken.child(8002L, 7000L, "approval", ScopeType.ROOT)
                .withTokenState(TokenState.ACTIVE);
        ExecutionToken ended = ExecutionToken.child(8001L, 7000L, "end", ScopeType.ROOT)
                .withTokenState(TokenState.COMPLETED);
        repository.save(1001L, 0L, parent.withChildren(List.of(8001L, 8002L)));
        repository.save(1001L, 0L, sibling);
        repository.save(1001L, 0L, ended);
        ChangeSet changeSet = new ChangeSet();
        changeSet.setInstanceStatusChange(new InstanceStatusChange("RUNNING", "COMPLETED"));
        WorkflowKernel kernel = command -> new KernelResult(
                ended, List.of(), changeSet, List.of(KernelSignal.none()), null, null);
        var submitter = new KernelCommandSubmitter(kernel, repository, new L1ExecutionTokenCache(10));
        Command command = new Command();
        command.setCommandId("root-end");
        command.setInstanceId(1001L);
        command.setTaskId(8001L);
        command.setAction(ActionType.APPROVE);

        assertTrue(submitter.submit(command));

        ExecutionToken canceledSibling = changeSet.getTokenSnapshots().stream()
                .filter(token -> token.tokenId() == 8002L)
                .findFirst()
                .orElseThrow();
        assertEquals(TokenState.CANCELED, canceledSibling.tokenState());
        assertEquals(TokenState.COMPLETED, changeSet.getTokenSnapshots().stream()
                .filter(token -> token.tokenId() == 8001L)
                .findFirst()
                .orElseThrow()
                .tokenState());
    }

    @Test
    /** 方法说明：任务命令的目标节点与 Token 当前位置不一致（过期任务/节点已流转）必须被拒绝，
     * 不得以"旧 nodeId + Token 当前节点 key"的混合状态派发——否则 Token 停在网关时会重复 fork，
     * 分支任务被反复作废重建（实测 9 次重复 fork、70 个 VOIDED 任务）。 */
    void rejectsStaleTaskCommandWhenNodeMismatchesTokenPosition() {
        var repository = TestDoubles.executionTokenRepository();
        ExecutionToken token = ExecutionToken.root(9101L, "gateway");
        repository.save(1001L, 0L, token);
        AtomicReference<Boolean> kernelInvoked = new AtomicReference<>(false);
        WorkflowKernel kernel = command -> {
            kernelInvoked.set(true);
            return new KernelResult(token, List.of(), new ChangeSet(),
                    List.of(KernelSignal.none()), null, null);
        };
        var submitter = new KernelCommandSubmitter(kernel, repository, new L1ExecutionTokenCache(10));
        Command command = new Command();
        command.setCommandId("stale-task");
        command.setInstanceId(1001L);
        command.setTaskId(77L);
        command.setNodeId(999999L);
        command.setAction(ActionType.APPROVE);

        assertThrows(WorkflowNodeTerminalException.class, () -> submitter.submit(command));
        assertEquals(false, kernelInvoked.get(), "过期命令不得进入 Kernel 派发");
    }

    @Test
    /** 方法说明：节点/实例终态时回收活动节点路由——防止集合只增不减（陈旧节点导致 WF-3101 歧义 + Redis 膨胀）。 */
    void submitterReclaimsActiveNodesOnTerminalChanges() {
        var repository = TestDoubles.executionTokenRepository();
        ExecutionToken token = ExecutionToken.root(9001L, "approve");
        repository.save(1001L, 0L, token);
        ChangeSet changeSet = new ChangeSet();
        changeSet.setNodeStatusChange(new com.workflow.changeset.NodeStatusChange(
                com.workflow.common.enums.NodeStatus.PENDING, com.workflow.common.enums.NodeStatus.APPROVED,
                0L, "approve", 555L));
        changeSet.setInstanceStatusChange(new com.workflow.changeset.InstanceStatusChange("RUNNING", "COMPLETED"));
        WorkflowKernel kernel = command -> new KernelResult(
                token, List.of(), changeSet, List.of(KernelSignal.none()), null, null);
        var submitter = new KernelCommandSubmitter(kernel, repository, new L1ExecutionTokenCache(10));
        RecordingRouteIndex routeIndex = new RecordingRouteIndex();
        submitter.setRouteIndex(routeIndex);
        Command command = new Command();
        command.setCommandId("reclaim-1");
        command.setInstanceId(1001L);
        command.setAction(ActionType.APPROVE);

        assertTrue(submitter.submit(command));

        assertTrue(routeIndex.removed.contains("1001:555"), "节点终态应回收活动节点");
        assertTrue(routeIndex.cleared.contains(1001L), "实例终态应清空活动节点集合");
    }

    /** 记录型路由索引：断言终态回收接线（P1-2）。 */
    private static final class RecordingRouteIndex implements com.workflow.resolver.RouteIndex {
        private final java.util.List<String> removed =
                java.util.Collections.synchronizedList(new java.util.ArrayList<>());
        private final java.util.List<Long> cleared =
                java.util.Collections.synchronizedList(new java.util.ArrayList<>());

        /** 方法说明：按任务 ID 查询路由信息（测试替身）。 */
        @Override public java.util.Optional<com.workflow.resolver.RouteInfo> getTaskRoute(Long taskId) {
            return java.util.Optional.empty();
        }
        /** 方法说明：缓存任务路由信息（测试替身）。 */
        @Override public void putTaskRoute(Long taskId, com.workflow.resolver.RouteInfo routeInfo) { }
        /** 方法说明：查询实例活动节点列表（测试替身）。 */
        @Override public java.util.List<Long> getActiveNodes(Long instanceId) { return java.util.List.of(); }
        /** 方法说明：登记实例活动节点（测试替身）。 */
        @Override public void putActiveNode(Long instanceId, Long nodeId) { }
        /** 方法说明：移除实例活动节点（测试替身）。 */
        @Override public void removeActiveNode(Long instanceId, Long nodeId) {
            removed.add(instanceId + ":" + nodeId);
        }
        /** 方法说明：清空实例活动节点（测试替身）。 */
        @Override public void clearActiveNodes(Long instanceId) { cleared.add(instanceId); }
    }

    @Test
    /** 方法说明：后续命令必须把实例持久化变量传给网关或节点执行器。 */
    void submitterLoadsInstanceVariablesIntoNodeCommand() {
        var executionRepository = TestDoubles.executionTokenRepository();
        var instanceRepository = TestDoubles.workflowInstanceRepository();
        instanceRepository.saveInstance(new com.workflow.instance.WorkflowInstanceView(
                1001L, 200L, 1, 9001L, "RUNNING", 90001L,
                Map.of("amount", 12000, "riskLevel", "HIGH"), LocalDateTime.now(), null));
        AtomicReference<Map<String, Object>> observed = new AtomicReference<>();
        ExecutionToken token = ExecutionToken.root(9001L, "gateway", 200L, 1);
        executionRepository.save(1001L, 0L, token);
        WorkflowKernel kernel = command -> {
            observed.set(command.variables());
            return new KernelResult(token, List.of(), new ChangeSet(), List.of(KernelSignal.none()), null, null);
        };
        var submitter = new KernelCommandSubmitter(
                kernel, executionRepository, new L1ExecutionTokenCache(10),
                null, null, null, null, instanceRepository);
        Command command = new Command();
        command.setCommandId("variables-1");
        command.setInstanceId(1001L);
        command.setNodeId(10L);

        assertTrue(submitter.submit(command));
        assertEquals(Map.of("amount", 12000, "riskLevel", "HIGH"), observed.get());
    }

    @Test
    /** 方法说明：审批改量落库后，即便 PendingChangeStore 已 evict，条件路由仍须从 form_variable 表读回最新值。 */
    void submitterReadsPersistedFormVariablesAfterCacheEviction() {
        var executionRepository = TestDoubles.executionTokenRepository();
        var instanceRepository = TestDoubles.workflowInstanceRepository();
        // 启动基线 amount=100（复现用户场景：原始实例变量）
        instanceRepository.saveInstance(new com.workflow.instance.WorkflowInstanceView(
                1001L, 200L, 1, 9001L, "RUNNING", 90001L,
                Map.of("amount", 100), LocalDateTime.now(), null));
        var formVariableMapper = new com.workflow.persistence.mapper.FormVariableMapper() {
            /** 方法说明：按实例与变量 key 删除表单变量（测试替身）。 */
            @Override public int deleteByInstanceAndKey(Long instanceId, String varKey) { return 0; }
            /** 方法说明：新增或更新记录（测试替身返回影响行数）。 */
            @Override public int upsert(com.workflow.persistence.entity.FormVariableEntity entity) { return 1; }
            /** 方法说明：批量新增或更新记录（测试替身返回处理条数）。 */
            @Override public int batchUpsert(java.util.List<com.workflow.persistence.entity.FormVariableEntity> entities) { return entities.size(); }
            /** 方法说明：按实例 ID 查询记录列表（测试替身）。 */
            @Override public java.util.List<com.workflow.persistence.entity.FormVariableEntity> selectByInstanceId(Long instanceId) {
                var e = new com.workflow.persistence.entity.FormVariableEntity();
                e.setInstanceId(instanceId);
                e.setVarKey("amount");
                e.setVarValue("10");
                return java.util.List.of(e);
            }
        };
        AtomicReference<Map<String, Object>> observed = new AtomicReference<>();
        ExecutionToken token = ExecutionToken.root(9001L, "approval", 200L, 1);
        executionRepository.save(1001L, 0L, token);
        WorkflowKernel kernel = command -> {
            observed.set(command.variables());
            return new KernelResult(token, List.of(), new ChangeSet(), List.of(KernelSignal.none()), null, null);
        };
        // pendingChangeStore 传 null 模拟 WAL 确认后 WriteBuffer 落库并 evict，缓存已无改量
        var submitter = new KernelCommandSubmitter(
                kernel, executionRepository, new L1ExecutionTokenCache(10),
                null, null, null, null, instanceRepository);
        submitter.setFormVariableMapper(formVariableMapper);
        Command command = new Command();
        command.setCommandId("form-var-1");
        command.setInstanceId(1001L);
        command.setNodeId(10L);

        assertTrue(submitter.submit(command));
        // 持久化表单变量 amount=10 必须覆盖启动基线 amount=100，且类型无损（Integer，不是字符串）
        assertEquals(10, observed.get().get("amount"));
        assertTrue(observed.get().get("amount") instanceof Integer, "变量类型必须保真");
    }

    @Test
    /** 方法说明：变量缓存生效——第二次命令复用启动变量基线与改量存在性标记，不再查询 DB。 */
    void submitterReusesVariableCachesOnSecondCommand() {
        var executionRepository = TestDoubles.executionTokenRepository();
        var instanceRepository = TestDoubles.workflowInstanceRepository();
        instanceRepository.saveInstance(new com.workflow.instance.WorkflowInstanceView(
                1001L, 200L, 1, 9001L, "RUNNING", 90001L,
                Map.of("amount", 12000), LocalDateTime.now(), null));
        java.util.concurrent.atomic.AtomicInteger queryCount = new java.util.concurrent.atomic.AtomicInteger();
        var formVariableMapper = new com.workflow.persistence.mapper.FormVariableMapper() {
            /** 方法说明：按实例与变量 key 删除表单变量（测试替身）。 */
            @Override public int deleteByInstanceAndKey(Long instanceId, String varKey) { return 0; }
            /** 方法说明：新增或更新记录（测试替身返回影响行数）。 */
            @Override public int upsert(com.workflow.persistence.entity.FormVariableEntity entity) { return 1; }
            /** 方法说明：批量新增或更新记录（测试替身返回处理条数）。 */
            @Override public int batchUpsert(java.util.List<com.workflow.persistence.entity.FormVariableEntity> entities) { return entities.size(); }
            /** 方法说明：按实例 ID 查询记录列表（测试替身）。 */
            @Override public java.util.List<com.workflow.persistence.entity.FormVariableEntity> selectByInstanceId(Long instanceId) {
                queryCount.incrementAndGet();
                return List.of();
            }
        };
        AtomicReference<Map<String, Object>> observed = new AtomicReference<>();
        ExecutionToken token = ExecutionToken.root(9001L, "gateway", 200L, 1);
        executionRepository.save(1001L, 0L, token);
        WorkflowKernel kernel = command -> {
            observed.set(command.variables());
            return new KernelResult(token, List.of(), new ChangeSet(), List.of(KernelSignal.none()), null, null);
        };
        var submitter = new KernelCommandSubmitter(
                kernel, executionRepository, new L1ExecutionTokenCache(10),
                null, null, null, null, instanceRepository);
        submitter.setFormVariableMapper(formVariableMapper);
        for (int i = 0; i < 3; i++) {
            Command command = new Command();
            command.setCommandId("cache-" + i);
            command.setInstanceId(1001L);
            command.setNodeId(10L);
            assertTrue(submitter.submit(command));
        }
        // 首次查询一次回填缓存，后两次命令零 DB 查询
        assertEquals(1, queryCount.get());
        assertEquals(12000, observed.get().get("amount"));
    }

    @Test
    /** 方法说明：多人会签场景下，某任务已审批完成但节点尚在等待其他人（非终态）时，再次提交该任务必须抛 WF-3203。 */
    void submitterRejectsReApprovalOnAlreadyCompletedTaskInPendingCountersignNode() {
        var executionRepository = TestDoubles.executionTokenRepository();
        ExecutionToken token = ExecutionToken.root(9001L, "approve");
        executionRepository.save(1001L, 0L, token);
        long nodeId = com.workflow.common.NodeIdCodec.nodeIdFor(9001L, "approve");

        com.workflow.runtime.state.NodeStateRepository nodeStateRepo =
                new com.workflow.runtime.state.NodeStateRepository() {
                    @Override
                    public java.util.Optional<com.workflow.runtime.state.NodeState> find(
                            Long instanceId, Long id, String nodeDefKey) {
                        com.workflow.runtime.state.NodeState state =
                                com.workflow.runtime.state.NodeState.freshInit(instanceId, id, nodeDefKey, 2);
                        state.registerTask(701L);
                        state.registerTask(702L);
                        // 701L 已被审批通过，702L 仍 PENDING，节点尚未终态
                        state.setStatus(701L, com.workflow.common.enums.TaskStatus.APPROVED);
                        return java.util.Optional.of(state);
                    }
                };

        java.util.concurrent.atomic.AtomicBoolean kernelCalled = new java.util.concurrent.atomic.AtomicBoolean(false);
        WorkflowKernel kernel = command -> {
            kernelCalled.set(true);
            return new KernelResult(token, List.of(), new ChangeSet(), List.of(KernelSignal.none()), null, null);
        };
        var submitter = new KernelCommandSubmitter(
                kernel, executionRepository, new L1ExecutionTokenCache(10),
                null, null, null, null, null, null, null, nodeStateRepo);

        Command reApprove = new Command();
        reApprove.setCommandId("new-cmd-after-done");
        reApprove.setInstanceId(1001L);
        reApprove.setNodeId(nodeId);
        reApprove.setTaskId(701L);
        reApprove.setAction(ActionType.APPROVE);

        assertThrows(WorkflowNodeTerminalException.class, () -> submitter.submit(reApprove));
        assertEquals(false, kernelCalled.get(), "已处理任务重复操作不得进入 Kernel");
    }

    @Test
    /** 方法说明：线性无分支/无网关定义在实例启动预热变量后，带变量审批进入终态时应跳过无用的表单/实例/Token 仓库回查。 */
    void terminalApprovalWithVariablesOnLinearFlowSkipsUnnecessaryDbScans() {
        var registry = new com.workflow.definition.registry.InMemoryProcessDefinitionRegistry();
        registry.registerJson("""
                {"processDefId":701,"version":1,"startNodeKey":"start",
                 "nodes":[
                   {"key":"start","type":"START","edges":[{"target":"a1"}]},
                   {"key":"a1","type":"APPROVAL","strategy":"COUNTERSIGN","edges":[{"target":"end"}]},
                   {"key":"end","type":"END","edges":[]}
                 ]}
                """);
        var compiled = registry.find(701L, 1).orElseThrow();
        var baseTokenRepo = TestDoubles.executionTokenRepository();
        ExecutionToken rootToken = ExecutionToken.root(9701L, "a1", 701L, 1);
        baseTokenRepo.save(1701L, 0L, rootToken);

        java.util.concurrent.atomic.AtomicInteger tokenListQueries = new java.util.concurrent.atomic.AtomicInteger();
        var tokenRepo = new com.workflow.runtime.token.ExecutionTokenRepository() {
            /** 方法说明：保存记录到内存仓库（测试替身）。 */
            @Override public void save(Long instanceId, long lsn, ExecutionToken token) { baseTokenRepo.save(instanceId, lsn, token); }
            /** 方法说明：仅当 LSN 更新时保存 Token 快照（测试替身）。 */
            @Override public boolean saveIfNewer(Long instanceId, long lsn, ExecutionToken token) { return baseTokenRepo.saveIfNewer(instanceId, lsn, token); }
            /** 方法说明：按主键查询记录（测试替身返回内存对象）。 */
            @Override public java.util.Optional<com.workflow.runtime.token.StoredExecutionToken> findById(Long tokenId) { return baseTokenRepo.findById(tokenId); }
            /** 方法说明：按实例 ID 查询记录列表（测试替身）。 */
            @Override public java.util.List<com.workflow.runtime.token.StoredExecutionToken> findByInstanceId(Long instanceId) {
                tokenListQueries.incrementAndGet();
                return baseTokenRepo.findByInstanceId(instanceId);
            }
        };

        java.util.concurrent.atomic.AtomicInteger formVarQueries = new java.util.concurrent.atomic.AtomicInteger();
        var formVarMapper = (com.workflow.persistence.mapper.FormVariableMapper) java.lang.reflect.Proxy.newProxyInstance(
                com.workflow.persistence.mapper.FormVariableMapper.class.getClassLoader(),
                new Class<?>[]{com.workflow.persistence.mapper.FormVariableMapper.class},
                (proxy, method, args) -> {
                    if ("selectByInstanceId".equals(method.getName())) {
                        formVarQueries.incrementAndGet();
                        return List.of();
                    }
                    return 0;
                });

        java.util.concurrent.atomic.AtomicInteger instanceQueries = new java.util.concurrent.atomic.AtomicInteger();
        var instanceRepo = new com.workflow.instance.WorkflowInstanceRepository() {
            /** 方法说明：保存流程实例视图到内存仓库（测试替身）。 */
            @Override public void saveInstance(com.workflow.instance.WorkflowInstanceView instance) { }
            /** 方法说明：保存实例当前节点（测试替身）。 */
            @Override public void saveCurrentNode(com.workflow.instance.CurrentNodeView currentNode) { }
            /** 方法说明：追加实例流转记录（测试替身写入内存列表）。 */
            @Override public void appendRecord(com.workflow.instance.WorkflowRecordView record) { }
            /** 方法说明：按主键查询记录（测试替身返回内存对象）。 */
            @Override public java.util.Optional<com.workflow.instance.WorkflowInstanceView> findById(Long id) {
                instanceQueries.incrementAndGet();
                return java.util.Optional.empty();
            }
            /** 方法说明：查询实例当前节点列表（测试替身）。 */
            @Override public List<com.workflow.instance.CurrentNodeView> findCurrentNodes(Long id) { return List.of(); }
            /** 方法说明：按实例 ID 查询流转记录（测试替身）。 */
            @Override public List<com.workflow.instance.WorkflowRecordView> findRecords(Long id) { return List.of(); }
        };

        ChangeSet terminalChange = new ChangeSet();
        terminalChange.setInstanceStatusChange(new com.workflow.changeset.InstanceStatusChange("RUNNING", "COMPLETED"));
        ExecutionToken completedToken = rootToken.moveTo("end").withTokenState(com.workflow.runtime.model.TokenState.COMPLETED);
        WorkflowKernel kernel = cmd -> new KernelResult(
                completedToken, List.of(), terminalChange, List.of(KernelSignal.none()), null, null);

        L1ExecutionTokenCache tokenCache = new L1ExecutionTokenCache(10);
        tokenCache.put(rootToken);
        var holderMgr = new com.workflow.runtime.cache.NodeStateContainerManager(10);
        long nodeId = com.workflow.common.NodeIdCodec.nodeIdFor(9701L, "a1");
        var nodeState = com.workflow.runtime.state.NodeState.freshInit(1701L, nodeId, "a1", 1);
        nodeState.registerTask(8701L);
        holderMgr.publish(nodeState);
        holderMgr.publishStatus(1701L, "RUNNING");

        var submitter = new KernelCommandSubmitter(
                kernel, tokenRepo, tokenCache, null, null, null, registry, instanceRepo);
        submitter.setFormVariableMapper(formVarMapper);
        submitter.setNodeStateContainerManager(holderMgr);
        submitter.seedStartupVariables(1701L, Map.of("init", 1), false);

        Command approve = new Command();
        approve.setCommandId("fast-terminal-1");
        approve.setInstanceId(1701L);
        approve.setNodeId(nodeId);
        approve.setTaskId(8701L);
        approve.setTokenId(9701L);
        approve.setAction(ActionType.APPROVE);
        approve.getExtra().put("variables", Map.of("ack", 1));

        assertTrue(submitter.submit(approve));
        assertEquals(0, instanceQueries.get(), "预热启动变量后不应查 process_instance");
        assertEquals(0, formVarQueries.get(), "已预热无表单变量标记时不应查 form_variable");
        assertEquals(0, tokenListQueries.get(), "线性单 Token 定义不应扫 execution_token");
        assertEquals(compiled.startNodeKey(), "start");
    }

    @Test
    /** 方法说明：内联子流程（SUBPROCESS）子 Token 走到 END 后，父 Token 推进并自动激活下游审批节点。 */
    void inlineSubProcessResumesParentAndActivatesDownstreamApproval() {
        String dsl = """
                {
                  "processDefId": 910,
                  "version": 1,
                  "startNodeKey": "start",
                  "nodes": [
                    {"key":"start","type":"START","edges":[{"target":"sub"}]},
                    {"key":"sub","type":"SUBPROCESS","subProcessStartNodeKey":"spStart","edges":[{"target":"afterSub"}]},
                    {"key":"afterSub","type":"APPROVAL","strategy":"OR_SIGN","assignees":[101],"edges":[{"target":"end"},{"target":"end","trigger":"REJECT"}]},
                    {"key":"spStart","type":"APPROVAL","strategy":"OR_SIGN","assignees":[201],"edges":[{"target":"spEnd"},{"target":"spEnd","trigger":"REJECT"}]},
                    {"key":"spEnd","type":"END","edges":[]},
                    {"key":"end","type":"END","edges":[]}
                  ]
                }
                """;
        var registry = new com.workflow.definition.registry.InMemoryProcessDefinitionRegistry();
        var compiled = registry.registerJson(dsl);
        var nodeDefProvider = registry.getNodeDefinitionProvider(910L, 1);

        var idGen = new java.util.concurrent.atomic.AtomicLong(5000L);
        var approvalExecutor = new ApprovalNodeExecutor(
                new ApprovalPlanner(Map.of(
                        SignStrategyType.COUNTERSIGN, new com.workflow.runtime.planner.strategy.CountersignStrategy(),
                        SignStrategyType.OR_SIGN, new com.workflow.runtime.planner.strategy.OrSignStrategy(),
                        SignStrategyType.PERCENTAGE, new com.workflow.runtime.planner.strategy.PercentageSignStrategy(0.5))),
                new DefaultPlannedActionApplier(),
                nodeDefProvider,
                idGen::incrementAndGet);
        var router = new com.workflow.runtime.node.DefinitionScopedNodeExecutorRouter(
                approvalExecutor,
                new com.workflow.runtime.node.StartNodeExecutor(nodeDefProvider),
                new com.workflow.runtime.node.EndNodeExecutor(),
                approvalExecutor);
        var tokenManager = new com.workflow.runtime.token.DefaultExecutionTokenManager(
                new java.util.concurrent.atomic.AtomicLong(8000L)::incrementAndGet);
        var kernel = new DefaultWorkflowKernel(router, null, tokenManager, compiled);

        var tokenRepo = TestDoubles.executionTokenRepository();
        var tokenCache = new L1ExecutionTokenCache(32);
        var pendingStore = new com.workflow.runtime.cache.PendingChangeStore();
        var holderMgr = new com.workflow.runtime.cache.NodeStateContainerManager(32);
        var submitter = new KernelCommandSubmitter(
                kernel, tokenRepo, tokenCache, null, null, pendingStore, registry, null);
        submitter.setNodeStateContainerManager(holderMgr);

        ExecutionToken parent = ExecutionToken.root(7000L, "sub", 910L, 1).withChildren(List.of(8001L));
        ExecutionToken child = ExecutionToken.child(8001L, 7000L, "spStart", ScopeType.SUB_PROCESS, 910L, 1);
        tokenRepo.save(2001L, 0L, parent);
        tokenRepo.save(2001L, 0L, child);
        tokenCache.put(parent);
        tokenCache.put(child);

        long spNodeId = com.workflow.common.NodeIdCodec.nodeIdFor(8001L, "spStart");
        var spState = com.workflow.runtime.state.NodeState.freshInit(2001L, spNodeId, "spStart", 1);
        spState.registerTask(5001L);
        holderMgr.publish(spState);
        holderMgr.publishStatus(2001L, "RUNNING");

        Command approve = new Command();
        approve.setCommandId("sub-complete-1");
        approve.setInstanceId(2001L);
        approve.setNodeId(spNodeId);
        approve.setTaskId(5001L);
        approve.setTokenId(8001L);
        approve.setAction(ActionType.APPROVE);

        assertTrue(submitter.submit(approve));

        ExecutionToken savedChild = tokenRepo.findById(8001L).orElseThrow().token();
        ExecutionToken savedParent = tokenRepo.findById(7000L).orElseThrow().token();
        assertEquals(TokenState.COMPLETED, savedChild.tokenState());
        assertEquals("spEnd", savedChild.currentNodeKey());
        assertEquals("afterSub", savedParent.currentNodeKey());
        assertEquals(TokenState.ACTIVE, savedParent.tokenState());
        assertTrue(savedParent.childTokenIds().isEmpty());

        var cs = pendingStore.get(2001L).orElseThrow();
        assertTrue(cs.getNewTasks().stream().anyMatch(t ->
                Long.valueOf(101L).equals(t.assigneeId())
                        && Long.valueOf(com.workflow.common.NodeIdCodec.nodeIdFor(7000L, "afterSub")).equals(t.nodeId())));
        assertTrue(cs.getInstanceStatusChange() == null
                || !"COMPLETED".equals(cs.getInstanceStatusChange().newStatus()));
    }

    @Test
    /** 方法说明：并行分支里的 MULTI_INSTANCE 全部结束后，父分支自动推进至 JOIN_GATEWAY 汇聚并激活后续节点。 */
    void multiInstanceInParallelBranchConvergesAtJoinGateway() {
        String dsl = """
                {
                  "processDefId": 911,
                  "version": 1,
                  "startNodeKey": "start",
                  "nodes": [
                    {"key":"start","type":"START","edges":[{"target":"parallelGw"}]},
                    {"key":"parallelGw","type":"PARALLEL_GATEWAY","edges":[{"target":"branchApprove"},{"target":"mi"}]},
                    {"key":"branchApprove","type":"APPROVAL","strategy":"OR_SIGN","assignees":[10],"edges":[{"target":"joinGw"}]},
                    {"key":"mi","type":"MULTI_INSTANCE","multiInstanceTargets":["miWork"],"edges":[{"target":"joinGw"}]},
                    {"key":"miWork","type":"APPROVAL","strategy":"OR_SIGN","assignees":[20],"edges":[{"target":"miEnd"},{"target":"miEnd","trigger":"REJECT"}]},
                    {"key":"miEnd","type":"END","edges":[]},
                    {"key":"joinGw","type":"JOIN_GATEWAY","edges":[{"target":"finalApprove"}]},
                    {"key":"finalApprove","type":"APPROVAL","strategy":"OR_SIGN","assignees":[301],"edges":[{"target":"end"},{"target":"end","trigger":"REJECT"}]},
                    {"key":"end","type":"END","edges":[]}
                  ]
                }
                """;
        var registry = new com.workflow.definition.registry.InMemoryProcessDefinitionRegistry();
        var compiled = registry.registerJson(dsl);
        var nodeDefProvider = registry.getNodeDefinitionProvider(911L, 1);

        var approvalExecutor = new ApprovalNodeExecutor(
                new ApprovalPlanner(Map.of(
                        SignStrategyType.COUNTERSIGN, new com.workflow.runtime.planner.strategy.CountersignStrategy(),
                        SignStrategyType.OR_SIGN, new com.workflow.runtime.planner.strategy.OrSignStrategy(),
                        SignStrategyType.PERCENTAGE, new com.workflow.runtime.planner.strategy.PercentageSignStrategy(0.5))),
                new DefaultPlannedActionApplier(),
                nodeDefProvider,
                new java.util.concurrent.atomic.AtomicLong(6000L)::incrementAndGet);
        var router = new com.workflow.runtime.node.DefinitionScopedNodeExecutorRouter(
                approvalExecutor,
                new com.workflow.runtime.node.StartNodeExecutor(nodeDefProvider),
                new com.workflow.runtime.node.EndNodeExecutor(),
                approvalExecutor);
        var tokenManager = new com.workflow.runtime.token.DefaultExecutionTokenManager(
                new java.util.concurrent.atomic.AtomicLong(9000L)::incrementAndGet);
        var kernel = new DefaultWorkflowKernel(router, null, tokenManager, compiled);

        var tokenRepo = TestDoubles.executionTokenRepository();
        var tokenCache = new L1ExecutionTokenCache(32);
        var pendingStore = new com.workflow.runtime.cache.PendingChangeStore();
        var holderMgr = new com.workflow.runtime.cache.NodeStateContainerManager(32);
        var submitter = new KernelCommandSubmitter(
                kernel, tokenRepo, tokenCache, null, null, pendingStore, registry, null);
        submitter.setNodeStateContainerManager(holderMgr);

        ExecutionToken rootGw = ExecutionToken.root(7100L, "parallelGw", 911L, 1).withChildren(List.of(7101L, 7102L));
        ExecutionToken branch1AtJoin = ExecutionToken.child(7101L, 7100L, "joinGw", ScopeType.ROOT, 911L, 1)
                .withTokenState(TokenState.WAITING);
        ExecutionToken branch2Mi = ExecutionToken.child(7102L, 7100L, "mi", ScopeType.ROOT, 911L, 1)
                .withChildren(List.of(7103L));
        ExecutionToken miChild = ExecutionToken.child(7103L, 7102L, "miWork", ScopeType.MULTI_INSTANCE, 911L, 1);

        tokenRepo.save(2002L, 0L, rootGw);
        tokenRepo.save(2002L, 0L, branch1AtJoin);
        tokenRepo.save(2002L, 0L, branch2Mi);
        tokenRepo.save(2002L, 0L, miChild);
        tokenCache.put(rootGw);
        tokenCache.put(branch1AtJoin);
        tokenCache.put(branch2Mi);
        tokenCache.put(miChild);
        kernel.seedForkGroup(7100L, 2, 0);
        kernel.seedJoinArrival(2002L, "joinGw", 7101L);

        long miNodeId = com.workflow.common.NodeIdCodec.nodeIdFor(7103L, "miWork");
        var miState = com.workflow.runtime.state.NodeState.freshInit(2002L, miNodeId, "miWork", 1);
        miState.registerTask(6001L);
        holderMgr.publish(miState);
        holderMgr.publishStatus(2002L, "RUNNING");

        Command approve = new Command();
        approve.setCommandId("mi-join-1");
        approve.setInstanceId(2002L);
        approve.setNodeId(miNodeId);
        approve.setTaskId(6001L);
        approve.setTokenId(7103L);
        approve.setAction(ActionType.APPROVE);

        assertTrue(submitter.submit(approve));

        var tokens = tokenRepo.findByInstanceId(2002L).stream()
                .map(com.workflow.runtime.token.StoredExecutionToken::token)
                .toList();
        ExecutionToken finalApproveToken = tokens.stream()
                .filter(t -> "finalApprove".equals(t.currentNodeKey()))
                .findFirst()
                .orElseThrow(() -> new AssertionError("期望汇聚后激活 finalApprove，实际 tokens=" + tokens));
        assertEquals(TokenState.ACTIVE, finalApproveToken.tokenState());
        assertEquals(TokenState.COMPLETED, tokenRepo.findById(7103L).orElseThrow().token().tokenState());
        assertEquals(TokenState.COMPLETED, tokenRepo.findById(7101L).orElseThrow().token().tokenState());
        assertEquals(TokenState.COMPLETED, tokenRepo.findById(7102L).orElseThrow().token().tokenState());

        var cs = pendingStore.get(2002L).orElseThrow();
        assertTrue(cs.getNewTasks().stream().anyMatch(t ->
                Long.valueOf(301L).equals(t.assigneeId())
                        && Long.valueOf(com.workflow.common.NodeIdCodec.nodeIdFor(
                                finalApproveToken.tokenId(), "finalApprove")).equals(t.nodeId())));
        assertTrue(cs.getInstanceStatusChange() == null
                || !"COMPLETED".equals(cs.getInstanceStatusChange().newStatus()));
    }

    @Test
    /** 方法说明：W-03 回归——当兄弟子 Token 尚处于 PendingChangeStore 刷盘窗口且被 L1 淘汰未入库时，完成另一分支绝不能误推进父 Scope。 */
    void multiInstanceCompletionDoesNotAdvanceParentWhenPendingSiblingTokenExistsOnlyInPendingChangeStore() {
        String dsl = """
                {
                  "processDefId": 912,
                  "version": 1,
                  "startNodeKey": "start",
                  "nodes": [
                    {"key":"start","type":"START","edges":[{"target":"mi"}]},
                    {"key":"mi","type":"MULTI_INSTANCE","multiInstanceTargets":["miWork"],"edges":[{"target":"finalApprove"}]},
                    {"key":"miWork","type":"APPROVAL","strategy":"OR_SIGN","assignees":[101],"edges":[{"target":"miEnd"},{"target":"miEnd","trigger":"REJECT"}]},
                    {"key":"miEnd","type":"END","edges":[]},
                    {"key":"finalApprove","type":"APPROVAL","strategy":"OR_SIGN","assignees":[301],"edges":[{"target":"end"},{"target":"end","trigger":"REJECT"}]},
                    {"key":"end","type":"END","edges":[]}
                  ]
                }""";
        var registry = new com.workflow.definition.registry.InMemoryProcessDefinitionRegistry();
        var compiled = registry.registerJson(dsl);
        var nodeDefProvider = registry.getNodeDefinitionProvider(912L, 1);

        var approvalExecutor = new ApprovalNodeExecutor(
                new ApprovalPlanner(Map.of(
                        SignStrategyType.COUNTERSIGN, new com.workflow.runtime.planner.strategy.CountersignStrategy(),
                        SignStrategyType.OR_SIGN, new com.workflow.runtime.planner.strategy.OrSignStrategy(),
                        SignStrategyType.PERCENTAGE, new com.workflow.runtime.planner.strategy.PercentageSignStrategy(0.5))),
                new DefaultPlannedActionApplier(),
                nodeDefProvider,
                new java.util.concurrent.atomic.AtomicLong(6500L)::incrementAndGet);
        var router = new com.workflow.runtime.node.DefinitionScopedNodeExecutorRouter(
                approvalExecutor,
                new com.workflow.runtime.node.StartNodeExecutor(nodeDefProvider),
                new com.workflow.runtime.node.EndNodeExecutor(),
                approvalExecutor);
        var tokenManager = new com.workflow.runtime.token.DefaultExecutionTokenManager(
                new java.util.concurrent.atomic.AtomicLong(9500L)::incrementAndGet);
        var kernel = new DefaultWorkflowKernel(router, null, tokenManager, compiled);

        var tokenRepo = TestDoubles.executionTokenRepository();
        var tokenCache = new L1ExecutionTokenCache(32);
        var pendingStore = new com.workflow.runtime.cache.PendingChangeStore();
        var holderMgr = new com.workflow.runtime.cache.NodeStateContainerManager(32);
        var submitter = new KernelCommandSubmitter(
                kernel, tokenRepo, tokenCache, null, null, pendingStore, registry, null);
        submitter.setNodeStateContainerManager(holderMgr);

        long instanceId = 3003L;
        // 父 Scope 记录有两个子 Token：8101 和 8102；8102 不在 DB 仓库也不在 L1 Cache，仅存在于 PendingChangeStore 刷盘窗口内
        ExecutionToken miParent = ExecutionToken.root(8100L, "mi", 912L, 1)
                .withChildren(List.of(8101L, 8102L))
                .withTokenState(TokenState.WAITING);
        ExecutionToken child1 = ExecutionToken.child(8101L, 8100L, "miWork", ScopeType.MULTI_INSTANCE, 912L, 1);
        ExecutionToken pendingSibling = ExecutionToken.child(8102L, 8100L, "miWork", ScopeType.MULTI_INSTANCE, 912L, 1);

        tokenRepo.save(instanceId, 0L, miParent);
        tokenRepo.save(instanceId, 0L, child1);
        tokenCache.put(miParent);
        tokenCache.put(child1);

        com.workflow.changeset.ChangeSet priorForkCs = new com.workflow.changeset.ChangeSet();
        priorForkCs.setInstanceId(instanceId);
        priorForkCs.setLsn(1L);
        priorForkCs.addTokenSnapshot(pendingSibling);
        pendingStore.update(instanceId, priorForkCs);

        long nodeId1 = com.workflow.common.NodeIdCodec.nodeIdFor(8101L, "miWork");
        var state1 = com.workflow.runtime.state.NodeState.freshInit(instanceId, nodeId1, "miWork", 1);
        state1.registerTask(6501L);
        holderMgr.publish(state1);
        holderMgr.publishStatus(instanceId, "RUNNING");

        Command approve = new Command();
        approve.setCommandId("mi-pending-sibling-1");
        approve.setInstanceId(instanceId);
        approve.setNodeId(nodeId1);
        approve.setTaskId(6501L);
        approve.setTokenId(8101L);
        approve.setAction(ActionType.APPROVE);

        assertTrue(submitter.submit(approve));

        // 8101 已完成，但 8102 仍在 PendingChangeStore 为 ACTIVE，故父 Scope mi 必须保持 WAITING（不能推进到 finalApprove）
        ExecutionToken parentAfter = tokenCache.get(8100L).orElseThrow();
        assertEquals("mi", parentAfter.currentNodeKey());
        assertEquals(TokenState.WAITING, parentAfter.tokenState());
        assertEquals(List.of(8102L), parentAfter.childTokenIds());
    }
}
