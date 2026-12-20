/** 模块说明：验证流程实例发起、状态查询、当前节点和流转记录查询。 */
package com.workflow.instance;

import com.workflow.TestDoubles;
import com.workflow.changeset.ChangeSet;
import com.workflow.definition.registry.InMemoryProcessDefinitionRegistry;
import com.workflow.definition.registry.ProcessDefinitionRegistry;
import com.workflow.definition.repository.ProcessDefinitionRepository;
import com.workflow.persistence.entity.ProcessDefinitionEntity;
import com.workflow.runtime.cache.PendingChangeStore;
import com.workflow.runtime.metrics.EngineMetrics;
import com.workflow.runtime.ownership.ModuloShardOwnership;
import com.workflow.runtime.worker.SerialShardExecutor;
import com.workflow.wal.WalGroupCommitDispatcher;
import com.workflow.wal.WalRepository;
import com.workflow.writebuffer.AsyncPipelineCommitter;
import com.workflow.writebuffer.MySqlGroupCommitter;
import com.workflow.writebuffer.StorageSink;
import com.workflow.writebuffer.WriteBuffer;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class WorkflowInstanceServiceTest {

    @Test
    /** 方法说明：停用状态的流程定义禁止发起新实例，重新启用后恢复发起（已有实例不受影响）。 */
    void disabledDefinitionCannotStartNewInstanceUntilReEnabled() {
        ProcessDefinitionRegistry registry = new InMemoryProcessDefinitionRegistry();
        registry.registerJson("""
                {"processDefId":400,"version":1,"startNodeKey":"start",
                 "nodes":[{"key":"start","type":"START","edges":[{"target":"end"}]},
                  {"key":"end","type":"END","edges":[]}]}
                """);
        ProcessDefinitionRepository definitionRepository = TestDoubles.processDefinitionRepository();
        definitionRepository.save(new ProcessDefinitionEntity(
                400L, "toggleable", "可启停流程", 1, "start", 2,
                "{\"nodes\":[]}", 0, LocalDateTime.now(), LocalDateTime.now()));
        WorkflowInstanceService service = new WorkflowInstanceService(
                TestDoubles.workflowInstanceRepository(),
                new AtomicLong(3000L)::incrementAndGet,
                new AtomicLong(6000L)::incrementAndGet,
                registry,
                TestDoubles.executionTokenRepository());
        service.setProcessDefinitionRepository(definitionRepository);

        ProcessDefinitionDisabledException error = org.junit.jupiter.api.Assertions.assertThrows(
                ProcessDefinitionDisabledException.class,
                () -> service.start(new StartWorkflowRequest(400L, 1, 88L, Map.of())));
        assertTrue(error.getMessage().contains("已停用"), error.getMessage());

        definitionRepository.updateStatus(400L, 1);
        WorkflowInstanceView started = service.start(new StartWorkflowRequest(400L, 1, 88L, Map.of()));
        assertEquals("RUNNING", started.status());
    }

    @Test
    /** 方法说明：验证发起流程后可查询实例信息、运行状态、当前节点和 START 流转记录。 */
    void startsWorkflowAndExposesInstanceStatusCurrentNodeAndRecords() {
        ProcessDefinitionRegistry registry = new InMemoryProcessDefinitionRegistry();
        registry.registerJson("""
                {"processDefId":200,"version":3,"startNodeKey":"leaderApprove",
                 "nodes":[{"key":"leaderApprove","type":"APPROVAL","strategy":"COUNTERSIGN","edges":[{"target":"end"}]},
                  {"key":"end","type":"END","edges":[]}]}
                """);
        WorkflowInstanceService service = new WorkflowInstanceService(
                TestDoubles.workflowInstanceRepository(),
                new AtomicLong(1000L)::incrementAndGet,
                new AtomicLong(9000L)::incrementAndGet,
                registry,
                TestDoubles.executionTokenRepository());
        StartWorkflowRequest request = new StartWorkflowRequest(
                200L, 3, 88L, Map.of("amount", 1200));

        WorkflowInstanceView started = service.start(request);

        assertEquals(1001L, started.instanceId());
        assertEquals(9001L, started.rootTokenId());
        assertEquals("RUNNING", service.status(1001L).status());
        assertEquals("leaderApprove", service.currentNodes(1001L).getFirst().nodeDefKey());
        assertEquals(1200, service.detail(1001L).variables().get("amount"));
        assertEquals("START", service.records(1001L).getFirst().transitionType());
        assertEquals("leaderApprove", service.records(1001L).getFirst().toNodeDefKey());
    }

    @Test
    /** 方法说明：验证调用方无需指定 startNodeDefKey，引擎通过注册中心自动解析起始节点并发起。 */
    void startsWorkflowWithoutExplicitStartNodeKeyResolvingFromRegistry() {
        ProcessDefinitionRegistry registry = new InMemoryProcessDefinitionRegistry();
        registry.registerJson("""
                {"processDefId":300,"version":1,"startNodeKey":"autoStartNode",
                 "nodes":[{"key":"autoStartNode","type":"APPROVAL","strategy":"COUNTERSIGN","edges":[{"target":"end"}]},
                  {"key":"end","type":"END","edges":[]}]}
                """);

        var repo = TestDoubles.workflowInstanceRepository();
        var execRepo = TestDoubles.executionTokenRepository();
        WorkflowInstanceService service = new WorkflowInstanceService(
                repo,
                new AtomicLong(2000L)::incrementAndGet,
                new AtomicLong(7000L)::incrementAndGet,
                registry,
                execRepo);

        StartWorkflowRequest request = new StartWorkflowRequest(
                300L, 1, 99L, Map.of("category", "IT"));

        WorkflowInstanceView started = service.start(request);

        assertEquals(2001L, started.instanceId());
        assertEquals("autoStartNode", service.currentNodes(2001L).getFirst().nodeDefKey());
        assertEquals(1, execRepo.findByInstanceId(2001L).size());
    }

    @Test
    /** 方法说明：ASYNC 定义发起——start 只跑决策单元（Token 停在第一个审批点），
     * 提交后触发异步续跑（下游激活与发起请求解耦）。 */
    void asyncDefinitionStartStopsAtDecisionAndTriggersAsyncContinuation() {
        ProcessDefinitionRegistry registry = new InMemoryProcessDefinitionRegistry();
        registry.registerJson("""
                {"processDefId":500,"version":1,"startNodeKey":"start","transitionMode":"ASYNC",
                 "nodes":[{"key":"start","type":"START","edges":[{"target":"approval1"}]},
                  {"key":"approval1","type":"APPROVAL","strategy":"OR_SIGN","edges":[{"target":"end"}]},
                  {"key":"end","type":"END","edges":[]}]}
                """);
        var compiled = registry.find(500L, 1).orElseThrow();
        var execRepo = TestDoubles.executionTokenRepository();
        com.workflow.definition.model.ExecutionGraphNode startNode =
                compiled.graph().node("start").orElseThrow();
        // 决策单元只 dispatch START（ASYNC 不自动流转），其余节点无需运行时
        com.workflow.runtime.node.NodeExecutorResolver resolver = command -> {
            String key = command.token().currentNodeKey();
            return "start".equals(key)
                    ? new com.workflow.runtime.node.StartNodeExecutor(k -> startNode)
                    : ("end".equals(key) ? new com.workflow.runtime.node.EndNodeExecutor() : null);
        };
        com.workflow.runtime.kernel.WorkflowKernel kernel = new com.workflow.runtime.kernel.DefaultWorkflowKernel(
                new com.workflow.runtime.node.EndNodeExecutor(), resolver,
                new com.workflow.runtime.token.DefaultExecutionTokenManager(new AtomicLong(9000L)::incrementAndGet),
                compiled);
        WorkflowInstanceService service = new WorkflowInstanceService(
                TestDoubles.workflowInstanceRepository(),
                new AtomicLong(1000L)::incrementAndGet,
                new AtomicLong(9000L)::incrementAndGet,
                registry,
                execRepo,
                kernel,
                null,
                null);
        // 记录触发：决策单元提交后必须调用异步续跑入口
        AtomicLong triggered = new AtomicLong(-1L);
        service.setCommandSubmitter(new com.workflow.resolver.CommandSubmitter() {
            /** 方法说明：记录命令提交请求的桩实现，固定返回 true。 */
            @Override public boolean submit(com.workflow.api.dto.Command command) { return true; }
            /** 方法说明：记录异步续跑触发的实例 ID。 */
            @Override public void triggerAsyncContinuation(Long instanceId) { triggered.set(instanceId); }
        });
        StartWorkflowRequest request = new StartWorkflowRequest(500L, 1, 88L, Map.of());

        WorkflowInstanceView started = service.start(request);

        // 决策边界：Token 停在第一个审批点（未激活），实例处于 RUNNING
        assertEquals("approval1", service.currentNodes(1001L).getFirst().nodeDefKey());
        assertEquals("RUNNING", service.status(1001L).status());
        assertEquals(1001L, triggered.get(), "决策单元提交后应触发异步续跑");
    }

    @Test
    /** 方法说明：SYNC 定义发起——start 链原子跑完到第一个审批点（激活建任务），不触发异步续跑。 */
    void syncDefinitionStartRunsChainWithoutAsyncTrigger() {
        ProcessDefinitionRegistry registry = new InMemoryProcessDefinitionRegistry();
        registry.registerJson("""
                {"processDefId":501,"version":1,"startNodeKey":"start",
                 "nodes":[{"key":"start","type":"START","edges":[{"target":"approval1"}]},
                  {"key":"approval1","type":"APPROVAL","strategy":"OR_SIGN","edges":[{"target":"end"}]},
                  {"key":"end","type":"END","edges":[]}]}
                """);
        var compiled = registry.find(501L, 1).orElseThrow();
        var execRepo = TestDoubles.executionTokenRepository();
        com.workflow.definition.model.ExecutionGraphNode startNode =
                compiled.graph().node("start").orElseThrow();
        com.workflow.runtime.node.NodeExecutorResolver resolver = command -> {
            String key = command.token().currentNodeKey();
            return "start".equals(key)
                    ? new com.workflow.runtime.node.StartNodeExecutor(k -> startNode)
                    : ("end".equals(key) ? new com.workflow.runtime.node.EndNodeExecutor() : null);
        };
        com.workflow.runtime.kernel.WorkflowKernel kernel = new com.workflow.runtime.kernel.DefaultWorkflowKernel(
                new com.workflow.runtime.node.EndNodeExecutor(), resolver,
                new com.workflow.runtime.token.DefaultExecutionTokenManager(new AtomicLong(9000L)::incrementAndGet),
                compiled);
        WorkflowInstanceService service = new WorkflowInstanceService(
                TestDoubles.workflowInstanceRepository(),
                new AtomicLong(1000L)::incrementAndGet,
                new AtomicLong(9000L)::incrementAndGet,
                registry,
                execRepo,
                kernel,
                null,
                null);
        AtomicLong triggered = new AtomicLong(-1L);
        service.setCommandSubmitter(new com.workflow.resolver.CommandSubmitter() {
            /** 方法说明：记录命令提交请求的桩实现，固定返回 true。 */
            @Override public boolean submit(com.workflow.api.dto.Command command) { return true; }
            /** 方法说明：记录异步续跑触发的实例 ID（同步模式不应被调用）。 */
            @Override public void triggerAsyncContinuation(Long instanceId) { triggered.set(instanceId); }
        });
        StartWorkflowRequest request = new StartWorkflowRequest(501L, 1, 88L, Map.of());

        service.start(request);

        assertEquals("approval1", service.currentNodes(1001L).getFirst().nodeDefKey());
        assertEquals(-1L, triggered.get(), "同步模式不应触发异步续跑");
    }

    @Test
    /** 方法说明：验证不存在的流程实例查询返回明确异常。 */
    void rejectsUnknownInstanceQueries() {
        ProcessDefinitionRegistry registry = new InMemoryProcessDefinitionRegistry();
        WorkflowInstanceService service = new WorkflowInstanceService(
                TestDoubles.workflowInstanceRepository(),
                new AtomicLong(1000L)::incrementAndGet,
                new AtomicLong(9000L)::incrementAndGet,
                registry,
                TestDoubles.executionTokenRepository());

        org.junit.jupiter.api.Assertions.assertThrows(WorkflowInstanceNotFoundException.class,
                () -> service.detail(404L));
    }

    @Test
    /** 方法说明：records 强一致——WAL ACK 后（DB 未落库）立即查询：不 404，能查到内存中的 START 记录。 */
    void recordsVisibleImmediatelyAfterStartWalAck() {
        ProcessDefinitionRegistry registry = new InMemoryProcessDefinitionRegistry();
        registry.registerJson("""
                {"processDefId":502,"version":1,"startNodeKey":"start",
                 "nodes":[{"key":"start","type":"START","edges":[{"target":"approval1"}]},
                  {"key":"approval1","type":"APPROVAL","strategy":"OR_SIGN","edges":[{"target":"end"}]},
                  {"key":"end","type":"END","edges":[]}]}
                """);
        var compiled = registry.find(502L, 1).orElseThrow();
        var execRepo = TestDoubles.executionTokenRepository();
        com.workflow.definition.model.ExecutionGraphNode startNode =
                compiled.graph().node("start").orElseThrow();
        com.workflow.runtime.node.NodeExecutorResolver resolver = command -> {
            String key = command.token().currentNodeKey();
            return "start".equals(key)
                    ? new com.workflow.runtime.node.StartNodeExecutor(k -> startNode)
                    : ("end".equals(key) ? new com.workflow.runtime.node.EndNodeExecutor() : null);
        };
        com.workflow.runtime.kernel.WorkflowKernel kernel = new com.workflow.runtime.kernel.DefaultWorkflowKernel(
                new com.workflow.runtime.node.EndNodeExecutor(), resolver,
                new com.workflow.runtime.token.DefaultExecutionTokenManager(new AtomicLong(9000L)::incrementAndGet),
                compiled);
        // 带 PendingChangeStore：ACK 时未落库 ChangeSet（含 START 流转记录）进入内存
        var pendingChangeStore = new com.workflow.runtime.cache.PendingChangeStore();
        WorkflowInstanceService service = new WorkflowInstanceService(
                TestDoubles.workflowInstanceRepository(),
                new AtomicLong(1000L)::incrementAndGet,
                new AtomicLong(9000L)::incrementAndGet,
                registry,
                execRepo,
                kernel,
                null,
                pendingChangeStore);
        StartWorkflowRequest request = new StartWorkflowRequest(502L, 1, 88L, Map.of());

        WorkflowInstanceView started = service.start(request);
        long instanceId = started.instanceId();
        // DB 未落库（repo.findById 空）——纯内存判定存在性 + 内存增量合并
        var records = service.records(instanceId);

        assertEquals(2, records.size(), "ACK 后应立即看到 START + 首次流转记录（均来自内存增量）");
        assertEquals("START", records.get(0).transitionType());
        assertEquals("start", records.get(0).toNodeDefKey());
        assertEquals(instanceId, records.get(0).instanceId());
        assertTrue(records.stream().anyMatch(r -> "NODE_TRANSITION".equals(r.transitionType())),
                "节点流转记录（start → approval1）也应立即可见");
    }

    @Test
    /** 方法说明：内联子流程（同实例 SUB_PROCESS 作用域子 Token）应出现在 subProcessLinks（mode=INLINE），
     * 并携带子 Token 当前节点与父节点 key——内联模式的主子关系在 Token 树而非 relation 表。 */
    void subProcessLinksIncludeInlineScopeTokens() {
        var execRepo = TestDoubles.executionTokenRepository();
        var repo = TestDoubles.workflowInstanceRepository();
        repo.saveInstance(new WorkflowInstanceView(
                1001L, 100L, 1, 9001L, "RUNNING", 88L, Map.of(),
                java.time.LocalDateTime.now(), null));
        // 父 Token：停在子流程节点 subprocess1；子 Token：SUB_PROCESS 作用域，当前在片段节点 frag1
        com.workflow.runtime.model.ExecutionToken parent =
                com.workflow.runtime.model.ExecutionToken.root(9001L, "subprocess1", 100L, 1);
        com.workflow.runtime.model.ExecutionToken child =
                com.workflow.runtime.model.ExecutionToken.child(9002L, 9001L, "frag1",
                        com.workflow.runtime.model.ScopeType.SUB_PROCESS);
        execRepo.save(1001L, 0L, parent.withChildren(java.util.List.of(9002L)));
        execRepo.save(1001L, 0L, child);
        WorkflowInstanceService service = new WorkflowInstanceService(
                repo,
                new AtomicLong(1000L)::incrementAndGet,
                new AtomicLong(9000L)::incrementAndGet,
                new InMemoryProcessDefinitionRegistry(),
                execRepo);

        var links = service.subProcessLinks(1001L);

        assertEquals(1, links.size());
        var inline = links.getFirst();
        assertEquals("INLINE", inline.mode());
        assertEquals(9002L, inline.childTokenId());
        assertEquals("frag1", inline.currentNodeKey());
        assertEquals("subprocess1", inline.parentNodeKey());
    }

    @Test
    /** 方法说明：records 对真实不存在的实例仍返回 404（存在性判定最后落到 DB）。 */
    void recordsStillRejectsUnknownInstance() {
        WorkflowInstanceService service = new WorkflowInstanceService(
                TestDoubles.workflowInstanceRepository(),
                new AtomicLong(1000L)::incrementAndGet,
                new AtomicLong(9000L)::incrementAndGet,
                new InMemoryProcessDefinitionRegistry(),
                TestDoubles.executionTokenRepository());
        service.setNodeStateContainerManager(new com.workflow.runtime.cache.NodeStateContainerManager(10));

        org.junit.jupiter.api.Assertions.assertThrows(WorkflowInstanceNotFoundException.class,
                () -> service.records(404L));
    }

    @Test
    /** 方法说明：DB 落库后（内存已 flush 清理）records 走纯 DB 基线，无重复、顺序保持。 */
    void recordsFallBackToDbBaselineAfterFlush() {
        var repo = TestDoubles.workflowInstanceRepository();
        repo.saveInstance(new WorkflowInstanceView(
                777L, 100L, 1, 90001L, "RUNNING", 88L, Map.of(),
                java.time.LocalDateTime.now(), null));
        repo.appendRecord(new WorkflowRecordView(
                1001L, 777L, null, "start", "START", 1L, java.time.LocalDateTime.now()));
        repo.appendRecord(new WorkflowRecordView(
                1002L, 777L, "start", "approved", "MOVE", 2L, java.time.LocalDateTime.now()));
        WorkflowInstanceService service = new WorkflowInstanceService(
                repo,
                new AtomicLong(1000L)::incrementAndGet,
                new AtomicLong(9000L)::incrementAndGet,
                new InMemoryProcessDefinitionRegistry(),
                TestDoubles.executionTokenRepository());

        var records = service.records(777L);

        assertEquals(2, records.size(), "纯 DB 基线按 recordId 升序返回");
        assertEquals(1001L, records.getFirst().recordId());
        assertEquals(1002L, records.getLast().recordId());
    }

    @Test
    /** 方法说明：listByProcessDefId 叠加未刷盘新实例与终态变更，且在读库期间发生 evict 时仍不回退到旧 RUNNING。 */
    void listByProcessDefIdOverlaysPendingStartAndTerminalStatusAcrossEviction() {
        var pendingStore = new com.workflow.runtime.cache.PendingChangeStore();
        WorkflowInstanceView staleRunning = new WorkflowInstanceView(
                1001L, 700L, 1, 9001L, "RUNNING", 88L, Map.of(),
                java.time.LocalDateTime.now(), null);
        WorkflowInstanceRepository repo = new WorkflowInstanceRepository() {
            /** 方法说明：保存实例的空实现。 */
            @Override public void saveInstance(WorkflowInstanceView instance) { }
            /** 方法说明：保存当前节点的空实现。 */
            @Override public void saveCurrentNode(CurrentNodeView currentNode) { }
            @Override public void appendRecord(WorkflowRecordView record) { }
            /** 方法说明：按实例 ID 返回固定的 RUNNING 实例视图。 */
            @Override public java.util.Optional<WorkflowInstanceView> findById(Long instanceId) {
                return java.util.Optional.of(staleRunning);
            }
            /** 方法说明：返回当前节点空列表的桩实现。 */
            @Override public List<CurrentNodeView> findCurrentNodes(Long instanceId) { return List.of(); }
            /** 方法说明：返回流转记录空列表的桩实现。 */
            @Override public List<WorkflowRecordView> findRecords(Long instanceId) { return List.of(); }
            /** 方法说明：查询前驱逐 pendingStore 以模拟刷盘，并返回旧 RUNNING 实例列表。 */
            @Override public List<WorkflowInstanceView> findByProcessDefId(Long processDefId) {
                pendingStore.evict(1001L, 100L);
                return List.of(staleRunning);
            }
        };
        ChangeSet completeCs = new ChangeSet();
        completeCs.setInstanceId(1001L);
        completeCs.setLsn(100L);
        completeCs.setInstanceStatusChange(new com.workflow.changeset.InstanceStatusChange("RUNNING", "COMPLETED"));
        pendingStore.update(1001L, completeCs);

        ChangeSet startCs = new ChangeSet();
        startCs.setInstanceId(1002L);
        startCs.setLsn(101L);
        startCs.setInstanceStartChange(new com.workflow.changeset.InstanceStartChange(
                1002L, 700L, 1, 9002L, "RUNNING", Map.of(), java.time.LocalDateTime.now(), 88L));
        pendingStore.update(1002L, startCs);

        WorkflowInstanceService service = new WorkflowInstanceService(
                repo, new AtomicLong(2000L)::incrementAndGet, new AtomicLong(9500L)::incrementAndGet,
                new InMemoryProcessDefinitionRegistry(), TestDoubles.executionTokenRepository(),
                null, null, pendingStore);

        List<WorkflowInstanceView> list = service.listByProcessDefId(700L);
        assertEquals(2, list.size());
        assertEquals(1002L, list.get(0).instanceId());
        assertEquals("RUNNING", list.get(0).status());
        assertEquals(1001L, list.get(1).instanceId());
        assertEquals("COMPLETED", list.get(1).status());
        assertTrue(list.get(1).finishedAt() != null);
    }

    @Test
    /** 方法说明：新实例没有既有实例内顺序依赖，MySQL 强一致等待不应占用分片 Worker。 */
    void mysqlStrongStartMayBypassWorkerOnlyWhenExplicitlyEnabled() {
        SerialShardExecutor workers = new SerialShardExecutor(
                new ModuloShardOwnership(4096, 0, 1), 1, 8, new EngineMetrics());
        try {
            WorkflowInstanceService service = new WorkflowInstanceService(
                    TestDoubles.workflowInstanceRepository(),
                    new AtomicLong(3000L)::incrementAndGet,
                    new AtomicLong(8000L)::incrementAndGet,
                    null, TestDoubles.executionTokenRepository(), null, null, null,
                    null, workers, null, null);
            assertEquals(true, service.shouldUseShardWorkerForStart());

            MySqlGroupCommitter committer = new MySqlGroupCommitter(
                    new NoopStorageSink(), new AtomicLong(1)::incrementAndGet,
                    1, 8, 8, Duration.ofMillis(1), null);
            try {
                service.setDurableCommitter(committer);
                service.setBypassWorkerForMySqlStart(true);
                assertEquals(false, service.shouldUseShardWorkerForStart());
            } finally {
                committer.close();
            }
        } finally {
            workers.close();
        }
    }

    @Test
    /** 方法说明：多节点部署（nodeCount>1）时 start 必须走归属 Worker——bypass 是单节点性能优化，
     * 多节点下必须禁用，否则跨分片实例的启动 WAL 会落在非归属节点（节点宕机不可恢复）。 */
    void multiNodeStartAlwaysUsesShardWorkerEvenWhenBypassEnabled() {
        SerialShardExecutor workers = new SerialShardExecutor(
                new ModuloShardOwnership(4096, 0, 2), 1, 8, new EngineMetrics());
        try {
            WorkflowInstanceService service = new WorkflowInstanceService(
                    TestDoubles.workflowInstanceRepository(),
                    new AtomicLong(3000L)::incrementAndGet,
                    new AtomicLong(8000L)::incrementAndGet,
                    null, TestDoubles.executionTokenRepository(), null, null, null,
                    null, workers, null, null);
            MySqlGroupCommitter committer = new MySqlGroupCommitter(
                    new NoopStorageSink(), new AtomicLong(1)::incrementAndGet,
                    1, 8, 8, Duration.ofMillis(1), null);
            try {
                service.setDurableCommitter(committer);
                service.setBypassWorkerForMySqlStart(true);
                service.setBypassWorkerForAsyncStart(true);
                assertEquals(true, service.shouldUseShardWorkerForStart(),
                        "多节点部署下 bypass 必须被忽略，start 走归属 Worker");
            } finally {
                committer.close();
            }
        } finally {
            workers.close();
        }
    }

    @Test
    /** 方法说明：ASYNC 新实例启动可显式绕过 Worker，关闭开关时仍保留旧串行入口。 */
    void asyncStartMayBypassWorkerOnlyWhenExplicitlyEnabled() {
        SerialShardExecutor workers = new SerialShardExecutor(
                new ModuloShardOwnership(4096, 0, 1), 1, 8, new EngineMetrics());
        WalGroupCommitDispatcher wal = WalGroupCommitDispatcher.inMemory(
                new TestWalRepository(), 1, 8, Duration.ofMillis(1));
        WriteBuffer buffer = new WriteBuffer(new NoopStorageSink(), 8, 8, null, null, 1, 60_000);
        AsyncPipelineCommitter committer = new AsyncPipelineCommitter(wal, buffer, () -> 1L);
        try {
            WorkflowInstanceService service = new WorkflowInstanceService(
                    TestDoubles.workflowInstanceRepository(),
                    new AtomicLong(4000L)::incrementAndGet,
                    new AtomicLong(9000L)::incrementAndGet,
                    null, TestDoubles.executionTokenRepository(), null, wal, buffer,
                    null, workers, null, null);
            service.setDurableCommitter(committer);

            assertEquals(true, service.shouldUseShardWorkerForStart());
            service.setBypassWorkerForAsyncStart(true);
            assertEquals(false, service.shouldUseShardWorkerForStart());
        } finally {
            committer.close();
            buffer.close();
            wal.shutdown();
            workers.close();
        }
    }

    @Test
    /** 方法说明：WAL 确认后，缓存发布、路由索引等非致命步骤抛异常时必须隔离降级，绝不把已提交实例反手报成 500。 */
    void postWalCacheAndRouteFailuresDoNotAbortCommittedStart() {
        ProcessDefinitionRegistry registry = new InMemoryProcessDefinitionRegistry();
        registry.registerJson("""
                {"processDefId":600,"version":1,"startNodeKey":"start",
                 "nodes":[{"key":"start","type":"START","edges":[{"target":"approval1"}]},
                  {"key":"approval1","type":"APPROVAL","strategy":"COUNTERSIGN","assigneeIds":[201],"edges":[{"target":"end"}]},
                  {"key":"end","type":"END","edges":[]}]}
                """);
        var compiled = registry.find(600L, 1).orElseThrow();
        var repo = TestDoubles.workflowInstanceRepository();
        var execRepo = TestDoubles.executionTokenRepository();
        var pendingStore = new com.workflow.runtime.cache.PendingChangeStore();
        WalGroupCommitDispatcher wal = WalGroupCommitDispatcher.inMemory(
                new TestWalRepository(), 1, 8, Duration.ofMillis(1));
        WriteBuffer buffer = new WriteBuffer(new NoopStorageSink(), 8, 8, null, null, 1, 60_000);
        try {
            com.workflow.runtime.node.NodeDefinitionProvider provider =
                    k -> compiled.graph().node(k).orElseThrow();
            var planner = new com.workflow.runtime.planner.ApprovalPlanner(
                    Map.of(com.workflow.common.enums.SignStrategyType.COUNTERSIGN,
                            new com.workflow.runtime.planner.strategy.CountersignStrategy()));
            var applier = new com.workflow.runtime.applier.DefaultPlannedActionApplier();
            var approvalExec = new com.workflow.runtime.node.ApprovalNodeExecutor(
                    planner, applier, provider, new AtomicLong(5000L)::incrementAndGet);
            var startExec = new com.workflow.runtime.node.StartNodeExecutor(provider);
            var endExec = new com.workflow.runtime.node.EndNodeExecutor();
            var router = new com.workflow.runtime.node.DefinitionScopedNodeExecutorRouter(
                    approvalExec, startExec, endExec, approvalExec);
            var kernel = new com.workflow.runtime.kernel.DefaultWorkflowKernel(
                    endExec, command -> router,
                    new com.workflow.runtime.token.DefaultExecutionTokenManager(
                            new AtomicLong(9000L)::incrementAndGet),
                    compiled);

            com.workflow.runtime.cache.ExecutionTokenCache throwingTokenCache =
                    new com.workflow.runtime.cache.ExecutionTokenCache() {
                        /** 方法说明：写入 L1 Token 缓存时抛出模拟异常。 */
                        @Override public void put(com.workflow.runtime.model.ExecutionToken token) {
                            throw new RuntimeException("simulated L1 token cache failure");
                        }
                        /** 方法说明：按 key 写入 L1 Token 缓存时抛出模拟异常。 */
                        @Override public void put(long key, com.workflow.runtime.model.ExecutionToken token) {
                            throw new RuntimeException("simulated L1 token cache failure");
                        }
                        /** 方法说明：从 L1 Token 缓存读取 Token，桩实现固定返回空。 */
                        @Override public java.util.Optional<com.workflow.runtime.model.ExecutionToken> get(long tokenId) {
                            return java.util.Optional.empty();
                        }
                        /** 方法说明：移除 Token 缓存的空实现。 */
                        @Override public void remove(long tokenId) { }
                        /** 方法说明：返回 L1 Token 缓存大小的桩实现，固定返回 0。 */
                        @Override public int size() { return 0; }
                    };

            WorkflowInstanceService service = new WorkflowInstanceService(
                    repo,
                    new AtomicLong(1000L)::incrementAndGet,
                    new AtomicLong(9000L)::incrementAndGet,
                    registry,
                    execRepo,
                    kernel,
                    wal,
                    buffer,
                    pendingStore,
                    null,
                    null,
                    throwingTokenCache);
            service.setNodeStateContainerManager(new com.workflow.runtime.cache.NodeStateContainerManager(10));
            service.setRouteIndex(new com.workflow.resolver.RouteIndex() {
                /** 方法说明：查询任务路由的桩实现，固定返回空。 */
                @Override public java.util.Optional<com.workflow.resolver.RouteInfo> getTaskRoute(Long taskId) {
                    return java.util.Optional.empty();
                }
                /** 方法说明：写入任务路由时抛出模拟异常。 */
                @Override public void putTaskRoute(Long taskId, com.workflow.resolver.RouteInfo routeInfo) {
                    throw new RuntimeException("simulated route index failure");
                }
                /** 方法说明：查询活跃节点的桩实现，固定返回空列表。 */
                @Override public java.util.List<Long> getActiveNodes(Long instanceId) { return java.util.List.of(); }
                /** 方法说明：写入活跃节点的空实现。 */
                @Override public void putActiveNode(Long instanceId, Long nodeId) { }
            });

            WorkflowInstanceView started = service.start(
                    new StartWorkflowRequest(600L, 1, 88L, Map.of("amount", 500)));

            assertEquals(1001L, started.instanceId());
            assertEquals("RUNNING", started.status());
            assertTrue(pendingStore.get(1001L).isPresent(),
                    "前面步骤异常不得阻塞后续 PendingChangeStore 发布");
        } finally {
            buffer.close();
            wal.shutdown();
        }
    }

    @Test
    /** 方法说明：相同 businessKey 重复发起返回同一流程实例，不同 businessKey 创建新实例。 */
    void startWithSameBusinessKeyReturnsExistingInstanceIdempotently() {
        ProcessDefinitionRegistry registry = new InMemoryProcessDefinitionRegistry();
        registry.registerJson("""
                {"processDefId":601,"version":1,"startNodeKey":"leaderApprove",
                 "nodes":[{"key":"leaderApprove","type":"APPROVAL","strategy":"COUNTERSIGN","edges":[{"target":"end"}]},
                  {"key":"end","type":"END","edges":[]}]}
                """);
        AtomicLong idSeq = new AtomicLong(1000L);
        WorkflowInstanceService service = new WorkflowInstanceService(
                TestDoubles.workflowInstanceRepository(),
                idSeq::incrementAndGet,
                new AtomicLong(9000L)::incrementAndGet,
                registry,
                TestDoubles.executionTokenRepository());

        WorkflowInstanceView first = service.start(
                new StartWorkflowRequest(601L, 1, 88L, Map.of("order", "A"), "ORDER-2026-001"));
        WorkflowInstanceView second = service.start(
                new StartWorkflowRequest(601L, 1, 88L, Map.of("order", "A"), "ORDER-2026-001"));
        WorkflowInstanceView other = service.start(
                new StartWorkflowRequest(601L, 1, 88L, Map.of("order", "B"), "ORDER-2026-002"));

        assertEquals(1001L, first.instanceId());
        assertEquals(first.instanceId(), second.instanceId());
        assertEquals(first.rootTokenId(), second.rootTokenId());
        assertEquals("ORDER-2026-001", second.businessKey());
        assertEquals(1002L, other.instanceId());
        assertEquals("ORDER-2026-002", other.businessKey());
    }

    @Test
    /** 方法说明：高并发相同 businessKey 同时发起时，仅执行一次真实启动并全部复用同一实例结果。 */
    void concurrentStartsWithSameBusinessKeyCreateSingleInstance() throws Exception {
        ProcessDefinitionRegistry registry = new InMemoryProcessDefinitionRegistry();
        registry.registerJson("""
                {"processDefId":602,"version":1,"startNodeKey":"leaderApprove",
                 "nodes":[{"key":"leaderApprove","type":"APPROVAL","strategy":"COUNTERSIGN","edges":[{"target":"end"}]},
                  {"key":"end","type":"END","edges":[]}]}
                """);
        AtomicLong idSeq = new AtomicLong(1000L);
        WorkflowInstanceService service = new WorkflowInstanceService(
                TestDoubles.workflowInstanceRepository(),
                idSeq::incrementAndGet,
                new AtomicLong(9000L)::incrementAndGet,
                registry,
                TestDoubles.executionTokenRepository());
        service.setIdempotencyStore(TestDoubles.idempotencyStore());

        int threads = 16;
        java.util.concurrent.CountDownLatch ready = new java.util.concurrent.CountDownLatch(threads);
        java.util.concurrent.CountDownLatch startGate = new java.util.concurrent.CountDownLatch(1);
        java.util.concurrent.ExecutorService pool = java.util.concurrent.Executors.newFixedThreadPool(threads);
        java.util.List<java.util.concurrent.Future<WorkflowInstanceView>> futures = new java.util.ArrayList<>();
        try {
            for (int i = 0; i < threads; i++) {
                futures.add(pool.submit(() -> {
                    ready.countDown();
                    startGate.await();
                    return service.start(new StartWorkflowRequest(
                            602L, 1, 88L, Map.of("k", 1), "CONCURRENT-BIZ-001"));
                }));
            }
            ready.await();
            startGate.countDown();

            for (var future : futures) {
                assertEquals(1001L, future.get().instanceId());
            }
            assertEquals(1001L, idSeq.get(), "高并发下同一 businessKey 只能分配一次 instanceId");
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    /** 方法说明：本地缓存未命中（如节点重启或跨节点）时，可通过仓库或跨节点幂等存储查回已有实例。 */
    void startWithBusinessKeyHitsRepositoryAndCrossNodeIdempotencyStore() {
        ProcessDefinitionRegistry registry = new InMemoryProcessDefinitionRegistry();
        registry.registerJson("""
                {"processDefId":603,"version":1,"startNodeKey":"leaderApprove",
                 "nodes":[{"key":"leaderApprove","type":"APPROVAL","strategy":"COUNTERSIGN","edges":[{"target":"end"}]},
                  {"key":"end","type":"END","edges":[]}]}
                """);
        var repo = TestDoubles.workflowInstanceRepository();
        repo.saveInstance(new WorkflowInstanceView(
                8888L, 603L, 1, 9888L, "RUNNING", 88L, Map.of("src", "db"),
                java.time.LocalDateTime.now(), null, null, null, 0, "HIST-001"));

        AtomicLong idSeq = new AtomicLong(1000L);
        var sharedStore = TestDoubles.idempotencyStore();
        WorkflowInstanceService nodeA = new WorkflowInstanceService(
                repo, idSeq::incrementAndGet, new AtomicLong(9000L)::incrementAndGet,
                registry, TestDoubles.executionTokenRepository());
        nodeA.setIdempotencyStore(sharedStore);

        WorkflowInstanceView hitDb = nodeA.start(
                new StartWorkflowRequest(603L, 1, 88L, Map.of(), "HIST-001"));
        assertEquals(8888L, hitDb.instanceId());
        assertEquals(1000L, idSeq.get(), "命中历史 DB 记录不应生成新实例 ID");

        WorkflowInstanceView createdOnNodeA = nodeA.start(
                new StartWorkflowRequest(603L, 1, 88L, Map.of(), "CROSS-NODE-001"));
        assertEquals(1001L, createdOnNodeA.instanceId());

        // 模拟另一节点 nodeB：独立空 DB 替身 + 冷缓存，仅共享跨节点 IdempotencyStore
        WorkflowInstanceService nodeB = new WorkflowInstanceService(
                TestDoubles.workflowInstanceRepository(),
                new AtomicLong(2000L)::incrementAndGet,
                new AtomicLong(7000L)::incrementAndGet,
                registry, TestDoubles.executionTokenRepository());
        nodeB.setIdempotencyStore(sharedStore);

        WorkflowInstanceView hitCrossNode = nodeB.start(
                new StartWorkflowRequest(603L, 1, 88L, Map.of(), "CROSS-NODE-001"));
        assertEquals(1001L, hitCrossNode.instanceId());
    }

    @Test
    /** 方法说明：Caffeine 被淘汰（或重启恢复回填）且 DB 尚未落盘时，命中 PendingChangeStore 中的未刷盘 WAL，不重复创建实例。 */
    void startWithBusinessKeyHitsPendingChangeStoreWhenCacheAndDbMiss() {
        ProcessDefinitionRegistry registry = new InMemoryProcessDefinitionRegistry();
        registry.registerJson("""
                {"processDefId":604,"version":1,"startNodeKey":"leaderApprove",
                 "nodes":[{"key":"leaderApprove","type":"APPROVAL","strategy":"COUNTERSIGN","edges":[{"target":"end"}]},
                  {"key":"end","type":"END","edges":[]}]}
                """);
        PendingChangeStore sharedPending = new PendingChangeStore();
        ChangeSet unflushedWalStart = new ChangeSet();
        unflushedWalStart.setInstanceId(7777L);
        unflushedWalStart.setLsn(501L);
        unflushedWalStart.setInstanceStartChange(new com.workflow.changeset.InstanceStartChange(
                7777L, 604L, 1, 88L, "RUNNING", Map.of("order", "pending"),
                java.time.LocalDateTime.now(), 9777L, null, null, 0, "WAL-UNFLUSHED-001"));
        sharedPending.update(7777L, unflushedWalStart);

        AtomicLong idSeq = new AtomicLong(1000L);
        // 构造冷 Caffeine 缓存 + 空 DB 的服务实例，模拟热点缓存被淘汰但 WAL 仍未刷入数据库
        WorkflowInstanceService service = new WorkflowInstanceService(
                TestDoubles.workflowInstanceRepository(),
                idSeq::incrementAndGet,
                new AtomicLong(9000L)::incrementAndGet,
                registry,
                TestDoubles.executionTokenRepository(),
                null,
                null,
                null,
                sharedPending);

        WorkflowInstanceView result = service.start(
                new StartWorkflowRequest(604L, 1, 88L, Map.of("order", "pending"), "WAL-UNFLUSHED-001"));

        assertEquals(7777L, result.instanceId());
        assertEquals(9777L, result.rootTokenId());
        assertEquals("WAL-UNFLUSHED-001", result.businessKey());
        assertEquals(1000L, idSeq.get(), "命中未落库 PendingChangeStore 不得生成新实例");
    }

    @Test
    /** 方法说明：Redis 中残留 PROCESSING 锁时，若 PendingChangeStore 或 DB 已有实例，直接复用返回而非误报系统忙。 */
    void startWithBusinessKeyRecoversFromStaleRedisProcessingWhenCommittedInPendingStoreOrDb() {
        ProcessDefinitionRegistry registry = new InMemoryProcessDefinitionRegistry();
        registry.registerJson("""
                {"processDefId":605,"version":1,"startNodeKey":"leaderApprove",
                 "nodes":[{"key":"leaderApprove","type":"APPROVAL","strategy":"COUNTERSIGN","edges":[{"target":"end"}]},
                  {"key":"end","type":"END","edges":[]}]}
                """);
        var sharedStore = TestDoubles.idempotencyStore();
        // 模拟某节点崩溃遗留下的 PROCESSING 锁，但实际实例已落库（或已写入 PendingChangeStore）
        assertTrue(sharedStore.putProcessingIfAbsent("biz-start:STALE-PROC-001", "STALE-PROC-001",
                java.time.Duration.ofSeconds(30)));

        var repo = TestDoubles.workflowInstanceRepository();
        repo.saveInstance(new WorkflowInstanceView(
                6666L, 605L, 1, 9666L, "RUNNING", 88L, Map.of(),
                java.time.LocalDateTime.now(), null, null, null, 0, "STALE-PROC-001"));

        AtomicLong idSeq = new AtomicLong(1000L);
        WorkflowInstanceService service = new WorkflowInstanceService(
                repo, idSeq::incrementAndGet, new AtomicLong(9000L)::incrementAndGet,
                registry, TestDoubles.executionTokenRepository());
        service.setIdempotencyStore(sharedStore);

        WorkflowInstanceView hit = service.start(
                new StartWorkflowRequest(605L, 1, 88L, Map.of(), "STALE-PROC-001"));
        assertEquals(6666L, hit.instanceId());
        assertEquals(1000L, idSeq.get());
    }

    @Test
    /** 方法说明：选项 B（高可用 / fail-open）下，Redis 幂等存储异常时降级放行，并继续受本地内存与 DB 唯一键保护。 */
    void startWithBusinessKeyFailsOpenWhenRedisThrows() {
        ProcessDefinitionRegistry registry = new InMemoryProcessDefinitionRegistry();
        registry.registerJson("""
                {"processDefId":606,"version":1,"startNodeKey":"leaderApprove",
                 "nodes":[{"key":"leaderApprove","type":"APPROVAL","strategy":"COUNTERSIGN","edges":[{"target":"end"}]},
                  {"key":"end","type":"END","edges":[]}]}
                """);
        com.workflow.infra.idempotent.IdempotencyStore brokenStore = new com.workflow.infra.idempotent.IdempotencyStore() {
            /** 方法说明：模拟 Redis 查询异常（直接抛出 IllegalStateException）。 */
            @Override
            public java.util.Optional<com.workflow.infra.idempotent.IdempotencyRecord> get(String commandId) {
                throw new IllegalStateException("redis down");
            }
            /** 方法说明：模拟 Redis 写入异常（直接抛出 IllegalStateException）。 */
            @Override
            public boolean putProcessingIfAbsent(String commandId, String payloadHash, java.time.Duration ttl) {
                throw new IllegalStateException("redis down");
            }
            /** 方法说明：模拟 Redis 标记成功异常（直接抛出 IllegalStateException）。 */
            @Override
            public void markSucceeded(String commandId, String payloadHash, com.workflow.api.dto.ApiResponse<?> response, java.time.Duration ttl) {
                throw new IllegalStateException("redis down");
            }
            /** 方法说明：模拟 Redis 标记失败异常（直接抛出 IllegalStateException）。 */
            @Override
            public void markFailed(String commandId, String payloadHash, com.workflow.api.dto.ApiResponse<?> response, java.time.Duration ttl) {
                throw new IllegalStateException("redis down");
            }
            /** 方法说明：模拟 Redis 删除异常（直接抛出 IllegalStateException）。 */
            @Override
            public void delete(String commandId) {
                throw new IllegalStateException("redis down");
            }
        };

        AtomicLong idSeq = new AtomicLong(1000L);
        WorkflowInstanceService service = new WorkflowInstanceService(
                TestDoubles.workflowInstanceRepository(),
                idSeq::incrementAndGet,
                new AtomicLong(9000L)::incrementAndGet,
                registry,
                TestDoubles.executionTokenRepository());
        service.setIdempotencyStore(brokenStore);

        WorkflowInstanceView first = service.start(
                new StartWorkflowRequest(606L, 1, 88L, Map.of(), "FAIL-OPEN-001"));
        WorkflowInstanceView retry = service.start(
                new StartWorkflowRequest(606L, 1, 88L, Map.of(), "FAIL-OPEN-001"));

        assertEquals(1001L, first.instanceId());
        assertEquals(1001L, retry.instanceId());
        assertEquals(1001L, idSeq.get());
    }

    @Test
    /** 方法说明：全新 businessKey 发起全链路最多执行 1 次 DB findByBusinessKey（single-flight 前只查内存）。 */
    void startWithNewBusinessKeyQueriesDatabaseAtMostOnce() {
        ProcessDefinitionRegistry registry = new InMemoryProcessDefinitionRegistry();
        registry.registerJson("""
                {"processDefId":607,"version":1,"startNodeKey":"leaderApprove",
                 "nodes":[{"key":"leaderApprove","type":"APPROVAL","strategy":"COUNTERSIGN","edges":[{"target":"end"}]},
                  {"key":"end","type":"END","edges":[]}]}
                """);
        var delegateRepo = TestDoubles.workflowInstanceRepository();
        java.util.concurrent.atomic.AtomicInteger dbFindCalls = new java.util.concurrent.atomic.AtomicInteger();
        WorkflowInstanceRepository countingRepo = new WorkflowInstanceRepository() {
            /** 方法说明：委托底层仓库保存实例并同时用于统计查询。 */
            @Override public void saveInstance(WorkflowInstanceView instance) { delegateRepo.saveInstance(instance); }
            /** 方法说明：委托底层仓库保存当前节点。 */
            @Override public void saveCurrentNode(CurrentNodeView currentNode) { delegateRepo.saveCurrentNode(currentNode); }
            @Override public void appendRecord(WorkflowRecordView record) { delegateRepo.appendRecord(record); }
            /** 方法说明：委托底层仓库按实例 ID 查询。 */
            @Override public java.util.Optional<WorkflowInstanceView> findById(Long id) { return delegateRepo.findById(id); }
            /** 方法说明：统计查询次数并委托底层仓库按 businessKey 查询。 */
            @Override public java.util.Optional<WorkflowInstanceView> findByBusinessKey(String key) {
                dbFindCalls.incrementAndGet();
                return delegateRepo.findByBusinessKey(key);
            }
            /** 方法说明：委托底层仓库查询当前节点列表。 */
            @Override public java.util.List<CurrentNodeView> findCurrentNodes(Long id) { return delegateRepo.findCurrentNodes(id); }
            /** 方法说明：委托底层仓库查询流转记录列表。 */
            @Override public java.util.List<WorkflowRecordView> findRecords(Long id) { return delegateRepo.findRecords(id); }
        };

        WorkflowInstanceService service = new WorkflowInstanceService(
                countingRepo,
                new AtomicLong(1000L)::incrementAndGet,
                new AtomicLong(9000L)::incrementAndGet,
                registry,
                TestDoubles.executionTokenRepository());

        WorkflowInstanceView created = service.start(
                new StartWorkflowRequest(607L, 1, 88L, Map.of(), "SINGLE-DB-001"));
        assertEquals(1, dbFindCalls.get(), "全新 businessKey 只允许查库 1 次");

        WorkflowInstanceView cached = service.start(
                new StartWorkflowRequest(607L, 1, 88L, Map.of(), "SINGLE-DB-001"));
        assertEquals(created.instanceId(), cached.instanceId());
        assertEquals(1, dbFindCalls.get(), "缓存命中后重放不得再查库");
    }

    @Test
    /** 方法说明：轨迹聚合按到达节点累计访问次数，并按次数倒序返回节点。 */
    void trajectoryAggregatesNodeVisitsAndEdgeCounts() {
        LocalDateTime first = LocalDateTime.of(2026, 11, 1, 9, 0);
        LocalDateTime last = LocalDateTime.of(2026, 11, 20, 18, 0);
        WorkflowInstanceRepository repo = new WorkflowInstanceRepository() {
            /** 方法说明：保存实例的空实现。 */
            @Override public void saveInstance(WorkflowInstanceView instance) { }
            /** 方法说明：保存当前节点的空实现。 */
            @Override public void saveCurrentNode(CurrentNodeView currentNode) { }
            @Override public void appendRecord(WorkflowRecordView record) { }
            /** 方法说明：按实例 ID 查询的桩实现，固定返回空。 */
            @Override public Optional<WorkflowInstanceView> findById(Long instanceId) { return Optional.empty(); }
            /** 方法说明：返回当前节点空列表的桩实现。 */
            @Override public List<CurrentNodeView> findCurrentNodes(Long instanceId) { return List.of(); }
            /** 方法说明：返回流转记录空列表的桩实现。 */
            @Override public List<WorkflowRecordView> findRecords(Long instanceId) { return List.of(); }
            /** 方法说明：返回预设的节点流转边访问统计，并校验查询参数。 */
            @Override public List<DefinitionTrajectoryView.EdgeVisit> findTrajectoryEdges(
                    Long processDefId, int instanceLimit) {
                assertEquals(200, instanceLimit);
                assertEquals(77L, processDefId);
                return List.of(
                        new DefinitionTrajectoryView.EdgeVisit(null, "start", 5),
                        new DefinitionTrajectoryView.EdgeVisit("start", "approve", 5),
                        new DefinitionTrajectoryView.EdgeVisit("approve", "end", 3),
                        new DefinitionTrajectoryView.EdgeVisit("approve", "start", 2));
            }
            /** 方法说明：返回预设的轨迹汇总统计。 */
            @Override public DefinitionTrajectoryView.Summary findTrajectorySummary(
                    Long processDefId, int instanceLimit) {
                return new DefinitionTrajectoryView.Summary(5, 15, first, last);
            }
        };

        WorkflowInstanceService service = new WorkflowInstanceService(repo, () -> 1L, () -> 2L);
        DefinitionTrajectoryView view = service.trajectoryByProcessDefId(77L);

        assertEquals(77L, view.processDefId());
        assertEquals(200, view.instanceLimit());
        assertEquals(5, view.instanceCount());
        assertEquals(15, view.totalTransitions());
        assertEquals(first, view.firstOccurredAt());
        assertEquals(last, view.lastOccurredAt());
        assertEquals(List.of(
                new DefinitionTrajectoryView.NodeVisit("start", 7),
                new DefinitionTrajectoryView.NodeVisit("approve", 5),
                new DefinitionTrajectoryView.NodeVisit("end", 3)), view.nodes());
        assertEquals(4, view.edges().size());
    }

    @Test
    /** 方法说明：兼容历史逗号拼接的 FORK 流转记录，拆分为独立边并合并计次。 */
    void trajectorySplitsLegacyCommaJoinedForkEdges() {
        LocalDateTime now = LocalDateTime.of(2026, 11, 27, 8, 0);
        WorkflowInstanceRepository repo = new WorkflowInstanceRepository() {
            /** 方法说明：保存实例的空实现。 */
            @Override public void saveInstance(WorkflowInstanceView instance) { }
            /** 方法说明：保存当前节点的空实现。 */
            @Override public void saveCurrentNode(CurrentNodeView currentNode) { }
            @Override public void appendRecord(WorkflowRecordView record) { }
            /** 方法说明：按实例 ID 查询的桩实现，固定返回空。 */
            @Override public Optional<WorkflowInstanceView> findById(Long instanceId) { return Optional.empty(); }
            /** 方法说明：返回当前节点空列表的桩实现。 */
            @Override public List<CurrentNodeView> findCurrentNodes(Long instanceId) { return List.of(); }
            /** 方法说明：返回流转记录空列表的桩实现。 */
            @Override public List<WorkflowRecordView> findRecords(Long instanceId) { return List.of(); }
            /** 方法说明：返回含历史逗号拼接目标节点的流转边记录。 */
            @Override public List<DefinitionTrajectoryView.EdgeVisit> findTrajectoryEdges(
                    Long processDefId, int instanceLimit) {
                return List.of(
                        new DefinitionTrajectoryView.EdgeVisit("parallelGw", "finance,hr", 3),
                        new DefinitionTrajectoryView.EdgeVisit("parallelGw", "finance", 2));
            }
            /** 方法说明：返回预设的轨迹汇总统计。 */
            @Override public DefinitionTrajectoryView.Summary findTrajectorySummary(
                    Long processDefId, int instanceLimit) {
                return new DefinitionTrajectoryView.Summary(5, 5, now, now);
            }
        };

        WorkflowInstanceService service = new WorkflowInstanceService(repo, () -> 1L, () -> 2L);
        DefinitionTrajectoryView view = service.trajectoryByProcessDefId(88L);

        assertEquals(List.of(
                new DefinitionTrajectoryView.EdgeVisit("parallelGw", "finance", 5),
                new DefinitionTrajectoryView.EdgeVisit("parallelGw", "hr", 3)), view.edges());
        assertEquals(List.of(
                new DefinitionTrajectoryView.NodeVisit("finance", 5),
                new DefinitionTrajectoryView.NodeVisit("hr", 3)), view.nodes());
    }

    @Test
    /** 方法说明：异步刷盘窗口内 subProcessLinks 必须叠加 pendingChangeStore 的未落库父子关系。 */
    void subProcessLinksOverlaysUnflushedPendingRelations() {
        var repo = TestDoubles.workflowInstanceRepository();
        LocalDateTime now = LocalDateTime.now();
        repo.saveInstance(new WorkflowInstanceView(
                1001L, 100L, 1, 9001L, "RUNNING", 88L, Map.of(), now, null));
        PendingChangeStore pendingStore = new PendingChangeStore();
        ChangeSet pendingCs = new ChangeSet();
        pendingCs.setInstanceId(1001L);
        pendingCs.setLsn(10L);
        pendingCs.addSubProcessRelationChange(com.workflow.changeset.SubProcessRelationChange.created(
                5001L, 1001L, 9002L, 8888L, "sub01",
                200L, 1, "childProcess",
                com.workflow.common.enums.SubProcessCompletionCondition.ALL, 1,
                com.workflow.common.enums.SubProcessErrorPolicy.WAIT, List.of("ack")));
        pendingStore.update(1001L, pendingCs);

        var relationMapper = org.mockito.Mockito.mock(
                com.workflow.persistence.mapper.SubProcessRelationMapper.class);
        org.mockito.Mockito.when(relationMapper.findByParentInstance(1001L)).thenReturn(List.of());

        WorkflowInstanceService service = new WorkflowInstanceService(
                repo, () -> 1L, () -> 2L,
                null, null, null, null, null, pendingStore);
        service.setSubProcessRelationMapper(relationMapper);

        List<SubProcessLinkView> links = service.subProcessLinks(1001L);
        assertEquals(1, links.size());
        assertEquals(5001L, links.getFirst().childInstanceId());
        assertEquals("childProcess", links.getFirst().childProcessKey());
        assertEquals("CREATED", links.getFirst().status());
        assertEquals("INSTANCE", links.getFirst().mode());
    }

    private static final class TestWalRepository implements WalRepository {
        /** 方法说明：返回与批次数量对应的连续 LSN 列表，模拟 WAL 批量追加。 */
        @Override
        public java.util.List<Long> appendBatch(int shardKey, java.util.List<com.workflow.changeset.ChangeSet> batch) {
            return java.util.stream.LongStream.range(1, batch.size() + 1L).boxed().toList();
        }

        /** 方法说明：返回未刷盘 WAL 记录的空列表替身。 */
        @Override
        public java.util.List<com.workflow.wal.WalEntry> selectUnflushedSinceLsn(int shardKey, long sinceLsn) {
            return java.util.List.of();
        }
    }

    private static final class NoopStorageSink implements StorageSink {
        /** 方法说明：写入存储的空实现，只测 WAL 确认后的控制面路径。 */
        @Override public void write(int shardKey, java.util.List<com.workflow.changeset.ChangeSet> batch) { }
        /** 方法说明：死信处理的空实现。 */
        @Override public void moveToDeadLetter(com.workflow.changeset.ChangeSet changeSet, String detail) { }
        /** 方法说明：返回分片检查点占位值 0。 */
        @Override public long lastCheckpoint(int shardKey) { return 0; }
    }
}
