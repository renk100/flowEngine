/** 模块说明：验证批量审批通过/驳回服务的并发安全、同实例串行、结果保序、异常隔离与幂等契约。 */
package com.workflow.runtime;

import com.workflow.api.controller.ApprovalController;
import com.workflow.api.dto.ApiResponse;
import com.workflow.api.dto.BatchApproveRequest;
import com.workflow.api.dto.BatchConfirmResult;
import com.workflow.api.dto.BatchTaskItemResult;
import com.workflow.api.dto.Command;
import com.workflow.api.idempotent.IdempotentCommandAspect;
import com.workflow.changeset.ChangeSet;
import com.workflow.changeset.NewTask;
import com.workflow.changeset.TaskStatusChange;
import com.workflow.common.NodeIdCodec;
import com.workflow.common.enums.ActionType;
import com.workflow.common.enums.SignStrategyType;
import com.workflow.definition.compiler.JsonDefinitionCompiler;
import com.workflow.definition.model.CompiledDefinition;
import com.workflow.definition.registry.InMemoryProcessDefinitionRegistry;
import com.workflow.TestDoubles;
import com.workflow.infra.idempotent.IdempotencyGuard;
import com.workflow.instance.CurrentNodeView;
import com.workflow.instance.StartWorkflowRequest;
import com.workflow.instance.WorkflowInstanceRepository;
import com.workflow.instance.WorkflowInstanceService;
import com.workflow.instance.WorkflowInstanceView;
import com.workflow.instance.WorkflowRecordView;
import com.workflow.persistence.entity.TaskInstanceEntity;
import com.workflow.persistence.mapper.TaskInstanceMapper;
import com.workflow.resolver.BatchTaskApprovalService;
import com.workflow.resolver.DefaultCommandResolver;
import com.workflow.resolver.MyBatisTaskRouteRepository;
import com.workflow.resolver.RouteIndex;
import com.workflow.resolver.RouteInfo;
import com.workflow.runtime.applier.DefaultPlannedActionApplier;
import com.workflow.runtime.cache.L1ExecutionTokenCache;
import com.workflow.runtime.cache.NodeStateContainerManager;
import com.workflow.runtime.cache.PendingChangeStore;
import com.workflow.runtime.cache.PendingTaskFeed;
import com.workflow.api.controller.TaskQueryController;
import com.workflow.runtime.kernel.DefaultWorkflowKernel;
import com.workflow.runtime.kernel.KernelCommandSubmitter;
import com.workflow.runtime.kernel.LoopGuardExceededException;
import com.workflow.runtime.kernel.RuntimeOverrideLoader;
import com.workflow.runtime.model.ExecutionToken;
import com.workflow.runtime.model.TokenState;
import com.workflow.runtime.node.ApprovalNodeExecutor;
import com.workflow.runtime.node.DefinitionScopedNodeExecutorRouter;
import com.workflow.runtime.node.EndNodeExecutor;
import com.workflow.runtime.node.NodeDefinitionProvider;
import com.workflow.runtime.node.StartNodeExecutor;
import com.workflow.runtime.ownership.ModuloShardOwnership;
import com.workflow.runtime.planner.ApprovalPlanner;
import com.workflow.runtime.planner.strategy.CountersignStrategy;
import com.workflow.runtime.planner.strategy.OrSignStrategy;
import com.workflow.runtime.planner.strategy.PercentageSignStrategy;
import com.workflow.runtime.token.DefaultExecutionTokenManager;
import com.workflow.runtime.token.ExecutionTokenRepository;
import com.workflow.runtime.token.StoredExecutionToken;
import com.workflow.runtime.worker.SerialShardExecutor;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.aop.aspectj.annotation.AspectJProxyFactory;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

import java.lang.reflect.Proxy;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class BatchTaskApprovalTest {
    private static final long STARTER = 88L;

    private ObjectMapper objectMapper;
    private JsonDefinitionCompiler compiler;
    private InMemoryProcessDefinitionRegistry registry;
    private AtomicLong idSeq;
    private PendingChangeStore pendingChangeStore;
    private PendingTaskFeed pendingTaskFeed;
    private NodeStateContainerManager nodeStateContainerManager;
    private TaskQueryController taskQueryController;

    private Map<Long, WorkflowInstanceView> instances;
    private Map<Long, TaskInstanceEntity> tasks;
    private Map<Long, ExecutionToken> tokensById;
    private Map<Long, List<ExecutionToken>> tokensByInstance;
    private Map<Long, Long> tokenLsn;
    private List<WorkflowRecordView> transitionRecords;

    private SerialShardExecutor shardExecutor;
    private WorkflowInstanceService instanceService;
    private DefaultCommandResolver commandResolver;
    private BatchTaskApprovalService batchService;
    private ApprovalController approvalController;

    @BeforeEach
    /** 方法说明：装配批量审批端到端测试所需的 Kernel、提交器、控制器与内存替身。 */
    void setUp() {
        objectMapper = JsonMapper.builder().findAndAddModules().build();
        compiler = new JsonDefinitionCompiler(objectMapper);
        registry = new InMemoryProcessDefinitionRegistry();
        idSeq = new AtomicLong(1000L);
        pendingChangeStore = new PendingChangeStore();
        pendingTaskFeed = new PendingTaskFeed();
        instances = new ConcurrentHashMap<>();
        tasks = new ConcurrentHashMap<>();
        tokensById = new ConcurrentHashMap<>();
        tokensByInstance = new ConcurrentHashMap<>();
        tokenLsn = new ConcurrentHashMap<>();
        transitionRecords = new CopyOnWriteArrayList<>();

        WorkflowInstanceRepository instanceRepo = inMemoryInstanceRepo();
        TaskInstanceMapper taskMapper = inMemoryTaskMapper();
        ExecutionTokenRepository tokenRepo = inMemoryTokenRepo();
        nodeStateContainerManager = new NodeStateContainerManager(2000, null, pendingChangeStore);

        RuntimeOverrideLoader overrideLoader = new RuntimeOverrideLoader(
                null, null, pendingChangeStore, taskMapper, instanceRepo, nodeStateContainerManager, objectMapper);

        ApprovalPlanner planner = new ApprovalPlanner(Map.of(
                SignStrategyType.COUNTERSIGN, new CountersignStrategy(),
                SignStrategyType.OR_SIGN, new OrSignStrategy(),
                SignStrategyType.PERCENTAGE, new PercentageSignStrategy(0.6)));
        NodeDefinitionProvider provider = nodeKey -> {
            throw new IllegalArgumentException("unexpected default resolve: " + nodeKey);
        };
        var approvalExec = new ApprovalNodeExecutor(
                planner, new DefaultPlannedActionApplier(), provider, idSeq::incrementAndGet, objectMapper);
        var startExec = new StartNodeExecutor(provider, null, idSeq::incrementAndGet);
        var endExec = new EndNodeExecutor();
        var router = new DefinitionScopedNodeExecutorRouter(approvalExec, startExec, endExec, approvalExec);
        var tokenMgr = new DefaultExecutionTokenManager(idSeq::incrementAndGet);
        var kernel = new DefaultWorkflowKernel(router, null, tokenMgr, null);

        shardExecutor = new SerialShardExecutor(new ModuloShardOwnership(4096, 0, 1), 8, 1000);

        KernelCommandSubmitter submitter = new KernelCommandSubmitter(
                kernel, tokenRepo, new L1ExecutionTokenCache(10_000),
                null, null, pendingChangeStore, registry, instanceRepo,
                shardExecutor, null, null);
        submitter.setNodeStateContainerManager(nodeStateContainerManager);
        submitter.setRuntimeOverrideLoader(overrideLoader);
        submitter.setPendingTaskFeed(pendingTaskFeed);

        RouteIndex routeIndex = inMemoryRouteIndex();
        submitter.setRouteIndex(routeIndex);

        instanceService = new WorkflowInstanceService(
                instanceRepo, idSeq::incrementAndGet, idSeq::incrementAndGet,
                registry, tokenRepo, kernel, null, null, pendingChangeStore,
                shardExecutor, null, new L1ExecutionTokenCache(10_000));
        instanceService.setNodeStateContainerManager(nodeStateContainerManager);
        instanceService.setRouteIndex(routeIndex);
        instanceService.setPendingTaskFeed(pendingTaskFeed);
        instanceService.setCommandSubmitter(submitter);

        taskQueryController = new TaskQueryController(
                taskMapper, pendingChangeStore, null, tokenRepo, registry, pendingTaskFeed);

        MyBatisTaskRouteRepository taskRouteRepo = new MyBatisTaskRouteRepository(taskMapper);
        commandResolver = new DefaultCommandResolver(routeIndex, taskRouteRepo, submitter);
        batchService = new BatchTaskApprovalService(commandResolver, routeIndex, taskRouteRepo);

        ApprovalController rawController = new ApprovalController(commandResolver);
        rawController.setBatchTaskApprovalService(batchService);
        AspectJProxyFactory proxyFactory = new AspectJProxyFactory(rawController);
        proxyFactory.addAspect(new IdempotentCommandAspect(
                new IdempotencyGuard(TestDoubles.idempotencyStore(), java.time.Duration.ofMinutes(30))));
        approvalController = proxyFactory.getProxy();
    }

    @AfterEach
    /** 方法说明：关闭批量审批服务与分片执行器，释放测试资源。 */
    void tearDown() {
        if (batchService != null) batchService.close();
        if (shardExecutor != null) shardExecutor.close();
    }

    /** 场景 1：跨实例批量通过 & 批量驳回（结果顺序严格等于输入顺序）。 */
    @Test
    void batchApproveAndRejectAcrossMultipleInstances() {
        long defId = registerDef(1L, """
                {
                  "processDefId": 1, "version": 1, "startNodeKey": "start",
                  "nodes": [
                    { "key": "start", "type": "START", "edges": [{ "target": "a" }] },
                    { "key": "a", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [101], "edges": [{ "target": "b" }] },
                    { "key": "b", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [201], "edges": [{ "target": "end" }] },
                    { "key": "end", "type": "END" }
                  ]
                }
                """);

        List<Long> instIds = new ArrayList<>();
        List<Long> taskIds = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            long instId = startInstance(defId);
            instIds.add(instId);
            taskIds.add(pendingTask(instId, "a").getId());
        }

        BatchConfirmResult approveResult = batchService.execute(
                ActionType.APPROVE, "batch-ok-1", taskIds, 101L, "批量同意", Map.of("batchFlag", true));
        assertEquals(10, approveResult.total());
        assertEquals(10, approveResult.succeeded());
        assertEquals(0, approveResult.failed());
        for (int i = 0; i < taskIds.size(); i++) {
            assertEquals(taskIds.get(i), approveResult.results().get(i).taskId(), "结果顺序必须严格等于输入顺序");
            assertTrue(approveResult.results().get(i).success());
            flushMirror(instIds.get(i));
            assertEquals("b", currentNodeKey(instIds.get(i)));
            assertEquals(1, pendingTasks(instIds.get(i), "b").size());
        }

        // 批量驳回 b 节点任务 -> 每条任务状态为 REJECTED 且实例结束
        List<Long> bTaskIds = instIds.stream().map(id -> pendingTask(id, "b").getId()).toList();
        BatchConfirmResult rejectResult = batchService.execute(
                ActionType.REJECT, "batch-rej-1", bTaskIds, 201L, "批量驳回", null);
        assertEquals(10, rejectResult.succeeded());
        assertEquals(0, rejectResult.failed());
        for (int i = 0; i < instIds.size(); i++) {
            long instId = instIds.get(i);
            long bTaskId = bTaskIds.get(i);
            flushMirror(instId);
            assertEquals(com.workflow.common.enums.TaskStatus.REJECTED.code, tasks.get(bTaskId).getStatus());
            assertTrue(Set.of("REJECTED", "COMPLETED").contains(instanceStatus(instId)));
        }
    }

    /** 场景 2：同一实例或签节点的 2 条待办同批提交——严格串行，仅 1 条成功、第 2 条 WF-3203，下游仅 1 批任务。 */
    @Test
    void sameInstanceOrSignBatchExecutesSeriallyWithoutDuplicateTransition() {
        long defId = registerDef(2L, """
                {
                  "processDefId": 2, "version": 1, "startNodeKey": "start",
                  "nodes": [
                    { "key": "start", "type": "START", "edges": [{ "target": "a" }] },
                    { "key": "a", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [101, 102], "edges": [{ "target": "b" }] },
                    { "key": "b", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [201], "edges": [{ "target": "end" }] },
                    { "key": "end", "type": "END" }
                  ]
                }
                """);
        long instId = startInstance(defId);
        List<Long> aTasks = pendingTasks(instId, "a").stream().map(TaskInstanceEntity::getId).toList();
        assertEquals(2, aTasks.size());

        BatchConfirmResult res = batchService.execute(ActionType.APPROVE, "batch-or", aTasks, 101L, "或签批审", null);
        flushMirror(instId);
        assertEquals(2, res.total());
        assertEquals(1, res.succeeded());
        assertEquals(1, res.failed());
        assertTrue(res.results().get(0).success());
        assertFalse(res.results().get(1).success());
        assertEquals("WF-3203", res.results().get(1).errorCode());
        assertTrue(res.results().get(1).errorMessage().contains("同批前序任务"),
                "失败原因应明确指出同批前序任务已完成该节点，实际=" + res.results().get(1).errorMessage());
        assertEquals("b", currentNodeKey(instId));
        assertEquals(1, pendingTasks(instId, "b").size(), "下游 b 节点只能创建 1 批任务");
    }

    /** 场景 3：同一实例会签节点 3 条待办同批提交——3 条全部成功且严格按序推进到下一节点。 */
    @Test
    void sameInstanceCountersignBatchCompletesAllAndAdvancesOnce() {
        long defId = registerDef(3L, """
                {
                  "processDefId": 3, "version": 1, "startNodeKey": "start",
                  "nodes": [
                    { "key": "start", "type": "START", "edges": [{ "target": "a" }] },
                    { "key": "a", "type": "APPROVAL", "strategy": "COUNTERSIGN", "assignees": [101, 102, 103], "edges": [{ "target": "b" }] },
                    { "key": "b", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [201], "edges": [{ "target": "end" }] },
                    { "key": "end", "type": "END" }
                  ]
                }
                """);
        long instId = startInstance(defId);
        List<Long> aTasks = pendingTasks(instId, "a").stream().map(TaskInstanceEntity::getId).toList();
        assertEquals(3, aTasks.size());

        BatchConfirmResult res = batchService.execute(ActionType.APPROVE, "batch-cs", aTasks, 101L, "会签批审", null);
        flushMirror(instId);
        assertEquals(3, res.total());
        assertEquals(3, res.succeeded());
        assertEquals(0, res.failed());
        assertEquals("b", currentNodeKey(instId));
        assertEquals(1, pendingTasks(instId, "b").size(), "会签完成后下游只能生成 1 条待办");
    }

    /** 场景 4：混合异常隔离（正常 + 重复去重 + 不存在 + 退回开始节点待办 + 已完成 + 缺必填指派）。 */
    @Test
    void mixedFailuresAreIsolatedWithoutAffectingValidTasks() {
        long normalDef = registerDef(41L, """
                {
                  "processDefId": 41, "version": 1, "startNodeKey": "start",
                  "nodes": [
                    { "key": "start", "type": "START", "edges": [{ "target": "a" }] },
                    { "key": "a", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [101], "edges": [{ "target": "b" }] },
                    { "key": "b", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [201], "edges": [{ "target": "end" }] },
                    { "key": "end", "type": "END" }
                  ]
                }
                """);
        long desDef = registerDef(42L, """
                {
                  "processDefId": 42, "version": 1, "startNodeKey": "start",
                  "nodes": [
                    { "key": "start", "type": "START", "edges": [{ "target": "a" }] },
                    { "key": "a", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [101],
                      "designations": [{ "targetNodeKey": "b", "type": "ASSIGNEE", "required": true }],
                      "edges": [{ "target": "b" }] },
                    { "key": "b", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [], "edges": [{ "target": "end" }] },
                    { "key": "end", "type": "END" }
                  ]
                }
                """);

        long instOk = startInstance(normalDef);
        long tOk = pendingTask(instOk, "a").getId();

        // 已完成任务
        long instDone = startInstance(normalDef);
        long tDone = pendingTask(instDone, "a").getId();
        singleAction(tDone, ActionType.APPROVE, 101L, null);
        flushMirror(instDone);

        // 退回开始节点待办
        long instStartRet = startInstance(normalDef);
        long tA = pendingTask(instStartRet, "a").getId();
        singleAction(tA, ActionType.REJECT_TO_NODE, 101L, "start");
        flushMirror(instStartRet);
        long tStartPending = pendingTask(instStartRet, "start").getId();

        // 缺必填指派任务
        long instDes = startInstance(desDef);
        long tDes = pendingTask(instDes, "a").getId();

        long missingId = 999_999_999L;
        BatchConfirmResult res = batchService.execute(
                ActionType.APPROVE, "batch-mix",
                List.of(tOk, tOk, missingId, tDone, tStartPending, tDes),
                101L, "混合测试", null);

        assertEquals(5, res.total(), "重复 taskId 应去重保序");
        assertEquals(1, res.succeeded());
        assertEquals(4, res.failed());

        Map<Long, BatchTaskItemResult> byId = res.results().stream()
                .collect(Collectors.toMap(BatchTaskItemResult::taskId, x -> x));
        assertTrue(byId.get(tOk).success());
        assertEquals("WF-1001", byId.get(missingId).errorCode());
        assertEquals("WF-3203", byId.get(tDone).errorCode());
        assertEquals("WF-1001", byId.get(tStartPending).errorCode());
        assertEquals("WF-1001", byId.get(tDes).errorCode());

        flushMirror(instOk);
        assertEquals("b", currentNodeKey(instOk));
    }

    /** 场景 5：8 线程高并发抢批同一组任务，验证无重复成功、无双倍下游任务。 */
    @Test
    void concurrentBatchesAgainstSameTasksProduceNoDuplicates() throws Exception {
        long defId = registerDef(5L, """
                {
                  "processDefId": 5, "version": 1, "startNodeKey": "start",
                  "nodes": [
                    { "key": "start", "type": "START", "edges": [{ "target": "a" }] },
                    { "key": "a", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [101, 102], "edges": [{ "target": "b" }] },
                    { "key": "b", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [201], "edges": [{ "target": "end" }] },
                    { "key": "end", "type": "END" }
                  ]
                }
                """);
        List<Long> instIds = new ArrayList<>();
        List<Long> allTasks = new ArrayList<>();
        for (int i = 0; i < 6; i++) {
            long instId = startInstance(defId);
            instIds.add(instId);
            pendingTasks(instId, "a").forEach(t -> allTasks.add(t.getId()));
        }

        int threads = 8;
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch start = new CountDownLatch(1);
        AtomicInteger totalSucceeded = new AtomicInteger();
        try (ExecutorService pool = Executors.newFixedThreadPool(threads)) {
            List<Future<?>> futures = new ArrayList<>();
            for (int t = 0; t < threads; t++) {
                final int idx = t;
                futures.add(pool.submit(() -> {
                    ready.countDown();
                    try {
                        start.await();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                    BatchConfirmResult res = batchService.execute(
                            ActionType.APPROVE, "race-" + idx, allTasks, 101L, "并发抢批", null);
                    totalSucceeded.addAndGet(res.succeeded());
                }));
            }
            ready.await();
            start.countDown();
            for (Future<?> f : futures) f.get();
        }

        assertEquals(instIds.size(), totalSucceeded.get(), "每个或签实例在 8 并发抢批下必须恰好成功 1 次");
        for (long instId : instIds) {
            flushMirror(instId);
            assertEquals("b", currentNodeKey(instId));
            assertEquals(1, pendingTasks(instId, "b").size());
        }
    }

    /** 场景 6：ApprovalController 批量端点 + IdempotentCommandAspect 幂等重试验证。 */
    @Test
    void controllerBatchEndpointsAreIdempotentAndValidateLimits() {
        long defId = registerDef(6L, """
                {
                  "processDefId": 6, "version": 1, "startNodeKey": "start",
                  "nodes": [
                    { "key": "start", "type": "START", "edges": [{ "target": "a" }] },
                    { "key": "a", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [101], "edges": [{ "target": "end" }] },
                    { "key": "end", "type": "END" }
                  ]
                }
                """);
        long inst1 = startInstance(defId);
        long inst2 = startInstance(defId);
        List<Long> ids = List.of(pendingTask(inst1, "a").getId(), pendingTask(inst2, "a").getId());

        BatchApproveRequest req = new BatchApproveRequest("ctrl-batch-1", ids, "批量通过", null, 101L);
        ApiResponse<BatchConfirmResult> first = approvalController.batchApprove(req, 101L);
        ApiResponse<BatchConfirmResult> retry = approvalController.batchApprove(req, 101L);

        assertTrue(first.success());
        assertEquals(2, first.data().succeeded());
        assertTrue(retry.success());
        assertEquals(2, retry.data().succeeded(), "同 commandId 重试应命中幂等缓存返回原成功结果");

        // 超过 100 条拒绝
        List<Long> tooMany = new ArrayList<>();
        for (long i = 1; i <= 101; i++) tooMany.add(i);
        assertThrows(IllegalArgumentException.class,
                () -> batchService.execute(ActionType.APPROVE, "too-many", tooMany, 101L, null, null));
    }

    /** 场景 7：3 人或签节点批量通过并刷盘后，PendingTaskFeed 必须清除同节点兄弟待办，/tasks?status=0 不得再复活僵尸待办。 */
    @Test
    void orSignBatchCompletionEvictsSiblingTasksFromPendingFeedAndTaskQuery() {
        long defId = registerDef(7L, """
                {
                  "processDefId": 7, "version": 1, "startNodeKey": "start",
                  "nodes": [
                    { "key": "start", "type": "START", "edges": [{ "target": "a" }] },
                    { "key": "a", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [101, 102, 103], "edges": [{ "target": "b" }] },
                    { "key": "b", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [201], "edges": [{ "target": "end" }] },
                    { "key": "end", "type": "END" }
                  ]
                }
                """);
        long instId = startInstance(defId);
        List<Long> aTasks = pendingTasks(instId, "a").stream().map(TaskInstanceEntity::getId).toList();
        assertEquals(3, aTasks.size());
        assertEquals(3, pendingTaskFeed.size());

        BatchConfirmResult res = batchService.execute(ActionType.APPROVE, "batch-feed-1", aTasks, 101L, "或签清除", null);
        flushMirror(instId);
        // 模拟 WriteBuffer 已将兄弟任务在 DB 侧置为 VOIDED
        for (int i = 1; i < aTasks.size(); i++) {
            tasks.get(aTasks.get(i)).setStatus(4);
        }

        assertEquals(1, res.succeeded());
        assertEquals(2, res.failed());
        long bTaskId = pendingTask(instId, "b").getId();
        Set<Long> feedIds = pendingTaskFeed.entries().stream()
                .map(PendingTaskFeed.FeedTask::taskId).collect(Collectors.toSet());
        assertEquals(Set.of(bTaskId), feedIds, "PendingTaskFeed 只能保留下游 b 节点待办，旧或签 3 条任务必须全部清除");

        // 即使人工向 feed 塞回一条已被 DB 作废的僵尸任务，/tasks?status=0 也必须自愈过滤并移除
        pendingTaskFeed.register(aTasks.get(1), instId, tasks.get(aTasks.get(1)).getNodeId(), 102L);
        var queryResp = taskQueryController.listByAssignee(null, 0, null, null, 100);
        assertTrue(queryResp.success());
        Set<Long> queriedIds = queryResp.data().stream().map(t -> t.id()).collect(Collectors.toSet());
        assertEquals(Set.of(bTaskId), queriedIds, "查询 /tasks?status=0 不得返回已作废的僵尸兄弟待办");
        assertFalse(pendingTaskFeed.entries().stream().anyMatch(f -> f.taskId() == aTasks.get(1)),
                "读侧自愈应同步摘除 DB 已终态的僵尸 feed 条目");
    }

    /** 场景 8：底层抛出 LoopGuardExceededException 时，批量审批应返回 WF-2201（不可重试）与明确中文原因，而非 WF-3301。 */
    @Test
    void loopGuardExceededMapsToWf2201NonRetryableInBatchResult() {
        try (BatchTaskApprovalService stubService = new BatchTaskApprovalService(
                cmd -> {
                    throw new LoopGuardExceededException(
                            "loop guard exceeded nodeKey=approval2794 tokenId=409941299911720961 guard=2");
                },
                inMemoryRouteIndex(),
                null)) {
            BatchConfirmResult res = stubService.execute(
                    ActionType.APPROVE, "batch-loop-1", List.of(409941339149434880L), 101L, "测试", null);
            assertEquals(1, res.total());
            assertEquals(0, res.succeeded());
            assertEquals(1, res.failed());
            BatchTaskItemResult item = res.results().getFirst();
            assertFalse(item.success());
            assertEquals("WF-2201", item.errorCode());
            assertFalse(item.retryable());
            assertTrue(item.errorMessage().contains("loopGuard"),
                    "错误信息应明确提示 loopGuard 超限，实际=" + item.errorMessage());
        }
    }

    // ==================== 辅助方法 ====================

    /** 方法说明：编译并注册流程定义，返回测试定义 ID。 */
    private long registerDef(long defId, String json) {
        CompiledDefinition compiled = compiler.compileArtifacts(json);
        registry.register(compiled);
        return defId;
    }

    /** 方法说明：启动流程实例并刷入内存镜像。 */
    private long startInstance(long defId) {
        var resp = instanceService.start(new StartWorkflowRequest(defId, 1, STARTER, Map.of()));
        flushMirror(resp.instanceId());
        return resp.instanceId();
    }

    /** 方法说明：通过命令解析器提交单条任务动作。 */
    private void singleAction(long taskId, ActionType action, long op, String targetNode) {
        Command cmd = new Command();
        cmd.setCommandId("single-" + idSeq.incrementAndGet());
        cmd.setTaskId(taskId);
        cmd.setAction(action);
        cmd.setOperatorId(op);
        cmd.setTargetNodeDefKey(targetNode);
        commandResolver.resolve(cmd);
    }

    /** 方法说明：将 PendingChangeStore 中的变更集同步到内存实例、任务与 Token 表。 */
    private void flushMirror(long instanceId) {
        List<ChangeSet> all = pendingChangeStore.getAll(instanceId);
        for (ChangeSet cs : all) {
            if (cs.getInstanceStartChange() != null) {
                var st = cs.getInstanceStartChange();
                instances.put(instanceId, new WorkflowInstanceView(
                        instanceId, st.processDefId(), st.definitionVersion(), st.rootTokenId(),
                        st.status(), st.startedBy(), st.variables(), st.startedAt(), null));
            }
            if (cs.getInstanceStatusChange() != null) {
                var prev = instances.get(instanceId);
                if (prev != null) {
                    instances.put(instanceId, new WorkflowInstanceView(
                            prev.instanceId(), prev.processDefId(), prev.definitionVersion(), prev.rootTokenId(),
                            cs.getInstanceStatusChange().newStatus(), prev.startedBy(), prev.variables(),
                            prev.startedAt(), LocalDateTime.now()));
                }
            }
            for (NewTask nt : cs.getNewTasks()) {
                TaskInstanceEntity te = new TaskInstanceEntity();
                te.setId(nt.id());
                te.setInstanceId(instanceId);
                te.setNodeId(nt.nodeId());
                te.setAssigneeId(nt.assigneeId());
                te.setStatus(0);
                te.setVersion(0L);
                te.setCreatedAt(LocalDateTime.now());
                tasks.putIfAbsent(nt.id(), te);
            }
            for (TaskStatusChange tc : cs.getTaskChanges()) {
                TaskInstanceEntity te = tasks.get(tc.taskId());
                if (te != null) {
                    te.setStatus(tc.newStatus());
                    te.setVersion(te.getVersion() + 1);
                    te.setFinishedAt(tc.newStatus() == 0 ? null : LocalDateTime.now());
                }
            }
        }
        pendingChangeStore.evict(instanceId);
    }

    /** 方法说明：按实例与节点 key 查询内存中的待办任务列表。 */
    private List<TaskInstanceEntity> pendingTasks(long instanceId, String nodeKey) {
        List<ExecutionToken> instTokens = tokensByInstance.getOrDefault(instanceId, List.of());
        Set<Long> nodeIds = instTokens.stream()
                .map(t -> NodeIdCodec.nodeIdFor(t.tokenId(), nodeKey))
                .collect(Collectors.toSet());
        return tasks.values().stream()
                .filter(t -> t.getInstanceId() == instanceId && t.getStatus() == 0 && nodeIds.contains(t.getNodeId()))
                .sorted(Comparator.comparingLong(TaskInstanceEntity::getId))
                .toList();
    }

    /** 方法说明：获取实例指定节点的首个待办任务并断言存在。 */
    private TaskInstanceEntity pendingTask(long instanceId, String nodeKey) {
        List<TaskInstanceEntity> list = pendingTasks(instanceId, nodeKey);
        assertFalse(list.isEmpty(), "Expected pending task at " + nodeKey + " for instance " + instanceId);
        return list.getFirst();
    }

    /** 方法说明：读取实例当前 ACTIVE Token 所在节点 key。 */
    private String currentNodeKey(long instanceId) {
        return tokensByInstance.getOrDefault(instanceId, List.of()).stream()
                .filter(t -> t.tokenState() == TokenState.ACTIVE)
                .map(ExecutionToken::currentNodeKey)
                .findFirst()
                .orElse(null);
    }

    /** 方法说明：读取内存实例的当前状态。 */
    private String instanceStatus(long instanceId) {
        return instances.get(instanceId).status();
    }

    /** 方法说明：创建基于内存映射的流程实例仓库替身。 */
    private WorkflowInstanceRepository inMemoryInstanceRepo() {
        return new WorkflowInstanceRepository() {
            /** 方法说明：保存流程实例视图到内存仓库（测试替身）。 */
            @Override public void saveInstance(WorkflowInstanceView inst) { instances.put(inst.instanceId(), inst); }
            /** 方法说明：保存实例当前节点（测试替身）。 */
            @Override public void saveCurrentNode(CurrentNodeView cn) { }
            /** 方法说明：追加实例流转记录（测试替身写入内存列表）。 */
            @Override public void appendRecord(WorkflowRecordView rec) { transitionRecords.add(rec); }
            /** 方法说明：按主键查询记录（测试替身返回内存对象）。 */
            @Override public Optional<WorkflowInstanceView> findById(Long id) { return Optional.ofNullable(instances.get(id)); }
            /** 方法说明：查询实例当前节点列表（测试替身）。 */
            @Override public List<CurrentNodeView> findCurrentNodes(Long id) { return List.of(); }
            /** 方法说明：按实例 ID 查询流转记录（测试替身）。 */
            @Override public List<WorkflowRecordView> findRecords(Long id) {
                return transitionRecords.stream().filter(r -> r.instanceId().equals(id)).toList();
            }
        };
    }

    /** 方法说明：创建基于内存映射的 ExecutionToken 仓库替身。 */
    private ExecutionTokenRepository inMemoryTokenRepo() {
        return new ExecutionTokenRepository() {
            /** 方法说明：保存记录到内存仓库（测试替身）。 */
            @Override public void save(Long instanceId, long lastAppliedLsn, ExecutionToken token) {
                tokensById.put(token.tokenId(), token);
                tokenLsn.put(token.tokenId(), lastAppliedLsn);
                tokensByInstance.compute(instanceId, (k, list) -> {
                    List<ExecutionToken> updated = new ArrayList<>(list == null ? List.of() : list);
                    updated.removeIf(t -> t.tokenId() == token.tokenId());
                    updated.add(token);
                    return updated;
                });
            }
            /** 方法说明：仅当 LSN 更新时保存 Token 快照（测试替身）。 */
            @Override public boolean saveIfNewer(Long instanceId, long lastAppliedLsn, ExecutionToken token) {
                Long prev = tokenLsn.get(token.tokenId());
                if (prev != null && lastAppliedLsn <= prev) return false;
                save(instanceId, lastAppliedLsn, token);
                return true;
            }
            /** 方法说明：按主键查询记录（测试替身返回内存对象）。 */
            @Override public Optional<StoredExecutionToken> findById(Long tokenId) {
                ExecutionToken t = tokensById.get(tokenId);
                if (t == null) return Optional.empty();
                long lsn = tokenLsn.getOrDefault(tokenId, 0L);
                return tokensByInstance.entrySet().stream()
                        .filter(e -> e.getValue().stream().anyMatch(x -> x.tokenId() == tokenId))
                        .map(e -> new StoredExecutionToken(e.getKey(), lsn, t))
                        .findFirst();
            }
            /** 方法说明：按实例 ID 查询记录列表（测试替身）。 */
            @Override public List<StoredExecutionToken> findByInstanceId(Long instanceId) {
                return tokensByInstance.getOrDefault(instanceId, List.of()).stream()
                        .map(t -> new StoredExecutionToken(instanceId, tokenLsn.getOrDefault(t.tokenId(), 0L), t)).toList();
            }
        };
    }

    /** 方法说明：创建仅缓存任务路由的内存路由索引替身。 */
    private RouteIndex inMemoryRouteIndex() {
        Map<Long, RouteInfo> routes = new ConcurrentHashMap<>();
        return new RouteIndex() {
            /** 方法说明：按任务 ID 查询路由信息（测试替身）。 */
            @Override public Optional<RouteInfo> getTaskRoute(Long taskId) { return Optional.ofNullable(routes.get(taskId)); }
            /** 方法说明：缓存任务路由信息（测试替身）。 */
            @Override public void putTaskRoute(Long taskId, RouteInfo route) { routes.put(taskId, route); }
            /** 方法说明：查询实例活动节点列表（测试替身）。 */
            @Override public List<Long> getActiveNodes(Long instanceId) { return List.of(); }
            /** 方法说明：登记实例活动节点（测试替身）。 */
            @Override public void putActiveNode(Long instanceId, Long nodeId) { }
            /** 方法说明：移除实例活动节点（测试替身）。 */
            @Override public void removeActiveNode(Long instanceId, Long nodeId) { }
        };
    }

    /** 方法说明：创建基于动态代理的内存任务 Mapper 替身。 */
    private TaskInstanceMapper inMemoryTaskMapper() {
        return (TaskInstanceMapper) Proxy.newProxyInstance(
                TaskInstanceMapper.class.getClassLoader(),
                new Class<?>[]{TaskInstanceMapper.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "selectById", "selectRouteInfoById" -> tasks.get(args[0]);
                    case "selectByNodeId" -> tasks.values().stream()
                            .filter(t -> args[0].equals(t.getNodeId())).toList();
                    case "selectByInstanceId" -> tasks.values().stream()
                            .filter(t -> args[0].equals(t.getInstanceId())).toList();
                    case "selectByIds" -> ((List<Long>) args[0]).stream()
                            .map(tasks::get).filter(java.util.Objects::nonNull).toList();
                    case "selectAll" -> {
                        Integer st = (Integer) args[0];
                        yield tasks.values().stream()
                                .filter(t -> st == null || st.equals(t.getStatus()))
                                .toList();
                    }
                    default -> null;
                });
    }
}
