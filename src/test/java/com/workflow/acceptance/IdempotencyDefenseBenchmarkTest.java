/** 模块说明：独立压测四道幂等防线（businessKey、2s 指纹防抖、任务状态校验）在不同 RTT 下的应用层吞吐与延迟影响。 */
package com.workflow.acceptance;

import tools.jackson.databind.ObjectMapper;
import com.workflow.TestDoubles;
import com.workflow.api.dto.ApiResponse;
import com.workflow.api.dto.Command;
import com.workflow.api.filter.RequestDeduplicationFilter;
import com.workflow.changeset.ChangeSet;
import com.workflow.common.Constants;
import com.workflow.common.enums.ActionType;
import com.workflow.common.enums.SignStrategyType;
import com.workflow.definition.model.CompiledDefinition;
import com.workflow.definition.model.ExecutionGraphNode;
import com.workflow.definition.registry.InMemoryProcessDefinitionRegistry;
import com.workflow.infra.idempotent.IdempotencyRecord;
import com.workflow.infra.idempotent.IdempotencyStatus;
import com.workflow.infra.idempotent.IdempotencyStore;
import com.workflow.infra.idempotent.InMemoryRequestDeduplicationStore;
import com.workflow.infra.idempotent.RequestDeduplicationStore;
import com.workflow.instance.CurrentNodeView;
import com.workflow.instance.StartWorkflowRequest;
import com.workflow.instance.WorkflowInstanceRepository;
import com.workflow.instance.WorkflowInstanceService;
import com.workflow.instance.WorkflowInstanceView;
import com.workflow.instance.WorkflowRecordView;
import com.workflow.runtime.applier.DefaultPlannedActionApplier;
import com.workflow.runtime.cache.L1ExecutionTokenCache;
import com.workflow.runtime.cache.NodeStateContainerManager;
import com.workflow.runtime.cache.PendingChangeStore;
import com.workflow.runtime.kernel.DefaultWorkflowKernel;
import com.workflow.runtime.model.ExecutionToken;
import com.workflow.runtime.node.ApprovalNodeExecutor;
import com.workflow.runtime.node.DefinitionScopedNodeExecutorRouter;
import com.workflow.runtime.node.EndNodeExecutor;
import com.workflow.runtime.node.NodeDefinitionProvider;
import com.workflow.runtime.node.NodeExecutionCommand;
import com.workflow.runtime.node.NodeExecutionResult;
import com.workflow.runtime.node.StartNodeExecutor;
import com.workflow.runtime.planner.ApprovalPlanner;
import com.workflow.runtime.planner.strategy.CountersignStrategy;
import com.workflow.runtime.state.NodeState;
import com.workflow.runtime.token.DefaultExecutionTokenManager;
import com.workflow.wal.FileWalRepository;
import com.workflow.wal.WalGroupCommitDispatcher;
import com.workflow.writebuffer.AsyncPipelineCommitter;
import com.workflow.writebuffer.StorageSink;
import com.workflow.writebuffer.WriteBuffer;
import jakarta.servlet.FilterChain;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 本地 L1/L2 对照基准：
 * 使用真实 WAL（4 channel / batch=200 / linger=5ms）与 Kernel/Service/Filter 代码，
 * 并显式模拟 0ms / 1ms(同机房) / 10ms(跨机房) DB 与 Redis 网络往返延迟，量化幂等改造的性能边界。
 */
@EnabledIfEnvironmentVariable(named = "WORKFLOW_RUN_LOCAL_WAL_BENCHMARK", matches = "true")
class IdempotencyDefenseBenchmarkTest {
    private static final int CONCURRENCY = 64;

    @Test
    /** 方法说明：对比开启/关闭 businessKey 与不同 DB/Redis RTT 下的发起吞吐和 SELECT 放大次数。 */
    void benchmarksStartPathWithAndWithoutBusinessKey() throws Exception {
        InMemoryProcessDefinitionRegistry registry = new InMemoryProcessDefinitionRegistry();
        registry.registerJson("""
                {
                  "processDefId": 9001,
                  "version": 1,
                  "startNodeKey": "start",
                  "nodes": [
                    {"key": "start", "type": "START", "edges": [{"target": "approve"}]},
                    {"key": "approve", "type": "APPROVAL", "strategy": "COUNTERSIGN",
                     "assignees": [0, 88], "edges": [{"target": "end"}]},
                    {"key": "end", "type": "END", "edges": []}
                  ]
                }
                """);
        CompiledDefinition compiled = registry.find(9001L, 1).orElseThrow();

        // 预热 200 次，消除 JIT 与类加载冷启动偏差
        runStartCase("warmup", 200, 0L, 0L, false, false, false, compiled, registry);

        runStartCase("A1-baseline(no-businessKey)", 3000, 0L, 0L, false, false, false, compiled, registry);
        runStartCase("A2-businessKey-0ms(localMem+noRedis)", 3000, 0L, 0L, true, false, false, compiled, registry);
        runStartCase("A3-businessKey-1ms(LAN-DB+Redis)", 1500, 1_000_000L, 1_000_000L, true, true, false, compiled, registry);
        runStartCase("A4-businessKey-10ms(Remote-DB+Redis)", 640, 10_000_000L, 10_000_000L, true, true, false, compiled, registry);
        runStartCase("A5-businessKey-cacheHit(10k-dup)", 10000, 10_000_000L, 10_000_000L, true, true, true, compiled, registry);
    }

    @Test
    /** 方法说明：对比请求指纹防抖过滤器在纯内存、拦截热键、以及 1ms/10ms Redis SET NX 下的开销。 */
    void benchmarksRequestDeduplicationFilterOverhead() throws Exception {
        ObjectMapper mapper = tools.jackson.databind.json.JsonMapper.builder().findAndAddModules().build();
        byte[] sampleBody = ("{\"processDefId\":9001,\"definitionVersion\":1,\"startedBy\":88,"
                + "\"variables\":{\"orderId\":\"ORD-2026-0001\",\"amount\":1280.5,\"dept\":\"ops\"}}")
                .getBytes(StandardCharsets.UTF_8);

        runDedupCase("B1-dedup-local-unique", 20000, 0L, false, sampleBody, mapper);
        runDedupCase("B2-dedup-local-dupReject(429)", 20000, 0L, true, sampleBody, mapper);
        runDedupCase("B3-dedup-redis-1ms(LAN)", 2000, 1_000_000L, false, sampleBody, mapper);
        runDedupCase("B4-dedup-redis-10ms(Remote)", 640, 10_000_000L, false, sampleBody, mapper);
    }

    @Test
    /** 方法说明：测量 ApprovalNodeExecutor 任务级 PENDING 校验与批内查重的纯 CPU 成本。 */
    void benchmarksApprovalTaskPendingGuardOverhead() {
        ExecutionGraphNode nodeDef = ExecutionGraphNode.approval(
                "approve", SignStrategyType.COUNTERSIGN, 1.0, 8, List.of(101L, 102L, 103L, 104L, 105L));
        ApprovalPlanner planner = new ApprovalPlanner(Map.of(SignStrategyType.COUNTERSIGN, new CountersignStrategy()));
        ApprovalNodeExecutor executor = new ApprovalNodeExecutor(
                planner, new DefaultPlannedActionApplier(), key -> nodeDef);

        for (int i = 0; i < 5_000; i++) {
            executeSingleApproval(executor, i);
        }
        int count = 50_000;
        long started = System.nanoTime();
        for (int i = 0; i < count; i++) {
            NodeExecutionResult res = executeSingleApproval(executor, i);
            assertEquals(1, res.changeSet().getTaskChanges().size());
        }
        long elapsedNanos = System.nanoTime() - started;
        double opsPerSec = count * 1_000_000_000.0 / elapsedNanos;
        double avgMicros = elapsedNanos / 1_000.0 / count;
        System.out.printf("approval-pending-guard count=%d elapsedMs=%.2f opsPerSecond=%.2f avgMicrosPerOp=%.2f%n",
                count, elapsedNanos / 1_000_000.0, opsPerSec, avgMicros);
        assertTrue(opsPerSec > 0);
    }

    /** 方法说明：构造含 5 个待办任务的节点状态并执行单次审批，用于测量任务级 PENDING 校验开销。 */
    private NodeExecutionResult executeSingleApproval(ApprovalNodeExecutor executor, int seq) {
        NodeState state = NodeState.freshInit(1000L + seq, 11L, "approve", 5);
        state.registerTask(201L);
        state.registerTask(202L);
        state.registerTask(203L);
        state.registerTask(204L);
        state.registerTask(205L);
        Command cmd = new Command();
        cmd.setTaskId(201L);
        cmd.setAction(ActionType.APPROVE);
        return executor.execute(new NodeExecutionCommand(
                ExecutionToken.root(9001L, "approve"), state, List.of(cmd), Map.of()));
    }

    /** 方法说明：按指定并发、DB/Redis RTT 与 businessKey 开关运行发起压测场景并输出延迟统计。 */
    private void runStartCase(String label,
                              int count,
                              long dbRttNanos,
                              long redisRttNanos,
                              boolean withBusinessKey,
                              boolean withRedis,
                              boolean duplicateHitOnly,
                              CompiledDefinition compiled,
                              InMemoryProcessDefinitionRegistry registry) throws Exception {
        Path walDir = Files.createTempDirectory("workflow-idem-bench-");
        ObjectMapper mapper = tools.jackson.databind.json.JsonMapper.builder().findAndAddModules().build();
        AtomicLong lsnGen = new AtomicLong(1L);
        FileWalRepository walRepo = new FileWalRepository(walDir, Constants.SHARD_COUNT, 4, mapper, lsnGen::incrementAndGet);
        WalGroupCommitDispatcher walDispatcher = WalGroupCommitDispatcher.inMemory(
                walRepo, 4, 200, Duration.ofMillis(5));
        PendingChangeStore pendingStore = new PendingChangeStore();
        WriteBuffer writeBuffer = new WriteBuffer(new NoOpSink(), 200, 2000, pendingStore, null, 50, 60_000);
        AsyncPipelineCommitter committer = new AsyncPipelineCommitter(walDispatcher, writeBuffer, lsnGen::incrementAndGet);

        CountingWorkflowInstanceRepository instanceRepo = new CountingWorkflowInstanceRepository(dbRttNanos);
        CountingIdempotencyStore idemStore = withRedis ? new CountingIdempotencyStore(redisRttNanos) : null;

        NodeDefinitionProvider provider = k -> compiled.graph().node(k).orElseThrow();
        ApprovalNodeExecutor approvalExec = new ApprovalNodeExecutor(
                new ApprovalPlanner(Map.of(SignStrategyType.COUNTERSIGN, new CountersignStrategy())),
                new DefaultPlannedActionApplier(), provider, new AtomicLong(5_000_000L)::incrementAndGet);
        StartNodeExecutor startExec = new StartNodeExecutor(provider);
        EndNodeExecutor endExec = new EndNodeExecutor();
        DefinitionScopedNodeExecutorRouter router = new DefinitionScopedNodeExecutorRouter(
                approvalExec, startExec, endExec, approvalExec);
        DefaultWorkflowKernel kernel = new DefaultWorkflowKernel(
                endExec, cmd -> router, new DefaultExecutionTokenManager(new AtomicLong(9_000_000L)::incrementAndGet), compiled);

        WorkflowInstanceService service = new WorkflowInstanceService(
                instanceRepo,
                new AtomicLong(1_000_000L)::incrementAndGet,
                new AtomicLong(3_000_000L)::incrementAndGet,
                registry,
                TestDoubles.executionTokenRepository(),
                kernel,
                walDispatcher,
                writeBuffer,
                pendingStore,
                null,
                null,
                new L1ExecutionTokenCache(50_000));
        service.setDurableCommitter(committer);
        service.setBypassWorkerForAsyncStart(true);
        service.setNodeStateContainerManager(new NodeStateContainerManager(50_000));
        if (idemStore != null) {
            service.setIdempotencyStore(idemStore);
        }

        if (duplicateHitOnly) {
            for (int i = 0; i < 64; i++) {
                service.start(new StartWorkflowRequest(9001L, 1, 88L, Map.of("seed", i), "DUP-SEED-" + i));
            }
            instanceRepo.dbFindByBusinessKeyCalls.set(0);
            if (idemStore != null) {
                idemStore.getOrCreateCalls.set(0);
            }
        }

        ExecutorService pool = Executors.newFixedThreadPool(CONCURRENCY);
        long[] latenciesNanos = new long[count];
        AtomicInteger next = new AtomicInteger(0);
        CountDownLatch ready = new CountDownLatch(CONCURRENCY);
        CountDownLatch go = new CountDownLatch(1);
        try {
            List<CompletableFuture<Void>> workers = new ArrayList<>(CONCURRENCY);
            for (int w = 0; w < CONCURRENCY; w++) {
                workers.add(CompletableFuture.runAsync(() -> {
                    ready.countDown();
                    try {
                        go.await();
                    } catch (InterruptedException ignored) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                    while (true) {
                        int idx = next.getAndIncrement();
                        if (idx >= count) {
                            return;
                        }
                        String bizKey = !withBusinessKey
                                ? null
                                : (duplicateHitOnly ? "DUP-SEED-" + (idx % 64) : label + "-" + idx);
                        StartWorkflowRequest req = new StartWorkflowRequest(
                                9001L, 1, 88L, Map.of("seq", idx), bizKey);
                        long t0 = System.nanoTime();
                        WorkflowInstanceView view = service.start(req);
                        latenciesNanos[idx] = System.nanoTime() - t0;
                        assertTrue(view.instanceId() > 0);
                    }
                }, pool));
            }
            ready.await();
            long wallStart = System.nanoTime();
            go.countDown();
            CompletableFuture.allOf(workers.toArray(CompletableFuture[]::new)).join();
            long wallNanos = System.nanoTime() - wallStart;

            if (!"warmup".equals(label)) {
                printLatencyStats("start-path", label, count, wallNanos, latenciesNanos,
                        instanceRepo.dbFindByBusinessKeyCalls.get(),
                        idemStore == null ? 0L : idemStore.getOrCreateCalls.get());
            }
        } finally {
            pool.shutdownNow();
            writeBuffer.close();
            walDispatcher.shutdown();
            walRepo.close();
            deleteDirectory(walDir);
        }
    }

    /** 方法说明：按指定并发与 Redis RTT 运行请求指纹防抖过滤器压测场景并输出延迟统计。 */
    private void runDedupCase(String label,
                              int count,
                              long redisRttNanos,
                              boolean forceSamePayload,
                              byte[] sampleBody,
                              ObjectMapper mapper) throws Exception {
        InMemoryRequestDeduplicationStore local =
                new InMemoryRequestDeduplicationStore(100_000, Duration.ofSeconds(10));
        RequestDeduplicationStore store = redisRttNanos <= 0L ? local : (fingerprint, window) -> {
            if (!local.tryAcquire(fingerprint, window)) {
                return false;
            }
            LockSupport.parkNanos(redisRttNanos);
            return true;
        };
        RequestDeduplicationFilter filter = new RequestDeduplicationFilter(store, Duration.ofSeconds(2), mapper);
        FilterChain noOpChain = (req, res) -> { };

        if (forceSamePayload) {
            MockHttpServletRequest seedReq = buildRequest(sampleBody, "req-seed", null);
            filter.doFilter(seedReq, new MockHttpServletResponse(), noOpChain);
        }

        ExecutorService pool = Executors.newFixedThreadPool(CONCURRENCY);
        long[] latenciesNanos = new long[count];
        AtomicInteger next = new AtomicInteger(0);
        AtomicInteger blocked = new AtomicInteger(0);
        CountDownLatch ready = new CountDownLatch(CONCURRENCY);
        CountDownLatch go = new CountDownLatch(1);
        try {
            List<CompletableFuture<Void>> workers = new ArrayList<>(CONCURRENCY);
            for (int w = 0; w < CONCURRENCY; w++) {
                workers.add(CompletableFuture.runAsync(() -> {
                    ready.countDown();
                    try {
                        go.await();
                    } catch (InterruptedException ignored) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                    while (true) {
                        int idx = next.getAndIncrement();
                        if (idx >= count) {
                            return;
                        }
                        byte[] body = forceSamePayload
                                ? sampleBody
                                : ("{\"processDefId\":9001,\"definitionVersion\":1,\"startedBy\":88,\"seq\":" + idx + "}")
                                .getBytes(StandardCharsets.UTF_8);
                        MockHttpServletRequest req = buildRequest(body, "req-" + idx, forceSamePayload ? null : "biz-" + idx);
                        MockHttpServletResponse res = new MockHttpServletResponse();
                        long t0 = System.nanoTime();
                        try {
                            filter.doFilter(req, res, noOpChain);
                        } catch (Exception error) {
                            throw new RuntimeException(error);
                        }
                        latenciesNanos[idx] = System.nanoTime() - t0;
                        if (res.getStatus() == 429) {
                            blocked.incrementAndGet();
                        }
                    }
                }, pool));
            }
            ready.await();
            long wallStart = System.nanoTime();
            go.countDown();
            CompletableFuture.allOf(workers.toArray(CompletableFuture[]::new)).join();
            long wallNanos = System.nanoTime() - wallStart;

            if (forceSamePayload) {
                assertEquals(count, blocked.get());
            } else {
                assertEquals(0, blocked.get());
            }
            printLatencyStats("dedup-filter", label, count, wallNanos, latenciesNanos, 0L, 0L);
        } finally {
            pool.shutdownNow();
        }
    }

    /** 方法说明：构造带鉴权、链路与可选幂等序头的 Mock HTTP 请求。 */
    private MockHttpServletRequest buildRequest(byte[] body, String traceId, String tenantHeader) {
        MockHttpServletRequest req = new MockHttpServletRequest("POST", "/api/v1/instances/start");
        req.setContentType("application/json");
        req.addHeader("Authorization", "Bearer bench-token");
        req.addHeader("X-Request-Id", traceId);
        if (tenantHeader != null) {
            req.addHeader("X-Idem-Seq", tenantHeader);
        }
        req.setContent(body);
        return req;
    }

    /** 方法说明：计算并打印 TPS、P50/P95/P99 延迟及 DB/Redis 调用次数。 */
    private void printLatencyStats(String group, String label, int count, long wallNanos,
                                   long[] latenciesNanos, long dbCalls, long redisCalls) {
        List<Long> sorted = new ArrayList<>(latenciesNanos.length);
        for (long v : latenciesNanos) {
            sorted.add(v);
        }
        sorted.sort(Comparator.naturalOrder());
        double tps = count * 1_000_000_000.0 / wallNanos;
        System.out.printf("%s[%s] count=%d concurrency=%d elapsedMs=%.2f tps=%.2f "
                        + "p50Ms=%.2f p95Ms=%.2f p99Ms=%.2f dbCalls=%d redisCalls=%d%n",
                group, label, count, CONCURRENCY, wallNanos / 1_000_000.0, tps,
                pctMs(sorted, 0.50), pctMs(sorted, 0.95), pctMs(sorted, 0.99), dbCalls, redisCalls);
    }

    /** 方法说明：对有序纳秒延迟列表计算指定分位值并转换为毫秒。 */
    private static double pctMs(List<Long> sorted, double q) {
        int idx = Math.min(sorted.size() - 1, Math.max(0, (int) Math.ceil(q * sorted.size()) - 1));
        return sorted.get(idx) / 1_000_000.0;
    }

    /** 方法说明：递归删除基准临时目录，忽略删除异常。 */
    private static void deleteDirectory(Path dir) throws Exception {
        if (!Files.exists(dir)) {
            return;
        }
        try (var stream = Files.walk(dir)) {
            stream.sorted(Comparator.reverseOrder()).forEach(path -> {
                try {
                    Files.deleteIfExists(path);
                } catch (Exception ignored) {
                }
            });
        }
    }

    private static final class NoOpSink implements StorageSink {
        /** 方法说明：空写存储替身，避免压测期间引入数据库 IO。 */
        @Override public void write(int shardKey, List<ChangeSet> batch) { }
        /** 方法说明：空死信处理替身。 */
        @Override public void moveToDeadLetter(ChangeSet changeSet, String errorDetail) { }
        /** 方法说明：返回检查点占位值 0。 */
        @Override public long lastCheckpoint(int shardKey) { return 0L; }
    }

    private static final class CountingWorkflowInstanceRepository implements WorkflowInstanceRepository {
        private final long rttNanos;
        private final Map<Long, WorkflowInstanceView> byId = new ConcurrentHashMap<>();
        private final Map<String, WorkflowInstanceView> byBusinessKey = new ConcurrentHashMap<>();
        final AtomicLong dbFindByBusinessKeyCalls = new AtomicLong();

        /** 方法说明：构造带可配置模拟数据库 RTT 的实例仓库替身。 */
        CountingWorkflowInstanceRepository(long rttNanos) {
            this.rttNanos = rttNanos;
        }

        /** 方法说明：保存实例并按 businessKey 建立内存索引。 */
        @Override
        public void saveInstance(WorkflowInstanceView instance) {
            byId.put(instance.instanceId(), instance);
            if (instance.businessKey() != null) {
                byBusinessKey.putIfAbsent(instance.businessKey(), instance);
            }
        }

        /** 方法说明：保存当前节点的空实现，压测不关注节点视图。 */
        @Override public void saveCurrentNode(CurrentNodeView currentNode) { }
        @Override public void appendRecord(WorkflowRecordView record) { }
        /** 方法说明：按实例 ID 返回内存中的实例视图。 */
        @Override public Optional<WorkflowInstanceView> findById(Long instanceId) {
            return Optional.ofNullable(byId.get(instanceId));
        }

        /** 方法说明：按 businessKey 查询实例并记录调用次数、模拟数据库 RTT。 */
        @Override
        public Optional<WorkflowInstanceView> findByBusinessKey(String businessKey) {
            dbFindByBusinessKeyCalls.incrementAndGet();
            if (rttNanos > 0L) {
                LockSupport.parkNanos(rttNanos);
            }
            return Optional.ofNullable(byBusinessKey.get(businessKey));
        }

        /** 方法说明：返回当前节点的空列表替身。 */
        @Override public List<CurrentNodeView> findCurrentNodes(Long instanceId) { return List.of(); }
        /** 方法说明：返回流转记录的空列表替身。 */
        @Override public List<WorkflowRecordView> findRecords(Long instanceId) { return List.of(); }
    }

    private static final class CountingIdempotencyStore implements IdempotencyStore {
        private final long rttNanos;
        private final Map<String, IdempotencyRecord> records = new ConcurrentHashMap<>();
        final AtomicLong getOrCreateCalls = new AtomicLong();

        /** 方法说明：构造带可配置模拟 Redis RTT 的幂等存储替身。 */
        CountingIdempotencyStore(long rttNanos) {
            this.rttNanos = rttNanos;
        }

        /** 方法说明：按 commandId 查询已缓存的幂等记录。 */
        @Override
        public Optional<IdempotencyRecord> get(String commandId) {
            return Optional.ofNullable(records.get(commandId));
        }

        /** 方法说明：记录调用次数、模拟 Redis RTT 并原子写入 PROCESSING 记录。 */
        @Override
        public Optional<IdempotencyRecord> getOrCreateProcessing(String commandId, String payloadHash, Duration ttl) {
            getOrCreateCalls.incrementAndGet();
            if (rttNanos > 0L) {
                LockSupport.parkNanos(rttNanos);
            }
            IdempotencyRecord existing = records.putIfAbsent(
                    commandId, new IdempotencyRecord(payloadHash, IdempotencyStatus.PROCESSING, null));
            return Optional.ofNullable(existing);
        }

        /** 方法说明：尝试写入 PROCESSING 记录，已存在时返回 false。 */
        @Override
        public boolean putProcessingIfAbsent(String commandId, String payloadHash, Duration ttl) {
            return records.putIfAbsent(
                    commandId, new IdempotencyRecord(payloadHash, IdempotencyStatus.PROCESSING, null)) == null;
        }

        /** 方法说明：将幂等记录标记为成功并缓存响应。 */
        @Override
        public void markSucceeded(String commandId, String payloadHash, ApiResponse<?> response, Duration ttl) {
            // 对齐 LocalFirstIdempotencyStore：本地立即写，Redis 走后台异步队列，不阻塞热路径
            records.put(commandId, new IdempotencyRecord(payloadHash, IdempotencyStatus.SUCCEEDED, response));
        }

        /** 方法说明：将幂等记录标记为失败并缓存响应。 */
        @Override
        public void markFailed(String commandId, String payloadHash, ApiResponse<?> response, Duration ttl) {
            records.put(commandId, new IdempotencyRecord(payloadHash, IdempotencyStatus.FAILED, response));
        }

        /** 方法说明：删除指定 commandId 的幂等记录。 */
        @Override
        public void delete(String commandId) {
            records.remove(commandId);
        }
    }
}
