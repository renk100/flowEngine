/** 模块说明：隔离比较 ASYNC 新实例启动的 Worker 调度路径与直接请求路径。 */
package com.workflow.instance;

import com.workflow.TestDoubles;
import com.workflow.changeset.ChangeSet;
import com.workflow.definition.registry.InMemoryProcessDefinitionRegistry;
import com.workflow.definition.registry.ProcessDefinitionRegistry;
import com.workflow.runtime.kernel.WorkflowKernel;
import com.workflow.runtime.kernel.KernelResult;
import com.workflow.runtime.metrics.EngineMetrics;
import com.workflow.runtime.model.ExecutionToken;
import com.workflow.runtime.ownership.ModuloShardOwnership;
import com.workflow.runtime.worker.SerialShardExecutor;
import com.workflow.wal.WalEntry;
import com.workflow.wal.WalGroupCommitDispatcher;
import com.workflow.wal.WalRepository;
import com.workflow.writebuffer.AsyncPipelineCommitter;
import com.workflow.writebuffer.StorageSink;
import com.workflow.writebuffer.WriteBuffer;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * 只隔离入口调度成本，不代表 HTTP、真实文件 fsync 或真实 MySQL 容量。
 * 测试使用真实启动服务的 ChangeSet 组装路径、WAL Group Commit 和有界 WriteBuffer，
 * 但 Sink 为内存空实现，便于判断 Worker 入队/Future 等待本身是否值得移除。
 */
class WorkflowInstanceStartPathBenchmarkTest {

    @Test
    /** 方法说明：比较相同 ASYNC 业务路径下保留 Worker 与绕过 Worker 的吞吐。 */
    void comparesAsyncStartWorkerAndDirectRequestPaths() throws Exception {
        int total = Integer.getInteger("workflow.benchmark.total", 2_000);
        int concurrency = Integer.getInteger("workflow.benchmark.concurrency", 64);

        Result worker = runCase(total, concurrency, false);
        Result direct = runCase(total, concurrency, true);

        System.out.printf("async-start-path total=%d concurrency=%d workerTps=%.2f directTps=%.2f "
                        + "workerMs=%.2f directMs=%.2f speedup=%.2fx%n",
                total, concurrency, worker.throughput(), direct.throughput(),
                worker.elapsedNanos() / 1_000_000.0, direct.elapsedNanos() / 1_000_000.0,
                direct.throughput() / Math.max(0.001, worker.throughput()));
        assertEquals(total, worker.completed());
        assertEquals(total, direct.completed());
    }

    /** 方法说明：运行一个同载荷入口 A/B，确保每个调用都完成 WAL durable ACK。 */
    private static Result runCase(int total, int concurrency, boolean bypassWorker) throws Exception {
        ProcessDefinitionRegistry registry = new InMemoryProcessDefinitionRegistry();
        registry.registerJson("""
                {"processDefId":1,"version":1,"startNodeKey":"approve",
                 "nodes":[{"key":"approve","type":"APPROVAL","strategy":"COUNTERSIGN","edges":[{"target":"end"}]},
                  {"key":"end","type":"END","edges":[]}]}
                """);

        EngineMetrics metrics = new EngineMetrics();
        SerialShardExecutor workers = new SerialShardExecutor(
                new ModuloShardOwnership(4096, 0, 1), 16, 8_000, metrics);
        WalGroupCommitDispatcher wal = WalGroupCommitDispatcher.inMemory(
                new BenchmarkWalRepository(), 1, 200, Duration.ofMillis(2), metrics);
        WriteBuffer buffer = new WriteBuffer(new NoopStorageSink(), 200, 2_000,
                null, metrics, 50, 60_000);
        AsyncPipelineCommitter committer = new AsyncPipelineCommitter(wal, buffer, new AtomicLong()::incrementAndGet,
                metrics);
        WorkflowInstanceService service = new WorkflowInstanceService(
                TestDoubles.workflowInstanceRepository(),
                new AtomicLong(10_000L)::incrementAndGet,
                new AtomicLong(20_000L)::incrementAndGet,
                registry,
                TestDoubles.executionTokenRepository(),
                benchmarkKernel(), wal, buffer, null, workers, null, null);
        service.setDurableCommitter(committer);
        service.setBypassWorkerForAsyncStart(bypassWorker);

        ExecutorService callers = Executors.newFixedThreadPool(concurrency);
        try {
            for (int i = 0; i < Math.min(200, total); i++) {
                service.start(new StartWorkflowRequest(1L, 1, 0L, Map.of("sequence", i)));
            }
            long started = System.nanoTime();
            List<Future<WorkflowInstanceView>> futures = new java.util.ArrayList<>(total);
            for (int i = 0; i < total; i++) {
                int sequence = i;
                futures.add(callers.submit(() -> service.start(
                        new StartWorkflowRequest(1L, 1, 0L, Map.of("sequence", sequence)))));
            }
            for (Future<WorkflowInstanceView> future : futures) {
                future.get();
            }
            long elapsed = System.nanoTime() - started;
            return new Result(total, elapsed, total * 1_000_000_000.0 / elapsed);
        } finally {
            callers.shutdownNow();
            committer.close();
            buffer.close();
            wal.shutdown();
            workers.close();
        }
    }

    /** 方法说明：构造最小 Kernel 结果，保留服务真实 ChangeSet 组装和持久化等待路径。 */
    private static WorkflowKernel benchmarkKernel() {
        return command -> new KernelResult(
                ExecutionToken.root(command.token().tokenId(), "approve", 1L, 1),
                new ChangeSet(), List.of());
    }

    /** 方法说明：压测结果快照：完成实例数、耗时纳秒与吞吐。 */
    private record Result(int completed, long elapsedNanos, double throughput) {
    }

    private static final class BenchmarkWalRepository implements WalRepository {
        private final AtomicLong lsn = new AtomicLong();

        /** 方法说明：为每个 ChangeSet 生成递增 LSN 并返回，模拟 WAL 批量追加。 */
        @Override
        public List<Long> appendBatch(int shardKey, List<ChangeSet> batch) {
            return batch.stream().map(ignored -> lsn.incrementAndGet()).toList();
        }

        /** 方法说明：返回未刷盘 WAL 记录的空列表替身。 */
        @Override
        public List<WalEntry> selectUnflushedSinceLsn(int shardKey, long sinceLsn) {
            return List.of();
        }
    }

    private static final class NoopStorageSink implements StorageSink {
        /** 方法说明：入口 A/B 只测 Worker/WAL 调度成本，存储写入为空实现。 */
        @Override
        public void write(int shardKey, List<ChangeSet> batch) {
            // 入口 A/B 只测 Worker/WAL 调度成本，不引入数据库等待。
        }

        /** 方法说明：基准不应产生死信，调用即抛出断言错误。 */
        @Override
        public void moveToDeadLetter(ChangeSet changeSet, String errorDetail) {
            throw new AssertionError("benchmark must not dead-letter data");
        }

        /** 方法说明：返回分片检查点占位值 0。 */
        @Override
        public long lastCheckpoint(int shardKey) {
            return 0L;
        }
    }
}
