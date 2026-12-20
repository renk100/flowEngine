/** 模块说明：只测本地文件 WAL 的 append、序列化、顺序写和 force，不经过 HTTP/Worker/Kernel/MySQL。 */
package com.workflow.acceptance;

import com.workflow.changeset.ChangeSet;
import com.workflow.wal.FileWalRepository;
import com.workflow.wal.WalEntry;
import com.workflow.wal.WalGroupCommitDispatcher;
import com.workflow.runtime.metrics.EngineMetrics;
import tools.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 本地 WAL 微基准默认关闭，显式开启后只报告 WAL 本身的批量持久化能力。
 * 该结果不能与 MySQL pending_change 批量吞吐直接等同，必须单独看待。
 */
@EnabledIfEnvironmentVariable(named = "WORKFLOW_RUN_LOCAL_WAL_BENCHMARK", matches = "true")
class LocalFileWalBenchmarkTest {
    @Test
    /**
     * 方法说明：测量统一真实启动 ChangeSet 在固定批次下的本地 WAL 组件能力。
     * 该结果只回答“同样的 payload、同样的固定批次直接 append+force 有多快”。
     */
    void measuresLocalFileWalDurableThroughput() throws Exception {
        Path directory = Files.createTempDirectory("workflow-local-wal-benchmark-");
        ObjectMapper objectMapper = tools.jackson.databind.json.JsonMapper.builder().findAndAddModules().build();
        AtomicLong lsn = new AtomicLong(1_000_000L);
        FileWalRepository repository = new FileWalRepository(
                directory, 4096, walChannels(), objectMapper, lsn::incrementAndGet);
        int total = total();
        int batchSize = walBatchSize();
        List<ChangeSet> changes = ApplicationBenchmarkWorkload.create(
                total, 10_000_000_000L, "benchmark-local-component");
        List<Long> batchLatenciesNanos = new ArrayList<>();
        try {
            long started = System.nanoTime();
            for (int offset = 0; offset < changes.size(); offset += batchSize) {
                List<ChangeSet> batch = new ArrayList<>(changes.subList(
                        offset, Math.min(changes.size(), offset + batchSize)));
                long batchStarted = System.nanoTime();
                repository.appendBatch(offset % walChannels(), batch);
                batchLatenciesNanos.add(System.nanoTime() - batchStarted);
            }
            long elapsedNanos = System.nanoTime() - started;
            batchLatenciesNanos.sort(Long::compareTo);
            System.out.printf("local-file-wal-component benchmark count=%d configuredBatchSize=%d channels=%d "
                            + "avgPayloadBytes=%.2f workUnitsPerChangeSet=%d elapsedMs=%.2f "
                            + "throughputPerSecond=%.2f batchP50Ms=%.2f batchP95Ms=%.2f batchP99Ms=%.2f%n",
                    total, batchSize, walChannels(),
                    ApplicationBenchmarkWorkload.averageSerializedBytes(objectMapper, changes),
                    ApplicationBenchmarkWorkload.estimatedWorkUnits(), elapsedNanos / 1_000_000.0,
                    total * 1_000_000_000.0 / elapsedNanos,
                    percentileMs(batchLatenciesNanos, 0.50),
                    percentileMs(batchLatenciesNanos, 0.95),
                    percentileMs(batchLatenciesNanos, 0.99));
        } finally {
            repository.close();
            deleteDirectory(directory);
        }
    }

    @Test
    /**
     * 方法说明：测量与应用使用相同 channel、batch、linger、并发和 ChangeSet 载荷的 WAL Group Commit。
     * 这是可与 HTTP 应用 WAL 阶段直接比较的 WAL-only 对照组，不再使用旧的 32/50/5 配置。
     */
    void measuresWalDispatcherPathWithoutApplicationFlow() throws Exception {
        Path directory = Files.createTempDirectory("workflow-local-wal-dispatcher-benchmark-");
        ObjectMapper objectMapper = tools.jackson.databind.json.JsonMapper.builder().findAndAddModules().build();
        FileWalRepository delegate = new FileWalRepository(
                directory, 4096, walChannels(), objectMapper,
                new java.util.concurrent.atomic.AtomicLong(2_000_000L)::incrementAndGet);
        RecordingWalRepository repository = new RecordingWalRepository(delegate);
        EngineMetrics metrics = new EngineMetrics();
        WalGroupCommitDispatcher dispatcher = WalGroupCommitDispatcher.inMemory(
                repository, walChannels(), walBatchSize(), Duration.ofMillis(walLingerMs()), metrics);
        ExecutorService callers = Executors.newFixedThreadPool(callerConcurrency());
        List<ChangeSet> changes = ApplicationBenchmarkWorkload.create(
                total(), 20_000_000_000L, "benchmark-application-wal");
        try {
            long started = System.nanoTime();
            List<CompletableFuture<Void>> submissions = changes.stream()
                    .map(changeSet -> CompletableFuture.runAsync(
                            () -> dispatcher.submit(changeSet).join(), callers))
                    .toList();
            CompletableFuture.allOf(submissions.toArray(CompletableFuture[]::new)).join();
            long elapsedNanos = System.nanoTime() - started;
            List<Integer> batches = repository.batchSizes;
            EngineMetrics.Snapshot snapshot = metrics.snapshot();
            System.out.printf("local-wal-application-path benchmark count=%d configuredBatchSize=%d "
                            + "actualBatches=%d actualBatchP50=%d actualBatchP95=%d actualBatchMax=%d "
                            + "channels=%d callerConcurrency=%d lingerMs=%d avgPayloadBytes=%.2f "
                            + "elapsedMs=%.2f throughputPerSecond=%.2f "
                            + "queueWaitP50/P95/P99Ms=%.3f/%.3f/%.3f "
                            + "batchFormationP50/P95/P99Ms=%.3f/%.3f/%.3f "
                            + "appendP50/P95/P99Ms=%.3f/%.3f/%.3f%n",
                    changes.size(), walBatchSize(), batches.size(), percentileInt(batches, 0.50),
                    percentileInt(batches, 0.95), batches.stream().mapToInt(Integer::intValue).max().orElse(0),
                    walChannels(), callerConcurrency(), walLingerMs(),
                    ApplicationBenchmarkWorkload.averageSerializedBytes(objectMapper, changes),
                    elapsedNanos / 1_000_000.0,
                    changes.size() * 1_000_000_000.0 / elapsedNanos,
                    percentileMs(snapshot.walQueueWait(), 0.50), percentileMs(snapshot.walQueueWait(), 0.95),
                    percentileMs(snapshot.walQueueWait(), 0.99), percentileMs(snapshot.walBatchFormation(), 0.50),
                    percentileMs(snapshot.walBatchFormation(), 0.95), percentileMs(snapshot.walBatchFormation(), 0.99),
                    percentileMs(snapshot.walAppendLatency(), 0.50), percentileMs(snapshot.walAppendLatency(), 0.95),
                    percentileMs(snapshot.walAppendLatency(), 0.99));
        } finally {
            callers.shutdownNow();
            dispatcher.shutdown();
            repository.close();
            deleteDirectory(directory);
        }
    }

    @Test
    /**
     * 方法说明：长时（默认 130 秒）Group Commit 稳定性压测 + 重启恢复一致性校验：
     * 1) 持续写入（分批生成释放内存，64 caller 一次一单），验证吞吐稳定、队列无满、无失败；
     * 2) 结束后关闭并重新打开同一 WAL 目录，恢复扫描逐条读取，校验记录数等于提交数、
     *    每个分片内 LSN 严格递增、CRC 全部通过（读取出错即失败）。
     * 该测试回答"合并写入/批次封口改造在长时运行下的安全性与一致性"。
     */
    void measuresLongRunningGroupCommitStabilityAndRecovery() throws Exception {
        Path directory = Files.createTempDirectory("workflow-long-wal-");
        ObjectMapper objectMapper = tools.jackson.databind.json.JsonMapper.builder().findAndAddModules().build();
        AtomicLong lsn = new AtomicLong(100_000_000L);
        FileWalRepository repository = new FileWalRepository(
                directory, 4096, walChannels(), objectMapper, lsn::incrementAndGet);
        EngineMetrics metrics = new EngineMetrics();
        WalGroupCommitDispatcher dispatcher = WalGroupCommitDispatcher.inMemory(
                repository, walChannels(), walBatchSize(), Duration.ofMillis(walLingerMs()), metrics);
        int callers = callerConcurrency();
        long targetMillis = longRunningSeconds() * 1000L;
        long roundSize = 10_000L;
        ExecutorService pool = Executors.newFixedThreadPool(callers);
        long submitted = 0L;
        long started = System.nanoTime();
        try {
            long roundBase = 80_000_000_000L;
            while ((System.nanoTime() - started) / 1_000_000 < targetMillis) {
                List<ChangeSet> changes = ApplicationBenchmarkWorkload.create(
                        (int) roundSize, roundBase, "long-wal-" + roundBase);
                roundBase += 100_000_000L;
                List<CompletableFuture<Long>> futures = new ArrayList<>(changes.size());
                for (ChangeSet changeSet : changes) {
                    futures.add(CompletableFuture.supplyAsync(
                            () -> dispatcher.submit(changeSet).join(), pool));
                }
                for (CompletableFuture<Long> future : futures) {
                    future.join();
                }
                submitted += changes.size();
                changes.clear();
                if (metrics.snapshot().walFailures() > 0) {
                    throw new AssertionError("WAL failures detected during long run");
                }
            }
        } finally {
            dispatcher.shutdown();
            pool.shutdownNow();
            repository.close();
        }
        long elapsedNanos = System.nanoTime() - started;
        long walBytes = 0L;
        for (int segment = 0; segment < walChannels(); segment++) {
            Path path = walChannels() == 1 ? directory.resolve("wal.log")
                    : directory.resolve("wal-" + segment + ".log");
            if (Files.exists(path)) {
                walBytes += Files.size(path);
            }
        }
        // 重启恢复：重新打开同一目录，loadIndex 触发恢复扫描（含坏尾截断），逐条校验
        AtomicLong newLsn = new AtomicLong(200_000_000L);
        FileWalRepository reopened = new FileWalRepository(
                directory, 4096, walChannels(), objectMapper, newLsn::incrementAndGet);
        try {
            List<Integer> shards = reopened.selectUnflushedShardKeys();
            long recovered = 0L;
            long minLsn = Long.MAX_VALUE;
            long maxLsn = 0L;
            boolean shardMonotonic = true;
            for (int shard : shards) {
                long previous = 0L;
                for (WalEntry entry : reopened.selectUnflushedSinceLsn(shard, 0L)) {
                    recovered++;
                    minLsn = Math.min(minLsn, entry.lsn());
                    maxLsn = Math.max(maxLsn, entry.lsn());
                    if (entry.lsn() <= previous) {
                        shardMonotonic = false;
                    }
                    previous = entry.lsn();
                }
            }
            EngineMetrics.Snapshot snapshot = metrics.snapshot();
            System.out.printf("long-wal-stability count=%d elapsedMs=%.2f throughputPerSecond=%.2f "
                            + "recovered=%d minLsn=%d maxLsn=%d shardMonotonic=%s walBytes=%d "
                            + "commits=%d entries=%d failures=%d maxBatch=%d%n",
                    submitted, elapsedNanos / 1_000_000.0, submitted * 1_000_000_000.0 / elapsedNanos,
                    recovered, minLsn, maxLsn, shardMonotonic, walBytes,
                    snapshot.walCommits(), snapshot.walEntries(), snapshot.walFailures(),
                    snapshot.walMaxBatchSize());
            if (recovered != submitted) {
                throw new AssertionError("WAL recovery lost records submitted=" + submitted
                        + " recovered=" + recovered);
            }
            if (!shardMonotonic) {
                throw new AssertionError("WAL LSN not monotonic within shard after recovery");
            }
            if (snapshot.walFailures() > 0) {
                throw new AssertionError("WAL failures detected failures=" + snapshot.walFailures());
            }
        } finally {
            reopened.close();
        }
    }

    /** 方法说明：长时压测时长（秒），默认 130，可被环境变量覆盖。 */
    private static long longRunningSeconds() {
        return Long.parseLong(System.getenv().getOrDefault(
                "WORKFLOW_BENCHMARK_LONG_RUNNING_SECONDS", "130"));
    }

    @Test
    /**
     * 方法说明：先记录应用 Group Commit 实际形成的批次大小，再用同一批次形状回放
     * 直接 FileWalRepository，消除“配置 batch 相同但实际 batch 不同”的比较偏差。
     */
    void replaysApplicationBatchShapeAgainstDirectWal() throws Exception {
        int total = total();
        List<ChangeSet> applicationChanges = ApplicationBenchmarkWorkload.create(
                total, 30_000_000_000L, "benchmark-wal-shape-application");
        Path applicationDirectory = Files.createTempDirectory("workflow-wal-shape-application-");
        ObjectMapper objectMapper = tools.jackson.databind.json.JsonMapper.builder().findAndAddModules().build();
        RecordingWalRepository recordingRepository = new RecordingWalRepository(new FileWalRepository(
                applicationDirectory, 4096, walChannels(), objectMapper,
                new AtomicLong(3_000_000L)::incrementAndGet));
        EngineMetrics metrics = new EngineMetrics();
        WalGroupCommitDispatcher dispatcher = WalGroupCommitDispatcher.inMemory(
                recordingRepository, walChannels(), walBatchSize(), Duration.ofMillis(walLingerMs()), metrics);
        ExecutorService callers = Executors.newFixedThreadPool(callerConcurrency());
        long applicationStarted = System.nanoTime();
        try {
            List<CompletableFuture<Void>> submissions = applicationChanges.stream()
                    .map(changeSet -> CompletableFuture.runAsync(
                            () -> dispatcher.submit(changeSet).join(), callers))
                    .toList();
            CompletableFuture.allOf(submissions.toArray(CompletableFuture[]::new)).join();
            long applicationElapsed = System.nanoTime() - applicationStarted;
            EngineMetrics.Snapshot snapshot = metrics.snapshot();
            List<Integer> observedBatches = new ArrayList<>(recordingRepository.batchSizes);
            int observedRecords = observedBatches.stream().mapToInt(Integer::intValue).sum();
            if (observedRecords != total || observedBatches.isEmpty()) {
                throw new AssertionError("application WAL batch recorder lost records total="
                        + observedRecords + " expected=" + total);
            }

            Path directDirectory = Files.createTempDirectory("workflow-wal-shape-direct-");
            FileWalRepository directRepository = new FileWalRepository(
                    directDirectory, 4096, walChannels(), objectMapper,
                    new AtomicLong(4_000_000L)::incrementAndGet);
            List<ChangeSet> directChanges = ApplicationBenchmarkWorkload.create(
                    total, 40_000_000_000L, "benchmark-wal-shape-direct");
            long directStarted = System.nanoTime();
            int offset = 0;
            try {
                for (int batchSize : observedBatches) {
                    List<ChangeSet> batch = new ArrayList<>(directChanges.subList(offset, offset + batchSize));
                    directRepository.appendBatch(offset % walChannels(), batch);
                    offset += batchSize;
                }
            } finally {
                directRepository.close();
                deleteDirectory(directDirectory);
            }
            long directElapsed = System.nanoTime() - directStarted;
            System.out.printf("local-wal-matched-shape benchmark count=%d observedBatches=%d "
                            + "batchP50=%d batchP95=%d batchMax=%d channels=%d callerConcurrency=%d lingerMs=%d "
                            + "avgPayloadBytes=%.2f applicationElapsedMs=%.2f applicationThroughputPerSecond=%.2f "
                            + "directReplayElapsedMs=%.2f directReplayThroughputPerSecond=%.2f "
                            + "queueWaitP50/P95/P99Ms=%.3f/%.3f/%.3f "
                            + "batchFormationP50/P95/P99Ms=%.3f/%.3f/%.3f "
                            + "appendP50/P95/P99Ms=%.3f/%.3f/%.3f%n",
                    total, observedBatches.size(), percentileInt(observedBatches, 0.50),
                    percentileInt(observedBatches, 0.95), observedBatches.stream()
                            .mapToInt(Integer::intValue).max().orElse(0), walChannels(),
                    callerConcurrency(), walLingerMs(),
                    ApplicationBenchmarkWorkload.averageSerializedBytes(objectMapper, applicationChanges),
                    applicationElapsed / 1_000_000.0,
                    total * 1_000_000_000.0 / applicationElapsed,
                    directElapsed / 1_000_000.0,
                    total * 1_000_000_000.0 / directElapsed,
                    percentileMs(snapshot.walQueueWait(), 0.50), percentileMs(snapshot.walQueueWait(), 0.95),
                    percentileMs(snapshot.walQueueWait(), 0.99), percentileMs(snapshot.walBatchFormation(), 0.50),
                    percentileMs(snapshot.walBatchFormation(), 0.95), percentileMs(snapshot.walBatchFormation(), 0.99),
                    percentileMs(snapshot.walAppendLatency(), 0.50), percentileMs(snapshot.walAppendLatency(), 0.95),
                    percentileMs(snapshot.walAppendLatency(), 0.99));
        } finally {
            callers.shutdownNow();
            dispatcher.shutdown();
            recordingRepository.close();
            deleteDirectory(applicationDirectory);
        }
    }

    /** 方法说明：删除测试临时目录，避免基准文件影响后续磁盘空间和性能结果。 */
    private static void deleteDirectory(Path directory) throws Exception {
        try (var paths = Files.walk(directory)) {
            paths.sorted(Comparator.reverseOrder()).forEach(path -> {
                try {
                    Files.deleteIfExists(path);
                } catch (Exception error) {
                    throw new IllegalStateException("failed to clean benchmark directory " + path, error);
                }
            });
        }
    }

    /** 方法说明：使用最近秩法计算批次延迟分位数，单位为毫秒。 */
    private static double percentileMs(List<Long> values, double ratio) {
        int index = Math.min(values.size() - 1,
                Math.max(0, (int) Math.ceil(values.size() * ratio) - 1));
        return values.get(index) / 1_000_000.0;
    }

    /** 方法说明：将运行时纳秒分位数转换为毫秒，空窗口统一返回 0。 */
    private static double percentileMs(EngineMetrics.Percentiles values, double ratio) {
        if (values.count() == 0) return 0.0;
        long nanos = switch ((int) Math.round(ratio * 100)) {
            case 50 -> values.p50Nanos();
            case 95 -> values.p95Nanos();
            default -> values.p99Nanos();
        };
        return nanos / 1_000_000.0;
    }

    /** 方法说明：按应用配置读取 benchmark 参数，默认值与 application.yml 保持一致。 */
    private static int total() {
        return envInt("WORKFLOW_BENCHMARK_TOTAL", ApplicationBenchmarkWorkload.DEFAULT_TOTAL);
    }

    /** 方法说明：读取 WAL 通道数环境变量或默认值。 */
    private static int walChannels() {
        return envInt("WORKFLOW_WAL_CHANNEL_COUNT", ApplicationBenchmarkWorkload.DEFAULT_WAL_CHANNELS);
    }

    /** 方法说明：读取 WAL 批量大小环境变量或默认值。 */
    private static int walBatchSize() {
        return envInt("WORKFLOW_WAL_BATCH_SIZE", ApplicationBenchmarkWorkload.DEFAULT_WAL_BATCH_SIZE);
    }

    /** 方法说明：读取 WAL 组提交等待毫秒数环境变量或默认值。 */
    private static int walLingerMs() {
        return envInt("WORKFLOW_WAL_LINGER_MS", ApplicationBenchmarkWorkload.DEFAULT_WAL_LINGER_MS);
    }

    /** 方法说明：读取调用方并发数环境变量或默认值。 */
    private static int callerConcurrency() {
        return envInt("WORKFLOW_BENCHMARK_CALLER_CONCURRENCY",
                ApplicationBenchmarkWorkload.DEFAULT_CALLER_CONCURRENCY);
    }

    /** 方法说明：读取正整数环境变量，缺失或空白时返回默认值。 */
    private static int envInt(String name, int defaultValue) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? defaultValue : Math.max(1, Integer.parseInt(value));
    }

    /** 方法说明：对整数列表计算指定分位值。 */
    private static int percentileInt(List<Integer> values, double ratio) {
        if (values.isEmpty()) return 0;
        List<Integer> sorted = new ArrayList<>(values);
        sorted.sort(Integer::compareTo);
        int index = Math.min(sorted.size() - 1,
                Math.max(0, (int) Math.ceil(sorted.size() * ratio) - 1));
        return sorted.get(index);
    }

    /** 方法说明：记录应用 Group Commit 实际形成的底层 appendBatch 批次，识别伪批量。 */
    private static final class RecordingWalRepository
            implements com.workflow.wal.WalRepository, AutoCloseable {
        private final com.workflow.wal.WalRepository delegate;
        private final List<Integer> batchSizes = new CopyOnWriteArrayList<>();

        /** 方法说明：装饰指定 WAL 仓库并记录每次底层写入的批次大小。 */
        private RecordingWalRepository(com.workflow.wal.WalRepository delegate) {
            this.delegate = delegate;
        }

        /** 方法说明：记录批次大小后委托给底层 WAL 仓库批量追加。 */
        @Override
        public List<Long> appendBatch(int shardKey, List<ChangeSet> batch) {
            batchSizes.add(batch.size());
            return delegate.appendBatch(shardKey, batch);
        }

        /** 方法说明：委托底层 WAL 仓库查询未刷盘记录。 */
        @Override
        public List<com.workflow.wal.WalEntry> selectUnflushedSinceLsn(int shardKey, long sinceLsn) {
            return delegate.selectUnflushedSinceLsn(shardKey, sinceLsn);
        }

        /** 方法说明：委托底层 WAL 仓库判断是否支持垃圾回收。 */
        @Override
        public boolean supportsGarbageCollection() {
            return delegate.supportsGarbageCollection();
        }

        /** 方法说明：委托底层 WAL 仓库查询存在未刷盘数据的分片。 */
        @Override
        public List<Integer> selectUnflushedShardKeys() {
            return delegate.selectUnflushedShardKeys();
        }

        /** 方法说明：委托底层 WAL 仓库执行垃圾回收并返回回收数量。 */
        @Override
        public long garbageCollect(java.util.Map<Integer, Long> flushedCheckpoints) {
            return delegate.garbageCollect(flushedCheckpoints);
        }

        /** 方法说明：关闭底层 WAL 仓库（若其支持 AutoCloseable）。 */
        @Override
        public void close() {
            if (delegate instanceof AutoCloseable closeable) {
                try {
                    closeable.close();
                } catch (Exception error) {
                    throw new IllegalStateException("Failed to close benchmark WAL repository", error);
                }
            }
        }
    }
}
