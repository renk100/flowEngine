/** 模块说明：使用真实 MySQL、Hikari 和 MyBatis 测量 WAL 批量写入吞吐。 */
package com.workflow.acceptance;

import com.workflow.changeset.ChangeSet;
import com.workflow.wal.WalRepository;
import com.workflow.runtime.metrics.EngineMetrics;
import com.workflow.writebuffer.StorageSink;
import com.workflow.writebuffer.WriteBuffer;
import com.workflow.writebuffer.MySqlGroupCommitter;
import com.workflow.event.EventDispatcher;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 真实数据库基准默认关闭，避免普通单元测试依赖外部环境；显式开启后会清理自身 trace 前缀数据。
 */
@SpringBootTest
@EnabledIfEnvironmentVariable(named = "WORKFLOW_RUN_REAL_DB_BENCHMARK", matches = "true")
class RealMySqlWalBenchmarkTest {
    @Autowired
    @Qualifier("myBatisWalRepository")
    private WalRepository walRepository;

    @Autowired
    private StorageSink storageSink;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private EngineMetrics engineMetrics;

    @Autowired
    private TransactionTemplate transactionTemplate;

    @Autowired
    private EventDispatcher eventDispatcher;

    /**
     * 方法说明：测量网络 RTT（SELECT 1 往返）与最小空事务提交成本（BEGIN+COMMIT），
     * 作为强一致事务归因的固定成本基线；不产生业务数据，也不清理任何表。
     */
    @Test
    @EnabledIfEnvironmentVariable(named = "WORKFLOW_RUN_REAL_DB_STRONG_COMMIT_BENCHMARK", matches = "true")
    void measuresNetworkRttAndFixedCommitCost() {
        int samples = 200;
        List<Double> select1Ms = new ArrayList<>(samples);
        for (int i = 0; i < samples; i++) {
            long started = System.nanoTime();
            jdbcTemplate.queryForObject("SELECT 1", Integer.class);
            select1Ms.add((System.nanoTime() - started) / 1_000_000.0);
        }
        List<Double> emptyTxMs = new ArrayList<>(samples);
        for (int i = 0; i < samples; i++) {
            long started = System.nanoTime();
            transactionTemplate.executeWithoutResult(status -> { });
            emptyTxMs.add((System.nanoTime() - started) / 1_000_000.0);
        }
        System.out.printf("real-mysql-fixed-cost select1Samples=%d rttP50/P95/P99Ms=%.3f/%.3f/%.3f "
                        + "emptyTxP50/P95/P99Ms=%.3f/%.3f/%.3f emptyTxMeanMs=%.3f%n",
                samples, percentileMs(select1Ms, 0.50), percentileMs(select1Ms, 0.95), percentileMs(select1Ms, 0.99),
                percentileMs(emptyTxMs, 0.50), percentileMs(emptyTxMs, 0.95), percentileMs(emptyTxMs, 0.99),
                mean(emptyTxMs));
    }

    /** 方法说明：对 Double 延迟列表计算指定分位值（毫秒）。 */
    private static double percentileMs(List<Double> values, double ratio) {
        if (values.isEmpty()) return 0.0;
        List<Double> ordered = new ArrayList<>(values);
        ordered.sort(Double::compareTo);
        int index = Math.min(ordered.size() - 1, (int) Math.ceil(ratio * ordered.size()) - 1);
        return ordered.get(Math.max(0, index));
    }

    /** 方法说明：计算 Double 列表的算术平均值，空列表返回 0。 */
    private static double mean(List<Double> values) {
        if (values.isEmpty()) return 0.0;
        return values.stream().mapToDouble(Double::doubleValue).sum() / values.size();
    }

    @Test
    /**
     * 方法说明：测量统一真实启动 ChangeSet 写入 MySQL pending_change 的组件能力。
     * 该测试只对应 MySQL WAL 镜像表，不冒充应用完整多表落库能力。
     */
    void measuresRealMySqlWalBatchThroughput() {
        String tracePrefix = "perf-wal-" + UUID.randomUUID();
        int total = total();
        int batchSize = walBatchSize();
        List<ChangeSet> changes = ApplicationBenchmarkWorkload.create(
                total, idBase(), tracePrefix);
        long started = System.nanoTime();
        int written = 0;
        try {
            for (int offset = 0; offset < changes.size(); offset += batchSize) {
                List<ChangeSet> batch = new ArrayList<>(changes.subList(
                        offset, Math.min(changes.size(), offset + batchSize)));
                walRepository.appendBatch(0, batch);
                written += batch.size();
            }
            long elapsedNanos = System.nanoTime() - started;
            Integer persisted = jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM pending_change WHERE trace_id = ?", Integer.class, tracePrefix);
            assertEquals(total, written);
            assertEquals(total, persisted);
            System.out.printf("real-mysql-wal-component benchmark count=%d configuredBatchSize=%d "
                            + "avgPayloadBytes=%.2f channels=%d elapsedMs=%.2f throughputPerSecond=%.2f persisted=%d%n",
                    total, batchSize, averagePayloadBytes(changes), ApplicationBenchmarkWorkload.DEFAULT_WAL_CHANNELS,
                    elapsedNanos / 1_000_000.0,
                    total * 1_000_000_000.0 / elapsedNanos, persisted);
        } finally {
            // 只删除本轮随机 trace 数据，绝不触碰其他业务 WAL。
            jdbcTemplate.update("DELETE FROM pending_change WHERE trace_id = ?", tracePrefix);
        }
    }

    /**
     * 方法说明：使用与 ASYNC 应用完全相同的 StorageSink + WriteBuffer 受控跨分片路径，
     * 测量真实 MySQL 多表事务、真实批次形成和实际落库吞吐。
     */
    @Test
    void measuresRealMySqlApplicationStoragePath() throws Exception {
        String tracePrefix = "perf-app-" + UUID.randomUUID();
        long idBase = idBase();
        int total = total();
        List<ChangeSet> changes = ApplicationBenchmarkWorkload.create(total, idBase, tracePrefix);
        ApplicationBenchmarkWorkload.assignLsnsAndFreeze(changes, idBase + 5_000_000L);
        Map<Integer, Long> previousCheckpoints = captureCheckpoints(changes);
        if (Boolean.parseBoolean(System.getenv("WORKFLOW_BENCHMARK_DISABLE_EVENT_DISPATCHER"))) {
            // 诊断 A/B：只关闭外部 Outbox 领取线程，不改变 StorageSink 的事件写入，
            // 用于证明 FOR UPDATE 领取是否与事件批量 INSERT 竞争锁。
            eventDispatcher.close();
        }
        // 使用生产 Spring 上下文中的同一指标实例，使 MyBatis 插件、StorageSink 和
        // WriteBuffer 落在同一个观测域；基线快照用于扣除测试上下文启动期间的调用。
        EngineMetrics metrics = engineMetrics;
        EngineMetrics.Snapshot baseline = metrics.snapshot();
        WriteBuffer writeBuffer = new WriteBuffer(
                storageSink,
                ApplicationBenchmarkWorkload.DEFAULT_WRITE_BUFFER_FLUSH_SIZE,
                ApplicationBenchmarkWorkload.DEFAULT_WRITE_BUFFER_QUEUE_CAPACITY,
                null,
                metrics,
                ApplicationBenchmarkWorkload.DEFAULT_CROSS_SHARD_LINGER_MS,
                60_000L,
                ApplicationBenchmarkWorkload.DEFAULT_CROSS_SHARD_MAX_CHANGESETS,
                ApplicationBenchmarkWorkload.DEFAULT_CROSS_SHARD_MAX_WORK_UNITS,
                ApplicationBenchmarkWorkload.DEFAULT_CROSS_SHARD_LINGER_MS,
                true,
                ApplicationBenchmarkWorkload.DEFAULT_CROSS_SHARD_CONCURRENCY);
        long started = System.nanoTime();
        try {
            for (ChangeSet changeSet : changes) {
                assertEquals(WriteBuffer.OfferResult.ACCEPTED, writeBuffer.offer(changeSet));
            }
            waitForDrain(writeBuffer, metrics, baseline.bufferBatchEntries(), total);
            long elapsedNanos = System.nanoTime() - started;
            EngineMetrics.Snapshot snapshot = metrics.snapshot();
            long flushedEntries = snapshot.bufferBatchEntries() - baseline.bufferBatchEntries();
            long storageTransactions = snapshot.storageTransactions() - baseline.storageTransactions();
            long storageChangeSets = snapshot.storageChangeSets() - baseline.storageChangeSets();
            long sqlCalls = snapshot.sqlCalls() - baseline.sqlCalls();
            long sqlQueries = snapshot.sqlQueries() - baseline.sqlQueries();
            long sqlUpdates = snapshot.sqlUpdates() - baseline.sqlUpdates();
            Map<String, Long> statementDelta = statementDelta(snapshot, baseline);
            assertEquals(total, flushedEntries);
            assertEquals(total, countByInstance("process_instance", idBase, total));
            assertEquals(total, countByInstance("current_nodes", idBase, total));
            assertEquals(total, countByInstance("task_instance", idBase, total));
            assertEquals(total, countByInstance("execution_token", idBase, total));
            assertEquals(total, countByInstance("node_transition_log", idBase, total));
            assertEquals(total, countByInstance("event_outbox", idBase, total));
            assertEquals(total, jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM pending_change WHERE trace_id = ?", Integer.class, tracePrefix));
            assertEquals(total, jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM pending_change WHERE trace_id = ? AND status = 1",
                    Integer.class, tracePrefix));
            System.out.printf("real-mysql-application-storage benchmark count=%d "
                            + "avgPayloadBytes=%.2f workUnitsPerChangeSet=%d configuredChangeSetLimit=%d "
                            + "configuredWorkLimit=%d configuredLingerMs=%d configuredLanes=%d "
                            + "actualBatches=%d actualBatchAvg=%.2f actualBatchMax=%d "
                            + "elapsedMs=%.2f throughputPerSecond=%.2f persistedRowsPerSecond=%.2f%n",
                    total, averagePayloadBytes(changes), ApplicationBenchmarkWorkload.estimatedWorkUnits(),
                    ApplicationBenchmarkWorkload.DEFAULT_CROSS_SHARD_MAX_CHANGESETS,
                    ApplicationBenchmarkWorkload.DEFAULT_CROSS_SHARD_MAX_WORK_UNITS,
                    ApplicationBenchmarkWorkload.DEFAULT_CROSS_SHARD_LINGER_MS,
                    ApplicationBenchmarkWorkload.DEFAULT_CROSS_SHARD_CONCURRENCY,
                    snapshot.bufferFlushes() - baseline.bufferFlushes(),
                    (snapshot.bufferFlushes() - baseline.bufferFlushes()) == 0 ? 0.0
                            : total * 1.0 / (snapshot.bufferFlushes() - baseline.bufferFlushes()),
                    snapshot.bufferMaxBatchSize(), elapsedNanos / 1_000_000.0,
                    total * 1_000_000_000.0 / elapsedNanos,
                    total * 7.0 * 1_000_000_000.0 / elapsedNanos);
            System.out.printf("real-mysql-application-attribution sqlCalls=%d sqlQueries=%d sqlUpdates=%d "
                            + "storageTransactions=%d storageChangeSets=%d "
                            + "storageP50/P95/P99Ms=%.3f/%.3f/%.3f "
                            + "storageSqlExecP50/P95/P99Ms=%.3f/%.3f/%.3f "
                            + "storageCommitP50/P95/P99Ms=%.3f/%.3f/%.3f "
                            + "storageQueueWaitP50/P95/P99Ms=%.3f/%.3f/%.3f "
                            + "storageBatchFormationP50/P95/P99Ms=%.3f/%.3f/%.3f%n",
                    sqlCalls, sqlQueries, sqlUpdates, storageTransactions, storageChangeSets,
                    percentileMs(snapshot.storageLatency(), 0.50), percentileMs(snapshot.storageLatency(), 0.95),
                    percentileMs(snapshot.storageLatency(), 0.99), percentileMs(snapshot.storageSqlExecution(), 0.50),
                    percentileMs(snapshot.storageSqlExecution(), 0.95), percentileMs(snapshot.storageSqlExecution(), 0.99),
                    percentileMs(snapshot.storageCommitLatency(), 0.50), percentileMs(snapshot.storageCommitLatency(), 0.95),
                    percentileMs(snapshot.storageCommitLatency(), 0.99), percentileMs(snapshot.storageQueueWait(), 0.50),
                    percentileMs(snapshot.storageQueueWait(), 0.95), percentileMs(snapshot.storageQueueWait(), 0.99),
                    percentileMs(snapshot.storageBatchFormation(), 0.50),
                    percentileMs(snapshot.storageBatchFormation(), 0.95),
                    percentileMs(snapshot.storageBatchFormation(), 0.99));
            System.out.println("real-mysql-application-attribution statementDelta=" + statementDelta);
            System.out.println("real-mysql-application-attribution statementLatencyP50/P95/P99Ms="
                    + statementLatencySummary(snapshot, statementDelta));
        } finally {
            writeBuffer.close();
            cleanupApplicationRows(tracePrefix, idBase, total);
            restoreCheckpoints(previousCheckpoints);
        }
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "WORKFLOW_RUN_REAL_DB_STRONG_COMMIT_BENCHMARK", matches = "true")
    /**
     * 方法说明：使用真实启动 ChangeSet、真实 MySqlGroupCommitter 和固定 caller 并发，
     * 测量与 HTTP MYSQL 相同的“提交一个、等待一个、再提交下一个”到达模型。
     * 该测试不把预先灌入 WriteBuffer 的 32 条批次能力冒充 HTTP 32 并发能力。
     */
    void measuresRealMySqlStrongCommitWithApplicationCallerShape() throws Exception {
        String tracePrefix = "perf-strong-" + UUID.randomUUID();
        long idBase = idBase();
        int total = total();
        int callers = strongCommitCallerConcurrency();
        List<ChangeSet> changes = ApplicationBenchmarkWorkload.create(total, idBase, tracePrefix);
        ApplicationBenchmarkWorkload.assignLsnsAndFreeze(changes, idBase + 6_000_000L);
        Map<Integer, Long> previousCheckpoints = captureCheckpoints(changes);
        EngineMetrics metrics = engineMetrics;
        EngineMetrics.Snapshot baseline = metrics.snapshot();
        MySqlGroupCommitter committer = new MySqlGroupCommitter(
                storageSink,
                new AtomicLong(idBase + 6_000_000L)::incrementAndGet,
                Integer.parseInt(System.getenv().getOrDefault("WORKFLOW_STORAGE_COMMIT_CHANNEL_COUNT", "4")),
                Integer.parseInt(System.getenv().getOrDefault("WORKFLOW_STORAGE_COMMIT_QUEUE_CAPACITY", "2000")),
                Integer.parseInt(System.getenv().getOrDefault("WORKFLOW_STORAGE_COMMIT_BATCH_SIZE", "200")),
                Duration.ofMillis(Long.parseLong(System.getenv().getOrDefault("WORKFLOW_STORAGE_COMMIT_LINGER_MS", "5"))),
                metrics,
                strongCommitBatchingMode(),
                Integer.parseInt(System.getenv().getOrDefault("WORKFLOW_STORAGE_COMMIT_BATCH_WORKERS", "4")),
                Integer.parseInt(System.getenv().getOrDefault("WORKFLOW_STORAGE_COMMIT_MAX_CHANNELS_PER_BATCH", "2")));
        ExecutorService callersPool = Executors.newFixedThreadPool(callers);
        CountDownLatch ready = new CountDownLatch(callers);
        CountDownLatch start = new CountDownLatch(1);
        AtomicInteger next = new AtomicInteger();
        long started = System.nanoTime();
        try {
            for (int caller = 0; caller < callers; caller++) {
                callersPool.submit(() -> {
                    ready.countDown();
                    try {
                        start.await();
                        while (true) {
                            int index = next.getAndIncrement();
                            if (index >= changes.size()) return;
                            committer.submit(changes.get(index)).join();
                        }
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        throw new IllegalStateException("strong commit benchmark caller interrupted", interrupted);
                    }
                });
            }
            assertTrue(ready.await(10, TimeUnit.SECONDS));
            started = System.nanoTime();
            start.countDown();
            callersPool.shutdown();
            assertTrue(callersPool.awaitTermination(120, TimeUnit.SECONDS));
            long elapsedNanos = System.nanoTime() - started;
            EngineMetrics.Snapshot snapshot = metrics.snapshot();
            long transactions = snapshot.storageTransactions() - baseline.storageTransactions();
            long committedChangeSets = snapshot.storageChangeSets() - baseline.storageChangeSets();
            assertEquals(total, committedChangeSets);
            assertEquals(total, countByInstance("process_instance", idBase, total));
            assertEquals(total, countByInstance("current_nodes", idBase, total));
            assertEquals(total, countByInstance("task_instance", idBase, total));
            assertEquals(total, countByInstance("execution_token", idBase, total));
            assertEquals(total, countByInstance("node_transition_log", idBase, total));
            assertEquals(total, countByInstance("event_outbox", idBase, total));
            assertEquals(total, jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM pending_change WHERE trace_id = ?", Integer.class, tracePrefix));
            assertEquals(total, jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM pending_change WHERE trace_id = ? AND status = 1",
                    Integer.class, tracePrefix));
            System.out.printf("real-mysql-strong-commit benchmark count=%d callers=%d channels=%d mode=%s "
                            + "configuredLingerMs=%d transactions=%d averageBatch=%.2f "
                            + "elapsedMs=%.2f throughputPerSecond=%.2f "
                            + "storageP50/P95/P99Ms=%.3f/%.3f/%.3f "
                            + "storageSqlExecP50/P95/P99Ms=%.3f/%.3f/%.3f "
                            + "storageCommitP50/P95/P99Ms=%.3f/%.3f/%.3f%n",
                    total, callers,
                    Integer.parseInt(System.getenv().getOrDefault("WORKFLOW_STORAGE_COMMIT_CHANNEL_COUNT", "4")),
                    strongCommitBatchingMode(),
                    Long.parseLong(System.getenv().getOrDefault("WORKFLOW_STORAGE_COMMIT_LINGER_MS", "5")),
                    transactions, transactions == 0 ? 0.0 : committedChangeSets * 1.0 / transactions,
                    elapsedNanos / 1_000_000.0, total * 1_000_000_000.0 / elapsedNanos,
                    percentileMs(snapshot.storageLatency(), 0.50),
                    percentileMs(snapshot.storageLatency(), 0.95),
                    percentileMs(snapshot.storageLatency(), 0.99),
                    percentileMs(snapshot.storageSqlExecution(), 0.50),
                    percentileMs(snapshot.storageSqlExecution(), 0.95),
                    percentileMs(snapshot.storageSqlExecution(), 0.99),
                    percentileMs(snapshot.storageCommitLatency(), 0.50),
                    percentileMs(snapshot.storageCommitLatency(), 0.95),
                    percentileMs(snapshot.storageCommitLatency(), 0.99));
            Map<String, Long> statementDelta = statementDelta(snapshot, baseline);
            System.out.printf("real-mysql-strong-commit attribution sqlCalls=%d sqlQueries=%d sqlUpdates=%d "
                            + "sqlBatchRows=%d storageQueueWaitP50/P95/P99Ms=%.3f/%.3f/%.3f "
                            + "storageBatchFormationP50/P95/P99Ms=%.3f/%.3f/%.3f%n",
                    snapshot.sqlCalls() - baseline.sqlCalls(), snapshot.sqlQueries() - baseline.sqlQueries(),
                    snapshot.sqlUpdates() - baseline.sqlUpdates(), snapshot.sqlBatchRows() - baseline.sqlBatchRows(),
                    percentileMs(snapshot.storageQueueWait(), 0.50),
                    percentileMs(snapshot.storageQueueWait(), 0.95),
                    percentileMs(snapshot.storageQueueWait(), 0.99),
                    percentileMs(snapshot.storageBatchFormation(), 0.50),
                    percentileMs(snapshot.storageBatchFormation(), 0.95),
                    percentileMs(snapshot.storageBatchFormation(), 0.99));
            System.out.println("real-mysql-strong-commit statementDelta=" + statementDelta);
            System.out.println("real-mysql-strong-commit statementLatencyP50/P95/P99Ms="
                    + statementLatencySummary(snapshot, statementDelta));
            printMySqlDigestSummary();
        } finally {
            callersPool.shutdownNow();
            committer.close();
            cleanupApplicationRows(tracePrefix, idBase, total);
            restoreCheckpoints(previousCheckpoints);
        }
    }

    /** 方法说明：真实基准默认走生产模型，跨通道模式必须显式打开，避免污染默认结果。 */
    private static MySqlGroupCommitter.BatchingMode strongCommitBatchingMode() {
        return "CROSS_CHANNEL".equalsIgnoreCase(
                System.getenv().getOrDefault("WORKFLOW_STORAGE_COMMIT_BATCHING_MODE", "PER_CHANNEL"))
                ? MySqlGroupCommitter.BatchingMode.CROSS_CHANNEL
                : MySqlGroupCommitter.BatchingMode.PER_CHANNEL;
    }

    /** 方法说明：读取 MySQL performance_schema 的累计语句摘要，辅助区分 SQL 执行/锁/提交问题。
     * 目标库未开启 performance_schema 或权限不足时只跳过诊断，不影响基准和数据清理。 */
    private void printMySqlDigestSummary() {
        try {
            List<Map<String, Object>> variables = jdbcTemplate.queryForList(
                    "SELECT @@performance_schema AS performance_schema, "
                            + "@@innodb_flush_log_at_trx_commit AS innodb_flush_log_at_trx_commit, "
                            + "@@sync_binlog AS sync_binlog, @@transaction_isolation AS transaction_isolation");
            System.out.println("real-mysql-performance-schema variables=" + variables);
            List<Map<String, Object>> rows = jdbcTemplate.queryForList(
                    "SELECT DIGEST_TEXT, COUNT_STAR, "
                            + "ROUND(AVG_TIMER_WAIT / 1000000, 3) AS AVG_MS, "
                            + "ROUND(SUM_TIMER_WAIT / 1000000000000, 3) AS TOTAL_SECONDS "
                            + "FROM performance_schema.events_statements_summary_by_digest "
                            + "WHERE SCHEMA_NAME = DATABASE() "
                            + "ORDER BY SUM_TIMER_WAIT DESC LIMIT 12");
            System.out.println("real-mysql-performance-schema statementDigestTop=" + rows);
        } catch (RuntimeException unavailable) {
            System.out.println("real-mysql-performance-schema unavailable="
                    + unavailable.getClass().getSimpleName());
        }
    }

    /** 方法说明：等待真实 StorageSink 批次全部成功，避免只测到入队而不是数据库提交。 */
    private static void waitForDrain(WriteBuffer writeBuffer, EngineMetrics metrics,
                                     long baselineFlushedEntries, int total)
            throws InterruptedException {
        long deadline = System.nanoTime() + 60_000_000_000L;
        while (System.nanoTime() < deadline) {
            EngineMetrics.Snapshot snapshot = metrics.snapshot();
            if (writeBuffer.queuedCount() == 0
                    && snapshot.bufferBatchEntries() - baselineFlushedEntries >= total) {
                return;
            }
            Thread.sleep(5L);
        }
        throw new AssertionError("Timed out waiting for real MySQL StorageSink drain queued="
                + writeBuffer.queuedCount() + " metrics=" + metrics.snapshot());
    }

    /** 方法说明：捕获将被 benchmark 临时推进的分片 checkpoint，结束后恢复原值。 */
    private Map<Integer, Long> captureCheckpoints(List<ChangeSet> changeSets) {
        Map<Integer, Long> checkpoints = new HashMap<>();
        for (ChangeSet changeSet : changeSets) {
            int shard = com.workflow.common.ShardHash.shardOf(changeSet.getInstanceId(), 4096);
            if (!checkpoints.containsKey(shard)) {
                List<Long> values = jdbcTemplate.query(
                        "SELECT last_flushed_lsn FROM shard_flush_offset WHERE shard_key = ?",
                        (result, rowNum) -> result.getLong(1), shard);
                Long value = values.isEmpty() ? null : values.getFirst();
                checkpoints.put(shard, value);
            }
        }
        return checkpoints;
    }

    /** 方法说明：只清理本轮实例范围和 trace，避免 benchmark 残留业务数据。 */
    private void cleanupApplicationRows(String tracePrefix, long idBase, int total) {
        String range = " BETWEEN ? AND ?";
        long from = idBase + 1L;
        long to = idBase + total;
        jdbcTemplate.update("DELETE FROM event_outbox WHERE instance_id" + range, from, to);
        jdbcTemplate.update("DELETE FROM node_transition_log WHERE instance_id" + range, from, to);
        jdbcTemplate.update("DELETE FROM execution_token WHERE instance_id" + range, from, to);
        jdbcTemplate.update("DELETE FROM task_instance WHERE instance_id" + range, from, to);
        jdbcTemplate.update("DELETE FROM current_nodes WHERE instance_id" + range, from, to);
        jdbcTemplate.update("DELETE FROM process_instance WHERE id" + range, from, to);
        jdbcTemplate.update("DELETE FROM pending_change WHERE trace_id = ?", tracePrefix);
    }

    /** 方法说明：恢复 benchmark 触碰的 checkpoint，避免真实库的恢复边界被测试数据改变。 */
    private void restoreCheckpoints(Map<Integer, Long> checkpoints) {
        checkpoints.forEach((shard, value) -> {
            if (value == null) {
                jdbcTemplate.update("DELETE FROM shard_flush_offset WHERE shard_key = ?", shard);
            } else {
                jdbcTemplate.update("UPDATE shard_flush_offset SET last_flushed_lsn = ?, updated_at = NOW() "
                                + "WHERE shard_key = ?", value, shard);
            }
        });
    }

    /** 方法说明：按真实表主键列名统计本轮 ID 范围内的记录数。 */
    private int countByInstance(String table, long idBase, int total) {
        // process_instance 的主键历史上命名为 id，其余运行态表使用 instance_id；
        // 基准校验必须使用真实 schema 列名，不能因校验 SQL 错误而误判 StorageSink。
        String idColumn = "process_instance".equals(table) ? "id" : "instance_id";
        return jdbcTemplate.queryForObject("SELECT COUNT(*) FROM " + table
                + " WHERE " + idColumn + " BETWEEN ? AND ?", Integer.class,
                idBase + 1L, idBase + total);
    }

    /** 方法说明：计算统一启动 ChangeSet 的平均序列化字节数。 */
    private static double averagePayloadBytes(List<ChangeSet> changes) {
        return ApplicationBenchmarkWorkload.averageSerializedBytes(
                tools.jackson.databind.json.JsonMapper.builder().findAndAddModules().build(), changes);
    }

    /** 方法说明：将统一运行时延迟分位数转换为毫秒，便于与压测 P50/P95/P99 对照。 */
    private static double percentileMs(EngineMetrics.Percentiles values, double ratio) {
        if (values.count() == 0) return 0.0;
        long nanos = switch ((int) Math.round(ratio * 100)) {
            case 50 -> values.p50Nanos();
            case 95 -> values.p95Nanos();
            default -> values.p99Nanos();
        };
        return nanos / 1_000_000.0;
    }

    /** 方法说明：按 statement 计算本轮增量，排除应用启动和后台任务的历史调用。 */
    private static Map<String, Long> statementDelta(EngineMetrics.Snapshot current,
                                                     EngineMetrics.Snapshot baseline) {
        Map<String, Long> delta = new java.util.TreeMap<>();
        current.sqlByStatement().forEach((statement, count) -> {
            long previous = baseline.sqlByStatement().getOrDefault(statement, 0L);
            if (count > previous) delta.put(statement, count - previous);
        });
        return delta;
    }

    /** 方法说明：只输出本轮实际调用过的 statement 延迟，定位远程 RTT/锁等待热点。 */
    private static Map<String, String> statementLatencySummary(EngineMetrics.Snapshot snapshot,
                                                               Map<String, Long> statements) {
        Map<String, String> result = new java.util.TreeMap<>();
        statements.keySet().forEach(statement -> {
            EngineMetrics.Percentiles values = snapshot.sqlLatencyByStatement().get(statement);
            if (values != null) {
                result.put(statement, "%.3f/%.3f/%.3f"
                        .formatted(percentileMs(values, 0.50), percentileMs(values, 0.95),
                                percentileMs(values, 0.99)));
            }
        });
        return result;
    }

    /** 方法说明：读取 benchmark 总请求数环境变量或默认值。 */
    private static int total() {
        String value = System.getenv("WORKFLOW_BENCHMARK_TOTAL");
        return value == null || value.isBlank()
                ? ApplicationBenchmarkWorkload.DEFAULT_TOTAL : Math.max(1, Integer.parseInt(value));
    }

    /** 方法说明：读取 WAL 批量大小环境变量或默认值。 */
    private static int walBatchSize() {
        String value = System.getenv("WORKFLOW_WAL_BATCH_SIZE");
        return value == null || value.isBlank()
                ? ApplicationBenchmarkWorkload.DEFAULT_WAL_BATCH_SIZE : Math.max(1, Integer.parseInt(value));
    }

    /** 方法说明：读取强一致提交调用方并发数环境变量，默认 32。 */
    private static int strongCommitCallerConcurrency() {
        return Integer.parseInt(System.getenv().getOrDefault("WORKFLOW_STRONG_COMMIT_CALLER_CONCURRENCY", "32"));
    }

    /** 方法说明：基于当前时间生成本轮基准使用的实例 ID 起始值。 */
    private static long idBase() {
        return (System.currentTimeMillis() * 1_000L) + 100_000_000L;
    }
}
