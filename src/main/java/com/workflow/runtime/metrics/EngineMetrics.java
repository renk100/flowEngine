/** 模块说明：提供无需新增依赖的线程安全运行时指标快照。 */
package com.workflow.runtime.metrics;

import java.util.concurrent.atomic.AtomicLong;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

/**
 * 引擎核心计数器。
 *
 * 依赖说明：只使用 JDK AtomicLong，未来可由 Actuator、日志采集或平台指标适配器读取。
 */
public class EngineMetrics {
    private final AtomicLong acceptedCommands = new AtomicLong();
    private final AtomicLong rejectedCommands = new AtomicLong();
    private final AtomicLong queueDepth = new AtomicLong();
    private final AtomicLong writeBufferQueueDepth = new AtomicLong();
    private final AtomicLong walCommits = new AtomicLong();
    private final AtomicLong walEntries = new AtomicLong();
    private final AtomicLong walMaxBatchSize = new AtomicLong();
    private final AtomicLong walFailures = new AtomicLong();
    private final AtomicLong bufferFlushes = new AtomicLong();
    private final AtomicLong bufferFlushFailures = new AtomicLong();
    private final AtomicLong bufferBatchEntries = new AtomicLong();
    private final AtomicLong bufferMaxBatchSize = new AtomicLong();
    private final AtomicLong recoveredEntries = new AtomicLong();
    private final AtomicLong deadLetters = new AtomicLong();
    private final AtomicLong casConflicts = new AtomicLong();
    private final AtomicLong backpressureRejections = new AtomicLong();
    private final AtomicLong databasePoolActive = new AtomicLong();
    private final AtomicLong databasePoolIdle = new AtomicLong();
    private final AtomicLong databasePoolTotal = new AtomicLong();
    private final AtomicLong databasePoolWaiting = new AtomicLong();
    private final LatencyWindow commandLatency = new LatencyWindow(4096);
    private final LatencyWindow requestPreWal = new LatencyWindow(4096);
    private final LatencyWindow requestDurableAck = new LatencyWindow(4096);
    private final LatencyWindow requestPostWal = new LatencyWindow(4096);
    private final LatencyWindow workerLatency = new LatencyWindow(4096);
    private final LatencyWindow walLatency = new LatencyWindow(4096);
    private final LatencyWindow walQueueWait = new LatencyWindow(4096);
    private final LatencyWindow walBatchFormation = new LatencyWindow(4096);
    private final LatencyWindow walAppendLatency = new LatencyWindow(4096);
    private final LatencyWindow walFutureWait = new LatencyWindow(4096);
    private final LatencyWindow workerQueueWait = new LatencyWindow(4096);
    private final LatencyWindow sqlLatency = new LatencyWindow(4096);
    private final LatencyWindow storageLatency = new LatencyWindow(4096);
    private final LatencyWindow storageQueueWait = new LatencyWindow(4096);
    private final LatencyWindow storageBatchFormation = new LatencyWindow(4096);
    private final LatencyWindow storageSqlExecution = new LatencyWindow(4096);
    private final LatencyWindow storageCommitLatency = new LatencyWindow(4096);
    private final LatencyWindow writeBufferLatency = new LatencyWindow(4096);
    private final AtomicLong sqlCalls = new AtomicLong();
    private final AtomicLong sqlQueries = new AtomicLong();
    private final AtomicLong sqlUpdates = new AtomicLong();
    private final AtomicLong sqlBatchRows = new AtomicLong();
    private final AtomicLong storageTransactions = new AtomicLong();
    private final AtomicLong storageTransactionFailures = new AtomicLong();
    private final AtomicLong storageChangeSets = new AtomicLong();
    private final Map<String, AtomicLong> sqlByStatement = new ConcurrentHashMap<>();
    private final Map<String, LatencyWindow> sqlLatencyByStatement = new ConcurrentHashMap<>();
    private final AtomicLong routeLocalHits = new AtomicLong();
    private final AtomicLong routeRemoteReads = new AtomicLong();
    private final AtomicLong routeAsyncEnqueued = new AtomicLong();
    private final AtomicLong routeSyncFallbacks = new AtomicLong();
    private final AtomicLong routeRetries = new AtomicLong();
    private final AtomicLong routeFailures = new AtomicLong();
    private final Map<Integer, LatencyWindow> shardLatency = new ConcurrentHashMap<>();
    private final Map<Long, LatencyWindow> instanceLatency = new ConcurrentHashMap<>();

    /** 方法说明：记录已接受进入引擎的命令数。 */
    public void commandAccepted() { acceptedCommands.incrementAndGet(); }
    /** 方法说明：记录被拒绝的命令数。 */
    public void commandRejected() { rejectedCommands.incrementAndGet(); }
    /** 方法说明：更新 Worker 命令队列深度指标。 */
    public void queueDepth(long value) { queueDepth.set(Math.max(0, value)); }
    /** 方法说明：更新 WriteBuffer 队列深度指标。 */
    public void writeBufferQueueDepth(long value) { writeBufferQueueDepth.set(Math.max(0, value)); }
    /** 方法说明：记录一次 WAL 批次提交及其包含的条目数，同时更新最大批次。 */
    public void walCommitted(long entries) {
        walCommits.incrementAndGet();
        long normalizedEntries = Math.max(0, entries);
        walEntries.addAndGet(normalizedEntries);
        walMaxBatchSize.accumulateAndGet(normalizedEntries, Math::max);
    }
    /** 方法说明：记录 WAL 提交失败次数。 */
    public void walFailed() { walFailures.incrementAndGet(); }
    /** 方法说明：记录一次 WriteBuffer 刷盘成功。 */
    public void bufferFlushed() { bufferFlushes.incrementAndGet(); }
    /** 方法说明：记录成功刷盘的真实批次条目数，供判断批次是否实际形成。 */
    public void bufferFlushed(long batchSize) {
        bufferFlushes.incrementAndGet();
        long normalizedSize = Math.max(0L, batchSize);
        bufferBatchEntries.addAndGet(normalizedSize);
        bufferMaxBatchSize.accumulateAndGet(normalizedSize, Math::max);
    }
    /** 方法说明：记录 WriteBuffer 刷盘失败次数。 */
    public void bufferFlushFailed() { bufferFlushFailures.incrementAndGet(); }
    /** 方法说明：记录恢复流程重放的日志条目数。 */
    public void recoveryReplayed() { recoveredEntries.incrementAndGet(); }
    /** 方法说明：记录进入死信队列的条目数。 */
    public void deadLettered() { deadLetters.incrementAndGet(); }
    /** 方法说明：记录 Token 持久化 CAS 更新冲突次数。 */
    public void casConflict() { casConflicts.incrementAndGet(); }
    /** 方法说明：记录因 WAL/WriteBuffer 高水位而快速拒绝的可重试请求。 */
    public void backpressureRejected() { backpressureRejections.incrementAndGet(); }

    /** 方法说明：记录 Hikari 连接池状态，供背压、容量和故障诊断使用。 */
    public void databasePool(int active, int idle, int total, int waiting) {
        databasePoolActive.set(Math.max(0, active));
        databasePoolIdle.set(Math.max(0, idle));
        databasePoolTotal.set(Math.max(0, total));
        databasePoolWaiting.set(Math.max(0, waiting));
    }

    /** 方法说明：记录命令端到端延迟，并保留有限实例维度窗口。 */
    public void commandLatency(Long instanceId, int shardKey, long nanos) {
        commandLatency.record(nanos);
        shardLatency.computeIfAbsent(shardKey, ignored -> new LatencyWindow(1024)).record(nanos);
        if (instanceId != null && (instanceLatency.containsKey(instanceId) || instanceLatency.size() < 4096)) {
            instanceLatency.computeIfAbsent(instanceId, ignored -> new LatencyWindow(256)).record(nanos);
        }
    }
    /** 方法说明：记录请求在进入 WAL/强一致落库前的业务处理耗时。 */
    public void requestPreWal(long nanos) { requestPreWal.record(nanos); }
    /** 方法说明：记录请求等待 WAL 或 MySQL 强一致 ACK 的耗时。 */
    public void requestDurableAck(long nanos) { requestDurableAck.record(nanos); }
    /** 方法说明：记录 durable ACK 后到请求完成之间的缓存、路由和副作用耗时。 */
    public void requestPostWal(long nanos) { requestPostWal.record(nanos); }
    /** 方法说明：记录 Worker、WAL 和 WriteBuffer 的阶段延迟。 */
    public void workerLatency(long nanos) { workerLatency.record(nanos); }
    /** 方法说明：记录 WAL 提交阶段延迟。 */
    public void walLatency(long nanos) { walLatency.record(nanos); }
    /** 方法说明：记录 WAL 请求从入队到提交线程开始处理的等待时间。 */
    public void walQueueWait(long nanos) { walQueueWait.record(nanos); }
    /** 方法说明：记录同一 WAL 批次从首条到达至批次封口的形成时间。 */
    public void walBatchFormation(long nanos) { walBatchFormation.record(nanos); }
    /** 方法说明：记录底层 append/序列化/force 的实际耗时。 */
    public void walAppendLatency(long nanos) { walAppendLatency.record(nanos); }
    /** 方法说明：记录调用方等待 WAL Future 完成的时间。 */
    public void walFutureWait(long nanos) { walFutureWait.record(nanos); }
    /** 方法说明：记录命令进入 Worker 后等待执行线程的时间。 */
    public void workerQueueWait(long nanos) { workerQueueWait.record(nanos); }
    /** 方法说明：记录一次 MyBatis mapped SQL 调用；batchRows 只代表绑定参数行数，不冒充数据库执行次数。 */
    public void sqlExecuted(String statementId, boolean query, int batchRows, long nanos) {
        sqlCalls.incrementAndGet();
        if (query) sqlQueries.incrementAndGet(); else sqlUpdates.incrementAndGet();
        sqlBatchRows.addAndGet(Math.max(0, batchRows));
        sqlLatency.record(nanos);
        String key = statementId == null ? "unknown" : statementId;
        sqlByStatement.computeIfAbsent(key, ignored -> new AtomicLong()).incrementAndGet();
        sqlLatencyByStatement.computeIfAbsent(key, ignored -> new LatencyWindow(1024)).record(nanos);
    }
    /** 方法说明：记录 StorageSink 的事务提交结果和本批 ChangeSet 数量。 */
    public void storageTransactionFinished(boolean committed, long changeSetCount, long nanos) {
        storageTransactions.incrementAndGet();
        storageChangeSets.addAndGet(Math.max(0, changeSetCount));
        if (!committed) storageTransactionFailures.incrementAndGet();
        storageLatency.record(nanos);
    }
    /** 方法说明：记录 ChangeSet 从进入 MySQL 聚合队列到批次提交开始的等待。 */
    public void storageQueueWait(long nanos) { storageQueueWait.record(nanos); }
    /** 方法说明：记录 MySQL 批次从首条到批次封口的形成耗时。 */
    public void storageBatchFormation(long nanos) { storageBatchFormation.record(nanos); }
    /** 方法说明：记录单个事务内所有 mapped SQL 调用的耗时之和，用于与 commit 阶段归因。 */
    public void storageSqlExecution(long nanos) { storageSqlExecution.record(nanos); }
    /** 方法说明：记录事务 COMMIT 调用自身的耗时（redo fsync、提交锁、commit 网络往返）。 */
    public void storageCommit(long nanos) { storageCommitLatency.record(nanos); }
    /** 方法说明：记录 WriteBuffer 刷盘阶段延迟。 */
    public void writeBufferLatency(long nanos) { writeBufferLatency.record(nanos); }

    /** 方法说明：记录路由本地缓存命中，区分是否需要访问 Redis。 */
    public void routeLocalHit() { routeLocalHits.incrementAndGet(); }
    /** 方法说明：记录路由本地未命中后访问远端 Redis。 */
    public void routeRemoteRead() { routeRemoteReads.incrementAndGet(); }
    /** 方法说明：记录 Redis 更新进入异步队列。 */
    public void routeAsyncEnqueued() { routeAsyncEnqueued.incrementAndGet(); }
    /** 方法说明：记录异步路由队列满导致的同步 Redis 兜底。 */
    public void routeSyncFallback() { routeSyncFallbacks.incrementAndGet(); }
    /** 方法说明：记录 Redis 更新重试次数。 */
    public void routeRetry() { routeRetries.incrementAndGet(); }
    /** 方法说明：记录 Redis 更新最终失败或关闭时放弃。 */
    public void routeFailure() { routeFailures.incrementAndGet(); }

    /** 方法说明：返回同一时刻的不可变指标快照，避免调用方读取到半更新对象。 */
    public Snapshot snapshot() {
        Map<String, Long> statementCounts = sqlByStatement.entrySet().stream()
                .collect(Collectors.toUnmodifiableMap(Map.Entry::getKey, entry -> entry.getValue().get()));
        Map<String, Percentiles> statementLatencies = sqlLatencyByStatement.entrySet().stream()
                .collect(Collectors.toUnmodifiableMap(Map.Entry::getKey, entry -> entry.getValue().percentiles()));
        return new Snapshot(acceptedCommands.get(), rejectedCommands.get(), queueDepth.get(), writeBufferQueueDepth.get(),
                walCommits.get(), walEntries.get(), walMaxBatchSize.get(), walFailures.get(), bufferFlushes.get(),
                bufferFlushFailures.get(), bufferBatchEntries.get(), bufferMaxBatchSize.get(), recoveredEntries.get(),
                deadLetters.get(), casConflicts.get(), backpressureRejections.get(),
                databasePoolActive.get(), databasePoolIdle.get(), databasePoolTotal.get(), databasePoolWaiting.get(),
                commandLatency.percentiles(), requestPreWal.percentiles(), requestDurableAck.percentiles(),
                requestPostWal.percentiles(), workerLatency.percentiles(),
                walLatency.percentiles(), walQueueWait.percentiles(), walBatchFormation.percentiles(),
                walAppendLatency.percentiles(), walFutureWait.percentiles(), workerQueueWait.percentiles(),
                sqlLatency.percentiles(), storageLatency.percentiles(), storageQueueWait.percentiles(),
                storageBatchFormation.percentiles(), storageSqlExecution.percentiles(),
                storageCommitLatency.percentiles(), writeBufferLatency.percentiles(),
                sqlCalls.get(), sqlQueries.get(), sqlUpdates.get(), sqlBatchRows.get(), statementCounts,
                statementLatencies,
                storageTransactions.get(), storageTransactionFailures.get(), storageChangeSets.get(),
                routeLocalHits.get(), routeRemoteReads.get(), routeAsyncEnqueued.get(), routeSyncFallbacks.get(),
                routeRetries.get(), routeFailures.get());
    }

    /** 方法说明：查询指定分片的延迟分位数，没有样本时返回空分布。 */
    public Percentiles shardPercentiles(int shardKey) {
        LatencyWindow window = shardLatency.get(shardKey);
        return window == null ? Percentiles.empty() : window.percentiles();
    }

    /** 方法说明：查询指定实例的延迟分位数，没有样本时返回空分布。 */
    public Percentiles instancePercentiles(Long instanceId) {
        LatencyWindow window = instanceLatency.get(instanceId);
        return window == null ? Percentiles.empty() : window.percentiles();
    }

    public record Snapshot(long acceptedCommands, long rejectedCommands, long queueDepth,
                           long writeBufferQueueDepth,
                           long walCommits, long walEntries, long walMaxBatchSize, long walFailures,
                           long bufferFlushes, long bufferFlushFailures, long bufferBatchEntries,
                           long bufferMaxBatchSize, long recoveredEntries,
                           long deadLetters, long casConflicts, long backpressureRejections,
                           long databasePoolActive, long databasePoolIdle, long databasePoolTotal,
                           long databasePoolWaiting,
                           Percentiles commandLatency, Percentiles requestPreWal,
                           Percentiles requestDurableAck, Percentiles requestPostWal,
                           Percentiles workerLatency,
                           Percentiles walLatency, Percentiles walQueueWait,
                           Percentiles walBatchFormation, Percentiles walAppendLatency,
                           Percentiles walFutureWait, Percentiles workerQueueWait,
                           Percentiles sqlLatency, Percentiles storageLatency,
                           Percentiles storageQueueWait, Percentiles storageBatchFormation,
                           Percentiles storageSqlExecution, Percentiles storageCommitLatency,
                           Percentiles writeBufferLatency,
                           long sqlCalls, long sqlQueries, long sqlUpdates, long sqlBatchRows,
                           Map<String, Long> sqlByStatement,
                           Map<String, Percentiles> sqlLatencyByStatement,
                           long storageTransactions, long storageTransactionFailures, long storageChangeSets,
                           long routeLocalHits, long routeRemoteReads, long routeAsyncEnqueued,
                           long routeSyncFallbacks, long routeRetries, long routeFailures) {
    }

    /** 延迟分位数，单位为纳秒；count 是当前有界窗口中的样本数。 */
    public record Percentiles(long p50Nanos, long p95Nanos, long p99Nanos, int count) {
        /** 方法说明：返回无样本时的全零延迟分位数。 */
        public static Percentiles empty() { return new Percentiles(0, 0, 0, 0); }
    }
}
