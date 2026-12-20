/** 模块说明：按需输出运行时阶段指标，专用于性能压测归因，不改变业务链路。 */
package com.workflow.runtime.metrics;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * 有界、可关闭的性能快照报告器。
 *
 * 依赖说明：仅依赖 JDK 并发工具和现有 EngineMetrics；默认 interval=0，不创建线程、
 * 不增加正常生产请求开销。压测时显式设置 workflow.runtime-metrics-log-interval-ms，
 * 通过日志获取同一进程内的 Worker、强一致 ACK、StorageSink、SQL 和连接池指标。
 */
public final class EngineMetricsReporter implements AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(EngineMetricsReporter.class);

    private final EngineMetrics metrics;
    private final long intervalMs;
    private final AtomicBoolean running = new AtomicBoolean();
    private final Thread thread;

    /** 方法说明：interval<=0 时关闭报告，避免观测机制污染基线。 */
    public EngineMetricsReporter(EngineMetrics metrics, long intervalMs) {
        this.metrics = metrics == null ? new EngineMetrics() : metrics;
        this.intervalMs = Math.max(0L, intervalMs);
        if (this.intervalMs == 0L) {
            this.thread = null;
            return;
        }
        this.running.set(true);
        this.thread = new Thread(this::run, "workflow-engine-metrics-reporter");
        this.thread.setDaemon(true);
        this.thread.start();
    }

    /** 方法说明：返回报告线程是否运行，供单元测试和启动诊断使用。 */
    public boolean isRunning() {
        return running.get();
    }

    /** 方法说明：后台上报线程循环，按配置间隔输出指标快照直到停止。 */
    private void run() {
        while (running.get()) {
            try {
                TimeUnit.MILLISECONDS.sleep(intervalMs);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                break;
            }
            if (running.get()) {
                log.info("engine-performance {}", format(metrics.snapshot()));
            }
        }
    }

    /** 方法说明：把指标快照格式化为单行日志文本，延迟以 P50/P95/P99 毫秒展示。 */
    private String format(EngineMetrics.Snapshot snapshot) {
        return "accepted=" + snapshot.acceptedCommands()
                + " walEntries=" + snapshot.walEntries()
                + " changesetPerCommand="
                + (snapshot.acceptedCommands() > 0
                        ? String.format("%.2f", (double) snapshot.walEntries() / snapshot.acceptedCommands())
                        : "0")
                + " bufferFlushes=" + snapshot.bufferFlushes()
                + " bufferBatchEntries=" + snapshot.bufferBatchEntries()
                + " bufferMaxBatch=" + snapshot.bufferMaxBatchSize()
                + " wbQueueDepth=" + snapshot.writeBufferQueueDepth()
                + " backpressureRejected=" + snapshot.backpressureRejections()
                + " rejected=" + snapshot.rejectedCommands()
                + " queue=" + snapshot.queueDepth()
                + " workerQueueWaitMs=" + millis(snapshot.workerQueueWait())
                + " workerLatencyMs=" + millis(snapshot.workerLatency())
                + " requestPreWalMs=" + millis(snapshot.requestPreWal())
                + " requestDurableAckMs=" + millis(snapshot.requestDurableAck())
                + " requestPostWalMs=" + millis(snapshot.requestPostWal())
                + " storageQueueWaitMs=" + millis(snapshot.storageQueueWait())
                + " storageBatchFormationMs=" + millis(snapshot.storageBatchFormation())
                + " storageSqlExecutionMs=" + millis(snapshot.storageSqlExecution())
                + " storageCommitMs=" + millis(snapshot.storageCommitLatency())
                + " storageLatencyMs=" + millis(snapshot.storageLatency())
                + " storageTransactions=" + snapshot.storageTransactions()
                + " storageChangeSets=" + snapshot.storageChangeSets()
                + " sqlCalls=" + snapshot.sqlCalls()
                + " sqlQueries=" + snapshot.sqlQueries()
                + " sqlUpdates=" + snapshot.sqlUpdates()
                + " sqlBatchRows=" + snapshot.sqlBatchRows()
                + " dbPoolActive=" + snapshot.databasePoolActive()
                + " dbPoolWaiting=" + snapshot.databasePoolWaiting();
    }

    /** 方法说明：将纳秒分位数组格式化为毫秒文本并附带样本数。 */
    private String millis(EngineMetrics.Percentiles percentiles) {
        return Math.round(percentiles.p50Nanos() / 1_000_000.0 * 100.0) / 100.0
                + "/" + Math.round(percentiles.p95Nanos() / 1_000_000.0 * 100.0) / 100.0
                + "/" + Math.round(percentiles.p99Nanos() / 1_000_000.0 * 100.0) / 100.0
                + "(n=" + percentiles.count() + ")";
    }

    /** 方法说明：停止报告线程，不影响已经完成的业务数据。 */
    @Override
    public void close() {
        if (!running.compareAndSet(true, false)) {
            return;
        }
        thread.interrupt();
        try {
            thread.join(1000L);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
    }
}
