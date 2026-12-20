/** 模块说明：流程引擎源码文件 WalGroupCommitChannel.java。 */
package com.workflow.wal;

import com.workflow.changeset.ChangeSet;
import com.workflow.runtime.metrics.EngineMetrics;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 一个有界的 WAL Group Commit 通道，Worker 只等待 WAL 确认，不等待最终落库。
 *
 * <p>单提交线程模型：一次一单的同步 ACK 负载下，caller 只在 Future 完成后提交，
 * 批次大小由"force 周期内的在途积累"决定；多线程流水线会破坏该积累（批次碎化），
 * 因此保持单线程聚合 + 写盘 + force，仅通过批次封口窗口优化避免空等。</p>
 */
public class WalGroupCommitChannel implements AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(WalGroupCommitChannel.class);
    private final int shardKey;
    private final WalRepository repository;
    private final int maxBatchSize;
    private final Duration linger;
    /** 上次提交后的"Worker 错峰唤醒窗口"：在此窗口内等满窗口聚合并发在途命令。 */
    private static final long STAGGER_WINDOW_NANOS = 5_000_000L;
    /** 系统空闲（无在途 Worker）时的短窗口：单条命令不空等。 */
    private static final long IDLE_WINDOW_NANOS = 400_000L;
    /** 上次批量提交完成时刻，用于判断当前是否处于错峰唤醒期。 */
    private volatile long lastCommitNanos = System.nanoTime();
    private final ArrayBlockingQueue<PendingWalEntry> queue;
    private final EngineMetrics metrics;
    private final Thread loopThread;
    private volatile boolean running = true;

    /** 方法说明：创建不带指标采集的 WAL 组提交通道。 */
    public WalGroupCommitChannel(int shardKey, WalRepository repository, int queueCapacity, int maxBatchSize, Duration linger) {
        this(shardKey, repository, queueCapacity, maxBatchSize, linger, null);
    }

    /** 方法说明：创建 WAL 组提交通道并启动后台聚合提交线程。 */
    public WalGroupCommitChannel(int shardKey, WalRepository repository, int queueCapacity, int maxBatchSize,
                                 Duration linger, EngineMetrics metrics) {
        this.shardKey = shardKey;
        this.repository = repository;
        this.maxBatchSize = maxBatchSize;
        this.linger = linger;
        this.metrics = metrics;
        this.queue = new ArrayBlockingQueue<>(queueCapacity);
        this.loopThread = new Thread(this::loop, "wal-group-commit-" + shardKey);
        this.loopThread.setDaemon(true);
        this.loopThread.start();
    }

    /** 方法说明：将 ChangeSet 放入有界队列并返回提交 LSN 的 Future，队满时快速失败。 */
    public CompletableFuture<Long> submit(ChangeSet changeSet) {
        CompletableFuture<Long> future = new CompletableFuture<>();
        boolean accepted = queue.offer(new PendingWalEntry(changeSet, future, System.nanoTime()));
        if (!accepted) {
            if (metrics != null) {
                metrics.walFailed();
            }
            future.completeExceptionally(new IllegalStateException("WAL group commit queue is full"));
        }
        return future;
    }

    /** 方法说明：判断通道队列使用率是否达到九成背压阈值。 */
    public boolean isBackpressured() {
        return queue.size() >= Math.max(1, (int) (queue.remainingCapacity() + queue.size()) * 0.9);
    }

    /** 方法说明：后台提交线程循环，自适应等待窗口聚合批次并调用 WAL 追加与 force。 */
    private void loop() {
        long pollWaitNs = 0L;
        long drainNs = 0L;
        long supplementNs = 0L;
        long completeNs = 0L;
        int profileBatches = 0;
        long profileStart = System.nanoTime();
        while (running || !queue.isEmpty()) {
            try {
                PendingWalEntry first = queue.poll();
                if (first == null) {
                    if (!running) {
                        break;
                    }
                    long takeStart = System.nanoTime();
                    first = queue.take();
                    pollWaitNs += System.nanoTime() - takeStart;
                }
                List<PendingWalEntry> batch = new ArrayList<>(maxBatchSize);
                batch.add(first);
                long drainStart = System.nanoTime();
                queue.drainTo(batch, maxBatchSize - 1);
                drainNs += System.nanoTime() - drainStart;
                // 自适应聚合窗口：上次提交距今 <STAGGER_WINDOW 视为"Worker 错峰唤醒期"——
                // 同步 ACK 负载下在途=分片 Worker 数，fsync 完成后各 Worker 依次唤醒并处理
                // 下一条命令后提交（0.5~5ms 错峰），此期间等满窗口即可聚合到并发在途规模；
                // 系统空闲已久（无在途 Worker）时只付短窗口，单条命令不空等。无需人工调 linger。
                long sinceLastCommit = System.nanoTime() - lastCommitNanos;
                long windowNanos = sinceLastCommit < STAGGER_WINDOW_NANOS
                        ? Math.max(linger.toNanos(), STAGGER_WINDOW_NANOS)
                        : IDLE_WINDOW_NANOS;
                long deadline = System.nanoTime() + windowNanos;
                long supplementStart = System.nanoTime();
                while (batch.size() < maxBatchSize && System.nanoTime() < deadline) {
                    PendingWalEntry next = queue.poll(100, TimeUnit.MICROSECONDS);
                    if (next == null) {
                        continue;
                    }
                    batch.add(next);
                }
                supplementNs += System.nanoTime() - supplementStart;
                long commitStart = System.nanoTime();
                commit(batch);
                lastCommitNanos = System.nanoTime();
                completeNs += System.nanoTime() - commitStart;
                profileBatches++;
                if ((System.nanoTime() - profileStart) / 1_000_000 >= 1000 && System.getProperty("wal.profile") != null) {
                    log.debug(String.format("WALCHAIN batches=%d pollWaitMs=%.2f drainMs=%.2f supplementMs=%.2f completeMs=%.2f",
                            profileBatches, pollWaitNs / 1e6, drainNs / 1e6, supplementNs / 1e6, completeNs / 1e6));
                    pollWaitNs = 0L; drainNs = 0L; supplementNs = 0L; completeNs = 0L; profileBatches = 0;
                    profileStart = System.nanoTime();
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                running = false;
            }
        }
    }

    /** 方法说明：批量追加并提交一批 ChangeSet，按顺序完成各 Future 并记录指标与异常。 */
    private void commit(List<PendingWalEntry> entries) {
        long started = System.nanoTime();
        if (metrics != null && !entries.isEmpty()) {
            metrics.walBatchFormation(started - entries.getFirst().enqueuedNanos());
            for (PendingWalEntry entry : entries) {
                metrics.walQueueWait(started - entry.enqueuedNanos());
            }
        }
        try {
            List<ChangeSet> changeSets = entries.stream().map(PendingWalEntry::changeSet).toList();
            long appendStarted = System.nanoTime();
            List<Long> lsns;
            try {
                lsns = repository.appendBatch(shardKey, changeSets);
            } finally {
                if (metrics != null) metrics.walAppendLatency(System.nanoTime() - appendStarted);
            }
            if (metrics != null) {
                metrics.walCommitted(entries.size());
            }
            log.debug("WAL 批量提交成功 shardKey={} batchSize={} firstLsn={} lastLsn={}",
                    shardKey, entries.size(), lsns.getFirst(), lsns.getLast());
            for (int i = 0; i < entries.size(); i++) {
                entries.get(i).future().complete(lsns.get(i));
            }
        } catch (Exception error) {
            if (metrics != null) {
                metrics.walFailed();
            }
            log.error("WAL 批量提交失败 shardKey={} batchSize={}", shardKey, entries.size(), error);
            entries.forEach(entry -> entry.future().completeExceptionally(error));
        } finally {
            if (metrics != null) metrics.walLatency(System.nanoTime() - started);
        }
    }

    /** 方法说明：停止提交线程并等待其结束，尽量处理完已入队条目。 */
    public void shutdown() {
        running = false;
        loopThread.interrupt();
        try {
            loopThread.join(1000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /** 方法说明：关闭通道，委托执行优雅停机。 */
    @Override
    public void close() {
        shutdown();
    }

    /** 方法说明：WAL 组提交队列条目：待落盘 ChangeSet、完成 future 与入队纳秒时间戳。 */
    private record PendingWalEntry(ChangeSet changeSet, CompletableFuture<Long> future, long enqueuedNanos) {
    }
}
