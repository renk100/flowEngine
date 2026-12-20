/** 模块说明：按固定通道聚合 ChangeSet，并以 MySQL 事务作为最终 ACK 边界。 */
package com.workflow.writebuffer;

import com.workflow.changeset.ChangeSet;
import com.workflow.common.Constants;
import com.workflow.runtime.metrics.EngineMetrics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;
import com.workflow.common.ShardHash;

/**
 * MySQL Group Commit 协调器。
 *
 * 同一实例始终映射到同一分片，通道只负责聚合，不改变分片内顺序。
 * 一个通道批次按 shardKey 分组后分别调用 StorageSink；每个分组由 Sink 的
 * 单事务覆盖，因此 ACK 不早于业务表、Token、Outbox 和 checkpoint 的提交。
 */
public final class MySqlGroupCommitter implements DurableCommitter {
    private static final Logger log = LoggerFactory.getLogger(MySqlGroupCommitter.class);

    /**
     * 方法说明：选择强一致提交器的聚合边界。
     *
     * <p>默认 PER_CHANNEL 保持现有线程模型；CROSS_CHANNEL 仅用于经过 A/B
     * 验证的有界实验，不能让不同通道无限制地合成一个大事务。</p>
     */
    public enum BatchingMode {
        PER_CHANNEL,
        CROSS_CHANNEL
    }

    private final StorageSink sink;
    private final LongSupplier lsnGenerator;
    private final int maxBatchSize;
    private final Duration linger;
    private final EngineMetrics metrics;
    private final Channel[] channels;
    private final BatchingMode batchingMode;
    private final int maxChannelsPerBatch;
    private final Object aggregationMonitor = new Object();
    private final List<Thread> aggregationWorkers = new ArrayList<>();
    private volatile boolean running = true;

    /** 方法说明：创建有界 MySQL Group Commit 提交器。 */
    public MySqlGroupCommitter(StorageSink sink, LongSupplier lsnGenerator, int channelCount,
                               int queueCapacity, int maxBatchSize, Duration linger,
                               EngineMetrics metrics) {
        this(sink, lsnGenerator, channelCount, queueCapacity, maxBatchSize, linger, metrics,
                BatchingMode.PER_CHANNEL, 1, 1);
    }

    /**
     * 方法说明：创建可选择聚合模型的 MySQL Group Commit 提交器。
     *
     * <p>CROSS_CHANNEL 模式仍以 channel FIFO 为顺序边界：被一个批次领取的
     * channel 在 Sink 事务返回前保持 claimed，因而同一实例不会并发进入两个事务。
     * maxChannelsPerBatch 和 batchWorkerCount 同时限制跨通道聚合的范围与并发度。</p>
     */
    public MySqlGroupCommitter(StorageSink sink, LongSupplier lsnGenerator, int channelCount,
                               int queueCapacity, int maxBatchSize, Duration linger,
                               EngineMetrics metrics, BatchingMode batchingMode,
                               int batchWorkerCount, int maxChannelsPerBatch) {
        if (sink == null || lsnGenerator == null) {
            throw new IllegalArgumentException("sink and lsnGenerator are required");
        }
        this.sink = sink;
        this.lsnGenerator = lsnGenerator;
        this.maxBatchSize = Math.max(1, maxBatchSize);
        this.linger = linger == null ? Duration.ZERO : linger;
        this.metrics = metrics;
        this.batchingMode = batchingMode == null ? BatchingMode.PER_CHANNEL : batchingMode;
        if (batchWorkerCount <= 0 || maxChannelsPerBatch <= 0) {
            throw new IllegalArgumentException("batch worker and channel limits must be positive");
        }
        if (this.batchingMode == BatchingMode.CROSS_CHANNEL && !sink.supportsCrossShardBatching()) {
            throw new IllegalArgumentException("CROSS_CHANNEL requires a true cross-shard transactional sink");
        }
        this.channels = new Channel[Math.max(1, channelCount)];
        for (int i = 0; i < channels.length; i++) {
            channels[i] = new Channel(i, Math.max(1, queueCapacity), metrics);
        }
        if (this.batchingMode == BatchingMode.CROSS_CHANNEL) {
            int workers = Math.min(batchWorkerCount, channels.length);
            this.maxChannelsPerBatch = Math.min(maxChannelsPerBatch, channels.length);
            for (int i = 0; i < workers; i++) {
                final int workerId = i;
                Thread worker = new Thread(() -> aggregationLoop(workerId), "mysql-group-aggregate-" + i);
                worker.setDaemon(true);
                aggregationWorkers.add(worker);
                worker.start();
            }
        } else {
            this.maxChannelsPerBatch = 1;
        }
    }

    @Override
    /** 方法说明：为缺少 LSN 的 ChangeSet 分配唯一序号后进入有界聚合队列。 */
    public CompletableFuture<Long> submit(ChangeSet changeSet) {
        CompletableFuture<Long> invalid = CommitSupport.prepare(changeSet, lsnGenerator);
        if (invalid != null) {
            return invalid;
        }
        return channels[ShardHash.shardOf(changeSet.getInstanceId(), channels.length)].submit(changeSet);
    }

    @Override
    /** 方法说明：任一通道达到九成容量时触发统一入口背压。 */
    public boolean isBackpressured() {
        for (Channel channel : channels) {
            if (channel.isBackpressured()) return true;
        }
        return false;
    }

    @Override
    /** 方法说明：停止所有通道，先排空已经入队的 ChangeSet。 */
    public void close() {
        running = false;
        synchronized (aggregationMonitor) {
            aggregationMonitor.notifyAll();
        }
        for (Channel channel : channels) channel.close();
        for (Thread worker : aggregationWorkers) worker.interrupt();
        for (Thread worker : aggregationWorkers) {
            try {
                worker.join(2000);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                break;
            }
        }
    }

    /** 方法说明：跨通道模式只领取当前有数据的有限通道，不等待或锁住所有通道。 */
    private void aggregationLoop(int workerId) {
        while (running || hasQueuedEntries()) {
            List<Channel> claimed = claimAvailableChannels();
            if (claimed.isEmpty()) continue;
            try {
                List<Pending> batch = collectCrossChannelBatch(claimed);
                if (!batch.isEmpty()) {
                    commit(batch, "aggregate=" + workerId);
                }
            } finally {
                releaseChannels(claimed);
            }
        }
    }

    /** 方法说明：等待至少一个非空且未被其他批次领取的 channel。 */
    private List<Channel> claimAvailableChannels() {
        synchronized (aggregationMonitor) {
            while (running && !hasClaimableChannel()) {
                try {
                    aggregationMonitor.wait(50L);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    running = false;
                    return List.of();
                }
            }
            if (!hasClaimableChannel()) return List.of();
            List<Channel> claimed = new ArrayList<>(maxChannelsPerBatch);
            claimAvailableChannels(claimed);
            return claimed;
        }
    }

    /** 方法说明：在聚合等待窗口内吸收新到达的其他 channel。 */
    private void expandClaims(List<Channel> claimed) {
        synchronized (aggregationMonitor) {
            claimAvailableChannels(claimed);
        }
    }

    /** 方法说明：在聚合监控锁内按序领取非空且未被占用的通道，直到达到单批通道上限。 */
    private void claimAvailableChannels(List<Channel> claimed) {
        for (Channel channel : channels) {
            if (claimed.size() >= maxChannelsPerBatch) return;
            if (!channel.claimed && !channel.queue.isEmpty()) {
                channel.claimed = true;
                claimed.add(channel);
            }
        }
    }

    /** 方法说明：判断是否存在非空且未被其他批次领取的通道。 */
    private boolean hasClaimableChannel() {
        for (Channel channel : channels) {
            if (!channel.claimed && !channel.queue.isEmpty()) return true;
        }
        return false;
    }

    /** 方法说明：判断是否仍有通道队列包含待提交条目。 */
    private boolean hasQueuedEntries() {
        for (Channel channel : channels) {
            if (!channel.queue.isEmpty()) return true;
        }
        return false;
    }

    /** 方法说明：在限定时间内从已领取 channel 的 FIFO 队列收集有界批次。 */
    private List<Pending> collectCrossChannelBatch(List<Channel> claimed) {
        List<Pending> batch = new ArrayList<>(maxBatchSize);
        long deadline = System.nanoTime() + linger.toNanos();
        while (batch.size() < maxBatchSize) {
            expandClaims(claimed);
            int before = batch.size();
            for (Channel channel : claimed) {
                while (batch.size() < maxBatchSize) {
                    Pending pending = channel.queue.poll();
                    if (pending == null) break;
                    batch.add(pending);
                }
            }
            if (batch.size() >= maxBatchSize || System.nanoTime() >= deadline) break;
            if (batch.size() == before) {
                long remaining = deadline - System.nanoTime();
                if (remaining <= 0L) break;
                synchronized (aggregationMonitor) {
                    try {
                        TimeUnit.NANOSECONDS.timedWait(aggregationMonitor, remaining);
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        running = false;
                        break;
                    }
                }
            }
        }
        return batch;
    }

    /** 方法说明：提交完成或失败后释放 channel，允许下一个批次继续保持 FIFO。 */
    private void releaseChannels(List<Channel> claimed) {
        synchronized (aggregationMonitor) {
            for (Channel channel : claimed) channel.claimed = false;
            aggregationMonitor.notifyAll();
        }
    }

    /** 方法说明：跨通道聚合模式下，当前队列中到达的新任务唤醒批次形成。 */
    private void signalAggregation() {
        if (batchingMode == BatchingMode.CROSS_CHANNEL) {
            synchronized (aggregationMonitor) {
                aggregationMonitor.notifyAll();
            }
        }
    }

    private final class Channel implements AutoCloseable {
        private final int id;
        private final ArrayBlockingQueue<Pending> queue;
        private final EngineMetrics metrics;
        private final Thread thread;
        private volatile boolean claimed;

        /** 方法说明：创建固定容量通道；每通道模式下启动后台提交线程，跨通道模式仅使用队列。 */
        private Channel(int id, int capacity, EngineMetrics metrics) {
            this.id = id;
            this.queue = new ArrayBlockingQueue<>(capacity);
            this.metrics = metrics;
            if (batchingMode == BatchingMode.PER_CHANNEL) {
                this.thread = new Thread(this::loop, "mysql-group-commit-" + id);
                this.thread.setDaemon(true);
                this.thread.start();
            } else {
                this.thread = null;
            }
        }

        /** 方法说明：将 ChangeSet 入队并返回完成 Future，队满时拒绝并标记失败。 */
        private CompletableFuture<Long> submit(ChangeSet changeSet) {
            CompletableFuture<Long> future = new CompletableFuture<>();
            if (!queue.offer(new Pending(changeSet, future, System.nanoTime()))) {
                if (metrics != null) metrics.backpressureRejected();
                future.completeExceptionally(new IllegalStateException("MySQL group commit queue is full"));
            }
            signalAggregation();
            return future;
        }

        /** 方法说明：判断通道队列使用率是否达到九成背压阈值。 */
        private boolean isBackpressured() {
            return queue.size() >= Math.max(1, (int) ((queue.size() + queue.remainingCapacity()) * 0.9));
        }

        /** 方法说明：单通道提交线程循环，按 linger 窗口聚合有界批次后提交事务。 */
        private void loop() {
            while (MySqlGroupCommitter.this.running || !queue.isEmpty()) {
                try {
                    Pending first = queue.poll(50, TimeUnit.MILLISECONDS);
                    if (first == null) continue;
                    List<Pending> batch = new ArrayList<>();
                    batch.add(first);
                    long deadline = System.nanoTime() + linger.toNanos();
                    while (batch.size() < maxBatchSize && System.nanoTime() < deadline) {
                        Pending next = queue.poll(Math.max(1, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
                        if (next == null) break;
                        batch.add(next);
                    }
                    MySqlGroupCommitter.this.commit(batch, "channel=" + id);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    running = false;
                }
            }
        }

        /** 方法说明：中断并等待通道提交线程结束，未启动线程时直接返回。 */
        private void stop() {
            if (thread == null) return;
            thread.interrupt();
            try {
                thread.join(2000);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
        }

        /** 方法说明：关闭通道并停止其提交线程。 */
        @Override
        public void close() {
            stop();
        }
    }

    /** 方法说明：统一执行一次 Sink 事务并在事务返回后完成所有 Future。 */
    private void commit(List<Pending> batch, String source) {
        long started = System.nanoTime();
        if (metrics != null && !batch.isEmpty()) {
            metrics.storageBatchFormation(started - batch.getFirst().enqueuedNanos());
            for (Pending pending : batch) {
                metrics.storageQueueWait(started - pending.enqueuedNanos());
            }
        }
        Map<Integer, List<Pending>> byShard = new LinkedHashMap<>();
        for (Pending pending : batch) {
            int shard = ShardHash.shardOf(pending.changeSet().getInstanceId(), Constants.SHARD_COUNT);
            byShard.computeIfAbsent(shard, ignored -> new ArrayList<>()).add(pending);
        }
        Map<Integer, List<ChangeSet>> changesByShard = new LinkedHashMap<>();
        byShard.forEach((shard, entries) -> changesByShard.put(shard,
                entries.stream().map(Pending::changeSet).toList()));
        try {
            writeWithRetry(changesByShard, source);
            byShard.values().stream().flatMap(List::stream)
                    .forEach(entry -> entry.future().complete(entry.changeSet().getLsn()));
            log.debug("MySQL Group Commit 完成 source={} shardCount={} batchSize={} lastLsn={}",
                    source, byShard.size(), batch.size(), batch.getLast().changeSet().getLsn());
        } catch (Exception error) {
            log.error("MySQL Group Commit 失败 source={} shardCount={} batchSize={}",
                    source, byShard.size(), batch.size(), error);
            byShard.values().stream().flatMap(List::stream)
                    .forEach(entry -> entry.future().completeExceptionally(error));
        }
    }

    /** 方法说明：仅对事务已回滚的瞬时故障做有限退避重试，业务冲突直接失败。 */
    private void writeWithRetry(Map<Integer, List<ChangeSet>> batches, String source) {
        int attempts = 0;
        while (true) {
            try {
                sink.writeBatches(batches);
                return;
            } catch (RetryableStorageException retryable) {
                if (++attempts >= 3) throw retryable;
                try {
                    Thread.sleep(10L << (attempts - 1));
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw retryable;
                }
                log.debug("MySQL Group Commit 瞬时失败，退避重试 source={} shardCount={} attempt={}",
                        source, batches.size(), attempts);
            }
        }
    }

    /** 方法说明：待提交批次条目：ChangeSet、提交结果 future 与入队纳秒时间戳。 */
    private record Pending(ChangeSet changeSet, CompletableFuture<Long> future, long enqueuedNanos) { }
}
