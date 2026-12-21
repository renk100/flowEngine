/** 模块说明：流程引擎源码文件 WriteBuffer.java。 */
package com.workflow.writebuffer;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.workflow.changeset.ChangeSet;
import com.workflow.common.Constants;
import com.workflow.runtime.cache.PendingChangeStore;
import com.workflow.runtime.metrics.EngineMetrics;
import com.workflow.wal.WalRepository;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.Executors;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.locks.ReentrantLock;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;
import java.util.function.ToIntFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import com.workflow.common.ShardHash;
import java.util.LinkedHashMap;
import java.util.HashMap;
import java.sql.SQLTransientException;


/** 异步写缓冲区，通过二分隔离保证单条坏记录不会阻塞同分片健康数据。 */
public class WriteBuffer implements AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(WriteBuffer.class);
    private final StorageSink sink;
    private final int flushSize;
    private final int queueCapacity;
    private final PendingChangeStore pendingChangeStore;
    private final EngineMetrics metrics;
    private volatile WalRepository walRepository;
    private volatile BiConsumer<ChangeSet, MyBatisStorageSink.BusinessKeyConflictException> businessKeyConflictListener;
    /** 已被 async businessKey 唯一键冲突判定为幻影失败方的实例墓碑，阻止后续追加变更落库形成孤儿脏数据。 */
    private final Cache<Long, TombstoneInfo> tombstonedInstances = Caffeine.newBuilder()
            .maximumSize(100_000)
            .expireAfterWrite(Duration.ofHours(2))
            .build();
    private final long walGcIntervalMs;
    private final Map<Integer, Long> flushedCheckpoints = new ConcurrentHashMap<>();
    private final Map<Integer, ShardQueue> shardQueues = new ConcurrentHashMap<>();
    private final Map<Integer, List<ChangeSet>> retryBatches = new ConcurrentHashMap<>();
    private final Map<Integer, ReentrantLock> shardLocks = new ConcurrentHashMap<>();
    /** 方法说明：维护全局积压数量，避免每次入口请求扫描全部活跃分片。 */
    private final AtomicInteger totalQueued = new AtomicInteger();
    /** 方法说明：维护达到高水位的分片数量，使入口背压判断保持 O(1)。 */
    private final AtomicInteger backpressuredShards = new AtomicInteger();
    /** 方法说明：每个分片最多保留一个延迟/立即刷盘任务，避免全分片周期扫描。 */
    private final Map<Integer, FlushSchedule> flushSchedules = new ConcurrentHashMap<>();
    private final long flushLingerMs;
    private final ScheduledExecutorService flushScheduler;
    /** 只有 Sink 明确支持时才启用跨分片事务，且受数量、工作量和时间窗口三重限制。 */
    private final boolean crossShardBatching;
    private final int crossShardMaxChangeSets;
    private final int crossShardMaxEntities;
    private final long crossShardLingerMs;
    private final int crossShardConcurrency;
    private final AtomicInteger totalQueuedWork = new AtomicInteger();
    private final Object crossShardScheduleLock = new Object();
    private ScheduledFuture<?> crossShardFuture;
    private final AtomicInteger crossShardActiveFlushes = new AtomicInteger();

    /** 方法说明：初始化异步写缓冲区及其分片刷盘线程。 */
    public WriteBuffer(StorageSink sink) {
        this(sink, Constants.WRITE_BUFFER_FLUSH_SIZE, Constants.WRITE_BUFFER_QUEUE_CAPACITY, null);
    }

    /** 方法说明：初始化异步写缓冲区及其分片刷盘线程。 */
    public WriteBuffer(StorageSink sink, int flushSize) {
        this(sink, flushSize, Constants.WRITE_BUFFER_QUEUE_CAPACITY, null);
    }

    /** 方法说明：初始化异步写缓冲区，并注入落库成功后待清理的运行时状态缓存。 */
    public WriteBuffer(StorageSink sink, int flushSize, PendingChangeStore pendingChangeStore) {
        this(sink, flushSize, Constants.WRITE_BUFFER_QUEUE_CAPACITY, pendingChangeStore);
    }

    /** 方法说明：初始化带有界分片队列的异步写缓冲区，供生产配置和测试显式控制容量。 */
    public WriteBuffer(StorageSink sink, int flushSize, int queueCapacity, PendingChangeStore pendingChangeStore) {
        this(sink, flushSize, queueCapacity, pendingChangeStore, null);
    }

    /** 方法说明：初始化带运行时指标的有界异步写缓冲区。 */
    public WriteBuffer(StorageSink sink, int flushSize, int queueCapacity,
                       PendingChangeStore pendingChangeStore, EngineMetrics metrics) {
        this(sink, flushSize, queueCapacity, pendingChangeStore, metrics,
                Constants.WRITE_BUFFER_FLUSH_LINGER_MS);
    }

    /** 方法说明：初始化可调刷盘窗口的有界异步写缓冲区。 */
    public WriteBuffer(StorageSink sink, int flushSize, int queueCapacity,
                       PendingChangeStore pendingChangeStore, EngineMetrics metrics,
                       long flushLingerMs) {
        this(sink, flushSize, queueCapacity, pendingChangeStore, metrics, flushLingerMs,
                Constants.WAL_GC_INTERVAL_MS);
    }

    /** 方法说明：初始化可调刷盘窗口和 WAL GC 周期的生产级写缓冲区。 */
    public WriteBuffer(StorageSink sink, int flushSize, int queueCapacity,
                       PendingChangeStore pendingChangeStore, EngineMetrics metrics,
                       long flushLingerMs, long walGcIntervalMs) {
        this(sink, flushSize, queueCapacity, pendingChangeStore, metrics,
                flushLingerMs, walGcIntervalMs,
                Constants.WRITE_BUFFER_CROSS_SHARD_MAX_CHANGESETS,
                Constants.WRITE_BUFFER_CROSS_SHARD_MAX_ENTITIES,
                flushLingerMs);
    }

    /**
     * 方法说明：初始化可控跨分片聚合的生产级写缓冲区。
     *
     * <p>跨分片批次同时受 ChangeSet 数量、估算数据库工作量和 linger 窗口限制。
     * 估算工作量包含控制面固定更新以及任务、事件、变量、关系等实体，防止只按
     * ChangeSet 数量聚合而把一个多事件流程误放大成超大事务。</p>
     */
    public WriteBuffer(StorageSink sink, int flushSize, int queueCapacity,
                       PendingChangeStore pendingChangeStore, EngineMetrics metrics,
                       long flushLingerMs, long walGcIntervalMs,
                       int crossShardMaxChangeSets, int crossShardMaxEntities,
                       long crossShardLingerMs) {
        this(sink, flushSize, queueCapacity, pendingChangeStore, metrics,
                flushLingerMs, walGcIntervalMs, crossShardMaxChangeSets,
                crossShardMaxEntities, crossShardLingerMs, true, 4);
    }

    /** 方法说明：初始化可显式关闭跨分片聚合的写缓冲区，供同构 A/B 验证和灰度回退。 */
    public WriteBuffer(StorageSink sink, int flushSize, int queueCapacity,
                       PendingChangeStore pendingChangeStore, EngineMetrics metrics,
                       long flushLingerMs, long walGcIntervalMs,
                       int crossShardMaxChangeSets, int crossShardMaxEntities,
                       long crossShardLingerMs, boolean crossShardBatchingEnabled) {
        this(sink, flushSize, queueCapacity, pendingChangeStore, metrics,
                flushLingerMs, walGcIntervalMs, crossShardMaxChangeSets,
                crossShardMaxEntities, crossShardLingerMs, crossShardBatchingEnabled, 4);
    }

    /** 方法说明：初始化带有限并发跨分片聚合的写缓冲区，避免单全局刷盘线程串行化所有分片。 */
    public WriteBuffer(StorageSink sink, int flushSize, int queueCapacity,
                       PendingChangeStore pendingChangeStore, EngineMetrics metrics,
                       long flushLingerMs, long walGcIntervalMs,
                       int crossShardMaxChangeSets, int crossShardMaxEntities,
                       long crossShardLingerMs, boolean crossShardBatchingEnabled,
                       int crossShardConcurrency) {
        if (sink == null) {
            throw new IllegalArgumentException("sink is required");
        }
        if (flushSize <= 0) {
            throw new IllegalArgumentException("flushSize must be positive");
        }
        if (queueCapacity <= 0) {
            throw new IllegalArgumentException("queueCapacity must be positive");
        }
        if (flushLingerMs <= 0) {
            throw new IllegalArgumentException("flushLingerMs must be positive");
        }
        if (walGcIntervalMs <= 0) {
            throw new IllegalArgumentException("walGcIntervalMs must be positive");
        }
        if (crossShardMaxChangeSets <= 0 || crossShardMaxEntities <= 0) {
            throw new IllegalArgumentException("cross-shard batch limits must be positive");
        }
        if (crossShardLingerMs <= 0) {
            throw new IllegalArgumentException("crossShardLingerMs must be positive");
        }
        if (crossShardConcurrency <= 0) {
            throw new IllegalArgumentException("crossShardConcurrency must be positive");
        }
        this.sink = sink;
        this.flushSize = flushSize;
        this.queueCapacity = queueCapacity;
        this.pendingChangeStore = pendingChangeStore;
        this.metrics = metrics;
        this.flushLingerMs = flushLingerMs;
        this.walGcIntervalMs = walGcIntervalMs;
        this.crossShardBatching = crossShardBatchingEnabled && sink.supportsCrossShardBatching();
        this.crossShardMaxChangeSets = crossShardMaxChangeSets;
        this.crossShardMaxEntities = crossShardMaxEntities;
        this.crossShardLingerMs = crossShardLingerMs;
        this.crossShardConcurrency = crossShardConcurrency;
        int threadCount = Math.max(4, Runtime.getRuntime().availableProcessors());
        ThreadFactory threads = runnable -> {
            Thread thread = new Thread(runnable, "workflow-write-buffer");
            thread.setDaemon(true);
            return thread;
        };
        this.flushScheduler = Executors.newScheduledThreadPool(threadCount, threads);
        this.flushScheduler.scheduleAtFixedRate(
                this::garbageCollectWal,
                walGcIntervalMs,
                walGcIntervalMs,
                TimeUnit.MILLISECONDS);
    }

    /** 方法说明：绑定本地 WAL；未绑定或不支持 GC 的镜像仓库不会触发回收扫描。 */
    public void setWalRepository(WalRepository walRepository) {
        this.walRepository = walRepository;
    }

    /** 方法说明：将变更集放入对应分片的异步写缓冲区。 */
    public OfferResult offer(ChangeSet changeSet) {
        if (changeSet == null) {
            throw new IllegalArgumentException("changeSet is required");
        }
        int shardKey = ShardHash.shardOf(changeSet.getInstanceId(), Constants.SHARD_COUNT);
        ShardQueue queue = shardQueues.computeIfAbsent(shardKey, ignored -> new ShardQueue(queueCapacity));
        OfferResult result = queue.offer(changeSet);
        if (result == OfferResult.ACCEPTED) {
            // 达到批量阈值立即刷盘；低流量仅保留一个 linger 任务，避免固定周期遍历 4096 个分片。
            int queued = queue.count();
            totalQueued.incrementAndGet();
            if (crossShardBatching) {
                totalQueuedWork.addAndGet(estimateWriteWork(changeSet));
                scheduleCrossShardFlush(
                        queuedCount() >= crossShardMaxChangeSets
                                || totalQueuedWork.get() >= crossShardMaxEntities
                                ? 0L : crossShardLingerMs);
            }
            refreshBackpressureState(shardKey);
            if (!crossShardBatching && (queued == 1 || queued >= flushSize)) {
                scheduleFlush(shardKey, queued >= flushSize ? 0L : flushLingerMs);
            }
        }
        if (result == OfferResult.REJECTED_FULL) {
            log.warn("WriteBuffer 分片队列已满，拒绝变更 shardKey={} queueCapacity={} queued={}",
                    shardKey, queueCapacity, queue.count());
        }
        if (metrics != null) {
            metrics.writeBufferQueueDepth(queuedCount());
        }
        return result;
    }

    /** 方法说明：返回所有分片当前待落库变更数量，用于指标和背压判断。 */
    public int queuedCount() {
        return Math.max(0, totalQueued.get());
    }

    /** 方法说明：返回指定分片当前待落库变更数量。 */
    public int queuedCount(int shardKey) {
        ShardQueue queue = shardQueues.get(shardKey);
        return (queue == null ? 0 : queue.count())
                + retryBatches.getOrDefault(shardKey, List.of()).size();
    }

    /** 方法说明：判断任一分片是否达到高水位，供命令入口在 WAL 前快速背压。 */
    public boolean isBackpressured() {
        return backpressuredShards.get() > 0;
    }

    /**
     * 方法说明：刷新单个分片的高水位状态，保持“任一分片达到 90% 即背压”的原有语义。
     *
     * <p>状态只在该分片入队、出队和重试桶变化时更新，入口查询不再遍历所有分片。</p>
     */
    private void refreshBackpressureState(int shardKey) {
        ShardQueue queue = shardQueues.get(shardKey);
        int queued = (queue == null ? 0 : queue.count())
                + retryBatches.getOrDefault(shardKey, List.of()).size();
        boolean shouldBackpressure = queued >= Math.max(1, (int) (queueCapacity * 0.9));
        FlushSchedule schedule = flushSchedules.computeIfAbsent(shardKey, ignored -> new FlushSchedule());
        synchronized (schedule) {
            if (schedule.backpressured == shouldBackpressure) {
                return;
            }
            schedule.backpressured = shouldBackpressure;
            if (shouldBackpressure) {
                backpressuredShards.incrementAndGet();
            } else {
                backpressuredShards.decrementAndGet();
            }
        }
    }

    /**
     * 方法说明：按分片创建或升级一个刷盘任务。
     *
     * <p>同一分片的低流量请求共享一个延迟任务；达到 flushSize 时取消延迟并立即提交。
     * running 标记防止任务执行期间再次并发刷写同一分片。</p>
     */
    private void scheduleFlush(int shardKey, long delayMs) {
        FlushSchedule schedule = flushSchedules.computeIfAbsent(shardKey, ignored -> new FlushSchedule());
        synchronized (schedule) {
            if (schedule.running) {
                return;
            }
            ScheduledFuture<?> current = schedule.future;
            if (current != null && !current.isDone()) {
                if (delayMs > 0L || current.getDelay(TimeUnit.NANOSECONDS) <= 0L) {
                    return;
                }
                current.cancel(false);
            }
            try {
                schedule.future = flushScheduler.schedule(
                        () -> runScheduledFlush(shardKey, schedule), delayMs, TimeUnit.MILLISECONDS);
            } catch (RuntimeException error) {
                schedule.future = null;
                log.warn("WriteBuffer 刷盘任务调度失败 shardKey={} errorType={}",
                        shardKey, error.getClass().getSimpleName());
            }
        }
    }

    /** 方法说明：执行一个分片刷盘任务，并仅在仍有积压时重新排队。 */
    private void runScheduledFlush(int shardKey, FlushSchedule schedule) {
        synchronized (schedule) {
            schedule.future = null;
            if (schedule.running) {
                return;
            }
            schedule.running = true;
        }
        try {
            flushShard(shardKey);
        } finally {
            synchronized (schedule) {
                schedule.running = false;
            }
            ShardQueue queue = shardQueues.get(shardKey);
            if ((queue != null && !queue.isEmpty()) || retryBatches.containsKey(shardKey)) {
                scheduleFlush(shardKey, queue != null && queue.count() >= flushSize ? 0L : flushLingerMs);
            }
        }
    }

    /** 方法说明：调度受数量、工作量和时间窗口限制的跨分片真实批次。 */
    private void scheduleCrossShardFlush(long delayMs) {
        synchronized (crossShardScheduleLock) {
            if (!crossShardBatching) {
                return;
            }
            if (crossShardFuture != null && !crossShardFuture.isDone()) {
                if (delayMs > 0L || crossShardFuture.getDelay(TimeUnit.NANOSECONDS) <= 0L) {
                    return;
                }
                crossShardFuture.cancel(false);
            }
            try {
                crossShardFuture = flushScheduler.schedule(
                        this::runScheduledCrossShardFlush, delayMs, TimeUnit.MILLISECONDS);
            } catch (RuntimeException error) {
                crossShardFuture = null;
                log.warn("WriteBuffer 跨分片刷盘任务调度失败 errorType={}",
                        error.getClass().getSimpleName());
            }
        }
    }

    /** 方法说明：执行一批受控跨分片聚合，并在仍有积压时形成下一批。 */
    private void runScheduledCrossShardFlush() {
        synchronized (crossShardScheduleLock) {
            crossShardFuture = null;
        }
        int available = crossShardConcurrency - crossShardActiveFlushes.get();
        for (int i = 0; i < available && queuedCount() > 0; i++) {
            try {
                flushScheduler.execute(this::flushCrossShardBatch);
            } catch (RuntimeException error) {
                log.warn("WriteBuffer 跨分片批次执行任务提交失败 errorType={}",
                        error.getClass().getSimpleName());
                break;
            }
        }
    }

    /**
     * 方法说明：跨分片真实批量刷盘，包可见以便基准测试直接验证边界。
     *
     * <p>分片内仍由原锁和队列保证 FIFO；跨分片只合并互相独立的实例。失败时
     * 按分片退回原有二分、重试和死信路径，避免一个坏记录丢弃其它分片数据。</p>
     */
    void flushCrossShardBatch() {
        if (!crossShardBatching) {
            return;
        }
        synchronized (crossShardScheduleLock) {
            if (crossShardActiveFlushes.get() >= crossShardConcurrency) {
                return;
            }
            crossShardActiveFlushes.incrementAndGet();
        }
        long started = System.nanoTime();
        Map<Integer, List<ChangeSet>> batches = new LinkedHashMap<>();
        List<ReentrantLock> heldLocks = new ArrayList<>();
        try {
            // 按分片升序尝试非阻塞加锁，受变更数与工作量双重上限约束
            int remainingChangeSets = crossShardMaxChangeSets;
            int remainingWork = crossShardMaxEntities;
            Set<Integer> shardKeySet = new HashSet<>(shardQueues.keySet());
            shardKeySet.addAll(retryBatches.keySet());
            List<Integer> shardKeys = new ArrayList<>(shardKeySet);
            Collections.sort(shardKeys);
            for (Integer shardKey : shardKeys) {
                if (remainingChangeSets <= 0 || remainingWork <= 0) {
                    break;
                }
                ReentrantLock lock = shardLocks.computeIfAbsent(shardKey, ignored -> new ReentrantLock());
                if (!lock.tryLock()) {
                    continue;
                }
                heldLocks.add(lock);
                List<ChangeSet> batch = drainShardBounded(
                        shardKey, remainingChangeSets, remainingWork);
                if (!batch.isEmpty()) {
                    batches.put(shardKey, batch);
                    remainingChangeSets -= batch.size();
                    remainingWork -= sumWriteWork(batch);
                }
            }
            if (batches.isEmpty()) {
                return;
            }
            // 落库前过滤墓碑实例变更，避免冲突幻影数据写入
            if (tombstonedInstances.estimatedSize() > 0) {
                batches.entrySet().removeIf(entry -> {
                    List<ChangeSet> filtered = filterTombstoned(entry.getValue());
                    if (filtered.isEmpty()) {
                        return true;
                    }
                    entry.setValue(filtered);
                    return false;
                });
                if (batches.isEmpty()) {
                    return;
                }
            }
            if (metrics != null) {
                metrics.writeBufferQueueDepth(queuedCount());
            }
            int batchSize = 0;
            for (List<ChangeSet> b : batches.values()) {
                batchSize += b.size();
            }
            // 单事务批量落库成功后按分片推进检查点并清理缓存；失败则退回分片级隔离路径
            try {
                sink.writeBatches(batches);
                for (Map.Entry<Integer, List<ChangeSet>> entry : batches.entrySet()) {
                    long maxLsn = maxLsn(entry.getValue());
                    recordFlushedCheckpoint(entry.getKey(), maxLsn);
                    evictFlushed(entry.getValue());
                }
                if (metrics != null) {
                    metrics.bufferFlushed(batchSize);
                }
                if (log.isDebugEnabled()) {
                    int workUnits = 0;
                    for (List<ChangeSet> b : batches.values()) {
                        workUnits += sumWriteWork(b);
                    }
                    log.debug("WriteBuffer 受控跨分片批量落库成功 shardCount={} batchSize={} workUnits={}",
                            batches.size(), batchSize, workUnits);
                }
            } catch (Exception error) {
                // MyBatis Sink 的跨分片事务失败后，按分片重新执行原有隔离逻辑。
                for (Map.Entry<Integer, List<ChangeSet>> entry : batches.entrySet()) {
                    flushBatch(entry.getKey(), entry.getValue());
                }
            }
        } catch (RuntimeException error) {
            for (Map.Entry<Integer, List<ChangeSet>> entry : batches.entrySet()) {
                retainForRetry(entry.getKey(), entry.getValue());
            }
            log.error("WriteBuffer 跨分片批次准备异常，数据已保全待重试 shardCount={} errorType={}",
                    batches.size(), error.getClass().getSimpleName(), error);
        } finally {
            for (int i = heldLocks.size() - 1; i >= 0; i--) {
                heldLocks.get(i).unlock();
            }
            if (metrics != null) {
                metrics.writeBufferLatency(System.nanoTime() - started);
            }
            synchronized (crossShardScheduleLock) {
                crossShardActiveFlushes.decrementAndGet();
            }
            // 仍有积压时根据水位立即调度下一批，否则按 linger 延迟调度
            if (queuedCount() > 0) {
                scheduleCrossShardFlush(
                        queuedCount() >= crossShardMaxChangeSets
                                || totalQueuedWork.get() >= crossShardMaxEntities
                                ? 0L : crossShardLingerMs);
            }
        }
    }

    /** 方法说明：优先取重试桶，再按同一分片队列 FIFO 取出受控批次。 */
    private List<ChangeSet> drainShardBounded(int shardKey, int maxChangeSets, int maxWork) {
        List<ChangeSet> batch = new ArrayList<>(maxChangeSets);
        int work = 0;
        List<ChangeSet> retry = retryBatches.remove(shardKey);
        if (retry != null && !retry.isEmpty()) {
            int taken = 0;
            while (taken < retry.size() && batch.size() < maxChangeSets) {
                ChangeSet next = retry.get(taken);
                int nextWork = estimateWriteWork(next);
                if (!batch.isEmpty() && work + nextWork > maxWork) {
                    break;
                }
                batch.add(next);
                work += nextWork;
                taken++;
            }
            if (taken < retry.size()) {
                retryBatches.put(shardKey, List.copyOf(retry.subList(taken, retry.size())));
            }
            totalQueued.addAndGet(-taken);
            totalQueuedWork.addAndGet(-work);
        }
        ShardQueue queue = shardQueues.get(shardKey);
        if (queue != null && batch.size() < maxChangeSets) {
            List<ChangeSet> drained = queue.drainBounded(
                    maxChangeSets - batch.size(), Math.max(0, maxWork - work), this::estimateWriteWork);
            batch.addAll(drained);
            int drainedWork = sumWriteWork(drained);
            totalQueued.addAndGet(-drained.size());
            totalQueuedWork.addAndGet(-drainedWork);
        }
        refreshBackpressureState(shardKey);
        return batch;
    }

    /** 方法说明：累计批次内全部 ChangeSet 的估算写入工作量。 */
    private int sumWriteWork(List<ChangeSet> batch) {
        int sum = 0;
        for (ChangeSet cs : batch) {
            sum += estimateWriteWork(cs);
        }
        return sum;
    }

    /** 方法说明：提取批次内最大的有效 WAL LSN，无有效 LSN 时返回 0。 */
    private static long maxLsn(List<ChangeSet> batch) {
        long max = 0L;
        for (ChangeSet cs : batch) {
            Long lsn = cs.getLsn();
            if (lsn != null && lsn > max) {
                max = lsn;
            }
        }
        return max;
    }

    /** 方法说明：估算一个 ChangeSet 对 MySQL 事务产生的控制更新和实体写入工作量。 */
    private int estimateWriteWork(ChangeSet changeSet) {
        return 6
                + changeSet.getNewTasks().size()
                + changeSet.getAuditEntries().size()
                + changeSet.getFormVarChanges().size()
                + changeSet.getScheduledJobChanges().size()
                + changeSet.getEventChanges().size()
                + changeSet.getTaskRelationChanges().size();
    }

    /** 方法说明：按分片锁串行刷写指定分片的一批变更集，保证 checkpoint 前缀不变量。 */
    public void flushShard(int shardKey) {
        ShardQueue queue = shardQueues.get(shardKey);
        if ((queue == null || queue.isEmpty()) && !retryBatches.containsKey(shardKey)) {
            return;
        }
        ReentrantLock lock = shardLocks.computeIfAbsent(shardKey, ignored -> new ReentrantLock());
        lock.lock();
        long started = System.nanoTime();
        List<ChangeSet> batch = new ArrayList<>();
        try {
            List<ChangeSet> retry = retryBatches.remove(shardKey);
            if (retry != null) {
                totalQueued.addAndGet(-retry.size());
                if (crossShardBatching) {
                    totalQueuedWork.addAndGet(-sumWriteWork(retry));
                }
                batch.addAll(retry);
            }
            // 一次 drain 全部待落库变更：flushSize 只作为立即触发阈值，不作为单批上限，
            // 高并发下同一分片尽量聚合成更大批次减少事务数和网络往返。
            if (queue != null) {
                List<ChangeSet> drained = queue.drain(queue.count());
                totalQueued.addAndGet(-drained.size());
                if (crossShardBatching) {
                    totalQueuedWork.addAndGet(-sumWriteWork(drained));
                }
                batch.addAll(drained);
            }
            refreshBackpressureState(shardKey);
            if (metrics != null) {
                metrics.writeBufferQueueDepth(queuedCount());
            }
            flushBatch(shardKey, batch, started);
        } catch (RuntimeException error) {
            // 防御兜底：已获得 WAL 确认的变更集绝不允许因意外异常被静默丢弃。
            // 立即放回重试桶并告警，由该分片的下一次事件驱动任务继续重试，任何情况下都不丢数据。
            if (!batch.isEmpty()) {
                retainForRetry(shardKey, batch);
                log.error("WriteBuffer 分片刷盘发生未预期异常，批次已保全待重试 shardKey={} batchSize={} errorType={} message={}",
                        shardKey, batch.size(), error.getClass().getSimpleName(), error.getMessage());
            }
        } finally {
            lock.unlock();
        }
    }

    /** 方法说明：刷写指定分片的一批变更集，失败时交给二分隔离逻辑。 */
    public void flushBatch(int shardKey, List<ChangeSet> batch) {
        flushBatch(shardKey, batch, System.nanoTime());
    }

    /** 方法说明：刷写指定分片的一批变更集，成功后以批次内最大 LSN 推进内存检查点。 */
    private void flushBatch(int shardKey, List<ChangeSet> batch, long started) {
        if (batch.isEmpty()) {
            return;
        }
        // 先过滤墓碑实例，再尝试刷盘；成功后推进检查点并清理缓存
        List<ChangeSet> liveBatch = filterTombstoned(batch);
        if (liveBatch.isEmpty()) {
            if (metrics != null) metrics.writeBufferLatency(System.nanoTime() - started);
            return;
        }
        try {
            sink.write(shardKey, liveBatch);
            long maxLsn = maxLsn(liveBatch);
            recordFlushedCheckpoint(shardKey, maxLsn);
            if (metrics != null) {
                metrics.bufferFlushed(liveBatch.size());
            }
            evictFlushed(liveBatch);
            log.debug("WriteBuffer 批量落库成功 shardKey={} batchSize={} maxLsn={}", shardKey, liveBatch.size(), maxLsn);
        } catch (Exception error) {
            // 乐观锁竞争属于预期业务冲突，二分确认后收敛而不进死信
            if (isExpectedConflict(error)) {
                log.debug("WriteBuffer 检测到预期乐观锁冲突，按业务竞争收敛而不进入死信 shardKey={} batchSize={} errorType={} message={}",
                        shardKey, liveBatch.size(), error.getClass().getSimpleName(), error.getMessage());
                bisectAndAcknowledgeExpectedConflict(shardKey, liveBatch, error);
                return;
            }
            if (metrics != null) {
                metrics.bufferFlushFailed();
            }
            // 瞬时存储故障保留批次等待重试；不可重试错误进入二分隔离
            if (isRetryable(error)) {
                retainForRetry(shardKey, liveBatch);
                log.warn("WriteBuffer 遇到瞬时存储故障，保留批次等待重试 shardKey={} batchSize={} errorType={}",
                        shardKey, liveBatch.size(), error.getClass().getSimpleName());
                return;
            }
            log.error("WriteBuffer 批量落库失败，开始二分隔离 shardKey={} batchSize={} errorType={} message={}",
                    shardKey, liveBatch.size(), error.getClass().getSimpleName(), error.getMessage());
            bisectAndIsolate(shardKey, liveBatch, error);
        } finally {
            if (metrics != null) metrics.writeBufferLatency(System.nanoTime() - started);
        }
    }

    /** 方法说明：把已从队列取出的批次放入重试桶，并同步全局积压和高水位状态。 */
    private void retainForRetry(int shardKey, List<ChangeSet> batch) {
        if (batch.isEmpty()) {
            return;
        }
        retryBatches.merge(shardKey, List.copyOf(batch), (existing, next) -> {
            List<ChangeSet> merged = new ArrayList<>(existing.size() + next.size());
            merged.addAll(existing);
            merged.addAll(next);
            return List.copyOf(merged);
        });
        totalQueued.addAndGet(batch.size());
        if (crossShardBatching) {
            totalQueuedWork.addAndGet(sumWriteWork(batch));
        }
        refreshBackpressureState(shardKey);
    }

    /** 方法说明：区分瞬时数据库故障与重复键/版本冲突等不可重试坏变更。 */
    private boolean isRetryable(Throwable error) {
        Throwable current = error;
        while (current != null) {
            if (current instanceof RetryableStorageException
                    || current instanceof org.springframework.dao.TransientDataAccessException
                    || current instanceof SQLTransientException) {
                return true;
            }
            current = current.getCause();
        }
        return false;
    }

    /** 方法说明：识别任务/节点 CAS 竞争，避免把并发下的正常失败误判为不可恢复坏数据；
     *  跨实例 businessKey 唯一键冲突不属于可静默忽略的普通 CAS，必须进入死信隔离并触发幻影缓存补偿。 */
    private boolean isExpectedConflict(Throwable error) {
        if (extractBusinessKeyConflict(error) != null) {
            return false;
        }
        Throwable current = error;
        while (current != null) {
            if (current instanceof MyBatisStorageSink.OptimisticConflictException) {
                return true;
            }
            current = current.getCause();
        }
        return false;
    }

    /** 方法说明：注入跨实例 businessKey 异步刷盘冲突补偿监听器（用于清理失败方本机幻影实例缓存）。 */
    public void setBusinessKeyConflictListener(
            BiConsumer<ChangeSet, MyBatisStorageSink.BusinessKeyConflictException> listener) {
        this.businessKeyConflictListener = listener;
    }

    /** 方法说明：判断实例是否已因 businessKey 冲突进入墓碑隔离态。 */
    public boolean isTombstoned(long instanceId) {
        return tombstonedInstances.getIfPresent(instanceId) != null;
    }

    /** 方法说明：将竞争失败的幻影实例标记为墓碑，阻止后续已提交或待提交变更落库形成孤儿脏数据。 */
    public void markTombstoned(long instanceId, String businessKey, Long ownerInstanceId, String reason) {
        if (instanceId <= 0L) {
            return;
        }
        String effectiveReason = reason == null ? "businessKey conflict" : reason;
        tombstonedInstances.put(instanceId, new TombstoneInfo(businessKey, ownerInstanceId, effectiveReason));
    }

    /** 方法说明：过滤掉属于墓碑隔离态实例的 ChangeSet，将其转入死信并触发冲突补偿监听。 */
    private List<ChangeSet> filterTombstoned(List<ChangeSet> batch) {
        if (batch.isEmpty() || tombstonedInstances.estimatedSize() == 0) {
            return batch;
        }
        List<ChangeSet> live = null;
        for (int i = 0; i < batch.size(); i++) {
            ChangeSet cs = batch.get(i);
            Long instanceId = cs.getInstanceId();
            TombstoneInfo tombstone = instanceId == null ? null : tombstonedInstances.getIfPresent(instanceId);
            if (tombstone == null) {
                if (live != null) {
                    live.add(cs);
                }
                continue;
            }
            if (live == null) {
                live = new ArrayList<>(batch.subList(0, i));
            }
            quarantineTombstonedChangeSet(cs, tombstone);
        }
        return live == null ? batch : live;
    }

    /** 方法说明：隔离单个墓碑实例变更：写死信、清理缓存、记录指标并回调业务键冲突监听器。 */
    private void quarantineTombstonedChangeSet(ChangeSet cs, TombstoneInfo tombstone) {
        String detail = "instance tombstoned due to businessKey conflict: " + tombstone.reason();
        log.warn("拦截已进入墓碑隔离态幻影实例的后续变更 instanceId={} lsn={} businessKey={}",
                cs.getInstanceId(), cs.getLsn(), tombstone.businessKey());
        sink.moveToDeadLetter(cs, detail);
        evictFlushed(List.of(cs));
        if (metrics != null) {
            metrics.deadLettered();
        }
        BiConsumer<ChangeSet, MyBatisStorageSink.BusinessKeyConflictException> listener =
                this.businessKeyConflictListener;
        if (listener != null) {
            try {
                listener.accept(cs, new MyBatisStorageSink.BusinessKeyConflictException(
                        tombstone.businessKey(), tombstone.ownerInstanceId(), cs.getInstanceId(), detail));
            } catch (RuntimeException compensationError) {
                log.error("执行墓碑后续变更补偿清理异常 instanceId={}", cs.getInstanceId(), compensationError);
            }
        }
    }

    /** 方法说明：墓碑实例 conflict 摘要，记录 businessKey 归属实例与隔离原因。 */
    private record TombstoneInfo(String businessKey, Long ownerInstanceId, String reason) {}

    /** 方法说明：沿异常原因链查找 businessKey 唯一键冲突异常，未找到返回 null。 */
    private MyBatisStorageSink.BusinessKeyConflictException extractBusinessKeyConflict(Throwable error) {
        Throwable current = error;
        while (current != null) {
            if (current instanceof MyBatisStorageSink.BusinessKeyConflictException conflict) {
                return conflict;
            }
            current = current.getCause();
        }
        return null;
    }

    /** 方法说明：二分定位冲突 ChangeSet，避免同批次正常变更被误丢弃。 */
    private void bisectAndAcknowledgeExpectedConflict(int shardKey, List<ChangeSet> batch, Exception originalError) {
        if (batch.size() == 1) {
            ChangeSet conflict = batch.getFirst();
            sink.acknowledgeExpectedConflict(shardKey, conflict, originalError.getMessage());
            evictFlushed(List.of(conflict));
            return;
        }
        flushInHalves(shardKey, batch);
    }

    /** 方法说明：二分递归——失败批次拆成两半各自重试，缩小冲突/坏数据的定位范围。 */
    private void flushInHalves(int shardKey, List<ChangeSet> batch) {
        int mid = batch.size() / 2;
        flushBatch(shardKey, new ArrayList<>(batch.subList(0, mid)));
        flushBatch(shardKey, new ArrayList<>(batch.subList(mid, batch.size())));
    }

    /** 方法说明：批量落库成功后清理对应实例的运行时状态缓存，DB 已包含最新变更。 */
    private void evictFlushed(List<ChangeSet> batch) {
        if (pendingChangeStore == null) {
            return;
        }
        for (ChangeSet changeSet : batch) {
            Long lsn = changeSet.getLsn();
            if (lsn == null) {
                pendingChangeStore.evict(changeSet.getInstanceId());
            } else {
                pendingChangeStore.evict(changeSet.getInstanceId(), lsn);
            }
        }
    }

    /** 方法说明：以本批次已提交的最大 LSN 推进内存检查点，不再回查 DB（避免每批次一次额外 SELECT）。 */
    private void recordFlushedCheckpoint(int shardKey, long maxLsn) {
        if (maxLsn > 0L) {
            flushedCheckpoints.merge(shardKey, maxLsn, Math::max);
        }
    }

    /** 方法说明：按所有已观察分片 checkpoint 回收 WAL 安全前缀，失败只跳过本轮不影响写入。
     *
     * GC 检查点严格来自 DB（sink.lastCheckpoint 读取 shard_flush_offset 表），
     * 不信任内存 flushedCheckpoints 的历史值，防止任何内存/DB 分歧导致误删未落库记录。
     * 内存 flushedCheckpoints 仅用于减少 selectUnflushedShardKeys 的遍历范围。 */
    private void garbageCollectWal() {
        WalRepository repository = walRepository;
        if (repository == null || !repository.supportsGarbageCollection()) {
            return;
        }
        try {
            // 只从 DB 重建检查点，不使用历史内存值
            Map<Integer, Long> dbCheckpoints = new HashMap<>();
            for (Integer shardKey : repository.selectUnflushedShardKeys()) {
                long checkpoint = sink.lastCheckpoint(shardKey);
                if (checkpoint > 0L) {
                    dbCheckpoints.merge(shardKey, checkpoint, Math::max);
                }
            }
            if (dbCheckpoints.isEmpty()) {
                return;
            }
            long removed = repository.garbageCollect(Map.copyOf(dbCheckpoints));
            if (removed > 0L) {
                log.debug("本地 WAL 安全 GC 完成 removedRecords={} checkpointShards={}",
                        removed, dbCheckpoints.size());
            }
        } catch (RuntimeException error) {
            log.warn("本轮本地 WAL GC 跳过，等待下一周期重试 errorType={} message={}",
                    error.getClass().getSimpleName(), error.getMessage());
        }
    }

    /** 方法说明：递归拆分失败批次，定位坏变更集并写入死信；若为 businessKey 冲突则同步触发本机幻影缓存补偿。 */
    private void bisectAndIsolate(int shardKey, List<ChangeSet> batch, Exception originalError) {
        if (batch.size() == 1) {
            ChangeSet conflict = batch.getFirst();
            log.error("ChangeSet 被隔离到死信 shardKey={} lsn={} instanceId={} error={}",
                    shardKey, conflict.getLsn(), conflict.getInstanceId(), originalError.getMessage());
            sink.moveToDeadLetter(conflict, originalError.getMessage());
            evictFlushed(List.of(conflict));
            if (metrics != null) {
                metrics.deadLettered();
            }
            MyBatisStorageSink.BusinessKeyConflictException bkConflict = extractBusinessKeyConflict(originalError);
            if (bkConflict != null) {
                Long rejectedId = bkConflict.rejectedInstanceId() != null
                        ? bkConflict.rejectedInstanceId() : conflict.getInstanceId();
                if (rejectedId != null) {
                    markTombstoned(rejectedId, bkConflict.businessKey(),
                            bkConflict.ownerInstanceId(), bkConflict.getMessage());
                }
                BiConsumer<ChangeSet, MyBatisStorageSink.BusinessKeyConflictException> listener =
                        this.businessKeyConflictListener;
                if (listener != null) {
                    try {
                        listener.accept(conflict, bkConflict);
                    } catch (RuntimeException compensationError) {
                        log.error("执行 businessKey 冲突幻影缓存补偿异常 businessKey={} rejectedInstanceId={}",
                                bkConflict.businessKey(), bkConflict.rejectedInstanceId(), compensationError);
                    }
                }
            }
            return;
        }
        flushInHalves(shardKey, batch);
    }

    @Override
    /** 方法说明：停止刷盘线程并尽量刷新各分片剩余变更。 */
    public void close() {
        synchronized (crossShardScheduleLock) {
            if (crossShardFuture != null) {
                crossShardFuture.cancel(false);
                crossShardFuture = null;
            }
        }
        while (crossShardActiveFlushes.get() > 0) {
            Thread.yield();
        }
        flushCrossShardBatch();
        flushSchedules.values().forEach(schedule -> {
            synchronized (schedule) {
                if (schedule.future != null) {
                    schedule.future.cancel(false);
                    schedule.future = null;
                }
            }
        });
        shardQueues.keySet().forEach(this::flushShard);
        retryBatches.keySet().forEach(this::flushShard);
        garbageCollectWal();
        flushScheduler.shutdown();
        try {
            flushScheduler.awaitTermination(1, TimeUnit.SECONDS);
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
        }
    }

    /** 方法说明：返回当前尚未执行的分片刷盘任务数，仅供性能测试观测调度开销。 */
    int pendingFlushTaskCount() {
        int pending = 0;
        for (FlushSchedule schedule : flushSchedules.values()) {
            synchronized (schedule) {
                if (schedule.future != null && !schedule.future.isDone()) {
                    pending++;
                }
            }
        }
        synchronized (crossShardScheduleLock) {
            if (crossShardFuture != null && !crossShardFuture.isDone()) {
                pending++;
            }
        }
        return pending;
    }

    /** 方法说明：封装分片队列和原子计数器，避免 LinkedBlockingQueue.size() 的 O(n) 遍历。 */
    private static final class ShardQueue {
        private final BlockingQueue<ChangeSet> queue;
        private final AtomicInteger count = new AtomicInteger(0);

        /** 方法说明：创建指定容量且自带原子计数的分片队列。 */
        private ShardQueue(int capacity) {
            this.queue = new ArrayBlockingQueue<>(capacity);
        }

        /** 方法说明：非阻塞入队 ChangeSet，队满时返回拒绝结果。 */
        OfferResult offer(ChangeSet changeSet) {
            if (queue.offer(changeSet)) {
                count.incrementAndGet();
                return OfferResult.ACCEPTED;
            }
            return OfferResult.REJECTED_FULL;
        }

        /** 方法说明：返回当前队列中的变更数量。 */
        int count() {
            return count.get();
        }

        /** 方法说明：判断队列是否为空。 */
        boolean isEmpty() {
            return count.get() == 0;
        }

        /** 方法说明：最多取出指定数量的变更并同步扣减计数。 */
        List<ChangeSet> drain(int max) {
            List<ChangeSet> batch = new ArrayList<>(max);
            int drained = queue.drainTo(batch, max);
            count.addAndGet(-drained);
            return batch;
        }

        /** 方法说明：按记录数和估算工作量有序取数，避免单个跨分片事务过大。 */
        List<ChangeSet> drainBounded(int max, int maxWork, ToIntFunction<ChangeSet> workEstimator) {
            List<ChangeSet> batch = new ArrayList<>(max);
            int work = 0;
            while (batch.size() < max) {
                ChangeSet next = queue.peek();
                if (next == null) {
                    break;
                }
                int nextWork = workEstimator.applyAsInt(next);
                if (!batch.isEmpty() && work + nextWork > maxWork) {
                    break;
                }
                ChangeSet polled = queue.poll();
                if (polled == null) {
                    break;
                }
                batch.add(polled);
                work += nextWork;
            }
            count.addAndGet(-batch.size());
            return batch;
        }
    }

    /** 方法说明：保存单分片刷盘任务状态，避免重复任务和同分片并发刷写。 */
    private static final class FlushSchedule {
        private ScheduledFuture<?> future;
        private boolean running;
        private boolean backpressured;
    }

    /** 有界写缓冲区的入队结果，调用方必须处理拒绝而不能静默丢弃。 */
    public enum OfferResult {
        ACCEPTED,
        REJECTED_FULL
    }
}
