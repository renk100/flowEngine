/** 模块说明：本地优先幂等存储——进程内 Caffeine 作为 L2 缓存，Redis 仍为跨节点唯一事实源。 */
package com.workflow.infra.idempotent;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.workflow.api.dto.ApiResponse;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Optional;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import com.workflow.infra.redis.RedisAsyncWriter;
import tools.jackson.databind.ObjectMapper;


/**
 * 本地优先幂等存储。
 *
 * 设计说明：
 * - 每命令仍一次 Redis 原子抢占（getOrCreateProcessing EVAL，跨节点互斥必需）；
 *   固化结果（markSucceeded/markFailed）改为：本地缓存立即可见 + 有界队列异步批量
 *   刷 Redis（单写者 drain 批量 SET，Lettuce 共享连接自动管道化，不逐条阻塞热路径）。
 * - 同节点重试直接命中本地缓存（PROCESSING/SUCCEEDED/FAILED 均可），零 Redis 往返。
 * - 正确性：PROCESSING 记录的 TTL 覆盖异步刷盘窗口——跨节点重试在窗口内命中
 *   PROCESSING（WF-1052 可重试），不会穿透执行；进程重启后本地清空，Redis 为准。
 * - 集群兼容：全部命令均为单 key 操作（EVAL/SET/DEL），redis-cluster 安全。
 */
public final class LocalFirstIdempotencyStore implements IdempotencyStore, AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(LocalFirstIdempotencyStore.class);
    private static final int BATCH_SIZE = 200;
    private static final long REMOTE_COOLDOWN_NANOS = TimeUnit.SECONDS.toNanos(5);

    private final IdempotencyStore delegate;
    private final Cache<String, IdempotencyRecord> local;
    private final ArrayBlockingQueue<EnqueuedWrite> pendingWrites;
    private final AtomicBoolean running = new AtomicBoolean(true);
    private final Thread writerThread;
    private final RedisAsyncWriter asyncWriter;
    private final ObjectMapper objectMapper;
    private volatile long skipRemoteUntilNanos;

    /** 方法说明：创建本地优先幂等存储，本地缓存容量与 TTL 可配，异步写队列有界。 */
    public LocalFirstIdempotencyStore(IdempotencyStore delegate, int maxLocalEntries, Duration localTtl,
                                      int writeQueueCapacity) {
        this(delegate, maxLocalEntries, localTtl, writeQueueCapacity, null, null);
    }

    /** 方法说明：创建本地优先幂等存储；传入异步写器与序列化器后，结果固化走原生异步批量写。 */
    public LocalFirstIdempotencyStore(IdempotencyStore delegate, int maxLocalEntries, Duration localTtl,
                                      int writeQueueCapacity,
                                      RedisAsyncWriter asyncWriter,
                                      ObjectMapper objectMapper) {
        if (delegate == null) {
            throw new IllegalArgumentException("delegate is required");
        }
        this.delegate = delegate;
        this.asyncWriter = asyncWriter;
        this.objectMapper = objectMapper == null ? tools.jackson.databind.json.JsonMapper.builder().findAndAddModules().build() : objectMapper;
        this.local = Caffeine.newBuilder()
                .maximumSize(maxLocalEntries)
                .expireAfterWrite(localTtl)
                .build();
        this.pendingWrites = new ArrayBlockingQueue<>(writeQueueCapacity);
        this.writerThread = new Thread(this::drainWrites, "idempotency-write-batcher");
        this.writerThread.setDaemon(true);
        this.writerThread.start();
    }

    @Override
    /** 方法说明：本地优先读取幂等记录，未命中且远端未熔断时回退 Redis。 */
    public Optional<IdempotencyRecord> get(String commandId) {
        IdempotencyRecord localRecord = local.getIfPresent(commandId);
        if (localRecord != null) {
            return Optional.of(localRecord);
        }
        if (isRemoteCoolingDown()) {
            return Optional.empty();
        }
        try {
            Optional<IdempotencyRecord> result = delegate.get(commandId);
            result.ifPresent(record -> local.put(commandId, record));
            return result;
        } catch (RuntimeException remoteUnavailable) {
            markRemoteUnavailable("get", remoteUnavailable);
            return Optional.empty();
        }
    }

    @Override
    /** 方法说明：本地命中直接返回；未命中走 Redis 原子抢占并回填本地缓存。
     * Redis 不可用或冷却期内退化为"本机 Caffeine 原子抢占"，避免每命令重复等待超时或重入穿透。 */
    public Optional<IdempotencyRecord> getOrCreateProcessing(String commandId, String payloadHash, Duration ttl) {
        IdempotencyRecord localRecord = local.getIfPresent(commandId);
        if (localRecord != null) {
            return Optional.of(localRecord);
        }
        if (isRemoteCoolingDown()) {
            return Optional.ofNullable(local.asMap().putIfAbsent(
                    commandId, new IdempotencyRecord(payloadHash, IdempotencyStatus.PROCESSING, null)));
        }
        Optional<IdempotencyRecord> result;
        try {
            result = delegate.getOrCreateProcessing(commandId, payloadHash, ttl);
        } catch (RuntimeException remoteUnavailable) {
            markRemoteUnavailable("getOrCreateProcessing", remoteUnavailable);
            return Optional.ofNullable(local.asMap().putIfAbsent(
                    commandId, new IdempotencyRecord(payloadHash, IdempotencyStatus.PROCESSING, null)));
        }
        result.ifPresentOrElse(record -> local.put(commandId, record),
                () -> local.put(commandId, new IdempotencyRecord(payloadHash, IdempotencyStatus.PROCESSING, null)));
        return result;
    }

    @Override
    /** 方法说明：Redis 原子抢占；不可用或冷却期内退化为本机缓存抢占。 */
    public boolean putProcessingIfAbsent(String commandId, String payloadHash, Duration ttl) {
        if (local.getIfPresent(commandId) != null) {
            return false;
        }
        if (isRemoteCoolingDown()) {
            return local.asMap().putIfAbsent(
                    commandId, new IdempotencyRecord(payloadHash, IdempotencyStatus.PROCESSING, null)) == null;
        }
        try {
            boolean acquired = delegate.putProcessingIfAbsent(commandId, payloadHash, ttl);
            if (acquired) {
                local.put(commandId, new IdempotencyRecord(payloadHash, IdempotencyStatus.PROCESSING, null));
            }
            return acquired;
        } catch (RuntimeException remoteUnavailable) {
            markRemoteUnavailable("putProcessingIfAbsent", remoteUnavailable);
            return local.asMap().putIfAbsent(
                    commandId, new IdempotencyRecord(payloadHash, IdempotencyStatus.PROCESSING, null)) == null;
        }
    }

    @Override
    /** 方法说明：本地立即固化（同节点重试零往返），Redis 由异步批量写者落盘。 */
    public void markSucceeded(String commandId, String payloadHash, ApiResponse<?> response, Duration ttl) {
        local.put(commandId, new IdempotencyRecord(payloadHash, IdempotencyStatus.SUCCEEDED, response));
        if (isRemoteCoolingDown()) {
            return;
        }
        enqueue(EnqueuedWrite.of(commandId, payloadHash, response, ttl, false,
                RedisIdempotencyStore.serializeRecord(payloadHash, IdempotencyStatus.SUCCEEDED, response, objectMapper)));
    }

    /** 方法说明：记录命令失败结果：本地立即可见并入队异步同步到 Redis。 */
    @Override
    public void markFailed(String commandId, String payloadHash, ApiResponse<?> response, Duration ttl) {
        local.put(commandId, new IdempotencyRecord(payloadHash, IdempotencyStatus.FAILED, response));
        if (isRemoteCoolingDown()) {
            return;
        }
        enqueue(EnqueuedWrite.of(commandId, payloadHash, response, ttl, true,
                RedisIdempotencyStore.serializeRecord(payloadHash, IdempotencyStatus.FAILED, response, objectMapper)));
    }

    /** 方法说明：删除本地幂等记录并同步删除 Redis 记录，远端异常时进入冷却降级。 */
    @Override
    public void delete(String commandId) {
        local.invalidate(commandId);
        if (isRemoteCoolingDown()) {
            return;
        }
        try {
            delegate.delete(commandId);
        } catch (RuntimeException remoteUnavailable) {
            markRemoteUnavailable("delete", remoteUnavailable);
        }
    }

    /** 方法说明：判断 Redis 是否处于不可用冷却期内。 */
    private boolean isRemoteCoolingDown() {
        return System.nanoTime() < skipRemoteUntilNanos;
    }

    /** 方法说明：标记 Redis 不可用并进入 5 秒冷却期，仅在首次进入时输出告警日志。 */
    private void markRemoteUnavailable(String op, RuntimeException error) {
        long now = System.nanoTime();
        long previousUntil = skipRemoteUntilNanos;
        skipRemoteUntilNanos = now + REMOTE_COOLDOWN_NANOS;
        if (now >= previousUntil) {
            log.warn("幂等 Redis 不可用（op={}），降级本机 L2 缓存并冷却 5s error={}", op, error.getMessage());
        }
    }

    /** 方法说明：入队异步写；队列满时同步兜底（异常高水位才让调用方承担一次 Redis RTT）。 */
    private void enqueue(EnqueuedWrite write) {
        if (!pendingWrites.offer(write)) {
            log.warn("幂等异步写队列已满，同步兜底 commandId={}", write.commandId);
            apply(write);
        }
    }

    /** 方法说明：批量 drain 并以原生 Lettuce 异步命令 fire-and-forget 刷 Redis。
     * 幂等记录是结果缓存（PROCESSING 记录的 TTL 已覆盖刷盘窗口），异步失败只影响
     * 跨节点重试的缓存命中，不影响本节点正确性；逐条同步 SET（~12ms RTT）在命令
     * 并发下会积压队列触发同步兜底，实测不可行。 */
    private void drainWrites() {
        Deque<EnqueuedWrite> batch = new ArrayDeque<>(BATCH_SIZE);
        while (running.get() || !pendingWrites.isEmpty()) {
            try {
                EnqueuedWrite first = pendingWrites.poll(100, TimeUnit.MILLISECONDS);
                if (first == null) {
                    continue;
                }
                batch.add(first);
                pendingWrites.drainTo(batch, BATCH_SIZE - 1);
                if (isRemoteCoolingDown()) {
                    batch.clear();
                    continue;
                }
                if (asyncWriter != null) {
                    try {
                        // 独立连接 + 原生 Lettuce 异步命令 fire-and-forget：幂等记录是结果缓存
                        // （PROCESSING 记录的 TTL 已覆盖刷盘窗口），异步失败只影响跨节点重试的
                        // 缓存命中，不影响本节点正确性。TTL 必须与原同步路径一致，防止键无限累积。
                        for (EnqueuedWrite write : batch) {
                            asyncWriter.set(RedisIdempotencyStore.keyOf(write.commandId), write.serialized, write.ttl);
                        }
                    } catch (RuntimeException error) {
                        markRemoteUnavailable("asyncBatchSet", error);
                    }
                } else {
                    for (EnqueuedWrite write : batch) {
                        apply(write);
                    }
                }
                batch.clear();
            } catch (InterruptedException error) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    /** 方法说明：将队列表项同步应用于底层幂等存储，失败时标记 Redis 不可用。 */
    private void apply(EnqueuedWrite write) {
        if (isRemoteCoolingDown()) {
            return;
        }
        try {
            if (write.failed) {
                delegate.markFailed(write.commandId, write.payloadHash, write.response, write.ttl);
            } else {
                delegate.markSucceeded(write.commandId, write.payloadHash, write.response, write.ttl);
            }
        } catch (RuntimeException error) {
            markRemoteUnavailable("applyWrite", error);
        }
    }

    /** 方法说明：停止异步写线程并等待其退出，避免关闭后继续写 Redis。 */
    @Override
    public void close() {
        running.set(false);
        writerThread.interrupt();
        try {
            writerThread.join(2000);
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
        }
    }

    private record EnqueuedWrite(String commandId, String payloadHash, ApiResponse<?> response,
                                 Duration ttl, boolean failed, String serialized) {
        /** 方法说明：构造待异步写入 Redis 的幂等记录条目。 */
        static EnqueuedWrite of(String commandId, String payloadHash, ApiResponse<?> response,
                                Duration ttl, boolean failed, String serialized) {
            return new EnqueuedWrite(commandId, payloadHash, response, ttl, failed, serialized);
        }
    }
}