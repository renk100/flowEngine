/** 模块说明：本地优先、异步刷新远端路由索引，避免 Redis RTT 占用流程 Worker。 */
package com.workflow.resolver;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import com.workflow.runtime.metrics.EngineMetrics;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.ArrayList;
import java.util.ArrayDeque;
import com.workflow.infra.redis.RedisAsyncWriter;


/**
 * 路由索引装饰器。
 *
 * <p>写入顺序为“本地缓存先可见、远端 Redis 后刷新”。本地缓存保证同一节点在 WAL
 * durable ACK 后可以立即按任务 ID 路由；Redis 仍是跨节点共享索引。远端更新失败会
 * 在后台重试，队列满时才同步兜底，避免无界堆积和数据静默丢失。</p>
 *
 * <p>路由索引是可重建派生数据，不是业务事实源；业务事实已经在 WAL 中按流程实例顺序
 * 持久化。进程重启后，远端索引未完成的窗口由数据库回填和后续 WAL/恢复流程修复。</p>
 *
 * <p>依赖说明：Caffeine 用于有界本地缓存，JDK 有界队列和线程池用于异步刷新，远端
 * 实现可以是 RedisRouteIndex 或其他 RouteIndex。</p>
 */
public final class AsyncRouteIndex implements RouteIndex, AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(AsyncRouteIndex.class);
    private static final long RETRY_DELAY_MS = 20L;

    private final RouteIndex delegate;
    private final Cache<Long, RouteInfo> taskRoutes;
    private final Cache<Long, List<Long>> activeNodes;
    private final ArrayBlockingQueue<RouteUpdate> updates;
    private final ExecutorService workers;
    private final AtomicBoolean running = new AtomicBoolean(true);
    private final EngineMetrics metrics;
    /** 独立连接的 Redis 异步写器（专用连接，不被共享连接串行化）。 */
    private final RedisAsyncWriter asyncWriter;
    /** 单轮 drain 批量上限。 */
    private static final int DRAIN_BATCH_SIZE = 200;

    /** 方法说明：创建本地优先路由索引，异步刷新线程数建议保持为 1 以保留更新顺序。 */
    public AsyncRouteIndex(RouteIndex delegate, long maximumEntries, Duration ttl,
                           int workerCount, int queueCapacity) {
        this(delegate, maximumEntries, ttl, workerCount, queueCapacity, null, null);
    }

    /** 方法说明：创建带 Redis/本地缓存归因指标的异步路由索引。 */
    public AsyncRouteIndex(RouteIndex delegate, long maximumEntries, Duration ttl,
                           int workerCount, int queueCapacity, EngineMetrics metrics) {
        this(delegate, maximumEntries, ttl, workerCount, queueCapacity, metrics, null);
    }

    /** 方法说明：创建带 Redis/本地缓存归因指标与独立异步写器的路由索引。 */
    public AsyncRouteIndex(RouteIndex delegate, long maximumEntries, Duration ttl,
                           int workerCount, int queueCapacity, EngineMetrics metrics,
                           RedisAsyncWriter asyncWriter) {
        if (delegate == null) {
            throw new IllegalArgumentException("delegate is required");
        }
        if (maximumEntries <= 0 || ttl == null || ttl.isZero() || ttl.isNegative()
                || workerCount <= 0 || queueCapacity <= 0) {
            throw new IllegalArgumentException("route index cache and queue settings must be positive");
        }
        this.delegate = delegate;
        this.metrics = metrics;
        this.asyncWriter = asyncWriter;
        this.taskRoutes = Caffeine.newBuilder()
                .maximumSize(maximumEntries)
                .expireAfterAccess(ttl)
                .build();
        this.activeNodes = Caffeine.newBuilder()
                .maximumSize(maximumEntries)
                .expireAfterAccess(ttl)
                .build();
        this.updates = new ArrayBlockingQueue<>(queueCapacity);
        AtomicInteger threadSequence = new AtomicInteger();
        ThreadFactory threadFactory = runnable -> {
            Thread thread = new Thread(runnable,
                    "workflow-route-index-" + threadSequence.incrementAndGet());
            thread.setDaemon(true);
            return thread;
        };
        this.workers = Executors.newFixedThreadPool(workerCount, threadFactory);
        for (int i = 0; i < workerCount; i++) {
            workers.execute(this::drainUpdates);
        }
    }

    @Override
    /** 方法说明：优先读取本地路由，未命中才访问 Redis 并回填本地缓存。 */
    public Optional<RouteInfo> getTaskRoute(Long taskId) {
        if (taskId == null) {
            return Optional.empty();
        }
        RouteInfo local = taskRoutes.getIfPresent(taskId);
        if (local != null) {
            if (metrics != null) metrics.routeLocalHit();
            return Optional.of(local);
        }
        Optional<RouteInfo> remote;
        try {
            if (metrics != null) metrics.routeRemoteRead();
            remote = delegate.getTaskRoute(taskId);
        } catch (RuntimeException error) {
            // 路由索引是可重建派生数据：远端不可用时降级为空，由解析器回源数据库，避免单点故障导致审批 500
            if (metrics != null) metrics.routeFailure();
            log.debug("路由索引远端任务路由读取失败，回退数据库兜底 taskId={} error={}",
                    taskId, error.getMessage());
            return Optional.empty();
        }
        remote.ifPresent(route -> taskRoutes.put(taskId, route));
        return remote;
    }

    @Override
    /** 方法说明：先发布本地路由，再将 Redis 更新放入有界队列。 */
    public void putTaskRoute(Long taskId, RouteInfo routeInfo) {
        if (taskId == null || routeInfo == null) {
            throw new IllegalArgumentException("taskId and routeInfo are required");
        }
        taskRoutes.put(taskId, routeInfo);
        enqueueOrSynchronouslyFlush(new TaskRouteUpdate(taskId, routeInfo));
    }

    @Override
    /** 方法说明：优先读取本地活动节点集合，未命中才访问远端并回填。 */
    public List<Long> getActiveNodes(Long instanceId) {
        if (instanceId == null) {
            return List.of();
        }
        List<Long> local = activeNodes.getIfPresent(instanceId);
        if (local != null) {
            if (metrics != null) metrics.routeLocalHit();
            return local;
        }
        List<Long> remote;
        try {
            if (metrics != null) metrics.routeRemoteRead();
            remote = delegate.getActiveNodes(instanceId);
        } catch (RuntimeException error) {
            // 远端不可用时降级为空集合，调用方（解析器/查询接口）按既有逻辑回源数据库
            if (metrics != null) metrics.routeFailure();
            log.debug("路由索引远端活动节点读取失败，回退数据库兜底 instanceId={} error={}",
                    instanceId, error.getMessage());
            return List.of();
        }
        if (remote != null && !remote.isEmpty()) {
            activeNodes.put(instanceId, List.copyOf(remote));
        }
        return remote == null ? List.of() : remote;
    }

    @Override
    /** 方法说明：本地立即更新活动节点集合，远端更新异步执行。 */
    public void putActiveNode(Long instanceId, Long nodeId) {
        if (instanceId == null || nodeId == null) {
            throw new IllegalArgumentException("instanceId and nodeId are required");
        }
        activeNodes.asMap().compute(instanceId, (ignored, current) -> {
            ArrayList<Long> values = new ArrayList<>(current == null ? List.of() : current);
            if (!values.contains(nodeId)) {
                values.add(nodeId);
            }
            return List.copyOf(values);
        });
        enqueueOrSynchronouslyFlush(new ActiveNodeUpdate(instanceId, nodeId));
    }

    @Override
    /** 方法说明：本地立即移除活动节点（节点终态），远端 SREM 异步执行——防止集合只增不减。 */
    public void removeActiveNode(Long instanceId, Long nodeId) {
        if (instanceId == null || nodeId == null) {
            return;
        }
        activeNodes.asMap().computeIfPresent(instanceId, (ignored, current) -> {
            ArrayList<Long> values = new ArrayList<>(current);
            values.remove(nodeId);
            return List.copyOf(values);
        });
        enqueueOrSynchronouslyFlush(new ActiveNodeRemoveUpdate(instanceId, nodeId));
    }

    @Override
    /** 方法说明：本地清空实例活动节点（实例终态），远端 DEL 异步执行——回收 Redis 集合键。 */
    public void clearActiveNodes(Long instanceId) {
        if (instanceId == null) {
            return;
        }
        activeNodes.invalidate(instanceId);
        enqueueOrSynchronouslyFlush(new ActiveNodesClearUpdate(instanceId));
    }

    @Override
    /** 方法说明：移除单个任务路由（本地失效 + 异步清理远端路由键）。 */
    public void removeTaskRoute(Long taskId) {
        if (taskId == null) {
            return;
        }
        taskRoutes.invalidate(taskId);
        enqueueOrSynchronouslyFlush(new TaskRouteRemoveUpdate(taskId));
    }

    @Override
    /** 方法说明：按实例级联摘除本地与远端已知的全部任务路由及活动节点集合（businessKey 冲突等隔离场景）。 */
    public void clearInstanceRoutes(Long instanceId) {
        if (instanceId == null) {
            return;
        }
        List<Long> matchingTaskIds = new ArrayList<>();
        taskRoutes.asMap().forEach((taskId, routeInfo) -> {
            if (instanceId.equals(routeInfo.instanceId())) {
                matchingTaskIds.add(taskId);
            }
        });
        for (Long taskId : matchingTaskIds) {
            removeTaskRoute(taskId);
        }
        clearActiveNodes(instanceId);
    }

    /** 方法说明：队列满时同步兜底，只有异常高水位才让调用方承担远端 RTT。 */
    private void enqueueOrSynchronouslyFlush(RouteUpdate update) {
        if (!running.get()) {
            applyUpdate(update);
            return;
        }
        if (updates.offer(update)) {
            if (metrics != null) metrics.routeAsyncEnqueued();
            return;
        }
        if (metrics != null) metrics.routeSyncFallback();
        log.warn("路由索引异步队列已满，执行同步兜底 queueCapacity={}", updates.size());
        applyUpdate(update);
    }

    /** 方法说明：消费有界队列，批量管道化刷新远端；失败回退逐条重试，避免远端抖动阻塞 Worker。 */
    private void drainUpdates() {
        ArrayDeque<RouteUpdate> batch = new ArrayDeque<>(DRAIN_BATCH_SIZE);
        while (running.get() || !updates.isEmpty()) {
            try {
                RouteUpdate update = updates.poll(100, TimeUnit.MILLISECONDS);
                if (update == null) {
                    continue;
                }
                batch.add(update);
                updates.drainTo(batch, DRAIN_BATCH_SIZE - 1);
                if (log.isDebugEnabled()) {
                    log.debug("路由索引 drain 批次 batchSize={} queueDepth={}", batch.size(), updates.size());
                }
                if (asyncWriter != null) {
                    try {
                        long executeStart = System.nanoTime();
                        // 独立连接 + 原生 Lettuce 异步命令 fire-and-forget：路由是可重建派生数据，
                        // 本地缓存已保证本节点一致；共享连接上 executePipelined 实测被并发命令
                        // 串行化（200 SET 需 2.3s），逐条同步 SET 又只有 ~83/s。
                        for (RouteUpdate item : batch) {
                            if (item instanceof TaskRouteUpdate route) {
                                // 任务路由键带 TTL：路由是可重建派生数据，防止 Redis 键无限累积
                                asyncWriter.set(RedisRouteIndex.taskKey(route.taskId()),
                                        RedisRouteIndex.encodeRouteValue(route.routeInfo()),
                                        RedisRouteIndex.TASK_ROUTE_TTL);
                            } else if (item instanceof TaskRouteRemoveUpdate taskRemove) {
                                asyncWriter.del(RedisRouteIndex.taskKey(taskRemove.taskId()));
                            } else if (item instanceof ActiveNodeUpdate active) {
                                asyncWriter.sadd(RedisRouteIndex.activeKey(active.instanceId()),
                                        String.valueOf(active.nodeId()));
                            } else if (item instanceof ActiveNodeRemoveUpdate remove) {
                                asyncWriter.srem(RedisRouteIndex.activeKey(remove.instanceId()),
                                        String.valueOf(remove.nodeId()));
                            } else if (item instanceof ActiveNodesClearUpdate clear) {
                                asyncWriter.del(RedisRouteIndex.activeKey(clear.instanceId()));
                            }
                        }
                        if (log.isDebugEnabled()) {
                            log.debug("路由索引异步批次完成 batchSize={} dispatchMs={} queueDepth={}", batch.size(),
                                    String.format("%.2f", (System.nanoTime() - executeStart) / 1_000_000.0),
                                    updates.size());
                        }
                        batch.clear();
                        continue;
                    } catch (RuntimeException error) {
                        // 异步写失败不可见；回退逐条同步重试（SET 幂等，重放安全）
                        if (metrics != null) metrics.routeFailure();
                        log.warn("路由索引批量刷新失败，回退逐条重试 batchSize={}", batch.size(), error);
                    }
                }
                for (RouteUpdate item : batch) {
                    applyUpdate(item);
                }
                batch.clear();
            } catch (InterruptedException error) {
                if (!running.get()) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        }
    }

    /** 方法说明：远端失败后延迟重试，服务关闭时保留失败日志供 WAL/DB 修复链路发现。 */
    private void applyUpdate(RouteUpdate update) {
        while (true) {
            try {
                update.apply(delegate);
                return;
            } catch (RuntimeException error) {
                if (!running.get()) {
                    if (metrics != null) metrics.routeFailure();
                    return;
                }
                if (metrics != null) metrics.routeRetry();
                log.warn("路由索引刷新失败，稍后重试 updateType={} errorType={}",
                        update.getClass().getSimpleName(), error.getClass().getSimpleName());
                try {
                    Thread.sleep(RETRY_DELAY_MS);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    if (metrics != null) metrics.routeFailure();
                    return;
                }
            }
        }
    }

    @Override
    /** 方法说明：先停止接收更新，再尽量排空队列并释放后台线程。 */
    public void close() {
        if (!running.compareAndSet(true, false)) {
            return;
        }
        // 远端 Redis 不可用时，后台重试可能正处于退避睡眠；关闭阶段立即中断，
        // 避免优雅停机被无界重试拖住，也避免关闭日志线程继续产生噪声。
        workers.shutdownNow();
        try {
            if (!workers.awaitTermination(2, TimeUnit.SECONDS)) {
                workers.shutdownNow();
            }
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            workers.shutdownNow();
        }
    }

    private sealed interface RouteUpdate permits TaskRouteUpdate, TaskRouteRemoveUpdate, ActiveNodeUpdate,
            ActiveNodeRemoveUpdate, ActiveNodesClearUpdate {
        /** 方法说明：把本次路由更新应用到指定索引实现。 */
        void apply(RouteIndex delegate);
    }

    private record TaskRouteUpdate(Long taskId, RouteInfo routeInfo) implements RouteUpdate {
        /** 方法说明：将任务路由写入底层索引。 */
        @Override
        public void apply(RouteIndex delegate) {
            delegate.putTaskRoute(taskId, routeInfo);
        }
    }

    private record TaskRouteRemoveUpdate(Long taskId) implements RouteUpdate {
        /** 方法说明：从底层索引移除任务路由。 */
        @Override
        public void apply(RouteIndex delegate) {
            delegate.removeTaskRoute(taskId);
        }
    }

    private record ActiveNodeUpdate(Long instanceId, Long nodeId) implements RouteUpdate {
        /** 方法说明：向底层索引写入实例当前活跃节点。 */
        @Override
        public void apply(RouteIndex delegate) {
            delegate.putActiveNode(instanceId, nodeId);
        }
    }

    private record ActiveNodeRemoveUpdate(Long instanceId, Long nodeId) implements RouteUpdate {
        /** 方法说明：从底层索引移除实例指定活跃节点。 */
        @Override
        public void apply(RouteIndex delegate) {
            delegate.removeActiveNode(instanceId, nodeId);
        }
    }

    private record ActiveNodesClearUpdate(Long instanceId) implements RouteUpdate {
        /** 方法说明：清空底层索引中该实例的全部活跃节点。 */
        @Override
        public void apply(RouteIndex delegate) {
            delegate.clearActiveNodes(instanceId);
        }
    }
}
