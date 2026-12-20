/** 模块说明：验证路由索引本地可见、异步刷新和队列语义。 */
package com.workflow.resolver;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

/**
 * 路由索引的本地缓存必须先可见，Redis 更新不能占用流程 Worker。
 * 测试替身不连接外部 Redis，只验证异步边界和最终转发行为。
 */
class AsyncRouteIndexTest {

    @Test
    /** 方法说明：Redis 写入被阻塞时，任务路由仍立即命中本地缓存且 put 不阻塞调用线程。 */
    void publishesLocalRouteBeforeAsynchronousRemoteWrite() throws Exception {
        BlockingRouteIndex delegate = new BlockingRouteIndex();
        AsyncRouteIndex index = new AsyncRouteIndex(delegate, 100, Duration.ofMinutes(5), 1, 16);
        RouteInfo route = new RouteInfo(11L, 22L, 33L);
        try {
            assertTimeoutPreemptively(Duration.ofMillis(200),
                    () -> index.putTaskRoute(101L, route));

            assertEquals(Optional.of(route), index.getTaskRoute(101L));
            assertTrue(delegate.writeStarted.await(1, TimeUnit.SECONDS));
            assertEquals(0, delegate.completedWrites.get());

            delegate.release.countDown();
            assertTrue(delegate.writeCompleted.await(1, TimeUnit.SECONDS));
            assertEquals(1, delegate.completedWrites.get());
        } finally {
            delegate.release.countDown();
            index.close();
        }
    }

    @Test
    /** 方法说明：本地命中不重复访问远端，避免同一请求上下文内重复 Redis 查询。 */
    void localHitAvoidsRemoteRead() {
        BlockingRouteIndex delegate = new BlockingRouteIndex();
        AsyncRouteIndex index = new AsyncRouteIndex(delegate, 100, Duration.ofMinutes(5), 1, 16);
        try {
            RouteInfo route = new RouteInfo(1L, 2L, 3L);
            index.putTaskRoute(10L, route);
            assertEquals(Optional.of(route), index.getTaskRoute(10L));
            assertEquals(0, delegate.taskReads.get());
        } finally {
            index.close();
        }
    }

    @Test
    /** 方法说明：远端读取成功后回填本地缓存，后续读取不再重复访问远端。 */
    void remoteReadWarmsLocalCache() {
        BlockingRouteIndex delegate = new BlockingRouteIndex();
        delegate.remoteRoute = Optional.of(new RouteInfo(4L, 5L, 6L));
        AsyncRouteIndex index = new AsyncRouteIndex(delegate, 100, Duration.ofMinutes(5), 1, 16);
        try {
            assertEquals(delegate.remoteRoute, index.getTaskRoute(99L));
            assertEquals(delegate.remoteRoute, index.getTaskRoute(99L));
            assertEquals(1, delegate.taskReads.get());
        } finally {
            index.close();
        }
    }

    @Test
    /** 方法说明：远端 Redis 短暂失败时不丢弃已确认路由，后台按顺序重试直到成功。 */
    void retriesTransientRemoteWriteWithoutLosingLocalRoute() throws Exception {
        BlockingRouteIndex delegate = new BlockingRouteIndex();
        delegate.failuresBeforeSuccess = 2;
        AsyncRouteIndex index = new AsyncRouteIndex(delegate, 100, Duration.ofMinutes(5), 1, 16);
        RouteInfo route = new RouteInfo(7L, 8L, 9L);
        try {
            index.putTaskRoute(77L, route);

            assertEquals(Optional.of(route), index.getTaskRoute(77L));
            assertTrue(delegate.writeCompleted.await(2, TimeUnit.SECONDS));
            assertEquals(3, delegate.attemptedWrites.get());
        } finally {
            index.close();
        }
    }

    @Test
    /** 方法说明：远端路由读取异常时降级为空结果（交由数据库兜底），不得把存储故障抛成请求 500。 */
    void remoteReadFailureDegradesToEmptyForDatabaseFallback() {
        BlockingRouteIndex delegate = new BlockingRouteIndex();
        delegate.failReads = true;
        AsyncRouteIndex index = new AsyncRouteIndex(delegate, 100, Duration.ofMinutes(5), 1, 16);
        try {
            assertTrue(index.getTaskRoute(99L).isEmpty());
            assertTrue(index.getActiveNodes(7L).isEmpty());
        } finally {
            index.close();
        }
    }

    /** 方法说明：节点终态移除活动节点——本地立即生效、远端 SREM 异步转发（防止集合只增不减）。 */
    void removesActiveNodeLocallyAndForwardsAsync() throws Exception {
        RecordingRouteIndex delegate = new RecordingRouteIndex();
        AsyncRouteIndex index = new AsyncRouteIndex(delegate, 100, Duration.ofMinutes(5), 1, 16);
        try {
            index.putActiveNode(7L, 70L);
            index.putActiveNode(7L, 71L);
            assertEquals(List.of(70L, 71L), index.getActiveNodes(7L));

            index.removeActiveNode(7L, 70L);
            assertEquals(List.of(71L), index.getActiveNodes(7L), "本地活动节点应立即移除");

            index.clearActiveNodes(7L);
            assertTrue(index.getActiveNodes(7L).isEmpty(), "实例终态应清空本地活动节点");

            awaitCondition(() -> delegate.removed.contains("7:70") && delegate.cleared.contains(7L));
        } finally {
            index.close();
        }
    }

    /** 方法说明：轮询等待异步转发完成（后台单写者线程时序）。 */
    private static void awaitCondition(java.util.function.BooleanSupplier condition) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(5);
        }
        throw new AssertionError("异步转发未在超时内完成");
    }

    /** 记录型路由索引：记录活动节点的移除/清空转发，供 P1-2 断言。 */
    private static final class RecordingRouteIndex implements RouteIndex {
        private final List<String> removed = java.util.Collections.synchronizedList(new java.util.ArrayList<>());
        private final List<Long> cleared = java.util.Collections.synchronizedList(new java.util.ArrayList<>());

        /** 方法说明：记录型路由索引桩：查询任务路由返回空。 */
        @Override public Optional<RouteInfo> getTaskRoute(Long taskId) { return Optional.empty(); }
        /** 方法说明：记录型路由索引桩：任务路由写入为空实现。 */
        @Override public void putTaskRoute(Long taskId, RouteInfo routeInfo) { }
        /** 方法说明：记录型路由索引桩：查询活动节点返回空列表。 */
        @Override public List<Long> getActiveNodes(Long instanceId) { return List.of(); }
        /** 方法说明：记录型路由索引桩：登记活动节点为空实现。 */
        @Override public void putActiveNode(Long instanceId, Long nodeId) { }
        /** 方法说明：记录型路由索引桩：记录被移除的活动节点。 */
        @Override public void removeActiveNode(Long instanceId, Long nodeId) {
            removed.add(instanceId + ":" + nodeId);
        }
        /** 方法说明：记录型路由索引桩：记录被清空活动节点的实例。 */
        @Override public void clearActiveNodes(Long instanceId) { cleared.add(instanceId); }
    }

    /** 阻塞/可注入失败的远端替身：验证本地先行、异步刷新与重试语义。 */
    private static final class BlockingRouteIndex implements RouteIndex {
        private final CountDownLatch release = new CountDownLatch(1);
        private final CountDownLatch writeStarted = new CountDownLatch(1);
        private final CountDownLatch writeCompleted = new CountDownLatch(1);
        private final AtomicInteger completedWrites = new AtomicInteger();
        private final AtomicInteger attemptedWrites = new AtomicInteger();
        private final AtomicInteger taskReads = new AtomicInteger();
        private volatile int failuresBeforeSuccess;
        /** 测试开关：模拟远端读取整体不可用（Redis 断连）。 */
        private volatile boolean failReads;
        private Optional<RouteInfo> remoteRoute = Optional.empty();

        @Override
        /** 方法说明：计数远端路由查询并返回预置路由；failReads=true 时模拟远端读取异常。 */
        public Optional<RouteInfo> getTaskRoute(Long taskId) {
            taskReads.incrementAndGet();
            if (failReads) {
                throw new IllegalStateException("route backend unavailable");
            }
            return remoteRoute;
        }

        @Override
        /** 方法说明：模拟阻塞或失败的远端路由写入以验证异步重试。 */
        public void putTaskRoute(Long taskId, RouteInfo routeInfo) {
            int attempt = attemptedWrites.incrementAndGet();
            writeStarted.countDown();
            if (attempt <= failuresBeforeSuccess) {
                throw new IllegalStateException("transient route backend failure");
            }
            try {
                release.await(1, TimeUnit.SECONDS);
                completedWrites.incrementAndGet();
                writeCompleted.countDown();
            } catch (InterruptedException error) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("route write interrupted", error);
            }
        }

        @Override
        /** 方法说明：阻塞型路由索引桩：failReads=true 时模拟远端读取异常，否则返回空列表。 */
        public List<Long> getActiveNodes(Long instanceId) {
            if (failReads) {
                throw new IllegalStateException("route backend unavailable");
            }
            return List.of();
        }

        @Override
        /** 方法说明：阻塞型路由索引桩：登记活动节点为空实现。 */
        public void putActiveNode(Long instanceId, Long nodeId) {
            // 当前测试只验证任务路由；ActiveNode 由同一实现覆盖。
        }
    }
}
