/** 模块说明：验证分片内单写者、分片间并行和有界背压。 */
package com.workflow.runtime.worker;

import com.lmax.disruptor.RingBuffer;
import com.workflow.api.dto.Command;
import com.workflow.runtime.metrics.EngineMetrics;
import com.workflow.runtime.ownership.ModuloShardOwnership;
import com.workflow.tenant.TenantContext;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SerialShardExecutorTest {

    @Test
    /** 方法说明：异步 Worker 必须恢复提交线程的租户上下文，避免 tenant-a 命令落入 legacy。 */
    void propagatesTenantContextIntoDrainWorker() throws Exception {
        try (SerialShardExecutor pool = new SerialShardExecutor(new ModuloShardOwnership(16, 0, 1), 1, 8);
             TenantContext.Scope ignored = TenantContext.open("tenant-a")) {
            java.util.concurrent.atomic.AtomicReference<String> seen = new java.util.concurrent.atomic.AtomicReference<>();
            var result = pool.submit(command(1L), () -> { seen.set(TenantContext.currentOrLegacy()); return true; });
            assertTrue(result.get(2, TimeUnit.SECONDS));
            assertEquals("tenant-a", seen.get());
        }
    }

    @Test
    /** 方法说明：全局 drain 调度必须使用 LMAX 有界 RingBuffer，不能回退到无界链表工作队列。 */
    void usesRingBufferForSharedDrainDispatch() {
        boolean hasRingBuffer = java.util.Arrays.stream(SerialShardExecutor.class.getDeclaredFields())
                .anyMatch(field -> RingBuffer.class.isAssignableFrom(field.getType()));

        assertTrue(hasRingBuffer, "shared drain dispatcher must be backed by an LMAX RingBuffer");
    }

    @Test
    /** 方法说明：同一分片的命令必须串行执行且互不重叠，并保持提交顺序。 */
    void serializesCommandsForTheSameShard() throws Exception {
        try (SerialShardExecutor pool = new SerialShardExecutor(new ModuloShardOwnership(16, 0, 1), 4, 8)) {
            List<Integer> order = new CopyOnWriteArrayList<>();
            AtomicInteger running = new AtomicInteger();
            AtomicBoolean overlapped = new AtomicBoolean();
            Command first = command(1L);
            Command second = command(1L);

            // 两个命令命中同一分片，任务内部休眠制造并发重叠窗口
            var one = pool.submit(first, () -> run(1, order, running, overlapped));
            var two = pool.submit(second, () -> run(2, order, running, overlapped));

            // 同分片必须严格按提交顺序串行完成，不能发生重叠执行
            assertTrue(await(one));
            assertTrue(await(two));
            assertEquals(List.of(1, 2), order);
            assertTrue(!overlapped.get());
        }
    }

    @Test
    /** 方法说明：非本节点归属实例的命令被拒绝，同分片队列满时拒绝后续提交。 */
    void rejectsNonOwnedAndFullShardQueues() throws Exception {
        ModuloShardOwnership ownership = new ModuloShardOwnership(16, 1, 2);
        try (SerialShardExecutor pool = new SerialShardExecutor(ownership, 1, 1)) {
            // fmix64 均匀哈希下动态找：一个非本节点实例 + 三个同分片实例
            long foreign = 1L;
            while (ownership.ownerNodeOf(foreign) == 1) {
                foreign++;
            }
            final long foreignInstance = foreign;
            assertThrows(Exception.class, () -> await(pool.submit(command(foreignInstance), () -> true)));

            long sameShard = 1L;
            while (com.workflow.common.ShardHash.shardOf(sameShard, 16)
                    != com.workflow.common.ShardHash.shardOf(sameShard + 1, 16)) {
                sameShard++;
            }
            // 队列容量为 1：首个任务阻塞消费时，后续同分片提交应触发有界队列拒绝
            CountDownLatch release = new CountDownLatch(1);
            var first = pool.submit(command(sameShard), () -> awaitLatch(release));
            var second = pool.submit(command(sameShard), () -> true);
            var third = pool.submit(command(sameShard), () -> true);
            release.countDown();

            assertTrue(await(first));
            // Worker 可能在 third 提交前消费 second，因此只要求有一个后续命令被有界队列拒绝。
            if (!second.isCompletedExceptionally()) {
                assertTrue(await(second));
            }
            assertTrue(second.isCompletedExceptionally() || third.isCompletedExceptionally());
        }
    }

    @Test
    /** 方法说明：验证热点实例达到连续配额后让出 Worker，其他实例先执行且各实例内部仍保持顺序。 */
    void yieldsHotInstanceAfterConfiguredQuota() throws Exception {
        List<Long> order = new CopyOnWriteArrayList<>();
        try (SerialShardExecutor pool = new SerialShardExecutor(
                new ModuloShardOwnership(1, 0, 1), 1, 16, 2, null)) {
            var first = pool.submit(command(1L), () -> { order.add(1L); return true; });
            var second = pool.submit(command(1L), () -> { order.add(1L); return true; });
            var other = pool.submit(command(2L), () -> { order.add(2L); return true; });
            var third = pool.submit(command(1L), () -> { order.add(1L); return true; });

            assertTrue(await(first));
            assertTrue(await(second));
            assertTrue(await(other));
            assertTrue(await(third));
            assertEquals(List.of(1L, 1L, 2L, 1L), order);
        }
    }

    @Test
    /** 方法说明：任务执行完成后 Worker 队列深度指标必须回到真实值，不能残留入队高水位。 */
    void refreshesQueueDepthAfterDrain() throws Exception {
        EngineMetrics metrics = new EngineMetrics();
        try (SerialShardExecutor pool = new SerialShardExecutor(
                new ModuloShardOwnership(16, 0, 1), 1, 8, 32, metrics)) {
            var future = pool.submit(command(1L), () -> true);
            assertTrue(await(future));

            for (int attempt = 0; attempt < 100 && metrics.snapshot().queueDepth() != 0; attempt++) {
                Thread.sleep(5);
            }
            assertEquals(0, metrics.snapshot().queueDepth());
        }
    }

    @Test
    /** 方法说明：RingBuffer 容量必须为正整数且是 2 的幂，非法容量应在构造期快速拒绝。 */
    void rejectsNonPowerOfTwoRingBufferSize() {
        ModuloShardOwnership ownership = new ModuloShardOwnership(16, 0, 1);
        assertThrows(IllegalArgumentException.class,
                () -> new SerialShardExecutor(ownership, 2, 8, 32, null, 0));
        assertThrows(IllegalArgumentException.class,
                () -> new SerialShardExecutor(ownership, 2, 8, 32, null, -4));
        assertThrows(IllegalArgumentException.class,
                () -> new SerialShardExecutor(ownership, 2, 8, 32, null, 3));
    }

    @Test
    /** 方法说明：不同分片的命令应能并发进入工作线程执行，互不串行阻塞。 */
    void executesDifferentShardsInParallel() throws Exception {
        int shardCount = 16;
        long instA = 1L;
        int shardA = com.workflow.common.ShardHash.shardOf(instA, shardCount);
        long instB = 2L;
        while (com.workflow.common.ShardHash.shardOf(instB, shardCount) == shardA) {
            instB++;
        }
        try (SerialShardExecutor pool = new SerialShardExecutor(
                new ModuloShardOwnership(shardCount, 0, 1), 2, 8, 32, null, 16)) {
            CountDownLatch bothEntered = new CountDownLatch(2);
            var futureA = pool.submit(command(instA), () -> awaitBarrier(bothEntered));
            var futureB = pool.submit(command(instB), () -> awaitBarrier(bothEntered));

            assertTrue(await(futureA), "不同分片应在 2 个 Worker 上并行放行");
            assertTrue(await(futureB), "不同分片应在 2 个 Worker 上并行放行");
        }
    }

    @Test
    /** 方法说明：多线程并发发布任务均能完成，优雅 close 后新提交必须被拒绝。 */
    void handlesConcurrentProducersAndRejectsAfterGracefulClose() throws Exception {
        SerialShardExecutor pool = new SerialShardExecutor(
                new ModuloShardOwnership(16, 0, 1), 4, 32, 32, null, 64);
        int producers = 4;
        int perProducer = 20;
        CountDownLatch start = new CountDownLatch(1);
        List<java.util.concurrent.CompletableFuture<Boolean>> futures = new CopyOnWriteArrayList<>();
        AtomicInteger completed = new AtomicInteger();

        List<Thread> threads = new java.util.ArrayList<>();
        for (int p = 0; p < producers; p++) {
            final int producerIdx = p;
            Thread t = new Thread(() -> {
                try {
                    start.await();
                    for (int i = 0; i < perProducer; i++) {
                        long instanceId = producerIdx * 100L + i + 1;
                        futures.add(pool.submit(command(instanceId), () -> {
                            completed.incrementAndGet();
                            return true;
                        }));
                    }
                } catch (InterruptedException ignored) {
                    Thread.currentThread().interrupt();
                }
            });
            t.start();
            threads.add(t);
        }
        start.countDown();
        for (Thread t : threads) {
            t.join(5_000);
        }
        for (var f : futures) {
            assertTrue(await(f));
        }
        assertEquals(producers * perProducer, completed.get());

        pool.close();
        var afterClose = pool.submit(command(999L), () -> true);
        assertTrue(afterClose.isCompletedExceptionally(), "close() 后新提交必须失败");
    }

    @Test
    /** 方法说明：小容量 RingBuffer 被活跃分片占满时，应快速背压拒绝而不是阻塞提交线程。 */
    void rejectsQuicklyWhenRingBufferSaturated() throws Exception {
        int shardCount = 8;
        long[] distinct = new long[4];
        boolean[] used = new boolean[shardCount];
        int found = 0;
        for (long id = 1L; found < distinct.length; id++) {
            int s = com.workflow.common.ShardHash.shardOf(id, shardCount);
            if (!used[s]) {
                used[s] = true;
                distinct[found++] = id;
            }
        }
        try (SerialShardExecutor pool = new SerialShardExecutor(
                new ModuloShardOwnership(shardCount, 0, 1), 1, 4, 32, null, 2)) {
            CountDownLatch release = new CountDownLatch(1);
            var f0 = pool.submit(command(distinct[0]), () -> awaitLatch(release));
            var f1 = pool.submit(command(distinct[1]), () -> awaitLatch(release));
            var f2 = pool.submit(command(distinct[2]), () -> awaitLatch(release));
            var f3 = pool.submit(command(distinct[3]), () -> awaitLatch(release));
            release.countDown();

            int rejectedCount = 0;
            for (var f : List.of(f0, f1, f2, f3)) {
                if (f.isCompletedExceptionally()) {
                    rejectedCount++;
                    Throwable cause = assertThrows(java.util.concurrent.ExecutionException.class, f::get).getCause();
                    assertTrue(cause instanceof java.util.concurrent.RejectedExecutionException,
                            "背压异常应为 RejectedExecutionException，实际=" + cause);
                } else {
                    assertTrue(await(f));
                }
            }
            assertTrue(rejectedCount >= 1, "RingBuffer 容量=2 时 4 个同时阻塞的分片至少应触发 1 次背压拒绝");
        }
    }

    /** 方法说明：两个不同分片必须在同一个栅栏处会合，证明存在真并行。 */
    private static boolean awaitBarrier(CountDownLatch latch) {
        latch.countDown();
        try {
            return latch.await(2, TimeUnit.SECONDS);
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    /** 方法说明：模拟工作线程任务，检测并发重叠并记录执行顺序。 */
    private static boolean run(int value, List<Integer> order, AtomicInteger running, AtomicBoolean overlapped)
            {
        if (running.incrementAndGet() != 1) {
            overlapped.set(true);
        }
        try {
            Thread.sleep(20);
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("worker interrupted", error);
        }
        order.add(value);
        running.decrementAndGet();
        return true;
    }

    /** 方法说明：构造指定实例 ID 的命令对象并生成唯一命令 ID。 */
    private static Command command(long instanceId) {
        Command command = new Command();
        command.setCommandId("cmd-" + instanceId + "-" + System.nanoTime());
        command.setInstanceId(instanceId);
        return command;
    }

    /** 方法说明：等待 Future 完成并返回结果（超时 2 秒）。 */
    private static boolean await(java.util.concurrent.CompletableFuture<Boolean> future) {
        try {
            return future.get(2, TimeUnit.SECONDS);
        } catch (Exception error) {
            throw new RuntimeException(error);
        }
    }

    /** 方法说明：等待 CountDownLatch 释放（超时 2 秒）。 */
    private static boolean awaitLatch(CountDownLatch latch) {
        try {
            latch.await(2, TimeUnit.SECONDS);
            return true;
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("worker interrupted", error);
        }
    }
}
