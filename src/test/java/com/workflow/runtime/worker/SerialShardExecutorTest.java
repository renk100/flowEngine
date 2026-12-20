/** 模块说明：验证分片内单写者、分片间并行和有界背压。 */
package com.workflow.runtime.worker;

import com.workflow.api.dto.Command;
import com.workflow.runtime.metrics.EngineMetrics;
import com.workflow.runtime.ownership.ModuloShardOwnership;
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
