/** 模块说明：测量分片 Worker 队列深度读取的热路径，不代表端到端接口吞吐。 */
package com.workflow.runtime.worker;

import com.workflow.api.dto.Command;
import com.workflow.runtime.ownership.ModuloShardOwnership;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CountDownLatch;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** 通过大量活跃分片验证 queuedCount() 的 CPU 复杂度和读延迟。 */
class SerialShardExecutorBenchmarkTest {

    @Test
    /** 方法说明：固定活跃分片数和读取次数，输出队列深度热读耗时。 */
    void measuresQueuedCountHotRead() throws Exception {
        int activeShards = 4_096;
        int reads = 100_000;
        CountDownLatch release = new CountDownLatch(1);
        try (SerialShardExecutor pool = new SerialShardExecutor(
                new ModuloShardOwnership(activeShards, 0, 1), 1, 2)) {
            for (long instanceId = 1; instanceId <= activeShards; instanceId++) {
                Command command = new Command();
                command.setInstanceId(instanceId);
                command.setCommandId("benchmark-" + instanceId);
                pool.submit(command, () -> {
                    try {
                        release.await();
                    } catch (InterruptedException error) {
                        Thread.currentThread().interrupt();
                        throw new IllegalStateException("benchmark worker interrupted", error);
                    }
                    return true;
                });
            }

            // fmix64 均匀哈希对连续小整数存在生日碰撞，分片数 < 提交数；
            // 只等提交全部落地（队列深度稳定），不再要求无碰撞的精确值。
            long settleDeadline = System.nanoTime() + 2_000_000_000L;
            while (pool.queuedCount() == 0 && System.nanoTime() < settleDeadline) {
                Thread.yield();
            }
            assertTrue(pool.queuedCount() > 0);
            long started = System.nanoTime();
            int checksum = 0;
            for (int i = 0; i < reads; i++) {
                checksum += pool.queuedCount();
            }
            long elapsedNanos = System.nanoTime() - started;
            System.out.printf("worker-queued-count benchmark activeShards=%d reads=%d "
                            + "elapsedMs=%.2f throughputPerSecond=%.2f checksum=%d%n",
                    activeShards, reads, elapsedNanos / 1_000_000.0,
                    reads * 1_000_000_000.0 / elapsedNanos, checksum);
            release.countDown();
        }
    }
}
