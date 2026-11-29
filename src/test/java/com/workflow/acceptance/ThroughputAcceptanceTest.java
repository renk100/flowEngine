/** 模块说明：提供无外部依赖的 Worker 并发基准和固定拓扑恢复验收入口。 */
package com.workflow.acceptance;

import com.workflow.api.dto.Command;
import com.workflow.runtime.ownership.ModuloShardOwnership;
import com.workflow.runtime.worker.SerialShardExecutor;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** 该测试只测 JDK Worker 调度，不把它当成 MySQL/Redis 端到端容量结论。 */
class ThroughputAcceptanceTest {
    @Test
    /** 方法说明：验证 16 Worker 在多实例输入下无丢失、无重复且可输出本地调度吞吐。 */
    void measuresMultiInstanceWorkerThroughput() throws Exception {
        int count = 10_000;
        AtomicInteger executed = new AtomicInteger();
        List<CompletableFuture<Boolean>> futures = new ArrayList<>(count);
        long started = System.nanoTime();
        try (SerialShardExecutor pool = new SerialShardExecutor(
                new ModuloShardOwnership(4096, 0, 1), 16, count + 16, 32, null)) {
            for (int i = 0; i < count; i++) {
                Command command = new Command();
                command.setInstanceId((long) i + 1);
                futures.add(pool.submit(command, () -> {
                    executed.incrementAndGet();
                    return true;
                }));
            }
            for (CompletableFuture<Boolean> future : futures) {
                assertEquals(Boolean.TRUE, future.get(10, TimeUnit.SECONDS));
            }
        }
        long elapsedNanos = System.nanoTime() - started;
        double throughput = count * 1_000_000_000.0 / elapsedNanos;
        System.out.printf("worker-only benchmark count=%d elapsedMs=%.2f throughputPerSecond=%.2f%n",
                count, elapsedNanos / 1_000_000.0, throughput);
        assertEquals(count, executed.get());
    }
}
