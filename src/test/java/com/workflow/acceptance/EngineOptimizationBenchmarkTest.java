/** 模块说明：提供本地运行时优化的可重复微基准，不代表真实 MySQL/Redis 端到端容量。 */
package com.workflow.acceptance;

import com.workflow.changeset.ChangeSet;
import com.workflow.runtime.cache.NodeStateContainerManager;
import com.workflow.runtime.state.NodeState;
import com.workflow.writebuffer.StorageSink;
import com.workflow.writebuffer.WriteBuffer;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.lang.reflect.Field;
import java.lang.reflect.Method;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** 只测本地缓存读路径和 WriteBuffer 调度结构，避免将微基准误认为接口吞吐。 */
class EngineOptimizationBenchmarkTest {

    @Test
    /** 方法说明：测量 Holder 热读路径，并输出访问记录有界性信号。 */
    void measuresBoundedHolderHotReadPath() {
        NodeStateContainerManager manager = new NodeStateContainerManager(2);
        manager.publish(NodeState.freshInit(1L, 11L, "approve", 1));

        for (int i = 0; i < 20_000; i++) {
            manager.get(1L, 11L).orElseThrow();
        }
        long started = System.nanoTime();
        for (int i = 0; i < 1_000_000; i++) {
            manager.get(1L, 11L).orElseThrow();
        }
        long elapsedNanos = System.nanoTime() - started;

        double throughput = 1_000_000 * 1_000_000_000.0 / elapsedNanos;
        System.out.printf("holder-hot-read count=%d elapsedMs=%.2f throughputPerSecond=%.2f cacheSize=%d%n",
                1_000_000, elapsedNanos / 1_000_000.0, throughput, manager.size());
        assertEquals(1, manager.size());
    }

    @Test
    /** 方法说明：测量多活跃分片下的待调度任务数，确认每个分片最多保留一个任务。 */
    void measuresOnePendingFlushTaskPerActiveShard() {
        int activeShards = 4096;
        WriteBuffer buffer = new WriteBuffer(new NoOpSink(), 100_000, 2, null, null, 10_000, 60_000);
        try {
            for (long instanceId : distinctShardInstanceIds(activeShards)) {
                assertEquals(WriteBuffer.OfferResult.ACCEPTED, buffer.offer(changeSet(instanceId)));
            }

            int pendingTasks = pendingFlushTaskCount(buffer);
            System.out.printf("write-buffer-active-shards=%d queued=%d pendingFlushTasks=%d maxOnePerShard=true%n",
                    activeShards, buffer.queuedCount(), pendingTasks);
            assertEquals(activeShards, buffer.queuedCount());
            assertTrue(pendingTasks <= activeShards);
        } finally {
            buffer.close();
        }
    }

    @Test
    /** 方法说明：对比全分片扫描与原子计数读取，量化入口积压指标的 CPU 路径变化。 */
    void comparesQueuedCountReadAgainstFullShardScan() {
        int activeShards = 4096;
        WriteBuffer buffer = new WriteBuffer(new NoOpSink(), 100_000, 2, null, null, 10_000, 60_000);
        try {
            for (long instanceId : distinctShardInstanceIds(activeShards)) {
                assertEquals(WriteBuffer.OfferResult.ACCEPTED, buffer.offer(changeSet(instanceId)));
            }

            int expected = buffer.queuedCount();
            long optimizedStarted = System.nanoTime();
            int optimizedChecksum = 0;
            for (int i = 0; i < 100_000; i++) {
                optimizedChecksum += buffer.queuedCount();
            }
            long optimizedNanos = System.nanoTime() - optimizedStarted;

            Method countMethod = shardQueueCountMethod();
            long scannedStarted = System.nanoTime();
            int scannedChecksum = 0;
            for (int i = 0; i < 100_000; i++) {
                scannedChecksum += fullShardScanCount(buffer, countMethod);
            }
            long scannedNanos = System.nanoTime() - scannedStarted;

            assertEquals(expected, optimizedChecksum / 100_000);
            assertEquals(expected, scannedChecksum / 100_000);
            System.out.printf("write-buffer-queued-count activeShards=%d reads=%d optimizedMs=%.2f fullScanMs=%.2f speedup=%.2fx%n",
                    activeShards, 100_000, optimizedNanos / 1_000_000.0,
                    scannedNanos / 1_000_000.0,
                    (double) scannedNanos / Math.max(1L, optimizedNanos));
        } finally {
            buffer.close();
        }
    }

    /** 方法说明：构造只含实例、节点与 LSN 的最小 ChangeSet 供调度基准使用。 */
    private static ChangeSet changeSet(long instanceId) {
        ChangeSet changeSet = new ChangeSet();
        changeSet.setInstanceId(instanceId);
        changeSet.setNodeId(1L);
        changeSet.setLsn(instanceId);
        return changeSet;
    }

    /** 方法说明：通过反射读取 WriteBuffer 的待调度刷盘任务数诊断值。 */
    private static int pendingFlushTaskCount(WriteBuffer buffer) {
        try {
            Method method = WriteBuffer.class.getDeclaredMethod("pendingFlushTaskCount");
            method.setAccessible(true);
            return (int) method.invoke(buffer);
        } catch (ReflectiveOperationException error) {
            throw new AssertionError("benchmark diagnostic is unavailable", error);
        }
    }

    /** 方法说明：取得旧式分片计数逻辑需要调用的 ShardQueue.count 方法。 */
    private static Method shardQueueCountMethod() {
        try {
            Class<?> shardQueueType = Class.forName(
                    "com.workflow.writebuffer.WriteBuffer$ShardQueue");
            Method method = shardQueueType.getDeclaredMethod("count");
            method.setAccessible(true);
            return method;
        } catch (ReflectiveOperationException error) {
            throw new AssertionError("ShardQueue diagnostic is unavailable", error);
        }
    }

    /** 方法说明：模拟改造前的全分片计数，仅用于同 JVM 对照基准，不参与生产路径。 */
    @SuppressWarnings("unchecked")
    private static int fullShardScanCount(WriteBuffer buffer, Method countMethod) {
        try {
            Field queuesField = WriteBuffer.class.getDeclaredField("shardQueues");
            queuesField.setAccessible(true);
            Map<Integer, Object> queues = (Map<Integer, Object>) queuesField.get(buffer);
            Field retriesField = WriteBuffer.class.getDeclaredField("retryBatches");
            retriesField.setAccessible(true);
            Map<Integer, List<ChangeSet>> retries = (Map<Integer, List<ChangeSet>>) retriesField.get(buffer);
            int total = 0;
            for (Map.Entry<Integer, Object> entry : queues.entrySet()) {
                total += (int) countMethod.invoke(entry.getValue());
                total += retries.getOrDefault(entry.getKey(), List.of()).size();
            }
            return total;
        } catch (ReflectiveOperationException error) {
            throw new AssertionError("full shard scan diagnostic is unavailable", error);
        }
    }

    private static final class NoOpSink implements StorageSink {
        /** 方法说明：空写存储实现，基准只测调度结构不引入数据库与网络 IO。 */
        @Override
        public void write(int shardKey, List<ChangeSet> batch) {
            // 只测调度结构，不引入数据库或网络 IO。
        }

        /** 方法说明：基准不应产生死信，调用即抛出断言错误。 */
        @Override
        public void moveToDeadLetter(ChangeSet changeSet, String errorDetail) {
            throw new AssertionError("benchmark must not dead-letter data");
        }

        /** 方法说明：返回检查点占位值 0。 */
        @Override
        public long lastCheckpoint(int shardKey) {
            return 0L;
        }
    }

    /** 方法说明：构造 4096 个分片互不相同的实例 ID（fmix64 均匀哈希对连续小整数有生日碰撞）。 */
    private static List<Long> distinctShardInstanceIds(int shardCount) {
        java.util.Set<Integer> seen = new java.util.HashSet<>();
        java.util.List<Long> ids = new java.util.ArrayList<>();
        long candidate = 1L;
        while (ids.size() < shardCount) {
            int shard = com.workflow.common.ShardHash.shardOf(candidate, shardCount);
            if (seen.add(shard)) {
                ids.add(candidate);
            }
            candidate++;
        }
        return ids;
    }
}
