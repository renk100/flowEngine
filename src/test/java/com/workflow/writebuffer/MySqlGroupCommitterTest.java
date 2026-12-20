package com.workflow.writebuffer;

import com.workflow.changeset.ChangeSet;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Map;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** 验证 MySQL Group Commit 的批量边界、LSN 分配和 Future 完成时序。 */
class MySqlGroupCommitterTest {
    @Test
    /** 方法说明：同分片变更集聚合为单个批次，Sink 返回后才完成 Future 并保证已冻结。 */
    void commitsSameShardInOneBatchAndCompletesAfterSinkReturns() throws Exception {
        RecordingSink sink = new RecordingSink();
        MySqlGroupCommitter committer = new MySqlGroupCommitter(
                sink, new AtomicLong(100)::incrementAndGet, 1, 16, 16,
                Duration.ofMillis(20), null);
        try {
            ChangeSet first = changeSet(11L);
            ChangeSet second = changeSet(11L);
            var firstFuture = committer.submit(first);
            var secondFuture = committer.submit(second);

            assertEquals(101L, firstFuture.get().longValue());
            assertEquals(102L, secondFuture.get().longValue());
            assertEquals(1, sink.batches.size());
            assertEquals(2, sink.batches.getFirst().size());
            assertTrue(sink.frozen.get(0));
            assertTrue(sink.frozen.get(1));
        } finally {
            committer.close();
        }
    }

    @Test
    /** 方法说明：验证不同运行分片在同一 Group Commit 通道内走一次跨分片真实批量边界。 */
    void commitsIndependentShardsThroughOneTrueBatch() throws Exception {
        CrossShardRecordingSink sink = new CrossShardRecordingSink();
        MySqlGroupCommitter committer = new MySqlGroupCommitter(
                sink, new AtomicLong(200)::incrementAndGet, 1, 16, 16,
                Duration.ofMillis(20), null);
        try {
            var firstFuture = committer.submit(changeSet(11L));
            var secondFuture = committer.submit(changeSet(12L));

            assertEquals(201L, firstFuture.get().longValue());
            assertEquals(202L, secondFuture.get().longValue());
            assertEquals(1, sink.calls);
            assertEquals(2, sink.batches.size());
        } finally {
            committer.close();
        }
    }

    @Test
    /** 方法说明：实验模式必须能把不同通道的独立分片聚合为一个有界真实 Sink 批次。 */
    void boundedCrossChannelModeAggregatesIndependentChannels() throws Exception {
        CrossShardRecordingSink sink = new CrossShardRecordingSink();
        MySqlGroupCommitter committer = new MySqlGroupCommitter(
                sink, new AtomicLong(300)::incrementAndGet, 2, 16, 16,
                Duration.ofMillis(20), null,
                MySqlGroupCommitter.BatchingMode.CROSS_CHANNEL, 1, 2);
        try {
            var firstFuture = committer.submit(changeSet(11L));
            var secondFuture = committer.submit(changeSet(12L));

            assertEquals(301L, firstFuture.get().longValue());
            assertEquals(302L, secondFuture.get().longValue());
            assertEquals(1, sink.calls);
            assertEquals(2, sink.batches.values().stream().mapToInt(List::size).sum());
        } finally {
            committer.close();
        }
    }

    @Test
    /** 方法说明：跨通道模式即使拆成多个事务，同一实例也必须保持提交顺序。 */
    void boundedCrossChannelModePreservesSameInstanceFifo() throws Exception {
        OrderedSink sink = new OrderedSink();
        MySqlGroupCommitter committer = new MySqlGroupCommitter(
                sink, new AtomicLong(400)::incrementAndGet, 2, 16, 1,
                Duration.ofMillis(20), null,
                MySqlGroupCommitter.BatchingMode.CROSS_CHANNEL, 2, 2);
        try {
            var firstFuture = committer.submit(changeSet(11L));
            var secondFuture = committer.submit(changeSet(11L));

            assertEquals(401L, firstFuture.get().longValue());
            assertEquals(402L, secondFuture.get().longValue());
            assertEquals(List.of(401L, 402L), sink.committedLsns);
        } finally {
            committer.close();
        }
    }

    @Test
    /** 方法说明：验证跨通道事务失败后会释放 claimed 状态，后续批次不会永久阻塞。 */
    void crossChannelFailureReleasesChannelsForRetry() throws Exception {
        FailOnceSink sink = new FailOnceSink();
        MySqlGroupCommitter committer = new MySqlGroupCommitter(
                sink, new AtomicLong(500)::incrementAndGet, 2, 16, 1,
                Duration.ofMillis(20), null,
                MySqlGroupCommitter.BatchingMode.CROSS_CHANNEL, 1, 2);
        try {
            var failedFuture = committer.submit(changeSet(11L));
            assertThrows(Exception.class, failedFuture::get);

            var retriedFuture = committer.submit(changeSet(12L));
            assertEquals(502L, retriedFuture.get().longValue());
            assertEquals(2, sink.calls.get());
        } finally {
            committer.close();
        }
    }

    /** 方法说明：构造仅设置实例 ID 的最小变更集。 */
    private static ChangeSet changeSet(long instanceId) {
        ChangeSet changeSet = new ChangeSet();
        changeSet.setInstanceId(instanceId);
        return changeSet;
    }

    private static final class RecordingSink implements StorageSink {
        private final List<List<ChangeSet>> batches = new CopyOnWriteArrayList<>();
        private final List<Boolean> frozen = new CopyOnWriteArrayList<>();

        @Override
        /** 方法说明：批量写入变更集（测试替身记录或模拟故障）。 */
        public void write(int shardKey, List<ChangeSet> batch) {
            batches.add(new ArrayList<>(batch));
            batch.forEach(changeSet -> {
                try {
                    changeSet.setInstanceId(changeSet.getInstanceId());
                    frozen.add(false);
                } catch (IllegalStateException expected) {
                    frozen.add(true);
                }
            });
        }

        /** 方法说明：将变更集写入死信记录（测试替身）。 */
        @Override public void moveToDeadLetter(ChangeSet changeSet, String errorDetail) { }
        /** 方法说明：返回分片已刷盘检查点（测试替身返回 0）。 */
        @Override public long lastCheckpoint(int shardKey) { return 0; }
    }

    private static final class CrossShardRecordingSink implements StorageSink {
        private int calls;
        private Map<Integer, List<ChangeSet>> batches = Map.of();

        @Override
        /** 方法说明：批量写入变更集（测试替身记录或模拟故障）。 */
        public void write(int shardKey, List<ChangeSet> batch) {
            throw new AssertionError("cross-shard production path must call writeBatches");
        }

        @Override
        /** 方法说明：批量写入多个分片的变更集（测试替身记录提交顺序）。 */
        public void writeBatches(Map<Integer, List<ChangeSet>> batches) {
            calls++;
            this.batches = batches;
        }

        @Override
        /** 方法说明：返回是否支持跨分片批量写入（测试替身）。 */
        public boolean supportsCrossShardBatching() {
            return true;
        }

        /** 方法说明：将变更集写入死信记录（测试替身）。 */
        @Override public void moveToDeadLetter(ChangeSet changeSet, String errorDetail) { }
        /** 方法说明：返回分片已刷盘检查点（测试替身返回 0）。 */
        @Override public long lastCheckpoint(int shardKey) { return 0; }
    }

    private static final class OrderedSink implements StorageSink {
        private final List<Long> committedLsns = new CopyOnWriteArrayList<>();

        @Override
        /** 方法说明：批量写入多个分片的变更集（测试替身记录提交顺序）。 */
        public synchronized void writeBatches(Map<Integer, List<ChangeSet>> batches) {
            batches.values().stream().flatMap(List::stream)
                    .forEach(changeSet -> committedLsns.add(changeSet.getLsn()));
        }

        @Override
        /** 方法说明：返回是否支持跨分片批量写入（测试替身）。 */
        public boolean supportsCrossShardBatching() {
            return true;
        }

        /** 方法说明：批量写入变更集（测试替身记录或模拟故障）。 */
        @Override public void write(int shardKey, List<ChangeSet> batch) { throw new AssertionError(); }
        /** 方法说明：将变更集写入死信记录（测试替身）。 */
        @Override public void moveToDeadLetter(ChangeSet changeSet, String errorDetail) { }
        /** 方法说明：返回分片已刷盘检查点（测试替身返回 0）。 */
        @Override public long lastCheckpoint(int shardKey) { return 0; }
    }

    private static final class FailOnceSink implements StorageSink {
        private final AtomicInteger calls = new AtomicInteger();

        @Override
        /** 方法说明：批量写入多个分片的变更集（测试替身记录提交顺序）。 */
        public void writeBatches(Map<Integer, List<ChangeSet>> batches) {
            if (calls.getAndIncrement() == 0) {
                throw new IllegalStateException("injected transaction failure");
            }
        }

        @Override
        /** 方法说明：返回是否支持跨分片批量写入（测试替身）。 */
        public boolean supportsCrossShardBatching() {
            return true;
        }

        /** 方法说明：批量写入变更集（测试替身记录或模拟故障）。 */
        @Override public void write(int shardKey, List<ChangeSet> batch) { throw new AssertionError(); }
        /** 方法说明：将变更集写入死信记录（测试替身）。 */
        @Override public void moveToDeadLetter(ChangeSet changeSet, String errorDetail) { }
        /** 方法说明：返回分片已刷盘检查点（测试替身返回 0）。 */
        @Override public long lastCheckpoint(int shardKey) { return 0; }
    }
}
