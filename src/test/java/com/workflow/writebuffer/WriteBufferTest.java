/** 模块说明：流程引擎源码文件 WriteBufferTest.java。 */
package com.workflow.writebuffer;

import com.workflow.changeset.ChangeSet;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

class WriteBufferTest {

    @Test
    /** 方法说明：验证 `failedBatchIsBisectedAndOnlyBadChangeSetMovesToDeadLetter` 场景下的业务结果和边界行为。 */
    void failedBatchIsBisectedAndOnlyBadChangeSetMovesToDeadLetter() {
        FailingSink sink = new FailingSink(3L);
        WriteBuffer buffer = new WriteBuffer(sink, 8);
        List<ChangeSet> batch = List.of(changeSet(1L), changeSet(2L), changeSet(3L), changeSet(4L));

        buffer.flushBatch(7, batch);

        assertEquals(List.of(1L, 2L, 4L), sink.writtenLsns);
        assertEquals(List.of(3L), sink.deadLetterLsns);
    }

    @Test
    /** 方法说明：验证 WriteBuffer 达到容量上限时显式拒绝新变更，避免无界堆积。 */
    void rejectsOfferWhenShardQueueIsFull() {
        FailingSink sink = new FailingSink(null);
        WriteBuffer buffer = new WriteBuffer(sink, 8, 1, null);

        assertSame(WriteBuffer.OfferResult.ACCEPTED, buffer.offer(changeSet(1L)));
        assertSame(WriteBuffer.OfferResult.REJECTED_FULL, buffer.offer(changeSet(2L)));
        assertEquals(1, buffer.queuedCount());
    }

    @Test
    /** 方法说明：验证 WriteBuffer 达到 90% 高水位时向命令入口报告背压。 */
    void reportsBackpressureAtHighWatermark() {
        FailingSink sink = new FailingSink(null);
        // 将刷盘阈值设置得高于队列容量，避免测试中的异步刷盘提前消费队列。
        WriteBuffer buffer = new WriteBuffer(sink, 100, 10, null);

        buffer.offer(changeSet(11L));
        buffer.offer(changeSet(12L));
        buffer.offer(changeSet(13L));
        buffer.offer(changeSet(14L));
        buffer.offer(changeSet(15L));
        buffer.offer(changeSet(16L));
        buffer.offer(changeSet(17L));
        buffer.offer(changeSet(18L));
        buffer.offer(changeSet(19L));

        org.junit.jupiter.api.Assertions.assertTrue(buffer.isBackpressured());
        int shardKey = com.workflow.common.ShardHash.shardOf(1L, com.workflow.common.Constants.SHARD_COUNT);
        buffer.flushShard(shardKey);
        assertFalse(buffer.isBackpressured());
        assertEquals(0, buffer.queuedCount());
    }

    @Test
    /** 方法说明：验证瞬时存储故障保留批次重试，不会错误进入死信。 */
    void retriesTransientStorageFailureWithoutDeadLetter() {
        TransientFailingSink sink = new TransientFailingSink();
        WriteBuffer buffer = new WriteBuffer(sink, 8);
        ChangeSet changeSet = changeSet(9L);

        buffer.flushBatch(7, List.of(changeSet));
        assertEquals(1, buffer.queuedCount(7));
        assertEquals(1, buffer.queuedCount());
        assertEquals(0, sink.deadLetterCount);

        buffer.flushShard(7);
        assertEquals(List.of(9L), sink.writtenLsns);
        assertEquals(0, buffer.queuedCount());
    }

    @Test
    /** 方法说明：验证预期乐观锁竞争只收敛冲突 ChangeSet，不写死信且不影响同批次正常变更。 */
    void expectedOptimisticConflictIsAcknowledgedWithoutDeadLetter() {
        ConflictSink sink = new ConflictSink(2L);
        WriteBuffer buffer = new WriteBuffer(sink, 8);

        buffer.flushBatch(7, List.of(changeSet(1L), changeSet(2L), changeSet(3L)));

        assertEquals(List.of(1L, 3L), sink.writtenLsns);
        assertEquals(List.of(2L), sink.acknowledgedLsns);
        assertEquals(0, sink.deadLetterCount);
    }

    @Test
    /** 方法说明：低流量分片也只创建一个延迟刷盘任务，避免固定周期扫描产生重复调度。 */
    void lowVolumeShardUsesOnePendingFlushTask() {
        FailingSink sink = new FailingSink(null);
        WriteBuffer buffer = new WriteBuffer(sink, 100, 100, null, null, 1_000);

        for (long lsn = 1; lsn <= 10; lsn++) {
            assertSame(WriteBuffer.OfferResult.ACCEPTED, buffer.offer(changeSet(lsn)));
        }

        assertEquals(1, buffer.pendingFlushTaskCount());
    }

    @Test
    /** 方法说明：验证跨分片入队和单分片刷盘后的全局积压计数始终精确。 */
    void tracksQueuedCountAcrossShardDrain() {
        FailingSink sink = new FailingSink(null);
        WriteBuffer buffer = new WriteBuffer(sink, 100, 100, null, null, 1_000);

        for (long lsn = 1; lsn <= 64; lsn++) {
            assertSame(WriteBuffer.OfferResult.ACCEPTED, buffer.offer(changeSet(lsn, lsn)));
        }
        assertEquals(64, buffer.queuedCount());

        int shardKey = com.workflow.common.ShardHash.shardOf(1L, com.workflow.common.Constants.SHARD_COUNT);
        buffer.flushShard(shardKey);

        assertEquals(63, buffer.queuedCount());
    }

    @Test
    /** 方法说明：验证跨分片聚合受 ChangeSet 数量上限约束，不形成超大事务。 */
    void crossShardBatchHonorsChangeSetLimit() {
        CrossShardBatchSink sink = new CrossShardBatchSink();
        WriteBuffer buffer = new WriteBuffer(sink, 100, 100, null, null,
                1_000, 60_000, 3, 100, 1_000);

        for (long instanceId = 1; instanceId <= 5; instanceId++) {
            assertSame(WriteBuffer.OfferResult.ACCEPTED, buffer.offer(changeSet(instanceId, instanceId)));
        }
        buffer.flushCrossShardBatch();

        for (int attempt = 0; attempt < 100 && buffer.queuedCount() > 0; attempt++) {
            buffer.flushCrossShardBatch();
            Thread.yield();
        }
        assertEquals(5, sink.batchSizes.stream().mapToInt(Integer::intValue).sum());
        assertTrue(sink.batchSizes.stream().allMatch(size -> size <= 3));
        assertEquals(0, buffer.queuedCount());
    }

    @Test
    /** 方法说明：验证跨分片并发任务在数据库提交完成前不会重复取同一分片的下一条。 */
    void holdsShardOrderLockUntilCrossShardCommitReturns() throws Exception {
        BlockingCrossShardSink sink = new BlockingCrossShardSink();
        WriteBuffer buffer = new WriteBuffer(sink, 100, 100, null, null,
                1_000, 60_000, 1, 100, 1_000, true, 2);

        buffer.offer(changeSet(1L, 99L));
        assertTrue(sink.firstWriteStarted.await(2, TimeUnit.SECONDS));
        buffer.offer(changeSet(2L, 99L));
        buffer.flushCrossShardBatch();
        assertEquals(1, buffer.queuedCount());

        sink.releaseFirstWrite.countDown();
        for (int attempt = 0; attempt < 200 && buffer.queuedCount() > 0; attempt++) {
            Thread.sleep(5L);
        }
        assertEquals(List.of(1L, 2L), sink.writtenLsns);
    }

/** 方法说明：验证 `changeSet` 场景下的业务结果和边界行为。 */
    private static ChangeSet changeSet(Long lsn) {
        return changeSet(lsn, 1L);
    }

    /** 方法说明：构造指定实例的变更集，供跨分片计数测试复用。 */
    private static ChangeSet changeSet(Long lsn, Long instanceId) {
        ChangeSet changeSet = new ChangeSet();
        changeSet.setInstanceId(instanceId);
        changeSet.setNodeId(10L);
        changeSet.setLsn(lsn);
        return changeSet;
    }

    private static class FailingSink implements StorageSink {
        private final Long badLsn;
        private final List<Long> writtenLsns = new ArrayList<>();
        private final List<Long> deadLetterLsns = new ArrayList<>();

/** 方法说明：初始化 `FailingSink`，保存组件运行所需的依赖和初始状态。 */
        private FailingSink(Long badLsn) {
            this.badLsn = badLsn;
        }

        @Override
/** 方法说明：按分片批量写入变更集，并推进持久化检查点。 */
public void write(int shardKey, List<ChangeSet> batch) {
            if (badLsn != null && batch.stream().anyMatch(changeSet -> badLsn.equals(changeSet.getLsn()))) {
                    throw new IllegalStateException("duplicate key lsn=" + badLsn);
            }
            batch.stream().map(ChangeSet::getLsn).forEach(writtenLsns::add);
        }

        @Override
/** 方法说明：将无法持久化的变更集写入死信记录，隔离坏数据。 */
public void moveToDeadLetter(ChangeSet changeSet, String errorDetail) {
            deadLetterLsns.add(changeSet.getLsn());
        }

        @Override
/** 方法说明：读取指定分片已经成功刷盘的最后 WAL 序号。 */
        public long lastCheckpoint(int shardKey) {
            return 0;
        }
    }

    private static final class TransientFailingSink implements StorageSink {
        private boolean fail = true;
        private final List<Long> writtenLsns = new ArrayList<>();
        private int deadLetterCount;

        @Override
        /** 方法说明：批量写入变更集（测试替身记录或模拟故障）。 */
        public void write(int shardKey, List<ChangeSet> batch) {
            if (fail) {
                fail = false;
                throw new RetryableStorageException("database connection reset", null);
            }
            batch.stream().map(ChangeSet::getLsn).forEach(writtenLsns::add);
        }

        @Override
        /** 方法说明：将变更集写入死信记录（测试替身）。 */
        public void moveToDeadLetter(ChangeSet changeSet, String errorDetail) {
            deadLetterCount++;
        }

        @Override
        /** 方法说明：返回分片已刷盘检查点（测试替身返回 0）。 */
        public long lastCheckpoint(int shardKey) {
            return 0;
        }
    }

    private static final class ConflictSink implements StorageSink {
        private final Long conflictLsn;
        private final List<Long> writtenLsns = new ArrayList<>();
        private final List<Long> acknowledgedLsns = new ArrayList<>();
        private int deadLetterCount;

        /** 方法说明：初始化冲突注入 Sink，保存需要触发乐观锁冲突的 LSN。 */
        private ConflictSink(Long conflictLsn) {
            this.conflictLsn = conflictLsn;
        }

        @Override
        /** 方法说明：批量写入变更集（测试替身记录或模拟故障）。 */
        public void write(int shardKey, List<ChangeSet> batch) {
            if (batch.stream().anyMatch(changeSet -> conflictLsn.equals(changeSet.getLsn()))) {
                throw new MyBatisStorageSink.OptimisticConflictException("task version conflict");
            }
            batch.stream().map(ChangeSet::getLsn).forEach(writtenLsns::add);
        }

        @Override
        /** 方法说明：确认预期乐观锁冲突并记录被收敛的变更集（测试桩）。 */
        public void acknowledgeExpectedConflict(int shardKey, ChangeSet changeSet, String detail) {
            acknowledgedLsns.add(changeSet.getLsn());
        }

        @Override
        /** 方法说明：将变更集写入死信记录（测试替身）。 */
        public void moveToDeadLetter(ChangeSet changeSet, String errorDetail) {
            deadLetterCount++;
        }

        @Override
        /** 方法说明：返回分片已刷盘检查点（测试替身返回 0）。 */
        public long lastCheckpoint(int shardKey) {
            return 0;
        }
    }

    private static final class CrossShardBatchSink implements StorageSink {
        private int writeBatchesCalls;
        private Map<Integer, List<ChangeSet>> lastBatches = Map.of();
        private final List<Integer> batchSizes = new ArrayList<>();

        @Override
        /** 方法说明：返回是否支持跨分片批量写入（测试替身）。 */
        public boolean supportsCrossShardBatching() {
            return true;
        }

        @Override
        /** 方法说明：批量写入变更集（测试替身记录或模拟故障）。 */
        public void write(int shardKey, List<ChangeSet> batch) {
            throw new AssertionError("cross-shard test must use writeBatches");
        }

        @Override
        /** 方法说明：批量写入多个分片的变更集（测试替身记录提交顺序）。 */
        public synchronized void writeBatches(Map<Integer, List<ChangeSet>> batches) {
            writeBatchesCalls++;
            lastBatches = batches;
            batchSizes.add(batches.values().stream().mapToInt(List::size).sum());
        }

        @Override
        /** 方法说明：将变更集写入死信记录（测试替身）。 */
        public void moveToDeadLetter(ChangeSet changeSet, String errorDetail) {
        }

        @Override
        /** 方法说明：返回分片已刷盘检查点（测试替身返回 0）。 */
        public long lastCheckpoint(int shardKey) {
            return 0;
        }
    }

    private static final class BlockingCrossShardSink implements StorageSink {
        private final CountDownLatch firstWriteStarted = new CountDownLatch(1);
        private final CountDownLatch releaseFirstWrite = new CountDownLatch(1);
        private final List<Long> writtenLsns = new ArrayList<>();
        private int writes;

        @Override
        /** 方法说明：返回是否支持跨分片批量写入（测试替身）。 */
        public boolean supportsCrossShardBatching() {
            return true;
        }

        @Override
        /** 方法说明：批量写入变更集（测试替身记录或模拟故障）。 */
        public void write(int shardKey, List<ChangeSet> batch) {
            writeBatches(Map.of(shardKey, batch));
        }

        @Override
        /** 方法说明：批量写入多个分片的变更集（测试替身记录提交顺序）。 */
        public void writeBatches(Map<Integer, List<ChangeSet>> batches) {
            writes++;
            if (writes == 1) {
                firstWriteStarted.countDown();
                try {
                    releaseFirstWrite.await(2, TimeUnit.SECONDS);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException("test interrupted", interrupted);
                }
            }
            batches.values().stream().flatMap(List::stream)
                    .map(ChangeSet::getLsn).forEach(writtenLsns::add);
        }

        @Override
        /** 方法说明：将变更集写入死信记录（测试替身）。 */
        public void moveToDeadLetter(ChangeSet changeSet, String errorDetail) {
        }

        @Override
        /** 方法说明：返回分片已刷盘检查点（测试替身返回 0）。 */
        public long lastCheckpoint(int shardKey) {
            return 0;
        }
    }

}
