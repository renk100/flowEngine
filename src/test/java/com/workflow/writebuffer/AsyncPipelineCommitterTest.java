/** 模块说明：验证异步落库提交器的 ACK 必须以 WAL 真正持久化完成为边界。 */
package com.workflow.writebuffer;

import com.workflow.changeset.ChangeSet;
import com.workflow.wal.WalGroupCommitDispatcher;
import com.workflow.wal.WalRepository;
import com.workflow.wal.WalEntry;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AsyncPipelineCommitterTest {

    @Test
    /** 方法说明：验证 ACK 不会早于 WAL appendBatch（包含 force）完成，且 WAL 完成后才进入落库队列。 */
    void completesAckAfterWalDurability() throws Exception {
        CountDownLatch appendEntered = new CountDownLatch(1);
        CountDownLatch releaseAppend = new CountDownLatch(1);
        WalRepository repository = blockingRepository(appendEntered, releaseAppend, false);
        WalGroupCommitDispatcher dispatcher = WalGroupCommitDispatcher.inMemory(
                repository, 1, 1, Duration.ofMillis(1));
        WriteBuffer writeBuffer = new WriteBuffer(new NoOpSink(), 100, 100, null,
                null, 1_000);
        try {
            AsyncPipelineCommitter committer = new AsyncPipelineCommitter(
                    dispatcher, writeBuffer, () -> 101L);
            CompletableFuture<Long> ack = committer.submit(changeSet(1L));

            assertTrue(appendEntered.await(1, TimeUnit.SECONDS));
            assertFalse(ack.isDone(), "ACK must wait for the WAL durability future");
            assertEquals(0, writeBuffer.queuedCount(),
                    "database queue must not consume a record before WAL durability");

            releaseAppend.countDown();
            assertEquals(101L, ack.get(1, TimeUnit.SECONDS));
            assertEquals(1, writeBuffer.queuedCount());
        } finally {
            releaseAppend.countDown();
            dispatcher.shutdown();
            writeBuffer.close();
        }
    }

    @Test
    /** 方法说明：验证 WAL 失败会传播到 ACK，避免返回成功后静默丢失持久化记录。 */
    void propagatesWalFailureToAck() {
        WalRepository repository = blockingRepository(new CountDownLatch(0),
                new CountDownLatch(0), true);
        WalGroupCommitDispatcher dispatcher = WalGroupCommitDispatcher.inMemory(
                repository, 1, 1, Duration.ofMillis(1));
        WriteBuffer writeBuffer = new WriteBuffer(new NoOpSink(), 100, 100, null,
                null, 1_000);
        try {
            AsyncPipelineCommitter committer = new AsyncPipelineCommitter(
                    dispatcher, writeBuffer, new AtomicLong(200)::incrementAndGet);
            CompletableFuture<Long> ack = committer.submit(changeSet(2L));

            assertThrows(Exception.class, ack::join);
            assertEquals(0, writeBuffer.queuedCount());
        } finally {
            dispatcher.shutdown();
            writeBuffer.close();
        }
    }

    /** 方法说明：构造可阻塞或失败的 WAL 仓库，模拟 force 尚未完成和磁盘写失败。 */
    private static WalRepository blockingRepository(CountDownLatch appendEntered,
                                                     CountDownLatch releaseAppend,
                                                     boolean fail) {
        return new WalRepository() {
            @Override
            /** 方法说明：批量追加变更集并返回分配的 LSN（测试桩）。 */
            public List<Long> appendBatch(int shardKey, List<ChangeSet> batch) {
                appendEntered.countDown();
                try {
                    if (!releaseAppend.await(1, TimeUnit.SECONDS)) {
                        throw new IllegalStateException("test WAL append timeout");
                    }
                } catch (InterruptedException error) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException("test WAL append interrupted", error);
                }
                if (fail) {
                    throw new IllegalStateException("test WAL force failure");
                }
                List<Long> lsns = new ArrayList<>(batch.size());
                for (ChangeSet changeSet : batch) {
                    long lsn = changeSet.getLsn() == null ? 1L : changeSet.getLsn();
                    changeSet.setLsn(lsn);
                    changeSet.freeze();
                    lsns.add(lsn);
                }
                return lsns;
            }

            @Override
            /** 方法说明：按分片与起始 LSN 查询未刷盘日志（测试替身）。 */
            public List<WalEntry> selectUnflushedSinceLsn(int shardKey, long sinceLsn) {
                return List.of();
            }
        };
    }

    /** 方法说明：创建最小 ChangeSet，避免测试把业务字段构造开销混入 ACK 语义验证。 */
    private static ChangeSet changeSet(long instanceId) {
        ChangeSet changeSet = new ChangeSet();
        changeSet.setInstanceId(instanceId);
        changeSet.setNodeId(1L);
        return changeSet;
    }

    /** 方法说明：测试用空落库实现；本测试只观察是否进入 WriteBuffer。 */
    private static final class NoOpSink implements StorageSink {
        @Override
        /** 方法说明：空落库实现，故意不触发异步刷盘以观察入队时机。 */
        public void write(int shardKey, List<ChangeSet> batch) {
            // 测试故意不触发异步刷盘，避免干扰队列进入时机断言。
        }

        @Override
        /** 方法说明：断言不会进入死信处理，被调用即抛出错误。 */
        public void moveToDeadLetter(ChangeSet changeSet, String errorDetail) {
            throw new AssertionError("test should not move a WAL record to dead letter");
        }

        @Override
        /** 方法说明：返回分片已刷盘检查点（测试替身返回 0）。 */
        public long lastCheckpoint(int shardKey) {
            return 0L;
        }
    }
}
