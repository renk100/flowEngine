/** 模块说明：将 ChangeSet 写入 durable WAL 后交给 MySQL 异步批量流水线。 */
package com.workflow.writebuffer;

import com.workflow.changeset.ChangeSet;
import com.workflow.runtime.cache.PendingChangeStore;
import com.workflow.runtime.metrics.EngineMetrics;
import com.workflow.wal.WalGroupCommitDispatcher;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.CompletableFuture;
import java.util.function.LongSupplier;

/**
 * 高吞吐提交路径。
 *
 * ACK 边界是 WAL appendBatch（本地文件仓储包含 force）已经成功；同实例仍由 Worker
 * 串行执行，PendingChangeStore 承担本节点 read-after-write，StorageSink 按分片
 * 批量写入 MySQL。MySQL 故障时 WriteBuffer 保留重试，进程重启时 RecoveryOrchestrator
 * 按 WAL 重放。该模式允许短暂的跨节点最终一致窗口，以换取入口吞吐。
 */
public final class AsyncPipelineCommitter implements DurableCommitter {
    private static final Logger log = LoggerFactory.getLogger(AsyncPipelineCommitter.class);
    private final WalGroupCommitDispatcher walDispatcher;
    private final WriteBuffer writeBuffer;
    private final LongSupplier lsnGenerator;
    private final EngineMetrics metrics;
    private final PendingChangeStore pendingChangeStore;

    /** 方法说明：创建 WAL 与异步 MySQL 共用的高吞吐提交器。 */
    public AsyncPipelineCommitter(WalGroupCommitDispatcher walDispatcher,
                                 WriteBuffer writeBuffer,
                                 LongSupplier lsnGenerator) {
        this(walDispatcher, writeBuffer, lsnGenerator, null, null);
    }

    /** 方法说明：创建带 WAL Future 等待指标的高吞吐提交器。 */
    public AsyncPipelineCommitter(WalGroupCommitDispatcher walDispatcher,
                                 WriteBuffer writeBuffer,
                                 LongSupplier lsnGenerator,
                                 EngineMetrics metrics) {
        this(walDispatcher, writeBuffer, lsnGenerator, metrics, null);
    }

    /** 方法说明：创建带 WAL Future 等待指标与在途变更登记的高吞吐提交器（确保 update 严格先于 WriteBuffer.offer）。 */
    public AsyncPipelineCommitter(WalGroupCommitDispatcher walDispatcher,
                                 WriteBuffer writeBuffer,
                                 LongSupplier lsnGenerator,
                                 EngineMetrics metrics,
                                 PendingChangeStore pendingChangeStore) {
        if (walDispatcher == null || writeBuffer == null || lsnGenerator == null) {
            throw new IllegalArgumentException("walDispatcher, writeBuffer and lsnGenerator are required");
        }
        this.walDispatcher = walDispatcher;
        this.writeBuffer = writeBuffer;
        this.lsnGenerator = lsnGenerator;
        this.metrics = metrics;
        this.pendingChangeStore = pendingChangeStore;
    }

    @Override
    /** 方法说明：分配 LSN、冻结 ChangeSet，等待 WAL 持久化后再异步进入落库队列。 */
    public CompletableFuture<Long> submit(ChangeSet changeSet) {
        CompletableFuture<Long> invalid = CommitSupport.prepare(changeSet, lsnGenerator);
        if (invalid != null) {
            return invalid;
        }
        long submittedNanos = System.nanoTime();
        CompletableFuture<Long> walFuture = walDispatcher.submit(changeSet);
        CompletableFuture<Long> result = walFuture.thenApply(durableLsn -> {
            // 必须在投递 WriteBuffer 之前登记 PendingChangeStore，消除 flush+evict 抢跑导致的读空窗口。
            if (pendingChangeStore != null && changeSet.getInstanceId() != null) {
                pendingChangeStore.update(changeSet.getInstanceId(), changeSet);
            }
            // 只有 WAL Future 完成后才允许数据库消费者看到记录，避免 DB 先于 WAL 成功。
            WriteBuffer.OfferResult offerResult = writeBuffer.offer(changeSet);
            if (offerResult == WriteBuffer.OfferResult.REJECTED_FULL) {
                // WAL 已经 durable，此处不能向调用方返回失败，否则重试可能重复执行业务命令；
                // 恢复线程会依据 WAL/检查点重新把该记录送入 WriteBuffer。
                log.warn("WAL 已持久化但 WriteBuffer 已满，等待恢复补刷 instanceId={} lsn={}",
                        changeSet.getInstanceId(), durableLsn);
            }
            return durableLsn;
        });
        if (metrics != null) {
            result.whenComplete((ignored, error) -> metrics.walFutureWait(System.nanoTime() - submittedNanos));
        }
        return result;
    }

    @Override
    /** 方法说明：将 WAL 和 WriteBuffer 的高水位联动到入口背压。 */
    public boolean isBackpressured() {
        return walDispatcher.isBackpressured() || writeBuffer.isBackpressured();
    }

    @Override
    /** 方法说明：提交器不拥有 WAL/WriteBuffer 生命周期，由 Spring 分别关闭。 */
    public void close() {
        // 生命周期由 WalGroupCommitDispatcher 和 WriteBuffer Bean 管理。
    }
}
