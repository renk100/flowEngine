/** 模块说明：流程引擎源码文件 WalGroupCommitDispatcher.java。 */
package com.workflow.wal;

import com.workflow.changeset.ChangeSet;
import com.workflow.runtime.metrics.EngineMetrics;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import com.workflow.common.ShardHash;

/**
 * 将 ChangeSet 按固定 WAL 段分发到并行 group-commit 通道。
 *
 * 本地 WAL 每个段只有一个提交线程和一个 fsync；同一实例固定进入同一段，
 * 不同实例可以并行持久化，避免全局单文件成为 ACK 瓶颈。
 */
public class WalGroupCommitDispatcher implements WalWriter {
    private final WalGroupCommitChannel[] channels;

/** 方法说明：初始化按分片选择 WAL 通道的提交分发器。 */
    public WalGroupCommitDispatcher(WalGroupCommitChannel[] channels) {
        this.channels = channels;
    }

    /** 方法说明：创建使用内存 WAL 仓库的多通道提交分发器。 */
    public static WalGroupCommitDispatcher inMemory(
            WalRepository repository, int channelCount, int maxBatchSize, Duration linger) {
        return inMemory(repository, channelCount, maxBatchSize, linger, null);
    }

    /** 方法说明：创建带共享执行器指标的 WAL 分发器，所有通道复用同一快照。 */
    public static WalGroupCommitDispatcher inMemory(
            WalRepository repository, int channelCount, int maxBatchSize, Duration linger,
            EngineMetrics metrics) {
        WalGroupCommitChannel[] channels = new WalGroupCommitChannel[Math.max(1, channelCount)];
        for (int i = 0; i < channels.length; i++) {
            channels[i] = new WalGroupCommitChannel(i, repository, 10_000, maxBatchSize, linger, metrics);
        }
        return new WalGroupCommitDispatcher(channels);
    }

    @Override
/** 方法说明：按变更集所属分片选择 WAL 通道并提交写入。 */
    public CompletableFuture<Long> submit(ChangeSet changeSet) {
        int idx = ShardHash.shardOf(changeSet.getInstanceId(), channels.length);
        return channels[idx].submit(changeSet);
    }

    /** 方法说明：任一 WAL 通道达到高水位时触发入口背压。 */
    public boolean isBackpressured() {
        for (WalGroupCommitChannel channel : channels) {
            if (channel.isBackpressured()) return true;
        }
        return false;
    }

/** 方法说明：停止后台提交线程并唤醒等待中的请求。 */
    public void shutdown() {
        for (WalGroupCommitChannel channel : channels) {
            channel.shutdown();
        }
    }
}
