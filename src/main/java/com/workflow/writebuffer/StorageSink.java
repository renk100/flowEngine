/** 模块说明：流程引擎源码文件 StorageSink.java。 */
package com.workflow.writebuffer;

import com.workflow.changeset.ChangeSet;

import java.util.Map;
import java.util.List;

/**
 * Storage abstraction for MySQL now and future NewSQL/log sinks later.
 */
public interface StorageSink {
    /** 方法说明：按分片批量写入变更集，并推进持久化检查点。 */
    void write(int shardKey, List<ChangeSet> batch);

    /**
     * 方法说明：声明 Sink 是否能够在一个事务中处理多个分片的真实批次。
     * 默认关闭，避免自定义 Sink 被迫改变原有分片调度和失败语义。
     */
    default boolean supportsCrossShardBatching() {
        return false;
    }

    /**
     * 在一个提交边界内写入多个独立分片的变更。
     *
     * <p>默认实现逐分片调用旧接口，保持扩展 Sink 的兼容性；生产 MyBatis Sink
     * 覆盖该方法，在同一事务中执行跨分片真批量，并分别推进各分片 checkpoint。
     * 同一实例始终只属于一个分片，因此不会破坏实例内顺序。</p>
     */
    default void writeBatches(Map<Integer, List<ChangeSet>> batches) {
        if (batches == null || batches.isEmpty()) {
            return;
        }
        batches.forEach(this::write);
    }

    /** 方法说明：将无法持久化的变更集写入死信记录，隔离坏数据。 */
    void moveToDeadLetter(ChangeSet changeSet, String errorDetail);

    /**
     * 确认一个预期的乐观锁竞争已经被收敛；它不是坏数据，不应进入死信或标记实例异常。
     * 默认实现保持自定义 Sink 的兼容性；生产 MySQL Sink 会标记 WAL 已处理并推进分片检查点。
     */
    default void acknowledgeExpectedConflict(int shardKey, ChangeSet changeSet, String detail) {
        // 非持久化测试 Sink 无需额外动作，WriteBuffer 仍会清理本地待落库缓存。
    }

    /** 方法说明：读取指定分片已经成功刷盘的最后 WAL 序号。 */
    long lastCheckpoint(int shardKey);
}
