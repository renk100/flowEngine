/** 模块说明：流程引擎源码文件 WalRepository.java。 */
package com.workflow.wal;

import com.workflow.changeset.ChangeSet;

import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;
import com.workflow.common.Constants;

/**
 * Persistence dependency for WAL group commit channels.
 */
public interface WalRepository {
    /** 方法说明：声明当前 WAL 是否支持本地段安全回收，镜像适配器默认关闭。 */
    default boolean supportsGarbageCollection() {
        return false;
    }

    /** 方法说明：返回当前存在未刷 WAL 的分片；旧实现默认全扫描保持兼容。 */
    default List<Integer> selectUnflushedShardKeys() {
        return IntStream.range(0, Constants.SHARD_COUNT)
                .boxed().toList();
    }
    /** 方法说明：按分片顺序追加一批变更集，并返回对应的 WAL 序号。 */
    List<Long> appendBatch(int shardKey, List<ChangeSet> batch);

    /** 方法说明：查询指定分片在给定 LSN 之后、尚未落库（status=0）的 WAL 记录。 */
    List<WalEntry> selectUnflushedSinceLsn(int shardKey, long sinceLsn);

    /** 方法说明：按分片刷盘检查点安全回收已覆盖的完整 WAL 前缀，默认实现保持旧 Sink 兼容。 */
    default long garbageCollect(Map<Integer, Long> flushedCheckpoints) {
        return 0L;
    }
}
