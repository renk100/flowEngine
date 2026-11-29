/** 模块说明：流程引擎源码文件 ShardFlushOffsetEntity.java。 */
package com.workflow.persistence.entity;

/**
 * 分片 WAL 刷盘检查点的批量写入载体。
 *
 * <p>依赖说明：仅由 MyBatis Mapper 使用，避免跨分片 Group Commit 为每个分片
 * 单独执行一次 checkpoint UPDATE。</p>
 */
public record ShardFlushOffsetEntity(int shardKey, long lastFlushedLsn) {
}
