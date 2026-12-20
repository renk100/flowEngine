/** 模块说明：定义带实例和 LSN 元数据的 Token 存储快照。 */
package com.workflow.runtime.token;

import com.workflow.runtime.model.ExecutionToken;

import java.time.LocalDateTime;

/**
 * Stored ExecutionToken snapshot.
 *
 * 依赖说明：
 * - token 是不可变 ExecutionToken 快照。
 * - instanceId 和 lastAppliedLsn 用于恢复和 WAL 增量回放。
 * - updatedAt 为数据库持久化的 Token 最近更新时间（即当前节点激活/状态变更时间），供查询展示稳定时间。
 */
public record StoredExecutionToken(Long instanceId, long lastAppliedLsn, ExecutionToken token,
                                   LocalDateTime updatedAt) {

    /** 兼容构造函数：无持久化时间元数据（内存仓库/旧测试使用）。 */
    public StoredExecutionToken(Long instanceId, long lastAppliedLsn, ExecutionToken token) {
        this(instanceId, lastAppliedLsn, token, null);
    }

    /** 方法说明：校验存储快照元数据，避免恢复时丢失实例或 LSN。 */
    public StoredExecutionToken {
        if (instanceId == null || instanceId <= 0) {
            throw new IllegalArgumentException("instanceId must be positive");
        }
        if (lastAppliedLsn < 0) {
            throw new IllegalArgumentException("lastAppliedLsn cannot be negative");
        }
        if (token == null) {
            throw new IllegalArgumentException("token is required");
        }
    }
}
