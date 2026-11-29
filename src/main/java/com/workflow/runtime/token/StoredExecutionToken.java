/** 模块说明：定义带实例和 LSN 元数据的 Token 存储快照。 */
package com.workflow.runtime.token;

import com.workflow.runtime.model.ExecutionToken;

/**
 * Stored ExecutionToken snapshot.
 *
 * 依赖说明：
 * - token 是不可变 ExecutionToken 快照。
 * - instanceId 和 lastAppliedLsn 用于恢复和 WAL 增量回放。
 */
public record StoredExecutionToken(Long instanceId, long lastAppliedLsn, ExecutionToken token) {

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
