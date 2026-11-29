/** 模块说明：定义 Join 汇聚到达事件，供 Kernel 持久化半汇聚状态。 */
package com.workflow.changeset;

/**
 * Join 汇聚到达事件。
 *
 * 依赖说明：
 * - Kernel 处理 JOIN 信号时，将本次到达的 Token ID 追加到 ChangeSet。
 * - StorageSink 持久化到 join_arrival 表，恢复编排据此重建半汇聚状态。
 */
public record JoinArrivalChange(Long instanceId, String joinNodeKey, Long tokenId) {

    /** 方法说明：校验 Join 到达事件字段非空。 */
    public JoinArrivalChange {
        if (instanceId == null) {
            throw new IllegalArgumentException("instanceId is required");
        }
        if (joinNodeKey == null || joinNodeKey.isBlank()) {
            throw new IllegalArgumentException("joinNodeKey is required");
        }
        if (tokenId == null) {
            throw new IllegalArgumentException("tokenId is required");
        }
    }
}