/** 模块说明：定义 Join 汇聚完成后的状态清理事件。 */
package com.workflow.changeset;

import java.util.List;

/**
 * Join 汇聚完成后的状态清理事件。
 *
 * 依赖说明：
 * - Kernel 在满足汇聚阈值时，将本次 Join 的全部到达 Token ID 一并记录。
 * - StorageSink 删除 join_arrival 表中的对应半汇聚记录，防止过期残留。
 */
public record JoinArrivalRemoval(Long instanceId, String joinNodeKey, List<Long> tokenIds) {

    /** 兼容旧构造函数，tokenIds 默认为空。 */
    public JoinArrivalRemoval(Long instanceId, String joinNodeKey) {
        this(instanceId, joinNodeKey, List.of());
    }

    /** 方法说明：校验 Join 清理事件字段并复制执行 ID 列表。 */
    public JoinArrivalRemoval {
        if (instanceId == null) {
            throw new IllegalArgumentException("instanceId is required");
        }
        if (joinNodeKey == null || joinNodeKey.isBlank()) {
            throw new IllegalArgumentException("joinNodeKey is required");
        }
        tokenIds = List.copyOf(tokenIds == null ? List.of() : tokenIds);
    }
}