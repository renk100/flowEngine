/** 模块说明：定义网关 fork 组汇聚配额的持久化变更。 */
package com.workflow.changeset;

/**
 * 网关 fork 组的汇聚配额变更（fork 时登记、分支剔除时更新）。
 *
 * <p>为什么必须持久化：{@code expectedCount} 是 fork 那一刻按实际命中分支数确定的，
 * 无法用编译期静态入边数替代（条件分支未命中会导致 Join 死等）。该值只存在内存时，
 * 进程重启后 Join 会退化成 required=1，导致分支提前合并、下游重复执行。</p>
 *
 * <p>落库语义：与 Token 快照/节点状态在同一个 ChangeSet、同一个 WAL 记录中提交，
 * 保证"分支派生/剔除"与"汇聚配额"原子一致；重放时由 StorageSink 按 forkTokenId
 * 幂等 upsert，后到的 ChangeSet 覆盖先到的值。</p>
 *
 * @param instanceId    所属流程实例 ID，用于按实例清理残留
 * @param forkTokenId   网关 fork 父 Token ID（全局唯一），子分支通过 parentTokenId 反查
 * @param expectedCount fork 时实际派生的分支数（只含条件命中的出线）
 * @param droppedCount  DROP_TERMINATED 模式下已剔除的终止分支数
 */
public record ForkGroupChange(
        Long instanceId,
        Long forkTokenId,
        int expectedCount,
        int droppedCount) {

    /** 方法说明：校验汇聚配额，避免坏数据进入 WAL 和恢复链路。 */
    public ForkGroupChange {
        if (instanceId == null || instanceId <= 0) {
            throw new IllegalArgumentException("instanceId must be positive");
        }
        if (forkTokenId == null || forkTokenId <= 0) {
            throw new IllegalArgumentException("forkTokenId must be positive");
        }
        if (expectedCount <= 0) {
            throw new IllegalArgumentException("expectedCount must be positive");
        }
        if (droppedCount < 0) {
            throw new IllegalArgumentException("droppedCount cannot be negative");
        }
    }
}
