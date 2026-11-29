/** 模块说明：定义网关 fork 组汇聚完成后的清理事件。 */
package com.workflow.changeset;

/**
 * 网关 fork 组清理事件（Join 收敛完成时产生）。
 *
 * <p>为什么收敛后立即删除：fork 组只服务于"在途汇聚"，完成后不再需要；
 * 立即删除可把 {@code fork_group_state} 控制在"当前活跃并行分支"量级，
 * 避免随历史实例无限增长，也不需要额外的归档表。</p>
 *
 * <p>与 Join 到达清理同属一个 ChangeSet：Join 收敛、分支 Token 终态化、
 * fork 组删除必须原子提交，崩溃恢复后才能保持一致。</p>
 *
 * @param instanceId  所属流程实例 ID，便于日志和按实例排查
 * @param forkTokenId 已收敛的网关 fork 父 Token ID
 */
public record ForkGroupRemoval(Long instanceId, Long forkTokenId) {

    /** 方法说明：校验清理事件字段，缺一不可。 */
    public ForkGroupRemoval {
        if (instanceId == null || instanceId <= 0) {
            throw new IllegalArgumentException("instanceId must be positive");
        }
        if (forkTokenId == null || forkTokenId <= 0) {
            throw new IllegalArgumentException("forkTokenId must be positive");
        }
    }
}
