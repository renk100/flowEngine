/** 模块说明：归属亲和的实例 ID 分配器——保证新实例的 shard 归属本节点。 */
package com.workflow.runtime.ownership;

import java.util.function.LongSupplier;

/**
 * 归属亲和的实例 ID 分配器：生成 ID 时要求其分片归属本节点。
 *
 * <p><b>为什么需要</b>：多节点部署下，实例 ID 由"接收 start 请求的节点"现场生成，
 * 但后续命令按 instanceId 路由到归属节点。如果生成出的 ID 恰好归属其他节点，
 * 实例数据与本地 WAL 会落在非归属节点——该节点永久宕机时已 ACK 数据无人可恢复，
 * 且 start 请求本身会被归属校验拒绝（网关无法预先知道尚未生成的 ID 归属）。
 * 解法：生成 ID 时按归属重试采样（期望 N 次，N=节点数），使"创建节点 = 归属节点"，
 * 既保持既有哈希分片方案不变，也不引入任何协调组件。</p>
 *
 * <p>单节点部署（nodeCount≤1）或未注入归属时直接透传，零开销。</p>
 */
public final class LocalOwnedIdAllocator implements LongSupplier {
    private final LongSupplier delegate;
    private final ShardOwnership ownership;

    /** 方法说明：包装原始 ID 生成器，按归属亲和约束采样；ownership 为 null 时透传。 */
    public LocalOwnedIdAllocator(LongSupplier delegate, ShardOwnership ownership) {
        if (delegate == null) {
            throw new IllegalArgumentException("delegate is required");
        }
        this.delegate = delegate;
        this.ownership = ownership;
    }

    @Override
    /** 方法说明：返回一个分片归属本节点的 ID；多节点下按期望 N 次重试采样。 */
    public long getAsLong() {
        ShardOwnership local = ownership;
        if (local == null || local.nodeCount() <= 1) {
            return delegate.getAsLong();
        }
        // 上限 64*N：单次失败概率 (1-1/N)，64*N 次全失败概率约 e^-64（实际不可达），
        // 超限说明归属配置异常（如 nodeCount 与哈希实现不一致），快速失败而非死循环。
        int maxAttempts = Math.max(64, local.nodeCount() * 64);
        for (int attempt = 0; attempt < maxAttempts; attempt++) {
            long candidate = delegate.getAsLong();
            if (local.isLocalOwner(candidate)) {
                return candidate;
            }
        }
        throw new IllegalStateException("无法在 " + maxAttempts
                + " 次内分配本节点归属的实例 ID，请检查 workflow.node-count/node-id 配置");
    }
}