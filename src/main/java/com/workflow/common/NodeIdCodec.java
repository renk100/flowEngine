/** 模块说明：节点聚合 ID 的确定性编码——全引擎唯一实现（内核/提交器/缓存/子流程/查询共用）。 */
package com.workflow.common;

/**
 * 节点聚合 ID 编码器。
 *
 * <p>公式：{@code nodeId = |tokenId * 1_000_003 + nodeKey.hashCode()|}。必须满足三个性质：</p>
 * <ol>
 *   <li><b>确定性</b>：同一 (tokenId, nodeKey) 永远算出同一 ID——幂等恢复、路由回填、
 *       跨组件查询（提交器与查询侧）必须一致；</li>
 *   <li><b>低碰撞</b>：质数乘法混合 tokenId 与 hash，不同组合撞同一 long 的概率可忽略，
 *       避免任务/状态串节点；</li>
 *   <li><b>正值</b>：支持取绝对值；Long.MIN_VALUE 绝对值溢出，特判为 Long.MAX_VALUE。</li>
 * </ol>
 *
 * <p>为什么收敛为单一实现：历史上该公式在 6 个类中各有一份拷贝，任何一处修改不同步
 * 都会导致"任务归属节点错位"这类隐蔽缺陷；统一后修改只在一处发生。</p>
 */
public final class NodeIdCodec {
    /** 方法说明：工具类禁止实例化。 */
    private NodeIdCodec() {
    }

    /** 方法说明：按 Token 与节点 key 计算确定性节点聚合 ID。 */
    public static long nodeIdFor(long tokenId, String nodeKey) {
        long mixed = tokenId * 1_000_003L + nodeKey.hashCode();
        return mixed == Long.MIN_VALUE ? Long.MAX_VALUE : Math.abs(mixed);
    }
}