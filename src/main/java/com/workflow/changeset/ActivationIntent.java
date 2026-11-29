/** 模块说明：定义异步流转的激活意图持久化记录。 */
package com.workflow.changeset;

/**
 * 异步流转（TransitionMode.ASYNC）的激活意图。
 *
 * <p>语义：某个 Token 已由决策单元推进到节点 {@code nodeKey}，但该节点
 * 尚未被 dispatch（未执行节点、未建任务）。异步驱动消费本意图后，
 * 从该节点继续跑自动段（每个自动段一个独立 WAL 单元），直到下一个"人点"。</p>
 *
 * <p>为什么与决策单元同 ChangeSet/WAL 落库：激活意图是"决策已提交、下游待执行"的
 * 唯一持久化锚点。若意图单独开事务写入，崩溃窗口会丢失意图、流程悄悄丢链；
 * 同 WAL 记录落库后，崩溃恢复/周期扫描可按意图补投，保证下游最终必达。</p>
 *
 * <p>幂等设计：nodeId = nodeIdFor(tokenId, nodeKey) 确定性派生，驱动处理前
 * 检查节点是否已激活（已有任务/已终态）则跳过，WAL 重放不会重复激活。</p>
 *
 * @param instanceId  所属流程实例 ID
 * @param tokenId 需要继续推进的 Token ID
 * @param nodeKey     待激活/续跑的节点 key（Token 当前所在节点）
 * @param budget      该自动段允许的最大链深（沿用内核链深预算，防失控）
 */
public record ActivationIntent(Long instanceId, long tokenId, String nodeKey, int budget) {

    /** 方法说明：校验意图字段完整性，缺一不可（缺失会让异步驱动无法定位续跑点）。 */
    public ActivationIntent {
        if (instanceId == null) {
            throw new IllegalArgumentException("instanceId is required");
        }
        if (nodeKey == null || nodeKey.isBlank()) {
            throw new IllegalArgumentException("nodeKey is required");
        }
        if (budget <= 0) {
            throw new IllegalArgumentException("budget must be positive");
        }
    }
}