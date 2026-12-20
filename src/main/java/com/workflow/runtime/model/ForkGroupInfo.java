/** 模块说明：定义一次网关 fork 的汇聚信息，join 据此动态确定需等待的分支数。 */
package com.workflow.runtime.model;

/**
 * 一次网关 fork 的汇聚信息（运行时，集中存放）。
 *
 * <p>为什么不用编译期静态入边数：并行/包容网关 fork 的分支是<strong>条件的</strong>，
 * 实际派生几条运行时才确定（如包容网关只走条件命中的线）。若 join 用静态入边数，
 * 实际未命中的分支永远不到达 → join 永远等不满 → 死锁。</p>
 *
 * <p>因此 expectedCount 必须在 <strong>fork 那一刻</strong>由网关按实际派生分支数确定，
 * 登记在集中存储，join 汇聚时读取。普通节点扇出（start/审批 PASS 多线）不登记此信息，
 * join 对它们直接穿过、不等待。</p>
 *
 * <p>droppedCount 记录 DROP_TERMINATED 模式下已剔除的分支数：某网关分支进入脱离终态
 * （REJECTED/JUMPED/VOIDED）时累加。是否应用剔除由 join 节点自身的
 * {@link com.workflow.definition.model.JoinDependency#joinMode()} 决定——WAIT_ALL 忽略、
 * DROP_TERMINATED 使用 expectedCount - droppedCount。</p>
 *
 * @param expectedCount 本次网关 fork 实际派生的分支数（条件只算命中的）。
 * @param droppedCount  已进入脱离终态（REJECTED/JUMPED/VOIDED）、不再到 join 的分支数。
 */
public record ForkGroupInfo(
        int expectedCount,
        int droppedCount) {

    /** 方法说明：校验期望分支数为正且剔除数为非负，创建 fork 汇聚信息。 */
    public ForkGroupInfo {
        if (expectedCount <= 0) {
            throw new IllegalArgumentException("expectedCount must be positive");
        }
        if (droppedCount < 0) {
            throw new IllegalArgumentException("droppedCount cannot be negative");
        }
    }

    /** 方法说明：按汇聚模式求仍需等待到达 join 的分支数。
     *  WAIT_ALL 忽略剔除（严格等满 expectedCount）；DROP_TERMINATED 用 expectedCount - droppedCount。 */
    public int required(JoinMode joinMode) {
        if (joinMode == JoinMode.DROP_TERMINATED) {
            return Math.max(1, expectedCount - droppedCount);
        }
        return expectedCount;
    }

    /** 汇聚模式：控制网关分支被剔除/终态化后是否仍必须等满全部 count。（配在 JOIN 节点定义上） */
    public enum JoinMode {
        /** 必须等满全部实际分支数（默认，兼容严格并行汇聚语义）。 */
        WAIT_ALL,
        /** 分支进入脱离终态（REJECTED/JUMPED/VOIDED）即从需到达数剔除，join 提前放行。 */
        DROP_TERMINATED
    }
}
