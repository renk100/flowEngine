/** 模块说明：定义流程定义节点轨迹的只读聚合视图。 */
package com.workflow.instance;

import java.time.LocalDateTime;
import java.util.List;

/**
 * 流程定义节点轨迹：最近若干实例的节点访问次数与边流转次数。
 *
 * 依赖说明：
 * - 仅统计 node_transition_log，弱一致读，允许 WAL 落库窗口内少量滞后。
 * - 访问次数按“到达节点”的流转记录累计，START 记录也会计入起点节点。
 */
public record DefinitionTrajectoryView(
        Long processDefId,
        int instanceLimit,
        long instanceCount,
        long totalTransitions,
        LocalDateTime firstOccurredAt,
        LocalDateTime lastOccurredAt,
        List<NodeVisit> nodes,
        List<EdgeVisit> edges) {

    /** 节点访问统计。 */
    public record NodeVisit(String nodeDefKey, long visitCount) {
    }

    /** 边流转统计；来源为空表示实例启动记录。 */
    public record EdgeVisit(String fromNodeDefKey, String toNodeDefKey, long traversalCount) {
    }

    /** 轨迹摘要；无任何记录时各计数为 0、时间为空。 */
    public record Summary(
            long instanceCount,
            long totalTransitions,
            LocalDateTime firstOccurredAt,
            LocalDateTime lastOccurredAt) {

        /** 方法说明：创建空摘要。 */
        public static Summary empty() {
            return new Summary(0, 0, null, null);
        }
    }

    /** 方法说明：没有轨迹数据时的空视图。 */
    public static DefinitionTrajectoryView empty(Long processDefId, int instanceLimit) {
        return new DefinitionTrajectoryView(
                processDefId, instanceLimit, 0, 0, null, null, List.of(), List.of());
    }
}
