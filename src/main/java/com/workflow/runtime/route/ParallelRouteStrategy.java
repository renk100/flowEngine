/** 模块说明：实现并行网关（PARALLEL_GATEWAY）的流向策略——全部出线并行扇出。 */
package com.workflow.runtime.route;

import com.workflow.definition.model.Edge;

import java.util.List;

/**
 * 并行网关流向策略。并行网关的语义是"所有出线同时激活"，每条线派生一个并行子 Token。
 * <p>规则：取节点全部出线目标，逐条 FORK；无出线兜底直接 MOVE 到 end（定义错误 fail-open）。
 * 这是<strong>网关类 fork</strong>——策略决策后由调用方用 targets.size() 作为 expectedJoinCount
 * 登记到 fork 组，使下游 join 能按"实际并行分支数"动态汇聚，而非编译期静态入边数。</p>
 */
public class ParallelRouteStrategy implements RouteStrategy, RouteStrategyResolver.NamedRouteStrategy {
    private static final String NAME = "parallel";

    /** 方法说明：策略名，供注册表/定义引用。 */
    public String name() {
        return NAME;
    }

    /** 方法说明：为并行网关返回全部出线目标的 fork 决策，无出线时兜底移动到结束节点。 */
    @Override
    public RouteDecision resolve(RouteContext ctx) {
        // 取节点的全部出线目标（并行网关不分条件，全走）。
        List<String> targets = ctx.routeTable() == null ? List.of()
                : ctx.routeTable().outgoing(ctx.nodeKey()).stream()
                        .map(Edge::targetNodeKey)
                        .toList();
        int depth = ctx.defaultChainDepth();

        if (!targets.isEmpty()) {
            return RouteDecision.forkGateway(targets, depth);
        }
        // 无出线兜底：直接移向 end（正常由编译期检查保证有出线）。
        return RouteDecision.move("end", depth);
    }
}
