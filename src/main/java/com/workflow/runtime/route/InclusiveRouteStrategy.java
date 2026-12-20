/**
 * 模块说明：实现包容网关（INCLUSIVE_GATEWAY）的流向策略——全部命中条件并行 fork。
 */
package com.workflow.runtime.route;

import com.workflow.definition.model.Edge;

import java.util.List;

/**
 * 包容网关流向策略。包容语义是"所有条件命中的分支都激活"，未命中的跳过。
 * <p>规则：取<strong>全部条件命中</strong>的分支目标：多于 1 → FORK（并行）；恰 1 → MOVE（退化单路）；
 * 无命中 → 回退无条件默认线（1 条）；仍无 → NONE。</p>
 * <p><strong>死锁修复的关键</strong>：这里只取"条件命中的线"，实际分支数运行时才确定。
 * 调用方用 targets.size() 作 expectedJoinCount 登记 fork 组，下游 join 才能按实际分支数动态
 * 汇聚（而非编译期静态入边数——否则未命中的分支永远等不到，join 死锁）。</p>
 */
public class InclusiveRouteStrategy implements RouteStrategy, RouteStrategyResolver.NamedRouteStrategy {
    private static final String NAME = "inclusive";

    /** 方法说明：策略名，供注册表/定义引用。 */
    public String name() {
        return NAME;
    }

    /** 方法说明：为包容网关计算全部命中分支，按分支数量返回并行 fork、单路移动或回退默认出线。 */
    @Override
    public RouteDecision resolve(RouteContext ctx) {
        List<Edge> edges = ctx.routeTable() == null ? List.of() : ctx.routeTable().outgoing(ctx.nodeKey());
        int depth = ctx.defaultChainDepth();

        // ⓪ 最高优先级：前置节点动态指派的网关分支（优先于所有条件表达式求值）。
        List<String> designated = ctx.gatewayDesignations().get(ctx.nodeKey());
        if (designated != null && !designated.isEmpty()) {
            List<String> validTargets = designated.stream()
                    .filter(target -> edges.stream().anyMatch(edge -> edge.targetNodeKey().equals(target)))
                    .distinct()
                    .toList();
            if (validTargets.size() > 1) {
                return RouteDecision.forkGateway(validTargets, depth);
            }
            if (validTargets.size() == 1) {
                return RouteDecision.move(validTargets.getFirst(), depth);
            }
        }

        // ① 全部条件命中的分支目标（按变量帧求值）。
        List<String> matched = edges.stream()
                .filter(Edge::isConditional)
                .filter(edge -> edge.condition().evaluate(ctx.variables()))
                .map(Edge::targetNodeKey)
                .toList();

        // ② 有命中：命中多条 → 并行 fork（登记 join 汇聚）；恰一条 → 退化单路 MOVE。
        if (matched.size() > 1) {
            return RouteDecision.forkGateway(matched, depth);
        }
        if (matched.size() == 1) {
            return RouteDecision.move(matched.getFirst(), depth);
        }

        // ③ 无任何命中：回退到全部出线目标（与旧 inclusiveGatewayTargets 语义一致——
        //    包容网关在无条件命中时视全部出线为默认并行分支，避免误判单路）。
        List<String> all = edges.stream().map(Edge::targetNodeKey).toList();
        if (all.size() > 1) {
            return RouteDecision.forkGateway(all, depth);
        }
        if (all.size() == 1) {
            return RouteDecision.move(all.getFirst(), depth);
        }
        // ④ 仍无出线：NONE，等待条件变量满足后重新调度。
        return RouteDecision.none();
    }
}
