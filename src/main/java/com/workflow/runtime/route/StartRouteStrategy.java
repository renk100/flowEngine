/**
 * 模块说明：实现起始节点（START）的流向策略——流程入口"开场后把 Token 推向第一个真实节点"。
 */
package com.workflow.runtime.route;

import com.workflow.definition.model.Edge;

import java.util.ArrayList;
import java.util.List;

/**
 * 起始节点流向策略。START 不产生任务、不落业务变更，只决定"从入口往哪个真实节点走"。
 *
 * <p><strong>union 扇出语义</strong>（与网关条件路由不同）：start 的配置语义是
 * "表单字段命中的条件分支并行执行，无条件线始终执行"——即 <b>命中条件线 + 全部无条件线</b>
 * 都要走，按目标去重后：1 条 → MOVE；多条 → FORK 扇出；无 → NONE（fail-open）。</p>
 *
 * <p>注意：START 是普通节点扇出，不登记网关 fork 组（expectedJoinCount=0），故下游 join
 * 对它们 direct pass-through、不等待。</p>
 */
public class StartRouteStrategy implements RouteStrategy, RouteStrategyResolver.NamedRouteStrategy {
    private static final String NAME = "start";

    /** 方法说明：策略名，供注册表/定义引用。 */
    @Override
    public String name() {
        return NAME;
    }

    /** 方法说明：合并起始节点命中条件线与全部无条件线的目标，按目标数返回 fork、move 或 none。 */
    @Override
    public RouteDecision resolve(RouteContext ctx) {
        // ① union 目标集：命中条件线 + 全部无条件线（PASS），按目标去重。
        List<String> targets = new ArrayList<>();
        List<Edge> outgoing = ctx.routeTable() == null
                ? List.of()
                : ctx.routeTable().outgoing(ctx.nodeKey());
        if (outgoing != null) {
            for (Edge edge : outgoing) {
                if (edge.isConditional() && edge.condition().evaluate(ctx.variables())
                        && !targets.contains(edge.targetNodeKey())) {
                    targets.add(edge.targetNodeKey());
                }
            }
            for (Edge edge : outgoing) {
                if (edge.isUnconditional() && !targets.contains(edge.targetNodeKey())) {
                    targets.add(edge.targetNodeKey());
                }
            }
        }
        int depth = ctx.defaultChainDepth();

        if (targets.size() > 1) {
            // ② 多个并行出口 = PASS 扇出：走真 fork（普通扇出，不登记 join 汇聚）。
            return RouteDecision.fork(targets, depth);
        }
        if (targets.size() == 1) {
            // ③ 单一出口 = 直接自动流转到唯一目标。
            return RouteDecision.move(targets.getFirst(), depth);
        }
        // ④ 无出口兜底：fail-open 为 NONE（等人），避免运行时崩溃；正确性由编译期语义检查保证。
        return RouteDecision.none();
    }
}
