/**
 * 模块说明：实现排他网关（EXCLUSIVE_GATEWAY）的流向策略——单分支条件路由。
 */
package com.workflow.runtime.route;

import java.util.List;

import com.workflow.definition.model.Edge;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


/**
 * 排他网关流向策略。排他意味着"一次只走一条分支"，按条件命中择一。
 * <p>规则：优先取<strong>首个条件命中的分支</strong>（表达式按变量帧求值）；无命中则走
 * <strong>无条件默认线</strong>；两者都没有 → NONE（等人，Token 停在网关）。</p>
 * <p>之所以按"首个命中"而非"全部命中"：排他网关语义是互斥分支，最多激活一条。</p>
 */
public class ExclusiveRouteStrategy implements RouteStrategy, RouteStrategyResolver.NamedRouteStrategy {
    private static final Logger log = LoggerFactory.getLogger(ExclusiveRouteStrategy.class);
    private static final String NAME = "exclusive";

    /** 方法说明：策略名，供注册表/定义引用。 */
    public String name() {
        return NAME;
    }

    /** 方法说明：按动态指派、条件命中、默认出线顺序为排他网关选择唯一分支，无命中时返回 NONE。 */
    @Override
    public RouteDecision resolve(RouteContext ctx) {
        List<Edge> edges = ctx.routeTable() == null
                ? List.of() : ctx.routeTable().outgoing(ctx.nodeKey());
        int depth = ctx.defaultChainDepth();

        // ⓪ 最高优先级：前置节点动态指派的网关分支（优先于所有条件表达式求值）。
        List<String> designated = ctx.gatewayDesignations().get(ctx.nodeKey());
        if (designated != null && !designated.isEmpty()) {
            String target = designated.getFirst();
            boolean validEdge = edges.stream().anyMatch(edge -> edge.targetNodeKey().equals(target));
            if (validEdge) {
                log.debug("排他网关命中动态指派分支 instanceId={} nodeKey={} -> target={}",
                        ctx.instanceId(), ctx.nodeKey(), target);
                return RouteDecision.move(target, depth);
            }
            log.warn("排他网关动态指派目标不在出边列表中，回退条件求值 instanceId={} nodeKey={} target={}",
                    ctx.instanceId(), ctx.nodeKey(), target);
        }

        // ① 优先首个条件命中的分支（按变量帧求值）。
        for (Edge edge : edges) {
            if (edge.isConditional() && edge.condition().evaluate(ctx.variables())) {
                return RouteDecision.move(edge.targetNodeKey(), depth);
            }
        }
        // ② 无条件命中的分支则回退到无条件默认线。
        for (Edge edge : edges) {
            if (edge.isUnconditional()) {
                return RouteDecision.move(edge.targetNodeKey(), depth);
            }
        }
        // ③ 无一命中且无默认线：NONE，等待条件变量满足后的重新调度（正常等待路径只打 DEBUG，避免重评估反复刷 WARN）。
        log.debug("排他网关无命中条件且无默认出口，Token 停留在网关等待条件满足 instanceId={} nodeKey={} variableKeys={}",
                ctx.instanceId(), ctx.nodeKey(), ctx.variables().keySet());
        return RouteDecision.none();
    }
}
