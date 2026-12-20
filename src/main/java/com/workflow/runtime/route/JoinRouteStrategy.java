/** 模块说明：实现汇聚网关（JOIN_GATEWAY）的流向策略——声明汇聚并等待分支到齐。 */
package com.workflow.runtime.route;

/**
 * 汇聚网关流向策略。JOIN 本身不做"往哪走"的普通跳转，而是声明"我要汇聚"：
 * 需要若干分支到达后合并，再沿唯一继续路径（join 出边）流转。
 * <p>规则：返回 JOIN 决策（targets=[join 节点]、joinRequiredCount 取上下文提示值）。
 * 真正的汇聚条件由 Kernel 按<strong>fork 组动态 count</strong> 反查判定（expectedCount -
 * droppedCount，结合 wait_all/drop_terminated 模式），而非该信号里的静态提示值。</p>
 */
public class JoinRouteStrategy implements RouteStrategy, RouteStrategyResolver.NamedRouteStrategy {
    private static final String NAME = "join";

    /** 方法说明：策略名，供注册表/定义引用。 */
    public String name() {
        return NAME;
    }

    /** 方法说明：为汇聚网关返回 JOIN 决策，声明目标节点与期望汇聚数。 */
    @Override
    public RouteDecision resolve(RouteContext ctx) {
        // 声明汇聚：目标即 join 节点自身；requiredCount 取上下文提示值（真实收敛在 Kernel 侧按 fork 组动态判定）。
        return RouteDecision.join(ctx.nodeKey(), ctx.defaultChainDepth(), ctx.joinRequiredCount());
    }
}
