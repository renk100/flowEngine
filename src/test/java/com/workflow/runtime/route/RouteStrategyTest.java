/** 模块说明：验证内置路由策略（start/并行/排他/包容/汇聚）的流向决策逻辑。 */
package com.workflow.runtime.route;

import com.workflow.definition.model.ExecutionGraphNode;
import com.workflow.definition.model.RouteTable;
import com.workflow.definition.model.Edge;
import com.workflow.definition.compiler.ExpressionParser;
import com.workflow.runtime.model.ForkGroupInfo;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RouteStrategyTest {

    /** 方法说明：构建一个只读路由上下文（无节点定义也可，仅需路由表与变量帧）。 */
    private static RouteContext ctx(String nodeKey, RouteTable table, Map<String, Object> vars) {
        ExecutionGraphNode nodeDef = ExecutionGraphNode.gateway(nodeKey, com.workflow.common.enums.NodeType.EXCLUSIVE_GATEWAY);
        return new RouteContext(1L, nodeKey, nodeDef, vars, table, null, null, 0);
    }

    @Test
    /** 方法说明：排他策略——只取首个条件命中的分支（按定义顺序），无命中回退无条件默认线。 */
    void exclusiveStrategyChoosesFirstMatchingThenDefault() {
        RouteTable table = new RouteTable(Map.of("gw", List.of(
                new Edge("x", null, ExpressionParser.compile("route == 'x'")),
                new Edge("y", null, ExpressionParser.compile("route == 'y'")),
                new Edge("default", null, null))));
        RouteStrategy strategy = new ExclusiveRouteStrategy();

        // route=x：命中 x；route=y：x 不命中、y 命中；route=z：均不命中 → default。
        assertEquals("x", strategy.resolve(ctx("gw", table, Map.of("route", "x"))).firstTarget());
        assertEquals("y", strategy.resolve(ctx("gw", table, Map.of("route", "y"))).firstTarget());
        assertEquals("default", strategy.resolve(ctx("gw", table, Map.of("route", "z"))).firstTarget());
    }

    @Test
    /** 方法说明：包容策略——全部命中条件并行 fork；单个命中退化 MOVE；无命中回退全部出线。 */
    void inclusiveStrategyForksAllMatching() {
        RouteTable table = new RouteTable(Map.of("gw", List.of(
                new Edge("p1", null, ExpressionParser.compile("m < 3")),
                new Edge("p2", null, ExpressionParser.compile("m >= 3")),
                new Edge("p3", null, null))));
        RouteStrategy strategy = new InclusiveRouteStrategy();

        // m=2：只命中 p1（<3）→ p1 MOVE。
        RouteDecision single = strategy.resolve(ctx("gw", table, Map.of("m", 2)));
        assertEquals(RouteDecisionKind.MOVE, single.kind());
        // m=5：命中 p2（>=3）+ p3（无条件也算默认？——无条件线不参与条件命中，但回退逻辑……）
        // 由于 p2 命中，matched=[p2]，退化单路 MOVE。
        assertEquals("p2", strategy.resolve(ctx("gw", table, Map.of("m", 5))).firstTarget());
        // 无命中（如 m 缺失且 p3 无条件线未命中条件）：回退全部出线 → 3 条并行 fork。
        RouteDecision all = strategy.resolve(ctx("gw", table, Map.of()));
        assertEquals(RouteDecisionKind.FORK, all.kind());
        assertTrue(all.targets().containsAll(List.of("p1", "p2", "p3")));
    }

    @Test
    /** 方法说明：并行策略——所有出线并行 fork，并标记 joinCounted（网关 fork 登记汇聚）。 */
    void parallelStrategyForksAllAndCountsForJoin() {
        RouteTable table = new RouteTable(Map.of("gw", List.of(
                new Edge("p1", null, null), new Edge("p2", null, null))));
        RouteStrategy strategy = new ParallelRouteStrategy();

        RouteDecision d = strategy.resolve(ctx("gw", table, Map.of()));
        assertEquals(RouteDecisionKind.FORK, d.kind());
        assertTrue(d.joinCounted(), "网关 fork 应登记 join 汇聚");
        assertEquals(2, d.targets().size());
    }

    @Test
    /** 方法说明：start 策略——union 扇出（命中条件线 + 无条件线都走，去重），多条 FORK、单条 MOVE。 */
    void startStrategyUsesUnionFanOut() {
        RouteTable table = new RouteTable(Map.of("start", List.of(
                new Edge("condBranch", null, ExpressionParser.compile("route == 'a'")),
                new Edge("always", null, null))));
        RouteStrategy strategy = new StartRouteStrategy();

        RouteDecision d = strategy.resolve(ctx("start", table, Map.of("route", "a")));
        assertEquals(RouteDecisionKind.FORK, d.kind());
        assertTrue(d.targets().containsAll(List.of("condBranch", "always")));
        assertTrue(!d.joinCounted(), "start 为普通扇出，不登记 join 汇聚");
    }

    @Test
    /** 方法说明：汇聚策略——返回 JOIN 决策（targets=[join 节点]）。 */
    void joinStrategyDeclaresJoin() {
        RouteStrategy strategy = new JoinRouteStrategy();
        RouteDecision d = strategy.resolve(ctx("join", new RouteTable(Map.of()), Map.of()));
        assertEquals(RouteDecisionKind.JOIN, d.kind());
        assertEquals("join", d.firstTarget());
    }
}
