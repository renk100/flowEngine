/** 模块说明：统一路由取线入口，按节点 key 从 {@link RouteTable} 解析出线目标。 */
package com.workflow.runtime.node;

import com.workflow.definition.model.Edge;
import com.workflow.definition.model.RouteTable;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.ArrayList;


/**
 * 统一路由解析入口。
 *
 * <p>所有 NodeExecutor 通过本入口从 {@link RouteTable} 获取出线目标，
 * 不再各自直连 {@code autoTransitions}/{@code gatewayJumpTables}/
 * {@code gatewayBranchTables}。</p>
 */
public final class RouteTableReader {

    /** 方法说明：工具类私有构造器，禁止实例化。 */
    private RouteTableReader() {
    }

    /** 方法说明：返回节点所有出线。 */
    public static List<Edge> outgoing(String nodeKey, RouteTable routeTable) {
        return routeTable.outgoing(nodeKey);
    }

    /** 方法说明：返回无条件线（正常完成）首个目标，无则为空。 */
    public static Optional<String> unconditionalTarget(String nodeKey, RouteTable routeTable) {
        return edges(nodeKey, routeTable).stream()
                .filter(Edge::isUnconditional)
                .map(Edge::targetNodeKey)
                .findFirst();
    }

    /** 方法说明：返回驳回线首个目标，无则为空。 */
    public static Optional<String> rejectTarget(String nodeKey, RouteTable routeTable) {
        return edges(nodeKey, routeTable).stream()
                .filter(Edge::isReject)
                .map(Edge::targetNodeKey)
                .findFirst();
    }

    /** 方法说明：返回所有出线目标 key（用于扇出/并行网关分支）。 */
    public static List<String> allTargets(String nodeKey, RouteTable routeTable) {
        return edges(nodeKey, routeTable).stream()
                .map(Edge::targetNodeKey)
                .toList();
    }

    /** 方法说明：返回条件求值命中的目标 key 列表（用于包容网关）。 */
    public static List<String> matchingConditionalTargets(String nodeKey, RouteTable routeTable,
                                                             Map<String, Object> variables) {
        return edges(nodeKey, routeTable).stream()
                .filter(Edge::isConditional)
                .filter(e -> e.condition() != null && e.condition().evaluate(variables))
                .map(Edge::targetNodeKey)
                .toList();
    }

    /** 方法说明：start 节点并行出口——所有命中的条件线 + 全部无条件线（PASS）都要走，
     * 按"条件线在前、无条件线在后"的定义顺序去重合并。
     * 为什么是 union 而不是排他兜底：start 的配置语义是"表单字段命中的分支并行执行，
     * 无条件线始终执行"（区别于排他网关的"命中优先、无条件仅兜底"）。 */
    public static List<String> startFanOutTargets(String nodeKey, RouteTable routeTable,
                                                     Map<String, Object> variables) {
        if (routeTable == null) {
            return List.of();
        }
        List<String> targets = new ArrayList<>();
        for (String target : matchingConditionalTargets(nodeKey, routeTable, variables)) {
            if (!targets.contains(target)) {
                targets.add(target);
            }
        }
        for (String target : passTargets(nodeKey, routeTable)) {
            if (!targets.contains(target)) {
                targets.add(target);
            }
        }
        return List.copyOf(targets);
    }

    /** 方法说明：返回首个条件求值命中的目标 key（用于排他网关）。 */
    public static Optional<String> firstMatchingConditionalTarget(String nodeKey, RouteTable routeTable,
                                                                      Map<String, Object> variables) {
        return edges(nodeKey, routeTable).stream()
                .filter(Edge::isConditional)
                .filter(e -> e.condition() != null && e.condition().evaluate(variables))
                .map(Edge::targetNodeKey)
                .findFirst();
    }

    /** 方法说明：排他网关目标——优先命中条件线，否则无条件默认线。 */
    public static Optional<String> exclusiveGatewayTarget(String nodeKey, RouteTable routeTable,
                                                              Map<String, Object> variables) {
        return firstMatchingConditionalTarget(nodeKey, routeTable, variables)
                .or(() -> unconditionalTarget(nodeKey, routeTable));
    }

    /** 方法说明：包容网关目标——优先命中所有条件线，否则无条件默认线。 */
    public static List<String> inclusiveGatewayTargets(String nodeKey, RouteTable routeTable,
                                                          Map<String, Object> variables) {
        List<String> matches = matchingConditionalTargets(nodeKey, routeTable, variables);
        return matches.isEmpty() ? allTargets(nodeKey, routeTable) : matches;
    }

    /** 方法说明：返回全部无条件线目标（PASS 扇出用，按定义顺序）。 */
    public static List<String> passTargets(String nodeKey, RouteTable routeTable) {
        return edges(nodeKey, routeTable).stream()
                .filter(Edge::isUnconditional)
                .map(Edge::targetNodeKey)
                .toList();
    }

    /** 方法说明：安全读取节点出边，空结果转为空列表避免调用方空指针。 */
    private static List<Edge> edges(String nodeKey, RouteTable routeTable) {
        List<Edge> edges = routeTable.outgoing(nodeKey);
        return edges != null ? edges : List.of();
    }
}