/** 模块说明：定义编译期产出的统一路由决策表。 */
package com.workflow.definition.model;

import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * 统一路由决策表：nodeKey → 该节点全部出线（有序）。
 *
 * 所有连线统一为 {@link Edge}，由本表按节点 key 索引，运行时经统一取线入口消费。</p>
 *
 * <p>线的"求值模式"（排他取首个满足 / 包容全取 / 并行全取 / 非网关正常完成全走）
 * 由节点类型（{@link com.workflow.common.enums.NodeType}）决定，不落表——运行时统一
 * 入口据此计算目标。</p>
 */
public record RouteTable(Map<String, List<Edge>> edgesByNode) {

    /** 方法说明：复制并深拷贝出线列表，保证决策表不可变。 */
    public RouteTable {
        edgesByNode = edgesByNode == null
                ? Map.of()
                : edgesByNode.entrySet().stream()
                        .collect(Collectors.toUnmodifiableMap(
                                Map.Entry::getKey,
                                entry -> List.copyOf(entry.getValue() == null ? List.of() : entry.getValue())));
    }

    /** 方法说明：返回指定节点的出线列表（无出线时返回空列表）。 */
    public List<Edge> outgoing(String nodeKey) {
        return edgesByNode.getOrDefault(nodeKey, List.of());
    }

    /** 方法说明：创建空决策表。 */
    public static RouteTable empty() {
        return new RouteTable(Map.of());
    }
}
