/** 模块说明：流程引擎源码文件 RouteIndex.java。 */
package com.workflow.resolver;

import java.util.List;
import java.util.Optional;

/**
 * Fast route index abstraction. Production implementation should use Redis.
 */
public interface RouteIndex {
    /** 方法说明：读取对象的 `taskRoute` 属性，向调用方提供当前运行时数据。 */
    Optional<RouteInfo> getTaskRoute(Long taskId);

    /** 方法说明：执行 `putTaskRoute` 对应的状态或持久化更新。 */
    void putTaskRoute(Long taskId, RouteInfo routeInfo);

    /** 方法说明：读取对象的 `activeNodes` 属性，向调用方提供当前运行时数据。 */
    List<Long> getActiveNodes(Long instanceId);

    /** 方法说明：执行 `putActiveNode` 对应的状态或持久化更新。 */
    void putActiveNode(Long instanceId, Long nodeId);

    /** 方法说明：移除实例的某个活动节点（节点终态时调用）。
     * 为什么需要：活动节点集合只增不减会导致实例级命令（未指定 nodeId）命中陈旧节点（WF-3101 歧义）
     * 并造成 Redis 键无限增长；默认空实现保持既有实现方（测试替身/本地索引）兼容。 */
    default void removeActiveNode(Long instanceId, Long nodeId) {
        // 默认无操作
    }

    /** 方法说明：清空实例的全部活动节点（实例终态时调用，回收 Redis 集合键）。 */
    default void clearActiveNodes(Long instanceId) {
        // 默认无操作
    }

    /** 方法说明：移除单个任务的快捷路由（如幻影实例补偿或作废清理）。 */
    default void removeTaskRoute(Long taskId) {
        // 默认无操作
    }

    /** 方法说明：清空指定实例的全部路由（包括活动节点集合及其关联任务路由）。 */
    default void clearInstanceRoutes(Long instanceId) {
        clearActiveNodes(instanceId);
    }
}
