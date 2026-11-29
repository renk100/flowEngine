/** 模块说明：纯本地路由索引——单节点部署（route-index-local-only=true）的无 Redis 实现。 */
package com.workflow.resolver;

import java.util.List;
import java.util.Optional;

/**
 * 本地模式路由索引：读写均为空实现，热点完全由 {@link AsyncRouteIndex} 的本地
 * Caffeine 缓存承担，未命中直接判空（命令侧回退 DB 兜底查询）。
 *
 * <p>为什么需要：单节点部署时 Redis 只是"跨节点共享层"，本地 LRU 已覆盖全部
 * 热点命中；省略 Redis 客户端（不建 Lettuce 连接）就不会有 ConnectionWatchdog
 * 重连告警、没有 Redis 实例可用性依赖、少一段网络 RTT。多节点部署必须关闭
 * 本地模式（Redis 才是跨节点一致的共享索引源）。</p>
 */
public final class InMemoryRouteIndex implements RouteIndex {

    /** 方法说明：纯本地短路：本地缓存 miss 即未知路由，交由调用方 DB 兜底。 */
    @Override
    public Optional<RouteInfo> getTaskRoute(Long taskId) {
        return Optional.empty();
    }

    /** 方法说明：写入无远端可达（本地缓存已由 AsyncRouteIndex 承载）。 */
    @Override
    public void putTaskRoute(Long taskId, RouteInfo routeInfo) {
        // no-op：本地缓存见 AsyncRouteIndex.taskRoutes
    }

    /** 方法说明：纯本地短路：本地缓存 miss 即无活动节点信息。 */
    @Override
    public List<Long> getActiveNodes(Long instanceId) {
        return List.of();
    }

    /** 方法说明：写入无远端可达（本地缓存已由 AsyncRouteIndex 承载）。 */
    @Override
    public void putActiveNode(Long instanceId, Long nodeId) {
        // no-op：本地缓存见 AsyncRouteIndex.activeNodes
    }
}