/** 模块说明：流程引擎源码文件 RedisRouteIndex.java。 */
package com.workflow.resolver;

import org.springframework.data.redis.core.StringRedisTemplate;

import java.util.List;
import java.util.Optional;
import java.time.Duration;


/**
 * Redis route index for Gateway/Resolver fast path.
 */
public class RedisRouteIndex implements RouteIndex {
    private static final String TASK_PREFIX = "workflow:route:task:";
    private static final String ACTIVE_PREFIX = "workflow:route:active:";
    /** 任务路由键 TTL：路由是可重建派生数据（DB 兜底），必须带过期防止键无限累积
     * （历史缺陷：无 TTL 导致 Redis 内存随任务总量持续增长）。 */
    public static final Duration TASK_ROUTE_TTL = Duration.ofMinutes(30);

    private final StringRedisTemplate redisTemplate;

/** 方法说明：初始化 `RedisRouteIndex`，保存组件运行所需的依赖和初始状态。 */
    public RedisRouteIndex(StringRedisTemplate redisTemplate) {
        this.redisTemplate = redisTemplate;
    }

    @Override
/** 方法说明：读取对象的 `taskRoute` 属性，向调用方提供当前运行时数据。 */
public Optional<RouteInfo> getTaskRoute(Long taskId) {
        String value = redisTemplate.opsForValue().get(TASK_PREFIX + taskId);
        if (value == null || value.isBlank()) {
            return Optional.empty();
        }
        String[] parts = value.split(":");
        Long tokenId = parts.length > 2 && !parts[2].isBlank()
                ? Long.parseLong(parts[2]) : null;
        return Optional.of(new RouteInfo(Long.parseLong(parts[0]), Long.parseLong(parts[1]), tokenId));
    }

    @Override
/** 方法说明：执行 `putTaskRoute` 对应的状态或持久化更新（带 TTL，防止键无限累积）。 */
public void putTaskRoute(Long taskId, RouteInfo routeInfo) {
        String value = routeInfo.instanceId() + ":" + routeInfo.nodeId()
                + (routeInfo.tokenId() == null ? "" : ":" + routeInfo.tokenId());
        redisTemplate.opsForValue().set(TASK_PREFIX + taskId, value, TASK_ROUTE_TTL);
    }

    @Override
/** 方法说明：读取对象的 `activeNodes` 属性，向调用方提供当前运行时数据。 */
public List<Long> getActiveNodes(Long instanceId) {
        var members = redisTemplate.opsForSet().members(ACTIVE_PREFIX + instanceId);
        if (members == null || members.isEmpty()) {
            return List.of();
        }
        return members.stream()
                .map(Long::parseLong)
                .toList();
    }

    @Override
/** 方法说明：执行 `putActiveNode` 对应的状态或持久化更新。 */
public void putActiveNode(Long instanceId, Long nodeId) {
        redisTemplate.opsForSet().add(ACTIVE_PREFIX + instanceId, String.valueOf(nodeId));
    }

    @Override
    /** 方法说明：移除活动节点（节点终态）——防止集合只增不减导致陈旧路由与内存膨胀。 */
    public void removeActiveNode(Long instanceId, Long nodeId) {
        redisTemplate.opsForSet().remove(ACTIVE_PREFIX + instanceId, String.valueOf(nodeId));
    }

    @Override
    /** 方法说明：清空实例活动节点集合（实例终态）——直接删除键，回收内存。 */
    public void clearActiveNodes(Long instanceId) {
        redisTemplate.delete(ACTIVE_PREFIX + instanceId);
    }

    @Override
    /** 方法说明：删除指定任务的路由键（冲突实例清理或任务回收时调用）。 */
    public void removeTaskRoute(Long taskId) {
        if (taskId != null) {
            redisTemplate.delete(TASK_PREFIX + taskId);
        }
    }

    /** 方法说明：供异步批量写者复用任务路由键。 */
    public static String taskKey(Long taskId) {
        return TASK_PREFIX + taskId;
    }

    /** 方法说明：供异步批量写者复用活动节点集合键。 */
    public static String activeKey(Long instanceId) {
        return ACTIVE_PREFIX + instanceId;
    }

    /** 方法说明：供异步批量写者复用任务路由值编码（instanceId:nodeId[:tokenId]）。 */
    public static String encodeRouteValue(RouteInfo routeInfo) {
        return routeInfo.instanceId() + ":" + routeInfo.nodeId()
                + (routeInfo.tokenId() == null ? "" : ":" + routeInfo.tokenId());
    }
}
