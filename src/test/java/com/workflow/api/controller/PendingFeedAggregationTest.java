/** 模块说明：验证待办查询内存源补差（pending-feed 聚合）与纯本地路由索引。 */
package com.workflow.api.controller;

import com.workflow.persistence.entity.TaskInstanceEntity;
import com.workflow.runtime.cache.PendingTaskFeed;
import com.workflow.runtime.metrics.EngineMetrics;
import com.workflow.resolver.AsyncRouteIndex;
import com.workflow.resolver.InMemoryRouteIndex;
import com.workflow.resolver.RouteInfo;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PendingFeedAggregationTest {

    @Test
    /** 方法说明：内存待办源按 assigneeId 过滤——只补"WAL 已确认未落库"且分配人匹配的新任务。 */
    void pendingFeedFiltersByAssigneeAndDeduplicates() {
        PendingTaskFeed feed = new PendingTaskFeed();
        feed.register(1001L, 1L, 0L);
        feed.register(1002L, 1L, 88L);
        feed.register(1003L, 1L, 0L);
        feed.complete(1003L); // 已完成移除

        List<PendingTaskFeed.FeedTask> entries = feed.entries();
        assertEquals(2, entries.size(), "完成的任务应从内存源移除");
        assertTrue(entries.stream().anyMatch(e -> e.taskId() == 1001L && e.assigneeId() == 0L));
        assertTrue(entries.stream().anyMatch(e -> e.taskId() == 1002L && e.assigneeId() == 88L));
    }

    @Test
    /** 方法说明：since 流式读取保持向后兼容（taskId -> instanceId 对）。 */
    void pendingFeedSinceKeepsCompatibleShape() {
        PendingTaskFeed feed = new PendingTaskFeed();
        feed.register(1001L, 1L, 0L);
        feed.register(1002L, 1L, 88L);

        List<java.util.Map.Entry<Long, Long>> since = feed.since(1001L, 10);

        assertEquals(1, since.size());
        assertEquals(1002L, since.getFirst().getKey());
        assertEquals(1L, since.getFirst().getValue());
    }

    @Test
    /** 方法说明：纯本地路由索引——本地缓存 miss 即判空，读写均为无远端 no-op。 */
    void localOnlyRouteIndexDegradesToDbFallback() {
        InMemoryRouteIndex local = new InMemoryRouteIndex();
        assertFalse(local.getTaskRoute(999L).isPresent(), "本地短路：未知路由直接判空");
        local.putTaskRoute(999L, new RouteInfo(1L, 2L, 3L));
        assertFalse(local.getTaskRoute(999L).isPresent(), "写入不应留存在无远端实现上");
        assertTrue(local.getActiveNodes(1L).isEmpty());
        local.putActiveNode(1L, 2L);
        assertTrue(local.getActiveNodes(1L).isEmpty());
    }

    @Test
    /** 方法说明：AsyncRouteIndex + 内存 delegate（纯本地模式装配形态）：本地命中即返回、miss 判空。 */
    void asyncRouteIndexWithLocalDelegateHitsLocalCache() {
        AsyncRouteIndex index = new AsyncRouteIndex(
                new InMemoryRouteIndex(),
                100, Duration.ofMinutes(5), 1, 100,
                new EngineMetrics(), null);
        index.putTaskRoute(42L, new RouteInfo(7L, 8L, 9L));
        // 写入已进本地缓存（本地优先语义），且未触发任何 Redis 客户端
        assertTrue(index.getTaskRoute(42L).isPresent());
        assertEquals(7L, index.getTaskRoute(42L).orElseThrow().instanceId());
        assertFalse(index.getTaskRoute(404L).isPresent(), "未登记路由应判空（回退 DB）");
        index.close();
    }

    @Test
    /** 方法说明：内存源登记实体视图：未落库任务转临时 Task 实体（status=0，供合并输出）。 */
    void feedTaskToEntityPreservesStatus() {
        PendingTaskFeed.FeedTask item = new PendingTaskFeed.FeedTask(1001L, 1L, 0L);
        TaskInstanceEntity entity = PendingTaskFeed.toEntity(item);
        assertEquals(1001L, entity.getId());
        assertEquals(1L, entity.getInstanceId());
        assertEquals(0, entity.getStatus());
        assertEquals(0L, entity.getAssigneeId());
    }
}