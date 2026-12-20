/** 模块说明：内存态待办任务源——激活登记、完成移除，为任务流式消费提供零落库延迟的查询。 */
package com.workflow.runtime.cache;

import com.workflow.persistence.entity.TaskInstanceEntity;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentSkipListMap;
import java.time.LocalDateTime;

/**
 * 待办任务内存索引。
 *
 * 设计说明：
 * - 任务激活（新任务随 WAL 确认发布）时登记 (taskId -> instanceId + assigneeId)，
 *   任务状态变更（审批/驳回/作废）时移除；与任务路由索引同生命周期，
 *   进程重启后由 DB 兜底重建。
 * - 提供 since/limit 增量流式读取：任务流消费方不再依赖异步落库的可见性
 *   （sink 批窗口 ~50-200ms），链路 hop 延迟消除。
 * - 除流式读取外，还承担"我的待办"查询的后置窗口补差：DB 基线 + 本索引中
 *   尚未落库的新任务按 assigneeId 合并，摆脱百万行 DB 扫描的秒级延迟。
 * - 有界性：仅持有未完成任务（已完成即移除），与在途任务数同阶。
 */
public final class PendingTaskFeed {
    private final ConcurrentSkipListMap<Long, FeedTask> pending = new ConcurrentSkipListMap<>();

    /** 内存任务登记：taskId + 所属实例 + 节点 ID + 分配人（null 表示启动窗口前/未知分配人）。 */
    public record FeedTask(long taskId, long instanceId, long nodeId, Long assigneeId) {
        /** 兼容三参构造：未指定 nodeId 时按 0L 处理。 */
        public FeedTask(long taskId, long instanceId, Long assigneeId) {
            this(taskId, instanceId, 0L, assigneeId);
        }
    }

    /** 方法说明：登记新任务及其所属实例（幂等）。兼容旧调用方：分配人未知按 null 登记。 */
    public void register(Long taskId, Long instanceId) {
        register(taskId, instanceId, 0L, null);
    }

    /** 方法说明：登记新任务及其所属实例与分配人（幂等）。 */
    public void register(Long taskId, Long instanceId, Long assigneeId) {
        register(taskId, instanceId, 0L, assigneeId);
    }

    /** 方法说明：登记新任务及其所属实例、节点 ID 与分配人（幂等，便于节点终态时精确清理兄弟待办）。 */
    public void register(Long taskId, Long instanceId, Long nodeId, Long assigneeId) {
        if (taskId != null) {
            pending.put(taskId, new FeedTask(
                    taskId,
                    instanceId == null ? 0L : instanceId,
                    nodeId == null ? 0L : nodeId,
                    assigneeId));
        }
    }

    /** 方法说明：移除已完成/已作废任务（幂等）。 */
    public void complete(Long taskId) {
        if (taskId != null) {
            pending.remove(taskId);
        }
    }

    /**
     * 方法说明：按实例 ID 与节点 ID 移除被节点终态作废的兄弟待办登记，排除本批刚创建的新任务（防自环误删）。
     * <p>为什么跳过 nodeId=0L：旧兼容路径未登记 nodeId，避免误删同实例其他未知节点的合法待办。</p>
     */
    public List<Long> removeByNodeId(long instanceId, long nodeId, Set<Long> excludeTaskIds) {
        if (nodeId == 0L) {
            return List.of();
        }
        Set<Long> safeExclude = excludeTaskIds == null ? Set.of() : excludeTaskIds;
        List<Long> removed = new ArrayList<>();
        // 原子遍历摘除同实例同节点、且不属于本批新创建的旧待办
        pending.entrySet().removeIf(entry -> {
            FeedTask ft = entry.getValue();
            if (ft.instanceId() == instanceId && ft.nodeId() == nodeId && !safeExclude.contains(ft.taskId())) {
                removed.add(entry.getKey());
                return true;
            }
            return false;
        });
        return removed;
    }

    /** 方法说明：按实例 ID 批量移除全部关联待办任务，并返回被摘除的 taskId 列表（供冲突/强清理使用）。 */
    public List<Long> removeByInstanceId(long instanceId) {
        List<Long> removed = new ArrayList<>();
        pending.entrySet().removeIf(entry -> {
            if (entry.getValue().instanceId() == instanceId) {
                removed.add(entry.getKey());
                return true;
            }
            return false;
        });
        return removed;
    }

    /** 方法说明：按 ID 增量读取待办任务（sinceId 开区间），返回 taskId/instanceId 对（流式消费兼容）。 */
    public List<Map.Entry<Long, Long>> since(Long sinceId, int limit) {
        List<Map.Entry<Long, Long>> result = new ArrayList<>(Math.min(limit, 1024));
        int seen = 0;
        for (Map.Entry<Long, FeedTask> entry : pending.tailMap(sinceId == null ? Long.MIN_VALUE : sinceId, false)
                .entrySet()) {
            if (seen >= limit) {
                break;
            }
            result.add(Map.entry(entry.getKey(), entry.getValue().instanceId()));
            seen++;
        }
        return result;
    }

    /** 方法说明：全量流式读取当前未完成任务（含分配人），供"我的待办/全量待办"合并补差。 */
    public List<FeedTask> entries() {
        return List.copyOf(pending.values());
    }

    /** 方法说明：当前待办任务总数。 */
    public int size() {
        return pending.size();
    }

    /** 方法说明：清空全部待办登记（管理重置场景使用，正常业务流不调用）。 */
    public void clear() {
        pending.clear();
    }

    /** 方法说明：把内存登记转换为 Task 查询实体的临时视图（与 DB 基线同构，未落库任务用）。 */
    public static TaskInstanceEntity toEntity(FeedTask task) {
        TaskInstanceEntity entity = new TaskInstanceEntity();
        entity.setId(task.taskId());
        entity.setInstanceId(task.instanceId());
        entity.setNodeId(task.nodeId());
        // 分配人未知时保留 null：0 会被展示为"分配人 0"造成误导（查询侧对 null 已有跳过语义）
        entity.setAssigneeId(task.assigneeId());
        entity.setStatus(0);
        entity.setVersion(0L);
        entity.setCreatedAt(LocalDateTime.now());
        return entity;
    }
}