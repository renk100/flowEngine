/** 模块说明：把同一实例待刷盘 ChangeSet 编成一次性查询索引。 */
package com.workflow.runtime.cache;

import com.workflow.changeset.ChangeSet;
import com.workflow.changeset.NewTask;
import com.workflow.changeset.TaskStatusChange;

import java.util.List;
import java.util.Optional;

/**
 * 查询侧共享的 pending ChangeSet 视图。
 * InstanceQueryService 和 TaskQueryController 都必须使用同一套 LSN 叠加顺序，
 * 避免一个接口看到新状态、另一个接口仍看到旧状态。
 */
public final class PendingChangeSetIndex {
    private final List<ChangeSet> changes;

    /** 方法说明：以不可变快照保存待刷盘变更列表。 */
    private PendingChangeSetIndex(List<ChangeSet> changes) {
        this.changes = List.copyOf(changes == null ? List.of() : changes);
    }

    /** 方法说明：从运行时缓存读取指定实例的有序待刷盘变更。 */
    public static PendingChangeSetIndex from(PendingChangeStore cache, Long instanceId) {
        return new PendingChangeSetIndex(cache == null ? List.of() : cache.getAll(instanceId));
    }

    /** 方法说明：返回按 LSN 顺序排列的变更，供状态合并使用。 */
    public List<ChangeSet> changes() {
        return changes;
    }

    /** 方法说明：读取指定任务最后一次待刷盘状态变化。 */
    public Optional<TaskStatusChange> latestTaskStatus(Long taskId) {
        return changes.reversed().stream()
                .flatMap(changeSet -> changeSet.getTaskChanges().stream())
                .filter(change -> taskId.equals(change.taskId()))
                .findFirst();
    }

    /** 方法说明：返回待刷盘新任务，供任务列表补齐数据库尚未可见的任务。 */
    public List<NewTask> newTasks() {
        return changes.stream().flatMap(changeSet -> changeSet.getNewTasks().stream()).toList();
    }

    /** 方法说明：返回全部待刷盘任务状态变化，调用方按 LSN 顺序覆盖基线。 */
    public List<TaskStatusChange> taskStatusChanges() {
        return changes.stream().flatMap(changeSet -> changeSet.getTaskChanges().stream()).toList();
    }
}
