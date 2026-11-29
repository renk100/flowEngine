/** 模块说明：验证生产 NodeState 恢复不会丢失节点任务和乐观锁版本。 */
package com.workflow.runtime.state;

import com.workflow.common.enums.NodeStatus;
import com.workflow.common.enums.TaskStatus;
import com.workflow.persistence.entity.NodeAggregateEntity;
import com.workflow.persistence.entity.TaskInstanceEntity;
import com.workflow.persistence.mapper.NodeAggregateMapper;
import com.workflow.persistence.mapper.TaskInstanceMapper;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MyBatisNodeStateRepositoryTest {

    @Test
    /** 方法说明：验证恢复任务状态、节点版本、LSN 和终止标志，供会签连续命令使用。 */
    void restoresCompleteNodeAggregateFromPersistence() {
        NodeAggregateEntity aggregate = new NodeAggregateEntity();
        aggregate.setId(10L);
        aggregate.setInstanceId(100L);
        aggregate.setNodeDefKey("approve");
        aggregate.setExpectedCount(2);
        aggregate.setStatus(NodeStatus.PENDING.code);
        aggregate.setVersion(7L);
        aggregate.setLastAppliedLsn(42L);

        TaskInstanceEntity first = task(1L, 100L, 10L, TaskStatus.APPROVED.code);
        TaskInstanceEntity second = task(2L, 100L, 10L, TaskStatus.PENDING.code);
        TaskInstanceEntity otherInstance = task(3L, 999L, 10L, TaskStatus.REJECTED.code);

        NodeAggregateMapper aggregateMapper = new NodeAggregateMapper() {
            @Override public NodeAggregateEntity selectById(Long nodeId) { return aggregate; }
            @Override public NodeAggregateEntity selectLatestByKey(Long instanceId, String nodeDefKey) { return aggregate; }
            @Override public int updateStatusIfVersionMatch(Long id, Integer status, Long lsn, LocalDateTime terminatedAt, Long expectedVersion) { return 1; }
            @Override public int insertStatus(Long id, Long instanceId, String nodeDefKey, Integer status, Long lsn, LocalDateTime terminatedAt, Long expectedVersion) { return 1; }
            @Override public int batchInsertStatusIgnore(java.util.List<?> items) { return items.size(); }
            @Override public int batchUpdateStatusesIfVersionMatch(java.util.List<?> items) { return items.size(); }
        };
        TaskInstanceMapper taskMapper = new TaskInstanceMapper() {
            @Override public int insert(TaskInstanceEntity entity) { return 1; }
            @Override public int batchInsert(List<TaskInstanceEntity> entities) { return entities.size(); }
            @Override public TaskInstanceEntity selectRouteInfoById(Long taskId) { return null; }
            @Override public TaskInstanceEntity selectById(Long taskId) { return null; }
            @Override public List<TaskInstanceEntity> selectByIds(List<Long> ids) { return List.of(); }
            @Override public List<TaskInstanceEntity> selectByProcessDefId(Long processDefId, Long assigneeId,
                                                                          Integer status, Long beforeId, int limit) {
                return List.of();
            }
            @Override public java.util.List<TaskInstanceMapper.ActiveNodeRow> selectActiveNodeRows(Long instanceId) { return java.util.List.of(); }
            @Override public List<TaskInstanceEntity> selectByNodeId(Long nodeId) { return List.of(first, second, otherInstance); }
            @Override public List<TaskInstanceEntity> selectByInstanceId(Long instanceId) {
                return List.of(first, second, otherInstance).stream()
                        .filter(task -> instanceId.equals(task.getInstanceId()))
                        .toList();
            }
            @Override public List<TaskInstanceEntity> selectByAssignee(Long assigneeId, Integer status, Long beforeId, int limit) { return List.of(); }
            @Override public List<TaskInstanceEntity> selectAll(Integer status, Long beforeId, int limit) { return List.of(); }
            @Override public int updateStatusIfVersionMatch(Long id, Integer status, Long expectedVersion) { return 1; }
            @Override public int updateStatusesIfVersionMatch(java.util.List<com.workflow.changeset.TaskStatusChange> items) { return items.size(); }
            @Override public int voidPendingByInstance(Long instanceId) { return 0; }
            @Override public int voidPendingByNode(Long nodeId) { return 0; }
            @Override public int voidPendingByNodeExcluding(Long nodeId, java.util.List<Long> excludeIds) { return 0; }
            @Override public int batchVoidPendingByNodesExcluding(java.util.List<?> items) { return items.size(); }
            @Override public int batchVoidPendingByInstances(java.util.List<Long> instanceIds) { return instanceIds.size(); }
        };

        NodeState restored = new MyBatisNodeStateRepository(aggregateMapper, taskMapper)
                .find(100L, 10L, "approve").orElseThrow();

        assertEquals(7L, restored.getVersion());
        assertEquals(42L, restored.getLastAppliedLsn());
        assertEquals(2, restored.getTaskCount());
        assertEquals(1, restored.doneCount(TaskStatus.APPROVED));
        assertEquals(1, restored.doneCount(TaskStatus.PENDING));
        assertTrue(!restored.isTerminated());
    }

    @Test
    /** 方法说明：节点经退回重入新周期且仍有旧周期历史任务时，重启水合只能纳入本周期任务，不能混入旧周期计数。 */
    void excludesHistoricalCycleTasksWhenHydratingReenteredNodeAfterTermination() {
        LocalDateTime t1 = LocalDateTime.of(2026, 11, 28, 12, 0, 0);
        NodeAggregateEntity aggregate = new NodeAggregateEntity();
        aggregate.setId(10L);
        aggregate.setInstanceId(100L);
        aggregate.setNodeDefKey("ap1");
        aggregate.setExpectedCount(2);
        aggregate.setStatus(NodeStatus.APPROVED.code);
        aggregate.setVersion(5L);
        aggregate.setTerminatedAt(t1);
        aggregate.setLastAppliedLsn(99L);

        // 旧周期已审结任务（t1 之前）
        TaskInstanceEntity old1 = task(1L, 100L, 10L, TaskStatus.APPROVED.code);
        old1.setCreatedAt(t1.minusMinutes(10));
        old1.setFinishedAt(t1.minusMinutes(2));
        TaskInstanceEntity old2 = task(2L, 100L, 10L, TaskStatus.APPROVED.code);
        old2.setCreatedAt(t1.minusMinutes(10));
        old2.setFinishedAt(t1);

        // 新周期（t1 之后激活，其中 1 条已通过、1 条待办）
        TaskInstanceEntity freshDone = task(3L, 100L, 10L, TaskStatus.APPROVED.code);
        freshDone.setCreatedAt(t1.plusMinutes(1));
        freshDone.setFinishedAt(t1.plusMinutes(2));
        TaskInstanceEntity freshPending = task(4L, 100L, 10L, TaskStatus.PENDING.code);
        freshPending.setCreatedAt(t1.plusMinutes(1));

        NodeAggregateMapper aggregateMapper = new NodeAggregateMapper() {
            @Override public NodeAggregateEntity selectById(Long nodeId) { return aggregate; }
            @Override public NodeAggregateEntity selectLatestByKey(Long instanceId, String nodeDefKey) { return aggregate; }
            @Override public int updateStatusIfVersionMatch(Long id, Integer status, Long lsn, LocalDateTime terminatedAt, Long expectedVersion) { return 1; }
            @Override public int insertStatus(Long id, Long instanceId, String nodeDefKey, Integer status, Long lsn, LocalDateTime terminatedAt, Long expectedVersion) { return 1; }
            @Override public int batchInsertStatusIgnore(java.util.List<?> items) { return items.size(); }
            @Override public int batchUpdateStatusesIfVersionMatch(java.util.List<?> items) { return items.size(); }
        };
        TaskInstanceMapper taskMapper = new TaskInstanceMapper() {
            @Override public int insert(TaskInstanceEntity entity) { return 1; }
            @Override public int batchInsert(List<TaskInstanceEntity> entities) { return entities.size(); }
            @Override public TaskInstanceEntity selectRouteInfoById(Long taskId) { return null; }
            @Override public TaskInstanceEntity selectById(Long taskId) { return null; }
            @Override public List<TaskInstanceEntity> selectByIds(List<Long> ids) { return List.of(); }
            @Override public List<TaskInstanceEntity> selectByProcessDefId(Long processDefId, Long assigneeId, Integer status, Long beforeId, int limit) { return List.of(); }
            @Override public java.util.List<TaskInstanceMapper.ActiveNodeRow> selectActiveNodeRows(Long instanceId) { return java.util.List.of(); }
            @Override public List<TaskInstanceEntity> selectByNodeId(Long nodeId) { return List.of(old1, old2, freshDone, freshPending); }
            @Override public List<TaskInstanceEntity> selectByInstanceId(Long instanceId) { return List.of(old1, old2, freshDone, freshPending); }
            @Override public List<TaskInstanceEntity> selectByAssignee(Long assigneeId, Integer status, Long beforeId, int limit) { return List.of(); }
            @Override public List<TaskInstanceEntity> selectAll(Integer status, Long beforeId, int limit) { return List.of(); }
            @Override public int updateStatusIfVersionMatch(Long id, Integer status, Long expectedVersion) { return 1; }
            @Override public int updateStatusesIfVersionMatch(java.util.List<com.workflow.changeset.TaskStatusChange> items) { return items.size(); }
            @Override public int voidPendingByInstance(Long instanceId) { return 0; }
            @Override public int voidPendingByNode(Long nodeId) { return 0; }
            @Override public int voidPendingByNodeExcluding(Long nodeId, java.util.List<Long> excludeIds) { return 0; }
            @Override public int batchVoidPendingByNodesExcluding(java.util.List<?> items) { return items.size(); }
            @Override public int batchVoidPendingByInstances(java.util.List<Long> instanceIds) { return instanceIds.size(); }
        };

        NodeState restored = new MyBatisNodeStateRepository(aggregateMapper, taskMapper)
                .find(100L, 10L, "ap1").orElseThrow();

        assertEquals(5L, restored.getVersion());
        assertEquals(2, restored.getTaskCount());
        assertEquals(1, restored.doneCount(TaskStatus.APPROVED));
        assertEquals(1, restored.doneCount(TaskStatus.PENDING));
        assertTrue(!restored.isTerminated());
    }

    @Test
    /** 方法说明：验证活动节点尚无 node_aggregate 行时仍按任务表恢复完整签核集合。 */
    void restoresActiveNodeWhenAggregateRowDoesNotExist() {
        TaskInstanceEntity first = task(11L, 100L, 10L, TaskStatus.APPROVED.code);
        TaskInstanceEntity second = task(12L, 100L, 10L, TaskStatus.PENDING.code);
        NodeAggregateMapper aggregateMapper = new NodeAggregateMapper() {
            @Override public NodeAggregateEntity selectById(Long nodeId) { return null; }
            @Override public NodeAggregateEntity selectLatestByKey(Long instanceId, String nodeDefKey) { return null; }
            @Override public int updateStatusIfVersionMatch(Long id, Integer status, Long lsn, LocalDateTime terminatedAt, Long expectedVersion) { return 1; }
            @Override public int insertStatus(Long id, Long instanceId, String nodeDefKey, Integer status, Long lsn, LocalDateTime terminatedAt, Long expectedVersion) { return 1; }
            @Override public int batchInsertStatusIgnore(java.util.List<?> items) { return items.size(); }
            @Override public int batchUpdateStatusesIfVersionMatch(java.util.List<?> items) { return items.size(); }
        };
        TaskInstanceMapper taskMapper = new TaskInstanceMapper() {
            @Override public int insert(TaskInstanceEntity entity) { return 1; }
            @Override public int batchInsert(List<TaskInstanceEntity> entities) { return entities.size(); }
            @Override public TaskInstanceEntity selectRouteInfoById(Long taskId) { return null; }
            @Override public TaskInstanceEntity selectById(Long taskId) { return null; }
            @Override public List<TaskInstanceEntity> selectByIds(List<Long> ids) { return List.of(); }
            @Override public List<TaskInstanceEntity> selectByProcessDefId(Long processDefId, Long assigneeId,
                                                                          Integer status, Long beforeId, int limit) {
                return List.of();
            }
            @Override public java.util.List<TaskInstanceMapper.ActiveNodeRow> selectActiveNodeRows(Long instanceId) { return java.util.List.of(); }
            @Override public List<TaskInstanceEntity> selectByNodeId(Long nodeId) { return List.of(first, second); }
            @Override public List<TaskInstanceEntity> selectByInstanceId(Long instanceId) { return List.of(first, second); }
            @Override public List<TaskInstanceEntity> selectByAssignee(Long assigneeId, Integer status, Long beforeId, int limit) { return List.of(); }
            @Override public List<TaskInstanceEntity> selectAll(Integer status, Long beforeId, int limit) { return List.of(); }
            @Override public int updateStatusIfVersionMatch(Long id, Integer status, Long expectedVersion) { return 1; }
            @Override public int updateStatusesIfVersionMatch(java.util.List<com.workflow.changeset.TaskStatusChange> items) { return items.size(); }
            @Override public int voidPendingByInstance(Long instanceId) { return 0; }
            @Override public int voidPendingByNode(Long nodeId) { return 0; }
            @Override public int voidPendingByNodeExcluding(Long nodeId, java.util.List<Long> excludeIds) { return 0; }
            @Override public int batchVoidPendingByNodesExcluding(java.util.List<?> items) { return items.size(); }
            @Override public int batchVoidPendingByInstances(java.util.List<Long> instanceIds) { return instanceIds.size(); }
        };

        NodeState restored = new MyBatisNodeStateRepository(aggregateMapper, taskMapper)
                .find(100L, 10L, "approve").orElseThrow();

        assertEquals(2, restored.getTaskCount());
        assertEquals(1, restored.doneCount(TaskStatus.APPROVED));
        assertEquals(1, restored.doneCount(TaskStatus.PENDING));
        assertTrue(!restored.isTerminated());
    }

    private static TaskInstanceEntity task(Long id, Long instanceId, Long nodeId, int status) {
        TaskInstanceEntity task = new TaskInstanceEntity();
        task.setId(id);
        task.setInstanceId(instanceId);
        task.setNodeId(nodeId);
        task.setStatus(status);
        return task;
    }
}
