/** 模块说明：验证生产 NodeState 恢复不会丢失节点任务和乐观锁版本。 */
package com.workflow.runtime.state;

import com.workflow.common.enums.NodeStatus;
import com.workflow.common.enums.TaskStatus;
import com.workflow.persistence.entity.NodeAggregateEntity;
import com.workflow.persistence.entity.TaskInstanceEntity;
import com.workflow.persistence.mapper.NodeAggregateMapper;
import com.workflow.persistence.mapper.TaskInstanceMapper;
import com.workflow.persistence.mapper.TaskRelationMapper;
import com.workflow.persistence.entity.TaskRelationEntity;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class MyBatisNodeStateRepositoryTest {

    @Test
    /** 方法说明：服务重启后必须从 task_relation 恢复前/后加签依赖，不能降级为并行处理。 */
    void restoresAddSignStrategyFromTaskRelations() {
        TaskInstanceEntity parent = task(101L, 100L, 10L, TaskStatus.PENDING.code);
        TaskInstanceEntity child = task(102L, 100L, 10L, TaskStatus.PENDING.code);
        NodeAggregateMapper aggregateMapper = mock(NodeAggregateMapper.class);
        TaskInstanceMapper taskMapper = mock(TaskInstanceMapper.class);
        TaskRelationMapper relationMapper = mock(TaskRelationMapper.class);
        when(taskMapper.selectByNodeId(10L)).thenReturn(List.of(parent, child));

        TaskRelationEntity relation = new TaskRelationEntity();
        relation.setRelationType("ADD_SIGN");
        relation.setParentTaskId(101L);
        relation.setChildTaskId(102L);
        relation.setStrategy("AFTER");
        when(relationMapper.selectByInstanceAndNode(100L, 10L)).thenReturn(List.of(relation));

        NodeState restored = new MyBatisNodeStateRepository(aggregateMapper, taskMapper, relationMapper)
                .find(100L, 10L, "approve").orElseThrow();

        assertTrue(restored.canActOnTask(101L));
        assertFalse(restored.canActOnTask(102L), "后加签必须等原任务通过后才可处理");
    }

    @Test
    /** 方法说明：最终决定任务在进程重启后仍需保留其节点终态决定权。 */
    void restoresAddSignFinalDecisionTaskFromRelations() {
        TaskInstanceEntity original = task(101L, 100L, 10L, TaskStatus.VOIDED.code);
        TaskInstanceEntity rejectedAddSign = task(102L, 100L, 10L, TaskStatus.REJECTED.code);
        TaskInstanceEntity finalDecision = task(103L, 100L, 10L, TaskStatus.PENDING.code);
        NodeAggregateMapper aggregateMapper = mock(NodeAggregateMapper.class);
        TaskInstanceMapper taskMapper = mock(TaskInstanceMapper.class);
        TaskRelationMapper relationMapper = mock(TaskRelationMapper.class);
        when(taskMapper.selectByNodeId(10L)).thenReturn(List.of(original, rejectedAddSign, finalDecision));

        TaskRelationEntity addSign = new TaskRelationEntity();
        addSign.setRelationType("ADD_SIGN");
        addSign.setParentTaskId(101L);
        addSign.setChildTaskId(102L);
        addSign.setStrategy("BEFORE");
        addSign.setRejectPolicy("HANDOFF_TO_ADDER");
        addSign.setDecisionAssigneeId(3001L);
        TaskRelationEntity decision = new TaskRelationEntity();
        decision.setRelationType("ADD_SIGN_DECISION");
        decision.setParentTaskId(102L);
        decision.setChildTaskId(103L);
        when(relationMapper.selectByInstanceAndNode(100L, 10L)).thenReturn(List.of(addSign, decision));

        NodeState restored = new MyBatisNodeStateRepository(aggregateMapper, taskMapper, relationMapper)
                .find(100L, 10L, "approve").orElseThrow();

        assertTrue(restored.isAddSignDecisionTask(103L));
        assertTrue(restored.canActOnTask(103L));
        assertTrue(restored.hasPendingAddSignTask());
    }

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

        // 准备返回预置节点聚合与任务数据的内存 Mapper 测试桩
        NodeAggregateMapper aggregateMapper = new NodeAggregateMapper() {
            /** 方法说明：按主键查询记录（测试替身返回内存对象）。 */
            @Override public NodeAggregateEntity selectById(Long nodeId) { return aggregate; }
            /** 方法说明：按实例与节点 key 查询最新节点聚合（测试替身）。 */
            @Override public NodeAggregateEntity selectLatestByKey(Long instanceId, String nodeDefKey) { return aggregate; }
            /** 方法说明：按版本 CAS 更新状态（测试替身模拟乐观锁）。 */
            @Override public int updateStatusIfVersionMatch(Long id, Integer status, Long lsn, LocalDateTime terminatedAt, Long expectedVersion) { return 1; }
            /** 方法说明：插入节点聚合状态（测试桩返回成功）。 */
            @Override public int insertStatus(Long id, Long instanceId, String nodeDefKey, Integer status, Long lsn, LocalDateTime terminatedAt, Long expectedVersion) { return 1; }
            /** 方法说明：批量插入节点状态并忽略主键冲突（测试桩返回处理条数）。 */
            @Override public int batchInsertStatusIgnore(java.util.List<?> items) { return items.size(); }
            /** 方法说明：按版本批量 CAS 更新节点状态（测试桩模拟处理）。 */
            @Override public int batchUpdateStatusesIfVersionMatch(java.util.List<?> items) { return items.size(); }
        };
        TaskInstanceMapper taskMapper = new TaskInstanceMapper() {
            /** 方法说明：插入记录到内存存储（测试替身返回影响行数）。 */
            @Override public int insert(TaskInstanceEntity entity) { return 1; }
            /** 方法说明：批量插入记录到内存存储（测试替身返回处理条数）。 */
            @Override public int batchInsert(List<TaskInstanceEntity> entities) { return entities.size(); }
            /** 方法说明：按任务 ID 查询路由信息（测试替身）。 */
            @Override public TaskInstanceEntity selectRouteInfoById(Long taskId) { return null; }
            /** 方法说明：按主键查询记录（测试替身返回内存对象）。 */
            @Override public TaskInstanceEntity selectById(Long taskId) { return null; }
            /** 方法说明：按主键集合批量查询记录（测试替身）。 */
            @Override public List<TaskInstanceEntity> selectByIds(List<Long> ids) { return List.of(); }
            /** 方法说明：按流程定义与过滤条件查询任务（测试替身返回空列表）。 */
            @Override public List<TaskInstanceEntity> selectByProcessDefId(Long processDefId, Long assigneeId,
                                                                          Integer status, Long beforeId, int limit) {
                return List.of();
            }
            /** 方法说明：查询实例活动节点行（测试替身返回空列表）。 */
            @Override public java.util.List<TaskInstanceMapper.ActiveNodeRow> selectActiveNodeRows(Long instanceId) { return java.util.List.of(); }
            /** 方法说明：按节点 ID 查询任务列表（测试替身）。 */
            @Override public List<TaskInstanceEntity> selectByNodeId(Long nodeId) { return List.of(first, second, otherInstance); }
            /** 方法说明：按实例 ID 查询记录列表（测试替身）。 */
            @Override public List<TaskInstanceEntity> selectByInstanceId(Long instanceId) {
                return List.of(first, second, otherInstance).stream()
                        .filter(task -> instanceId.equals(task.getInstanceId()))
                        .toList();
            }
            /** 方法说明：按处理人查询任务（测试替身返回空列表）。 */
            @Override public List<TaskInstanceEntity> selectByAssignee(Long assigneeId, Integer status, Long beforeId, int limit) { return List.of(); }
            /** 方法说明：查询全部记录（测试替身）。 */
            @Override public List<TaskInstanceEntity> selectAll(Integer status, Long beforeId, int limit) { return List.of(); }
            /** 方法说明：按处理人查询已办任务（测试替身返回空列表）。 */
            @Override public List<TaskInstanceEntity> selectHandledByAssignee(Long assigneeId, Long processDefId, Long beforeId, int limit) { return List.of(); }
            /** 方法说明：按版本 CAS 更新状态（测试替身模拟乐观锁）。 */
            @Override public int updateStatusIfVersionMatch(Long id, Integer status, Long expectedVersion) { return 1; }
            /** 方法说明：按版本批量 CAS 更新任务状态（测试替身模拟乐观锁）。 */
            @Override public int updateStatusesIfVersionMatch(java.util.List<com.workflow.changeset.TaskStatusChange> items) { return items.size(); }
            /** 方法说明：作废实例下全部待办任务（测试替身）。 */
            @Override public int voidPendingByInstance(Long instanceId) { return 0; }
            /** 方法说明：作废节点下全部待办任务（测试替身）。 */
            @Override public int voidPendingByNode(Long nodeId) { return 0; }
            /** 方法说明：作废节点下待办任务并排除指定任务（测试替身）。 */
            @Override public int voidPendingByNodeExcluding(Long nodeId, java.util.List<Long> excludeIds) { return 0; }
            /** 方法说明：按节点批量作废待办任务并排除指定任务（测试桩返回处理条数）。 */
            @Override public int batchVoidPendingByNodesExcluding(java.util.List<?> items) { return items.size(); }
            /** 方法说明：按实例批量作废待办任务（测试桩返回处理条数）。 */
            @Override public int batchVoidPendingByInstances(java.util.List<Long> instanceIds) { return instanceIds.size(); }
            /** 方法说明：委托配对引用更新在本测试场景中不影响节点状态。 */
            @Override public int updateDelegationPeerTaskId(Long taskId, Long peerTaskId) { return 1; }
            /** 方法说明：批量委托配对引用更新在本测试场景中不影响节点状态。 */
            @Override public int batchUpdateDelegationPeerTaskIds(java.util.List<PeerLinkUpdate> items) { return items == null ? 0 : items.size(); }
            /** 方法说明：按状态汇总任务数量（测试替身）。 */
            @Override public List<StatusCountRow> countByStatus() { return List.of(); }
            @Override public long countPendingByAssignee(Long assigneeId) { return 0L; }
            @Override public long countDelegatedPendingByAssignee(Long assigneeId) { return 0L; }
        };

        // 从持久层恢复节点状态，校验版本、LSN、任务计数与终止标志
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
            /** 方法说明：按主键查询记录（测试替身返回内存对象）。 */
            @Override public NodeAggregateEntity selectById(Long nodeId) { return aggregate; }
            /** 方法说明：按实例与节点 key 查询最新节点聚合（测试替身）。 */
            @Override public NodeAggregateEntity selectLatestByKey(Long instanceId, String nodeDefKey) { return aggregate; }
            /** 方法说明：按版本 CAS 更新状态（测试替身模拟乐观锁）。 */
            @Override public int updateStatusIfVersionMatch(Long id, Integer status, Long lsn, LocalDateTime terminatedAt, Long expectedVersion) { return 1; }
            /** 方法说明：插入节点聚合状态（测试桩返回成功）。 */
            @Override public int insertStatus(Long id, Long instanceId, String nodeDefKey, Integer status, Long lsn, LocalDateTime terminatedAt, Long expectedVersion) { return 1; }
            /** 方法说明：批量插入节点状态并忽略主键冲突（测试桩返回处理条数）。 */
            @Override public int batchInsertStatusIgnore(java.util.List<?> items) { return items.size(); }
            /** 方法说明：按版本批量 CAS 更新节点状态（测试桩模拟处理）。 */
            @Override public int batchUpdateStatusesIfVersionMatch(java.util.List<?> items) { return items.size(); }
        };
        TaskInstanceMapper taskMapper = new TaskInstanceMapper() {
            /** 方法说明：插入记录到内存存储（测试替身返回影响行数）。 */
            @Override public int insert(TaskInstanceEntity entity) { return 1; }
            /** 方法说明：批量插入记录到内存存储（测试替身返回处理条数）。 */
            @Override public int batchInsert(List<TaskInstanceEntity> entities) { return entities.size(); }
            /** 方法说明：按任务 ID 查询路由信息（测试替身）。 */
            @Override public TaskInstanceEntity selectRouteInfoById(Long taskId) { return null; }
            /** 方法说明：按主键查询记录（测试替身返回内存对象）。 */
            @Override public TaskInstanceEntity selectById(Long taskId) { return null; }
            /** 方法说明：按主键集合批量查询记录（测试替身）。 */
            @Override public List<TaskInstanceEntity> selectByIds(List<Long> ids) { return List.of(); }
            /** 方法说明：按流程定义与过滤条件查询任务（测试替身返回空列表）。 */
            @Override public List<TaskInstanceEntity> selectByProcessDefId(Long processDefId, Long assigneeId, Integer status, Long beforeId, int limit) { return List.of(); }
            /** 方法说明：查询实例活动节点行（测试替身返回空列表）。 */
            @Override public java.util.List<TaskInstanceMapper.ActiveNodeRow> selectActiveNodeRows(Long instanceId) { return java.util.List.of(); }
            /** 方法说明：按节点 ID 查询任务列表（测试替身）。 */
            @Override public List<TaskInstanceEntity> selectByNodeId(Long nodeId) { return List.of(old1, old2, freshDone, freshPending); }
            /** 方法说明：按实例 ID 查询记录列表（测试替身）。 */
            @Override public List<TaskInstanceEntity> selectByInstanceId(Long instanceId) { return List.of(old1, old2, freshDone, freshPending); }
            /** 方法说明：按处理人查询任务（测试替身返回空列表）。 */
            @Override public List<TaskInstanceEntity> selectByAssignee(Long assigneeId, Integer status, Long beforeId, int limit) { return List.of(); }
            /** 方法说明：查询全部记录（测试替身）。 */
            @Override public List<TaskInstanceEntity> selectAll(Integer status, Long beforeId, int limit) { return List.of(); }
            /** 方法说明：按处理人查询已办任务（测试替身返回空列表）。 */
            @Override public List<TaskInstanceEntity> selectHandledByAssignee(Long assigneeId, Long processDefId, Long beforeId, int limit) { return List.of(); }
            /** 方法说明：按版本 CAS 更新状态（测试替身模拟乐观锁）。 */
            @Override public int updateStatusIfVersionMatch(Long id, Integer status, Long expectedVersion) { return 1; }
            /** 方法说明：按版本批量 CAS 更新任务状态（测试替身模拟乐观锁）。 */
            @Override public int updateStatusesIfVersionMatch(java.util.List<com.workflow.changeset.TaskStatusChange> items) { return items.size(); }
            /** 方法说明：作废实例下全部待办任务（测试替身）。 */
            @Override public int voidPendingByInstance(Long instanceId) { return 0; }
            /** 方法说明：作废节点下全部待办任务（测试替身）。 */
            @Override public int voidPendingByNode(Long nodeId) { return 0; }
            /** 方法说明：作废节点下待办任务并排除指定任务（测试替身）。 */
            @Override public int voidPendingByNodeExcluding(Long nodeId, java.util.List<Long> excludeIds) { return 0; }
            /** 方法说明：按节点批量作废待办任务并排除指定任务（测试桩返回处理条数）。 */
            @Override public int batchVoidPendingByNodesExcluding(java.util.List<?> items) { return items.size(); }
            /** 方法说明：按实例批量作废待办任务（测试桩返回处理条数）。 */
            @Override public int batchVoidPendingByInstances(java.util.List<Long> instanceIds) { return instanceIds.size(); }
            /** 方法说明：委托配对引用更新在本测试场景中不影响节点状态。 */
            @Override public int updateDelegationPeerTaskId(Long taskId, Long peerTaskId) { return 1; }
            /** 方法说明：批量委托配对引用更新在本测试场景中不影响节点状态。 */
            @Override public int batchUpdateDelegationPeerTaskIds(java.util.List<PeerLinkUpdate> items) { return items == null ? 0 : items.size(); }
            /** 方法说明：按状态汇总任务数量（测试替身）。 */
            @Override public List<StatusCountRow> countByStatus() { return List.of(); }
            @Override public long countPendingByAssignee(Long assigneeId) { return 0L; }
            @Override public long countDelegatedPendingByAssignee(Long assigneeId) { return 0L; }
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
            /** 方法说明：按主键查询记录（测试替身返回内存对象）。 */
            @Override public NodeAggregateEntity selectById(Long nodeId) { return null; }
            /** 方法说明：按实例与节点 key 查询最新节点聚合（测试替身）。 */
            @Override public NodeAggregateEntity selectLatestByKey(Long instanceId, String nodeDefKey) { return null; }
            /** 方法说明：按版本 CAS 更新状态（测试替身模拟乐观锁）。 */
            @Override public int updateStatusIfVersionMatch(Long id, Integer status, Long lsn, LocalDateTime terminatedAt, Long expectedVersion) { return 1; }
            /** 方法说明：插入节点聚合状态（测试桩返回成功）。 */
            @Override public int insertStatus(Long id, Long instanceId, String nodeDefKey, Integer status, Long lsn, LocalDateTime terminatedAt, Long expectedVersion) { return 1; }
            /** 方法说明：批量插入节点状态并忽略主键冲突（测试桩返回处理条数）。 */
            @Override public int batchInsertStatusIgnore(java.util.List<?> items) { return items.size(); }
            /** 方法说明：按版本批量 CAS 更新节点状态（测试桩模拟处理）。 */
            @Override public int batchUpdateStatusesIfVersionMatch(java.util.List<?> items) { return items.size(); }
        };
        TaskInstanceMapper taskMapper = new TaskInstanceMapper() {
            /** 方法说明：插入记录到内存存储（测试替身返回影响行数）。 */
            @Override public int insert(TaskInstanceEntity entity) { return 1; }
            /** 方法说明：批量插入记录到内存存储（测试替身返回处理条数）。 */
            @Override public int batchInsert(List<TaskInstanceEntity> entities) { return entities.size(); }
            /** 方法说明：按任务 ID 查询路由信息（测试替身）。 */
            @Override public TaskInstanceEntity selectRouteInfoById(Long taskId) { return null; }
            /** 方法说明：按主键查询记录（测试替身返回内存对象）。 */
            @Override public TaskInstanceEntity selectById(Long taskId) { return null; }
            /** 方法说明：按主键集合批量查询记录（测试替身）。 */
            @Override public List<TaskInstanceEntity> selectByIds(List<Long> ids) { return List.of(); }
            /** 方法说明：按流程定义与过滤条件查询任务（测试替身返回空列表）。 */
            @Override public List<TaskInstanceEntity> selectByProcessDefId(Long processDefId, Long assigneeId,
                                                                          Integer status, Long beforeId, int limit) {
                return List.of();
            }
            /** 方法说明：查询实例活动节点行（测试替身返回空列表）。 */
            @Override public java.util.List<TaskInstanceMapper.ActiveNodeRow> selectActiveNodeRows(Long instanceId) { return java.util.List.of(); }
            /** 方法说明：按节点 ID 查询任务列表（测试替身）。 */
            @Override public List<TaskInstanceEntity> selectByNodeId(Long nodeId) { return List.of(first, second); }
            /** 方法说明：按实例 ID 查询记录列表（测试替身）。 */
            @Override public List<TaskInstanceEntity> selectByInstanceId(Long instanceId) { return List.of(first, second); }
            /** 方法说明：按处理人查询任务（测试替身返回空列表）。 */
            @Override public List<TaskInstanceEntity> selectByAssignee(Long assigneeId, Integer status, Long beforeId, int limit) { return List.of(); }
            /** 方法说明：查询全部记录（测试替身）。 */
            @Override public List<TaskInstanceEntity> selectAll(Integer status, Long beforeId, int limit) { return List.of(); }
            /** 方法说明：按处理人查询已办任务（测试替身返回空列表）。 */
            @Override public List<TaskInstanceEntity> selectHandledByAssignee(Long assigneeId, Long processDefId, Long beforeId, int limit) { return List.of(); }
            /** 方法说明：按版本 CAS 更新状态（测试替身模拟乐观锁）。 */
            @Override public int updateStatusIfVersionMatch(Long id, Integer status, Long expectedVersion) { return 1; }
            /** 方法说明：按版本批量 CAS 更新任务状态（测试替身模拟乐观锁）。 */
            @Override public int updateStatusesIfVersionMatch(java.util.List<com.workflow.changeset.TaskStatusChange> items) { return items.size(); }
            /** 方法说明：作废实例下全部待办任务（测试替身）。 */
            @Override public int voidPendingByInstance(Long instanceId) { return 0; }
            /** 方法说明：作废节点下全部待办任务（测试替身）。 */
            @Override public int voidPendingByNode(Long nodeId) { return 0; }
            /** 方法说明：作废节点下待办任务并排除指定任务（测试替身）。 */
            @Override public int voidPendingByNodeExcluding(Long nodeId, java.util.List<Long> excludeIds) { return 0; }
            /** 方法说明：按节点批量作废待办任务并排除指定任务（测试桩返回处理条数）。 */
            @Override public int batchVoidPendingByNodesExcluding(java.util.List<?> items) { return items.size(); }
            /** 方法说明：按实例批量作废待办任务（测试桩返回处理条数）。 */
            @Override public int batchVoidPendingByInstances(java.util.List<Long> instanceIds) { return instanceIds.size(); }
            /** 方法说明：委托配对引用更新在本测试场景中不影响节点状态。 */
            @Override public int updateDelegationPeerTaskId(Long taskId, Long peerTaskId) { return 1; }
            /** 方法说明：批量委托配对引用更新在本测试场景中不影响节点状态。 */
            @Override public int batchUpdateDelegationPeerTaskIds(java.util.List<PeerLinkUpdate> items) { return items == null ? 0 : items.size(); }
            /** 方法说明：按状态汇总任务数量（测试替身）。 */
            @Override public List<StatusCountRow> countByStatus() { return List.of(); }
            @Override public long countPendingByAssignee(Long assigneeId) { return 0L; }
            @Override public long countDelegatedPendingByAssignee(Long assigneeId) { return 0L; }
        };

        NodeState restored = new MyBatisNodeStateRepository(aggregateMapper, taskMapper)
                .find(100L, 10L, "approve").orElseThrow();

        assertEquals(2, restored.getTaskCount());
        assertEquals(1, restored.doneCount(TaskStatus.APPROVED));
        assertEquals(1, restored.doneCount(TaskStatus.PENDING));
        assertTrue(!restored.isTerminated());
    }

    @Test
    /** 方法说明：模拟写完 WAL 未刷 DB 宕机重启后，NodeStateHydrator 合并 DB 基线与未落库配对变更仍保持逻辑槽位数与签核阈值准确。 */
    void hydratesDelegationPeerLinksFromWalOverlayWithoutInflatingEffectiveSlots() {
        TaskInstanceEntity slot1Principal = task(101L, 500L, 50L, TaskStatus.PENDING.code);
        TaskInstanceEntity slot2 = task(102L, 500L, 50L, TaskStatus.PENDING.code);
        TaskInstanceEntity slot3 = task(103L, 500L, 50L, TaskStatus.PENDING.code);
        NodeAggregateMapper aggregateMapper = mock(NodeAggregateMapper.class);
        TaskInstanceMapper taskMapper = mock(TaskInstanceMapper.class);
        when(taskMapper.selectByNodeId(50L)).thenReturn(List.of(slot1Principal, slot2, slot3));

        com.workflow.runtime.cache.PendingChangeStore pendingStore = new com.workflow.runtime.cache.PendingChangeStore();
        com.workflow.changeset.ChangeSet walCs = new com.workflow.changeset.ChangeSet();
        walCs.setInstanceId(500L);
        walCs.setNodeId(50L);
        walCs.setLsn(88L);
        walCs.getNewTasks().add(new com.workflow.changeset.NewTask(201L, 50L, 2001L, 1001L, 9001L, 101L));
        walCs.addTaskPeerLinkChange(new com.workflow.changeset.TaskPeerLinkChange(101L, 201L));
        pendingStore.update(500L, walCs);

        NodeStateRepository repo = new MyBatisNodeStateRepository(aggregateMapper, taskMapper);
        NodeState hydrated = new com.workflow.runtime.cache.NodeStateHydrator(repo, pendingStore)
                .hydrate(500L, 50L, "pctAp");

        assertEquals(4, hydrated.getTaskCount(), "物理任务数应包含原任务与新派生代理任务");
        assertEquals(3, hydrated.effectiveTaskCount(), "互斥委托配对任务仅占 1 个逻辑签核槽位");
        assertEquals(201L, hydrated.delegationPeerOf(101L).orElseThrow());
        assertEquals(101L, hydrated.delegationPeerOf(201L).orElseThrow());

        com.workflow.api.dto.Command approvePeer = new com.workflow.api.dto.Command();
        approvePeer.setTaskId(201L);
        approvePeer.setAction(com.workflow.common.enums.ActionType.APPROVE);
        com.workflow.runtime.planner.StrategyResult pctResult =
                new com.workflow.runtime.planner.strategy.PercentageSignStrategy(0.66)
                        .evaluate(hydrated.copy(), List.of(approvePeer));
        assertFalse(pctResult.terminated(), "3 槽位仅通过 1 票（1/3 < 0.66）不得提前终态");

        com.workflow.api.dto.Command approveSlot2 = new com.workflow.api.dto.Command();
        approveSlot2.setTaskId(102L);
        approveSlot2.setAction(com.workflow.common.enums.ActionType.APPROVE);
        com.workflow.runtime.planner.StrategyResult pctPass =
                new com.workflow.runtime.planner.strategy.PercentageSignStrategy(0.66)
                        .evaluate(hydrated.copy(), List.of(approvePeer, approveSlot2));
        assertTrue(pctPass.terminated(), "3 槽位中代理任务与槽位 2 通过（2/3 >= 0.66）应按阈值通过");
        assertEquals(NodeStatus.APPROVED, pctPass.terminalStatus());
    }

    /** 方法说明：构造指定 ID、实例、节点与状态的测试任务实体。 */
    private static TaskInstanceEntity task(Long id, Long instanceId, Long nodeId, int status) {
        TaskInstanceEntity task = new TaskInstanceEntity();
        task.setId(id);
        task.setInstanceId(instanceId);
        task.setNodeId(nodeId);
        task.setStatus(status);
        return task;
    }
}
