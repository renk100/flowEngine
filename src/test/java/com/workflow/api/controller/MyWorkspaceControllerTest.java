/** 模块说明：验证 B1 用户端个人工作台接口（身份隔离、已读/未读独立性、委托代办、WAL 覆盖层与抄送预留）。 */
package com.workflow.api.controller;

import com.workflow.api.dto.MyTaskView;
import com.workflow.api.dto.MyWorkItemView;
import com.workflow.api.dto.MyWorkspaceSummaryView;
import com.workflow.changeset.AuditEntry;
import com.workflow.changeset.ChangeSet;
import com.workflow.changeset.InstanceStartChange;
import com.workflow.changeset.NewTask;
import com.workflow.changeset.TaskStatusChange;
import com.workflow.delegation.DelegationResolver;
import com.workflow.delegation.DelegationRule;
import com.workflow.delegation.DelegationRuleRepository;
import com.workflow.instance.CurrentNodeView;
import com.workflow.instance.InstanceQueryService;
import com.workflow.persistence.entity.AuditLogEntity;
import com.workflow.persistence.entity.CurrentNodeEntity;
import com.workflow.persistence.entity.NodeTransitionLogEntity;
import com.workflow.persistence.entity.ProcessInstanceEntity;
import com.workflow.persistence.entity.TaskInstanceEntity;
import com.workflow.persistence.entity.TrajectoryEdgeCountEntity;
import com.workflow.persistence.entity.TrajectorySummaryEntity;
import com.workflow.persistence.mapper.AuditLogMapper;
import com.workflow.persistence.mapper.TaskInstanceMapper;
import com.workflow.persistence.mapper.TaskReadStateMapper;
import com.workflow.persistence.mapper.WorkflowInstanceMapper;
import com.workflow.runtime.cache.PendingChangeStore;
import com.workflow.tenant.TenantContext;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MyWorkspaceControllerTest {

    /** 方法说明：缺少或非法 X-Operator-Id（0/负数/null）必须拒绝访问，防止匿名查全量。 */
    @Test
    void rejectsMissingOrInvalidOperatorId() {
        Fixture f = new Fixture();
        try (TenantContext.Scope ignored = TenantContext.open("tenant-a")) {
            assertThrows(SecurityException.class, () -> f.controller.summary(null));
            assertThrows(SecurityException.class, () -> f.controller.summary(0L));
            assertThrows(SecurityException.class, () -> f.controller.myTasks(-1L, "TODO", "ALL", null, null, null, 20));
            assertThrows(SecurityException.class, () -> f.controller.workItems(0L, "INITIATED", "ALL", null, null, null, null, 20));
            assertThrows(SecurityException.class, () -> f.controller.markRead(null, 1L));
        }
    }

    /** 方法说明：用户隔离 + 委托双发独立已读状态 + 全部标为已读 + 角标统计。 */
    @Test
    void enforcesUserIsolationAndIndependentDelegationReadState() {
        Fixture f = new Fixture();
        try (TenantContext.Scope ignored = TenantContext.open("tenant-a")) {
            // 实例 1001：原审批人 100，委托代理人 200（规则 9），另外用户 300 有一条无关任务
            f.addInstance(1001L, "tenant-a", 10L, 1, 0, 88L, "张三请假 3 天");
            f.addTask(5001L, 1001L, 10L, 101L, 100L, 0, null, null, 5002L);
            f.addTask(5002L, 1001L, 10L, 101L, 200L, 0, 100L, 9L, 5001L);
            f.addTask(5003L, 1001L, 10L, 102L, 300L, 0, null, null, null);
            f.addDelegationRule(9L, "tenant-a", 100L, 200L);

            // 用户 100 只能看到自己的 5001；用户 200 只能看到代办的 5002（配对去重）；用户 300 只能看到 5003
            List<MyTaskView> todo100 = f.controller.myTasks(100L, "TODO", "ALL", null, null, null, 20).data();
            assertEquals(List.of(5001L), todo100.stream().map(MyTaskView::id).toList());
            assertEquals("张三请假 3 天", todo100.getFirst().summaryTitle());

            List<MyTaskView> todo200 = f.controller.myTasks(200L, "TODO", "ALL", null, null, null, 20).data();
            assertEquals(List.of(5002L), todo200.stream().map(MyTaskView::id).toList());
            assertTrue(Boolean.TRUE.equals(todo200.getFirst().delegated()));

            // 代理人 200 标记 5002 已读，不得影响原审批人 100 的未读状态
            f.controller.markRead(200L, 5002L);
            MyWorkspaceSummaryView sum200 = f.controller.summary(200L).data();
            assertEquals(1, sum200.todoTotal());
            assertEquals(0, sum200.todoUnread());
            assertEquals(1, sum200.todoRead());
            assertEquals(1, sum200.delegatedTodoCount());

            MyWorkspaceSummaryView sum100 = f.controller.summary(100L).data();
            assertEquals(1, sum100.todoTotal());
            assertEquals(1, sum100.todoUnread());

            // 越权标记他人任务已读必须被拒绝
            assertThrows(SecurityException.class, () -> f.controller.markRead(100L, 5003L));

            // 未读/已读筛选准确
            assertEquals(0, f.controller.myTasks(200L, "TODO", "UNREAD", null, null, null, 20).data().size());
            assertEquals(1, f.controller.myTasks(200L, "TODO", "READ", null, null, null, 20).data().size());

            // 全部标为已读
            Map<String, Object> readAllRes = f.controller.markAllRead(100L, null).data();
            assertEquals(1, readAllRes.get("markedCount"));
            assertEquals(0, f.controller.summary(100L).data().todoUnread());
        }
    }

    /** 方法说明：TODO -> 审批进 WAL 未刷盘 -> 立即进 DONE；撤回回退状态 0 -> 立即离开 DONE。 */
    @Test
    void reflectsWalOverlayAcrossApproveAndRecallAndInitiated() {
        Fixture f = new Fixture();
        try (TenantContext.Scope ignored = TenantContext.open("tenant-a")) {
            f.addInstance(2001L, "tenant-a", 10L, 1, 0, 88L, "设备采购申请");
            f.addTask(6001L, 2001L, 10L, 201L, 88L, 0, null, null, null);

            // 刚发起但尚未落库的新实例 2002（仅在 PendingChangeStore）
            ChangeSet startCs = new ChangeSet();
            startCs.setInstanceId(2002L);
            startCs.setLsn(100L);
            startCs.setInstanceStartChange(new InstanceStartChange(
                    2002L, 10L, 1, 88L, "RUNNING", Map.of(),
                    LocalDateTime.now(), 9001L, null, null, 0, null, "tenant-a", "未刷盘差旅申请"));
            f.pendingStore.update(2002L, startCs);

            List<MyWorkItemView> initiated = f.controller.workItems(88L, "INITIATED", "ALL", null, null, null, null, 20).data();
            assertEquals(List.of(2002L, 2001L), initiated.stream().map(MyWorkItemView::instanceId).toList());
            assertEquals("未刷盘差旅申请", initiated.getFirst().title());
            assertEquals(2, f.controller.summary(88L).data().initiatedRunningCount());

            // CC 抄送契约一期返回空列表
            assertTrue(f.controller.workItems(88L, "CC", "ALL", null, null, null, null, 20).data().isEmpty());

            // 审批通过进 WAL（DB 仍为 status=0）
            ChangeSet approveCs = new ChangeSet();
            approveCs.setInstanceId(2001L);
            approveCs.setLsn(101L);
            approveCs.getTaskChanges().add(new TaskStatusChange(6001L, 0, 1, 0L));
            approveCs.getAuditEntries().add(new AuditEntry(201L, 6001L, 88L, "APPROVE", "同意", true));
            f.pendingStore.update(2001L, approveCs);

            assertTrue(f.controller.myTasks(88L, "TODO", "ALL", null, null, null, 20).data().isEmpty());
            List<MyTaskView> done = f.controller.myTasks(88L, "DONE", "ALL", null, null, null, 20).data();
            assertEquals(List.of(6001L), done.stream().map(MyTaskView::id).toList());

            // 撤回进 WAL：状态从 1 回到 0（expectedVersion=1）
            ChangeSet recallCs = new ChangeSet();
            recallCs.setInstanceId(2001L);
            recallCs.setLsn(102L);
            recallCs.getTaskChanges().add(new TaskStatusChange(6001L, 1, 0, 1L));
            f.pendingStore.update(2001L, recallCs);

            assertTrue(f.controller.myTasks(88L, "DONE", "ALL", null, null, null, 20).data().isEmpty());
            assertEquals(List.of(6001L), f.controller.myTasks(88L, "TODO", "ALL", null, null, null, 20)
                    .data().stream().map(MyTaskView::id).toList());
            assertFalse(f.controller.myTasks(88L, "TODO", "ALL", null, null, null, 20).data().getFirst().read());
        }
    }

    /** 方法说明：虚拟委托模式下 task assignee 仍为原审批人，但实际操作人 200 仍可在已办中看到该任务。 */
    @Test
    void doneTabIncludesVirtualDelegatedActionsFromAuditLog() {
        Fixture f = new Fixture();
        try (TenantContext.Scope ignored = TenantContext.open("tenant-a")) {
            f.addInstance(3001L, "tenant-a", 10L, 1, 0, 88L, "合同审批");
            // task 7001 的 assignee 是 100，但由 200 代办通过
            f.addTask(7001L, 3001L, 10L, 301L, 100L, 1, null, null, null);
            f.addAudit(8001L, 3001L, 7001L, 200L, "APPROVE", 100L, 9L);

            List<MyTaskView> done200 = f.controller.myTasks(200L, "DONE", "ALL", null, null, null, 20).data();
            assertEquals(List.of(7001L), done200.stream().map(MyTaskView::id).toList());
            assertTrue(Boolean.TRUE.equals(done200.getFirst().delegated()));
            assertEquals(100L, done200.getFirst().delegatedFromUserId());
        }
    }

    /** 方法说明：个人工作台统计不受 500/200 扫描上限截断，并实时叠加 WAL 审批与发起/终态增量。 */
    @Test
    void summaryCountsAllPendingTasksAndRunningInstancesBeyondScanLimits() {
        Fixture f = new Fixture();
        try (TenantContext.Scope ignored = TenantContext.open("tenant-a")) {
            for (long i = 1; i <= 210; i++) {
                f.addInstance(10_000L + i, "tenant-a", 10L, 1, 0, 88L, "申请-" + i);
            }
            for (long i = 1; i <= 520; i++) {
                Long delegator = (i <= 15) ? 99L : null;
                Long ruleId = (i <= 15) ? 7L : null;
                f.addTask(20_000L + i, 10_001L, 10L, 500L, 88L, 0, delegator, ruleId, null);
            }
            // 标记前 5 条为已读
            for (long i = 1; i <= 5; i++) {
                f.controller.markRead(88L, 20_000L + i);
            }

            MyWorkspaceSummaryView before = f.controller.summary(88L).data();
            assertEquals(520, before.todoTotal());
            assertEquals(515, before.todoUnread());
            assertEquals(5, before.todoRead());
            assertEquals(15, before.delegatedTodoCount());
            assertEquals(210, before.initiatedRunningCount());

            // WAL 批审通过 3 条（其中第 1 条已读且为代理待办，第 20/21 条未读普通待办）+ 终态 1 个实例 + 新发起 2 个实例
            ChangeSet approveCs = new ChangeSet();
            approveCs.setInstanceId(10_001L);
            approveCs.setLsn(201L);
            approveCs.getTaskChanges().add(new TaskStatusChange(20_001L, 0, 1, 0L));
            approveCs.getTaskChanges().add(new TaskStatusChange(20_020L, 0, 1, 0L));
            approveCs.getTaskChanges().add(new TaskStatusChange(20_021L, 0, 1, 0L));
            approveCs.setInstanceStatusChange(new com.workflow.changeset.InstanceStatusChange("RUNNING", "COMPLETED"));
            f.pendingStore.update(10_001L, approveCs);

            for (long k = 1; k <= 2; k++) {
                ChangeSet startCs = new ChangeSet();
                startCs.setInstanceId(90_000L + k);
                startCs.setLsn(210L + k);
                startCs.setInstanceStartChange(new InstanceStartChange(
                        90_000L + k, 10L, 1, 88L, "RUNNING", Map.of(),
                        LocalDateTime.now(), 95_000L + k, null, null, 0, null, "tenant-a", "新发起-" + k));
                f.pendingStore.update(90_000L + k, startCs);
            }

            MyWorkspaceSummaryView after = f.controller.summary(88L).data();
            assertEquals(517, after.todoTotal());
            assertEquals(513, after.todoUnread());
            assertEquals(4, after.todoRead());
            assertEquals(14, after.delegatedTodoCount());
            assertEquals(211, after.initiatedRunningCount());
        }
    }

    /** 测试夹具：纯内存 Mapper 模拟租户隔离、已读表、审计表与 WAL PendingChangeStore。 */
    private static final class Fixture {
        final Map<Long, TaskInstanceEntity> tasks = new ConcurrentHashMap<>();
        final Map<Long, ProcessInstanceEntity> instances = new ConcurrentHashMap<>();
        final Map<String, LocalDateTime> readStates = new ConcurrentHashMap<>();
        final List<AuditLogEntity> audits = new ArrayList<>();
        final List<DelegationRule> rules = new ArrayList<>();
        final PendingChangeStore pendingStore = new PendingChangeStore();
        final MyWorkspaceController controller;

        Fixture() {
            TaskInstanceMapper taskMapper = new StubTaskMapper(tasks);
            WorkflowInstanceMapper instanceMapper = new StubInstanceMapper(instances);
            TaskReadStateMapper readMapper = new StubReadMapper(readStates, tasks);
            AuditLogMapper auditMapper = new StubAuditMapper(audits);
            DelegationResolver delegationResolver = new DelegationResolver(new StubDelegationRepo(rules));
            TaskQueryController taskQuery = new TaskQueryController(taskMapper, pendingStore, instanceMapper, null, null, null);
            taskQuery.setDelegationResolver(delegationResolver);
            this.controller = new MyWorkspaceController(taskQuery, readMapper, instanceMapper, auditMapper, pendingStore, null);
        }

        void addInstance(long id, String tenantId, long defId, int ver, int status, long starter, String title) {
            ProcessInstanceEntity e = new ProcessInstanceEntity(id, defId, ver, status, starter, "{}", LocalDateTime.now(), null);
            e.setTenantId(tenantId);
            e.setSummaryTitle(title);
            instances.put(id, e);
        }

        void addTask(long id, long instanceId, long defId, long nodeId, long assigneeId, int status,
                     Long delegatorId, Long ruleId, Long peerTaskId) {
            TaskInstanceEntity t = new TaskInstanceEntity();
            t.setId(id);
            t.setInstanceId(instanceId);
            t.setProcessDefId(defId);
            t.setNodeId(nodeId);
            t.setAssigneeId(assigneeId);
            t.setStatus(status);
            t.setVersion(0L);
            t.setDelegatorId(delegatorId);
            t.setDelegationRuleId(ruleId);
            t.setDelegationPeerTaskId(peerTaskId);
            t.setCreatedAt(LocalDateTime.now());
            tasks.put(id, t);
        }

        void addAudit(long id, long instanceId, long taskId, long operatorId, String action, Long delegatorId, Long ruleId) {
            AuditLogEntity a = new AuditLogEntity();
            a.setId(id);
            a.setInstanceId(instanceId);
            a.setTaskId(taskId);
            a.setOperatorId(operatorId);
            a.setAction(action);
            a.setEffective(true);
            a.setDelegatorId(delegatorId);
            a.setDelegationRuleId(ruleId);
            a.setCreatedAt(LocalDateTime.now());
            audits.add(a);
        }

        void addDelegationRule(long id, String tenantId, long principal, long delegate) {
            rules.add(new DelegationRule(id, tenantId, principal, delegate, null,
                    List.of(com.workflow.common.enums.ActionType.APPROVE, com.workflow.common.enums.ActionType.REJECT),
                    true, LocalDateTime.now().minusHours(1), LocalDateTime.now().plusHours(1), true));
        }
    }

    private record StubTaskMapper(Map<Long, TaskInstanceEntity> rows) implements TaskInstanceMapper {
        @Override public int insert(TaskInstanceEntity entity) { rows.put(entity.getId(), entity); return 1; }
        @Override public int batchInsert(List<TaskInstanceEntity> entities) { entities.forEach(this::insert); return entities.size(); }
        @Override public TaskInstanceEntity selectRouteInfoById(Long taskId) { return rows.get(taskId); }
        @Override public List<ActiveNodeRow> selectActiveNodeRows(Long instanceId) { return List.of(); }
        @Override public TaskInstanceEntity selectById(Long taskId) { return rows.get(taskId); }
        @Override public List<TaskInstanceEntity> selectByNodeId(Long nodeId) {
            return rows.values().stream().filter(t -> Objects.equals(t.getNodeId(), nodeId)).toList();
        }
        @Override public List<TaskInstanceEntity> selectByProcessDefId(Long defId, Long assigneeId, Integer status, Long beforeId, int limit) {
            return rows.values().stream()
                    .filter(t -> Objects.equals(t.getProcessDefId(), defId))
                    .filter(t -> assigneeId == null || Objects.equals(t.getAssigneeId(), assigneeId))
                    .filter(t -> status == null || Objects.equals(t.getStatus(), status))
                    .filter(t -> beforeId == null || t.getId() < beforeId)
                    .sorted(Comparator.comparing(TaskInstanceEntity::getId).reversed()).limit(limit).toList();
        }
        @Override public List<TaskInstanceEntity> selectByIds(List<Long> ids) {
            return ids.stream().map(rows::get).filter(Objects::nonNull).toList();
        }
        @Override public List<TaskInstanceEntity> selectByInstanceId(Long instanceId) {
            return rows.values().stream().filter(t -> Objects.equals(t.getInstanceId(), instanceId)).toList();
        }
        @Override public List<TaskInstanceEntity> selectByAssignee(Long assigneeId, Integer status, Long beforeId, int limit) {
            return rows.values().stream()
                    .filter(t -> Objects.equals(t.getAssigneeId(), assigneeId))
                    .filter(t -> status == null || Objects.equals(t.getStatus(), status))
                    .filter(t -> beforeId == null || t.getId() < beforeId)
                    .sorted(Comparator.comparing(TaskInstanceEntity::getId).reversed()).limit(limit).toList();
        }
        @Override public List<TaskInstanceEntity> selectAll(Integer status, Long beforeId, int limit) {
            return rows.values().stream()
                    .filter(t -> status == null || Objects.equals(t.getStatus(), status))
                    .filter(t -> beforeId == null || t.getId() < beforeId)
                    .sorted(Comparator.comparing(TaskInstanceEntity::getId).reversed()).limit(limit).toList();
        }
        @Override public List<TaskInstanceEntity> selectHandledByAssignee(Long assigneeId, Long processDefId, Long beforeId, int limit) {
            return rows.values().stream()
                    .filter(t -> Objects.equals(t.getAssigneeId(), assigneeId))
                    .filter(t -> t.getStatus() != null && List.of(1, 2, 3, 5).contains(t.getStatus()))
                    .filter(t -> processDefId == null || Objects.equals(t.getProcessDefId(), processDefId))
                    .filter(t -> beforeId == null || t.getId() < beforeId)
                    .sorted(Comparator.comparing(TaskInstanceEntity::getId).reversed()).limit(limit).toList();
        }
        @Override public int updateStatusIfVersionMatch(Long id, Integer status, Long expectedVersion) { return 0; }
        @Override public int updateStatusesIfVersionMatch(List<TaskStatusChange> items) { return 0; }
        @Override public int voidPendingByInstance(Long instanceId) { return 0; }
        @Override public int voidPendingByNode(Long nodeId) { return 0; }
        @Override public int voidPendingByNodeExcluding(Long nodeId, List<Long> excludeIds) { return 0; }
        @Override public int batchVoidPendingByNodesExcluding(List<?> items) { return 0; }
        @Override public int updateDelegationPeerTaskId(Long taskId, Long peerTaskId) { return 0; }
        @Override public int batchUpdateDelegationPeerTaskIds(List<PeerLinkUpdate> items) { return 0; }
        @Override public int batchVoidPendingByInstances(List<Long> instanceIds) { return 0; }
        @Override public List<StatusCountRow> countByStatus() { return List.of(); }
        @Override public long countPendingByAssignee(Long assigneeId) {
            return rows.values().stream()
                    .filter(t -> Objects.equals(assigneeId, t.getAssigneeId()) && Objects.equals(0, t.getStatus()))
                    .count();
        }
        @Override public long countDelegatedPendingByAssignee(Long assigneeId) {
            return rows.values().stream()
                    .filter(t -> Objects.equals(assigneeId, t.getAssigneeId())
                            && Objects.equals(0, t.getStatus())
                            && t.getDelegatorId() != null)
                    .count();
        }
    }

    private record StubInstanceMapper(Map<Long, ProcessInstanceEntity> rows) implements WorkflowInstanceMapper {
        @Override public int insertInstance(ProcessInstanceEntity entity) { rows.put(entity.getId(), entity); return 1; }
        @Override public int batchInsertInstances(List<ProcessInstanceEntity> entities) { entities.forEach(this::insertInstance); return entities.size(); }
        @Override public int insertCurrentNode(CurrentNodeEntity entity) { return 1; }
        @Override public int batchInsertCurrentNodes(List<CurrentNodeEntity> entities) { return entities.size(); }
        @Override public int insertTransitionLog(NodeTransitionLogEntity entity) { return 1; }
        @Override public int batchInsertTransitionLogs(List<NodeTransitionLogEntity> entities) { return entities.size(); }
        @Override public Optional<ProcessInstanceEntity> findInstanceById(Long instanceId) { return Optional.ofNullable(rows.get(instanceId)); }
        @Override public Optional<ProcessInstanceEntity> findInstanceByBusinessKey(String businessKey) { return Optional.empty(); }
        @Override public List<ProcessInstanceEntity> findInstancesByBusinessKeys(List<String> keys) { return List.of(); }
        @Override public List<ProcessInstanceEntity> findInstancesByIds(List<Long> ids) {
            return ids.stream().map(rows::get).filter(Objects::nonNull).toList();
        }
        @Override public List<ProcessInstanceEntity> findInstancesByStartedBy(Long startedBy, Integer status, Long beforeId, int limit) {
            String tenant = TenantContext.currentOrLegacy();
            return rows.values().stream()
                    .filter(e -> Objects.equals(tenant, e.getTenantId()))
                    .filter(e -> Objects.equals(startedBy, e.getStartedBy()))
                    .filter(e -> status == null || Objects.equals(status, e.getStatus()))
                    .filter(e -> beforeId == null || e.getId() < beforeId)
                    .sorted(Comparator.comparing(ProcessInstanceEntity::getId).reversed()).limit(limit).toList();
        }
        @Override public long countByStartedByAndStatus(Long startedBy, Integer status) {
            String tenant = TenantContext.currentOrLegacy();
            return rows.values().stream()
                    .filter(e -> Objects.equals(tenant, e.getTenantId()))
                    .filter(e -> Objects.equals(startedBy, e.getStartedBy()))
                    .filter(e -> status == null || Objects.equals(status, e.getStatus()))
                    .count();
        }
        @Override public List<ProcessInstanceEntity> findInstancesByProcessDefId(Long processDefId) { return List.of(); }
        @Override public List<ProcessInstanceEntity> findInstancesByParent(Long parentInstanceId) { return List.of(); }
        @Override public List<CurrentNodeEntity> findCurrentNodes(Long instanceId) { return List.of(); }
        @Override public List<NodeTransitionLogEntity> findTransitionLogs(Long instanceId) { return List.of(); }
        @Override public List<TrajectoryEdgeCountEntity> findTrajectoryEdges(Long defId, int limit) { return List.of(); }
        @Override public TrajectorySummaryEntity findTrajectorySummary(Long defId, int limit) { return null; }
        @Override public int batchUpdateStatusesIfCurrent(List<?> items) { return 0; }
        @Override public int batchRebindDefinitions(List<?> items) { return 0; }
        @Override public List<StatusCountRow> countByStatus() { return List.of(); }
        @Override public long countAbnormalInstances() { return 0L; }
    }

    private record StubReadMapper(Map<String, LocalDateTime> states, Map<Long, TaskInstanceEntity> tasks) implements TaskReadStateMapper {
        @Override public int markRead(String tenantId, Long userId, Long taskId) {
            states.putIfAbsent(tenantId + ":" + userId + ":" + taskId, LocalDateTime.now());
            return 1;
        }
        @Override public int batchMarkRead(String tenantId, Long userId, List<Long> taskIds) {
            taskIds.forEach(tid -> markRead(tenantId, userId, tid));
            return taskIds.size();
        }
        @Override public List<TaskReadRow> selectReadStates(String tenantId, Long userId, List<Long> taskIds) {
            List<TaskReadRow> res = new ArrayList<>();
            for (Long tid : taskIds) {
                LocalDateTime at = states.get(tenantId + ":" + userId + ":" + tid);
                if (at != null) res.add(new TaskReadRow(tid, at));
            }
            return res;
        }
        @Override public long countReadPendingByUser(String tenantId, Long userId) {
            return tasks.values().stream()
                    .filter(t -> Objects.equals(userId, t.getAssigneeId()) && Objects.equals(0, t.getStatus()))
                    .filter(t -> states.containsKey(tenantId + ":" + userId + ":" + t.getId()))
                    .count();
        }
    }

    private record StubAuditMapper(List<AuditLogEntity> audits) implements AuditLogMapper {
        @Override public int insert(AuditLogEntity entity) { audits.add(entity); return 1; }
        @Override public int batchInsert(List<AuditLogEntity> entities) { audits.addAll(entities); return entities.size(); }
        @Override public List<AuditLogEntity> findByInstanceId(Long instanceId, int limit) { return List.of(); }
        @Override public List<AuditLogEntity> findByInstanceIds(List<Long> instanceIds, int limit) { return List.of(); }
        @Override public List<AuditLogEntity> findDelegatedRecords(String tenantId, Long delegatorId, Long operatorId, Long ruleId, int limit) { return List.of(); }
        @Override public List<Long> findHandledTaskIdsByOperator(String tenantId, Long operatorId, Long beforeTaskId, int limit) {
            return audits.stream()
                    .filter(a -> Objects.equals(a.getOperatorId(), operatorId) && a.getTaskId() != null && Boolean.TRUE.equals(a.getEffective()))
                    .map(AuditLogEntity::getTaskId)
                    .filter(tid -> beforeTaskId == null || tid < beforeTaskId)
                    .distinct()
                    .sorted(Comparator.reverseOrder())
                    .limit(limit)
                    .toList();
        }
    }

    private record StubDelegationRepo(List<DelegationRule> rules) implements DelegationRuleRepository {
        @Override public List<DelegationRule> findActiveByDelegate(String tenantId, long delegateUserId, LocalDateTime now) {
            return rules.stream().filter(r -> r.enabled() && r.tenantId().equals(tenantId) && r.delegateUserId() == delegateUserId).toList();
        }
        @Override public List<DelegationRule> findActiveByPrincipal(String tenantId, long principalUserId, LocalDateTime now) {
            return rules.stream().filter(r -> r.enabled() && r.tenantId().equals(tenantId) && r.principalUserId() == principalUserId).toList();
        }
        @Override public Optional<DelegationRule> findById(String tenantId, long id) {
            return rules.stream().filter(r -> r.tenantId().equals(tenantId) && r.id() == id).findFirst();
        }
        @Override public void save(DelegationRule rule) { rules.add(rule); }
        @Override public boolean disable(String tenantId, long id) { return false; }
        @Override public boolean enable(String tenantId, long id) { return false; }
        @Override public List<DelegationRule> list(String tenantId, Long principalUserId, Long delegateUserId, Long processDefId, Boolean enabled, int limit) { return List.of(); }
    }
}
