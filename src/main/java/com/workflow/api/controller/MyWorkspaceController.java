/** 模块说明：用户端个人工作台 REST 控制器（严格以 @OperatorId 为身份边界，禁止传 assigneeId 越权查询）。 */
package com.workflow.api.controller;

import com.workflow.api.dto.ApiResponse;
import com.workflow.api.dto.MyTaskView;
import com.workflow.api.dto.MyWorkItemView;
import com.workflow.api.dto.MyWorkspaceSummaryView;
import com.workflow.api.dto.TaskView;
import com.workflow.api.security.OperatorId;
import com.workflow.changeset.ChangeSet;
import com.workflow.changeset.InstanceStartChange;
import com.workflow.changeset.InstanceStatusChange;
import com.workflow.common.InstanceStatusCodec;
import com.workflow.instance.CurrentNodeView;
import com.workflow.instance.InstanceQueryService;
import com.workflow.persistence.entity.ProcessInstanceEntity;
import com.workflow.persistence.mapper.AuditLogMapper;
import com.workflow.persistence.mapper.TaskReadStateMapper;
import com.workflow.persistence.mapper.WorkflowInstanceMapper;
import com.workflow.runtime.cache.PendingChangeStore;
import com.workflow.tenant.TenantContext;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * 面向普通用户的“个人工作台 / 待办中心”接口（{@code /api/v1/my/**}）。
 *
 * <p>与管理视图 {@code /api/v1/tasks} 的核心边界：</p>
 * <ul>
 *   <li>所有接口必须携带有效 {@code X-Operator-Id}（{@code > 0}），不接受请求参数指定 {@code assigneeId}；</li>
 *   <li>已读/未读状态写入 {@code task_read_state}（直接写库、不进 WAL），按 {@code (tenant_id, user_id, task_id)} 隔离；</li>
 *   <li>待办/已办直接复用 {@link TaskQueryController} 的 WAL 覆盖层与单跳委托合并管线；</li>
 *   <li>抄送（{@code category=CC}）一期预留契约，返回空列表。</li>
 * </ul>
 */
@RestController
@RequestMapping("/api/v1/my")
public class MyWorkspaceController {
    private static final int MAX_PAGE_LIMIT = 200;
    private static final int SUMMARY_SCAN_LIMIT = 500;

    private final TaskQueryController taskQueryController;
    private final TaskReadStateMapper taskReadStateMapper;
    private final WorkflowInstanceMapper workflowInstanceMapper;
    private final AuditLogMapper auditLogMapper;
    private final PendingChangeStore pendingChangeStore;
    private final InstanceQueryService instanceQueryService;

    /** 方法说明：注入个人工作台所需的任务查询、已读状态、实例查询、审计与待刷盘缓存依赖。 */
    @Autowired
    public MyWorkspaceController(TaskQueryController taskQueryController,
                                 TaskReadStateMapper taskReadStateMapper,
                                 WorkflowInstanceMapper workflowInstanceMapper,
                                 AuditLogMapper auditLogMapper,
                                 PendingChangeStore pendingChangeStore,
                                 InstanceQueryService instanceQueryService) {
        this.taskQueryController = taskQueryController;
        this.taskReadStateMapper = taskReadStateMapper;
        this.workflowInstanceMapper = workflowInstanceMapper;
        this.auditLogMapper = auditLogMapper;
        this.pendingChangeStore = pendingChangeStore;
        this.instanceQueryService = instanceQueryService;
    }

    /** 方法说明：获取当前用户的待办/未读/代理/我发起的运行中精确汇总统计（全量索引 COUNT + WAL 增量修正，不受列表 LIMIT 截断）。 */
    @GetMapping("/summary")
    public ApiResponse<MyWorkspaceSummaryView> summary(@OperatorId Long operatorId) {
        long userId = requireValidUser(operatorId);
        String tenantId = TenantContext.currentOrLegacy();
        TaskQueryController.PersonalPendingSummary pendingSummary =
                taskQueryController.countPersonalPendingSummary(userId, tenantId, taskReadStateMapper);
        int initiatedRunning = countInitiatedRunningMerged(userId, tenantId);
        return ApiResponse.ok(new MyWorkspaceSummaryView(
                userId, tenantId,
                pendingSummary.todoTotal(),
                pendingSummary.todoUnread(),
                pendingSummary.todoRead(),
                pendingSummary.delegatedTodoCount(),
                initiatedRunning, 0));
    }

    /** 方法说明：查询当前用户的待办（TODO）或已办（DONE）任务列表，支持已读/未读筛选与关键字过滤。 */
    @GetMapping("/tasks")
    public ApiResponse<List<MyTaskView>> myTasks(@OperatorId Long operatorId,
                                                 @RequestParam(defaultValue = "TODO") String tab,
                                                 @RequestParam(defaultValue = "ALL") String readFilter,
                                                 @RequestParam(required = false) Long processDefId,
                                                 @RequestParam(required = false) String keyword,
                                                 @RequestParam(required = false) Long beforeId,
                                                 @RequestParam(defaultValue = "50") int limit) {
        long userId = requireValidUser(operatorId);
        int safeLimit = Math.max(1, Math.min(limit, MAX_PAGE_LIMIT));
        String tenantId = TenantContext.currentOrLegacy();
        String normTab = tab == null ? "TODO" : tab.trim().toUpperCase(Locale.ROOT);
        String normRead = readFilter == null ? "ALL" : readFilter.trim().toUpperCase(Locale.ROOT);
        // 有已读/关键字本地过滤时适当放宽单次拉取窗口，保证当前页尽量填满
        boolean hasPostFilter = !"ALL".equals(normRead) || (keyword != null && !keyword.isBlank());
        int fetchLimit = hasPostFilter ? Math.min(safeLimit * 4, SUMMARY_SCAN_LIMIT) : safeLimit;

        List<TaskView> rawTasks = "DONE".equals(normTab)
                ? taskQueryController.queryPersonalDoneTasks(userId, processDefId, beforeId, fetchLimit, auditLogMapper)
                : taskQueryController.queryPersonalPendingTasks(userId, processDefId, beforeId, fetchLimit);

        List<MyTaskView> enriched = enrichTasks(tenantId, userId, rawTasks);
        String kw = keyword == null ? "" : keyword.trim().toLowerCase(Locale.ROOT);
        List<MyTaskView> result = new ArrayList<>();
        for (MyTaskView item : enriched) {
            if ("UNREAD".equals(normRead) && item.read()) {
                continue;
            }
            if ("READ".equals(normRead) && !item.read()) {
                continue;
            }
            if (!kw.isEmpty() && !matchesTaskKeyword(item, kw)) {
                continue;
            }
            result.add(item);
            if (result.size() >= safeLimit) {
                break;
            }
        }
        return ApiResponse.ok(result);
    }

    /** 方法说明：统一工作项列表接口（TODO / DONE / INITIATED / CC 预留）。 */
    @GetMapping("/work-items")
    public ApiResponse<List<MyWorkItemView>> workItems(@OperatorId Long operatorId,
                                                       @RequestParam(defaultValue = "TODO") String category,
                                                       @RequestParam(defaultValue = "ALL") String readFilter,
                                                       @RequestParam(required = false) Integer status,
                                                       @RequestParam(required = false) Long processDefId,
                                                       @RequestParam(required = false) String keyword,
                                                       @RequestParam(required = false) Long beforeId,
                                                       @RequestParam(defaultValue = "50") int limit) {
        long userId = requireValidUser(operatorId);
        int safeLimit = Math.max(1, Math.min(limit, MAX_PAGE_LIMIT));
        String normCat = category == null ? "TODO" : category.trim().toUpperCase(Locale.ROOT);
        if ("CC".equals(normCat)) {
            // 一期预留抄送契约，二期接入 user_cc_item 表后无需改动接口签名。
            return ApiResponse.ok(List.of());
        }
        if ("INITIATED".equals(normCat)) {
            String tenantId = TenantContext.currentOrLegacy();
            List<InitiatedInstanceRow> rows = listInitiatedMerged(userId, tenantId, status, beforeId, safeLimit);
            String kw = keyword == null ? "" : keyword.trim().toLowerCase(Locale.ROOT);
            List<MyWorkItemView> items = new ArrayList<>(rows.size());
            for (InitiatedInstanceRow row : rows) {
                String defName = row.processDefId == null ? null : taskQueryController.resolveProcessDefName(row.processDefId);
                String defKey = row.processDefId == null ? null : taskQueryController.resolveProcessDefKey(row.processDefId);
                Map<String, String> nodeNames = row.processDefId == null ? Map.of() : taskQueryController.resolveNodeNames(row.processDefId);
                List<String> activeNodes = List.of();
                if ("RUNNING".equals(row.status) && instanceQueryService != null) {
                    activeNodes = instanceQueryService.queryCurrentNodes(row.instanceId).stream()
                            .map(CurrentNodeView::nodeDefKey)
                            .filter(Objects::nonNull)
                            .map(k -> nodeNames.getOrDefault(k, k))
                            .toList();
                }
                String title = (row.summaryTitle != null && !row.summaryTitle.isBlank())
                        ? row.summaryTitle
                        : (defName != null && !defName.isBlank() ? defName : ("流程实例 #" + row.instanceId));
                MyWorkItemView item = new MyWorkItemView(
                        "INITIATED", row.instanceId, null, row.instanceId, row.processDefId, defKey, defName,
                        row.definitionVersion, title, null, null, null, row.status,
                        true, null, false, null, false, userId, activeNodes, row.startedAt, row.finishedAt);
                if (processDefId != null && !Objects.equals(processDefId, row.processDefId)) {
                    continue;
                }
                if (!kw.isEmpty() && !matchesWorkItemKeyword(item, kw)) {
                    continue;
                }
                items.add(item);
            }
            return ApiResponse.ok(items);
        }
        String tab = "DONE".equals(normCat) ? "DONE" : "TODO";
        List<MyTaskView> tasks = myTasks(operatorId, tab, readFilter, processDefId, keyword, beforeId, safeLimit).data();
        return ApiResponse.ok(tasks.stream().map(t -> MyWorkItemView.fromTask(tab, t)).toList());
    }

    /** 方法说明：标记当前用户的单条任务为已读（直接写库不进 WAL，按租户+用户+任务幂等）。 */
    @PostMapping("/tasks/{taskId}/read")
    public ApiResponse<Map<String, Object>> markRead(@OperatorId Long operatorId,
                                                     @PathVariable Long taskId) {
        long userId = requireValidUser(operatorId);
        String tenantId = TenantContext.currentOrLegacy();
        TaskView task = taskQueryController.findAccessibleTaskForUser(taskId, userId);
        if (task == null) {
            return ApiResponse.error("WF-1404", "task not found: " + taskId, false);
        }
        boolean allowed = Objects.equals(task.assigneeId(), userId)
                || Boolean.TRUE.equals(task.delegated())
                || isOperatorInAudit(userId, taskId);
        if (!allowed) {
            throw new SecurityException("无权标记他人任务为已读 taskId=" + taskId);
        }
        taskReadStateMapper.markRead(tenantId, userId, taskId);
        return ApiResponse.ok(Map.of("taskId", taskId, "read", true));
    }

    /** 方法说明：批量标记当前用户的全部待办（或指定可见任务）为已读。 */
    @PostMapping("/tasks/read-all")
    public ApiResponse<Map<String, Object>> markAllRead(@OperatorId Long operatorId,
                                                        @RequestBody(required = false) Map<String, List<Long>> body) {
        long userId = requireValidUser(operatorId);
        String tenantId = TenantContext.currentOrLegacy();
        List<Long> requestedIds = body == null ? null : body.get("taskIds");
        Set<Long> allowedPendingIds = taskQueryController.queryPersonalPendingTasks(userId, null, null, SUMMARY_SCAN_LIMIT)
                .stream().map(TaskView::id).filter(Objects::nonNull).collect(Collectors.toCollection(LinkedHashSet::new));
        List<Long> targetIds;
        if (requestedIds != null && !requestedIds.isEmpty()) {
            // 只标记真正属于当前用户（含有效单跳代理）的任务，防止传入他人任务 ID
            targetIds = requestedIds.stream()
                    .filter(Objects::nonNull)
                    .filter(allowedPendingIds::contains)
                    .distinct()
                    .toList();
        } else {
            targetIds = new ArrayList<>(allowedPendingIds);
        }
        if (!targetIds.isEmpty()) {
            taskReadStateMapper.batchMarkRead(tenantId, userId, targetIds);
        }
        return ApiResponse.ok(Map.of("markedCount", targetIds.size()));
    }

    /** 方法说明：校验 @OperatorId 必须为合法正整数，防止匿名 0L 混用或查询全部用户。 */
    private static long requireValidUser(Long operatorId) {
        if (operatorId == null || operatorId <= 0L) {
            throw new SecurityException("个人工作台需要有效的 X-Operator-Id 请求头");
        }
        return operatorId;
    }

    /** 方法说明：判断当前用户是否曾在审计日志中实际处理过该任务（覆盖虚拟委托已办任务）。 */
    private boolean isOperatorInAudit(long userId, long taskId) {
        if (auditLogMapper == null) {
            return false;
        }
        List<Long> acted = auditLogMapper.findHandledTaskIdsByOperator(
                TenantContext.currentOrLegacy(), userId, taskId + 1L, 100);
        return acted != null && acted.contains(taskId);
    }

    /** 方法说明：批量补齐已读状态与轻量实例元数据（摘要标题、实例状态、发起人），零 N+1 查询。 */
    private List<MyTaskView> enrichTasks(String tenantId, long userId, List<TaskView> tasks) {
        if (tasks.isEmpty()) {
            return List.of();
        }
        List<Long> taskIds = tasks.stream().map(TaskView::id).filter(Objects::nonNull).distinct().toList();
        List<Long> instanceIds = tasks.stream().map(TaskView::instanceId).filter(Objects::nonNull).distinct().toList();
        Map<Long, LocalDateTime> readMap = loadReadStateMap(tenantId, userId, taskIds);
        Map<Long, ProcessInstanceEntity> instanceMap = new HashMap<>();
        if (!instanceIds.isEmpty() && workflowInstanceMapper != null) {
            List<ProcessInstanceEntity> rows = workflowInstanceMapper.findInstancesByIds(instanceIds);
            if (rows != null) {
                for (ProcessInstanceEntity row : rows) {
                    if (row != null && row.getId() != null) {
                        instanceMap.put(row.getId(), row);
                    }
                }
            }
        }
        // 叠加 PendingChangeStore 中尚未落库的启动标题与终态变更
        Map<Long, String> pendingTitle = new HashMap<>();
        Map<Long, String> pendingStatus = new HashMap<>();
        Map<Long, Long> pendingStarter = new HashMap<>();
        if (pendingChangeStore != null) {
            for (Long iid : instanceIds) {
                for (ChangeSet cs : pendingChangeStore.getAll(iid)) {
                    InstanceStartChange start = cs.getInstanceStartChange();
                    if (start != null) {
                        if (start.summaryTitle() != null) {
                            pendingTitle.put(iid, start.summaryTitle());
                        }
                        if (start.startedBy() != null) {
                            pendingStarter.put(iid, start.startedBy());
                        }
                        pendingStatus.putIfAbsent(iid, start.status());
                    }
                    InstanceStatusChange sc = cs.getInstanceStatusChange();
                    if (sc != null && sc.newStatus() != null) {
                        pendingStatus.put(iid, sc.newStatus());
                    }
                }
            }
        }
        List<MyTaskView> result = new ArrayList<>(tasks.size());
        for (TaskView t : tasks) {
            LocalDateTime readAt = readMap.get(t.id());
            ProcessInstanceEntity inst = instanceMap.get(t.instanceId());
            String summaryTitle = pendingTitle.containsKey(t.instanceId())
                    ? pendingTitle.get(t.instanceId())
                    : (inst == null ? null : inst.getSummaryTitle());
            String instStatus = pendingStatus.containsKey(t.instanceId())
                    ? pendingStatus.get(t.instanceId())
                    : (inst == null ? null : InstanceStatusCodec.decode(inst.getStatus()));
            Long startedBy = pendingStarter.containsKey(t.instanceId())
                    ? pendingStarter.get(t.instanceId())
                    : (inst == null ? null : inst.getStartedBy());
            result.add(MyTaskView.from(t, readAt != null, readAt, summaryTitle, instStatus, startedBy));
        }
        return result;
    }

    /** 方法说明：批量查询用户在给定任务集合上的已读时间映射。 */
    private Map<Long, LocalDateTime> loadReadStateMap(String tenantId, long userId, List<Long> taskIds) {
        if (taskIds.isEmpty() || taskReadStateMapper == null) {
            return Map.of();
        }
        List<TaskReadStateMapper.TaskReadRow> rows = taskReadStateMapper.selectReadStates(tenantId, userId, taskIds);
        if (rows == null || rows.isEmpty()) {
            return Map.of();
        }
        Map<Long, LocalDateTime> map = new HashMap<>(rows.size());
        for (TaskReadStateMapper.TaskReadRow row : rows) {
            if (row != null && row.taskId() != null) {
                map.put(row.taskId(), row.readAt());
            }
        }
        return map;
    }

    /** 方法说明：精确统计当前用户发起的运行中流程实例数（DB 覆盖索引精确 COUNT + WAL 未落库增量批量修正，零 N+1 查询）。 */
    private int countInitiatedRunningMerged(long userId, String tenantId) {
        Map<Long, List<ChangeSet>> prePending = pendingChangeStore == null ? Map.of() : pendingChangeStore.snapshotAll();
        long count = workflowInstanceMapper == null ? 0L : workflowInstanceMapper.countByStartedByAndStatus(userId, 0);
        if (pendingChangeStore != null) {
            Set<Long> candidateIds = new LinkedHashSet<>(prePending.keySet());
            Map<Long, List<ChangeSet>> postPending = pendingChangeStore.snapshotAll();
            candidateIds.addAll(postPending.keySet());
            if (!candidateIds.isEmpty()) {
                Map<Long, ProcessInstanceEntity> dbInstById = new HashMap<>();
                if (workflowInstanceMapper != null) {
                    List<ProcessInstanceEntity> dbRows = workflowInstanceMapper.findInstancesByIds(new ArrayList<>(candidateIds));
                    if (dbRows != null) {
                        for (ProcessInstanceEntity row : dbRows) {
                            if (row != null && row.getId() != null) {
                                dbInstById.put(row.getId(), row);
                            }
                        }
                    }
                }
                for (Long iid : candidateIds) {
                    List<ChangeSet> csList = new ArrayList<>(prePending.getOrDefault(iid, List.of()));
                    for (ChangeSet post : postPending.getOrDefault(iid, List.of())) {
                        if (!csList.contains(post)) {
                            csList.add(post);
                        }
                    }
                    ProcessInstanceEntity dbInst = dbInstById.get(iid);
                    boolean dbMatches = dbInst != null
                            && Objects.equals(userId, dbInst.getStartedBy())
                            && Objects.equals(tenantId,
                            dbInst.getTenantId() == null ? TenantContext.LEGACY_TENANT : dbInst.getTenantId());
                    boolean walMatches = false;
                    String effectiveStatus = dbMatches ? InstanceStatusCodec.decode(dbInst.getStatus()) : null;
                    for (ChangeSet cs : csList) {
                        InstanceStartChange start = cs.getInstanceStartChange();
                        if (start != null && Objects.equals(userId, start.startedBy())) {
                            String startTenant = start.tenantId() == null ? TenantContext.LEGACY_TENANT : start.tenantId();
                            if (Objects.equals(tenantId, startTenant)) {
                                walMatches = true;
                                if (effectiveStatus == null) {
                                    effectiveStatus = start.status() == null ? "RUNNING" : start.status();
                                }
                            }
                        }
                        InstanceStatusChange sc = cs.getInstanceStatusChange();
                        if ((dbMatches || walMatches) && sc != null && sc.newStatus() != null) {
                            effectiveStatus = sc.newStatus().toUpperCase(Locale.ROOT);
                        }
                    }
                    if (!dbMatches && !walMatches) {
                        continue;
                    }
                    boolean wasDbRunning = dbMatches && Objects.equals(0, dbInst.getStatus());
                    boolean nowRunning = "RUNNING".equalsIgnoreCase(effectiveStatus);
                    if (!wasDbRunning && nowRunning) {
                        count++;
                    } else if (wasDbRunning && !nowRunning) {
                        count--;
                    }
                }
            }
        }
        return (int) Math.max(0L, count);
    }

    /** 方法说明：合并 DB 与 PendingChangeStore 中当前用户发起的实例列表（刷盘窗口内刚发起立即可见）。 */
    private List<InitiatedInstanceRow> listInitiatedMerged(long userId,
                                                             String tenantId,
                                                             Integer statusFilter,
                                                             Long beforeId,
                                                             int limit) {
        Map<Long, List<ChangeSet>> prePending = pendingChangeStore == null ? Map.of() : pendingChangeStore.snapshotAll();
        Map<Long, InitiatedInstanceRow> merged = new LinkedHashMap<>();
        if (workflowInstanceMapper != null) {
            List<ProcessInstanceEntity> dbRows = workflowInstanceMapper.findInstancesByStartedBy(
                    userId, statusFilter, beforeId, limit);
            if (dbRows != null) {
                for (ProcessInstanceEntity e : dbRows) {
                    if (e != null && e.getId() != null) {
                        merged.put(e.getId(), new InitiatedInstanceRow(
                                e.getId(), e.getProcessDefId(),
                                e.getProcessDefVersion() == null ? 1 : e.getProcessDefVersion(),
                                InstanceStatusCodec.decode(e.getStatus()),
                                e.getSummaryTitle(), e.getStartedAt(), e.getFinishedAt()));
                    }
                }
            }
        }
        // 叠加尚未落库的发起记录与状态变更（仅纳入同租户、同发起人）
        Set<Long> seenIds = new HashSet<>(merged.keySet());
        if (pendingChangeStore != null) {
            for (var entry : prePending.entrySet()) {
                Long iid = entry.getKey();
                List<ChangeSet> csList = new ArrayList<>(entry.getValue());
                List<ChangeSet> postList = pendingChangeStore.getAll(iid);
                if (!postList.isEmpty()) {
                    for (ChangeSet post : postList) {
                        if (!csList.contains(post)) {
                            csList.add(post);
                        }
                    }
                }
                InitiatedInstanceRow existing = merged.get(iid);
                for (ChangeSet cs : csList) {
                    InstanceStartChange start = cs.getInstanceStartChange();
                    if (start != null && Objects.equals(start.startedBy(), userId)) {
                        String startTenant = start.tenantId() == null ? TenantContext.LEGACY_TENANT : start.tenantId();
                        if (Objects.equals(tenantId, startTenant) && !seenIds.contains(iid)) {
                            existing = new InitiatedInstanceRow(
                                    start.instanceId(), start.processDefId(), start.definitionVersion(),
                                    start.status() == null ? "RUNNING" : start.status(),
                                    start.summaryTitle(), start.startedAt(), null);
                            merged.put(iid, existing);
                            seenIds.add(iid);
                        }
                    }
                    InstanceStatusChange sc = cs.getInstanceStatusChange();
                    if (existing != null && sc != null && sc.newStatus() != null) {
                        String newStatus = sc.newStatus().toUpperCase(Locale.ROOT);
                        LocalDateTime fin = "RUNNING".equals(newStatus) ? null
                                : (existing.finishedAt != null ? existing.finishedAt : LocalDateTime.now());
                        existing = new InitiatedInstanceRow(
                                existing.instanceId, existing.processDefId, existing.definitionVersion,
                                newStatus, existing.summaryTitle, existing.startedAt, fin);
                        merged.put(iid, existing);
                    }
                }
            }
        }
        String expectedStatus = statusFilter == null ? null : InstanceStatusCodec.decode(statusFilter);
        return merged.values().stream()
                .filter(r -> expectedStatus == null || Objects.equals(expectedStatus, r.status))
                .filter(r -> beforeId == null || r.instanceId < beforeId)
                .sorted(Comparator.comparingLong((InitiatedInstanceRow r) -> r.instanceId).reversed())
                .limit(limit)
                .toList();
    }

    /** 方法说明：关键字匹配任务 ID、实例 ID、摘要标题、流程名与节点名。 */
    private static boolean matchesTaskKeyword(MyTaskView t, String kw) {
        return contains(String.valueOf(t.id()), kw)
                || contains(String.valueOf(t.instanceId()), kw)
                || contains(t.summaryTitle(), kw)
                || contains(t.processDefName(), kw)
                || contains(t.processDefKey(), kw)
                || contains(t.nodeName(), kw)
                || contains(t.nodeDefKey(), kw);
    }

    /** 方法说明：关键字匹配我发起的实例标题、流程名、ID 与当前节点。 */
    private static boolean matchesWorkItemKeyword(MyWorkItemView item, String kw) {
        if (contains(String.valueOf(item.instanceId()), kw)
                || contains(item.title(), kw)
                || contains(item.processDefName(), kw)
                || contains(item.processDefKey(), kw)) {
            return true;
        }
        return item.currentNodes() != null && item.currentNodes().stream().anyMatch(n -> contains(n, kw));
    }

    /** 方法说明：忽略大小写的子串包含判断。 */
    private static boolean contains(String haystack, String needleLower) {
        return haystack != null && haystack.toLowerCase(Locale.ROOT).contains(needleLower);
    }

    /** 内部轻量行：我发起的实例合并视图。 */
    private record InitiatedInstanceRow(Long instanceId,
                                        Long processDefId,
                                        int definitionVersion,
                                        String status,
                                        String summaryTitle,
                                        LocalDateTime startedAt,
                                        LocalDateTime finishedAt) {
    }
}
