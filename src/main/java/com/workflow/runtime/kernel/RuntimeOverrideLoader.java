/** 模块说明：加载并叠加 DB 与 PendingChangeStore 中的动态指派、退回路由栈及历史审批人。 */
package com.workflow.runtime.kernel;

import com.workflow.changeset.ChangeSet;
import com.workflow.changeset.InstanceStartChange;
import com.workflow.changeset.NewTask;
import com.workflow.changeset.NodeDesignationChange;
import com.workflow.changeset.ReturnRouteChange;
import com.workflow.changeset.TaskStatusChange;
import com.workflow.changeset.TransitionLogChange;
import com.workflow.common.NodeIdCodec;
import com.workflow.common.enums.DesignationType;
import com.workflow.common.enums.ReturnAssigneeMode;
import com.workflow.common.enums.ReturnMode;
import com.workflow.common.enums.TaskStatus;
import com.workflow.definition.model.CompiledDefinition;
import com.workflow.instance.WorkflowInstanceRepository;
import com.workflow.instance.WorkflowInstanceView;
import com.workflow.instance.WorkflowRecordView;
import com.workflow.persistence.entity.NodeDesignationEntity;
import com.workflow.persistence.entity.ReturnRouteStateEntity;
import com.workflow.persistence.entity.TaskInstanceEntity;
import com.workflow.persistence.mapper.NodeDesignationMapper;
import com.workflow.persistence.mapper.ReturnRouteStateMapper;
import com.workflow.persistence.mapper.TaskInstanceMapper;
import com.workflow.runtime.cache.NodeStateContainerManager;
import com.workflow.runtime.cache.PendingChangeStore;
import com.workflow.runtime.node.RuntimeExecutionOverrides;
import com.workflow.runtime.node.RuntimeExecutionOverrides.ActiveReturnRoute;
import com.workflow.runtime.state.NodeState;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.ObjectMapper;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * 运行时动态覆盖加载器：
 * <p>采用 pre/post {@link PendingChangeStore} 快照消除刷盘驱逐竞态，
 * 准确还原每个实例最新的审批人指派、网关分支指派、退回路由栈、发起人、已访问历史节点及上一轮实际审批通过人。</p>
 */
public class RuntimeOverrideLoader {
    private static final Logger log = LoggerFactory.getLogger(RuntimeOverrideLoader.class);
    private static final TypeReference<List<String>> STRING_LIST_TYPE = new TypeReference<>() {};

    private final NodeDesignationMapper nodeDesignationMapper;
    private final ReturnRouteStateMapper returnRouteStateMapper;
    private final PendingChangeStore pendingChangeStore;
    private final TaskInstanceMapper taskInstanceMapper;
    private final WorkflowInstanceRepository workflowInstanceRepository;
    private final NodeStateContainerManager nodeStateContainerManager;
    private final ObjectMapper objectMapper;

    /** 方法说明：注入动态指派、退回路由、未刷盘缓存、任务与实例仓库等依赖，用于还原运行期覆盖上下文。 */
    public RuntimeOverrideLoader(
            NodeDesignationMapper nodeDesignationMapper,
            ReturnRouteStateMapper returnRouteStateMapper,
            PendingChangeStore pendingChangeStore,
            TaskInstanceMapper taskInstanceMapper,
            WorkflowInstanceRepository workflowInstanceRepository,
            NodeStateContainerManager nodeStateContainerManager,
            ObjectMapper objectMapper) {
        this.nodeDesignationMapper = nodeDesignationMapper;
        this.returnRouteStateMapper = returnRouteStateMapper;
        this.pendingChangeStore = pendingChangeStore;
        this.taskInstanceMapper = taskInstanceMapper;
        this.workflowInstanceRepository = workflowInstanceRepository;
        this.nodeStateContainerManager = nodeStateContainerManager;
        this.objectMapper = objectMapper == null
                ? tools.jackson.databind.json.JsonMapper.builder().findAndAddModules().build()
                : objectMapper;
    }

    /** 加载指定实例与 Token 的完整运行时动态覆盖上下文。 */
    public RuntimeExecutionOverrides loadOverrides(
            Long instanceId,
            long tokenId,
            CompiledDefinition definition,
            WorkflowInstanceView instanceView,
            boolean returningToStartFlag) {
        if (instanceId == null) {
            return RuntimeExecutionOverrides.empty();
        }
        // ① pre/post 双快照夹住 DB 读取：防止读库期间 WriteBuffer 刷盘并驱逐 PendingChangeStore 造成状态回退
        List<ChangeSet> prePending = pendingChangeStore == null ? List.of() : pendingChangeStore.getAll(instanceId);
        List<NodeDesignationEntity> dbDesignations = loadDbDesignations(instanceId);
        List<ReturnRouteStateEntity> dbRoutes = loadDbActiveRoutes(instanceId);
        List<WorkflowRecordView> dbRecords = loadDbRecords(instanceId);
        Long startedBy = resolveStartedBy(instanceId, instanceView, prePending);
        List<ChangeSet> postPending = pendingChangeStore == null ? List.of() : pendingChangeStore.getAll(instanceId);

        List<ChangeSet> mergedPending = mergePendingSnapshots(prePending, postPending);

        // ② 先 DB 基线（升序）、后未刷盘 ChangeSet 依次折叠，保证每个目标仅保留最新生效指派
        Map<String, List<Long>> assigneeDesignations = new LinkedHashMap<>();
        Map<String, List<String>> gatewayDesignations = new LinkedHashMap<>();
        foldDesignations(dbDesignations, mergedPending, assigneeDesignations, gatewayDesignations);

        // ③ 还原当前 Token 上的活跃退回路由栈（支持嵌套退回直送与退回开始节点态）
        List<ActiveReturnRoute> activeRoutes = foldActiveRoutes(dbRoutes, mergedPending, tokenId);

        // ④ 收集当前实例已访问过的历史节点集合（含 START），用于约束手动退回目标
        Set<String> visitedNodeKeys = collectVisitedNodeKeys(instanceId, definition, dbRecords, mergedPending);

        String startNodeKey = definition == null ? null : definition.startNodeKey();
        boolean returningToStart = returningToStartFlag
                || (startNodeKey != null && activeRoutes.stream()
                .anyMatch(r -> r.tokenId() == tokenId && startNodeKey.equals(r.returnToNodeKey())));

        return new RuntimeExecutionOverrides(
                assigneeDesignations,
                gatewayDesignations,
                activeRoutes,
                Map.of(),
                startedBy,
                returningToStart,
                visitedNodeKeys);
    }

    /** 查询指定实例当前最新生效的全部动态指派（key = targetNodeKey，value = 字符串值列表）。 */
    public Map<String, List<String>> loadLatestDesignations(Long instanceId) {
        if (instanceId == null) {
            return Map.of();
        }
        List<ChangeSet> prePending = pendingChangeStore == null ? List.of() : pendingChangeStore.getAll(instanceId);
        List<NodeDesignationEntity> dbDesignations = loadDbDesignations(instanceId);
        List<ChangeSet> postPending = pendingChangeStore == null ? List.of() : pendingChangeStore.getAll(instanceId);
        List<ChangeSet> mergedPending = mergePendingSnapshots(prePending, postPending);

        Map<String, List<String>> latest = new LinkedHashMap<>();
        for (NodeDesignationEntity entity : dbDesignations) {
            if (entity.getTargetNodeKey() == null || entity.getTargetNodeKey().isBlank()) {
                continue;
            }
            List<String> values = parseValuesJson(entity.getValuesJson());
            if (!values.isEmpty()) {
                latest.put(entity.getTargetNodeKey(), values);
            }
        }
        for (ChangeSet cs : mergedPending) {
            for (NodeDesignationChange change : cs.getNodeDesignationChanges()) {
                if (change.targetNodeKey() == null || change.targetNodeKey().isBlank()) {
                    continue;
                }
                if (!change.values().isEmpty()) {
                    latest.put(change.targetNodeKey(), List.copyOf(change.values()));
                }
            }
        }
        return Map.copyOf(latest);
    }

    /**
     * 查询指定实例中某目标节点在上一轮实际审批通过（APPROVED）的人员列表。
     * <p>优先使用 NodeState 缓存当前轮任务集合；缓存未命中时从任务表 + 未落库 ChangeSet 还原最近一轮已通过的任务处理人。</p>
     */
    public List<Long> resolveHistoricalApprovers(Long instanceId, long tokenId, String targetNodeKey) {
        if (instanceId == null || targetNodeKey == null || targetNodeKey.isBlank()) {
            return List.of();
        }
        long targetNodeId = NodeIdCodec.nodeIdFor(tokenId, targetNodeKey);
        List<ChangeSet> prePending = pendingChangeStore == null ? List.of() : pendingChangeStore.getAll(instanceId);
        List<TaskInstanceEntity> dbTasks = loadDbNodeTasks(instanceId, targetNodeId);
        List<ChangeSet> postPending = pendingChangeStore == null ? List.of() : pendingChangeStore.getAll(instanceId);
        List<ChangeSet> mergedPending = mergePendingSnapshots(prePending, postPending);

        Map<Long, TaskSnapshot> tasksById = new LinkedHashMap<>();
        for (TaskInstanceEntity entity : dbTasks) {
            tasksById.put(entity.getId(), new TaskSnapshot(
                    entity.getId(),
                    entity.getAssigneeId(),
                    entity.getStatus() == null ? TaskStatus.PENDING : TaskStatus.fromCode(entity.getStatus()),
                    entity.getCreatedAt(),
                    entity.getFinishedAt()));
        }
        for (ChangeSet cs : mergedPending) {
            for (NewTask nt : cs.getNewTasks()) {
                if (targetNodeId == nt.nodeId()) {
                    tasksById.putIfAbsent(nt.id(), new TaskSnapshot(
                            nt.id(), nt.assigneeId(), TaskStatus.PENDING,
                            java.time.LocalDateTime.now(), null));
                }
            }
            for (TaskStatusChange tc : cs.getTaskChanges()) {
                TaskSnapshot existing = tasksById.get(tc.taskId());
                if (existing != null) {
                    TaskStatus newStatus = tc.newStatus() == null ? existing.status() : TaskStatus.fromCode(tc.newStatus());
                    tasksById.put(tc.taskId(), new TaskSnapshot(
                            existing.id(),
                            existing.assigneeId(),
                            newStatus,
                            existing.createdAt(),
                            newStatus == TaskStatus.PENDING ? null : java.time.LocalDateTime.now()));
                }
            }
        }

        // 若缓存中已有该节点最近一轮任务集合，仅在该轮任务中筛选 APPROVED 处理人（避免混入更早轮次）
        if (nodeStateContainerManager != null) {
            NodeState cached = nodeStateContainerManager.get(instanceId, targetNodeId).orElse(null);
            if (cached != null && cached.getTaskCount() > 0) {
                List<Long> cachedApproved = new ArrayList<>();
                Set<Long> seen = new LinkedHashSet<>();
                for (Long taskId : cached.allTaskIds()) {
                    if (cached.getStatus(taskId) == TaskStatus.APPROVED) {
                        TaskSnapshot snap = tasksById.get(taskId);
                        if (snap != null && snap.assigneeId() != null && snap.assigneeId() > 0
                                && seen.add(snap.assigneeId())) {
                            cachedApproved.add(snap.assigneeId());
                        }
                    }
                }
                if (!cachedApproved.isEmpty()) {
                    return List.copyOf(cachedApproved);
                }
            }
        }

        // 回退：从全量任务快照中提取 APPROVED 任务，优先最新一轮（按 id 降序过滤连续最近审批批）
        List<TaskSnapshot> approved = tasksById.values().stream()
                .filter(t -> t.status() == TaskStatus.APPROVED && t.assigneeId() != null && t.assigneeId() > 0)
                .sorted(Comparator.comparingLong(TaskSnapshot::id).reversed())
                .toList();
        if (approved.isEmpty()) {
            return List.of();
        }
        Set<Long> approvers = new LinkedHashSet<>();
        java.time.LocalDateTime anchor = approved.getFirst().finishedAt();
        for (TaskSnapshot snap : approved) {
            if (anchor != null && snap.finishedAt() != null
                    && java.time.Duration.between(snap.finishedAt(), anchor).abs().toMinutes() > 60
                    && !approvers.isEmpty()) {
                // 若存在明显时间间隔且已拿到最近一轮通过人，停止混入更早轮次
                break;
            }
            approvers.add(snap.assigneeId());
        }
        // 若查询时发现历史退回审批人为空，调用方会安全回退到最新指派或节点静态配置审批人
        List<Long> resolved = List.copyOf(approvers);
        log.debug("解析目标节点历史审批通过人 instanceId={} tokenId={} targetNodeKey={} count={}",
                instanceId, tokenId, targetNodeKey, resolved.size());
        return resolved;
    }

    /** 读取指定实例当前全部活跃退回路由（供 action-context 判断开始节点重提模式）。 */
    public List<ActiveReturnRoute> loadActiveReturnRoutes(Long instanceId, long tokenId) {
        if (instanceId == null) {
            return List.of();
        }
        List<ChangeSet> prePending = pendingChangeStore == null ? List.of() : pendingChangeStore.getAll(instanceId);
        List<ReturnRouteStateEntity> dbRoutes = loadDbActiveRoutes(instanceId);
        List<ChangeSet> postPending = pendingChangeStore == null ? List.of() : pendingChangeStore.getAll(instanceId);
        return foldActiveRoutes(dbRoutes, mergePendingSnapshots(prePending, postPending), tokenId);
    }

    /** 读取指定实例历史已流转过的节点 key 集合（含 START）。 */
    public Set<String> loadVisitedNodeKeys(Long instanceId, CompiledDefinition definition) {
        if (instanceId == null) {
            return definition != null && definition.startNodeKey() != null
                    ? Set.of(definition.startNodeKey()) : Set.of();
        }
        List<ChangeSet> prePending = pendingChangeStore == null ? List.of() : pendingChangeStore.getAll(instanceId);
        List<WorkflowRecordView> dbRecords = loadDbRecords(instanceId);
        List<ChangeSet> postPending = pendingChangeStore == null ? List.of() : pendingChangeStore.getAll(instanceId);
        return collectVisitedNodeKeys(instanceId, definition, dbRecords, mergePendingSnapshots(prePending, postPending));
    }

    /** 方法说明：先折叠数据库动态指派，再按顺序叠加未刷盘 ChangeSet 中的指派变更。 */
    private void foldDesignations(List<NodeDesignationEntity> dbDesignations,
                                  List<ChangeSet> pending,
                                  Map<String, List<Long>> assigneeOut,
                                  Map<String, List<String>> gatewayOut) {
        for (NodeDesignationEntity entity : dbDesignations) {
            applyDesignationEntry(entity.getTargetNodeKey(), entity.getDesignationType(),
                    parseValuesJson(entity.getValuesJson()), assigneeOut, gatewayOut);
        }
        for (ChangeSet cs : pending) {
            for (NodeDesignationChange change : cs.getNodeDesignationChanges()) {
                applyDesignationEntry(change.targetNodeKey(), change.designationType(),
                        change.values(), assigneeOut, gatewayOut);
            }
        }
    }

    /** 方法说明：按指派类型把单条指派值归一化后写入审批人映射或网关分支映射，空值忽略。 */
    private void applyDesignationEntry(String targetNodeKey,
                                       String typeStr,
                                       List<String> values,
                                       Map<String, List<Long>> assigneeOut,
                                       Map<String, List<String>> gatewayOut) {
        if (targetNodeKey == null || targetNodeKey.isBlank() || values == null || values.isEmpty()) {
            return;
        }
        String normalizedType = typeStr == null ? "" : typeStr.toUpperCase(Locale.ROOT);
        if (DesignationType.ASSIGNEE.name().equals(normalizedType)) {
            List<Long> parsed = values.stream()
                    .map(RuntimeOverrideLoader::parsePositiveLong)
                    .filter(id -> id != null && id > 0)
                    .distinct()
                    .toList();
            if (!parsed.isEmpty()) {
                assigneeOut.put(targetNodeKey, parsed);
            }
        } else if (DesignationType.GATEWAY_BRANCH.name().equals(normalizedType)) {
            List<String> branches = values.stream()
                    .filter(v -> v != null && !v.isBlank())
                    .map(String::trim)
                    .distinct()
                    .toList();
            if (!branches.isEmpty()) {
                gatewayOut.put(targetNodeKey, branches);
            }
        }
    }

    /** 方法说明：合并数据库活跃退回路由与未刷盘路由变更，按清栈、激活、消费/取消顺序折叠出当前 Token 的路由栈。 */
    private List<ActiveReturnRoute> foldActiveRoutes(List<ReturnRouteStateEntity> dbRoutes,
                                                     List<ChangeSet> pending,
                                                     long tokenId) {
        List<ActiveReturnRoute> routes = new ArrayList<>();
        // 先加载数据库中该 Token 仍为 ACTIVE 的退回路由作为基线栈
        for (ReturnRouteStateEntity entity : dbRoutes) {
            if (entity.getTokenId() == null || entity.getTokenId() != tokenId) {
                continue;
            }
            if (!"ACTIVE".equalsIgnoreCase(entity.getStatus())) {
                continue;
            }
            routes.add(new ActiveReturnRoute(
                    entity.getId(),
                    entity.getTokenId(),
                    entity.getReturnFromNodeKey(),
                    entity.getReturnToNodeKey(),
                    RuntimeExecutionOverrides.parseReturnMode(entity.getReturnMode()),
                    RuntimeExecutionOverrides.parseAssigneeMode(entity.getAssigneeMode())));
        }
        // 按提交顺序叠加未刷盘路由变更：清栈 → 激活入栈 → 消费/取消移除
        for (ChangeSet cs : pending) {
            for (ReturnRouteChange rc : cs.getReturnRouteChanges()) {
                if (rc.tokenId() == null || rc.tokenId() != tokenId) {
                    continue;
                }
                if (rc.cancelExistingOnToken()) {
                    routes.removeIf(r -> r.tokenId() == tokenId);
                }
                String status = rc.status() == null ? "" : rc.status().toUpperCase(Locale.ROOT);
                if ("ACTIVE".equals(status) && rc.id() > 0L) {
                    routes.removeIf(r -> r.id() == rc.id());
                    routes.add(new ActiveReturnRoute(
                            rc.id(),
                            rc.tokenId(),
                            rc.returnFromNodeKey(),
                            rc.returnToNodeKey(),
                            RuntimeExecutionOverrides.parseReturnMode(rc.returnMode()),
                            RuntimeExecutionOverrides.parseAssigneeMode(rc.assigneeMode())));
                } else if (("CONSUMED".equals(status) || "CANCELED".equals(status)) && rc.id() > 0L) {
                    routes.removeIf(r -> r.id() == rc.id());
                }
            }
        }
        return List.copyOf(routes);
    }

    /** 方法说明：汇总开始节点、数据库流转记录与未刷盘轨迹变更涉及的节点 key，得到已访问历史节点集合。 */
    private Set<String> collectVisitedNodeKeys(Long instanceId,
                                               CompiledDefinition definition,
                                               List<WorkflowRecordView> dbRecords,
                                               List<ChangeSet> pending) {
        Set<String> visited = new LinkedHashSet<>();
        if (definition != null && definition.startNodeKey() != null && !definition.startNodeKey().isBlank()) {
            visited.add(definition.startNodeKey());
        }
        for (WorkflowRecordView rec : dbRecords) {
            if (rec.fromNodeDefKey() != null && !rec.fromNodeDefKey().isBlank()) {
                visited.add(rec.fromNodeDefKey());
            }
            if (rec.toNodeDefKey() != null && !rec.toNodeDefKey().isBlank()) {
                visited.add(rec.toNodeDefKey());
            }
        }
        for (ChangeSet cs : pending) {
            for (TransitionLogChange tc : cs.getTransitionLogChanges()) {
                if (tc.fromNodeDefKey() != null && !tc.fromNodeDefKey().isBlank()) {
                    visited.add(tc.fromNodeDefKey());
                }
                if (tc.toNodeDefKey() != null && !tc.toNodeDefKey().isBlank()) {
                    visited.add(tc.toNodeDefKey());
                }
            }
        }
        return visited;
    }

    /** 方法说明：解析实例发起人，依次尝试实例视图、未刷盘启动变更与数据库回查。 */
    private Long resolveStartedBy(Long instanceId, WorkflowInstanceView instanceView, List<ChangeSet> pending) {
        if (instanceView != null && instanceView.startedBy() != null) {
            return instanceView.startedBy();
        }
        for (ChangeSet cs : pending) {
            InstanceStartChange start = cs.getInstanceStartChange();
            if (start != null && start.startedBy() != null) {
                return start.startedBy();
            }
        }
        if (workflowInstanceRepository != null) {
            try {
                return workflowInstanceRepository.findById(instanceId)
                        .map(WorkflowInstanceView::startedBy)
                        .orElse(null);
            } catch (Exception error) {
                log.debug("查询实例发起人失败 instanceId={} error={}", instanceId, error.getMessage());
            }
        }
        return null;
    }

    /** 方法说明：读取实例的数据库动态指派记录，Mapper 缺失或查询为空时返回空列表。 */
    private List<NodeDesignationEntity> loadDbDesignations(Long instanceId) {
        if (nodeDesignationMapper == null) {
            return List.of();
        }
        List<NodeDesignationEntity> rows = nodeDesignationMapper.selectByInstanceId(instanceId);
        return rows == null ? List.of() : rows;
    }

    /** 方法说明：读取实例在数据库中的活跃退回路由记录，Mapper 缺失时返回空列表。 */
    private List<ReturnRouteStateEntity> loadDbActiveRoutes(Long instanceId) {
        if (returnRouteStateMapper == null) {
            return List.of();
        }
        List<ReturnRouteStateEntity> rows = returnRouteStateMapper.selectActiveByInstanceId(instanceId);
        return rows == null ? List.of() : rows;
    }

    /** 方法说明：读取实例已落库的流转记录，仓库缺失或查询为空时返回空列表。 */
    private List<WorkflowRecordView> loadDbRecords(Long instanceId) {
        if (workflowInstanceRepository == null) {
            return List.of();
        }
        List<WorkflowRecordView> records = workflowInstanceRepository.findRecords(instanceId);
        return records == null ? List.of() : records;
    }

    /** 方法说明：按节点 ID 查询数据库任务并过滤出属于指定实例的记录。 */
    private List<TaskInstanceEntity> loadDbNodeTasks(Long instanceId, long nodeId) {
        if (taskInstanceMapper == null) {
            return List.of();
        }
        List<TaskInstanceEntity> rows = taskInstanceMapper.selectByNodeId(nodeId);
        if (rows == null || rows.isEmpty()) {
            return List.of();
        }
        return rows.stream().filter(t -> instanceId.equals(t.getInstanceId())).toList();
    }

    /** 方法说明：按 LSN 去重合并读取前后两次未刷盘快照，无 LSN 时分配合成序号保持原有顺序。 */
    private List<ChangeSet> mergePendingSnapshots(List<ChangeSet> pre, List<ChangeSet> post) {
        if (pre.isEmpty()) {
            return post;
        }
        if (post.isEmpty()) {
            return pre;
        }
        Map<Long, ChangeSet> byOrder = new java.util.TreeMap<>();
        long synthetic = Long.MAX_VALUE - pre.size() - post.size();
        for (ChangeSet cs : pre) {
            long key = cs.getLsn() != null ? cs.getLsn() : synthetic++;
            byOrder.put(key, cs);
        }
        for (ChangeSet cs : post) {
            long key = cs.getLsn() != null ? cs.getLsn() : synthetic++;
            byOrder.put(key, cs);
        }
        return List.copyOf(byOrder.values());
    }

    /** 方法说明：反序列化动态指派值 JSON 数组，空值或解析失败按空列表处理并记录告警。 */
    private List<String> parseValuesJson(String json) {
        if (json == null || json.isBlank()) {
            return List.of();
        }
        try {
            List<String> parsed = objectMapper.readValue(json, STRING_LIST_TYPE);
            return parsed == null ? List.of() : parsed;
        } catch (Exception error) {
            log.warn("解析 node_designation.values_json 失败 json={} error={}", json, error.getMessage());
            return List.of();
        }
    }

    /** 方法说明：将字符串解析为正 Long，空白、非法或非正数返回 null。 */
    private static Long parsePositiveLong(String raw) {
        if (raw == null || raw.isBlank()) {
            return null;
        }
        try {
            long value = Long.parseLong(raw.trim());
            return value > 0 ? value : null;
        } catch (NumberFormatException ignored) {
            return null;
        }
    }

    private record TaskSnapshot(
            long id,
            Long assigneeId,
            TaskStatus status,
            java.time.LocalDateTime createdAt,
            java.time.LocalDateTime finishedAt) {
    }
}
