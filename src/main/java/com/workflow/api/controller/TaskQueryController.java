/** 模块说明：为运行控台提供实例任务查询接口。 */
package com.workflow.api.controller;

import tools.jackson.databind.ObjectMapper;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.workflow.api.dto.ApiResponse;
import com.workflow.api.dto.Command;
import com.workflow.api.dto.TaskActionContextView;
import com.workflow.api.dto.TaskActionContextView.DesignationRuleView;
import com.workflow.api.dto.TaskActionContextView.GatewayBranchOption;
import com.workflow.api.dto.TaskActionContextView.ReturnPolicyView;
import com.workflow.api.dto.TaskActionContextView.ReturnTargetOption;
import com.workflow.api.dto.TaskView;
import com.workflow.changeset.ChangeSet;
import com.workflow.changeset.NewTask;
import com.workflow.changeset.NodeStatusChange;
import com.workflow.changeset.TaskStatusChange;
import com.workflow.common.enums.ActionType;
import com.workflow.common.enums.DesignationType;
import com.workflow.common.enums.NodeStatus;
import com.workflow.common.enums.NodeType;
import com.workflow.common.enums.PlannedActionType;
import com.workflow.definition.model.CompiledDefinition;
import com.workflow.definition.model.DesignationRuleConfig;
import com.workflow.definition.model.Edge;
import com.workflow.definition.model.ExecutionGraphNode;
import com.workflow.definition.model.ReturnPolicyConfig;
import com.workflow.definition.registry.ProcessDefinitionRegistry;
import com.workflow.delegation.DelegationResolver;
import com.workflow.delegation.DelegationRule;
import com.workflow.tenant.TenantContext;
import org.springframework.web.bind.annotation.RequestHeader;
import com.workflow.definition.repository.ProcessDefinitionRepository;
import com.workflow.persistence.entity.ProcessInstanceEntity;
import com.workflow.persistence.entity.TaskInstanceEntity;
import com.workflow.persistence.mapper.SubProcessRelationMapper;
import com.workflow.persistence.mapper.TaskInstanceMapper;
import com.workflow.persistence.mapper.WorkflowInstanceMapper;
import com.workflow.runtime.action.PlannedAction;
import com.workflow.runtime.cache.NodeStateContainerManager;
import com.workflow.runtime.cache.PendingChangeSetIndex;
import com.workflow.runtime.cache.PendingTaskFeed;
import com.workflow.runtime.cache.PendingChangeStore;
import com.workflow.runtime.kernel.RuntimeOverrideLoader;
import com.workflow.runtime.node.RouteTableReader;
import com.workflow.runtime.node.RuntimeExecutionOverrides.ActiveReturnRoute;
import com.workflow.runtime.planner.Planner;
import com.workflow.runtime.state.NodeState;
import com.workflow.runtime.token.ExecutionTokenRepository;
import com.workflow.runtime.token.StoredExecutionToken;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.stream.Collectors;
import com.workflow.common.NodeIdCodec;


/** 任务查询只读数据库；异步 ACK 窗口内页面应按提示刷新或依赖实例运行态查询。 */
@RestController
@RequestMapping("/api/v1")
public class TaskQueryController {
    private static final org.slf4j.Logger log = org.slf4j.LoggerFactory.getLogger(TaskQueryController.class);
    private static final Set<String> TERMINAL_INSTANCE_STATUSES = Set.of(
            "COMPLETED", "REJECTED", "CANCELED", "TERMINATED");

    private final TaskInstanceMapper mapper;
    private final PendingChangeStore pendingChangeStore;
    private final WorkflowInstanceMapper workflowInstanceMapper;
    private final ExecutionTokenRepository executionTokenRepository;
    private final ProcessDefinitionRegistry processDefinitionRegistry;
    private final PendingTaskFeed pendingTaskFeed;
    /** 子流程关系 Mapper：includeSubProcess 聚合子实例任务时遍历父子边（可选注入）。 */
    private SubProcessRelationMapper subProcessRelationMapper;
    private DelegationResolver delegationResolver;

    /** 方法说明：注入单跳委托解析器（可选）——任务中心支持查询委托代办待办与独占委托锁定标记。 */
    @Autowired(required = false)
    public void setDelegationResolver(DelegationResolver delegationResolver) {
        this.delegationResolver = delegationResolver;
    }
    /** 流程定义仓库 + JSON 解析器：解析"设计图节点名称"（编译产物不含 name，需回读定义 JSON）。 */
    private ProcessDefinitionRepository definitionRepository;
    private ObjectMapper objectMapper;
    private RuntimeOverrideLoader runtimeOverrideLoader;
    private NodeStateContainerManager nodeStateContainerManager;
    private Planner planner;
    /** 实例 → (processDefId, definitionVersion) 引用（避免逐任务回读实例行）。 */
    private final Cache<Long, InstanceDefRef> instanceDefCache = Caffeine.newBuilder()
            .maximumSize(100_000).expireAfterWrite(Duration.ofMinutes(30)).build();
    /** processDefId → 流程定义元数据（Key/名称/版本/节点展示名表/网关条件文本）；定义不可变，可安全缓存。 */
    private final Cache<Long, DefinitionMeta> definitionMetaCache = Caffeine.newBuilder()
            .maximumSize(10_000).expireAfterWrite(Duration.ofMinutes(30)).build();

    /** 方法说明：实例定义引用（流程定义 ID 与版本）。 */
    private record InstanceDefRef(long processDefId, int definitionVersion) {
    }

    /** 方法说明：流程定义元数据缓存：ID、key、名称、版本、节点名称与网关分支条件。 */
    private record DefinitionMeta(long processDefId, String keyName, String name, int version,
                                  Map<String, String> nodeNames,
                                  Map<String, Map<String, String>> gatewayBranchConditions) {
    }

    /** 方法说明：注入任务操作上下文查询依赖（可选），支撑退回策略与动态指派弹框。 */
    @Autowired(required = false)
    public void setActionContextDependencies(RuntimeOverrideLoader runtimeOverrideLoader,
                                             NodeStateContainerManager nodeStateContainerManager,
                                             Planner planner) {
        this.runtimeOverrideLoader = runtimeOverrideLoader;
        this.nodeStateContainerManager = nodeStateContainerManager;
        this.planner = planner;
    }

    /** 方法说明：注入子流程关系 Mapper（可选）——支持 /instances/{id}/tasks 聚合子流程任务。 */
    @Autowired(required = false)
    public void setSubProcessRelationMapper(SubProcessRelationMapper mapper) {
        this.subProcessRelationMapper = mapper;
    }

    /** 方法说明：注入流程定义仓库与 JSON 解析器（可选）——任务视图携带"设计图节点名称"。 */
    @Autowired(required = false)
    public void setDefinitionNameDependencies(
            ProcessDefinitionRepository repository,
            ObjectMapper mapper) {
        this.definitionRepository = repository;
        this.objectMapper = mapper;
    }
    /**
     * 实例级"节点 ID → 节点 key"反解缓存：同一实例的 Token 与定义绑定不可变，
     * 映射可安全缓存（TTL 兜底淘汰）。消除 /tasks 列表逐任务回源 DB 的 N+1
     * （历史实测：无缓存 1.5s+ → 有缓存毫秒级）。
     */
    private final Cache<Long, Map<Long, String>> nodeKeyCache = Caffeine.newBuilder()
            .maximumSize(100_000)
            .expireAfterWrite(Duration.ofMinutes(10))
            .build();

    /** 方法说明：初始化任务查询控制器。 */
    public TaskQueryController(TaskInstanceMapper mapper) {
        this(mapper, null, null, null, null);
    }

    /** 方法说明：初始化带 WAL 异步窗口读模型的任务查询控制器（无 feed 的兼容入口）。 */
    public TaskQueryController(TaskInstanceMapper mapper, PendingChangeStore pendingChangeStore,
                               WorkflowInstanceMapper workflowInstanceMapper,
                               ExecutionTokenRepository executionTokenRepository,
                               ProcessDefinitionRegistry processDefinitionRegistry) {
        this(mapper, pendingChangeStore, workflowInstanceMapper, executionTokenRepository,
                processDefinitionRegistry, null);
    }

    /** 方法说明：初始化带内存待办任务源的控制器（流式消费零落库延迟）。 */
    @Autowired
    public TaskQueryController(TaskInstanceMapper mapper, PendingChangeStore pendingChangeStore,
                               WorkflowInstanceMapper workflowInstanceMapper,
                               ExecutionTokenRepository executionTokenRepository,
                               ProcessDefinitionRegistry processDefinitionRegistry,
                               PendingTaskFeed pendingTaskFeed) {
        this.mapper = mapper;
        this.pendingChangeStore = pendingChangeStore;
        this.pendingTaskFeed = pendingTaskFeed;
        this.workflowInstanceMapper = workflowInstanceMapper;
        this.executionTokenRepository = executionTokenRepository;
        this.processDefinitionRegistry = processDefinitionRegistry;
    }

    /** 方法说明：查询实例全部任务；includeSubProcess=true 时递归聚合独立实例子流程的任务。
     * 独立实例子流程的任务属于子实例（不在父实例任务表中），聚合后统一按 id 降序返回，
     * 前端以 task.instanceId 与当前实例对比标注来源；内联片段任务本就属于父实例，无需聚合。 */
    @GetMapping("/instances/{instanceId}/tasks")
    public ApiResponse<List<TaskView>> list(@PathVariable Long instanceId,
                                            @RequestParam(defaultValue = "false") boolean includeSubProcess) {
        Map<Long, TaskInstanceEntity> merged = new LinkedHashMap<>();
        mergePending(instanceId).forEach(task -> merged.put(task.getId(), task));
        if (includeSubProcess && (subProcessRelationMapper != null || pendingChangeStore != null)) {
            collectDescendantInstanceIds(instanceId).forEach(childInstanceId ->
                    mergePending(childInstanceId).forEach(task -> merged.putIfAbsent(task.getId(), task)));
        }
        List<TaskInstanceEntity> ordered = merged.values().stream()
                .sorted(Comparator.comparing(TaskInstanceEntity::getId).reversed())
                .toList();
        // 聚合子流程任务时涉及多个子实例，提前批量预热实例映射和定义元数据
        warmNodeKeyCache(ordered);
        return ApiResponse.ok(ordered.stream()
                .map(task -> toView(task, nodeKeyFor(task.getInstanceId(), task.getNodeId())))
                .toList());
    }

    /** 方法说明：BFS 收集全部后代子实例 ID（relation 表 + pendingChangeStore 未刷盘边），限制上限防止异常放大。 */
    private List<Long> collectDescendantInstanceIds(Long instanceId) {
        List<Long> descendants = new ArrayList<>();
        Set<Long> visited = new HashSet<>();
        visited.add(instanceId);
        ArrayDeque<Long> frontier = new ArrayDeque<>();
        frontier.add(instanceId);
        // 广度优先合并 DB 与未落库子流程关系，visited 防环且最多收集 100 个后代实例
        while (!frontier.isEmpty() && descendants.size() < 100) {
            Long current = frontier.poll();
            if (subProcessRelationMapper != null) {
                for (var relation : subProcessRelationMapper.findByParentInstance(current)) {
                    Long child = relation.getChildInstanceId();
                    if (child != null && visited.add(child)) {
                        descendants.add(child);
                        frontier.add(child);
                        if (descendants.size() >= 100) {
                            break;
                        }
                    }
                }
            }
            if (pendingChangeStore != null && descendants.size() < 100) {
                for (var changeSet : pendingChangeStore.getAll(current)) {
                    for (var rel : changeSet.getSubProcessRelationChanges()) {
                        if (!Objects.equals(current, rel.parentInstanceId())) {
                            continue;
                        }
                        Long child = rel.childInstanceId();
                        if (child != null && visited.add(child)) {
                            descendants.add(child);
                            frontier.add(child);
                            if (descendants.size() >= 100) {
                                break;
                            }
                        }
                    }
                    if (descendants.size() >= 100) {
                        break;
                    }
                }
            }
        }
        return descendants;
    }

    /** 方法说明：一次读取数据库基线并叠加 WAL 已确认但尚未落库的任务变更（读库前先快照在途变更，消除读库期间 evict 竞态）。 */
    private List<TaskInstanceEntity> mergePending(Long instanceId) {
        List<ChangeSet> preList = pendingChangeStore == null ? List.of() : pendingChangeStore.getAll(instanceId);
        Map<Long, List<ChangeSet>> prePending = preList.isEmpty() ? Map.of() : Map.of(instanceId, preList);
        Map<Long, TaskInstanceEntity> tasks = new LinkedHashMap<>();
        mapper.selectByInstanceId(instanceId).forEach(task -> tasks.put(task.getId(), task));
        if (pendingChangeStore == null) {
            return List.copyOf(tasks.values());
        }
        for (ChangeSet cs : preList) {
            for (NewTask newTask : cs.getNewTasks()) {
                tasks.computeIfAbsent(newTask.id(), ignored -> newTaskEntity(instanceId, newTask));
            }
        }
        PendingChangeSetIndex pending = PendingChangeSetIndex.from(pendingChangeStore, instanceId);
        for (NewTask newTask : pending.newTasks()) {
            tasks.computeIfAbsent(newTask.id(), ignored -> newTaskEntity(instanceId, newTask));
        }
        return overlayPendingStatuses(new ArrayList<>(tasks.values()), prePending);
    }

    /** 方法说明：将读库前快照（prePending）与读库后仍未刷盘（postPending）的任务/节点/实例终态变更按 LSN 升序叠加到任务视图；
     * 通过单调版本门禁避免读库期间已刷盘驱逐导致的旧状态闪烁，也避免旧快照回滚更新后的 DB 状态。 */
    private List<TaskInstanceEntity> overlayPendingStatuses(List<TaskInstanceEntity> source,
                                                            Map<Long, List<ChangeSet>> prePending) {
        if (pendingChangeStore == null || source.isEmpty()) {
            return source;
        }
        Map<Long, List<ChangeSet>> safePre = prePending == null ? Map.of() : prePending;
        Map<Long, List<ChangeSet>> postByInstance = new HashMap<>();
        List<TaskInstanceEntity> result = new ArrayList<>(source.size());
        Map<Long, List<TaskInstanceEntity>> copiedByInstance = new HashMap<>();
        for (TaskInstanceEntity task : source) {
            if (task == null) {
                continue;
            }
            Long instId = task.getInstanceId();
            if (instId == null) {
                result.add(task);
                continue;
            }
            // 按实例收集读库前快照与当前未刷盘变更，仅复制可能受影响的实体避免修改调用方对象
            List<ChangeSet> pre = safePre.getOrDefault(instId, List.of());
            List<ChangeSet> post = postByInstance.computeIfAbsent(instId, pendingChangeStore::getAll);
            if (pre.isEmpty() && post.isEmpty()) {
                result.add(task);
                continue;
            }
            TaskInstanceEntity copy = copyTask(task);
            result.add(copy);
            copiedByInstance.computeIfAbsent(instId, ignored -> new ArrayList<>()).add(copy);
        }
        if (copiedByInstance.isEmpty()) {
            return source;
        }
        for (var entry : copiedByInstance.entrySet()) {
            Long instId = entry.getKey();
            List<TaskInstanceEntity> instTasks = entry.getValue();
            Map<Long, TaskInstanceEntity> byTaskId = new HashMap<>();
            for (TaskInstanceEntity t : instTasks) {
                if (t.getId() != null) {
                    byTaskId.put(t.getId(), t);
                }
            }
            List<ChangeSet> pre = safePre.getOrDefault(instId, List.of());
            List<ChangeSet> post = postByInstance.getOrDefault(instId, List.of());
            // 合并 pre 与 post：有 LSN 的按 LSN 升序去重，无 LSN 的按引用去重保序（兼容单测无 LSN 构造）
            TreeMap<Long, ChangeSet> orderedByLsn = new TreeMap<>();
            List<ChangeSet> nullLsnChanges = new ArrayList<>();
            Set<ChangeSet> seenNullLsn = Collections.newSetFromMap(new IdentityHashMap<>());
            Set<Long> postLsns = new HashSet<>();
            Set<ChangeSet> postRefs = Collections.newSetFromMap(new IdentityHashMap<>());
            for (ChangeSet cs : pre) {
                if (cs.getLsn() != null) {
                    orderedByLsn.putIfAbsent(cs.getLsn(), cs);
                } else if (seenNullLsn.add(cs)) {
                    nullLsnChanges.add(cs);
                }
            }
            for (ChangeSet cs : post) {
                postRefs.add(cs);
                if (cs.getLsn() != null) {
                    postLsns.add(cs.getLsn());
                    orderedByLsn.put(cs.getLsn(), cs);
                } else if (seenNullLsn.add(cs)) {
                    nullLsnChanges.add(cs);
                }
            }
            List<ChangeSet> mergedChanges = new ArrayList<>(orderedByLsn.size() + nullLsnChanges.size());
            mergedChanges.addAll(orderedByLsn.values());
            mergedChanges.addAll(nullLsnChanges);

            LocalDateTime now = null;
            for (ChangeSet cs : mergedChanges) {
                boolean stillInPost = postRefs.contains(cs) || (cs.getLsn() != null && postLsns.contains(cs.getLsn()));
                List<NewTask> newTasks = cs.getNewTasks();
                Set<Long> freshTaskIds;
                if (newTasks.isEmpty()) {
                    freshTaskIds = Set.of();
                } else {
                    freshTaskIds = HashSet.newHashSet(newTasks.size());
                    for (NewTask nt : newTasks) {
                        freshTaskIds.add(nt.id());
                        TaskInstanceEntity target = byTaskId.get(nt.id());
                        if (target != null) {
                            if (nt.delegatorId() != null) target.setDelegatorId(nt.delegatorId());
                            if (nt.delegationRuleId() != null) target.setDelegationRuleId(nt.delegationRuleId());
                            if (nt.delegationPeerTaskId() != null) target.setDelegationPeerTaskId(nt.delegationPeerTaskId());
                        }
                    }
                }
                for (var link : cs.getTaskPeerLinkChanges()) {
                    TaskInstanceEntity target = byTaskId.get(link.taskId());
                    if (target != null && link.peerTaskId() != null) {
                        target.setDelegationPeerTaskId(link.peerTaskId());
                    }
                }
                // 仅在目标版本不高于变更期望版本时前进，防止旧快照回滚已更新的数据库状态
                for (TaskStatusChange change : cs.getTaskChanges()) {
                    TaskInstanceEntity target = byTaskId.get(change.taskId());
                    if (target == null) {
                        continue;
                    }
                    Long currentVersion = target.getVersion();
                    if (currentVersion == null || currentVersion <= change.expectedVersion()) {
                        target.setStatus(change.newStatus());
                        target.setVersion(change.expectedVersion() + 1L);
                        if (change.newStatus() == 0) {
                            target.setFinishedAt(null);
                        } else {
                            if (now == null) {
                                now = LocalDateTime.now();
                            }
                            target.setFinishedAt(now);
                        }
                    }
                }
                // 节点进入非 PENDING 状态时，将同节点未终结且不在新任务中的待办作废
                for (NodeStatusChange nc : cs.getNodeStatusChanges()) {
                    if (nc.newStatus() == null || nc.newStatus().code == 0) {
                        continue;
                    }
                    Long targetNodeId = nc.nodeId() != null ? nc.nodeId() : cs.getNodeId();
                    if (targetNodeId == null) {
                        continue;
                    }
                    for (TaskInstanceEntity t : instTasks) {
                        if (Objects.equals(targetNodeId, t.getNodeId())
                                && Objects.equals(0, t.getStatus())
                                && !freshTaskIds.contains(t.getId())
                                && (stillInPost || t.getVersion() == null || t.getVersion() == 0L)) {
                            t.setStatus(4);
                            if (now == null) {
                                now = LocalDateTime.now();
                            }
                            t.setFinishedAt(now);
                        }
                    }
                }
                // 实例进入终态时，将未终结且不在新任务中的待办统一作废
                if (cs.getInstanceStatusChange() != null && cs.getInstanceStatusChange().newStatus() != null) {
                    String statusUpper = cs.getInstanceStatusChange().newStatus().toUpperCase(Locale.ROOT);
                    if (TERMINAL_INSTANCE_STATUSES.contains(statusUpper)) {
                        for (TaskInstanceEntity t : instTasks) {
                            if (Objects.equals(0, t.getStatus())
                                    && (stillInPost || t.getVersion() == null || t.getVersion() == 0L)) {
                                t.setStatus(4);
                                if (now == null) {
                                    now = LocalDateTime.now();
                                }
                                t.setFinishedAt(now);
                            }
                        }
                    }
                }
            }
        }
        return result;
    }

    /** 方法说明：复制任务实体，避免在内存覆盖待办状态时修改原对象（保留委托派发与配对元数据）。 */
    private static TaskInstanceEntity copyTask(TaskInstanceEntity src) {
        TaskInstanceEntity copy = new TaskInstanceEntity();
        copy.setId(src.getId());
        copy.setInstanceId(src.getInstanceId());
        copy.setProcessDefId(src.getProcessDefId());
        copy.setNodeId(src.getNodeId());
        copy.setAssigneeId(src.getAssigneeId());
        copy.setStatus(src.getStatus());
        copy.setVersion(src.getVersion());
        copy.setDelegatorId(src.getDelegatorId());
        copy.setDelegationRuleId(src.getDelegationRuleId());
        copy.setDelegationPeerTaskId(src.getDelegationPeerTaskId());
        copy.setCreatedAt(src.getCreatedAt());
        copy.setFinishedAt(src.getFinishedAt());
        return copy;
    }

    /** 方法说明：按任务 ID 在内存待办源或快照变更中查找尚未落库的待处理任务。 */
    private TaskInstanceEntity findPendingTaskById(Long taskId, Map<Long, List<ChangeSet>> prePending) {
        if (taskId == null) {
            return null;
        }
        // 优先从内存待办源定位任务，并尝试用未落库变更中的新任务补齐完整字段
        if (pendingTaskFeed != null && pendingChangeStore != null) {
            for (PendingTaskFeed.FeedTask item : pendingTaskFeed.entries()) {
                if (!Objects.equals(item.taskId(), taskId)) {
                    continue;
                }
                if (item.instanceId() > 0) {
                    for (ChangeSet cs : pendingChangeStore.getAll(item.instanceId())) {
                        for (NewTask nt : cs.getNewTasks()) {
                            if (Objects.equals(nt.id(), taskId)) {
                                return newTaskEntity(item.instanceId(), nt);
                            }
                        }
                    }
                }
                return PendingTaskFeed.toEntity(item);
            }
        }
        // 内存待办源未命中时回退到调用方预拍的在途变更快照
        if (prePending != null && !prePending.isEmpty()) {
            for (var entry : prePending.entrySet()) {
                Long instId = entry.getKey();
                for (ChangeSet cs : entry.getValue()) {
                    for (NewTask nt : cs.getNewTasks()) {
                        if (Objects.equals(nt.id(), taskId)) {
                            return newTaskEntity(instId, nt);
                        }
                    }
                }
            }
        }
        return null;
    }

    /** 方法说明：构造尚未刷入数据库的新任务临时视图，完整携带委托元数据，不写入数据库。 */
    private static TaskInstanceEntity newTaskEntity(Long instanceId, NewTask newTask) {
        TaskInstanceEntity entity = new TaskInstanceEntity();
        entity.setId(newTask.id());
        entity.setInstanceId(instanceId);
        entity.setNodeId(newTask.nodeId());
        entity.setAssigneeId(newTask.assigneeId());
        entity.setDelegatorId(newTask.delegatorId());
        entity.setDelegationRuleId(newTask.delegationRuleId());
        entity.setDelegationPeerTaskId(newTask.delegationPeerTaskId());
        entity.setStatus(0);
        entity.setVersion(0L);
        entity.setCreatedAt(LocalDateTime.now());
        return entity;
    }

    /** 方法说明：内存待办任务源增量读取（sinceId 开区间），零落库延迟供任务流消费。 */
    @GetMapping("/tasks/pending-feed")
    public ApiResponse<Map<String, Object>> pendingFeed(@RequestParam(required = false) Long sinceId,
                                                        @RequestParam(defaultValue = "5000") int limit) {
        if (pendingTaskFeed == null) {
            // 响应形状与正常路径保持一致（tasks/size），避免调用方按不同字段解析
            return ApiResponse.ok(Map.of("tasks", List.of(), "size", 0));
        }
        List<Map<String, Object>> items = new ArrayList<>();
        for (var entry : pendingTaskFeed.since(sinceId, Math.max(1, Math.min(limit, 50000)))) {
            items.add(Map.of("taskId", entry.getKey(), "instanceId", entry.getValue()));
        }
        return ApiResponse.ok(Map.of("tasks", items, "size", pendingTaskFeed.size()));
    }

    /** 方法说明：清空内存待办任务源（管理重置场景；正常业务流不调用）。 */
    @DeleteMapping("/tasks/pending-feed")
    public ApiResponse<Map<String, Object>> clearPendingFeed() {
        if (pendingTaskFeed != null) {
            pendingTaskFeed.clear();
        }
        return ApiResponse.ok(Map.of("cleared", true, "size", 0));
    }

    /**
     * 方法说明：按处理人/状态查询任务（我的待办/已办），支持键集游标翻页。
     *
     * <p>性能路径：① DB 基线用覆盖索引 (assignee_id, status, id) 反向扫描 + LIMIT 提前终止
     * （ORDER BY id DESC，Snowflake ID 时间单调等价"最新优先"）；② 内存 pending-feed 补差
     * 覆盖 WAL 未落库窗口；③ 节点 key 反解走实例级缓存，消除逐任务 N+1 查询
     * （历史实测：缓存前 1.5s → 缓存后毫秒级）。</p>
     *
     * @param beforeId 键集游标（上一页最后一条任务 ID），空表示第一页
     */
    /** 方法说明：按任务 ID 查询单条任务（兼容单参调用）。 */
    public ApiResponse<TaskView> getTask(Long taskId) {
        return getTask(taskId, null);
    }

    /** 方法说明：按任务 ID 查询单条任务，供控台任务详情与 URL 深链打开；携带 X-Operator-Id 时补充委托代办/锁定提示。 */
    @GetMapping("/tasks/{taskId}")
    public ApiResponse<TaskView> getTask(@PathVariable Long taskId,
                                         @RequestHeader(value = "X-Operator-Id", required = false) Long operatorId) {
        Map<Long, List<ChangeSet>> prePending = pendingChangeStore == null ? Map.of() : pendingChangeStore.snapshotAll();
        TaskInstanceEntity task = mapper.selectById(taskId);
        if (task == null) {
            task = findPendingTaskById(taskId, prePending);
        }
        if (task == null) {
            return ApiResponse.error("WF-1404", "task not found: " + taskId, false);
        }
        TaskInstanceEntity overlaid = overlayPendingStatuses(List.of(task), prePending).getFirst();
        warmNodeKeyCache(List.of(overlaid));
        TaskView view = toView(overlaid, nodeKeyFor(overlaid.getInstanceId(), overlaid.getNodeId()));
        if (overlaid.getDelegatorId() != null) {
            // 实际代理任务的身份来自任务快照，不依赖规则当前是否仍处于生效期。
            view = view.withDelegation(overlaid.getDelegatorId(), overlaid.getDelegationRuleId());
        }
        if (delegationResolver != null && operatorId != null && operatorId > 0L
                && Objects.equals(view.status(), 0) && view.assigneeId() != null) {
            String tenantId = TenantContext.currentOrLegacy();
            if (Objects.equals(operatorId, view.assigneeId())) {
                view = applyExclusiveLockIfAny(view, tenantId);
            } else {
                for (DelegationRule rule : delegationResolver.findActiveRulesForDelegate(tenantId, operatorId)) {
                    if (rule.principalUserId() == view.assigneeId()
                            && (rule.processDefinitionId() == null || Objects.equals(rule.processDefinitionId(), view.processDefId()))) {
                        view = view.withDelegation(view.assigneeId(), rule.id());
                        break;
                    }
                }
            }
        }
        return ApiResponse.ok(view);
    }

    /**
     * 方法说明：获取指定任务的操作上下文——驱动前端动态渲染：
     * - 退回至开始节点专属模式（仅允许重新提交与终止流程）
     * - 退回目标下拉列表（固定目标 / 历史已流转审批节点 + 开始节点，并按白名单过滤）
     * - 动态指派规则列表（触发时机、审批是否将完成节点、当前生效指派回显、网关出边分支选项）
     */
    @GetMapping("/tasks/{taskId}/action-context")
    public ApiResponse<TaskActionContextView> getTaskActionContext(@PathVariable Long taskId) {
        Map<Long, List<ChangeSet>> prePending = pendingChangeStore == null ? Map.of() : pendingChangeStore.snapshotAll();
        TaskInstanceEntity task = mapper.selectById(taskId);
        if (task == null) {
            task = findPendingTaskById(taskId, prePending);
        }
        if (task == null) {
            return ApiResponse.error("WF-1404", "task not found: " + taskId, false);
        }
        Long instanceId = task.getInstanceId();
        warmNodeKeyCache(List.of(task));
        String nodeDefKey = nodeKeyFor(instanceId, task.getNodeId());
        InstanceDefRef defRef = resolveInstanceDef(instanceId);
        CompiledDefinition compiledDef = (defRef != null && processDefinitionRegistry != null)
                ? processDefinitionRegistry.find(defRef.processDefId(), defRef.definitionVersion()).orElse(null)
                : null;
        DefinitionMeta meta = defRef == null ? null : resolveDefinitionMeta(defRef.processDefId());
        Map<String, String> nodeNames = meta == null ? Map.of() : meta.nodeNames();
        Map<String, Map<String, String>> gwConds = meta == null ? Map.of() : meta.gatewayBranchConditions();

        // 反解当前任务对应节点定义与类型，供退回策略与动态指派计算使用
        ExecutionGraphNode nodeDef = (compiledDef != null && nodeDefKey != null && compiledDef.graph() != null)
                ? compiledDef.graph().node(nodeDefKey).orElse(null)
                : null;
        String nodeType = nodeDef == null ? "APPROVAL" : nodeDef.nodeType().name();
        boolean isStartReturnTask = nodeDef != null && nodeDef.nodeType() == NodeType.START;

        // 退回至开始节点的任务需反查活跃退回路由，还原退回模式与来源节点
        long tokenId = resolveTokenIdForNode(instanceId, task.getNodeId(), nodeDefKey);
        String startReturnMode = null;
        String startReturnFromNodeKey = null;
        String startReturnFromNodeName = null;
        if (isStartReturnTask && runtimeOverrideLoader != null && tokenId > 0L) {
            List<ActiveReturnRoute> activeRoutes = runtimeOverrideLoader.loadActiveReturnRoutes(instanceId, tokenId);
            for (int i = activeRoutes.size() - 1; i >= 0; i--) {
                ActiveReturnRoute route = activeRoutes.get(i);
                if (nodeDefKey.equals(route.returnToNodeKey())) {
                    startReturnMode = route.returnMode().name();
                    startReturnFromNodeKey = route.returnFromNodeKey();
                    startReturnFromNodeName = nodeNames.getOrDefault(startReturnFromNodeKey, startReturnFromNodeKey);
                    break;
                }
            }
        }

        // 计算退回策略与可选目标：固定目标优先，否则从历史已流转节点中筛选审批/开始节点
        ReturnPolicyConfig policy = nodeDef == null ? ReturnPolicyConfig.defaultPolicy() : nodeDef.returnPolicy();
        String fixedKey = policy.fixedTargetNodeKey();
        ReturnPolicyView policyView = new ReturnPolicyView(
                policy.mode().name(),
                fixedKey,
                fixedKey == null ? null : nodeNames.getOrDefault(fixedKey, fixedKey),
                policy.assigneeMode().name());

        List<ReturnTargetOption> returnTargets = new ArrayList<>();
        if (!isStartReturnTask && compiledDef != null && compiledDef.graph() != null) {
            if (fixedKey != null) {
                ExecutionGraphNode fixedNode = compiledDef.graph().node(fixedKey).orElse(null);
                boolean fixedIsStart = fixedKey.equals(compiledDef.startNodeKey())
                        || (fixedNode != null && fixedNode.nodeType() == NodeType.START);
                returnTargets.add(new ReturnTargetOption(
                        fixedKey,
                        nodeNames.getOrDefault(fixedKey, fixedIsStart ? "开始" : fixedKey),
                        fixedNode == null ? (fixedIsStart ? "START" : "APPROVAL") : fixedNode.nodeType().name(),
                        fixedIsStart));
            } else {
                Set<String> visited = runtimeOverrideLoader != null
                        ? runtimeOverrideLoader.loadVisitedNodeKeys(instanceId, compiledDef)
                        : compiledDef.graph().nodes().keySet();
                Set<String> whitelist = policy.allowedTargetNodeKeys().isEmpty()
                        ? null : new HashSet<>(policy.allowedTargetNodeKeys());
                for (String key : visited) {
                    if (key == null || key.equals(nodeDefKey)) {
                        continue;
                    }
                    if (whitelist != null && !whitelist.contains(key)) {
                        continue;
                    }
                    ExecutionGraphNode candidate = compiledDef.graph().node(key).orElse(null);
                    if (candidate == null) {
                        continue;
                    }
                    if (candidate.nodeType() != NodeType.APPROVAL && candidate.nodeType() != NodeType.START) {
                        continue;
                    }
                    boolean isStart = candidate.nodeType() == NodeType.START || key.equals(compiledDef.startNodeKey());
                    returnTargets.add(new ReturnTargetOption(
                            key,
                            nodeNames.getOrDefault(key, isStart ? "开始" : key),
                            candidate.nodeType().name(),
                            isStart));
                }
            }
        }

        // 预判审批通过后是否完成节点，并读取当前生效的动态指派用于前端回显
        boolean willComplete = computeWillCompleteOnApprove(instanceId, task, nodeDef, compiledDef);
        Map<String, List<String>> latestDesignations = runtimeOverrideLoader == null
                ? Map.of() : runtimeOverrideLoader.loadLatestDesignations(instanceId);

        // 组装动态指派规则视图；网关分支规则附带可选目标出边及条件文本
        List<DesignationRuleView> designationRuleViews = new ArrayList<>();
        if (!isStartReturnTask && nodeDef != null && nodeDef.designations() != null) {
            for (DesignationRuleConfig rule : nodeDef.designations()) {
                String targetKey = rule.targetNodeKey();
                List<GatewayBranchOption> branches = new ArrayList<>();
                if (rule.type() == DesignationType.GATEWAY_BRANCH && compiledDef != null) {
                    Map<String, String> condByTarget = gwConds.getOrDefault(targetKey, Map.of());
                    for (Edge edge : RouteTableReader.outgoing(targetKey, compiledDef.routeTable())) {
                        String tKey = edge.targetNodeKey();
                        branches.add(new GatewayBranchOption(
                                tKey,
                                nodeNames.getOrDefault(tKey, tKey),
                                condByTarget.getOrDefault(tKey, "")));
                    }
                }
                // 前端弹窗只需要最终可选名单：手工候选与目标节点静态审批人合并后返回。
                java.util.LinkedHashSet<Long> candidates = new java.util.LinkedHashSet<>(rule.candidateAssigneeIds());
                if (rule.useTargetNodeAssignees() && compiledDef != null && compiledDef.graph() != null) {
                    compiledDef.graph().node(targetKey).ifPresent(target -> candidates.addAll(target.assigneeIds()));
                }
                designationRuleViews.add(new DesignationRuleView(
                        targetKey,
                        nodeNames.getOrDefault(targetKey, targetKey),
                        rule.type().name(),
                        rule.required(),
                        rule.multiple(),
                        List.copyOf(candidates),
                        rule.useTargetNodeAssignees(),
                        rule.useTargetNodeAssignees() || !rule.candidateAssigneeIds().isEmpty(),
                        branches,
                        latestDesignations.getOrDefault(targetKey, List.of())));
            }
        }

        String triggerMode = nodeDef == null ? "LAST_APPROVER_ONLY" : nodeDef.designationTriggerMode().name();
        return ApiResponse.ok(new TaskActionContextView(
                taskId,
                instanceId,
                nodeDefKey,
                nodeType,
                isStartReturnTask,
                startReturnMode,
                startReturnFromNodeKey,
                startReturnFromNodeName,
                policyView,
                returnTargets,
                triggerMode,
                willComplete,
                designationRuleViews));
    }

    /** 方法说明：根据节点 ID 与节点 Key 反查对应的执行令牌 ID，无法匹配或异常时返回 0。 */
    private long resolveTokenIdForNode(Long instanceId, Long nodeId, String nodeDefKey) {
        if (instanceId == null || nodeId == null || nodeDefKey == null || executionTokenRepository == null) {
            return 0L;
        }
        try {
            List<StoredExecutionToken> tokens = executionTokenRepository.findByInstanceId(instanceId);
            for (StoredExecutionToken stored : tokens) {
                if (stored.token() != null
                        && NodeIdCodec.nodeIdFor(stored.token().tokenId(), nodeDefKey) == nodeId) {
                    return stored.token().tokenId();
                }
            }
        } catch (Exception ignored) {
            // 降级返回 0
        }
        return 0L;
    }

    /** 方法说明：预判当前任务审批通过后是否会完成节点，供前端动态指派触发时机展示。 */
    private boolean computeWillCompleteOnApprove(Long instanceId,
                                                 TaskInstanceEntity task,
                                                 ExecutionGraphNode nodeDef,
                                                 CompiledDefinition compiledDef) {
        if (nodeDef == null || nodeDef.nodeType() != NodeType.APPROVAL) {
            return false;
        }
        if (planner == null || nodeStateContainerManager == null) {
            return true;
        }
        try {
            // 优先读取内存节点快照，缺失时从存储水合；无法获取时按会完成节点保守处理
            NodeState snapshot = nodeStateContainerManager.get(instanceId, task.getNodeId()).orElse(null);
            if (snapshot == null) {
                snapshot = nodeStateContainerManager.getOrHydrate(instanceId, task.getNodeId(), nodeDef.nodeDefKey());
            }
            if (snapshot == null || !snapshot.hasTask(task.getId())) {
                return true;
            }
            // 用当前任务构造一次合成审批命令，通过 Planner 判断是否产生 APPROVED 终态
            Command synthetic = new Command();
            synthetic.setAction(ActionType.APPROVE);
            synthetic.setTaskId(task.getId());
            synthetic.setInstanceId(instanceId);
            synthetic.setNodeId(task.getNodeId());
            synthetic.setOperatorId(task.getAssigneeId());
            List<PlannedAction> planned = planner.plan(snapshot, List.of(synthetic), nodeDef, compiledDef);
            return planned.stream().anyMatch(a ->
                    a.type() == PlannedActionType.TERMINATE_NODE && a.nodeStatus() == NodeStatus.APPROVED);
        } catch (Exception error) {
            // 预判失败时保守返回 true，避免误判影响前端提交入口
            log.debug("预判节点审批是否完成失败 taskId={} error={}", task.getId(), error.getMessage());
            return true;
        }
    }

    /** 兼容旧 5 参 Java 调用方：默认不按任务 ID 精确过滤。 */
    public ApiResponse<List<TaskView>> listByAssignee(Long assigneeId,
                                                      Integer status,
                                                      Long beforeId,
                                                      Long processDefId,
                                                      int limit) {
        return listByAssignee(assigneeId, status, beforeId, processDefId, null, limit);
    }

    /** 方法说明：按条件查询任务列表（兼容 6 参旧签名，默认不包含代理待办）。 */
    public ApiResponse<List<TaskView>> listByAssignee(Long assigneeId, Integer status, Long beforeId,
                                                      Long processDefId, Long taskId, int limit) {
        return listByAssignee(assigneeId, status, beforeId, processDefId, taskId, false, limit);
    }

    /** 方法说明：按处理人、状态、流程定义等条件查询任务列表，支持键集游标翻页、未落库变更叠加与单跳委托待办合并。 */
    @GetMapping("/tasks")
    public ApiResponse<List<TaskView>> listByAssignee(@RequestParam(required = false) Long assigneeId,
                                                      @RequestParam(required = false) Integer status,
                                                      @RequestParam(required = false) Long beforeId,
                                                      @RequestParam(required = false) Long processDefId,
                                                      @RequestParam(required = false) Long taskId,
                                                      @RequestParam(defaultValue = "false") boolean includeDelegated,
                                                      @RequestParam(defaultValue = "100") int limit) {
        int safeLimit = Math.max(1, Math.min(limit, 500));
        // 读库前先快照 PendingChangeStore：消除“SELECT 读到旧 status=0 → WriteBuffer 刷盘并 evict → overlay 读空”的 TOCTOU 窗口
        Map<Long, List<ChangeSet>> prePending = pendingChangeStore == null ? Map.of() : pendingChangeStore.snapshotAll();
        // 零号分支：按 taskId 精确检索单任务（优先 DB，未命中回查 WAL 未刷盘窗口）
        if (taskId != null) {
            TaskInstanceEntity found = mapper.selectById(taskId);
            if (found == null) {
                found = findPendingTaskById(taskId, prePending);
            }
            if (found == null) {
                return ApiResponse.ok(List.of());
            }
            TaskInstanceEntity overlaid = overlayPendingStatuses(List.of(found), prePending).getFirst();
            if (assigneeId != null && !Objects.equals(overlaid.getAssigneeId(), assigneeId)) {
                return ApiResponse.ok(List.of());
            }
            if (status != null && !Objects.equals(overlaid.getStatus(), status)) {
                return ApiResponse.ok(List.of());
            }
            warmNodeKeyCache(List.of(overlaid));
            if (processDefId != null) {
                Long actualDefId = overlaid.getProcessDefId();
                if (actualDefId == null && overlaid.getInstanceId() != null) {
                    InstanceDefRef defRef = resolveInstanceDef(overlaid.getInstanceId());
                    actualDefId = defRef == null ? null : defRef.processDefId();
                }
                if (!Objects.equals(actualDefId, processDefId)) {
                    return ApiResponse.ok(List.of());
                }
            }
            TaskView view = toView(overlaid, nodeKeyFor(overlaid.getInstanceId(), overlaid.getNodeId()));
            String singleTenantId = TenantContext.currentOrLegacy();
            if (overlaid.getDelegatorId() != null) {
                view = view.withDelegation(overlaid.getDelegatorId(), overlaid.getDelegationRuleId());
            } else if (delegationResolver != null && assigneeId != null && Objects.equals(overlaid.getStatus(), 0)
                    && overlaid.getAssigneeId() != null) {
                if (Objects.equals(assigneeId, overlaid.getAssigneeId())) {
                    view = applyExclusiveLockIfAny(view, singleTenantId);
                } else {
                    for (DelegationRule rule : delegationResolver.findActiveRulesForDelegate(singleTenantId, assigneeId)) {
                        if (rule.principalUserId() == overlaid.getAssigneeId()
                                && (rule.processDefinitionId() == null || Objects.equals(rule.processDefinitionId(), view.processDefId()))) {
                            view = view.withDelegation(overlaid.getAssigneeId(), rule.id());
                            break;
                        }
                    }
                }
            }
            return ApiResponse.ok(List.of(view));
        }
        // ① DB 基线：已落库任务（含历史），覆盖索引 + id 游标（beforeId）稳定翻页。
        // 按流程过滤走 process_instance JOIN；该路径不叠加 pending-feed（缺少实例级过滤依据），
        // 控台会提示 WAL 刷盘窗口内的任务可能在刷新后出现。
        List<TaskInstanceEntity> tasks = new ArrayList<>(processDefId != null
                ? mapper.selectByProcessDefId(processDefId, assigneeId, status, beforeId, safeLimit)
                : assigneeId != null
                ? mapper.selectByAssignee(assigneeId, status, beforeId, safeLimit)
                : mapper.selectAll(status, beforeId, safeLimit));
        // ② 内存后置窗口补差：合并 pending-task 源中"WAL 已确认但尚未落库"的新任务
        if (processDefId == null) {
            mergePendingFeed(tasks, assigneeId, status, beforeId, safeLimit);
        }
        // ② 叠加自身任务状态变更并按 status 过滤后再构建可见集合，
        //    确保已作废（VOIDED）的配对代理任务不会屏蔽仍为待办的原任务。
        tasks = new ArrayList<>(overlayPendingStatuses(tasks, prePending));
        if (status != null) {
            tasks.removeIf(task -> !Objects.equals(task.getStatus(), status));
        }
        // ③ 合并“我作为代理人”生效中委托规则对应的原审批人待办任务（仅在查待办/全部时启用）
        Map<Long, DelegationRule> delegatedRuleByTaskId = new HashMap<>();
        String tenantId = TenantContext.currentOrLegacy();
        if (includeDelegated && assigneeId != null && delegationResolver != null
                && (status == null || status == 0)) {
            List<DelegationRule> activeRules = delegationResolver.findActiveRulesForDelegate(tenantId, assigneeId);
            Map<Long, List<DelegationRule>> rulesByPrincipal = new LinkedHashMap<>();
            for (DelegationRule rule : activeRules) {
                rulesByPrincipal.computeIfAbsent(rule.principalUserId(), k -> new ArrayList<>()).add(rule);
            }
            java.util.Set<Long> seenIds = new java.util.HashSet<>();
            for (TaskInstanceEntity existing : tasks) {
                if (existing.getId() != null) {
                    seenIds.add(existing.getId());
                }
            }
            List<TaskInstanceEntity> delegatedAdditions = new ArrayList<>();
            for (Map.Entry<Long, List<DelegationRule>> entry : rulesByPrincipal.entrySet()) {
                long principalId = entry.getKey();
                List<DelegationRule> pRules = entry.getValue();
                List<TaskInstanceEntity> principalTasks = new ArrayList<>(processDefId != null
                        ? mapper.selectByProcessDefId(processDefId, principalId, 0, beforeId, safeLimit)
                        : mapper.selectByAssignee(principalId, 0, beforeId, safeLimit));
                if (processDefId == null) {
                    mergePendingFeed(principalTasks, principalId, 0, beforeId, safeLimit);
                }
                principalTasks = new ArrayList<>(overlayPendingStatuses(principalTasks, prePending));
                for (TaskInstanceEntity pt : principalTasks) {
                    if (pt == null || pt.getId() == null || !Objects.equals(pt.getStatus(), 0)
                            || seenIds.contains(pt.getId())) {
                        continue;
                    }
                    // 仅当对应的配对代理任务已实际出现在当前代理人可见待办集合中时才去重跳过；
                    // 避免对端已作废（如原审批人撤回）或归属其他旧规则代理人时漏掉有效待办。
                    if (pt.getDelegationPeerTaskId() != null && seenIds.contains(pt.getDelegationPeerTaskId())) {
                        continue;
                    }
                    Long ptDefId = pt.getProcessDefId();
                    if (ptDefId == null && pt.getInstanceId() != null) {
                        InstanceDefRef ref = resolveInstanceDef(pt.getInstanceId());
                        ptDefId = ref == null ? null : ref.processDefId();
                    }
                    DelegationRule matched = findMatchingDelegationRule(pRules, ptDefId);
                    if (matched != null) {
                        seenIds.add(pt.getId());
                        delegatedAdditions.add(pt);
                        delegatedRuleByTaskId.put(pt.getId(), matched);
                    }
                }
            }
            tasks.addAll(delegatedAdditions);
        }
        // 统一按 id 降序（Snowflake id 时间单调）：新任务优先输出
        List<TaskInstanceEntity> ordered = tasks.stream()
                .sorted(Comparator.comparing(TaskInstanceEntity::getId).reversed())
                .limit(safeLimit)
                .toList();
        // ④ 节点 key 反解：先批量预热本页涉及实例的映射（两条 IN 查询替代逐实例 N+1），
        //    未覆盖的实例再走单实例缓存回源
        warmNodeKeyCache(ordered);
        Map<Long, List<DelegationRule>> exclusiveCache = new HashMap<>();
        List<TaskView> views = new ArrayList<>(ordered.size());
        for (TaskInstanceEntity task : ordered) {
            TaskView view = toView(task, nodeKeyFor(task.getInstanceId(), task.getNodeId()));
            DelegationRule delRule = delegatedRuleByTaskId.get(task.getId());
            if (task.getDelegatorId() != null) {
                // 运行时已创建的代理任务以行元数据为准；规则停用后也要保留创建时审计归属。
                view = view.withDelegation(task.getDelegatorId(), task.getDelegationRuleId());
            } else if (delRule != null) {
                view = view.withDelegation(task.getAssigneeId(), delRule.id());
            } else if (delegationResolver != null && Objects.equals(task.getStatus(), 0) && task.getAssigneeId() != null) {
                List<DelegationRule> exRules = exclusiveCache.computeIfAbsent(
                        task.getAssigneeId(),
                        pid -> delegationResolver.findActiveExclusiveRulesForPrincipal(tenantId, pid));
                DelegationRule blocking = findMatchingDelegationRule(exRules, view.processDefId());
                if (blocking != null) {
                    view = view.withExclusiveLock(blocking.delegateUserId(), blocking.id());
                }
            }
            views.add(view);
        }
        return ApiResponse.ok(views);
    }

    /** 方法说明：从规则列表中查找首条匹配流程定义（或全局通配）的委托规则。 */
    private static DelegationRule findMatchingDelegationRule(List<DelegationRule> rules, Long processDefId) {
        for (DelegationRule rule : rules) {
            if (rule.processDefinitionId() == null || Objects.equals(rule.processDefinitionId(), processDefId)) {
                return rule;
            }
        }
        return null;
    }

    /** 方法说明：若任务原审批人被生效中的独占委托锁定，返回带锁定信息的视图。 */
    private TaskView applyExclusiveLockIfAny(TaskView view, String tenantId) {
        if (delegationResolver == null || view.assigneeId() == null) {
            return view;
        }
        for (DelegationRule rule : delegationResolver.findActiveExclusiveRulesForPrincipal(tenantId, view.assigneeId())) {
            if (rule.processDefinitionId() == null || Objects.equals(rule.processDefinitionId(), view.processDefId())) {
                return view.withExclusiveLock(rule.delegateUserId(), rule.id());
            }
        }
        return view;
    }

    /**
     * 方法说明：批量预热本页实例的"节点 ID → 节点 key"映射。
     *
     * <p>为什么需要批量：一页 100 条任务通常来自 100 个不同实例，逐实例回源需要
     * 200 次远程查询（实例 + Token）≈ 秒级；批量预热把冷缓存页面降为 2 条 IN 查询。</p>
     */
    private void warmNodeKeyCache(List<TaskInstanceEntity> tasks) {
        if (processDefinitionRegistry == null || tasks.isEmpty()
                || (workflowInstanceMapper == null && pendingChangeStore == null)) {
            return;
        }
        List<Long> missing = tasks.stream()
                .map(TaskInstanceEntity::getInstanceId)
                .filter(Objects::nonNull)
                .distinct()
                .filter(instanceId -> nodeKeyCache.getIfPresent(instanceId) == null)
                .toList();
        if (missing.isEmpty()) {
            return;
        }
        // 批量读取缺失实例与执行令牌，避免逐任务回源产生 N+1
        Map<Long, ProcessInstanceEntity> instances = workflowInstanceMapper == null
                ? Map.of()
                : workflowInstanceMapper.findInstancesByIds(missing).stream()
                .collect(Collectors.toMap(ProcessInstanceEntity::getId, instance -> instance));
        // 顺带填充"实例 → (processDefId, definitionVersion)"缓存，避免冷页逐实例回源产生 N+1
        instances.forEach((instanceId, instance) -> {
            if (instance.getProcessDefId() != null) {
                instanceDefCache.put(instanceId, new InstanceDefRef(
                        instance.getProcessDefId(),
                        instance.getProcessDefVersion() == null ? 0 : instance.getProcessDefVersion()));
            }
        });
        Map<Long, List<StoredExecutionToken>> executions = executionTokenRepository == null
                ? Map.of()
                : executionTokenRepository.findByInstanceIds(missing).stream()
                .collect(Collectors.groupingBy(StoredExecutionToken::instanceId));
        for (Long instanceId : missing) {
            ProcessInstanceEntity instance = instances.get(instanceId);
            InstanceDefRef ref = (instance != null && instance.getProcessDefId() != null)
                    ? new InstanceDefRef(
                            instance.getProcessDefId(),
                            instance.getProcessDefVersion() == null ? 0 : instance.getProcessDefVersion())
                    : resolveInstanceDef(instanceId);
            if (ref == null) {
                // 实例在 DB 与 pendingChangeStore 均暂不可见：本轮跳过且不负缓存
                continue;
            }
            Set<Long> tokenIds = new LinkedHashSet<>();
            executions.getOrDefault(instanceId, List.of())
                    .forEach(stored -> tokenIds.add(stored.token().tokenId()));
            tokenIds.addAll(collectPendingTokenIds(instanceId));
            Map<Long, String> mapping = nodeKeyMapFor(ref.processDefId(), ref.definitionVersion(), tokenIds);
            if (!mapping.isEmpty()) {
                nodeKeyCache.put(instanceId, mapping);
            }
        }
    }

    /** 收集尚未刷入 execution_token 表的在途 Token ID，覆盖异步窗口期节点名反解。 */
    private Set<Long> collectPendingTokenIds(Long instanceId) {
        if (instanceId == null || pendingChangeStore == null) {
            return Set.of();
        }
        Set<Long> tokenIds = new LinkedHashSet<>();
        for (var cs : pendingChangeStore.getAll(instanceId)) {
            if (cs.getInstanceStartChange() != null && cs.getInstanceStartChange().rootTokenId() > 0) {
                tokenIds.add(cs.getInstanceStartChange().rootTokenId());
            }
            cs.getTokenSnapshots().forEach(snap -> {
                if (snap != null) {
                    tokenIds.add(snap.tokenId());
                }
            });
        }
        return tokenIds;
    }

    /** 方法说明：构建"节点聚合 ID → 节点 key"映射（实例定义 + 该实例全部活跃/在途 Token 组合），
     * 供批量预热与单实例回源共用，避免两份推导逻辑漂移。 */
    private Map<Long, String> nodeKeyMapFor(long processDefId, int version, Collection<Long> tokenIds) {
        Map<Long, String> mapping = new HashMap<>();
        if (processDefinitionRegistry == null || tokenIds == null || tokenIds.isEmpty()) {
            return mapping;
        }
        CompiledDefinition definition = processDefinitionRegistry
                .find(processDefId, version)
                .orElse(null);
        if (definition == null) {
            return mapping;
        }
        Set<String> nodeKeys = definition.graph().nodes().keySet();
        for (Long tokenId : tokenIds) {
            if (tokenId == null) {
                continue;
            }
            for (String nodeKey : nodeKeys) {
                mapping.putIfAbsent(nodeIdFor(tokenId, nodeKey), nodeKey);
            }
        }
        return mapping;
    }

    /**
     * 方法说明：合并内存待办源补差——只补 DB 尚不存在的"未落库新任务"（以任务 ID 去重）。
     *
     * <p>为什么需要：WAL 确认到 DB 落库有 50-500ms 异步窗口，纯 DB 查询在此窗口内
     * 读不到刚发起的任务；内存源只承载未完成任务、登记于 WAL ACK 时（零落库延迟），
     * 按分配人精确过滤后合并为同一输出顺序，既补新鲜度又避免大表扫描。</p>
     */
    private void mergePendingFeed(List<TaskInstanceEntity> dbBaseline, Long assigneeId, Integer status,
                                  Long beforeId, int limit) {
        PendingTaskFeed feed = pendingTaskFeed;
        if (feed == null) {
            return;
        }
        Set<Long> known = new HashSet<>();
        for (TaskInstanceEntity task : dbBaseline) {
            known.add(task.getId());
        }
        boolean wantPending = status == null || status == 0;
        if (!wantPending) {
            return;
        }
        List<PendingTaskFeed.FeedTask> candidates = new ArrayList<>();
        for (PendingTaskFeed.FeedTask item : feed.entries()) {
            if (known.contains(item.taskId())) {
                continue;
            }
            // 键集游标同样作用于内存增量，保证翻页不重复/不漏
            if (beforeId != null && item.taskId() >= beforeId) {
                continue;
            }
            if (assigneeId != null && !Objects.equals(item.assigneeId(), assigneeId)) {
                continue;
            }
            candidates.add(item);
            if (candidates.size() > limit * 4) {
                break;
            }
        }
        if (candidates.isEmpty()) {
            return;
        }
        // 识别哪些候选确实存在于 PendingChangeStore 的未刷盘新任务中（按实例索引缓存避免重复扫描），并收集其完整实体
        Map<Long, TaskInstanceEntity> pendingEntities = new HashMap<>();
        List<Long> dbCheckIds = new ArrayList<>();
        Map<Long, Map<Long, NewTask>> pendingNewTasksByInstance = new HashMap<>();
        for (PendingTaskFeed.FeedTask item : candidates) {
            TaskInstanceEntity pendingEntity = null;
            if (pendingChangeStore != null && item.instanceId() > 0) {
                Map<Long, NewTask> taskMap = pendingNewTasksByInstance.computeIfAbsent(item.instanceId(), iid -> {
                    Map<Long, NewTask> indexed = new HashMap<>();
                    for (var cs : pendingChangeStore.getAll(iid)) {
                        for (NewTask newTask : cs.getNewTasks()) {
                            indexed.putIfAbsent(newTask.id(), newTask);
                        }
                    }
                    return indexed;
                });
                NewTask matched = taskMap.get(item.taskId());
                if (matched != null) {
                    pendingEntity = newTaskEntity(item.instanceId(), matched);
                }
            }
            if (pendingEntity != null) {
                pendingEntities.put(item.taskId(), pendingEntity);
            } else {
                dbCheckIds.add(item.taskId());
            }
        }
        // 双保险自愈：对不在 PendingChangeStore 中的候选，批量回查 DB 状态；
        // 若 DB 中已非 PENDING（如已被或签/比例签/终态作废并刷盘），跳过并立即从 PendingTaskFeed 摘除
        Set<Long> nonPendingInDb = new HashSet<>();
        if (!dbCheckIds.isEmpty() && mapper != null) {
            List<TaskInstanceEntity> dbRows = mapper.selectByIds(dbCheckIds);
            if (dbRows != null) {
                for (TaskInstanceEntity dbRow : dbRows) {
                    if (dbRow != null && dbRow.getId() != null && !Objects.equals(0, dbRow.getStatus())) {
                        nonPendingInDb.add(dbRow.getId());
                        feed.complete(dbRow.getId());
                        // 记录僵尸待办自愈摘除日志，便于排查刷盘窗口或节点终态残留问题
                        log.debug("PendingTaskFeed 自愈摘除已终态任务 taskId={} instanceId={} dbStatus={}",
                                dbRow.getId(), dbRow.getInstanceId(), dbRow.getStatus());
                    }
                }
            }
        }
        for (PendingTaskFeed.FeedTask item : candidates) {
            if (nonPendingInDb.contains(item.taskId())) {
                continue;
            }
            TaskInstanceEntity pendingEntity = pendingEntities.get(item.taskId());
            dbBaseline.add(pendingEntity != null ? pendingEntity : PendingTaskFeed.toEntity(item));
            if (dbBaseline.size() > limit * 4) {
                break;
            }
        }
    }

    /** 方法说明：取任务的节点定义键（实例级共享缓存；缓存命中但缺少新派生 Token 节点时触发一次重建）。
     * 空映射不写入缓存：实例/Token 可能仍在 WAL 异步落库窗口，负缓存会让
     * nodeDefKey/nodeName 在窗口后的正常查询中持续为空（实测 10 分钟 TTL 内全部为 null）。 */
    private String nodeKeyFor(Long instanceId, Long nodeId) {
        if (instanceId == null || nodeId == null || nodeId == 0L) {
            return null;
        }
        Map<Long, String> mapping = nodeKeyCache.getIfPresent(instanceId);
        if (mapping != null && mapping.containsKey(nodeId)) {
            return mapping.get(nodeId);
        }
        Map<Long, String> rebuilt = buildNodeKeyById(instanceId);
        if (!rebuilt.isEmpty()) {
            nodeKeyCache.put(instanceId, rebuilt);
        }
        return rebuilt.get(nodeId);
    }

    /** 方法说明：单实例回源：查实例定义 + DB 与在途全量 Token，构建"节点 ID → 节点 key"映射。 */
    private Map<Long, String> buildNodeKeyById(Long instanceId) {
        if (instanceId == null) {
            return Map.of();
        }
        InstanceDefRef ref = resolveInstanceDef(instanceId);
        if (ref == null) {
            return Map.of();
        }
        Set<Long> tokenIds = new LinkedHashSet<>();
        if (executionTokenRepository != null) {
            executionTokenRepository.findByInstanceId(instanceId)
                    .forEach(stored -> tokenIds.add(stored.token().tokenId()));
        }
        tokenIds.addAll(collectPendingTokenIds(instanceId));
        return nodeKeyMapFor(ref.processDefId(), ref.definitionVersion(), tokenIds);
    }

    /** 方法说明：与 Workflow Kernel 的 nodeIdFor 保持一致，用于节点 ID 反解。 */
    private static long nodeIdFor(long tokenId, String nodeKey) {
        return NodeIdCodec.nodeIdFor(tokenId, nodeKey);
    }

    /** 方法说明：转换持久化实体为稳定的 API 视图（附带设计图节点名称与流程定义元数据）。 */
    private TaskView toView(TaskInstanceEntity task, String nodeDefKey) {
        InstanceDefRef ref = resolveInstanceDef(task.getInstanceId());
        DefinitionMeta meta = ref != null ? resolveDefinitionMeta(ref.processDefId()) : null;
        String nodeName = (meta != null && nodeDefKey != null) ? meta.nodeNames().get(nodeDefKey) : null;
        Long processDefId = ref != null ? ref.processDefId() : null;
        String processDefKey = meta != null ? meta.keyName() : null;
        String processDefName = meta != null ? meta.name() : null;
        Integer definitionVersion = ref != null ? Integer.valueOf(ref.definitionVersion())
                : (meta != null ? Integer.valueOf(meta.version()) : null);
        return new TaskView(
                task.getId(),
                task.getInstanceId(),
                task.getNodeId(),
                nodeDefKey,
                nodeName,
                task.getAssigneeId(),
                task.getStatus(),
                task.getVersion(),
                task.getCreatedAt(),
                task.getFinishedAt(),
                processDefId,
                processDefKey,
                processDefName,
                definitionVersion);
    }

    /** 个人工作台待办汇总精确计数（不受列表 LIMIT 截断）。 */
    public record PersonalPendingSummary(int todoTotal, int todoUnread, int todoRead, int delegatedTodoCount) {
    }

    /** 方法说明：精确统计当前用户的待办总数、未读数、已读数与代理待办数（DB 索引精确 COUNT + WAL 增量修正 + 生效中虚拟委托补差，不受 500 条列表上限截断）。 */
    public PersonalPendingSummary countPersonalPendingSummary(
            long operatorId,
            String tenantId,
            com.workflow.persistence.mapper.TaskReadStateMapper taskReadStateMapper) {
        Map<Long, List<ChangeSet>> prePending = pendingChangeStore == null ? Map.of() : pendingChangeStore.snapshotAll();
        long total = mapper.countPendingByAssignee(operatorId);
        long delegated = mapper.countDelegatedPendingByAssignee(operatorId);
        long read = taskReadStateMapper == null ? 0L : taskReadStateMapper.countReadPendingByUser(tenantId, operatorId);

        // ① 叠加 PendingChangeStore 中尚未落库的本人任务增量（新建/审批/驳回/撤回/节点或实例终态作废）
        Set<Long> deltaAddedTaskIds = new HashSet<>();
        Set<Long> deltaRemovedTaskIds = new HashSet<>();
        if (pendingChangeStore != null) {
            Set<Long> candidateInstanceIds = new LinkedHashSet<>(prePending.keySet());
            Map<Long, List<ChangeSet>> postPending = pendingChangeStore.snapshotAll();
            candidateInstanceIds.addAll(postPending.keySet());
            for (Long instId : candidateInstanceIds) {
                List<ChangeSet> preList = prePending.getOrDefault(instId, List.of());
                List<ChangeSet> postList = postPending.getOrDefault(instId, List.of());
                // 跳过明确属于其他租户的新启实例，避免跨租户 WAL 污染
                boolean foreignTenant = false;
                for (ChangeSet cs : preList) {
                    var start = cs.getInstanceStartChange();
                    if (start != null && start.tenantId() != null && !Objects.equals(tenantId, start.tenantId())) {
                        foreignTenant = true;
                        break;
                    }
                }
                if (!foreignTenant) {
                    for (ChangeSet cs : postList) {
                        var start = cs.getInstanceStartChange();
                        if (start != null && start.tenantId() != null && !Objects.equals(tenantId, start.tenantId())) {
                            foreignTenant = true;
                            break;
                        }
                    }
                }
                if (foreignTenant) {
                    continue;
                }
                // 跳过不含任何任务/节点/终态变更的实例，避免无效回查 DB
                boolean touchesTaskState = false;
                for (ChangeSet cs : preList) {
                    if (!cs.getNewTasks().isEmpty() || !cs.getTaskChanges().isEmpty()
                            || !cs.getNodeStatusChanges().isEmpty() || cs.getInstanceStatusChange() != null) {
                        touchesTaskState = true;
                        break;
                    }
                }
                if (!touchesTaskState) {
                    for (ChangeSet cs : postList) {
                        if (!cs.getNewTasks().isEmpty() || !cs.getTaskChanges().isEmpty()
                                || !cs.getNodeStatusChanges().isEmpty() || cs.getInstanceStatusChange() != null) {
                            touchesTaskState = true;
                            break;
                        }
                    }
                }
                if (!touchesTaskState) {
                    continue;
                }
                Map<Long, TaskInstanceEntity> dbById = new LinkedHashMap<>();
                Map<Long, TaskInstanceEntity> dbPendingById = new HashMap<>();
                List<TaskInstanceEntity> dbInstTasks = mapper.selectByInstanceId(instId);
                if (dbInstTasks != null) {
                    for (TaskInstanceEntity t : dbInstTasks) {
                        if (t != null && t.getId() != null && Objects.equals(operatorId, t.getAssigneeId())) {
                            dbById.put(t.getId(), t);
                            if (Objects.equals(0, t.getStatus())) {
                                dbPendingById.put(t.getId(), t);
                            }
                        }
                    }
                }
                Map<Long, TaskInstanceEntity> mergedById = new LinkedHashMap<>(dbById);
                for (ChangeSet cs : preList) {
                    for (NewTask nt : cs.getNewTasks()) {
                        if (Objects.equals(operatorId, nt.assigneeId())) {
                            mergedById.computeIfAbsent(nt.id(), ignored -> newTaskEntity(instId, nt));
                        }
                    }
                }
                for (ChangeSet cs : postList) {
                    for (NewTask nt : cs.getNewTasks()) {
                        if (Objects.equals(operatorId, nt.assigneeId())) {
                            mergedById.computeIfAbsent(nt.id(), ignored -> newTaskEntity(instId, nt));
                        }
                    }
                }
                if (mergedById.isEmpty()) {
                    continue;
                }
                List<TaskInstanceEntity> overlaid = overlayPendingStatuses(
                        new ArrayList<>(mergedById.values()), prePending);
                for (TaskInstanceEntity t : overlaid) {
                    if (t == null || t.getId() == null) {
                        continue;
                    }
                    boolean wasDbPending = dbPendingById.containsKey(t.getId());
                    boolean nowPending = Objects.equals(0, t.getStatus());
                    if (!wasDbPending && nowPending) {
                        total++;
                        if (t.getDelegatorId() != null) {
                            delegated++;
                        }
                        deltaAddedTaskIds.add(t.getId());
                    } else if (wasDbPending && !nowPending) {
                        total--;
                        if (dbPendingById.get(t.getId()).getDelegatorId() != null) {
                            delegated--;
                        }
                        deltaRemovedTaskIds.add(t.getId());
                    }
                }
            }
        }
        if (taskReadStateMapper != null && (!deltaAddedTaskIds.isEmpty() || !deltaRemovedTaskIds.isEmpty())) {
            List<Long> checkIds = new ArrayList<>(deltaAddedTaskIds.size() + deltaRemovedTaskIds.size());
            checkIds.addAll(deltaAddedTaskIds);
            checkIds.addAll(deltaRemovedTaskIds);
            var readRows = taskReadStateMapper.selectReadStates(tenantId, operatorId, checkIds);
            if (readRows != null) {
                for (var row : readRows) {
                    if (row == null || row.taskId() == null) {
                        continue;
                    }
                    if (deltaAddedTaskIds.contains(row.taskId())) {
                        read++;
                    }
                    if (deltaRemovedTaskIds.contains(row.taskId())) {
                        read--;
                    }
                }
            }
        }

        // ② 虚拟委托补差：仅当当前用户作为代理人存在生效中的委托规则时，补充原审批人侧无活跃配对任务的待办
        if (delegationResolver != null) {
            List<DelegationRule> activeRules = delegationResolver.findActiveRulesForDelegate(tenantId, operatorId);
            if (!activeRules.isEmpty()) {
                Map<Long, List<DelegationRule>> rulesByPrincipal = new LinkedHashMap<>();
                for (DelegationRule rule : activeRules) {
                    rulesByPrincipal.computeIfAbsent(rule.principalUserId(), k -> new ArrayList<>()).add(rule);
                }
                List<Long> virtualDelegatedTaskIds = new ArrayList<>();
                Set<Long> peerCheckIds = new HashSet<>();
                List<TaskInstanceEntity> candidatePrincipalTasks = new ArrayList<>();
                for (Map.Entry<Long, List<DelegationRule>> entry : rulesByPrincipal.entrySet()) {
                    long principalId = entry.getKey();
                    List<TaskInstanceEntity> principalTasks = new ArrayList<>(
                            mapper.selectByAssignee(principalId, 0, null, 500));
                    mergePendingFeed(principalTasks, principalId, 0, null, 500);
                    principalTasks = new ArrayList<>(overlayPendingStatuses(principalTasks, prePending));
                    for (TaskInstanceEntity pt : principalTasks) {
                        if (pt == null || pt.getId() == null || !Objects.equals(pt.getStatus(), 0)) {
                            continue;
                        }
                        Long ptDefId = pt.getProcessDefId();
                        if (ptDefId == null && pt.getInstanceId() != null) {
                            InstanceDefRef ref = resolveInstanceDef(pt.getInstanceId());
                            ptDefId = ref == null ? null : ref.processDefId();
                        }
                        if (findMatchingDelegationRule(entry.getValue(), ptDefId) == null) {
                            continue;
                        }
                        candidatePrincipalTasks.add(pt);
                        if (pt.getDelegationPeerTaskId() != null) {
                            peerCheckIds.add(pt.getDelegationPeerTaskId());
                        }
                    }
                }
                Set<Long> activeOwnPeerIds = new HashSet<>();
                if (!peerCheckIds.isEmpty()) {
                    List<TaskInstanceEntity> peerRows = mapper.selectByIds(new ArrayList<>(peerCheckIds));
                    if (peerRows != null && !peerRows.isEmpty()) {
                        for (TaskInstanceEntity peer : overlayPendingStatuses(peerRows, prePending)) {
                            if (peer != null && peer.getId() != null
                                    && Objects.equals(operatorId, peer.getAssigneeId())
                                    && Objects.equals(0, peer.getStatus())) {
                                activeOwnPeerIds.add(peer.getId());
                            }
                        }
                    }
                    // 检查仅在 WAL 中尚未落库的配对任务
                    for (Long pid : peerCheckIds) {
                        if (!activeOwnPeerIds.contains(pid)) {
                            TaskInstanceEntity pendingPeer = findPendingTaskById(pid, prePending);
                            if (pendingPeer != null
                                    && Objects.equals(operatorId, pendingPeer.getAssigneeId())
                                    && Objects.equals(0, overlayPendingStatuses(List.of(pendingPeer), prePending).getFirst().getStatus())) {
                                activeOwnPeerIds.add(pid);
                            }
                        }
                    }
                }
                for (TaskInstanceEntity pt : candidatePrincipalTasks) {
                    if (pt.getDelegationPeerTaskId() != null && activeOwnPeerIds.contains(pt.getDelegationPeerTaskId())) {
                        continue;
                    }
                    virtualDelegatedTaskIds.add(pt.getId());
                }
                if (!virtualDelegatedTaskIds.isEmpty()) {
                    total += virtualDelegatedTaskIds.size();
                    delegated += virtualDelegatedTaskIds.size();
                    if (taskReadStateMapper != null) {
                        var vReadRows = taskReadStateMapper.selectReadStates(tenantId, operatorId, virtualDelegatedTaskIds);
                        if (vReadRows != null) {
                            read += vReadRows.size();
                        }
                    }
                }
            }
        }

        int safeTotal = (int) Math.max(0L, total);
        int safeRead = (int) Math.max(0L, Math.min(safeTotal, read));
        int safeUnread = Math.max(0, safeTotal - safeRead);
        int safeDelegated = (int) Math.max(0L, Math.min(safeTotal, delegated));
        return new PersonalPendingSummary(safeTotal, safeUnread, safeRead, safeDelegated);
    }

    /** 方法说明：供用户端个人工作台复用同一套 WAL 覆盖 + PendingTaskFeed + 单跳委托合并管线查询当前用户待办。 */
    public List<TaskView> queryPersonalPendingTasks(long operatorId, Long processDefId, Long beforeId, int limit) {
        ApiResponse<List<TaskView>> resp = listByAssignee(operatorId, 0, beforeId, processDefId, null, true, limit);
        return resp != null && resp.data() != null ? resp.data() : List.of();
    }

    /** 方法说明：供用户端个人工作台查询当前用户已办任务（含虚拟委托代办完成的任务，叠加 WAL 撤回状态回退）。 */
    public List<TaskView> queryPersonalDoneTasks(long operatorId,
                                                 Long processDefId,
                                                 Long beforeId,
                                                 int limit,
                                                 com.workflow.persistence.mapper.AuditLogMapper auditLogMapper) {
        int safeLimit = Math.max(1, Math.min(limit, 500));
        Map<Long, List<ChangeSet>> prePending = pendingChangeStore == null ? Map.of() : pendingChangeStore.snapshotAll();
        Map<Long, TaskInstanceEntity> candidates = new LinkedHashMap<>();
        // ① DB 基线：直接分配给当前用户且状态为已处理的任务（1=通过,2=驳回,3=转办,5=超时处理）
        List<TaskInstanceEntity> owned = mapper.selectHandledByAssignee(operatorId, processDefId, beforeId, safeLimit);
        if (owned != null) {
            for (TaskInstanceEntity t : owned) {
                if (t != null && t.getId() != null) {
                    candidates.put(t.getId(), t);
                }
            }
        }
        // ② 虚拟委托场景：任务 assignee 仍为原审批人，但 audit_log 记录了当前用户为实际操作人
        if (auditLogMapper != null) {
            List<Long> actedIds = auditLogMapper.findHandledTaskIdsByOperator(
                    TenantContext.currentOrLegacy(), operatorId, beforeId, safeLimit);
            List<Long> missingIds = new ArrayList<>();
            if (actedIds != null) {
                for (Long id : actedIds) {
                    if (id != null && !candidates.containsKey(id)) {
                        missingIds.add(id);
                    }
                }
            }
            if (!missingIds.isEmpty()) {
                List<TaskInstanceEntity> actedTasks = mapper.selectByIds(missingIds);
                if (actedTasks != null) {
                    for (TaskInstanceEntity t : actedTasks) {
                        if (t != null && t.getId() != null) {
                            candidates.putIfAbsent(t.getId(), t);
                        }
                    }
                }
            }
        }
        // ③ WAL 未落库窗口：刚被当前用户审批/驳回/转办但尚未刷盘的任务，可能 DB 里仍为 0 或还不存在
        if (!prePending.isEmpty()) {
            Set<Long> fetchFromDb = new HashSet<>();
            for (var entry : prePending.entrySet()) {
                Long instId = entry.getKey();
                for (ChangeSet cs : entry.getValue()) {
                    for (NewTask nt : cs.getNewTasks()) {
                        if (Objects.equals(nt.assigneeId(), operatorId)) {
                            candidates.putIfAbsent(nt.id(), newTaskEntity(instId, nt));
                        }
                    }
                    for (var audit : cs.getAuditEntries()) {
                        if (Objects.equals(audit.operatorId(), operatorId) && audit.taskId() != null
                                && !candidates.containsKey(audit.taskId())) {
                            fetchFromDb.add(audit.taskId());
                        }
                    }
                }
            }
            if (!fetchFromDb.isEmpty()) {
                List<TaskInstanceEntity> dbFetched = mapper.selectByIds(new ArrayList<>(fetchFromDb));
                if (dbFetched != null) {
                    for (TaskInstanceEntity t : dbFetched) {
                        if (t != null && t.getId() != null) {
                            candidates.putIfAbsent(t.getId(), t);
                        }
                    }
                }
            }
        }
        if (candidates.isEmpty()) {
            return List.of();
        }
        // ④ 叠加 pre/post WAL 状态变更：撤回后状态回到 0 的任务会立即从已办中移除
        List<TaskInstanceEntity> overlaid = overlayPendingStatuses(new ArrayList<>(candidates.values()), prePending);
        List<TaskInstanceEntity> filtered = new ArrayList<>();
        for (TaskInstanceEntity t : overlaid) {
            int st = t.getStatus() == null ? -1 : t.getStatus();
            if (st != 1 && st != 2 && st != 3 && st != 5) {
                continue;
            }
            if (beforeId != null && t.getId() != null && t.getId() >= beforeId) {
                continue;
            }
            if (processDefId != null) {
                Long defId = t.getProcessDefId();
                if (defId == null && t.getInstanceId() != null) {
                    InstanceDefRef ref = resolveInstanceDef(t.getInstanceId());
                    defId = ref == null ? null : ref.processDefId();
                }
                if (!Objects.equals(defId, processDefId)) {
                    continue;
                }
            }
            filtered.add(t);
        }
        List<TaskInstanceEntity> ordered = filtered.stream()
                .sorted(Comparator.comparing(TaskInstanceEntity::getId).reversed())
                .limit(safeLimit)
                .toList();
        warmNodeKeyCache(ordered);
        List<TaskView> views = new ArrayList<>(ordered.size());
        for (TaskInstanceEntity t : ordered) {
            TaskView view = toView(t, nodeKeyFor(t.getInstanceId(), t.getNodeId()));
            if (t.getDelegatorId() != null) {
                view = view.withDelegation(t.getDelegatorId(), t.getDelegationRuleId());
            } else if (t.getAssigneeId() != null && !Objects.equals(t.getAssigneeId(), operatorId)) {
                view = view.withDelegation(t.getAssigneeId(), t.getDelegationRuleId());
            }
            views.add(view);
        }
        return views;
    }

    /** 方法说明：供内部控制器复用实例定义元数据缓存解析流程名、版本与节点名表。 */
    public Map<String, String> resolveNodeNames(long processDefId) {
        DefinitionMeta meta = resolveDefinitionMeta(processDefId);
        return meta == null ? Map.of() : meta.nodeNames();
    }

    /** 方法说明：供内部控制器复用定义缓存读取流程定义 Key/名称。 */
    public String resolveProcessDefName(long processDefId) {
        DefinitionMeta meta = resolveDefinitionMeta(processDefId);
        return meta == null ? null : meta.name();
    }

    /** 方法说明：供内部控制器复用定义缓存读取流程定义 Key。 */
    public String resolveProcessDefKey(long processDefId) {
        DefinitionMeta meta = resolveDefinitionMeta(processDefId);
        return meta == null ? null : meta.keyName();
    }

    /** 方法说明：流程定义升级后失效指定实例的定义引用与节点 key 映射缓存。 */
    public void invalidateInstanceDefinitionCache(Long instanceId) {
        if (instanceId == null) {
            return;
        }
        instanceDefCache.invalidate(instanceId);
        nodeKeyCache.invalidate(instanceId);
    }

    /** 方法说明：校验任务是否存在且在当前租户下属于该用户（本人/有效单跳代理人/历史处理人）。 */
    public TaskView findAccessibleTaskForUser(long taskId, long operatorId) {
        ApiResponse<TaskView> resp = getTask(taskId, operatorId);
        if (resp == null || !resp.success() || resp.data() == null) {
            return null;
        }
        return resp.data();
    }

    /** 方法说明：解析实例所属流程定义引用（优先叠加未落库重绑定变更，再走缓存与 DB 基线）。 */
    private InstanceDefRef resolveInstanceDef(Long instanceId) {
        if (instanceId == null) {
            return null;
        }
        if (pendingChangeStore != null) {
            InstanceDefRef pendingRebind = pendingChangeStore.getAll(instanceId).reversed().stream()
                    .map(com.workflow.changeset.ChangeSet::getDefinitionRebindChange)
                    .filter(Objects::nonNull)
                    .filter(r -> r.newProcessDefId() != null)
                    .map(r -> new InstanceDefRef(r.newProcessDefId(), r.newVersion()))
                    .findFirst()
                    .orElse(null);
            if (pendingRebind != null) {
                return pendingRebind;
            }
        }
        InstanceDefRef cached = instanceDefCache.getIfPresent(instanceId);
        if (cached != null) {
            return cached;
        }
        // 缓存未命中时依次回源流程实例表与未落库启动变更，解析成功才写缓存
        InstanceDefRef resolved = null;
        if (workflowInstanceMapper != null) {
            resolved = workflowInstanceMapper.findInstanceById(instanceId)
                    .filter(instance -> instance.getProcessDefId() != null)
                    .map(instance -> new InstanceDefRef(
                            instance.getProcessDefId(),
                            instance.getProcessDefVersion() == null ? 0 : instance.getProcessDefVersion()))
                    .orElse(null);
        }
        if (resolved == null && pendingChangeStore != null) {
            resolved = pendingChangeStore.getAll(instanceId).stream()
                    .map(com.workflow.changeset.ChangeSet::getInstanceStartChange)
                    .filter(Objects::nonNull)
                    .map(start -> new InstanceDefRef(start.processDefId(), start.definitionVersion()))
                    .findFirst()
                    .orElse(null);
        }
        if (resolved != null) {
            instanceDefCache.put(instanceId, resolved);
        }
        return resolved;
    }

    /** 方法说明：按 processDefId 加载并缓存流程定义元数据（Key/名称/版本/节点展示名表）。 */
    private DefinitionMeta resolveDefinitionMeta(long processDefId) {
        if (definitionRepository == null) {
            return null;
        }
        DefinitionMeta cached = definitionMetaCache.getIfPresent(processDefId);
        if (cached != null) {
            return cached;
        }
        DefinitionMeta loaded = loadDefinitionMeta(processDefId);
        if (loaded != null) {
            definitionMetaCache.put(processDefId, loaded);
        }
        return loaded;
    }

    /** 方法说明：回读定义仓库并一次性提取 Key、名称、版本与节点名称表，避免重复反序列化 JSON。 */
    private DefinitionMeta loadDefinitionMeta(long processDefId) {
        try {
            return definitionRepository.findById(processDefId)
                    .map(entity -> {
                        Map<String, String> names = new HashMap<>();
                        Map<String, Map<String, String>> gwConds = new HashMap<>();
                        // 回读定义 JSON 提取节点名称与网关出边条件，解析失败时保留已读取部分
                        if (objectMapper != null && entity.getDefinitionJson() != null) {
                            try {
                                var root = objectMapper.readTree(entity.getDefinitionJson());
                                root.path("nodes").forEach(node -> {
                                    String key = node.path("key").asString(null);
                                    String name = node.path("name").asString(null);
                                    if (key != null && name != null && !name.isBlank()) {
                                        names.put(key, name);
                                    }
                                    if (key != null && node.has("edges") && node.path("edges").isArray()) {
                                        Map<String, String> conds = new HashMap<>();
                                        node.path("edges").forEach(edge -> {
                                            String target = edge.path("target").asString(null);
                                            String cond = edge.path("condition").asString(null);
                                            if (target != null && cond != null && !cond.isBlank()) {
                                                conds.put(target, cond);
                                            }
                                        });
                                        if (!conds.isEmpty()) {
                                            gwConds.put(key, Map.copyOf(conds));
                                        }
                                    }
                                });
                            } catch (Exception parseError) {
                                log.warn("解析定义节点名称失败 defId={} error={}", processDefId, parseError.getMessage());
                            }
                        }
                        return new DefinitionMeta(
                                processDefId,
                                entity.getKeyName(),
                                entity.getName(),
                                entity.getVersion(),
                                Map.copyOf(names),
                                Map.copyOf(gwConds));
                    })
                    .orElse(null);
        } catch (RuntimeException error) {
            log.warn("读取定义元数据失败 defId={} error={}", processDefId, error.getMessage());
            return null;
        }
    }
}
