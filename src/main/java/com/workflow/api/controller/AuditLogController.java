/** 模块说明：流程实例审计与审批操作记录查询端点，叠加未落库缓冲并支持子流程聚合与节点/处理人反解。 */
package com.workflow.api.controller;

import tools.jackson.databind.ObjectMapper;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.workflow.api.dto.ApiResponse;
import com.workflow.api.dto.AuditLogView;
import com.workflow.changeset.AuditEntry;
import com.workflow.changeset.ChangeSet;
import com.workflow.changeset.NewTask;
import com.workflow.common.AuditIdCodec;
import com.workflow.common.InstanceStatusCodec;
import com.workflow.common.NodeIdCodec;
import com.workflow.definition.model.CompiledDefinition;
import com.workflow.definition.registry.ProcessDefinitionRegistry;
import com.workflow.definition.repository.ProcessDefinitionRepository;
import com.workflow.persistence.entity.AuditLogEntity;
import com.workflow.persistence.entity.ProcessInstanceEntity;
import com.workflow.persistence.entity.TaskInstanceEntity;
import com.workflow.persistence.mapper.AuditLogMapper;
import com.workflow.persistence.mapper.SubProcessRelationMapper;
import com.workflow.persistence.mapper.TaskInstanceMapper;
import com.workflow.persistence.mapper.WorkflowInstanceMapper;
import com.workflow.runtime.cache.PendingChangeStore;
import com.workflow.runtime.token.ExecutionTokenRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.ArrayDeque;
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

/** 审计日志查询接口：合并 DB 基线与 PendingChangeStore 未刷盘记录，并反解节点名与处理人。 */
@RestController
@RequestMapping("/api/v1")
public class AuditLogController {
    private static final Logger log = LoggerFactory.getLogger(AuditLogController.class);
    private static final int MAX_DESCENDANT_INSTANCES = 100;

    private final AuditLogMapper auditLogMapper;
    private PendingChangeStore pendingChangeStore;
    private SubProcessRelationMapper subProcessRelationMapper;
    private TaskInstanceMapper taskInstanceMapper;
    private WorkflowInstanceMapper workflowInstanceMapper;
    private ExecutionTokenRepository executionTokenRepository;
    private ProcessDefinitionRegistry processDefinitionRegistry;
    private ProcessDefinitionRepository definitionRepository;
    private ObjectMapper objectMapper;

    private final Cache<Long, InstanceDefRef> instanceDefCache = Caffeine.newBuilder()
            .maximumSize(100_000).expireAfterWrite(Duration.ofMinutes(30)).build();
    private final Cache<Long, DefinitionMeta> definitionMetaCache = Caffeine.newBuilder()
            .maximumSize(10_000).expireAfterWrite(Duration.ofMinutes(30)).build();

    /** 方法说明：审计日志回源使用的实例定义引用（流程定义 ID 与版本）。 */
    private record InstanceDefRef(long processDefId, int definitionVersion) {
    }

    /** 方法说明：审计日志节点名称解析所需的流程定义元数据（开始节点与节点名称表）。 */
    private record DefinitionMeta(long processDefId, String startNodeKey, Map<String, String> nodeNames) {
    }

    /** 方法说明：注入审计日志 Mapper（兼容轻量构造）。 */
    @Autowired
    public AuditLogController(AuditLogMapper auditLogMapper) {
        this.auditLogMapper = auditLogMapper;
    }

    /** 方法说明：注入运行中待落库变更存储（可选，用于叠加未刷盘审计记录）。 */
    @Autowired(required = false)
    public void setPendingChangeStore(PendingChangeStore pendingChangeStore) {
        this.pendingChangeStore = pendingChangeStore;
    }

    /** 方法说明：注入子流程关系 Mapper（可选，用于聚合后代实例审计日志）。 */
    @Autowired(required = false)
    public void setSubProcessRelationMapper(SubProcessRelationMapper subProcessRelationMapper) {
        this.subProcessRelationMapper = subProcessRelationMapper;
    }

    /** 方法说明：注入任务实例 Mapper（可选，用于反解审计记录处理人）。 */
    @Autowired(required = false)
    public void setTaskInstanceMapper(TaskInstanceMapper taskInstanceMapper) {
        this.taskInstanceMapper = taskInstanceMapper;
    }

    /** 方法说明：注入流程实例 Mapper（可选，用于补齐生命周期起止节点）。 */
    @Autowired(required = false)
    public void setWorkflowInstanceMapper(WorkflowInstanceMapper workflowInstanceMapper) {
        this.workflowInstanceMapper = workflowInstanceMapper;
    }

    /** 方法说明：注入执行令牌仓库（可选，用于反解节点 Key）。 */
    @Autowired(required = false)
    public void setExecutionTokenRepository(ExecutionTokenRepository executionTokenRepository) {
        this.executionTokenRepository = executionTokenRepository;
    }

    /** 方法说明：注入流程定义注册中心（可选，用于读取已编译节点信息）。 */
    @Autowired(required = false)
    public void setProcessDefinitionRegistry(ProcessDefinitionRegistry processDefinitionRegistry) {
        this.processDefinitionRegistry = processDefinitionRegistry;
    }

    /** 方法说明：注入流程定义仓库（可选，用于读取节点名称等元数据）。 */
    @Autowired(required = false)
    public void setDefinitionRepository(ProcessDefinitionRepository definitionRepository) {
        this.definitionRepository = definitionRepository;
    }

    /** 方法说明：注入 JSON 序列化器（可选，用于解析定义元数据）。 */
    @Autowired(required = false)
    public void setObjectMapper(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
    }

    /** 方法说明：按实例查询审计/审批记录（兼容三参重载，默认时间倒序）。 */
    public ApiResponse<List<AuditLogView>> list(Long instanceId, boolean includeSubProcess, int limit) {
        return list(instanceId, includeSubProcess, limit, "desc");
    }

    /** 方法说明：按实例查询审计/审批记录，支持叠加未刷盘变更、起止生命周期节点与可选聚合后代子流程（默认 200 条，最大 500 条）。 */
    @GetMapping("/instances/{instanceId}/audit-logs")
    public ApiResponse<List<AuditLogView>> list(@PathVariable Long instanceId,
                                                @RequestParam(defaultValue = "false") boolean includeSubProcess,
                                                @RequestParam(defaultValue = "200") int limit,
                                                @RequestParam(defaultValue = "desc") String order) {
        int safeLimit = Math.max(1, Math.min(limit, 500));
        // includeSubProcess 时聚合后代子流程实例，最多收集 100 个
        List<Long> targetInstanceIds = new ArrayList<>();
        targetInstanceIds.add(instanceId);
        if (includeSubProcess && (subProcessRelationMapper != null || pendingChangeStore != null)) {
            targetInstanceIds.addAll(collectDescendantInstanceIds(instanceId));
        }

        // 读取 DB 基线并按确定性 ID 建立索引，供后续合并去重
        List<AuditLogEntity> dbRows = targetInstanceIds.size() == 1
                ? auditLogMapper.findByInstanceId(instanceId, safeLimit)
                : auditLogMapper.findByInstanceIds(targetInstanceIds, safeLimit);
        Map<Long, AuditLogEntity> mergedById = new LinkedHashMap<>();
        if (dbRows != null) {
            for (AuditLogEntity row : dbRows) {
                if (row != null && row.getId() != null) {
                    mergedById.put(row.getId(), row);
                }
            }
        }
        // 叠加未刷盘审计与生命周期节点后，再统一排序并截断到请求条数
        overlayPendingAudits(targetInstanceIds, mergedById);
        Set<Long> dbCheckedInstances = appendLifecycleMilestones(targetInstanceIds, mergedById);

        boolean ascending = "asc".equalsIgnoreCase(order);
        Comparator<AuditLogEntity> auditOrder = ascending
                ? Comparator.comparing(AuditLogEntity::getCreatedAt, Comparator.nullsLast(Comparator.naturalOrder()))
                        .thenComparing(AuditLogEntity::getId, Comparator.nullsLast(Comparator.naturalOrder()))
                : Comparator.comparing(AuditLogEntity::getCreatedAt, Comparator.nullsLast(Comparator.reverseOrder()))
                        .thenComparing(AuditLogEntity::getId, Comparator.nullsLast(Comparator.reverseOrder()));
        List<AuditLogEntity> topRows = mergedById.values().stream()
                .sorted(auditOrder)
                .limit(safeLimit)
                .toList();
        return ApiResponse.ok(enrichAuditViews(topRows, dbCheckedInstances));
    }

    /** 方法说明：将内存中未落库的审计条目按确定性 ID 合并进查询结果，避免重复展示。 */
    private void overlayPendingAudits(List<Long> targetInstanceIds, Map<Long, AuditLogEntity> mergedById) {
        if (pendingChangeStore == null) {
            return;
        }
        for (Long instId : targetInstanceIds) {
            for (ChangeSet cs : pendingChangeStore.getAll(instId)) {
                List<AuditEntry> entries = cs.getAuditEntries();
                if (entries.isEmpty()) {
                    continue;
                }
                long ownerId = cs.getInstanceId() != null ? cs.getInstanceId() : instId;
                // 优先取 ChangeSet 业务时间，缺失时回退当前时间
                LocalDateTime fallbackTime = resolveChangeSetTime(cs);
                // 用确定性审计 ID 与已落库记录去重，同 ID 时保留 DB 记录
                for (int i = 0; i < entries.size(); i++) {
                    AuditEntry entry = entries.get(i);
                    long auditId = AuditIdCodec.deterministicId(
                            cs.getLsn(), ownerId,
                            entry.nodeId(), entry.taskId(),
                            entry.action(), entry.operatorId(), i);
                    mergedById.computeIfAbsent(auditId, id -> {
                        AuditLogEntity entity = new AuditLogEntity();
                        entity.setId(id);
                        entity.setInstanceId(ownerId);
                        entity.setNodeId(entry.nodeId());
                        entity.setTaskId(entry.taskId());
                        entity.setOperatorId(entry.operatorId() == null ? 0L : entry.operatorId());
                        entity.setAction(entry.action());
                        entity.setOpinion(entry.opinion());
                        entity.setEffective(entry.effective());
                        entity.setTraceId(cs.getTraceId() == null ? "" : cs.getTraceId());
                        entity.setDelegatorId(entry.delegatorId());
                        entity.setDelegationRuleId(entry.delegationRuleId());
                        entity.setCreatedAt(fallbackTime);
                        return entity;
                    });
                }
            }
        }
    }

    private static final Set<String> TERMINAL_INSTANCE_STATUSES = Set.of(
            "COMPLETED", "REJECTED", "CANCELED", "TERMINATED");

    /** 方法说明：为实例补齐 START/终态结束节点，并结合未落库状态变更计算最终状态，返回已核对 DB 的实例集合。 */
    private Set<Long> appendLifecycleMilestones(List<Long> targetInstanceIds, Map<Long, AuditLogEntity> mergedById) {
        if (workflowInstanceMapper == null || targetInstanceIds.isEmpty()) {
            return Set.of();
        }
        List<Long> validIds = targetInstanceIds.stream().filter(Objects::nonNull).distinct().toList();
        if (validIds.isEmpty()) {
            return Set.of();
        }
        // 批量读取实例行，并顺带刷新实例到流程定义引用的缓存
        Map<Long, ProcessInstanceEntity> instancesById = new HashMap<>();
        List<ProcessInstanceEntity> loadedInstances = workflowInstanceMapper.findInstancesByIds(validIds);
        if (loadedInstances != null) {
            for (ProcessInstanceEntity inst : loadedInstances) {
                if (inst == null || inst.getId() == null) {
                    continue;
                }
                instancesById.put(inst.getId(), inst);
                if (inst.getProcessDefId() != null) {
                    instanceDefCache.put(inst.getId(), new InstanceDefRef(
                            inst.getProcessDefId(),
                            inst.getProcessDefVersion() == null ? 0 : inst.getProcessDefVersion()));
                }
            }
        }
        // 已有 START 审计记录的实例无需补造开始节点
        Set<Long> instancesWithStart = new HashSet<>();
        for (AuditLogEntity entity : mergedById.values()) {
            if (entity != null && entity.getInstanceId() != null && "START".equals(entity.getAction())) {
                instancesWithStart.add(entity.getInstanceId());
            }
        }
        for (Long instId : validIds) {
            ProcessInstanceEntity inst = instancesById.get(instId);
            if (inst == null) {
                continue;
            }
            // 缺失开始记录的实例按启动时间与发起人补造 START 里程碑
            if (!instancesWithStart.contains(instId) && inst.getStartedAt() != null) {
                long op = inst.getStartedBy() == null ? 0L : inst.getStartedBy();
                long startId = AuditIdCodec.deterministicId(0L, instId, 0L, null, "START", op, 0);
                mergedById.computeIfAbsent(startId, id -> {
                    AuditLogEntity start = new AuditLogEntity();
                    start.setId(id);
                    start.setInstanceId(instId);
                    start.setNodeId(0L);
                    start.setOperatorId(op);
                    start.setAction("START");
                    start.setOpinion("发起流程");
                    start.setEffective(true);
                    start.setTraceId("");
                    start.setCreatedAt(inst.getStartedAt());
                    return start;
                });
            }

            // 未落库的实例状态变更优先于 DB 状态，用于即时展示终态结束节点
            String effectiveStatus = inst.getStatus() == null ? null : InstanceStatusCodec.decode(inst.getStatus());
            LocalDateTime terminalTime = inst.getFinishedAt();
            if (pendingChangeStore != null) {
                for (ChangeSet cs : pendingChangeStore.getAll(instId)) {
                    if (cs.getInstanceStatusChange() != null && cs.getInstanceStatusChange().newStatus() != null) {
                        effectiveStatus = cs.getInstanceStatusChange().newStatus();
                        terminalTime = resolveChangeSetTime(cs);
                    }
                }
            }
            String normalizedStatus = effectiveStatus == null ? "" : effectiveStatus.toUpperCase(Locale.ROOT);
            // 仅终态且有结束时间时补造实例结束里程碑
            if (TERMINAL_INSTANCE_STATUSES.contains(normalizedStatus) && terminalTime != null) {
                String action = "INSTANCE_" + normalizedStatus;
                long endId = AuditIdCodec.deterministicId(Long.MAX_VALUE / 2, instId, 0L, null, action, 0L, 0);
                final LocalDateTime finishedAt = terminalTime;
                mergedById.computeIfAbsent(endId, id -> {
                    AuditLogEntity end = new AuditLogEntity();
                    end.setId(id);
                    end.setInstanceId(instId);
                    end.setNodeId(0L);
                    end.setOperatorId(0L);
                    end.setAction(action);
                    end.setOpinion("流程实例结束（状态：" + normalizedStatus + "）");
                    end.setEffective(true);
                    end.setTraceId("");
                    end.setCreatedAt(finishedAt);
                    return end;
                });
            }
        }
        return Set.copyOf(validIds);
    }

    /** 方法说明：按优先级从 ChangeSet 提取展示时间（启动/节点激活/流转），均缺失时回退当前时间。 */
    private static LocalDateTime resolveChangeSetTime(ChangeSet cs) {
        // 依次取启动、节点激活与首条流转时间，均缺失时以当前时间兜底
        if (cs.getInstanceStartChange() != null && cs.getInstanceStartChange().startedAt() != null) {
            return cs.getInstanceStartChange().startedAt();
        }
        if (cs.getCurrentNodeChange() != null && cs.getCurrentNodeChange().activatedAt() != null) {
            return cs.getCurrentNodeChange().activatedAt();
        }
        if (!cs.getTransitionLogChanges().isEmpty() && cs.getTransitionLogChanges().getFirst().occurredAt() != null) {
            return cs.getTransitionLogChanges().getFirst().occurredAt();
        }
        return LocalDateTime.now();
    }

    /** 方法说明：将审计实体补充节点 Key、节点名称与任务处理人，转换为对外视图。 */
    private List<AuditLogView> enrichAuditViews(List<AuditLogEntity> rows, Set<Long> dbCheckedInstances) {
        if (rows.isEmpty()) {
            return List.of();
        }
        Map<Long, Map<Long, String>> nodeKeysByInstance = new HashMap<>();
        Map<Long, DefinitionMeta> metaByInstance = new HashMap<>();
        // 批量加载任务处理人，避免逐行查询
        Map<Long, Long> assigneesByTaskId = loadAssigneesForRows(rows);

        List<AuditLogView> views = new ArrayList<>(rows.size());
        // 按动作类型反解节点 Key 与展示名称：START 取起始节点，INSTANCE_* 取结束节点，其余按节点 ID 反查
        for (AuditLogEntity row : rows) {
            Long instId = row.getInstanceId();
            boolean dbChecked = instId != null && dbCheckedInstances.contains(instId);
            DefinitionMeta meta = instId == null ? null
                    : metaByInstance.computeIfAbsent(instId, id -> resolveMetaForInstance(id, dbChecked));
            String nodeDefKey = null;
            String nodeName = null;
            if ("START".equals(row.getAction())) {
                nodeDefKey = (meta != null && meta.startNodeKey() != null) ? meta.startNodeKey() : "start";
                nodeName = meta != null ? meta.nodeNames().getOrDefault(nodeDefKey, "开始") : "开始";
            } else if (row.getAction() != null && row.getAction().startsWith("INSTANCE_")) {
                nodeDefKey = "end";
                nodeName = meta != null ? meta.nodeNames().getOrDefault("end", "流程结束") : "流程结束";
            } else if (instId != null && row.getNodeId() != null && row.getNodeId() != 0L) {
                Map<Long, String> nodeKeyMap = nodeKeysByInstance.computeIfAbsent(
                        instId, id -> buildNodeKeyById(id, meta, dbChecked));
                nodeDefKey = nodeKeyMap.get(row.getNodeId());
                if (meta != null && nodeDefKey != null) {
                    nodeName = meta.nodeNames().get(nodeDefKey);
                }
            }
            Long assigneeId = row.getTaskId() == null ? null : assigneesByTaskId.get(row.getTaskId());
            views.add(new AuditLogView(
                    row.getId(),
                    row.getInstanceId(),
                    row.getNodeId(),
                    row.getTaskId(),
                    row.getOperatorId(),
                    row.getAction(),
                    row.getOpinion(),
                    row.getEffective(),
                    row.getTraceId(),
                    row.getCreatedAt(),
                    nodeDefKey,
                    nodeName,
                    assigneeId,
                    row.getDelegatorId(),
                    row.getDelegationRuleId()));
        }
        return views;
    }

    /** 方法说明：批量加载审计行关联任务的处理人，合并 DB 与未落库新任务。 */
    private Map<Long, Long> loadAssigneesForRows(List<AuditLogEntity> rows) {
        Set<Long> taskIdSet = new LinkedHashSet<>();
        Set<Long> instIdsWithTask = new LinkedHashSet<>();
        for (AuditLogEntity row : rows) {
            if (row.getTaskId() != null) {
                taskIdSet.add(row.getTaskId());
                if (row.getInstanceId() != null) {
                    instIdsWithTask.add(row.getInstanceId());
                }
            }
        }
        if (taskIdSet.isEmpty()) {
            return Map.of();
        }
        Map<Long, Long> assignees = new HashMap<>();
        // 先按任务 ID 批量回查 DB
        if (taskInstanceMapper != null) {
            List<TaskInstanceEntity> dbTasks = taskInstanceMapper.selectByIds(List.copyOf(taskIdSet));
            if (dbTasks != null) {
                for (TaskInstanceEntity task : dbTasks) {
                    if (task != null && task.getId() != null && task.getAssigneeId() != null) {
                        assignees.put(task.getId(), task.getAssigneeId());
                    }
                }
            }
        }
        // 再用未落库新任务覆盖/补充尚未刷盘的处理人
        if (pendingChangeStore != null) {
            for (Long instId : instIdsWithTask) {
                for (ChangeSet cs : pendingChangeStore.getAll(instId)) {
                    for (NewTask newTask : cs.getNewTasks()) {
                        if (newTask.assigneeId() != null) {
                            assignees.put(newTask.id(), newTask.assigneeId());
                        }
                    }
                }
            }
        }
        return assignees;
    }

    /** 方法说明：广度优先收集指定实例的后代子流程实例 ID（上限 100 个），合并 DB 与未落库关系。 */
    private List<Long> collectDescendantInstanceIds(Long instanceId) {
        List<Long> descendants = new ArrayList<>();
        Set<Long> visited = new HashSet<>();
        visited.add(instanceId);
        ArrayDeque<Long> frontier = new ArrayDeque<>();
        frontier.add(instanceId);
        // 广度优先合并 DB 与未落库子流程关系，visited 防环且限制后代数量上限
        while (!frontier.isEmpty() && descendants.size() < MAX_DESCENDANT_INSTANCES) {
            Long current = frontier.poll();
            if (subProcessRelationMapper != null) {
                for (var relation : subProcessRelationMapper.findByParentInstance(current)) {
                    Long child = relation.getChildInstanceId();
                    if (child != null && visited.add(child)) {
                        descendants.add(child);
                        frontier.add(child);
                        if (descendants.size() >= MAX_DESCENDANT_INSTANCES) {
                            break;
                        }
                    }
                }
            }
            if (pendingChangeStore != null && descendants.size() < MAX_DESCENDANT_INSTANCES) {
                for (var cs : pendingChangeStore.getAll(current)) {
                    for (var rel : cs.getSubProcessRelationChanges()) {
                        if (!Objects.equals(current, rel.parentInstanceId())) {
                            continue;
                        }
                        Long child = rel.childInstanceId();
                        if (child != null && visited.add(child)) {
                            descendants.add(child);
                            frontier.add(child);
                            if (descendants.size() >= MAX_DESCENDANT_INSTANCES) {
                                break;
                            }
                        }
                    }
                    if (descendants.size() >= MAX_DESCENDANT_INSTANCES) {
                        break;
                    }
                }
            }
        }
        return descendants;
    }

    /** 方法说明：解析实例绑定的流程定义元数据（起始节点与节点名称）。 */
    private DefinitionMeta resolveMetaForInstance(Long instanceId, boolean dbAlreadyChecked) {
        InstanceDefRef ref = resolveInstanceDef(instanceId, dbAlreadyChecked);
        return ref == null ? null : resolveDefinitionMeta(ref.processDefId());
    }

    /** 方法说明：根据实例关联的 Token 与节点 Key 生成节点 ID 到节点 Key 的反查映射。 */
    private Map<Long, String> buildNodeKeyById(Long instanceId, DefinitionMeta meta, boolean dbAlreadyChecked) {
        InstanceDefRef ref = resolveInstanceDef(instanceId, dbAlreadyChecked);
        // 优先从已编译定义取节点键集合，定义不可用时回退到元数据中的节点名称键
        Set<String> nodeKeys = new LinkedHashSet<>();
        if (ref != null && processDefinitionRegistry != null) {
            CompiledDefinition compiled = processDefinitionRegistry
                    .find(ref.processDefId(), ref.definitionVersion())
                    .orElse(null);
            if (compiled != null) {
                nodeKeys.addAll(compiled.graph().nodes().keySet());
            }
        }
        if (nodeKeys.isEmpty() && meta != null) {
            nodeKeys.addAll(meta.nodeNames().keySet());
        }
        if (nodeKeys.isEmpty()) {
            return Map.of();
        }
        // 合并 DB 与未落库 Token，按确定性节点 ID 公式反推节点 ID 到节点 Key 的映射
        Set<Long> tokenIds = new LinkedHashSet<>();
        if (executionTokenRepository != null) {
            executionTokenRepository.findByInstanceId(instanceId)
                    .forEach(stored -> tokenIds.add(stored.token().tokenId()));
        }
        if (pendingChangeStore != null) {
            for (ChangeSet cs : pendingChangeStore.getAll(instanceId)) {
                if (cs.getInstanceStartChange() != null && cs.getInstanceStartChange().rootTokenId() > 0) {
                    tokenIds.add(cs.getInstanceStartChange().rootTokenId());
                }
                cs.getTokenSnapshots().forEach(snap -> {
                    if (snap != null) {
                        tokenIds.add(snap.tokenId());
                    }
                });
            }
        }
        if (tokenIds.isEmpty()) {
            return Map.of();
        }
        Map<Long, String> mapping = new HashMap<>();
        for (Long tokenId : tokenIds) {
            for (String key : nodeKeys) {
                mapping.putIfAbsent(NodeIdCodec.nodeIdFor(tokenId, key), key);
            }
        }
        return mapping;
    }

    /** 方法说明：解析实例的流程定义 ID 与版本，优先本地缓存，其次 DB 与未落库变更，并写入缓存。 */
    private InstanceDefRef resolveInstanceDef(Long instanceId, boolean dbAlreadyChecked) {
        if (instanceId == null) {
            return null;
        }
        // 命中本地缓存直接返回；否则回源 DB，缺失时再回退未落库启动变更
        InstanceDefRef cached = instanceDefCache.getIfPresent(instanceId);
        if (cached != null) {
            return cached;
        }
        InstanceDefRef resolved = null;
        if (!dbAlreadyChecked && workflowInstanceMapper != null) {
            resolved = workflowInstanceMapper.findInstanceById(instanceId)
                    .filter(instance -> instance.getProcessDefId() != null)
                    .map(instance -> new InstanceDefRef(
                            instance.getProcessDefId(),
                            instance.getProcessDefVersion() == null ? 0 : instance.getProcessDefVersion()))
                    .orElse(null);
        }
        if (resolved == null && pendingChangeStore != null) {
            resolved = pendingChangeStore.getAll(instanceId).stream()
                    .map(ChangeSet::getInstanceStartChange)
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

    /** 方法说明：按流程定义 ID 加载元数据并缓存；仓库不可用或加载失败时返回空。 */
    private DefinitionMeta resolveDefinitionMeta(long processDefId) {
        if (definitionRepository == null) {
            return null;
        }
        // 命中元数据缓存直接返回，未命中再解析定义 JSON 并回填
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

    /** 方法说明：从流程定义 JSON 解析起始节点与节点名称映射，解析异常时保留已读取部分。 */
    private DefinitionMeta loadDefinitionMeta(long processDefId) {
        try {
            return definitionRepository.findById(processDefId)
                    .map(entity -> {
                        String startKey = null;
                        Map<String, String> names = new HashMap<>();
                        // 解析定义 JSON 中的起始节点与节点名称，解析失败仅告警不阻断查询
                        if (objectMapper != null && entity.getDefinitionJson() != null) {
                            try {
                                var root = objectMapper.readTree(entity.getDefinitionJson());
                                String rawStart = root.path("startNodeKey").asString(null);
                                if (rawStart != null && !rawStart.isBlank()) {
                                    startKey = rawStart;
                                }
                                root.path("nodes").forEach(node -> {
                                    String key = node.path("key").asString(null);
                                    String name = node.path("name").asString(null);
                                    if (key != null && name != null && !name.isBlank()) {
                                        names.put(key, name);
                                    }
                                });
                            } catch (Exception parseError) {
                                log.warn("解析定义节点名称失败 defId={} error={}", processDefId, parseError.getMessage());
                            }
                        }
                        return new DefinitionMeta(processDefId, startKey, Map.copyOf(names));
                    })
                    .orElse(null);
        } catch (RuntimeException error) {
            // 元数据加载失败时降级返回空，不影响审计日志主查询
            log.warn("读取定义元数据失败 defId={} error={}", processDefId, error.getMessage());
            return null;
        }
    }
}
