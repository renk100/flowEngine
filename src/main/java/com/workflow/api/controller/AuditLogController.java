/** 模块说明：流程实例审计与审批操作记录查询端点，叠加未落库缓冲并支持子流程聚合与节点/处理人反解。 */
package com.workflow.api.controller;

import com.fasterxml.jackson.databind.ObjectMapper;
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

    private record InstanceDefRef(long processDefId, int definitionVersion) {
    }

    private record DefinitionMeta(long processDefId, String startNodeKey, Map<String, String> nodeNames) {
    }

    /** 方法说明：注入审计日志 Mapper（兼容轻量构造）。 */
    @Autowired
    public AuditLogController(AuditLogMapper auditLogMapper) {
        this.auditLogMapper = auditLogMapper;
    }

    @Autowired(required = false)
    public void setPendingChangeStore(PendingChangeStore pendingChangeStore) {
        this.pendingChangeStore = pendingChangeStore;
    }

    @Autowired(required = false)
    public void setSubProcessRelationMapper(SubProcessRelationMapper subProcessRelationMapper) {
        this.subProcessRelationMapper = subProcessRelationMapper;
    }

    @Autowired(required = false)
    public void setTaskInstanceMapper(TaskInstanceMapper taskInstanceMapper) {
        this.taskInstanceMapper = taskInstanceMapper;
    }

    @Autowired(required = false)
    public void setWorkflowInstanceMapper(WorkflowInstanceMapper workflowInstanceMapper) {
        this.workflowInstanceMapper = workflowInstanceMapper;
    }

    @Autowired(required = false)
    public void setExecutionTokenRepository(ExecutionTokenRepository executionTokenRepository) {
        this.executionTokenRepository = executionTokenRepository;
    }

    @Autowired(required = false)
    public void setProcessDefinitionRegistry(ProcessDefinitionRegistry processDefinitionRegistry) {
        this.processDefinitionRegistry = processDefinitionRegistry;
    }

    @Autowired(required = false)
    public void setDefinitionRepository(ProcessDefinitionRepository definitionRepository) {
        this.definitionRepository = definitionRepository;
    }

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
        List<Long> targetInstanceIds = new ArrayList<>();
        targetInstanceIds.add(instanceId);
        if (includeSubProcess && (subProcessRelationMapper != null || pendingChangeStore != null)) {
            targetInstanceIds.addAll(collectDescendantInstanceIds(instanceId));
        }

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
                LocalDateTime fallbackTime = resolveChangeSetTime(cs);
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
                        entity.setCreatedAt(fallbackTime);
                        return entity;
                    });
                }
            }
        }
    }

    private static final Set<String> TERMINAL_INSTANCE_STATUSES = Set.of(
            "COMPLETED", "REJECTED", "CANCELED", "TERMINATED");

    private Set<Long> appendLifecycleMilestones(List<Long> targetInstanceIds, Map<Long, AuditLogEntity> mergedById) {
        if (workflowInstanceMapper == null || targetInstanceIds.isEmpty()) {
            return Set.of();
        }
        List<Long> validIds = targetInstanceIds.stream().filter(Objects::nonNull).distinct().toList();
        if (validIds.isEmpty()) {
            return Set.of();
        }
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

    private static LocalDateTime resolveChangeSetTime(ChangeSet cs) {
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

    private List<AuditLogView> enrichAuditViews(List<AuditLogEntity> rows, Set<Long> dbCheckedInstances) {
        if (rows.isEmpty()) {
            return List.of();
        }
        Map<Long, Map<Long, String>> nodeKeysByInstance = new HashMap<>();
        Map<Long, DefinitionMeta> metaByInstance = new HashMap<>();
        Map<Long, Long> assigneesByTaskId = loadAssigneesForRows(rows);

        List<AuditLogView> views = new ArrayList<>(rows.size());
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
                    assigneeId));
        }
        return views;
    }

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

    private List<Long> collectDescendantInstanceIds(Long instanceId) {
        List<Long> descendants = new ArrayList<>();
        Set<Long> visited = new HashSet<>();
        visited.add(instanceId);
        ArrayDeque<Long> frontier = new ArrayDeque<>();
        frontier.add(instanceId);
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

    private DefinitionMeta resolveMetaForInstance(Long instanceId, boolean dbAlreadyChecked) {
        InstanceDefRef ref = resolveInstanceDef(instanceId, dbAlreadyChecked);
        return ref == null ? null : resolveDefinitionMeta(ref.processDefId());
    }

    private Map<Long, String> buildNodeKeyById(Long instanceId, DefinitionMeta meta, boolean dbAlreadyChecked) {
        InstanceDefRef ref = resolveInstanceDef(instanceId, dbAlreadyChecked);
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

    private InstanceDefRef resolveInstanceDef(Long instanceId, boolean dbAlreadyChecked) {
        if (instanceId == null) {
            return null;
        }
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

    private DefinitionMeta loadDefinitionMeta(long processDefId) {
        try {
            return definitionRepository.findById(processDefId)
                    .map(entity -> {
                        String startKey = null;
                        Map<String, String> names = new HashMap<>();
                        if (objectMapper != null && entity.getDefinitionJson() != null) {
                            try {
                                var root = objectMapper.readTree(entity.getDefinitionJson());
                                String rawStart = root.path("startNodeKey").asText(null);
                                if (rawStart != null && !rawStart.isBlank()) {
                                    startKey = rawStart;
                                }
                                root.path("nodes").forEach(node -> {
                                    String key = node.path("key").asText(null);
                                    String name = node.path("name").asText(null);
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
            log.warn("读取定义元数据失败 defId={} error={}", processDefId, error.getMessage());
            return null;
        }
    }
}
