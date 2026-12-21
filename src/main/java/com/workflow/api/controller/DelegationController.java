/** 模块说明：企业委托规则管理与代理操作审计记录查询 REST 接口。 */
package com.workflow.api.controller;

import com.workflow.api.dto.ApiResponse;
import com.workflow.api.dto.Command;
import com.workflow.changeset.AuditEntry;
import com.workflow.changeset.ChangeSet;
import com.workflow.changeset.NewTask;
import com.workflow.common.AuditIdCodec;
import com.workflow.common.NodeIdCodec;
import com.workflow.common.enums.ActionType;
import com.workflow.definition.repository.ProcessDefinitionRepository;
import com.workflow.delegation.DelegationResolver;
import com.workflow.delegation.DelegationRule;
import com.workflow.delegation.DelegationRuleRepository;
import com.workflow.infra.id.SnowflakeGenerator;
import com.workflow.persistence.entity.AuditLogEntity;
import com.workflow.persistence.entity.ProcessDefinitionEntity;
import com.workflow.persistence.entity.ProcessInstanceEntity;
import com.workflow.persistence.entity.TaskInstanceEntity;
import com.workflow.persistence.mapper.AuditLogMapper;
import com.workflow.persistence.mapper.TaskInstanceMapper;
import com.workflow.persistence.mapper.WorkflowInstanceMapper;
import com.workflow.resolver.CommandResolver;
import com.workflow.runtime.cache.PendingChangeStore;
import com.workflow.runtime.cache.PendingTaskFeed;
import com.workflow.runtime.kernel.KernelCommandSubmitter;
import com.workflow.tenant.TenantContext;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotNull;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import tools.jackson.databind.ObjectMapper;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.LongSupplier;

/** 提供单跳委托规则的查询、创建、启停及代理操作记录查询（严格租户隔离）。 */
@RestController
@RequestMapping("/api/v1/delegations")
public class DelegationController {
    private static final Set<ActionType> ALLOWED_ACTIONS = Set.of(
            ActionType.APPROVE,
            ActionType.REJECT,
            ActionType.REJECT_TO_NODE,
            ActionType.TRANSFER,
            ActionType.ADD_SIGN,
            ActionType.JUMP_TO_NODE,
            ActionType.RESUBMIT,
            ActionType.RECALL);

    private final DelegationRuleRepository ruleRepository;
    private final DelegationResolver delegationResolver;
    private final LongSupplier idGenerator;
    private AuditLogMapper auditLogMapper;
    private PendingChangeStore pendingChangeStore;
    private ProcessDefinitionRepository definitionRepository;
    private WorkflowInstanceMapper workflowInstanceMapper;
    private TaskInstanceMapper taskInstanceMapper;
    private ObjectMapper objectMapper;
    private CommandResolver commandResolver;
    private KernelCommandSubmitter kernelCommandSubmitter;
    private PendingTaskFeed pendingTaskFeed;
    private static final org.slf4j.Logger log = org.slf4j.LoggerFactory.getLogger(DelegationController.class);

    /** 方法说明：Spring 主构造，使用 Snowflake 生成委托规则主键。 */
    @Autowired
    public DelegationController(
            DelegationRuleRepository ruleRepository,
            DelegationResolver delegationResolver,
            SnowflakeGenerator snowflakeGenerator,
            @Value("${workflow.node-id:0}") int nodeId) {
        this(ruleRepository, delegationResolver, () -> snowflakeGenerator.next(nodeId));
    }

    /** 方法说明：轻量构造，便于单元与进程内 E2E 测试注入自定义 ID 生成器。 */
    public DelegationController(
            DelegationRuleRepository ruleRepository,
            DelegationResolver delegationResolver,
            LongSupplier idGenerator) {
        this.ruleRepository = Objects.requireNonNull(ruleRepository, "ruleRepository is required");
        this.delegationResolver = Objects.requireNonNull(delegationResolver, "delegationResolver is required");
        this.idGenerator = Objects.requireNonNull(idGenerator, "idGenerator is required");
    }

    @Autowired(required = false)
    public void setAuditLogMapper(AuditLogMapper auditLogMapper) { this.auditLogMapper = auditLogMapper; }

    @Autowired(required = false)
    public void setPendingChangeStore(PendingChangeStore pendingChangeStore) { this.pendingChangeStore = pendingChangeStore; }

    @Autowired(required = false)
    public void setDefinitionRepository(ProcessDefinitionRepository definitionRepository) {
        this.definitionRepository = definitionRepository;
    }

    @Autowired(required = false)
    public void setWorkflowInstanceMapper(WorkflowInstanceMapper workflowInstanceMapper) {
        this.workflowInstanceMapper = workflowInstanceMapper;
    }

    @Autowired(required = false)
    public void setTaskInstanceMapper(TaskInstanceMapper taskInstanceMapper) {
        this.taskInstanceMapper = taskInstanceMapper;
    }

    @Autowired(required = false)
    public void setObjectMapper(ObjectMapper objectMapper) { this.objectMapper = objectMapper; }

    /** 方法说明：注入在途任务同步依赖（可选；启用后新建委托规则同步转办或派生配对待办）。 */
    @Autowired(required = false)
    public void setInFlightSyncDependencies(
            CommandResolver commandResolver,
            KernelCommandSubmitter kernelCommandSubmitter,
            PendingTaskFeed pendingTaskFeed) {
        this.commandResolver = commandResolver;
        this.kernelCommandSubmitter = kernelCommandSubmitter;
        this.pendingTaskFeed = pendingTaskFeed;
    }

    /** 方法说明：按条件查询当前租户的委托规则列表。 */
    @GetMapping
    public ApiResponse<List<DelegationRuleView>> list(
            @RequestParam(required = false) Long principalUserId,
            @RequestParam(required = false) Long delegateUserId,
            @RequestParam(required = false) Long processDefId,
            @RequestParam(required = false) Boolean enabled,
            @RequestParam(defaultValue = "false") boolean activeOnly,
            @RequestParam(defaultValue = "100") int limit) {
        String tenantId = TenantContext.currentOrLegacy();
        int safeLimit = Math.max(1, Math.min(limit, 500));
        Boolean effectiveEnabled = activeOnly ? Boolean.TRUE : enabled;
        List<DelegationRule> rules = ruleRepository.list(
                tenantId, principalUserId, delegateUserId, processDefId, effectiveEnabled, safeLimit);
        LocalDateTime now = LocalDateTime.now(delegationResolver.clock());
        Map<Long, ProcessDefinitionEntity> defCache = loadDefinitionsForRules(rules);
        List<DelegationRuleView> views = new ArrayList<>();
        for (DelegationRule rule : rules) {
            if (activeOnly && !rule.isActiveAt(now)) {
                continue;
            }
            views.add(toRuleView(rule, now, defCache.get(rule.processDefinitionId())));
        }
        return ApiResponse.ok(views);
    }

    /** 方法说明：创建一条单跳委托规则（拒绝自代理、非法时间窗与非人工动作）。 */
    @PostMapping
    public ApiResponse<DelegationRuleView> create(@Valid @RequestBody CreateDelegationRequest request) {
        if (request.principalUserId() <= 0 || request.delegateUserId() <= 0) {
            throw new IllegalArgumentException("principalUserId and delegateUserId must be positive");
        }
        if (request.principalUserId().equals(request.delegateUserId())) {
            throw new IllegalArgumentException("不能将任务委托给自己（禁止自代理）");
        }
        LocalDateTime now = LocalDateTime.now(delegationResolver.clock());
        LocalDateTime validFrom = request.validFrom() == null ? now : request.validFrom();
        LocalDateTime validTo = request.validTo();
        if (validTo != null && validTo.isBefore(validFrom)) {
            throw new IllegalArgumentException("生效结束时间不能早于开始时间");
        }
        List<ActionType> parsedActions = parseActions(request.actions());
        boolean principalCanAct = request.principalCanAct() == null || request.principalCanAct();
        String tenantId = TenantContext.currentOrLegacy();
        DelegationRule rule = new DelegationRule(
                idGenerator.getAsLong(),
                tenantId,
                request.principalUserId(),
                request.delegateUserId(),
                request.processDefId(),
                parsedActions,
                true,
                validFrom,
                validTo,
                principalCanAct);
        ruleRepository.save(rule);
        boolean syncInFlight = request.includeInFlightTasks() == null || request.includeInFlightTasks();
        int syncedCount = (syncInFlight && rule.isActiveAt(now))
                ? syncInFlightTasksForNewRule(rule)
                : 0;
        ProcessDefinitionEntity def = (definitionRepository != null && rule.processDefinitionId() != null)
                ? definitionRepository.findById(rule.processDefinitionId()).orElse(null)
                : null;
        return ApiResponse.ok(toRuleView(rule, now, def, syncedCount));
    }

    /**
     * 方法说明：将委托人当前在途待办同步给代理人：
     * - 独占委托（principalCanAct=false）：通过 TRANSFER 命令自动转办给代理人；
     * - 双方均可处理（principalCanAct=true）：通过 spawnDelegatedPeerTask 派生互斥配对待办。
     * 运行在 HTTP 线程逐条提交到分片执行器，避免自死锁。
     */
    private int syncInFlightTasksForNewRule(DelegationRule rule) {
        if (taskInstanceMapper == null && pendingTaskFeed == null) {
            return 0;
        }
        Map<Long, List<ChangeSet>> prePending = pendingChangeStore == null
                ? Map.of() : pendingChangeStore.snapshotAll();
        Map<Long, TaskInstanceEntity> candidates = new LinkedHashMap<>();
        // ① DB 基线待办
        if (taskInstanceMapper != null) {
            List<TaskInstanceEntity> dbPending = rule.processDefinitionId() != null
                    ? taskInstanceMapper.selectByProcessDefId(rule.processDefinitionId(), rule.principalUserId(), 0, null, 500)
                    : taskInstanceMapper.selectByAssignee(rule.principalUserId(), 0, null, 500);
            if (dbPending != null) {
                for (TaskInstanceEntity t : dbPending) {
                    if (t != null && t.getId() != null) {
                        candidates.put(t.getId(), t);
                    }
                }
            }
        }
        // ② 叠加未刷盘新任务（避免刚启动实例的在途任务漏同步；PendingTaskFeed 全局共享，必须先校验实例归属租户）
        String ruleTenant = rule.tenantId() == null || rule.tenantId().isBlank()
                ? TenantContext.LEGACY_TENANT : rule.tenantId();
        Map<Long, Boolean> instanceTenantCache = new HashMap<>();
        if (pendingTaskFeed != null) {
            for (PendingTaskFeed.FeedTask ft : pendingTaskFeed.entries()) {
                if (!Objects.equals(ft.assigneeId(), rule.principalUserId()) || candidates.containsKey(ft.taskId())) {
                    continue;
                }
                boolean sameTenant = instanceTenantCache.computeIfAbsent(
                        ft.instanceId(), iid -> instanceBelongsToTenant(iid, ruleTenant, prePending));
                if (!sameTenant) {
                    continue;
                }
                TaskInstanceEntity entity = PendingTaskFeed.toEntity(ft);
                candidates.put(entity.getId(), entity);
            }
        }
        if (candidates.isEmpty()) {
            return 0;
        }
        // ③ 叠加未刷盘状态变更与委托字段
        java.util.Set<Long> nonPendingIds = new java.util.HashSet<>();
        Map<Long, Long> instDefMap = new HashMap<>();
        for (var entry : prePending.entrySet()) {
            Long instId = entry.getKey();
            for (ChangeSet cs : entry.getValue()) {
                if (cs.getInstanceStartChange() != null) {
                    instDefMap.put(instId, cs.getInstanceStartChange().processDefId());
                }
                for (NewTask nt : cs.getNewTasks()) {
                    TaskInstanceEntity existing = candidates.get(nt.id());
                    if (existing != null) {
                        if (nt.delegatorId() != null) existing.setDelegatorId(nt.delegatorId());
                        if (nt.delegationRuleId() != null) existing.setDelegationRuleId(nt.delegationRuleId());
                        if (nt.delegationPeerTaskId() != null) existing.setDelegationPeerTaskId(nt.delegationPeerTaskId());
                    }
                }
                for (var link : cs.getTaskPeerLinkChanges()) {
                    TaskInstanceEntity existing = candidates.get(link.taskId());
                    if (existing != null && link.peerTaskId() != null) {
                        existing.setDelegationPeerTaskId(link.peerTaskId());
                    }
                }
                for (var tc : cs.getTaskChanges()) {
                    if (tc.newStatus() != 0) {
                        nonPendingIds.add(tc.taskId());
                    }
                }
            }
        }

        // ④ 若按流程定义过滤，提前批量回查缺失 processDefId 的实例，消除循环内 N+1 查询
        if (rule.processDefinitionId() != null && workflowInstanceMapper != null) {
            java.util.Set<Long> missingInstIds = new java.util.HashSet<>();
            for (TaskInstanceEntity task : candidates.values()) {
                if (nonPendingIds.contains(task.getId()) || !Objects.equals(task.getStatus(), 0)) {
                    continue;
                }
                if (task.getDelegatorId() != null || task.getDelegationPeerTaskId() != null) {
                    continue;
                }
                if (task.getProcessDefId() == null && task.getInstanceId() != null
                        && !instDefMap.containsKey(task.getInstanceId())) {
                    missingInstIds.add(task.getInstanceId());
                }
            }
            if (!missingInstIds.isEmpty()) {
                List<ProcessInstanceEntity> loaded = workflowInstanceMapper.findInstancesByIds(new ArrayList<>(missingInstIds));
                if (loaded != null) {
                    for (ProcessInstanceEntity inst : loaded) {
                        if (inst != null && inst.getId() != null && inst.getProcessDefId() != null) {
                            instDefMap.putIfAbsent(inst.getId(), inst.getProcessDefId());
                        }
                    }
                }
            }
        }

        int synced = 0;
        for (TaskInstanceEntity task : candidates.values()) {
            if (nonPendingIds.contains(task.getId()) || !Objects.equals(task.getStatus(), 0)) {
                continue;
            }
            // 跳过已经是别人委托过来的任务（严禁链式二次转委托）以及已经配对的任务
            if (task.getDelegatorId() != null || task.getDelegationPeerTaskId() != null) {
                continue;
            }
            if (rule.processDefinitionId() != null) {
                Long defId = task.getProcessDefId();
                if (defId == null && task.getInstanceId() != null) {
                    defId = instDefMap.get(task.getInstanceId());
                }
                if (!Objects.equals(rule.processDefinitionId(), defId)) {
                    continue;
                }
            }
            try {
                if (!rule.principalCanAct()) {
                    if (commandResolver == null) {
                        continue;
                    }
                    Command transfer = new Command();
                    transfer.setCommandId("del-auto-xfer-" + rule.id() + "-" + task.getId());
                    transfer.setInstanceId(task.getInstanceId());
                    transfer.setNodeId(task.getNodeId());
                    transfer.setTaskId(task.getId());
                    transfer.setOperatorId(rule.principalUserId());
                    transfer.setTargetAssigneeId(rule.delegateUserId());
                    transfer.setAction(ActionType.TRANSFER);
                    transfer.setOpinion("独占委托自动转办（规则 #" + rule.id() + "）");
                    transfer.getExtra().put("delegationPrincipalUserId", rule.principalUserId());
                    transfer.getExtra().put("delegationRuleId", rule.id());
                    transfer.getExtra().put("delegationAutoTransfer", true);
                    if (commandResolver.resolve(transfer).accepted()) {
                        synced++;
                    }
                } else {
                    if (kernelCommandSubmitter == null) {
                        continue;
                    }
                    Optional<Long> spawned = kernelCommandSubmitter.spawnDelegatedPeerTask(
                            task.getInstanceId(), task.getNodeId(), task.getId(),
                            rule.principalUserId(), rule.delegateUserId(), rule.id());
                    if (spawned.isPresent()) {
                        synced++;
                    }
                }
            } catch (RuntimeException ex) {
                log.warn("在途任务委托同步跳过 ruleId={} taskId={} reason={}",
                        rule.id(), task.getId(), ex.getMessage());
            }
        }
        if (synced > 0) {
            log.info("委托规则在途任务同步完成 ruleId={} principal={} delegate={} exclusive={} synced={}",
                    rule.id(), rule.principalUserId(), rule.delegateUserId(), !rule.principalCanAct(), synced);
        }
        return synced;
    }

    /**
     * 方法说明：校验实例是否属于指定租户，用于隔离全局内存 PendingTaskFeed 与无 ruleId 的未刷盘委托撤回审计。
     * 优先读取未刷盘 InstanceStartChange.tenantId()，未命中则回源实例表；均不可查时仅允许 legacy 租户。
     */
    private boolean instanceBelongsToTenant(Long instanceId, String tenantId, Map<Long, List<ChangeSet>> prePending) {
        if (instanceId == null) {
            return false;
        }
        String normalizedExpected = (tenantId == null || tenantId.isBlank())
                ? TenantContext.LEGACY_TENANT : tenantId;
        if (prePending != null) {
            List<ChangeSet> changes = prePending.get(instanceId);
            if (changes != null) {
                for (ChangeSet cs : changes) {
                    if (cs.getInstanceStartChange() != null) {
                        String startTenant = cs.getInstanceStartChange().tenantId();
                        String normalizedStart = (startTenant == null || startTenant.isBlank())
                                ? TenantContext.LEGACY_TENANT : startTenant;
                        return normalizedExpected.equals(normalizedStart);
                    }
                }
            }
        }
        if (workflowInstanceMapper != null) {
            Optional<ProcessInstanceEntity> inst = workflowInstanceMapper.findInstanceById(instanceId);
            if (inst.isPresent()) {
                String dbTenant = inst.get().getTenantId();
                String normalizedDb = (dbTenant == null || dbTenant.isBlank())
                        ? TenantContext.LEGACY_TENANT : dbTenant;
                return normalizedExpected.equals(normalizedDb);
            }
            return false;
        }
        return TenantContext.LEGACY_TENANT.equals(normalizedExpected);
    }

    /** 方法说明：停用当前租户下指定委托规则。 */
    @PostMapping("/{id}/disable")
    public ResponseEntity<ApiResponse<DelegationRuleView>> disable(@PathVariable Long id) {
        String tenantId = TenantContext.currentOrLegacy();
        Optional<DelegationRule> existing = ruleRepository.findById(tenantId, id);
        if (existing.isEmpty()) {
            return ResponseEntity.status(HttpStatus.NOT_FOUND)
                    .body(ApiResponse.error("WF-1404", "delegation rule not found: " + id, false));
        }
        ruleRepository.disable(tenantId, id);
        DelegationRule updated = ruleRepository.findById(tenantId, id).orElse(existing.get());
        ProcessDefinitionEntity def = (definitionRepository != null && updated.processDefinitionId() != null)
                ? definitionRepository.findById(updated.processDefinitionId()).orElse(null)
                : null;
        return ResponseEntity.ok(ApiResponse.ok(toRuleView(updated, LocalDateTime.now(delegationResolver.clock()), def)));
    }

    /** 方法说明：重新启用当前租户下指定委托规则。 */
    @PostMapping("/{id}/enable")
    public ResponseEntity<ApiResponse<DelegationRuleView>> enable(@PathVariable Long id) {
        String tenantId = TenantContext.currentOrLegacy();
        Optional<DelegationRule> existing = ruleRepository.findById(tenantId, id);
        if (existing.isEmpty()) {
            return ResponseEntity.status(HttpStatus.NOT_FOUND)
                    .body(ApiResponse.error("WF-1404", "delegation rule not found: " + id, false));
        }
        ruleRepository.enable(tenantId, id);
        DelegationRule updated = ruleRepository.findById(tenantId, id).orElse(existing.get());
        ProcessDefinitionEntity def = (definitionRepository != null && updated.processDefinitionId() != null)
                ? definitionRepository.findById(updated.processDefinitionId()).orElse(null)
                : null;
        return ResponseEntity.ok(ApiResponse.ok(toRuleView(updated, LocalDateTime.now(delegationResolver.clock()), def)));
    }

    /** 方法说明：查询当前租户的代理操作记录（叠加 DB 基线与 PendingChangeStore 未刷盘变更）。 */
    @GetMapping("/records")
    public ApiResponse<List<DelegationAuditView>> records(
            @RequestParam(required = false) Long delegatorId,
            @RequestParam(required = false) Long operatorId,
            @RequestParam(required = false) Long delegationRuleId,
            @RequestParam(defaultValue = "100") int limit) {
        String tenantId = TenantContext.currentOrLegacy();
        int safeLimit = Math.max(1, Math.min(limit, 500));
        Map<Long, AuditLogEntity> merged = new LinkedHashMap<>();

        // 先拍未刷盘快照，消除刷盘驱逐窗口
        Map<Long, List<ChangeSet>> prePending = pendingChangeStore == null
                ? Map.of() : pendingChangeStore.snapshotAll();
        if (auditLogMapper != null) {
            List<AuditLogEntity> dbRows = auditLogMapper.findDelegatedRecords(
                    tenantId, delegatorId, operatorId, delegationRuleId, safeLimit);
            if (dbRows != null) {
                for (AuditLogEntity row : dbRows) {
                    if (row != null && row.getId() != null) {
                        merged.put(row.getId(), row);
                    }
                }
            }
        }
        Map<Long, Boolean> ruleTenantMatch = new HashMap<>();
        Map<Long, Boolean> instanceTenantMatch = new HashMap<>();
        for (Map.Entry<Long, List<ChangeSet>> entry : prePending.entrySet()) {
            Long instId = entry.getKey();
            for (ChangeSet cs : entry.getValue()) {
                List<AuditEntry> audits = cs.getAuditEntries();
                for (int i = 0; i < audits.size(); i++) {
                    AuditEntry audit = audits.get(i);
                    if (audit.delegatorId() == null) {
                        continue;
                    }
                    if (delegatorId != null && !delegatorId.equals(audit.delegatorId())) {
                        continue;
                    }
                    if (operatorId != null && !Objects.equals(operatorId, audit.operatorId())) {
                        continue;
                    }
                    if (delegationRuleId != null && !Objects.equals(delegationRuleId, audit.delegationRuleId())) {
                        continue;
                    }
                    long ownerId = cs.getInstanceId() != null ? cs.getInstanceId() : instId;
                    if (audit.delegationRuleId() != null) {
                        boolean belongsToTenant = ruleTenantMatch.computeIfAbsent(
                                audit.delegationRuleId(),
                                rid -> ruleRepository.findById(tenantId, rid).isPresent());
                        if (!belongsToTenant) {
                            continue;
                        }
                    } else {
                        boolean belongsToTenant = instanceTenantMatch.computeIfAbsent(
                                ownerId, iid -> instanceBelongsToTenant(iid, tenantId, prePending));
                        if (!belongsToTenant) {
                            continue;
                        }
                    }
                    long id = AuditIdCodec.deterministicId(
                            cs.getLsn(), ownerId, audit.nodeId(), audit.taskId(),
                            audit.action(), audit.operatorId(), i);
                    merged.computeIfAbsent(id, k -> {
                        AuditLogEntity entity = new AuditLogEntity();
                        entity.setId(k);
                        entity.setInstanceId(ownerId);
                        entity.setNodeId(audit.nodeId());
                        entity.setTaskId(audit.taskId());
                        entity.setOperatorId(audit.operatorId() == null ? 0L : audit.operatorId());
                        entity.setAction(audit.action());
                        entity.setOpinion(audit.opinion());
                        entity.setEffective(audit.effective());
                        entity.setTraceId(cs.getTraceId() == null ? "" : cs.getTraceId());
                        entity.setDelegatorId(audit.delegatorId());
                        entity.setDelegationRuleId(audit.delegationRuleId());
                        entity.setCreatedAt(LocalDateTime.now(delegationResolver.clock()));
                        return entity;
                    });
                }
            }
        }

        List<AuditLogEntity> ordered = merged.values().stream()
                .sorted(Comparator.comparing(AuditLogEntity::getCreatedAt, Comparator.nullsLast(Comparator.reverseOrder()))
                        .thenComparing(AuditLogEntity::getId, Comparator.nullsLast(Comparator.reverseOrder())))
                .limit(safeLimit)
                .toList();
        return ApiResponse.ok(enrichRecords(ordered));
    }

    private List<DelegationAuditView> enrichRecords(List<AuditLogEntity> rows) {
        if (rows.isEmpty()) {
            return List.of();
        }
        Map<Long, ProcessInstanceEntity> instMap = new HashMap<>();
        if (workflowInstanceMapper != null) {
            List<Long> instIds = rows.stream().map(AuditLogEntity::getInstanceId).filter(Objects::nonNull).distinct().toList();
            if (!instIds.isEmpty()) {
                List<ProcessInstanceEntity> loaded = workflowInstanceMapper.findInstancesByIds(instIds);
                if (loaded != null) {
                    for (ProcessInstanceEntity inst : loaded) {
                        if (inst != null && inst.getId() != null) {
                            instMap.put(inst.getId(), inst);
                        }
                    }
                }
            }
        }
        Map<Long, TaskInstanceEntity> taskMap = new HashMap<>();
        if (taskInstanceMapper != null) {
            List<Long> taskIds = rows.stream().map(AuditLogEntity::getTaskId).filter(Objects::nonNull).distinct().toList();
            if (!taskIds.isEmpty()) {
                List<TaskInstanceEntity> loaded = taskInstanceMapper.selectByIds(taskIds);
                if (loaded != null) {
                    for (TaskInstanceEntity task : loaded) {
                        if (task != null && task.getId() != null) {
                            taskMap.put(task.getId(), task);
                        }
                    }
                }
            }
        }
        Map<Long, DefMeta> defMetaMap = new HashMap<>();
        Map<Long, Map<Long, String>> nodeKeyByInstance = new HashMap<>();
        List<DelegationAuditView> views = new ArrayList<>(rows.size());
        for (AuditLogEntity row : rows) {
            ProcessInstanceEntity inst = instMap.get(row.getInstanceId());
            TaskInstanceEntity task = row.getTaskId() == null ? null : taskMap.get(row.getTaskId());
            Long defId = inst != null ? inst.getProcessDefId() : (task != null ? task.getProcessDefId() : null);
            DefMeta meta = defId == null ? null : defMetaMap.computeIfAbsent(defId, this::loadDefMeta);
            String nodeKey = null;
            String nodeName = null;
            if (meta != null && row.getNodeId() != null && row.getNodeId() != 0L && row.getInstanceId() != null) {
                Map<Long, String> idToKey = nodeKeyByInstance.computeIfAbsent(row.getInstanceId(), iid -> {
                    Map<Long, String> m = HashMap.newHashMap(meta.nodeNames().size());
                    for (String k : meta.nodeNames().keySet()) {
                        m.put(NodeIdCodec.nodeIdFor(iid, k), k);
                    }
                    return m;
                });
                nodeKey = idToKey.get(row.getNodeId());
                if (nodeKey != null) {
                    nodeName = meta.nodeNames().get(nodeKey);
                }
            }
            views.add(new DelegationAuditView(
                    row.getId(),
                    row.getInstanceId(),
                    row.getNodeId(),
                    nodeKey,
                    nodeName,
                    row.getTaskId(),
                    row.getOperatorId(),
                    row.getDelegatorId(),
                    row.getDelegationRuleId(),
                    row.getAction(),
                    row.getOpinion(),
                    row.getEffective(),
                    row.getCreatedAt(),
                    defId,
                    meta != null ? meta.keyName() : null,
                    meta != null ? meta.name() : null));
        }
        return views;
    }

    private Map<Long, ProcessDefinitionEntity> loadDefinitionsForRules(List<DelegationRule> rules) {
        Map<Long, ProcessDefinitionEntity> result = new HashMap<>();
        if (definitionRepository == null) {
            return result;
        }
        for (DelegationRule rule : rules) {
            Long defId = rule.processDefinitionId();
            if (defId != null && !result.containsKey(defId)) {
                definitionRepository.findById(defId).ifPresent(entity -> result.put(defId, entity));
            }
        }
        return result;
    }

    private DefMeta loadDefMeta(long defId) {
        if (definitionRepository == null) {
            return null;
        }
        return definitionRepository.findById(defId).map(entity -> {
            Map<String, String> nodeNames = new HashMap<>();
            if (objectMapper != null && entity.getDefinitionJson() != null) {
                try {
                    var root = objectMapper.readTree(entity.getDefinitionJson());
                    root.path("nodes").forEach(node -> {
                        String key = node.path("key").asString(null);
                        if (key != null && !key.isBlank()) {
                            String name = node.path("name").asString(key);
                            nodeNames.put(key, name);
                        }
                    });
                } catch (Exception ignored) {
                    // 忽略解析异常，回退展示定义名
                }
            }
            return new DefMeta(entity.getKeyName(), entity.getName(), Map.copyOf(nodeNames));
        }).orElse(null);
    }

    private static List<ActionType> parseActions(List<String> rawActions) {
        if (rawActions == null || rawActions.isEmpty()) {
            return List.of();
        }
        List<ActionType> result = new ArrayList<>();
        for (String raw : rawActions) {
            if (raw == null || raw.isBlank()) {
                continue;
            }
            ActionType type;
            try {
                type = ActionType.valueOf(raw.trim().toUpperCase(Locale.ROOT));
            } catch (IllegalArgumentException ex) {
                throw new IllegalArgumentException("不支持的委托动作类型: " + raw);
            }
            if (!ALLOWED_ACTIONS.contains(type)) {
                throw new IllegalArgumentException("不允许委托的动作类型: " + type.name());
            }
            if (!result.contains(type)) {
                result.add(type);
            }
        }
        return result;
    }

    private static DelegationRuleView toRuleView(DelegationRule rule, LocalDateTime now, ProcessDefinitionEntity def) {
        return toRuleView(rule, now, def, null);
    }

    private static DelegationRuleView toRuleView(DelegationRule rule, LocalDateTime now,
                                                 ProcessDefinitionEntity def, Integer inFlightSyncedCount) {
        return new DelegationRuleView(
                rule.id(),
                rule.tenantId(),
                rule.principalUserId(),
                rule.delegateUserId(),
                rule.processDefinitionId(),
                def != null ? def.getKeyName() : null,
                def != null ? def.getName() : null,
                rule.actions().stream().map(Enum::name).toList(),
                rule.principalCanAct(),
                rule.enabled(),
                rule.runtimeStatus(now),
                rule.validFrom(),
                rule.validTo(),
                inFlightSyncedCount);
    }

    private record DefMeta(String keyName, String name, Map<String, String> nodeNames) { }

    /** 创建委托规则请求 DTO（includeInFlightTasks 默认 true，自动同步处理委托人在途待办）。 */
    public record CreateDelegationRequest(
            @NotNull Long principalUserId,
            @NotNull Long delegateUserId,
            Long processDefId,
            List<String> actions,
            Boolean principalCanAct,
            LocalDateTime validFrom,
            LocalDateTime validTo,
            Boolean includeInFlightTasks) {
        /** 兼容旧 7 参构造（默认同步在途待办）。 */
        public CreateDelegationRequest(Long principalUserId, Long delegateUserId, Long processDefId,
                                       List<String> actions, Boolean principalCanAct,
                                       LocalDateTime validFrom, LocalDateTime validTo) {
            this(principalUserId, delegateUserId, processDefId, actions, principalCanAct,
                    validFrom, validTo, Boolean.TRUE);
        }
    }

    /** 委托规则对外视图。 */
    public record DelegationRuleView(
            Long id,
            String tenantId,
            long principalUserId,
            long delegateUserId,
            Long processDefId,
            String processDefKey,
            String processDefName,
            List<String> actions,
            boolean principalCanAct,
            boolean enabled,
            String status,
            LocalDateTime validFrom,
            LocalDateTime validTo,
            Integer inFlightSyncedCount) {
        /** 兼容旧 13 参构造。 */
        public DelegationRuleView(Long id, String tenantId, long principalUserId, long delegateUserId,
                                  Long processDefId, String processDefKey, String processDefName,
                                  List<String> actions, boolean principalCanAct, boolean enabled,
                                  String status, LocalDateTime validFrom, LocalDateTime validTo) {
            this(id, tenantId, principalUserId, delegateUserId, processDefId, processDefKey, processDefName,
                    actions, principalCanAct, enabled, status, validFrom, validTo, null);
        }
    }

    /** 代理操作审计记录视图。 */
    public record DelegationAuditView(
            Long id,
            Long instanceId,
            Long nodeId,
            String nodeDefKey,
            String nodeName,
            Long taskId,
            Long operatorId,
            Long delegatorId,
            Long delegationRuleId,
            String action,
            String opinion,
            Boolean effective,
            LocalDateTime createdAt,
            Long processDefId,
            String processDefKey,
            String processDefName) {
    }
}
