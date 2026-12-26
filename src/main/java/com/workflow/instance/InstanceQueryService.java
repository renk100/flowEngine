/** 模块说明：实现强一致查询服务，从内存态读取审批操作结果。 */
package com.workflow.instance;

import com.workflow.changeset.ChangeSet;
import com.workflow.changeset.NodeStatusChange;
import com.workflow.changeset.TaskStatusChange;
import com.workflow.changeset.TransitionLogChange;
import com.workflow.common.NodeIdCodec;
import com.workflow.runtime.cache.ExecutionTokenCache;
import com.workflow.runtime.cache.NodeStateContainerManager;
import com.workflow.runtime.cache.PendingChangeSetIndex;
import com.workflow.runtime.cache.PendingChangeStore;
import com.workflow.runtime.token.ExecutionTokenRepository;
import com.workflow.runtime.token.StoredExecutionToken;
import com.workflow.runtime.model.ExecutionToken;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Map;
import java.time.LocalDateTime;
import com.workflow.changeset.InstanceStartChange;
import com.workflow.changeset.InstanceStatusChange;
import com.workflow.common.VariableCodec;
import com.workflow.persistence.mapper.FormVariableMapper;
import com.workflow.runtime.model.TokenState;



/**
 * 强一致查询服务，保证"用户提交审批后立即查询能看到最新状态"。
 *
 * 依赖说明：
 * - executionTokenCache 提供 L1 热点 Token 缓存（ACK 前已写入）。
 * - executionTokenRepository 提供 execution_token 表查询（ACK 前已同步写入）。
 * - pendingChangeStore 提供待落库的 ChangeSet（WAL 已确认、WriteBuffer 未 flush）。
 * - instanceRepository 提供 DB 基线数据（弱一致路径使用）。
 *
 * 两类查询路径：
 * - 强一致：detail / status / currentNodes → 走内存态 + Token 仓库
 * - 弱一致：records → 走 DB 直读，接受 <500ms 滞后
 */
public class InstanceQueryService {
    private static final Logger log = LoggerFactory.getLogger(InstanceQueryService.class);
    private final ExecutionTokenRepository executionTokenRepository;
    private final ExecutionTokenCache executionTokenCache;
    private final PendingChangeStore pendingChangeStore;
    private final NodeStateContainerManager nodeStateContainerManager;
    private final WorkflowInstanceRepository instanceRepository;
    private FormVariableMapper formVariableMapper;

    /** 方法说明：注入全部依赖创建强一致查询服务。 */
    public InstanceQueryService(
            ExecutionTokenRepository executionTokenRepository,
            ExecutionTokenCache executionTokenCache,
            PendingChangeStore pendingChangeStore,
            WorkflowInstanceRepository instanceRepository) {
        this(executionTokenRepository, executionTokenCache, pendingChangeStore, instanceRepository, null);
    }

    /** 方法说明：注入 COW Holder，使实例状态查询优先走本地已确认快照。 */
    public InstanceQueryService(
            ExecutionTokenRepository executionTokenRepository,
            ExecutionTokenCache executionTokenCache,
            PendingChangeStore pendingChangeStore,
            WorkflowInstanceRepository instanceRepository,
            NodeStateContainerManager nodeStateContainerManager) {
        this.executionTokenRepository = executionTokenRepository;
        this.executionTokenCache = executionTokenCache;
        this.pendingChangeStore = pendingChangeStore;
        this.instanceRepository = instanceRepository;
        this.nodeStateContainerManager = nodeStateContainerManager;
    }

    /** 方法说明：绑定流程变量 Mapper，用于回读持久化表单变量，保证变量视图与运行时条件路由一致。 */
    public void setFormVariableMapper(FormVariableMapper mapper) {
        this.formVariableMapper = mapper;
    }

    /** 方法说明：强一致查询实例状态，叠加未落库的节点终态变更。 */
    public Optional<WorkflowStatusView> queryStatus(Long instanceId) {
        // 优先使用本地 Holder 快照，避免读库；否则回退数据库基线并叠加未刷盘终态
        List<ChangeSet> pendingChanges = pendingChangeStore.getAll(instanceId);
        Optional<String> holderStatus = nodeStateContainerManager == null
                ? Optional.empty()
                : nodeStateContainerManager.snapshot(instanceId).map(snapshot -> snapshot.status())
                        .filter(Objects::nonNull);
        if (holderStatus.isPresent()) {
            Long rootTokenId = pendingChanges.stream()
                    .map(ChangeSet::getInstanceStartChange)
                    .filter(Objects::nonNull)
                    .map(InstanceStartChange::rootTokenId)
                    .findFirst().orElse(null);
            return Optional.of(new WorkflowStatusView(instanceId, holderStatus.get(), rootTokenId));
        }
        // 数据库尚无实例行时，尝试用未刷盘启动变更兜底
        Optional<WorkflowInstanceView> baseline = instanceRepository.findById(instanceId);
        Optional<ChangeSet> pending = pendingChanges.isEmpty()
                ? Optional.empty() : Optional.of(pendingChanges.getLast());
        var startChange = pendingChanges.stream()
                .map(ChangeSet::getInstanceStartChange)
                .filter(Objects::nonNull)
                .findFirst();
        if (baseline.isEmpty() && startChange.isPresent()) {
            var start = startChange.get();
            return Optional.of(new WorkflowStatusView(instanceId, start.status(), start.rootTokenId()));
        }
        if (baseline.isEmpty()) {
            log.debug("强一致状态查询：实例不存在 instanceId={}", instanceId);
            return Optional.empty();
        }
        WorkflowInstanceView instance = baseline.get();
        String status = latestInstanceStatus(instance.status(), pendingChanges);

        NodeStatusChange nodeChange = pendingChanges.reversed().stream()
                .map(ChangeSet::getNodeStatusChange)
                .filter(Objects::nonNull)
                .findFirst().orElse(null);
        boolean hasExplicitInstanceStatus = pendingChanges.stream()
                .anyMatch(changeSet -> changeSet.getInstanceStatusChange() != null);
        if (!hasExplicitInstanceStatus && nodeChange != null && nodeChange.newStatus() != null) {
            String runtimeStatus = mapNodeStatus(nodeChange.newStatus().name());
            if (runtimeStatus != null) {
                status = runtimeStatus;
                log.debug("强一致状态查询：叠加未落库节点终态 instanceId={} status={}", instanceId, status);
            }
        }
        return Optional.of(new WorkflowStatusView(instance.instanceId(), status, instance.rootTokenId()));
    }

    /**
     * 方法说明：强一致查询全部活动 Token，而不是只返回根 Token。
     *
     * Fork、网关和子流程都会产生多个并行 Token；根 Token 命中缓存时仍必须
     * 合并仓库中的子 Token，否则查询结果会漏掉真实的活动节点。
     * 结果按节点 key 去重，仅返回仍在途 Token（ACTIVE/WAITING/JOINING），
     * nodeId 由所属 Token 与节点 key 计算，activatedAt 取持久化或未落库流转时间。
     */
    public List<CurrentNodeView> queryCurrentNodes(Long instanceId) {
        List<ChangeSet> pendingChanges = pendingChangeStore.getAll(instanceId);
        // ① 内存优先收集Token 快照：未落库 ChangeSet 的 Token 快照（含 fork 子 Token）
        //    + L1 实例键（提交器在 ACK 时写入的当前主执行）——两者都有即为热实例，免两次 DB 查询。
        Map<Long, ExecutionToken> executions = new LinkedHashMap<>();
        Map<Long, LocalDateTime> persistedTokenTimes = new HashMap<>();
        Optional<ExecutionToken> instanceCachedToken = executionTokenCache != null
                ? executionTokenCache.get(instanceId) : Optional.empty();
        boolean hasPendingSnapshots = pendingChanges.stream()
                .anyMatch(cs -> !cs.getTokenSnapshots().isEmpty());
        boolean instanceKnownInMemory = hasPendingSnapshots
                || instanceCachedToken.isPresent()
                || nodeStateContainerManager != null && nodeStateContainerManager.status(instanceId).isPresent();
        // ② 内存已确认实例存在时跳过 DB 基线查询（弱一致窗口内 DB 可能还没有该实例行）
        Optional<WorkflowInstanceView> baseline = instanceKnownInMemory
                ? Optional.empty() : instanceRepository.findById(instanceId);
        LocalDateTime instanceStartedAt = baseline.map(WorkflowInstanceView::startedAt)
                .orElseGet(() -> pendingChanges.stream()
                        .map(ChangeSet::getInstanceStartChange)
                        .filter(Objects::nonNull)
                        .map(InstanceStartChange::startedAt)
                        .filter(Objects::nonNull)
                        .findFirst().orElse(null));
        Long rootTokenId = baseline.map(WorkflowInstanceView::rootTokenId)
                .orElseGet(() -> pendingChanges.stream()
                        .map(ChangeSet::getInstanceStartChange)
                        .filter(Objects::nonNull)
                        .map(InstanceStartChange::rootTokenId)
                        .findFirst().orElse(null));
        if (baseline.isEmpty() && rootTokenId == null && !hasPendingSnapshots && instanceCachedToken.isEmpty()) {
            return List.of();
        }
        // ③ 合并 DB 已落库执行，再用按 tokenId 的 L1 缓存、rootTokenId、实例缓存兜底与未落库 ChangeSet 依次覆盖，
        //    确保刚提交/撤回的内存最新快照不会被陈旧 DB 行或启动期 instanceId 缓存反超。
        for (StoredExecutionToken stored : executionTokenRepository.findByInstanceId(instanceId)) {
            ExecutionToken token = stored.token();
            executions.putIfAbsent(token.tokenId(), token);
            if (stored.updatedAt() != null) {
                persistedTokenTimes.put(token.tokenId(), stored.updatedAt());
            }
        }
        if (executionTokenCache != null) {
            for (Long tokenId : new ArrayList<>(executions.keySet())) {
                executionTokenCache.get(tokenId).ifPresent(cached -> executions.put(cached.tokenId(), cached));
            }
        }
        if (rootTokenId != null && executionTokenCache != null) {
            executionTokenCache.get(rootTokenId)
                    .ifPresent(root -> executions.put(root.tokenId(), root));
        }
        instanceCachedToken.ifPresent(token -> executions.putIfAbsent(token.tokenId(), token));
        for (ChangeSet changeSet : pendingChanges) {
            changeSet.getTokenSnapshots().forEach(token -> executions.put(token.tokenId(), token));
        }
        if (executions.isEmpty()) {
            log.debug("强一致节点查询：无 Token 记录 instanceId={}，回退 DB 基线", instanceId);
            var current = pendingChanges.reversed().stream()
                    .map(ChangeSet::getCurrentNodeChange)
                    .filter(Objects::nonNull)
                    .findFirst().orElse(null);
            if (current != null) {
                return List.of(new CurrentNodeView(current.instanceId(), current.nodeId(), current.nodeDefKey(),
                        current.status(), current.activatedAt()));
            }
            return instanceRepository.findCurrentNodes(instanceId);
        }

        // ④ 汇总未落库节点的激活时间：优先流转日志（进入节点的真实时刻），其次 current_nodes 变更
        Map<String, LocalDateTime> pendingActivationByNodeKey = new HashMap<>();
        for (ChangeSet changeSet : pendingChanges) {
            var current = changeSet.getCurrentNodeChange();
            if (current != null && Objects.equals(current.instanceId(), instanceId)
                    && current.nodeDefKey() != null && current.activatedAt() != null) {
                pendingActivationByNodeKey.put(current.nodeDefKey(), current.activatedAt());
            }
            for (TransitionLogChange transition : changeSet.getTransitionLogChanges()) {
                if (transition.toNodeDefKey() != null && transition.occurredAt() != null) {
                    pendingActivationByNodeKey.put(transition.toNodeDefKey(), transition.occurredAt());
                }
            }
        }

        // ⑤ 过滤出仍在等待或执行的分支 Token；并行/包容网关 fork（及多实例/内联子流程）会让父锚点 Token
        //    停留在原节点保持 ACTIVE 并持有 childTokenIds 以便子分支全部完成后传播推进，
        //    当至少存在一个仍活跃/等待/汇聚的子 Token 时，说明流程已分叉进入下游，不再把父锚点报成当前活跃节点。
        //    同一节点 key 可能被多个并行 Token 到达（如 join_gateway0 半汇聚），按节点 key 合并为单条展示。
        Map<String, List<ExecutionToken>> tokensByNodeKey = new LinkedHashMap<>();
        for (ExecutionToken token : executions.values()) {
            if (token.currentNodeKey() == null || token.currentNodeKey().isBlank()) {
                continue;
            }
            if (token.tokenState() != TokenState.ACTIVE
                    && token.tokenState() != TokenState.WAITING
                    && token.tokenState() != TokenState.JOINING) {
                continue;
            }
            if (isDelegatedParentToken(token, executions)) {
                continue;
            }
            tokensByNodeKey.computeIfAbsent(token.currentNodeKey(), ignored -> new ArrayList<>()).add(token);
        }
        List<CurrentNodeView> result = new ArrayList<>(tokensByNodeKey.size());
        for (Map.Entry<String, List<ExecutionToken>> entry : tokensByNodeKey.entrySet()) {
            String nodeKey = entry.getKey();
            ExecutionToken representative = chooseNodeRepresentative(entry.getValue());
            LocalDateTime activatedAt = pendingActivationByNodeKey.get(nodeKey);
            if (activatedAt == null) {
                activatedAt = persistedTokenTimes.get(representative.tokenId());
            }
            if (activatedAt == null) {
                activatedAt = instanceStartedAt;
            }
            long nodeId = NodeIdCodec.nodeIdFor(representative.tokenId(), nodeKey);
            result.add(new CurrentNodeView(instanceId, nodeId, nodeKey,
                    representative.tokenState().name(), activatedAt));
        }
        return result;
    }

    /** 方法说明：同节点多 Token 时选择代表 Token——优先 ACTIVE，其次 WAITING/JOINING，再按 Token ID 升序保证结果稳定。 */
    private static ExecutionToken chooseNodeRepresentative(List<ExecutionToken> tokens) {
        ExecutionToken best = null;
        for (ExecutionToken candidate : tokens) {
            if (best == null || statePriority(candidate) < statePriority(best)
                    || statePriority(candidate) == statePriority(best) && candidate.tokenId() < best.tokenId()) {
                best = candidate;
            }
        }
        return best;
    }

    /** 方法说明：当前节点展示状态优先级：ACTIVE 表示仍在推进，WAITING/JOINING 表示挂起等待。 */
    private static int statePriority(ExecutionToken token) {
        return switch (token.tokenState()) {
            case ACTIVE -> 0;
            case WAITING -> 1;
            case JOINING -> 2;
            default -> 3;
        };
    }

    /** 方法说明：判断 Token 是否已将执行权分叉委托给仍在途的子 Token（避免网关分叉后仍显示为当前活跃节点）。 */
    private static boolean isDelegatedParentToken(ExecutionToken token, Map<Long, ExecutionToken> executions) {
        List<Long> childIds = token.childTokenIds();
        if (childIds == null || childIds.isEmpty()) {
            return false;
        }
        for (Long childId : childIds) {
            ExecutionToken child = executions.get(childId);
            if (child != null && (child.tokenState() == TokenState.ACTIVE
                    || child.tokenState() == TokenState.WAITING
                    || child.tokenState() == TokenState.JOINING)) {
                return true;
            }
        }
        return false;
    }

    /**
     * 方法说明：强一致查询实例当前变量帧；合并启动基线、持久化表单变量与未落库缓存变更，
     * 顺序与运行时 resolveVariables 保持一致（基线 → 表单变量表 → 待落库缓存），保证前端
     * 看到的变量与条件路由求值使用同一份最新值。
     */
    public Map<String, Object> queryVariables(Long instanceId) {
        Map<String, Object> variables = new LinkedHashMap<>();
        List<ChangeSet> pendingChanges = pendingChangeStore == null
                ? List.of() : pendingChangeStore.getAll(instanceId);
        // 启动变量随 InstanceStartChange 在途：DB 尚未刷盘时必须先叠加启动基线，
        // 否则刚发起实例立即查询变量/运行图预测会误判为“缺少变量”。
        pendingChanges.stream()
                .map(ChangeSet::getInstanceStartChange)
                .filter(Objects::nonNull)
                .findFirst()
                .ifPresent(start -> variables.putAll(start.variables()));
        instanceRepository.findById(instanceId)
                .ifPresent(view -> variables.putAll(view.variables()));
        if (formVariableMapper != null) {
            try {
                formVariableMapper.selectByInstanceId(instanceId)
                        .forEach(e -> variables.put(e.getVarKey(),
                                VariableCodec.decode(e.getVarValue())));
            } catch (Exception ex) {
                log.warn("强一致变量查询回读持久化表单变量失败 instanceId={}", instanceId, ex);
            }
        }
        for (ChangeSet changeSet : pendingChanges) {
            changeSet.getFormVarChanges().values().forEach(change -> {
                if (change.newValue() == null) {
                    variables.remove(change.key());
                } else {
                    variables.put(change.key(), VariableCodec.decode(change.newValue()));
                }
            });
        }
        return Map.copyOf(variables);
    }

    /** 方法说明：强一致查询任务状态，先查待落库 ChangeSet，未命中再查 DB 基线。 */
    public Optional<Integer> queryTaskStatus(Long instanceId, Long taskId) {
        Optional<TaskStatusChange> change = PendingChangeSetIndex.from(pendingChangeStore, instanceId)
                .latestTaskStatus(taskId);
        if (change.isPresent()) {
            log.debug("强一致任务状态查询：命中待落库变更 instanceId={} taskId={} status={}",
                    instanceId, taskId, change.get().newStatus());
            return Optional.of(change.get().newStatus());
        }
        log.debug("强一致任务状态查询：未命中待落库变更 instanceId={} taskId={}，返回 null 需查 DB", instanceId, taskId);
        return Optional.empty();
    }

    /** 方法说明：强一致查询实例详情，叠加未落库的节点终态。
     * 内存优先：未落库 ChangeSet 已带启动变更（InstanceStartChange）时直接构建视图，
     * 免一次 DB 基线查询；缓存清空（已 flush）后自然回退 DB。 */
    public Optional<WorkflowInstanceView> queryDetail(Long instanceId) {
        // 先用启动变更直接构建详情，避免异步刷盘窗口内实例视图缺失
        List<ChangeSet> prePending = pendingChangeStore.getAll(instanceId);
        Optional<InstanceStartChange> startChange = prePending.stream()
                .map(ChangeSet::getInstanceStartChange)
                .filter(Objects::nonNull)
                .findFirst();
        if (startChange.isPresent()) {
            var start = startChange.get();
            String status = latestInstanceStatus(start.status(), prePending);
            var rebind = latestRebind(prePending);
            Long defId = rebind != null && rebind.newProcessDefId() != null ? rebind.newProcessDefId() : start.processDefId();
            int defVer = rebind != null && rebind.newProcessDefId() != null ? rebind.newVersion() : start.definitionVersion();
            List<String> backfill = rebind != null ? rebind.pendingBackfillVars() : List.of();
            return Optional.of(new WorkflowInstanceView(start.instanceId(), defId,
                    defVer, start.rootTokenId(), status, start.startedBy(),
                    start.variables(), start.startedAt(),
                    isTerminalStatus(status) ? LocalDateTime.now() : null,
                    start.parentProcessInstanceId(), start.parentActivityId(), start.subProcessDepth(),
                    start.businessKey(), start.summaryTitle(), List.of(), backfill));
        }
        // 读库前后双快照 PendingChangeStore，避免刷盘驱逐导致状态回退
        Optional<WorkflowInstanceView> baseline = instanceRepository.findById(instanceId);
        List<ChangeSet> postPending = pendingChangeStore.getAll(instanceId);
        if (baseline.isEmpty()) {
            Optional<InstanceStartChange> postStart = postPending.stream()
                    .map(ChangeSet::getInstanceStartChange)
                    .filter(Objects::nonNull)
                    .findFirst();
            if (postStart.isPresent()) {
                var start = postStart.get();
                String status = latestInstanceStatus(start.status(), postPending);
                var rebind = latestRebind(postPending);
                Long defId = rebind != null && rebind.newProcessDefId() != null ? rebind.newProcessDefId() : start.processDefId();
                int defVer = rebind != null && rebind.newProcessDefId() != null ? rebind.newVersion() : start.definitionVersion();
                List<String> backfill = rebind != null ? rebind.pendingBackfillVars() : List.of();
                return Optional.of(new WorkflowInstanceView(start.instanceId(), defId,
                        defVer, start.rootTokenId(), status, start.startedBy(),
                        start.variables(), start.startedAt(),
                        isTerminalStatus(status) ? LocalDateTime.now() : null,
                        start.parentProcessInstanceId(), start.parentActivityId(), start.subProcessDepth(),
                        start.businessKey(), start.summaryTitle(), List.of(), backfill));
            }
            return Optional.empty();
        }
        WorkflowInstanceView instance = baseline.get();
        String status = resolveDetailStatus(instanceId, instance.status(), prePending, postPending);
        Long processDefId = instance.processDefId();
        int defVersion = instance.definitionVersion();
        List<String> pendingBackfill = instance.pendingBackfillVars();
        com.workflow.changeset.InstanceDefinitionRebindChange rebind = postPending.reversed().stream()
                .map(ChangeSet::getDefinitionRebindChange)
                .filter(Objects::nonNull)
                .findFirst()
                .orElseGet(() -> prePending.reversed().stream()
                        .map(ChangeSet::getDefinitionRebindChange)
                        .filter(Objects::nonNull)
                        .findFirst()
                        .orElse(null));
        boolean rebindApplied = false;
        if (rebind != null) {
            if (rebind.newProcessDefId() != null) {
                processDefId = rebind.newProcessDefId();
                defVersion = rebind.newVersion();
            }
            pendingBackfill = rebind.pendingBackfillVars();
            rebindApplied = true;
        }
        if (Objects.equals(status, instance.status()) && !rebindApplied) {
            return baseline;
        }
        LocalDateTime finishedAt = isTerminalStatus(status)
                ? (instance.finishedAt() != null ? instance.finishedAt() : LocalDateTime.now())
                : null;
        return Optional.of(new WorkflowInstanceView(instance.instanceId(), processDefId,
                defVersion, instance.rootTokenId(), status, instance.startedBy(),
                instance.variables(), instance.startedAt(), finishedAt,
                instance.parentProcessInstanceId(), instance.parentActivityId(), instance.subProcessDepth(),
                instance.businessKey(), instance.summaryTitle(),
                instance.ignoredVariableKeys(), pendingBackfill));
    }

    /** 方法说明：按“读库后在途变更 → Holder 快照 → 读库前在途变更(oldStatus 匹配)”解析强一致实例状态。 */
    private String resolveDetailStatus(Long instanceId,
                                       String baselineStatus,
                                       List<ChangeSet> prePending,
                                       List<ChangeSet> postPending) {
        String postStatus = postPending.reversed().stream()
                .map(ChangeSet::getInstanceStatusChange)
                .filter(Objects::nonNull)
                .map(InstanceStatusChange::newStatus)
                .filter(Objects::nonNull)
                .findFirst()
                .orElse(null);
        if (postStatus != null) {
            return postStatus;
        }
        Optional<String> holderStatus = nodeStateContainerManager == null
                ? Optional.empty()
                : nodeStateContainerManager.status(instanceId).filter(Objects::nonNull);
        if (holderStatus.isPresent()) {
            return holderStatus.get();
        }
        InstanceStatusChange firstPre = null;
        InstanceStatusChange lastPre = null;
        for (ChangeSet cs : prePending) {
            InstanceStatusChange sc = cs.getInstanceStatusChange();
            if (sc != null && sc.newStatus() != null) {
                if (firstPre == null) {
                    firstPre = sc;
                }
                lastPre = sc;
            }
        }
        if (firstPre != null && (firstPre.oldStatus() == null
                || firstPre.oldStatus().equalsIgnoreCase(baselineStatus))) {
            return lastPre.newStatus();
        }
        return baselineStatus;
    }

    /** 方法说明：按 LSN 读取尚未落库的最新定义重绑定变更。 */
    private com.workflow.changeset.InstanceDefinitionRebindChange latestRebind(List<ChangeSet> pendingChanges) {
        return pendingChanges.reversed().stream()
                .map(ChangeSet::getDefinitionRebindChange)
                .filter(Objects::nonNull)
                .findFirst()
                .orElse(null);
    }

    /** 方法说明：按 LSN 读取尚未落库的最新实例状态，避免异步窗口查询回退到旧状态。 */
    private String latestInstanceStatus(String baseline, List<ChangeSet> pendingChanges) {
        return pendingChanges.reversed().stream()
                .map(ChangeSet::getInstanceStatusChange)
                .filter(Objects::nonNull)
                .map(InstanceStatusChange::newStatus)
                .findFirst()
                .orElse(baseline);
    }

    /** 方法说明：判断实例是否已进入不可继续执行的终态。 */
    private boolean isTerminalStatus(String status) {
        return "COMPLETED".equals(status) || "REJECTED".equals(status)
                || "CANCELED".equals(status) || "TERMINATED".equals(status);
    }

    /** 方法说明：将 NodeStatus 名称映射为流程实例状态字符串。 */
    private String mapNodeStatus(String nodeStatusName) {
        return switch (nodeStatusName) {
            case "APPROVED" -> "COMPLETED";
            case "REJECTED" -> "REJECTED";
            case "VOIDED" -> "CANCELED";
            default -> null;
        };
    }
}
