/** 模块说明：实现流程定义版本在途实例升级服务（job_key 幂等、租约回收、兼容性预检、分片原子升级与 5 步变量回填）。 */
package com.workflow.definition.upgrade;

import com.workflow.api.controller.TaskQueryController;
import com.workflow.changeset.AuditEntry;
import com.workflow.changeset.ChangeSet;
import com.workflow.changeset.FormRevisionChange;
import com.workflow.changeset.FormVariableChange;
import com.workflow.changeset.InstanceDefinitionRebindChange;
import com.workflow.common.NodeIdCodec;
import com.workflow.common.VariableCodec;
import com.workflow.common.enums.NodeType;
import com.workflow.definition.compiler.JsonDefinitionCompiler;
import com.workflow.definition.model.CompiledDefinition;
import com.workflow.definition.model.Edge;
import com.workflow.definition.model.ExecutionGraphNode;
import com.workflow.definition.model.JoinDependency;
import com.workflow.definition.model.SubProcessNodeConfig;
import com.workflow.definition.registry.ProcessDefinitionRegistry;
import com.workflow.definition.repository.ProcessDefinitionRepository;
import com.workflow.definition.upgrade.DefinitionUpgradeModels.InstanceUpgradeItemResult;
import com.workflow.definition.upgrade.DefinitionUpgradeModels.UpgradeInstancesRequest;
import com.workflow.definition.upgrade.DefinitionUpgradeModels.UpgradeJobView;
import com.workflow.form.FormDataService;
import com.workflow.form.FormDefinitionService;
import com.workflow.form.FormFieldType;
import com.workflow.form.FormModels;
import com.workflow.form.FormPayloadEvaluator;
import com.workflow.form.FormSchemaValidator;
import com.workflow.form.FormSubmissionCoordinator;
import com.workflow.instance.WorkflowInstanceView;
import com.workflow.persistence.entity.ActivationIntentEntity;
import com.workflow.persistence.entity.DefinitionUpgradeJobEntity;
import com.workflow.persistence.entity.ForkGroupEntity;
import com.workflow.persistence.entity.JoinArrivalEntity;
import com.workflow.persistence.entity.NodeDesignationEntity;
import com.workflow.persistence.entity.ProcessDefinitionEntity;
import com.workflow.persistence.entity.ProcessInstanceEntity;
import com.workflow.persistence.entity.ReturnRouteStateEntity;
import com.workflow.persistence.entity.SubProcessRelationEntity;
import com.workflow.persistence.mapper.ActivationIntentMapper;
import com.workflow.persistence.mapper.DefinitionUpgradeJobMapper;
import com.workflow.persistence.mapper.ForkGroupMapper;
import com.workflow.persistence.mapper.JoinArrivalMapper;
import com.workflow.persistence.mapper.NodeDesignationMapper;
import com.workflow.persistence.mapper.ReturnRouteStateMapper;
import com.workflow.persistence.mapper.SubProcessRelationMapper;
import com.workflow.persistence.mapper.WorkflowInstanceMapper;
import com.workflow.runtime.cache.PendingChangeStore;
import com.workflow.runtime.kernel.KernelCommandSubmitter;
import com.workflow.runtime.model.ExecutionToken;
import com.workflow.runtime.model.TokenState;
import com.workflow.runtime.node.RouteTableReader;
import com.workflow.tenant.TenantContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.ObjectMapper;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.LongSupplier;
import java.util.stream.Collectors;

/**
 * 流程定义版本升级与 5 步变量回填服务。
 *
 * <p>并发与恢复不变量：</p>
 * <ul>
 *   <li>外层编排始终在调用线程（HTTP/管理线程）分批投递，绝不在分片 Worker 内嵌套提交其他分片；</li>
 *   <li>单实例兼容性复核、变量回填、Token 重绑定、表单迁移修订、审计记录均在目标实例分片单写者内以单一 {@link ChangeSet} 提交 WAL；</li>
 *   <li>升级任务按 {@code (tenant_id, job_key)} 幂等，并携带 {@code claimed_at} 租约支持崩溃回收。</li>
 * </ul>
 */
public class DefinitionUpgradeService {
    private static final Logger log = LoggerFactory.getLogger(DefinitionUpgradeService.class);
    private static final int MAX_INSTANCES_PER_JOB = 500;
    private static final Duration JOB_LEASE_DURATION = Duration.ofMinutes(5);
    private static final Set<String> TERMINAL_RELATION_STATUSES = Set.of(
            "COMPLETED", "CANCELED", "FAILED", "REJECTED", "TERMINATED", "RECALLED");

    private final DefinitionUpgradeJobMapper jobMapper;
    private final WorkflowInstanceMapper instanceMapper;
    private final ProcessDefinitionRepository definitionRepository;
    private final ProcessDefinitionRegistry definitionRegistry;
    private final JsonDefinitionCompiler compiler;
    private final KernelCommandSubmitter submitter;
    private final FormDefinitionService formDefinitionService;
    private final FormDataService formDataService;
    private final LongSupplier idGenerator;
    private final ObjectMapper objectMapper;

    private volatile ForkGroupMapper forkGroupMapper;
    private volatile JoinArrivalMapper joinArrivalMapper;
    private volatile SubProcessRelationMapper subProcessRelationMapper;
    private volatile ActivationIntentMapper activationIntentMapper;
    private volatile ReturnRouteStateMapper returnRouteStateMapper;
    private volatile NodeDesignationMapper nodeDesignationMapper;
    private volatile PendingChangeStore pendingChangeStore;
    private volatile RunnableCacheInvalidator cacheInvalidator;

    @FunctionalInterface
    public interface RunnableCacheInvalidator {
        void invalidate(Long instanceId);
    }

    public DefinitionUpgradeService(DefinitionUpgradeJobMapper jobMapper,
                                    WorkflowInstanceMapper instanceMapper,
                                    ProcessDefinitionRepository definitionRepository,
                                    ProcessDefinitionRegistry definitionRegistry,
                                    JsonDefinitionCompiler compiler,
                                    KernelCommandSubmitter submitter,
                                    FormDefinitionService formDefinitionService,
                                    FormDataService formDataService,
                                    LongSupplier idGenerator,
                                    ObjectMapper objectMapper) {
        this.jobMapper = jobMapper;
        this.instanceMapper = instanceMapper;
        this.definitionRepository = definitionRepository;
        this.definitionRegistry = definitionRegistry;
        this.compiler = compiler;
        this.submitter = submitter;
        this.formDefinitionService = formDefinitionService;
        this.formDataService = formDataService;
        this.idGenerator = idGenerator;
        this.objectMapper = objectMapper;
    }

    public void setForkGroupMapper(ForkGroupMapper mapper) { this.forkGroupMapper = mapper; }
    public void setJoinArrivalMapper(JoinArrivalMapper mapper) { this.joinArrivalMapper = mapper; }
    public void setSubProcessRelationMapper(SubProcessRelationMapper mapper) { this.subProcessRelationMapper = mapper; }
    public void setActivationIntentMapper(ActivationIntentMapper mapper) { this.activationIntentMapper = mapper; }
    public void setReturnRouteStateMapper(ReturnRouteStateMapper mapper) { this.returnRouteStateMapper = mapper; }
    public void setNodeDesignationMapper(NodeDesignationMapper mapper) { this.nodeDesignationMapper = mapper; }
    public void setPendingChangeStore(PendingChangeStore store) { this.pendingChangeStore = store; }
    public void setCacheInvalidator(RunnableCacheInvalidator invalidator) { this.cacheInvalidator = invalidator; }
    public void setTaskQueryController(TaskQueryController controller) {
        this.cacheInvalidator = controller == null ? null : controller::invalidateInstanceDefinitionCache;
    }

    /** 方法说明：执行 dry-run 预检或正式在途实例升级（幂等 + 租约 + 分片原子提交）。 */
    public UpgradeJobView runUpgrade(Long targetDefId, UpgradeInstancesRequest request, Long operatorId) {
        if (targetDefId == null || request == null || request.sourceDefId() == null) {
            throw new IllegalArgumentException("targetDefId 和 sourceDefId 不能为空");
        }
        if (Objects.equals(targetDefId, request.sourceDefId())) {
            throw new IllegalArgumentException("来源版本与目标版本不能相同");
        }
        String tenantId = TenantContext.currentOrLegacy();
        ProcessDefinitionEntity sourceDef = definitionRepository.findById(request.sourceDefId())
                .orElseThrow(() -> new IllegalArgumentException("Process definition not found: " + request.sourceDefId()));
        ProcessDefinitionEntity targetDef = definitionRepository.findById(targetDefId)
                .orElseThrow(() -> new IllegalArgumentException("Process definition not found: " + targetDefId));
        if (!Objects.equals(sourceDef.getKeyName(), targetDef.getKeyName())) {
            throw new IllegalArgumentException("仅允许在同一流程 Key 的版本间升级: "
                    + sourceDef.getKeyName() + " vs " + targetDef.getKeyName());
        }
        if (targetDef.getStatus() != 1) {
            throw new IllegalStateException("目标版本未处于启用状态，无法迁移在途实例: " + targetDefId);
        }

        CompiledDefinition sourceCompiled = loadOrCompile(sourceDef);
        CompiledDefinition targetCompiled = loadOrCompile(targetDef);
        if (definitionRegistry != null) {
            definitionRegistry.register(targetCompiled);
        }

        String jobKey = (request.jobKey() == null || request.jobKey().isBlank())
                ? "upgrade-" + sourceDef.getId() + "-to-" + targetDef.getId() + "-" + idGenerator.getAsLong()
                : request.jobKey().trim();

        // ① 幂等与租约抢占
        DefinitionUpgradeJobEntity job = jobMapper.findByJobKey(tenantId, jobKey);
        LocalDateTime now = LocalDateTime.now();
        if (job != null) {
            if ("COMPLETED".equals(job.getStatus()) || "PARTIAL".equals(job.getStatus())
                    || "DRY_RUN_COMPLETED".equals(job.getStatus())) {
                return toJobView(job);
            }
            if ("RUNNING".equals(job.getStatus()) && job.getClaimedAt() != null
                    && !job.getClaimedAt().isBefore(now.minus(JOB_LEASE_DURATION))) {
                throw new IllegalStateException("升级任务正在执行中，请勿重复提交 jobKey=" + jobKey);
            }
            int reclaimed = jobMapper.claimOrReclaimExpiredLease(tenantId, job.getId(), now, now.minus(JOB_LEASE_DURATION));
            if (reclaimed == 0) {
                throw new IllegalStateException("升级任务租约已被其他节点持有 jobKey=" + jobKey);
            }
        } else {
            job = new DefinitionUpgradeJobEntity();
            job.setId(idGenerator.getAsLong());
            job.setTenantId(tenantId);
            job.setJobKey(jobKey);
            job.setSourceDefId(sourceDef.getId());
            job.setSourceVersion(sourceDef.getVersion());
            job.setTargetDefId(targetDef.getId());
            job.setTargetVersion(targetDef.getVersion());
            job.setDryRun(request.dryRun());
            job.setStatus("RUNNING");
            job.setOperatorId(operatorId);
            job.setClaimedAt(now);
            jobMapper.insertJob(job);
            job = jobMapper.findByJobKey(tenantId, jobKey);
            if (job == null) {
                throw new IllegalStateException("创建升级任务失败 jobKey=" + jobKey);
            }
        }

        // ② 收集候选实例（调用线程完成，禁止超过上限）
        List<Long> candidateIds = resolveCandidateInstanceIds(sourceDef.getId(), request.instanceIds());
        List<InstanceUpgradeItemResult> results = new ArrayList<>();
        int succeeded = 0;
        int failed = 0;
        int incompatible = 0;

        for (Long instanceId : candidateIds) {
            InstanceUpgradeItemResult item;
            try {
                if (request.dryRun()) {
                    item = dryRunSingle(tenantId, instanceId, sourceDef, targetDef, sourceCompiled, targetCompiled);
                } else {
                    final String cmdId = "def-upgrade-" + job.getId() + "-" + instanceId;
                    item = submitter.executeInInstanceShard(instanceId, cmdId, () ->
                            upgradeSingleInShard(tenantId, instanceId, cmdId, operatorId,
                                    sourceDef, targetDef, sourceCompiled, targetCompiled));
                    if (cacheInvalidator != null && "UPGRADED".equals(item.status())) {
                        cacheInvalidator.invalidate(instanceId);
                    }
                }
            } catch (Exception error) {
                log.warn("实例定义升级执行异常 instanceId={} targetDefId={} error={}",
                        instanceId, targetDefId, error.getMessage());
                item = new InstanceUpgradeItemResult(instanceId, "FAILED",
                        "升级失败: " + error.getMessage(), List.of(), List.of());
            }
            results.add(item);
            switch (item.status()) {
                case "UPGRADED", "COMPATIBLE", "ALREADY_UPGRADED" -> succeeded++;
                case "INCOMPATIBLE" -> incompatible++;
                default -> failed++;
            }
        }

        String finalStatus = request.dryRun() ? "DRY_RUN_COMPLETED"
                : (failed > 0 || incompatible > 0 ? "PARTIAL" : "COMPLETED");
        String resultsJson = writeJson(results);
        jobMapper.updateJobResult(tenantId, job.getId(), finalStatus,
                results.size(), succeeded, failed, incompatible, resultsJson);
        log.info("流程定义升级任务结束 tenantId={} jobId={} jobKey={} dryRun={} status={} total={} ok={} incomp={} failed={}",
                tenantId, job.getId(), jobKey, request.dryRun(), finalStatus,
                results.size(), succeeded, incompatible, failed);
        DefinitionUpgradeJobEntity updated = jobMapper.findById(tenantId, job.getId());
        return updated != null ? toJobView(updated)
                : new UpgradeJobView(job.getId(), jobKey, sourceDef.getId(), sourceDef.getVersion(),
                targetDef.getId(), targetDef.getVersion(), request.dryRun(), finalStatus,
                results.size(), succeeded, failed, incompatible, results, now, LocalDateTime.now());
    }

    /** 方法说明：查询单个升级任务详情。 */
    public UpgradeJobView getJob(Long jobId) {
        DefinitionUpgradeJobEntity entity = jobMapper.findById(TenantContext.currentOrLegacy(), jobId);
        if (entity == null) {
            throw new IllegalArgumentException("Upgrade job not found: " + jobId);
        }
        return toJobView(entity);
    }

    /** 方法说明：查询目标定义最近的升级任务记录。 */
    public List<UpgradeJobView> listJobsByTarget(Long targetDefId, int limit) {
        int safeLimit = Math.max(1, Math.min(limit, 100));
        return jobMapper.listByTargetDefId(TenantContext.currentOrLegacy(), targetDefId, safeLimit).stream()
                .map(this::toJobView)
                .toList();
    }

    private List<Long> resolveCandidateInstanceIds(Long sourceDefId, List<Long> requestedIds) {
        if (requestedIds != null && !requestedIds.isEmpty()) {
            if (requestedIds.size() > MAX_INSTANCES_PER_JOB) {
                throw new IllegalArgumentException("单次升级实例数上限为 " + MAX_INSTANCES_PER_JOB);
            }
            return requestedIds.stream().filter(Objects::nonNull).distinct().toList();
        }
        return instanceMapper.findInstancesByProcessDefId(sourceDefId).stream()
                .filter(e -> Objects.equals(0, e.getStatus()))
                .map(ProcessInstanceEntity::getId)
                .limit(MAX_INSTANCES_PER_JOB)
                .toList();
    }

    private InstanceUpgradeItemResult dryRunSingle(String tenantId, Long instanceId,
                                                   ProcessDefinitionEntity sourceDef,
                                                   ProcessDefinitionEntity targetDef,
                                                   CompiledDefinition sourceCompiled,
                                                   CompiledDefinition targetCompiled) {
        PrecheckResult check = evaluateCompatibility(instanceId, sourceDef, targetDef, sourceCompiled, targetCompiled);
        if (check.errorItem() != null) {
            return check.errorItem();
        }
        BackfillPlan plan = computeBackfillPlan(tenantId, instanceId, check.instanceView(),
                sourceCompiled, targetCompiled, false, null);
        return new InstanceUpgradeItemResult(instanceId, "COMPATIBLE",
                "兼容，可升级至 v" + targetDef.getVersion(),
                List.copyOf(plan.backfilledVariables().keySet()),
                plan.pendingBackfillVars());
    }

    private InstanceUpgradeItemResult upgradeSingleInShard(String tenantId, Long instanceId, String cmdId,
                                                           Long operatorId,
                                                           ProcessDefinitionEntity sourceDef,
                                                           ProcessDefinitionEntity targetDef,
                                                           CompiledDefinition sourceCompiled,
                                                           CompiledDefinition targetCompiled) {
        PrecheckResult check = evaluateCompatibility(instanceId, sourceDef, targetDef, sourceCompiled, targetCompiled);
        if (check.errorItem() != null) {
            return check.errorItem();
        }
        WorkflowInstanceView currentView = check.instanceView();
        BackfillPlan plan = computeBackfillPlan(tenantId, instanceId, currentView,
                sourceCompiled, targetCompiled, true, operatorId);

        ChangeSet changeSet = new ChangeSet();
        changeSet.setInstanceId(instanceId);
        // ① 原子重绑定所有 Token 快照至目标定义版本
        List<ExecutionToken> reboundTokens = new ArrayList<>(check.allTokens().size());
        for (ExecutionToken token : check.allTokens()) {
            ExecutionToken rebound = token.withDefinitionBinding(targetDef.getId(), targetDef.getVersion());
            reboundTokens.add(rebound);
            changeSet.replaceTokenSnapshot(rebound);
        }
        // ② 写入定义重绑定 + pendingBackfillVars 清单
        changeSet.setDefinitionRebindChange(new InstanceDefinitionRebindChange(
                instanceId, sourceDef.getId(), sourceDef.getVersion(),
                targetDef.getId(), targetDef.getVersion(), plan.pendingBackfillVars()));
        // ③ 若表单版本迁移暂存了新修订，随同一 ChangeSet 提交并推进 head
        if (plan.stagedRevisionId() != null) {
            changeSet.setFormRevisionChange(new FormRevisionChange(
                    instanceId, tenantId, plan.stagedFormKey(), plan.stagedFormVersion(),
                    plan.stagedRevisionId(), plan.previousRevisionId()));
        }
        // ④ 写入 5 步回填产生的热层变量增量
        plan.backfilledVariables().forEach((k, v) ->
                changeSet.addFormVariableChange(new FormVariableChange(
                        k, null, VariableCodec.encode(v), null)));
        // ⑤ 写入 DEFINITION_UPGRADE 审计流水
        ExecutionToken primary = reboundTokens.stream()
                .filter(t -> t.tokenState() == TokenState.ACTIVE || t.tokenState() == TokenState.WAITING)
                .findFirst()
                .orElse(reboundTokens.isEmpty() ? null : reboundTokens.getFirst());
        long auditNodeId = primary == null ? 0L : NodeIdCodec.nodeIdFor(primary.tokenId(), primary.currentNodeKey());
        String summary = "实例从 v" + sourceDef.getVersion() + " 升级至 v" + targetDef.getVersion()
                + (plan.backfilledVariables().isEmpty() ? "" : "，自动回填: " + String.join(",", plan.backfilledVariables().keySet()))
                + (plan.pendingBackfillVars().isEmpty() ? "" : "，待补录: " + String.join(",", plan.pendingBackfillVars()));
        changeSet.getAuditEntries().add(new AuditEntry(
                auditNodeId, null, operatorId, "DEFINITION_UPGRADE", summary, true));

        WorkflowInstanceView upgradedView = new WorkflowInstanceView(
                currentView.instanceId(), targetDef.getId(), targetDef.getVersion(),
                currentView.rootTokenId(), currentView.status(), currentView.startedBy(),
                currentView.variables(), currentView.startedAt(), currentView.finishedAt(),
                currentView.parentProcessInstanceId(), currentView.parentActivityId(), currentView.subProcessDepth(),
                currentView.businessKey(), currentView.summaryTitle(),
                currentView.ignoredVariableKeys(), plan.pendingBackfillVars());

        submitter.commitAndPublishUpgrade(instanceId, cmdId, changeSet, reboundTokens,
                upgradedView, !plan.backfilledVariables().isEmpty());
        return new InstanceUpgradeItemResult(instanceId, "UPGRADED", summary,
                List.copyOf(plan.backfilledVariables().keySet()),
                plan.pendingBackfillVars());
    }

    /** 方法说明：执行严格兼容性预检（任何不安全状态均返回显式原因，绝不静默跳过）。 */
    private PrecheckResult evaluateCompatibility(Long instanceId,
                                                 ProcessDefinitionEntity sourceDef,
                                                 ProcessDefinitionEntity targetDef,
                                                 CompiledDefinition sourceCompiled,
                                                 CompiledDefinition targetCompiled) {
        WorkflowInstanceView view = submitter.resolveInstanceViewForRecall(instanceId);
        if (view == null) {
            return PrecheckResult.fail(instanceId, "FAILED", "实例不存在或不属于当前租户");
        }
        if (Objects.equals(view.processDefId(), targetDef.getId())
                && view.definitionVersion() == targetDef.getVersion()) {
            return PrecheckResult.fail(instanceId, "ALREADY_UPGRADED", "实例已处于目标版本 v" + targetDef.getVersion());
        }
        if (!"RUNNING".equalsIgnoreCase(view.status())) {
            return PrecheckResult.fail(instanceId, "INCOMPATIBLE", "仅允许升级 RUNNING 实例，当前状态=" + view.status());
        }
        if (!Objects.equals(view.processDefId(), sourceDef.getId())
                || view.definitionVersion() != sourceDef.getVersion()) {
            return PrecheckResult.fail(instanceId, "INCOMPATIBLE",
                    "实例当前绑定版本与来源版本不一致: defId=" + view.processDefId() + " v" + view.definitionVersion());
        }

        List<ExecutionToken> allTokens = submitter.loadTokensForUpgrade(instanceId);
        boolean hasJoiningToken = false;
        Set<String> involvedGatewayKeys = new LinkedHashSet<>();

        for (ExecutionToken token : allTokens) {
            TokenState st = token.tokenState();
            if (st != TokenState.ACTIVE && st != TokenState.WAITING && st != TokenState.JOINING) {
                continue;
            }
            if (st == TokenState.JOINING) {
                hasJoiningToken = true;
            }
            String nodeKey = token.currentNodeKey();
            ExecutionGraphNode srcNode = sourceCompiled.graph().nodes().get(nodeKey);
            ExecutionGraphNode tgtNode = targetCompiled.graph().nodes().get(nodeKey);
            if (tgtNode == null) {
                return PrecheckResult.fail(instanceId, "INCOMPATIBLE",
                        "在途 Token 停留节点在目标版本中已被删除: " + nodeKey);
            }
            if (srcNode != null && srcNode.nodeType() != tgtNode.nodeType()) {
                return PrecheckResult.fail(instanceId, "INCOMPATIBLE",
                        "在途节点类型已变更: " + nodeKey + " (" + srcNode.nodeType() + " → " + tgtNode.nodeType() + ")");
            }
            if (srcNode != null && tgtNode.nodeType() == NodeType.APPROVAL && st == TokenState.ACTIVE) {
                if (srcNode.signStrategyType() != tgtNode.signStrategyType()
                        || Double.compare(srcNode.percentageThreshold(), tgtNode.percentageThreshold()) != 0) {
                    return PrecheckResult.fail(instanceId, "INCOMPATIBLE",
                            "在途审批节点签核策略/比例阈值已变更，拒绝破坏会签计数: " + nodeKey);
                }
            }
            if (tgtNode.nodeType() == NodeType.JOIN_GATEWAY
                    || tgtNode.nodeType() == NodeType.PARALLEL_GATEWAY
                    || tgtNode.nodeType() == NodeType.INCLUSIVE_GATEWAY) {
                involvedGatewayKeys.add(nodeKey);
            }
        }

        // 未收敛 Fork-Join 拓扑安全拦截（DB 基线叠加 PendingChangeStore 覆盖层）
        if (hasMidConvergenceForkJoin(instanceId, hasJoiningToken, involvedGatewayKeys, sourceCompiled, targetCompiled)) {
            return PrecheckResult.fail(instanceId, "INCOMPATIBLE",
                    "实例处于未收敛并行/包容汇聚区间且网关拓扑已变更");
        }

        // 异步激活意图拦截
        if (activationIntentMapper != null) {
            List<ActivationIntentEntity> pendingIntents =
                    activationIntentMapper.selectPendingByInstance(instanceId, LocalDateTime.now().plusYears(10), 10);
            if (pendingIntents != null && !pendingIntents.isEmpty()) {
                return PrecheckResult.fail(instanceId, "INCOMPATIBLE", "实例存在待执行的异步激活意图");
            }
        }

        // 活跃子流程关系拦截
        if (subProcessRelationMapper != null) {
            List<SubProcessRelationEntity> rels = subProcessRelationMapper.findByParentInstance(instanceId);
            for (SubProcessRelationEntity rel : rels) {
                if (rel.getStatus() != null && TERMINAL_RELATION_STATUSES.contains(rel.getStatus().toUpperCase())) {
                    continue;
                }
                String parentKey = rel.getParentNodeDefKey();
                ExecutionGraphNode sNode = parentKey == null ? null : sourceCompiled.graph().nodes().get(parentKey);
                ExecutionGraphNode tNode = parentKey == null ? null : targetCompiled.graph().nodes().get(parentKey);
                if (tNode == null || tNode.nodeType() != NodeType.SUBPROCESS) {
                    return PrecheckResult.fail(instanceId, "INCOMPATIBLE",
                            "活跃子流程所属节点在目标版本中已被删除或改类型: " + parentKey);
                }
                SubProcessNodeConfig sCfg = sNode == null ? null : sNode.subProcessConfig();
                SubProcessNodeConfig tCfg = tNode.subProcessConfig();
                if (sCfg != null && tCfg != null && (
                        sCfg.completionCondition() != tCfg.completionCondition()
                                || sCfg.requiredCount() != tCfg.requiredCount()
                                || sCfg.waitForCompletion() != tCfg.waitForCompletion()
                                || sCfg.onErrorPolicy() != tCfg.onErrorPolicy())) {
                    return PrecheckResult.fail(instanceId, "INCOMPATIBLE",
                            "活跃子流程节点完成/异常策略已变更: " + parentKey);
                }
            }
        }

        // 动态退回路由与指派目标存在性检查
        if (returnRouteStateMapper != null) {
            for (ReturnRouteStateEntity route : returnRouteStateMapper.selectActiveByInstanceId(instanceId)) {
                if (route.getReturnToNodeKey() != null && !targetCompiled.graph().nodes().containsKey(route.getReturnToNodeKey())) {
                    return PrecheckResult.fail(instanceId, "INCOMPATIBLE",
                            "活跃退回路由目标节点在目标版本中不存在: " + route.getReturnToNodeKey());
                }
                if (route.getReturnFromNodeKey() != null && !targetCompiled.graph().nodes().containsKey(route.getReturnFromNodeKey())) {
                    return PrecheckResult.fail(instanceId, "INCOMPATIBLE",
                            "活跃退回直送源节点在目标版本中不存在: " + route.getReturnFromNodeKey());
                }
            }
        }
        if (nodeDesignationMapper != null) {
            for (NodeDesignationEntity d : nodeDesignationMapper.selectByInstanceId(instanceId)) {
                if (d.getTargetNodeKey() != null && !targetCompiled.graph().nodes().containsKey(d.getTargetNodeKey())) {
                    return PrecheckResult.fail(instanceId, "INCOMPATIBLE",
                            "已配置的动态指派目标节点在目标版本中不存在: " + d.getTargetNodeKey());
                }
            }
        }
        return new PrecheckResult(view, allTokens, null);
    }

    private boolean hasMidConvergenceForkJoin(Long instanceId,
                                              boolean hasJoiningToken,
                                              Set<String> involvedGatewayKeys,
                                              CompiledDefinition sourceCompiled,
                                              CompiledDefinition targetCompiled) {
        Set<Long> activeForkTokens = new LinkedHashSet<>();
        if (forkGroupMapper != null) {
            for (ForkGroupEntity fg : forkGroupMapper.selectAll()) {
                if (Objects.equals(instanceId, fg.getInstanceId())) {
                    activeForkTokens.add(fg.getForkTokenId());
                }
            }
        }
        Set<String> activeJoinKeys = new LinkedHashSet<>();
        if (joinArrivalMapper != null) {
            for (JoinArrivalEntity ja : joinArrivalMapper.selectAll()) {
                if (Objects.equals(instanceId, ja.getInstanceId()) && ja.getJoinNodeKey() != null) {
                    activeJoinKeys.add(ja.getJoinNodeKey());
                }
            }
        }
        if (pendingChangeStore != null) {
            for (var cs : pendingChangeStore.getAll(instanceId)) {
                cs.getForkGroupChanges().forEach(c -> activeForkTokens.add(c.forkTokenId()));
                cs.getForkGroupRemovals().forEach(r -> activeForkTokens.remove(r.forkTokenId()));
                cs.getJoinArrivals().forEach(j -> { if (j.joinNodeKey() != null) activeJoinKeys.add(j.joinNodeKey()); });
                cs.getJoinArrivalRemovals().forEach(r -> { if (r.joinNodeKey() != null) activeJoinKeys.remove(r.joinNodeKey()); });
            }
        }
        if (!hasJoiningToken && activeForkTokens.isEmpty() && activeJoinKeys.isEmpty()) {
            return false;
        }
        // 存在未收敛状态时，检查所有涉及的 Join 与 Fork 节点在 v2 中是否保持相同依赖与出边拓扑
        Set<String> checkKeys = new LinkedHashSet<>(activeJoinKeys);
        checkKeys.addAll(involvedGatewayKeys);
        checkKeys.addAll(sourceCompiled.joinDependencies().keySet());
        for (String key : checkKeys) {
            ExecutionGraphNode sNode = sourceCompiled.graph().nodes().get(key);
            ExecutionGraphNode tNode = targetCompiled.graph().nodes().get(key);
            if (sNode == null) {
                continue;
            }
            if (tNode == null || sNode.nodeType() != tNode.nodeType()) {
                return true;
            }
            if (sNode.nodeType() == NodeType.JOIN_GATEWAY) {
                JoinDependency sJoin = sourceCompiled.joinDependencies().get(key);
                JoinDependency tJoin = targetCompiled.joinDependencies().get(key);
                if (!Objects.equals(sJoin, tJoin)) {
                    return true;
                }
            }
            if (sNode.nodeType() == NodeType.PARALLEL_GATEWAY || sNode.nodeType() == NodeType.INCLUSIVE_GATEWAY) {
                Set<String> sOut = RouteTableReader.outgoing(key, sourceCompiled.routeTable()).stream()
                        .map(Edge::targetNodeKey).collect(Collectors.toCollection(LinkedHashSet::new));
                Set<String> tOut = RouteTableReader.outgoing(key, targetCompiled.routeTable()).stream()
                        .map(Edge::targetNodeKey).collect(Collectors.toCollection(LinkedHashSet::new));
                if (!sOut.equals(tOut)) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * 方法说明：按 5 步优先级计算目标版本缺失变量回填计划：
     * ① 当前 form_data head → ② v2 表单 COMPUTED 重算 → ③ v2 表单字段默认值 → ④ v2 流程 variableDefaults → ⑤ pendingBackfillVars。
     */
    private BackfillPlan computeBackfillPlan(String tenantId,
                                             Long instanceId,
                                             WorkflowInstanceView currentView,
                                             CompiledDefinition sourceCompiled,
                                             CompiledDefinition targetCompiled,
                                             boolean stageRevisionIfChanged,
                                             Long operatorId) {
        Map<String, Object> existingVars = submitter.resolveVariablesForRecall(instanceId);
        Set<String> neededRoots = new LinkedHashSet<>(targetCompiled.usedVariableRoots());
        Set<String> missingRoots = new LinkedHashSet<>();
        for (String root : neededRoots) {
            if (!existingVars.containsKey(root) || existingVars.get(root) == null) {
                missingRoots.add(root);
            }
        }
        if (currentView.pendingBackfillVars() != null) {
            for (String prev : currentView.pendingBackfillVars()) {
                if (!existingVars.containsKey(prev) || existingVars.get(prev) == null) {
                    missingRoots.add(prev);
                }
            }
        }
        if (missingRoots.isEmpty()) {
            return new BackfillPlan(Map.of(), List.of(), null, null, 0, null);
        }

        // 加载当前温层表单快照
        FormDataService.HeadSnapshot head = formDataService == null ? null : formDataService.resolveCurrentHead(tenantId, instanceId);
        Map<String, Object> formData = (head == null || formDataService == null)
                ? Map.of() : formDataService.loadRevisionData(tenantId, head.currentRevisionId());

        Map<String, Object> workingForm = new LinkedHashMap<>(formData);
        Map<String, FormModels.FormFieldDef> targetFieldsByKey = new LinkedHashMap<>();
        FormSchemaValidator.ValidatedFormSchema targetValidated = null;
        var tgtBinding = targetCompiled.formBinding();
        var srcBinding = sourceCompiled.formBinding();
        boolean formBindingChanged = tgtBinding.isBound() && (
                !Objects.equals(srcBinding.startFormKey(), tgtBinding.startFormKey())
                        || !Objects.equals(srcBinding.startFormVersion(), tgtBinding.startFormVersion()));

        if (tgtBinding.isBound() && formDefinitionService != null) {
            targetValidated = formDefinitionService.getCompiledSchema(
                    tenantId, tgtBinding.startFormKey(), tgtBinding.startFormVersion());
            targetFieldsByKey.putAll(targetValidated.fieldsByKey());
        } else if (head != null && formDefinitionService != null) {
            targetValidated = formDefinitionService.getCompiledSchema(
                    tenantId, head.formKey(), head.formVersion());
            targetFieldsByKey.putAll(targetValidated.fieldsByKey());
        }

        // 优先给工作表单补入 v2 字段默认值，以便步骤 ② 的 COMPUTED 可立即依赖默认值重算
        for (FormModels.FormFieldDef f : targetFieldsByKey.values()) {
            if (f.type() != FormFieldType.VARIABLE_VIEW && f.type() != FormFieldType.COMPUTED
                    && f.defaultValue() != null
                    && (!workingForm.containsKey(f.key()) || workingForm.get(f.key()) == null)) {
                workingForm.put(f.key(), f.defaultValue());
            }
        }
        // 步骤 ②：若存在表单 Schema，按 v2 COMPUTED 规则重算（保留所有旧字段不丢失）
        Map<String, Object> recomputedForm = workingForm;
        boolean formMutated = false;
        if (targetValidated != null && !workingForm.isEmpty()) {
            recomputedForm = FormPayloadEvaluator.normalizeAndCompute(targetValidated, workingForm);
            for (String computedKey : targetValidated.computedOrder()) {
                if (!Objects.equals(formData.get(computedKey), recomputedForm.get(computedKey))) {
                    formMutated = true;
                }
            }
        }

        Map<String, Object> backfilled = new LinkedHashMap<>();
        List<String> pending = new ArrayList<>();
        Set<String> stagedChangedFields = new LinkedHashSet<>();
        Map<String, Object> v2Defaults = targetCompiled.variableDefaults();

        for (String root : missingRoots) {
            Object resolved = null;
            // ① 当前 form_data head 已有字段值（或投影后的子表字段）
            if (formData.containsKey(root) && formData.get(root) != null) {
                resolved = FormSubmissionCoordinator.projectRootOrKeep(root, formData.get(root), targetCompiled);
            }
            // ② v2 COMPUTED 重算结果
            if (resolved == null && targetValidated != null && targetValidated.computedOrder().contains(root)) {
                Object compVal = recomputedForm.get(root);
                if (compVal != null) {
                    resolved = compVal;
                    stagedChangedFields.add(root);
                }
            }
            // ③ v2 表单字段默认值
            if (resolved == null) {
                FormModels.FormFieldDef f = targetFieldsByKey.get(root);
                if (f != null && f.defaultValue() != null) {
                    resolved = f.defaultValue();
                    stagedChangedFields.add(root);
                }
            }
            // ④ v2 流程 variableDefaults
            if (resolved == null && v2Defaults.containsKey(root) && v2Defaults.get(root) != null) {
                resolved = v2Defaults.get(root);
            }
            if (resolved != null) {
                backfilled.put(root, resolved);
            } else {
                // ⑤ 仍无法确定：保持 null，写入 pendingBackfillVars 提示后续可编辑节点补录
                pending.add(root);
            }
        }

        // 若绑定表单版本变更或重算产生了新计算字段，暂存一条迁移后的不可变修订（保留全部旧字段）
        Long stagedRevId = null;
        String stagedFormKey = null;
        int stagedFormVer = 0;
        Long prevRevId = head == null ? null : head.currentRevisionId();
        if (stageRevisionIfChanged && formDataService != null && (formBindingChanged || formMutated)) {
            if (tgtBinding.isBound()) {
                stagedFormKey = tgtBinding.startFormKey();
                stagedFormVer = tgtBinding.startFormVersion() != null ? tgtBinding.startFormVersion()
                        : formDefinitionService.getByKey(stagedFormKey, null).version();
            } else if (head != null) {
                stagedFormKey = head.formKey();
                stagedFormVer = head.formVersion();
            }
            if (stagedFormKey != null) {
                stagedRevId = formDataService.stageRevision(
                        tenantId, instanceId, stagedFormKey, stagedFormVer,
                        prevRevId, recomputedForm, stagedChangedFields,
                        null, "DEFINITION_UPGRADE", operatorId);
            }
        }
        return new BackfillPlan(backfilled, pending, stagedRevId, stagedFormKey, stagedFormVer, prevRevId);
    }

    private CompiledDefinition loadOrCompile(ProcessDefinitionEntity entity) {
        if (definitionRegistry != null) {
            var cached = definitionRegistry.find(entity.getId(), entity.getVersion());
            if (cached.isPresent()) {
                return cached.get();
            }
        }
        return compiler.compileArtifacts(entity.getDefinitionJson());
    }

    private UpgradeJobView toJobView(DefinitionUpgradeJobEntity e) {
        List<InstanceUpgradeItemResult> items = List.of();
        if (e.getResultsJson() != null && !e.getResultsJson().isBlank()) {
            try {
                items = objectMapper.readValue(e.getResultsJson(), new TypeReference<>() { });
            } catch (Exception ignored) {
                items = List.of();
            }
        }
        return new UpgradeJobView(e.getId(), e.getJobKey(), e.getSourceDefId(), e.getSourceVersion(),
                e.getTargetDefId(), e.getTargetVersion(), e.isDryRun(), e.getStatus(),
                e.getTotalCount(), e.getSucceededCount(), e.getFailedCount(), e.getIncompatibleCount(),
                items, e.getCreatedAt(), e.getFinishedAt());
    }

    private String writeJson(Object value) {
        try {
            return objectMapper.writeValueAsString(value);
        } catch (Exception error) {
            return "[]";
        }
    }

    private record PrecheckResult(WorkflowInstanceView instanceView,
                                  List<ExecutionToken> allTokens,
                                  InstanceUpgradeItemResult errorItem) {
        static PrecheckResult fail(Long instanceId, String status, String reason) {
            return new PrecheckResult(null, List.of(),
                    new InstanceUpgradeItemResult(instanceId, status, reason, List.of(), List.of()));
        }
    }

    private record BackfillPlan(Map<String, Object> backfilledVariables,
                                List<String> pendingBackfillVars,
                                Long stagedRevisionId,
                                String stagedFormKey,
                                int stagedFormVersion,
                                Long previousRevisionId) {
    }
}
