/** 模块说明：子流程（独立实例模式）生命周期协调器，负责启动编排、完成回调、条件判定与变量回写。 */
package com.workflow.runtime.subprocess;

import com.workflow.api.dto.Command;
import com.workflow.changeset.ChangeSet;
import com.workflow.changeset.EventChange;
import com.workflow.changeset.SubProcessRelationChange;
import com.workflow.common.enums.ActionType;
import com.workflow.common.enums.NodeType;
import com.workflow.common.enums.SubProcessCompletionCondition;
import com.workflow.common.enums.SubProcessErrorPolicy;
import com.workflow.definition.model.CompiledDefinition;
import com.workflow.definition.model.SubProcessNodeConfig;
import com.workflow.definition.registry.ProcessDefinitionRegistry;
import com.workflow.definition.repository.ProcessDefinitionRepository;
import com.workflow.instance.StartSubProcessRequest;
import com.workflow.instance.WorkflowInstanceRepository;
import com.workflow.instance.WorkflowInstanceService;
import com.workflow.instance.WorkflowInstanceView;
import com.workflow.persistence.entity.ProcessDefinitionEntity;
import com.workflow.persistence.entity.SubProcessRelationEntity;
import com.workflow.persistence.mapper.FormVariableMapper;
import com.workflow.persistence.mapper.SubProcessRelationMapper;
import com.workflow.runtime.node.RouteTableReader;
import com.workflow.runtime.model.ExecutionToken;
import com.workflow.runtime.model.TokenState;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.LongSupplier;
import com.workflow.resolver.CommandResolver;
import com.workflow.changeset.SubProcessLaunchChange;
import com.workflow.common.VariableCodec;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Locale;
import java.util.Set;
import com.workflow.common.NodeIdCodec;
import java.util.concurrent.ScheduledExecutorService;
import com.workflow.runtime.ownership.ShardOwnership;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;


/**
 * 子流程生命周期协调器：SubProcessNodeExecutor 保持纯净，所有 I/O 编排集中在本类，
 * 沿父流程 ChangeSet 边界完成以下动作：
 *
 * 1. 启动编排（prepareLaunches / launchChildren）：
 *    - 父流程到达子流程节点后，解析目标流程 key（静态配置或 SubProcessResolver SPI）；
 *    - 深度超限/解析失败在 WAL 之前抛错，拒绝父命令，不产生孤儿挂起；
 *    - 子流程实例 ID 预生成，父子关系随父流程 ChangeSet 同批落库；
 *    - WAL 确认后逐个启动子流程实例（新实例无顺序依赖，直跑不占父分片 Worker）。
 * 2. 完成回调（prepareResume）：子流程终态经事件 Outbox 转成 SUB_PROCESS_RESUME 命令，
 *    按完成条件（ALL/ANY/M_OF_N）与异常策略（WAIT/CONTINUE/TERMINATE_PARENT）计算
 *    父流程去向，并叠加变量回写；
 * 3. 终态事件（maybeEmitCompletionEvent）：子流程实例进入终态时发出 SUB_PROCESS_COMPLETED
 *    事件（与终态 ChangeSet 同批落库，事件 Outbox 保证重启后不丢）；
 * 4. 启动恢复（reconcileOrphans）：扫描"关系已落库但子实例未创建"的孤儿记录并补启动。
 */
public class SubProcessCoordinator implements AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(SubProcessCoordinator.class);

    /** 子流程完成回调事件类型，随子流程终态 ChangeSet 写入事件 Outbox。 */
    public static final String EVENT_SUB_PROCESS_COMPLETED = "SUB_PROCESS_COMPLETED";
    /** SUB_PROCESS_RESUME 命令 extra 中携带的子流程实例 ID。 */
    public static final String EXTRA_CHILD_INSTANCE_ID = "childInstanceId";
    /** SUB_PROCESS_RESUME 命令 extra 中携带的子流程终态（COMPLETED/TERMINATED/FAILED）。 */
    public static final String EXTRA_CHILD_STATUS = "childStatus";
    /** SUB_PROCESS_RESUME 命令 extra 中携带的触发事件 LSN（用于撤回复活后拦截陈旧回调）。 */
    public static final String EXTRA_CHILD_TRIGGER_LSN = "subProcessTriggerLsn";
    /** 协调器预置：条件满足后父流程应移动到的下一节点 key。 */
    public static final String EXTRA_MOVE_TO = "subProcessMoveTo";
    /** 协调器预置：异常策略要求父流程整体终止。 */
    public static final String EXTRA_TERMINATE_PARENT = "subProcessTerminateParent";
    /** 子流程退回/跳转到主流程：子实例终态事件携带、恢复命令透传的"父流程目标节点 key"。
     *  存在时父 Token 直接移动到该节点（显式控制流，不受完成条件影响）。 */
    public static final String EXTRA_PARENT_RETURN_TARGET = "parentTargetNodeKey";
    /** 内部级联取消标记：父流程因 ANY/M_OF_N 放行而自动取消兄弟子流程时，抑制多余的 SUB_PROCESS_COMPLETED 回调。 */
    public static final String EXTRA_SUPPRESS_COMPLETION_EVENT = "suppressSubProcessCompletionEvent";

    private static final TypeReference<List<String>> STRING_LIST_TYPE = new TypeReference<>() {
    };

    /** 子流程恢复重试：关系未落库（异步刷盘窗口）导致首次恢复找不到父子关系时，
     *  按退避间隔重新投递恢复命令，最多 MAX_RESUME_RETRIES 次；超限才放弃并记 ERROR。 */
    private static final int MAX_RESUME_RETRIES = 20;
    private static final long RESUME_RETRY_BASE_DELAY_MS = 150L;
    /** 恢复扫描每页大小与最大页数：键集分页遍历全表，页数上限防止异常数据下无限循环。 */
    private static final int RECONCILE_PAGE_SIZE = 200;
    private static final int MAX_RECONCILE_PAGES = 100;

    private final ProcessDefinitionRepository definitionRepository;
    private final ProcessDefinitionRegistry registry;
    private final SubProcessResolverRegistry resolverRegistry;
    private final SubProcessRelationMapper relationMapper;
    private final WorkflowInstanceRepository instanceRepository;
    private final FormVariableMapper formVariableMapper;
    private final LongSupplier instanceIdGenerator;
    private final int maxDepth;
    private final ObjectMapper objectMapper;
    private final ScheduledExecutorService resumeRetryScheduler;
    /** 独立异步守护线程池：达标放行后级联取消剩余兄弟子流程，避免在父流程分片 Worker 内同步 resolve 引发同分片自死锁。 */
    private final java.util.concurrent.ExecutorService siblingCancelExecutor;
    private WorkflowInstanceService workflowInstanceService;
    private CommandResolver commandResolver;
    /** 分片归属（可选注入）：多节点部署时恢复扫描只处理本节点归属的父实例，
     * 避免多节点同时补启动同一孤儿（重复建任务）；未注入（单节点/测试）时处理全部。 */
    private volatile ShardOwnership shardOwnership;

    /** 子流程实例 ID 集：终态判定"是否属于子流程"时先查内存，未命中才回退 DB。
     * 无子流程的业务（绝大多数实例）终态命令不再每命令一次 instance 查询。
     * Caffeine 有界 + 淘汰回退 DB（关系表为事实源，重建正确）。 */
    private final Cache<Long, Boolean> childInstances =
            Caffeine.newBuilder()
                    .maximumSize(100_000)
                    .build();
    /** 已确认非子流程实例的负缓存：避免重启后普通实例终态重复回源实例表/关系表。 */
    private final Cache<Long, Boolean> nonChildInstances =
            Caffeine.newBuilder()
                    .maximumSize(200_000)
                    .expireAfterWrite(java.time.Duration.ofMinutes(30))
                    .build();

    /** 已被撤回复活的“完成 WAL LSN”抑制窗：防止子流程刚撤回时，在途异步 SUB_PROCESS_COMPLETED 误唤醒父流程。 */
    private final Cache<Long, Long> suppressedCompletionLsn =
            Caffeine.newBuilder()
                    .maximumSize(100_000)
                    .expireAfterWrite(java.time.Duration.ofMinutes(30))
                    .build();
    /** 已被撤回、尚未再次到达终态的子流程实例标记（无 WAL LSN 场景或再次完成前兜底阻断旧回调）。 */
    private final Cache<Long, Boolean> revivedChildrenPendingCompletion =
            Caffeine.newBuilder()
                    .maximumSize(100_000)
                    .expireAfterWrite(java.time.Duration.ofMinutes(30))
                    .build();
    private volatile com.workflow.runtime.cache.NodeStateContainerManager nodeStateContainerManager;
    private volatile com.workflow.runtime.cache.PendingChangeStore pendingChangeStore;
    private volatile com.workflow.runtime.recall.RecallRecordStore recallRecordStore;

    /** 方法说明：注入协调器全部只读依赖，实例服务通过 setter 注入避免循环构造。 */
    public SubProcessCoordinator(
            ProcessDefinitionRepository definitionRepository,
            ProcessDefinitionRegistry registry,
            SubProcessResolverRegistry resolverRegistry,
            SubProcessRelationMapper relationMapper,
            WorkflowInstanceRepository instanceRepository,
            FormVariableMapper formVariableMapper,
            LongSupplier instanceIdGenerator,
            int maxDepth,
            ObjectMapper objectMapper) {
        this.definitionRepository = definitionRepository;
        this.registry = registry;
        this.resolverRegistry = resolverRegistry;
        this.relationMapper = relationMapper;
        this.instanceRepository = instanceRepository;
        this.formVariableMapper = formVariableMapper;
        this.instanceIdGenerator = instanceIdGenerator;
        this.maxDepth = Math.max(1, maxDepth);
        this.objectMapper = objectMapper == null ? tools.jackson.databind.json.JsonMapper.builder().findAndAddModules().build() : objectMapper;
        // 恢复重试调度器：daemon 单线程，仅用于"关系未落库"的重试投递，不阻塞分片 Worker
        this.resumeRetryScheduler = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "subprocess-resume-retry");
            thread.setDaemon(true);
            return thread;
        });
        this.siblingCancelExecutor = Executors.newFixedThreadPool(2, new java.util.concurrent.ThreadFactory() {
            private final java.util.concurrent.atomic.AtomicInteger seq = new java.util.concurrent.atomic.AtomicInteger();
            /** 方法说明：创建带递增序号命名的守护线程用于异步取消兄弟子流程。 */
            @Override
            public Thread newThread(Runnable r) {
                Thread t = new Thread(r, "subprocess-sibling-cancel-" + seq.incrementAndGet());
                t.setDaemon(true);
                return t;
            }
        });
    }

    /** 方法说明：优雅关闭恢复重试调度器（应用停机时调用；daemon 线程不阻塞 JVM，但显式关闭更干净）。 */
    @Override
    public void close() {
        resumeRetryScheduler.shutdownNow();
        log.info("子流程恢复重试调度器已关闭");
        siblingCancelExecutor.shutdownNow();
    }

    /** 方法说明：注入流程实例服务，用于启动子流程实例（setter 注入打破循环依赖）。 */
    public void setWorkflowInstanceService(WorkflowInstanceService workflowInstanceService) {
        this.workflowInstanceService = workflowInstanceService;
    }

    /** 方法说明：注入分片归属；绑定后恢复扫描只处理本节点归属的父实例（多节点防重复补启动）。 */
    public void setShardOwnership(ShardOwnership shardOwnership) {
        this.shardOwnership = shardOwnership;
    }

    /** 方法说明：注入命令解析器，用于把恢复命令投递到父流程分片 Worker（setter 注入打破循环依赖）。 */
    public void setCommandResolver(CommandResolver commandResolver) {
        this.commandResolver = commandResolver;
    }

    /** 方法说明：注入内存节点状态管理器，用于撤回复活时识别陈旧异步完成回调。 */
    public void setNodeStateContainerManager(com.workflow.runtime.cache.NodeStateContainerManager manager) {
        this.nodeStateContainerManager = manager;
    }

    /** 方法说明：注入未刷盘变更缓存，用于异步窗口内判断子流程是否已被撤回复活。 */
    public void setPendingChangeStore(com.workflow.runtime.cache.PendingChangeStore pendingChangeStore) {
        this.pendingChangeStore = pendingChangeStore;
    }

    /** 方法说明：注入撤回台账存储，供进程重启或 Caffeine 淘汰后识别已被撤回的旧完成事件 LSN。 */
    public void setRecallRecordStore(com.workflow.runtime.recall.RecallRecordStore recallRecordStore) {
        this.recallRecordStore = recallRecordStore;
    }

    /** 方法说明：登记已启动或被撤回复活的子流程实例，保证后续再次完成时正确发出回调。 */
    public void registerChildInstance(long childInstanceId) {
        nonChildInstances.invalidate(childInstanceId);
        childInstances.put(childInstanceId, Boolean.TRUE);
    }

    /** 方法说明：登记子流程被撤回复活：保留子流程标记、抑制旧 LSN 回调并在再次终态前阻断陈旧恢复。 */
    public void markChildRevived(long childInstanceId, long completedLsn) {
        nonChildInstances.invalidate(childInstanceId);
        childInstances.put(childInstanceId, Boolean.TRUE);
        revivedChildrenPendingCompletion.put(childInstanceId, Boolean.TRUE);
        if (completedLsn > 0) {
            suppressedCompletionLsn.put(childInstanceId, completedLsn);
        }
        log.debug("登记子流程已撤回复活 childInstanceId={} suppressedLsn={}", childInstanceId, completedLsn);
    }

    /** 方法说明：登记被撤回复活的子流程旧完成 WAL LSN，阻断陈旧完成事件误唤醒父流程。 */
    public void suppressCompletion(long childInstanceId, long completedLsn) {
        revivedChildrenPendingCompletion.put(childInstanceId, Boolean.TRUE);
        if (completedLsn > 0) {
            suppressedCompletionLsn.put(childInstanceId, completedLsn);
        }
        log.debug("登记子流程旧终态完成回调抑制 childInstanceId={} suppressedLsn={}", childInstanceId, completedLsn);
    }

    /** 方法说明：失败回滚时清理登记的抑制 LSN，避免误伤后续正常完成回调。 */
    public void clearSuppressedCompletion(long childInstanceId, long completedLsn) {
        revivedChildrenPendingCompletion.invalidate(childInstanceId);
        suppressedCompletionLsn.asMap().remove(childInstanceId, completedLsn);
    }

    /** 方法说明：综合复活标记、抑制 LSN、未刷盘撤回关系、已取消子实例与撤回台账判断旧完成回调是否应丢弃。 */
    private boolean isCompletionSuppressed(Long parentInstanceId, Long childInstanceId, Long triggerLsn,
                                           String childStatus, String parentReturnTarget) {
        if (revivedChildrenPendingCompletion.getIfPresent(childInstanceId) != null) {
            return true;
        }
        Long suppressed = suppressedCompletionLsn.getIfPresent(childInstanceId);
        if (suppressed != null && suppressed > 0 && triggerLsn != null && triggerLsn <= suppressed) {
            return true;
        }
        if (isRelationRecalledInPending(parentInstanceId, childInstanceId)) {
            return true;
        }
        // 仅当收到旧的 COMPLETED 回调（且非显式跨流程跳审/退回父节点）而子实例实际已被取消时才抑制；
        // 子流程自身执行 JUMP_TO_NODE(->CANCELED) 跳回主流程或用户手动 WITHDRAW 时 childStatus 为 TERMINATED，
        // 不得被误判为“父撤回取消的旧完成回调”。
        boolean hasParentReturnTarget = parentReturnTarget != null && !parentReturnTarget.isBlank();
        if (!hasParentReturnTarget
                && "COMPLETED".equalsIgnoreCase(childStatus)
                && isChildCurrentlyCanceled(childInstanceId)) {
            return true;
        }
        // 跨进程重启/Caffeine 淘汰兜底：回源撤回台账校验该 triggerLsn 是否属于已撤回的旧完成周期
        return recallRecordStore != null
                && triggerLsn != null
                && triggerLsn > 0
                && recallRecordStore.isCompletionLsnRecalled(childInstanceId, triggerLsn);
    }

    /** 检查父实例尚未刷盘的变更中该子流程关系最新状态是否为 RECALLED（防异步窗口内被误恢复）。 */
    private boolean isRelationRecalledInPending(Long parentInstanceId, Long childInstanceId) {
        if (pendingChangeStore == null || parentInstanceId == null || childInstanceId == null) {
            return false;
        }
        List<ChangeSet> pending = pendingChangeStore.getAll(parentInstanceId);
        for (int i = pending.size() - 1; i >= 0; i--) {
            List<SubProcessRelationChange> relChanges = pending.get(i).getSubProcessRelationChanges();
            for (int j = relChanges.size() - 1; j >= 0; j--) {
                SubProcessRelationChange rel = relChanges.get(j);
                if (Objects.equals(childInstanceId, rel.childInstanceId())) {
                    return "RECALLED".equalsIgnoreCase(rel.status());
                }
            }
        }
        return false;
    }

    /** 叠加父实例 PendingChangeStore 中尚未刷盘的子流程关系变更，避免撤回恢复(COMPENSATED_CREATED/REOPENED)窗口内读到旧 DB 状态 RECALLED。 */
    private String resolveEffectiveRelationStatus(Long parentInstanceId, SubProcessRelationEntity relation) {
        String effective = relation == null ? null : relation.getStatus();
        if (pendingChangeStore == null || parentInstanceId == null || relation == null
                || relation.getChildInstanceId() == null) {
            return effective;
        }
        Long childId = relation.getChildInstanceId();
        for (ChangeSet cs : pendingChangeStore.getAll(parentInstanceId)) {
            for (SubProcessRelationChange relChange : cs.getSubProcessRelationChanges()) {
                if (Objects.equals(childId, relChange.childInstanceId())) {
                    if ("REOPENED".equalsIgnoreCase(relChange.status())
                            || "COMPENSATED_CREATED".equalsIgnoreCase(relChange.status())) {
                        effective = "CREATED";
                    } else if (relChange.status() != null) {
                        effective = relChange.status();
                    }
                }
            }
        }
        return effective;
    }

    /** 方法说明：按内存节点状态、未刷盘实例状态变更、数据库实例视图顺序判断子实例当前是否为 CANCELED。 */
    private boolean isChildCurrentlyCanceled(Long childInstanceId) {
        if (childInstanceId == null) {
            return false;
        }
        if (nodeStateContainerManager != null) {
            Optional<String> holderStatus = nodeStateContainerManager.status(childInstanceId);
            if (holderStatus.isPresent()) {
                return "CANCELED".equalsIgnoreCase(holderStatus.get());
            }
        }
        if (pendingChangeStore != null) {
            List<ChangeSet> pending = pendingChangeStore.getAll(childInstanceId);
            for (int i = pending.size() - 1; i >= 0; i--) {
                var sc = pending.get(i).getInstanceStatusChange();
                if (sc != null && sc.newStatus() != null) {
                    return "CANCELED".equalsIgnoreCase(sc.newStatus());
                }
            }
        }
        if (instanceRepository != null) {
            return instanceRepository.findById(childInstanceId)
                    .map(WorkflowInstanceView::status)
                    .map("CANCELED"::equalsIgnoreCase)
                    .orElse(false);
        }
        return false;
    }

    // ==================== 启动编排 ====================

    /**
     * 方法说明：父流程 ChangeSet 持久化前落实子流程启动意图：
     * 解析目标 key、校验深度、预生成子实例 ID、登记 CREATED 关系并把父 Token 置为挂起。
     *
     * @return 待 WAL 确认后逐个启动的子流程发起请求；解析结果为空（动态解析器返回 0 个 key）
     *         时按"本次不启动，父流程直接继续"处理，由 launchChildren 提交推进命令。
     */
    public List<StartSubProcessRequest> prepareLaunches(
            ChangeSet changeSet, ExecutionToken parentToken, WorkflowInstanceView parentView,
            Map<String, Object> parentVariables) {
        List<StartSubProcessRequest> pending = new ArrayList<>();
        // 汇总父 Token、本次变更快照与启动意图，按 tokenId 定位触发分支
        Map<Long, ExecutionToken> tokenById = new LinkedHashMap<>();
        if (parentToken != null) {
            tokenById.put(parentToken.tokenId(), parentToken);
        }
        for (ExecutionToken snapshot : changeSet.getTokenSnapshots()) {
            if (snapshot != null) {
                tokenById.put(snapshot.tokenId(), snapshot);
            }
        }
        Set<Long> waitingTokenIds = new LinkedHashSet<>();
        // 逐个启动意图解析目标定义、校验嵌套深度并预生成子实例 ID
        for (SubProcessLaunchChange launch : changeSet.getSubProcessLaunches()) {
            ExecutionToken targetToken = resolveLaunchToken(launch, tokenById, parentToken);
            if (targetToken == null) {
                throw new IllegalStateException("无法定位子流程所属 Token nodeKey=" + launch.nodeDefKey());
            }
            long targetTokenId = targetToken.tokenId();
            long targetNodeId = nodeIdFor(targetTokenId, launch.nodeDefKey());
            CompiledDefinition definition = resolveDefinition(parentView);
            if (definition == null) {
                throw new IllegalStateException("父流程定义未注册 processDefId=" + parentView.processDefId());
            }
            SubProcessNodeConfig config = definition.graph().node(launch.nodeDefKey())
                    .map(node -> node.subProcessConfig())
                    .orElse(null);
            if (config == null || !config.isInstanceMode()) {
                throw new IllegalStateException(
                        "子流程节点未配置独立实例模式 nodeKey=" + launch.nodeDefKey());
            }
            // 动态解析器优先，未配置时使用静态 keys
            List<String> keys = resolveKeys(config, launch.nodeDefKey(), parentView, parentVariables);
            int childDepth = parentView.subProcessDepth() + 1;
            // 深度超限在写入 WAL 前拒绝，避免产生孤儿挂起
            if (childDepth > maxDepth) {
                throw new IllegalArgumentException("子流程嵌套深度超过上限 maxDepth=" + maxDepth
                        + " nodeKey=" + launch.nodeDefKey());
            }
            for (String key : keys) {
                ProcessDefinitionEntity target = resolveTargetDefinition(key);
                long childInstanceId = instanceIdGenerator.getAsLong();
                changeSet.addSubProcessRelationChange(SubProcessRelationChange.created(
                        childInstanceId,
                        parentView.instanceId(),
                        targetTokenId,
                        targetNodeId,
                        launch.nodeDefKey(),
                        target.getId(),
                        target.getVersion(),
                        key,
                        config.completionCondition(),
                        config.requiredCount(),
                        config.onErrorPolicy(),
                        config.writebackVariables()));
                pending.add(new StartSubProcessRequest(
                        childInstanceId, target.getId(), target.getVersion(), parentView.startedBy(),
                        parentVariables, parentView.instanceId(), targetTokenId,
                        targetNodeId,
                        launch.nodeDefKey(), childDepth));
            }
            // 仅当本次确实产生子实例且配置为同步等待（阻塞主流程）时，才将该分支 Token 置为 WAITING
            if (!keys.isEmpty() && config.waitForCompletion()) {
                waitingTokenIds.add(targetTokenId);
            }
        }
        // 只将真正进入 SUBPROCESS 节点的分支 Token 置 WAITING；绝不误伤同一批并行的审批分支
        for (Long waitingTokenId : waitingTokenIds) {
            ExecutionToken token = tokenById.get(waitingTokenId);
            if (token != null) {
                changeSet.addTokenSnapshot(token.withTokenState(TokenState.WAITING));
            }
        }
        return pending;
    }

    /** 按启动意图携带的 tokenId 精确定位触发子流程的分支 Token；兼容旧 2 参意图按当前节点 key 回退匹配。 */
    private static ExecutionToken resolveLaunchToken(
            SubProcessLaunchChange launch, Map<Long, ExecutionToken> tokenById, ExecutionToken fallback) {
        if (launch.tokenId() != null) {
            ExecutionToken exact = tokenById.get(launch.tokenId());
            if (exact != null) {
                return exact;
            }
        }
        ExecutionToken leafMatch = null;
        ExecutionToken anyMatch = null;
        for (ExecutionToken candidate : tokenById.values()) {
            if (launch.nodeDefKey().equals(candidate.currentNodeKey())) {
                if (anyMatch == null) {
                    anyMatch = candidate;
                }
                if (candidate.childTokenIds() == null || candidate.childTokenIds().isEmpty()) {
                    leafMatch = candidate;
                    break;
                }
            }
        }
        return leafMatch != null ? leafMatch : (anyMatch != null ? anyMatch : fallback);
    }

    /**
     * 方法说明：父流程 WAL 确认后启动全部子流程实例；单个子实例启动失败时把关系置 FAILED
     * 并立即通知父流程按异常策略处理，避免父流程永久挂起。
     */
    public void launchChildren(List<StartSubProcessRequest> pending) {
        for (StartSubProcessRequest request : pending) {
            nonChildInstances.invalidate(request.instanceId());
            childInstances.put(request.instanceId(), Boolean.TRUE);
            try {
                if (workflowInstanceService == null) {
                    throw new IllegalStateException("WorkflowInstanceService 未注入，无法启动子流程");
                }
                workflowInstanceService.startSubProcessInstance(request);
                log.info("子流程实例启动完成 childInstanceId={} parentInstanceId={} processDefId={}",
                        request.instanceId(), request.parentInstanceId(), request.processDefId());
            } catch (RuntimeException error) {
                log.error("子流程实例启动失败 childInstanceId={} parentInstanceId={} processDefId={}",
                        request.instanceId(), request.parentInstanceId(), request.processDefId(), error);
                markFailedAndNotifyParent(request, error.getMessage());
            }
        }
    }

    /** 方法说明：子实例启动失败时直接置关系 FAILED（补偿动作，不阻塞父流程）并回调父流程。 */
    private void markFailedAndNotifyParent(StartSubProcessRequest request, String reason) {
        try {
            relationMapper.markTerminal(request.instanceId(), "FAILED", LocalDateTime.now());
            Command resume = new Command();
            resume.setAction(ActionType.SUB_PROCESS_RESUME);
            resume.setInstanceId(request.parentInstanceId());
            resume.setNodeId(request.parentActivityId());
            resume.setTokenId(request.parentTokenId());
            resume.setCommandId("sub-resume-failed-" + request.instanceId());
            resume.getExtra().put(EXTRA_CHILD_INSTANCE_ID, request.instanceId());
            resume.getExtra().put(EXTRA_CHILD_STATUS, "FAILED");
            resume.getExtra().put("subProcessFailureReason", reason);
            submitResume(resume);
        } catch (RuntimeException notifyError) {
            log.error("子流程启动失败后的回调父流程动作失败 childInstanceId={} parentInstanceId={}",
                    request.instanceId(), request.parentInstanceId(), notifyError);
        }
    }

    /** 方法说明：把恢复命令提交到父流程分片 Worker（内部命令，路由信息已齐全）。 */
    public void submitResume(Command resume) {
        if (commandResolver == null) {
            log.warn("协调器未注入命令解析器，跳过恢复命令提交 commandId={}", resume.getCommandId());
            return;
        }
        commandResolver.resolve(resume);
    }

    /** 恢复命令 extra 中的重试计数字段（内部约定）。 */
    private static final String RETRY_COUNT_KEY = "subProcessResumeRetryCount";

    /** 方法说明：读取恢复命令当前重试次数（缺省 0）。 */
    private int retryAttempt(Command command) {
        Object raw = command.getExtra().get(RETRY_COUNT_KEY);
        return raw instanceof Number number ? number.intValue() : 0;
    }

    /** 方法说明：关系未落库时安排延迟重试——重建恢复命令（新 commandId 避开幂等守卫），
     *  按退避间隔投递到父流程分片；超限记录 ERROR（父流程保持 WAITING，可人工介入）。 */
    private void scheduleResumeRetry(Command original, int attempt) {
        if (attempt >= MAX_RESUME_RETRIES) {
            log.error("子流程恢复重试耗尽，父流程保持等待需人工处理 childInstanceId={} parentInstanceId={}",
                    original.getExtra().get(EXTRA_CHILD_INSTANCE_ID), original.getInstanceId());
            return;
        }
        long delay = RESUME_RETRY_BASE_DELAY_MS * (attempt + 1);
        String callerTenant = com.workflow.tenant.TenantContext.currentOrLegacy();
        resumeRetryScheduler.schedule(() -> {
            try (com.workflow.tenant.TenantContext.Scope ignored =
                         com.workflow.tenant.TenantContext.open(callerTenant)) {
                Command retry = new Command();
                retry.setAction(ActionType.SUB_PROCESS_RESUME);
                retry.setInstanceId(original.getInstanceId());
                retry.setNodeId(original.getNodeId());
                retry.setTokenId(original.getTokenId());
                retry.setCommandId("sub-resume-retry-" + original.getInstanceId() + "-" + (attempt + 1));
                retry.getExtra().putAll(original.getExtra());
                retry.getExtra().put(RETRY_COUNT_KEY, attempt + 1);
                submitResume(retry);
            } catch (RuntimeException error) {
                log.error("子流程恢复重试投递失败 childInstanceId={} attempt={}",
                        original.getExtra().get(EXTRA_CHILD_INSTANCE_ID), attempt + 1, error);
            }
        }, delay, TimeUnit.MILLISECONDS);
    }

    // ==================== 完成回调 ====================

    /** 恢复决策：条件是否满足、父流程去向、待持久化的关系终态、变量回写，以及需级联取消的剩余兄弟子流程。 */
    public record ResumeDecision(
            SubProcessRelationChange terminalRelation,
            String moveTo,
            boolean terminateParent,
            Map<String, Object> writebackVariables,
            List<SubProcessRelationChange> canceledSiblingRelations,
            List<Long> siblingChildIdsToCancel) {

        /** 方法说明：规范化可空的待取消兄弟关系与子实例列表为不可变列表。 */
        public ResumeDecision {
            canceledSiblingRelations = canceledSiblingRelations == null ? List.of() : List.copyOf(canceledSiblingRelations);
            siblingChildIdsToCancel = siblingChildIdsToCancel == null ? List.of() : List.copyOf(siblingChildIdsToCancel);
        }

        /** 兼容 4 参构造器（无待取消兄弟子流程）。 */
        public ResumeDecision(SubProcessRelationChange terminalRelation,
                              String moveTo,
                              boolean terminateParent,
                              Map<String, Object> writebackVariables) {
            this(terminalRelation, moveTo, terminateParent, writebackVariables, List.of(), List.of());
        }

        /** 方法说明：判断本次恢复决策是否仅更新关系终态、父流程仍需继续等待其他子流程。 */
        public boolean keepWaiting() {
            return terminalRelation != null && (moveTo == null || moveTo.isBlank()) && !terminateParent;
        }
    }

    /**
     * 方法说明：判定"子流程任务退回/跳转到主流程"——目标节点不在子定义、但存在于父定义时，
     * 返回父流程目标节点 key（子实例将以终态结束并把控制权交回父流程）；否则返回 null（子流程内普通跳转）。
     */
    public String resolveParentReturnTarget(Long childInstanceId, String targetNodeKey,
                                            CompiledDefinition childDefinition) {
        if (childInstanceId == null || targetNodeKey == null || targetNodeKey.isBlank()) {
            return null;
        }
        // 目标在子定义内 → 子流程内部跳转，与主流程无关
        if (childDefinition != null && childDefinition.graph().node(targetNodeKey).isPresent()) {
            return null;
        }
        SubProcessRelationEntity relation = relationMapper.findByChildInstance(childInstanceId);
        if (relation == null || relation.getParentInstanceId() == null) {
            return null;
        }
        WorkflowInstanceView parentView = instanceRepository.findById(relation.getParentInstanceId()).orElse(null);
        if (parentView == null || parentView.processDefId() == null) {
            return null;
        }
        // 目标必须在父定义中存在，否则视为非法目标（保持原有报错路径，避免把子流程移动进未知节点）
        return registry.find(parentView.processDefId(), parentView.definitionVersion())
                .filter(parentDefinition -> parentDefinition.graph().node(targetNodeKey).isPresent())
                .map(parentDefinition -> targetNodeKey)
                .orElse(null);
    }

    /**
     * 方法说明：SUB_PROCESS_RESUME 命令调度前计算父流程去向（只读，不做任何持久化）：
     * 把完成子流程置为终态 → 按完成条件与异常策略判定 → 解析父流程下一节点 → 读取回写变量。
     */
    public ResumeDecision prepareResume(Command command, WorkflowInstanceView parentView) {
        Long childInstanceId = asLong(command.getExtra().get(EXTRA_CHILD_INSTANCE_ID));
        Long triggerLsn = asLong(command.getExtra().get(EXTRA_CHILD_TRIGGER_LSN));
        String childStatus = String.valueOf(command.getExtra().getOrDefault(EXTRA_CHILD_STATUS, "COMPLETED"));
        String parentReturnTarget = String.valueOf(
                command.getExtra().getOrDefault(EXTRA_PARENT_RETURN_TARGET, ""));
        Long parentInstanceId = parentView != null ? parentView.instanceId() : command.getInstanceId();
        if (childInstanceId != null && isCompletionSuppressed(
                parentInstanceId, childInstanceId, triggerLsn, childStatus, parentReturnTarget)) {
            log.debug("忽略已被撤回复活的子流程旧完成回调 childInstanceId={} triggerLsn={}",
                    childInstanceId, triggerLsn);
            return new ResumeDecision(null, "", false, Map.of());
        }
        SubProcessRelationEntity relation = childInstanceId == null ? null
                : relationMapper.findByChildInstance(childInstanceId);
        if (relation == null) {
            // 关系尚未落库（父侧启动 ChangeSet 的异步刷盘窗口，子流程极快完成时出现）：
            // 不能永久放弃——父 Token 已在 launch 时置 WAITING，这里只安排延迟重试投递恢复命令，
            // 关系一旦落库重试即命中；本次返回空决策（父 Token 保持等待）。
            scheduleResumeRetry(command, retryAttempt(command));
            log.warn("子流程恢复命令暂未定位父子关系（安排重试） childInstanceId={} parentInstanceId={} attempt={}",
                    childInstanceId, parentView == null ? null : parentView.instanceId(), retryAttempt(command));
            return new ResumeDecision(null, "", false, Map.of());
        }
        String effectiveStatus = resolveEffectiveRelationStatus(relation.getParentInstanceId(), relation);
        // 关系已进入任何终态都说明该子流程的恢复已处理完毕（或已被取消/撤回）：
        // 此时重复投递的完成事件必须直接忽略，否则会把已完成的关系再次计入条件判定并重复推动父流程。
        if (isTerminalRelationStatus(effectiveStatus)) {
            log.debug("子流程关系已处于终态 {}，忽略重复/过期恢复命令 childInstanceId={} parentInstanceId={}",
                    effectiveStatus, childInstanceId, relation.getParentInstanceId());
            return new ResumeDecision(null, "", false, Map.of());
        }
        LocalDateTime now = LocalDateTime.now();
        SubProcessRelationChange terminal = new SubProcessRelationChange(
                relation.getId(), relation.getParentInstanceId(), relation.getParentTokenId(),
                relation.getParentNodeId(), relation.getParentNodeDefKey(), relation.getChildInstanceId(),
                relation.getChildProcessDefId(), relation.getChildProcessDefVersion(),
                relation.getChildProcessKey(),
                parseCondition(relation.getCompletionCondition()),
                relation.getRequiredCount() == null ? 1 : relation.getRequiredCount(),
                parsePolicy(relation.getOnErrorPolicy()),
                parseStringList(relation.getWritebackVariablesJson()),
                normalizeChildStatus(childStatus), now, now);

        // 当前关系状态基线 + 本次终态合并后判定（已撤回 RECALLED 或已取消 CANCELED 的子流程不再计入本次汇聚配额）
        List<SubProcessRelationEntity> siblings = relationMapper.findByParentNode(
                relation.getParentInstanceId(), relation.getParentNodeId());
        Map<Long, String> statuses = new HashMap<>();
        siblings.forEach(row -> {
            String rowStatus = resolveEffectiveRelationStatus(relation.getParentInstanceId(), row);
            if (!"RECALLED".equalsIgnoreCase(rowStatus) && !"CANCELED".equalsIgnoreCase(rowStatus)) {
                statuses.put(row.getChildInstanceId(), rowStatus);
            }
        });
        statuses.put(terminal.childInstanceId(), terminal.status());

        // 异步不阻塞子流程：父流程已在启动子实例时继续向前流转，这里仅收敛子流程关系终态，
        // 绝不移动父 Token、不触发 TERMINATE_PARENT、不回写变量、也不取消其他异步兄弟子流程。
        if (!resolveWaitForCompletion(parentView, relation.getParentNodeDefKey())) {
            log.debug("异步子流程完成，仅收敛关系终态不恢复父流程 childInstanceId={} parentInstanceId={} status={}",
                    childInstanceId, relation.getParentInstanceId(), terminal.status());
            return new ResumeDecision(terminal, "", false, Map.of());
        }

        // 显式退回/跳转到主流程：优先于异常策略（如 TERMINATE_PARENT）和完成条件，控制权交回父流程目标节点
        if (!parentReturnTarget.isBlank()) {
            Map<String, Object> writeback = resolveWriteback(terminal, parentView);
            List<SubProcessRelationChange> canceledRels = List.of();
            List<Long> cancelIds = List.of();
            if (resolveCancelRemainingOnComplete(parentView, relation.getParentNodeDefKey())) {
                canceledRels = buildCanceledSiblingChanges(siblings, relation.getParentInstanceId(), childInstanceId, now);
                cancelIds = canceledRels.stream().map(SubProcessRelationChange::childInstanceId).toList();
            }
            return new ResumeDecision(terminal, parentReturnTarget, false, writeback, canceledRels, cancelIds);
        }
        boolean terminateParent = evaluate(terminal, statuses);
        if (terminateParent) {
            List<SubProcessRelationChange> canceledRels = buildCanceledSiblingChanges(
                    siblings, relation.getParentInstanceId(), childInstanceId, now);
            List<Long> cancelIds = canceledRels.stream().map(SubProcessRelationChange::childInstanceId).toList();
            return new ResumeDecision(terminal, "", true, Map.of(), canceledRels, cancelIds);
        }
        String moveTo = evaluateConditionSatisfied(terminal, statuses)
                ? resolveNextNode(parentView, relation.getParentNodeDefKey())
                : "";
        Map<String, Object> writeback = resolveWriteback(terminal, parentView);
        List<SubProcessRelationChange> canceledRels = List.of();
        List<Long> cancelIds = List.of();
        if (!moveTo.isBlank() && resolveCancelRemainingOnComplete(parentView, relation.getParentNodeDefKey())) {
            canceledRels = buildCanceledSiblingChanges(siblings, relation.getParentInstanceId(), childInstanceId, now);
            cancelIds = canceledRels.stream().map(SubProcessRelationChange::childInstanceId).toList();
        }
        return new ResumeDecision(terminal, moveTo, false, writeback, canceledRels, cancelIds);
    }

    /** 方法说明：判断父子流程关系是否已收口（完成/终止/失败/取消/撤回），终态关系不再响应完成回调。 */
    private static boolean isTerminalRelationStatus(String status) {
        return "COMPLETED".equalsIgnoreCase(status)
                || "TERMINATED".equalsIgnoreCase(status)
                || "FAILED".equalsIgnoreCase(status)
                || "RECALLED".equalsIgnoreCase(status)
                || "CANCELED".equalsIgnoreCase(status);
    }

    /** 方法说明：收集同一父子流程节点下除当前完成子实例外仍在途（CREATED）的兄弟关系并标记为 CANCELED。 */
    private List<SubProcessRelationChange> buildCanceledSiblingChanges(List<SubProcessRelationEntity> siblings,
                                                                       Long parentInstanceId,
                                                                       Long completedChildId,
                                                                       LocalDateTime now) {
        List<SubProcessRelationChange> canceled = new ArrayList<>();
        for (SubProcessRelationEntity row : siblings) {
            if (row == null || row.getChildInstanceId() == null
                    || Objects.equals(row.getChildInstanceId(), completedChildId)) {
                continue;
            }
            String st = resolveEffectiveRelationStatus(parentInstanceId, row);
            if ("CREATED".equalsIgnoreCase(st)) {
                canceled.add(new SubProcessRelationChange(
                        row.getId(), row.getParentInstanceId(), row.getParentTokenId(),
                        row.getParentNodeId(), row.getParentNodeDefKey(), row.getChildInstanceId(),
                        row.getChildProcessDefId(), row.getChildProcessDefVersion() == null ? 0 : row.getChildProcessDefVersion(),
                        row.getChildProcessKey(),
                        parseCondition(row.getCompletionCondition()),
                        row.getRequiredCount() == null ? 1 : row.getRequiredCount(),
                        parsePolicy(row.getOnErrorPolicy()),
                        parseStringList(row.getWritebackVariablesJson()),
                        "CANCELED", row.getCreatedAt(), now));
            }
        }
        return canceled;
    }

    /** 方法说明：读取父流程子流程节点的 cancelRemainingOnComplete 开关，缺省为 true。 */
    private boolean resolveCancelRemainingOnComplete(WorkflowInstanceView parentView, String parentNodeKey) {
        CompiledDefinition definition = resolveDefinition(parentView);
        if (definition == null || parentNodeKey == null || parentNodeKey.isBlank()) {
            return true;
        }
        return definition.graph().node(parentNodeKey)
                .map(com.workflow.definition.model.ExecutionGraphNode::subProcessConfig)
                .map(SubProcessNodeConfig::cancelRemainingOnComplete)
                .orElse(true);
    }

    /** 方法说明：读取父流程子流程节点的 waitForCompletion 开关，缺省为 true（同步等待阻塞主流程）。 */
    private boolean resolveWaitForCompletion(WorkflowInstanceView parentView, String parentNodeKey) {
        CompiledDefinition definition = resolveDefinition(parentView);
        if (definition == null || parentNodeKey == null || parentNodeKey.isBlank()) {
            return true;
        }
        return definition.graph().node(parentNodeKey)
                .map(com.workflow.definition.model.ExecutionGraphNode::subProcessConfig)
                .map(SubProcessNodeConfig::waitForCompletion)
                .orElse(true);
    }

    /**
     * 方法说明：父流程 WAL 确认放行后，在独立后台线程异步递归取消剩余未完成兄弟子流程（及嵌套孙子流程）。
     * <p>绝不在父流程分片 Worker 内同步 resolve 子命令，避免父子实例同分片自死锁。</p>
     */
    public void cancelSiblingChildren(List<Long> childInstanceIds, long parentInstanceId, String reason) {
        if (childInstanceIds == null || childInstanceIds.isEmpty() || commandResolver == null) {
            return;
        }
        List<Long> roots = List.copyOf(childInstanceIds);
        String finalReason = (reason == null || reason.isBlank())
                ? "主流程子流程节点已达标放行，系统自动取消剩余未完成子流程" : reason;
        String callerTenant = com.workflow.tenant.TenantContext.currentOrLegacy();
        siblingCancelExecutor.execute(() -> {
            try (com.workflow.tenant.TenantContext.Scope ignored =
                         com.workflow.tenant.TenantContext.open(callerTenant)) {
                List<Long> allTargets = collectRunningSubTree(roots);
                for (Long childId : allTargets) {
                    try {
                        Command cmd = new Command();
                        cmd.setCommandId("sub-cancel-" + parentInstanceId + "-" + childId);
                        cmd.setInstanceId(childId);
                        cmd.setAction(ActionType.WITHDRAW);
                        cmd.setOperatorId(0L);
                        cmd.setOpinion(finalReason);
                        cmd.getExtra().put(EXTRA_SUPPRESS_COMPLETION_EVENT, Boolean.TRUE);
                        commandResolver.resolve(cmd);
                        log.info("自动取消剩余兄弟子流程完成 parentInstanceId={} childInstanceId={}",
                                parentInstanceId, childId);
                    } catch (com.workflow.runtime.kernel.WorkflowInstanceTerminalException alreadyDone) {
                        log.debug("剩余子流程已进入终态，跳过自动取消 parentInstanceId={} childInstanceId={}",
                                parentInstanceId, childId);
                    } catch (Exception error) {
                        log.warn("自动取消剩余兄弟子流程失败 parentInstanceId={} childInstanceId={} error={}",
                                parentInstanceId, childId, error.getMessage());
                    }
                }
            }
        });
    }

    /** BFS 递归收集待取消子实例及其名下仍在途（CREATED）的嵌套孙子流程实例 ID（先子后孙无影响，各自独立终态化）。 */
    private List<Long> collectRunningSubTree(List<Long> seedChildIds) {
        List<Long> ordered = new ArrayList<>();
        Set<Long> visited = new HashSet<>();
        java.util.ArrayDeque<Long> queue = new java.util.ArrayDeque<>();
        for (Long id : seedChildIds) {
            if (id != null && id > 0 && visited.add(id)) {
                queue.add(id);
                ordered.add(id);
            }
        }
        while (!queue.isEmpty() && ordered.size() < 200) {
            Long current = queue.poll();
            if (relationMapper == null) {
                continue;
            }
            List<SubProcessRelationEntity> nested = relationMapper.findByParentInstance(current);
            if (nested == null) {
                continue;
            }
            for (SubProcessRelationEntity row : nested) {
                Long grandChildId = row.getChildInstanceId();
                if (grandChildId == null || grandChildId <= 0) {
                    continue;
                }
                String st = resolveEffectiveRelationStatus(current, row);
                if ("CREATED".equalsIgnoreCase(st) && visited.add(grandChildId)) {
                    queue.add(grandChildId);
                    ordered.add(grandChildId);
                }
            }
        }
        return ordered;
    }

    /** 方法说明：异常策略判定——任一子流程 TERMINATED/FAILED 且策略为 TERMINATE_PARENT 时终止父流程。 */
    private boolean evaluate(SubProcessRelationChange terminal, Map<Long, String> statuses) {
        if (terminal.onErrorPolicy() != SubProcessErrorPolicy.TERMINATE_PARENT) {
            return false;
        }
        return statuses.values().stream().anyMatch(status -> "TERMINATED".equals(status) || "FAILED".equals(status));
    }

    /** 方法说明：完成条件判定——按策略把子流程状态折算为完成个数并与条件比较。 */
    private boolean evaluateConditionSatisfied(SubProcessRelationChange terminal, Map<Long, String> statuses) {
        long total = statuses.size();
        long completed = statuses.values().stream()
                .filter(status -> "COMPLETED".equals(status)
                        || ("TERMINATED".equals(status) || "FAILED".equals(status))
                        && terminal.onErrorPolicy() == SubProcessErrorPolicy.CONTINUE)
                .count();
        if (completed == 0) {
            return false;
        }
        return switch (terminal.completionCondition()) {
            case ALL -> completed >= total;
            case ANY -> true;
            case M_OF_N -> completed >= terminal.requiredCount();
        };
    }

    /** 方法说明：按父流程定义解析子流程节点 APPROVED 出口，缺失时回退任意 END 节点。 */
    private String resolveNextNode(WorkflowInstanceView parentView, String nodeDefKey) {
        CompiledDefinition definition = resolveDefinition(parentView);
        if (definition == null) {
            return "";
        }
        return RouteTableReader.unconditionalTarget(nodeDefKey, definition.routeTable())
                .or(() -> RouteTableReader.rejectTarget(nodeDefKey, definition.routeTable()))
                .or(() -> definition.graph().nodes().values().stream()
                        .filter(node -> node.nodeType() == NodeType.END)
                        .map(node -> node.nodeDefKey())
                        .findFirst())
                .orElse("");
    }

    /** 方法说明：读取子流程终态变量并按 writeback 配置合并为父流程变量变更。 */
    private Map<String, Object> resolveWriteback(SubProcessRelationChange terminal, WorkflowInstanceView parentView) {
        if (terminal.writebackVariables().isEmpty()) {
            return Map.of();
        }
        Map<String, Object> childVariables = new HashMap<>();
        instanceRepository.findById(terminal.childInstanceId())
                .ifPresent(view -> childVariables.putAll(view.variables()));
        if (formVariableMapper != null) {
            formVariableMapper.selectByInstanceId(terminal.childInstanceId())
                    .forEach(row -> childVariables.put(row.getVarKey(),
                            VariableCodec.decode(row.getVarValue())));
        }
        // 叠加 WAL 已确认但 WriteBuffer 尚未刷盘的子流程变量（包括子流程最后一步审批提交的变量），
        // 避免异步刷盘窗口内父流程回写漏掉刚写入的表单变量，导致紧随其后的网关求值不到变量。
        if (pendingChangeStore != null) {
            pendingChangeStore.getAll(terminal.childInstanceId()).forEach(cs -> {
                if (cs.getInstanceStartChange() != null) {
                    childVariables.putAll(cs.getInstanceStartChange().variables());
                }
                cs.getFormVarChanges().values().forEach(change -> {
                    if (change.newValue() == null) {
                        childVariables.remove(change.key());
                    } else {
                        childVariables.put(change.key(), VariableCodec.decode(change.newValue()));
                    }
                });
            });
        }
        Map<String, Object> writeback = new HashMap<>();
        for (String name : terminal.writebackVariables()) {
            Object value = childVariables.get(name);
            if (value != null) {
                writeback.put(name, value);
            }
        }
        log.debug("子流程变量回写 childInstanceId={} variables={}", terminal.childInstanceId(), writeback.keySet());
        return writeback;
    }

    // ==================== 终态事件 ====================

    /**
     * 方法说明：实例进入终态时若其属于某个子流程（父链路非空），向事件 Outbox 追加
     * SUB_PROCESS_COMPLETED 事件，供监听器把恢复命令投递给父流程分片。
     */
    public void maybeEmitCompletionEvent(Long instanceId, String terminalStatus, ChangeSet changeSet) {
        maybeEmitCompletionEvent(instanceId, terminalStatus, changeSet, null);
    }

    /** 方法说明：带"父流程目标节点"的终态事件重载——子流程退回/跳转到主流程时随事件带回目标。 */
    public void maybeEmitCompletionEvent(Long instanceId, String terminalStatus, ChangeSet changeSet,
                                         String parentTargetNodeKey) {
        if (instanceId == null || changeSet == null) {
            return;
        }
        // 优先查内存子实例缓存；未命中回源实例视图或父子关系表
        boolean hasParentTarget = parentTargetNodeKey != null && !parentTargetNodeKey.isBlank();
        if (!hasParentTarget && childInstances.getIfPresent(instanceId) == null) {
            if (nonChildInstances.getIfPresent(instanceId) != null) {
                return;
            }
            WorkflowInstanceView instance = instanceRepository == null
                    ? null : instanceRepository.findById(instanceId).orElse(null);
            if (instance != null) {
                if (instance.parentProcessInstanceId() != null && instance.parentActivityId() != null) {
                    childInstances.put(instanceId, Boolean.TRUE);
                    emitCompletionEvent(instanceId, terminalStatus, changeSet,
                            instance.parentProcessInstanceId(), instance.parentActivityId(), parentTargetNodeKey);
                } else {
                    nonChildInstances.put(instanceId, Boolean.TRUE);
                }
                return;
            }
            // 实例行尚未刷盘时的兜底：回源父子关系表确认是否属于子流程
            SubProcessRelationEntity relation = relationMapper == null
                    ? null : relationMapper.findByChildInstance(instanceId);
            if (relation != null && relation.getParentInstanceId() != null && relation.getParentNodeId() != null) {
                childInstances.put(instanceId, Boolean.TRUE);
                emitCompletionEvent(instanceId, terminalStatus, changeSet,
                        relation.getParentInstanceId(), relation.getParentNodeId(), parentTargetNodeKey);
            }
            return;
        }
        // 已知为子流程或携带父目标时，再次解析父链路并发出终态事件
        WorkflowInstanceView instance = instanceRepository == null
                ? null : instanceRepository.findById(instanceId).orElse(null);
        if (instance != null && instance.parentProcessInstanceId() != null && instance.parentActivityId() != null) {
            nonChildInstances.invalidate(instanceId);
            childInstances.put(instanceId, Boolean.TRUE);
            emitCompletionEvent(instanceId, terminalStatus, changeSet,
                    instance.parentProcessInstanceId(), instance.parentActivityId(), parentTargetNodeKey);
            return;
        }
        // 显式父目标或缓存命中子流程但实例行未就绪时，回源关系表兜底
        if (hasParentTarget || childInstances.getIfPresent(instanceId) != null) {
            SubProcessRelationEntity relation = relationMapper == null
                    ? null : relationMapper.findByChildInstance(instanceId);
            if (relation != null && relation.getParentInstanceId() != null && relation.getParentNodeId() != null) {
                nonChildInstances.invalidate(instanceId);
                childInstances.put(instanceId, Boolean.TRUE);
                emitCompletionEvent(instanceId, terminalStatus, changeSet,
                        relation.getParentInstanceId(), relation.getParentNodeId(), parentTargetNodeKey);
            }
        }
    }

    /** 方法说明：按已知父链路直接发出子流程终态事件（启动即终态等实例行尚未落库的场景）。 */
    public void emitCompletionEvent(Long instanceId, String terminalStatus, ChangeSet changeSet,
                                    Long parentInstanceId, Long parentActivityId) {
        emitCompletionEvent(instanceId, terminalStatus, changeSet, parentInstanceId, parentActivityId, null);
    }

    /** 方法说明：按已知父链路直接发出子流程终态事件；parentTargetNodeKey 非空表示退回/跳转到主流程。 */
    public void emitCompletionEvent(Long instanceId, String terminalStatus, ChangeSet changeSet,
                                    Long parentInstanceId, Long parentActivityId, String parentTargetNodeKey) {
        if (instanceId == null || changeSet == null || parentInstanceId == null || parentActivityId == null) {
            return;
        }
        // 新终态事件发出时解除“尚未再次完成”阻断，仍保留 suppressedCompletionLsn 按旧 LSN 屏蔽陈旧回调
        revivedChildrenPendingCompletion.invalidate(instanceId);
        // 只有正常完成（COMPLETED）算成功；撤回/终止/驳回等异常终态统一折算为 TERMINATED
        String status = "COMPLETED".equalsIgnoreCase(terminalStatus) ? "COMPLETED" : "TERMINATED";
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("parentInstanceId", parentInstanceId);
        payload.put("parentNodeId", parentActivityId);
        payload.put("childInstanceId", instanceId);
        payload.put("childStatus", status);
        payload.put("tenantId", com.workflow.tenant.TenantContext.currentOrLegacy());
        if (parentTargetNodeKey != null && !parentTargetNodeKey.isBlank()) {
            payload.put(EXTRA_PARENT_RETURN_TARGET, parentTargetNodeKey);
        }
        changeSet.addEventChange(new EventChange(
                EVENT_SUB_PROCESS_COMPLETED, instanceId, parentActivityId,
                List.of(parentInstanceId), payload));
        log.debug("子流程终态事件入 Outbox childInstanceId={} parentInstanceId={} status={} parentTarget={}",
                instanceId, parentInstanceId, status, parentTargetNodeKey);
    }

    // ==================== 启动恢复 ====================

    /** 方法说明：启动恢复扫描：1) 关系已落库但子实例未创建的孤儿记录补启动；
     * 2) 子实例已终态但恢复命令丢失/失败的挂起关系补投恢复命令（幂等）。
     *
     * <p><b>多节点安全</b>：扫描按"父实例归属本节点"过滤（未注入 ShardOwnership 时不过滤）——
     * 只有父实例的归属节点才补启动/补投，避免多节点同时启动同一子实例（重复建任务）。
     * 分页采用键集（id &gt; afterId）遍历全表，防止他节点记录占满 LIMIT 导致本节点孤儿漏扫。</p> */
    public void reconcileOrphans() {
        int started = 0;
        int skippedForeign = 0;
        long afterId = 0L;
        // 第一轮：按键集分页补启动关系已落库但子实例未创建的孤儿
        for (int page = 0; page < MAX_RECONCILE_PAGES; page++) {
            List<SubProcessRelationEntity> orphans =
                    relationMapper.findOrphanCreatedAfterId(afterId, RECONCILE_PAGE_SIZE);
            if (orphans.isEmpty()) {
                break;
            }
            afterId = orphans.getLast().getId();
            for (SubProcessRelationEntity orphan : orphans) {
                // 仅父实例归属本节点时补启动，防止多节点重复创建子实例
                if (!isLocalParent(orphan.getParentInstanceId())) {
                    skippedForeign++;
                    continue;
                }
                started += startOrphan(orphan);
            }
            if (orphans.size() < RECONCILE_PAGE_SIZE) {
                break;
            }
        }
        if (started > 0 || skippedForeign > 0) {
            log.info("孤儿子流程关系扫描完成 补启动={} 跳过他节点={}", started, skippedForeign);
        }
        int resumed = 0;
        int skippedForeignResume = 0;
        afterId = 0L;
        // 第二轮：扫描子实例已终态但父子关系仍为 CREATED 的挂起记录并补投恢复
        for (int page = 0; page < MAX_RECONCILE_PAGES; page++) {
            List<SubProcessRelationEntity> stuck =
                    relationMapper.findCreatedWithTerminalChildAfterId(afterId, RECONCILE_PAGE_SIZE);
            if (stuck.isEmpty()) {
                break;
            }
            afterId = stuck.getLast().getId();
            for (SubProcessRelationEntity relation : stuck) {
                if (!isLocalParent(relation.getParentInstanceId())) {
                    skippedForeignResume++;
                    continue;
                }
                resumed += submitResumeRecovered(relation);
            }
            if (stuck.size() < RECONCILE_PAGE_SIZE) {
                break;
            }
        }
        if (resumed > 0 || skippedForeignResume > 0) {
            log.info("子流程挂起关系扫描完成 补投恢复={} 跳过他节点={}", resumed, skippedForeignResume);
        }
    }

    /** 方法说明：补启动单个孤儿关系；父实例视图缺失或启动失败只记日志，不中断整轮扫描。 */
    private int startOrphan(SubProcessRelationEntity orphan) {
        nonChildInstances.invalidate(orphan.getChildInstanceId());
        childInstances.put(orphan.getChildInstanceId(), Boolean.TRUE);
        try {
            WorkflowInstanceView parentView = instanceRepository.findById(orphan.getParentInstanceId())
                    .orElse(null);
            if (parentView == null) {
                log.warn("孤儿子流程关系的父实例不存在，跳过 childInstanceId={}", orphan.getChildInstanceId());
                return 0;
            }
            workflowInstanceService.startSubProcessInstance(new StartSubProcessRequest(
                    orphan.getChildInstanceId(), orphan.getChildProcessDefId(),
                    orphan.getChildProcessDefVersion(), orphan.getParentInstanceId(),
                    parentView.variables(), orphan.getParentInstanceId(), orphan.getParentTokenId(),
                    orphan.getParentNodeId(), orphan.getParentNodeDefKey(), parentView.subProcessDepth() + 1));
            return 1;
        } catch (RuntimeException error) {
            log.error("孤儿子流程补启动失败 childInstanceId={}", orphan.getChildInstanceId(), error);
            return 0;
        }
    }

    /** 方法说明：为"子实例已终态但关系未收口"的挂起关系补投恢复命令（幂等 commandId）；
     *  若子实例实为撤回取消（CANCELED），则将关系收敛为 RECALLED，严禁按 COMPLETED 误唤醒父流程。 */
    private int submitResumeRecovered(SubProcessRelationEntity relation) {
        WorkflowInstanceView childView = instanceRepository == null
                ? null
                : instanceRepository.findById(relation.getChildInstanceId()).orElse(null);
        if (childView != null && "CANCELED".equalsIgnoreCase(childView.status())) {
            try {
                relationMapper.markTerminal(relation.getId(), "RECALLED", LocalDateTime.now());
                log.info("恢复扫描发现子流程已撤回取消(CANCELED)，收敛关系为 RECALLED 并跳过恢复 childInstanceId={} parentInstanceId={}",
                        relation.getChildInstanceId(), relation.getParentInstanceId());
            } catch (RuntimeException error) {
                log.warn("收敛已取消子流程关系状态为 RECALLED 失败 childInstanceId={}",
                        relation.getChildInstanceId(), error);
            }
            return 0;
        }
        String resolvedChildStatus = (childView != null && childView.status() != null)
                ? ("COMPLETED".equalsIgnoreCase(childView.status()) ? "COMPLETED" : "TERMINATED")
                : "COMPLETED";
        Command resume = new Command();
        resume.setAction(ActionType.SUB_PROCESS_RESUME);
        resume.setInstanceId(relation.getParentInstanceId());
        resume.setNodeId(relation.getParentNodeId());
        resume.setTokenId(relation.getParentTokenId());
        resume.setCommandId("sub-resume-recover-" + relation.getChildInstanceId());
        resume.getExtra().put(EXTRA_CHILD_INSTANCE_ID, relation.getChildInstanceId());
        resume.getExtra().put(EXTRA_CHILD_STATUS, resolvedChildStatus);
        try {
            submitResume(resume);
            return 1;
        } catch (RuntimeException error) {
            log.error("挂起关系补投恢复命令失败 childInstanceId={} parentInstanceId={}",
                    relation.getChildInstanceId(), relation.getParentInstanceId(), error);
            return 0;
        }
    }

    /** 方法说明：父实例是否归属本节点；未注入归属（单节点/测试）时视为本地（保持旧行为）。 */
    private boolean isLocalParent(Long parentInstanceId) {
        ShardOwnership ownership = shardOwnership;
        return ownership == null || parentInstanceId == null || ownership.isLocalOwner(parentInstanceId);
    }

    // ==================== 工具 ====================

    /** 方法说明：解析子流程目标 key 列表：配置了动态解析器时以其结果为准（可为空=本次不启动），
     * 未配置解析器时使用静态 keys。 */
    private List<String> resolveKeys(SubProcessNodeConfig config, String nodeDefKey,
                                     WorkflowInstanceView parentView, Map<String, Object> variables) {
        Optional<SubProcessResolver> resolver = resolverRegistry.find(config.resolverName());
        if (resolver.isPresent()) {
            List<String> resolved = resolver.get().resolve(new SubProcessResolutionContext(
                    parentView.instanceId(), nodeDefKey, variables, config.keys(),
                    parentView.processDefId(), parentView.definitionVersion()));
            return resolved == null ? List.of() : List.copyOf(resolved);
        }
        return config.keys();
    }

    /** 方法说明：把流程 key 解析为定义实体：数字视为定义 ID，其余按业务 key 查最新启用版本。 */
    private ProcessDefinitionEntity resolveTargetDefinition(String key) {
        if (key == null || key.isBlank()) {
            throw new IllegalArgumentException("子流程 key 不能为空");
        }
        Optional<ProcessDefinitionEntity> entity;
        try {
            long id = Long.parseLong(key.trim());
            entity = definitionRepository.findById(id);
        } catch (NumberFormatException notNumeric) {
            entity = definitionRepository.findLatestActiveByKey(key.trim());
        }
        return entity.orElseThrow(() -> new IllegalArgumentException(
                "子流程目标定义不存在 key=" + key));
    }

    /** 方法说明：按父实例绑定解析编译制品；未注册或视图缺失时返回 null。 */
    private CompiledDefinition resolveDefinition(WorkflowInstanceView view) {
        if (view == null || view.processDefId() == null) {
            log.warn("子流程编排缺少父实例视图（实例行尚未落库且无待落库启动变更），无法解析定义");
            return null;
        }
        return registry.find(view.processDefId(), view.definitionVersion()).orElse(null);
    }

    /** 方法说明：解析子流程完成条件枚举，空值或非法值记录告警并按 ALL 兜底。 */
    private SubProcessCompletionCondition parseCondition(String raw) {
        try {
            return SubProcessCompletionCondition.valueOf(raw);
        } catch (IllegalArgumentException | NullPointerException error) {
            // 关系表脏数据不阻断恢复，但必须可见（否则完成条件被静默降级为 ALL）
            log.warn("子流程完成条件无法解析，按 ALL 兜底 raw={}", raw);
            return SubProcessCompletionCondition.ALL;
        }
    }

    /** 方法说明：解析子流程异常策略枚举，空值或非法值记录告警并按 WAIT 兜底。 */
    private SubProcessErrorPolicy parsePolicy(String raw) {
        try {
            return SubProcessErrorPolicy.valueOf(raw);
        } catch (IllegalArgumentException | NullPointerException error) {
            // 异常策略无法解析时按 WAIT 兜底（最保守：不误终止父流程），WARN 便于发现脏数据
            log.warn("子流程异常策略无法解析，按 WAIT 兜底 raw={}", raw);
            return SubProcessErrorPolicy.WAIT;
        }
    }

    /** 方法说明：反序列化 JSON 字符串数组配置，空值或解析失败按空列表处理。 */
    private List<String> parseStringList(String json) {
        if (json == null || json.isBlank()) {
            return List.of();
        }
        try {
            return objectMapper.readValue(json, STRING_LIST_TYPE);
        } catch (Exception error) {
            log.warn("子流程回写变量列表解析失败，按空处理 json={}", json);
            return List.of();
        }
    }

    /** 方法说明：将子流程终态规范化为 TERMINATED/FAILED/COMPLETED，其余状态视为 COMPLETED。 */
    private String normalizeChildStatus(String raw) {
        if ("TERMINATED".equalsIgnoreCase(raw) || "FAILED".equalsIgnoreCase(raw)) {
            return raw.toUpperCase(Locale.ROOT);
        }
        return "COMPLETED";
    }

    /** 方法说明：将 extra 中的数字或数字字符串安全转换为 Long，非数字返回 null。 */
    private Long asLong(Object value) {
        if (value instanceof Number number) {
            return number.longValue();
        }
        if (value != null) {
            try {
                return Long.parseLong(String.valueOf(value));
            } catch (NumberFormatException notNumeric) {
                // key 形如 "childFlow" 的静态引用解析路径，非数字属正常分支；DEBUG 供排障
                log.debug("子流程 key 非数字，按业务 key 解析 value={}", value);
                return null;
            }
        }
        return null;
    }

    /** 方法说明：与 Workflow Kernel nodeIdFor 一致的节点聚合 ID 推导。 */
    private long nodeIdFor(long tokenId, String nodeKey) {
        return NodeIdCodec.nodeIdFor(tokenId, nodeKey);
    }

    /** 方法说明：暴露定义仓库给测试装配独立协调器实例；生产代码不应绕过协调器。 */
    ProcessDefinitionRepository definitionRepositoryForTest() {
        return definitionRepository;
    }
}