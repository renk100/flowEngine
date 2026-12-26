/**
 * 模块说明：实现将控制面 Command 接入下一代 Workflow Kernel 调度的提交器。
 */
package com.workflow.runtime.kernel;

import com.workflow.api.dto.Command;
import com.workflow.changeset.ActionRecallRecord;
import com.workflow.changeset.ChangeSet;
import com.workflow.changeset.FormVariableChange;
import com.workflow.changeset.InstanceStartChange;
import com.workflow.changeset.InstanceStatusChange;
import com.workflow.changeset.NewTask;
import com.workflow.changeset.NodeStatusChange;
import com.workflow.changeset.SubProcessRelationChange;
import com.workflow.changeset.TransitionLogChange;
import com.workflow.common.Constants;
import com.workflow.common.NodeIdCodec;
import com.workflow.common.ShardHash;
import com.workflow.common.VariableCodec;
import com.workflow.common.enums.ActionType;
import com.workflow.common.enums.NodeType;
import com.workflow.common.enums.ReturnAssigneeMode;
import com.workflow.common.enums.TaskStatus;
import com.workflow.common.enums.TransitionMode;
import com.workflow.definition.model.ExecutionGraphNode;
import com.workflow.runtime.node.RuntimeExecutionOverrides;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.workflow.definition.model.CompiledDefinition;
import com.workflow.definition.registry.ProcessDefinitionRegistry;
import com.workflow.delegation.DelegationForbiddenException;
import com.workflow.delegation.DelegationRequest;
import com.workflow.delegation.DelegationResolver;
import com.workflow.delegation.DelegationRule;
import com.workflow.identity.PermissionPolicy;
import com.workflow.persistence.entity.TaskInstanceEntity;
import com.workflow.persistence.mapper.TaskInstanceMapper;
import com.workflow.tenant.TenantContext;
import com.workflow.instance.StartSubProcessRequest;
import com.workflow.instance.WorkflowInstanceNotFoundException;
import com.workflow.instance.WorkflowInstanceRepository;
import com.workflow.instance.WorkflowInstanceView;
import com.workflow.persistence.entity.ActivationIntentEntity;
import com.workflow.persistence.mapper.ActivationIntentMapper;
import com.workflow.persistence.mapper.FormVariableMapper;
import com.workflow.persistence.mapper.InstanceFlagMapper;
import com.workflow.resolver.CommandSubmitter;
import com.workflow.resolver.RouteIndex;
import com.workflow.resolver.RouteInfo;
import com.workflow.resolver.SystemBusyException;
import com.workflow.runtime.cache.ExecutionTokenCache;
import com.workflow.runtime.cache.NodeStateContainerManager;
import com.workflow.runtime.cache.PendingTaskFeed;
import com.workflow.runtime.cache.PendingChangeStore;
import com.workflow.runtime.token.ExecutionTokenConflictException;
import com.workflow.runtime.token.ExecutionTokenRepository;
import com.workflow.runtime.token.StoredExecutionToken;
import com.workflow.runtime.metrics.EngineMetrics;
import com.workflow.runtime.model.ExecutionToken;
import com.workflow.runtime.model.TokenState;
import com.workflow.runtime.node.NodeDefinitionProvider;
import com.workflow.runtime.node.NodeExecutionCommand;
import com.workflow.runtime.node.RouteTableReader;
import com.workflow.runtime.recall.RecallCommitRequest;
import com.workflow.runtime.recall.RecallRecordStore;
import com.workflow.runtime.state.NodeState;
import com.workflow.runtime.state.NodeStateRepository;
import com.workflow.runtime.subprocess.SubProcessCoordinator;
import com.workflow.runtime.worker.SerialShardExecutor;
import com.workflow.infra.datasource.DatabasePoolPressure;
import com.workflow.wal.WalGroupCommitDispatcher;
import com.workflow.writebuffer.DurableCommitter;
import com.workflow.writebuffer.MySqlGroupCommitter;
import com.workflow.writebuffer.WriteBuffer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

/**
 * Kernel-backed command submitter connecting control-plane API to Workflow Kernel.
 * <p>
 * 依赖说明：
 * - kernel 是 Workflow Kernel 调度入口。
 * - executionTokenRepository 提供 Token 持久化能力。
 * - executionTokenCache 提供 L1 热点缓存加速。
 * - walDispatcher 可选，提供 WAL Group Commit 异步持久化。
 * - writeBuffer 可选，提供批量异步落库能力。
 * - processDefinitionRegistry 按 Token 绑定的定义版本解析编译制品和节点定义提供者。
 * - workflowInstanceRepository 在 Token 无定义绑定时回退查询实例绑定。
 */
public class KernelCommandSubmitter implements CommandSubmitter {
    private static final Logger log = LoggerFactory.getLogger(KernelCommandSubmitter.class);

    private final WorkflowKernel kernel;
    private final ExecutionTokenRepository executionTokenRepository;
    private final ExecutionTokenCache executionTokenCache;
    private final WalGroupCommitDispatcher walDispatcher;
    private final WriteBuffer writeBuffer;
    private final PendingChangeStore pendingChangeStore;
    private DurableCommitter durableCommitter;
    private SubProcessCoordinator subProcessCoordinator;
    private final ProcessDefinitionRegistry processDefinitionRegistry;
    private final WorkflowInstanceRepository workflowInstanceRepository;
    /**
     * 启动变量基线本地缓存：process_instance.variables 在实例生命周期内不变，可安全缓存（LRU 淘汰后回退 DB 兜底）。
     */
    private final Cache<Long, Map<String, Object>> startupVariableCache =
            Caffeine.newBuilder().maximumSize(100_000).build();
    /**
     * 审批改量存在性缓存（正/负标记）：从未改量的实例跳过 form_variable 查询；
     * 命令产生改量时写 TRUE 覆盖，重启后标记缺失时回退查询一次（正确性保底）。
     */
    private final Cache<Long, Boolean> formVariablePresenceCache =
            Caffeine.newBuilder().maximumSize(100_000).build();
    private NodeStateRepository nodeStateRepository;
    private SerialShardExecutor serialShardExecutor;
    private PermissionPolicy permissionPolicy;
    private EngineMetrics metrics = new EngineMetrics();
    private DatabasePoolPressure databasePoolPressure;
    private NodeStateContainerManager nodeStateContainerManager;
    private RouteIndex routeIndex;
    private FormVariableMapper formVariableMapper;
    /**
     * 激活意图 Mapper：绑定后异步模式决策单元可落意图并触发后台续跑（null 时跳过异步续跑）。
     */
    private ActivationIntentMapper activationIntentMapper;
    /**
     * 实例异常标志 Mapper：激活意图重试耗尽时标记实例，驱动告警和管理员介入。
     */
    private InstanceFlagMapper instanceFlagMapper;
    private RecallRecordStore recallRecordStore;
    private RuntimeOverrideLoader runtimeOverrideLoader;
    private DelegationResolver delegationResolver;
    private TaskInstanceMapper taskInstanceMapper;
    private boolean strictTaskOwnership = false;
    private LongSupplier recallRecordIdGenerator = new AtomicLong(1L)::incrementAndGet;
    private final AtomicLong scopeTransitionSeq = new AtomicLong();
    /** 表单提交协调器（可选）：分片内执行权限/必填校验、字段级三方合并与变量裁剪投影。 */
    private volatile com.workflow.form.FormSubmissionCoordinator formSubmissionCoordinator;

    /** 方法说明：注入表单提交协调器（可选）。 */
    public void setFormSubmissionCoordinator(com.workflow.form.FormSubmissionCoordinator coordinator) {
        this.formSubmissionCoordinator = coordinator;
    }

    /** 方法说明：注入单跳委托解析器与任务表 Mapper（可选；绑定后启用委托代办与独占委托拦截）。 */
    public void setDelegationResolver(DelegationResolver delegationResolver, TaskInstanceMapper taskInstanceMapper) {
        this.delegationResolver = delegationResolver;
        this.taskInstanceMapper = taskInstanceMapper;
    }

    /** 方法说明：是否开启严格任务归属校验（true 时仅本人或有效单跳代理人可操作任务）。 */
    public void setStrictTaskOwnership(boolean strictTaskOwnership) {
        this.strictTaskOwnership = strictTaskOwnership;
    }

    /** 方法说明：注入动态指派与退回路由运行时覆盖加载器。 */
    public void setRuntimeOverrideLoader(RuntimeOverrideLoader runtimeOverrideLoader) {
        this.runtimeOverrideLoader = runtimeOverrideLoader;
    }

    /**
     * 方法说明：注入动作级撤回台账存储（热路径随 ChangeSet 发布，零额外 DB I/O）。
     */
    public void setRecallRecordStore(RecallRecordStore recallRecordStore) {
        this.recallRecordStore = recallRecordStore;
    }

    /**
     * 方法说明：注入全局唯一撤回台账 ID 生成器（生产使用 Snowflake，测试有单调自增兜底）。
     */
    public void setRecallRecordIdGenerator(LongSupplier generator) {
        if (generator != null) {
            this.recallRecordIdGenerator = generator;
        }
    }

    /**
     * 方法说明：绑定 Redis 任务路由索引；绑定后命令调度链激活的新任务立即写入路由，免首次 DB 兜底。
     */
    public void setRouteIndex(RouteIndex routeIndex) {
        this.routeIndex = routeIndex;
    }

    private PendingTaskFeed pendingTaskFeed;

    /**
     * 方法说明：注入内存待办任务源（激活登记、完成移除），供任务流消费零落库延迟读取。
     */
    public void setPendingTaskFeed(PendingTaskFeed pendingTaskFeed) {
        this.pendingTaskFeed = pendingTaskFeed;
    }

    /**
     * 方法说明：绑定 Spring 统一指标实例；旧构造函数仍使用本地指标保证测试兼容。
     */
    public void setEngineMetrics(EngineMetrics metrics) {
        this.metrics = metrics == null ? new EngineMetrics() : metrics;
    }

    /**
     * 方法说明：绑定 Hikari 连接池压力探针，统一纳入命令入口背压。
     */
    public void setDatabasePoolPressure(DatabasePoolPressure databasePoolPressure) {
        this.databasePoolPressure = databasePoolPressure;
    }

    /**
     * 方法说明：绑定生产 MySQL Group Commit；绑定后其事务提交成为请求 ACK 边界。
     */
    public void setDurableCommitter(DurableCommitter durableCommitter) {
        this.durableCommitter = durableCommitter;
    }

    /**
     * 方法说明：绑定实例级节点状态 Holder，命中后跳过重复 task_instance 重建。
     */
    public void setNodeStateContainerManager(NodeStateContainerManager manager) {
        this.nodeStateContainerManager = manager;
    }

    /**
     * 方法说明：绑定流程变量 Mapper，用于回读持久化表单变量，避免其随缓存 evict 丢失。
     */
    public void setFormVariableMapper(FormVariableMapper mapper) {
        this.formVariableMapper = mapper;
    }

    /**
     * 方法说明：实例启动后预热启动变量基线与表单变量存在标记，消除首次审批带变量时的冷库回源查询。
     */
    public void seedStartupVariables(Long instanceId, Map<String, Object> variables, boolean hasFormVariables) {
        if (instanceId == null) {
            return;
        }
        startupVariableCache.put(instanceId, variables == null ? Map.of() : Map.copyOf(variables));
        formVariablePresenceCache.put(instanceId, hasFormVariables);
    }

    /**
     * 方法说明：绑定激活意图 Mapper；绑定后异步模式（ASYNC）决策单元可落意图并触发后台续跑。
     */
    public void setActivationIntentMapper(ActivationIntentMapper mapper) {
        this.activationIntentMapper = mapper;
    }

    /**
     * 方法说明：绑定实例异常标志 Mapper；激活意图重试耗尽时标记实例待管理员处理。
     */
    public void setInstanceFlagMapper(InstanceFlagMapper mapper) {
        this.instanceFlagMapper = mapper;
    }

    /**
     * 方法说明：绑定子流程协调器，启用独立实例子流程的启动编排、完成回调与终态事件。
     */
    public void setSubProcessCoordinator(SubProcessCoordinator coordinator) {
        this.subProcessCoordinator = coordinator;
    }

    /**
     * 方法说明：注入 Kernel、Token 仓库和 L1 缓存，创建命令提交器（无 WAL 落库）。
     */
    public KernelCommandSubmitter(
            WorkflowKernel kernel,
            ExecutionTokenRepository executionTokenRepository,
            ExecutionTokenCache executionTokenCache) {
        this(kernel, executionTokenRepository, executionTokenCache, null, null, null, null, null);
    }

    /**
     * 方法说明：注入全部依赖，创建完整命令提交器（含 WAL 异步落库和 WriteBuffer 批量落库）。
     */
    public KernelCommandSubmitter(
            WorkflowKernel kernel,
            ExecutionTokenRepository executionTokenRepository,
            ExecutionTokenCache executionTokenCache,
            WalGroupCommitDispatcher walDispatcher,
            WriteBuffer writeBuffer,
            PendingChangeStore pendingChangeStore) {
        this(kernel, executionTokenRepository, executionTokenCache, walDispatcher, writeBuffer, pendingChangeStore, null, null);
    }

    /**
     * 方法说明：注入全部依赖，创建完整命令提交器（含定义解析、WAL 异步落库和 WriteBuffer 批量落库）。
     */
    public KernelCommandSubmitter(
            WorkflowKernel kernel,
            ExecutionTokenRepository executionTokenRepository,
            ExecutionTokenCache executionTokenCache,
            WalGroupCommitDispatcher walDispatcher,
            WriteBuffer writeBuffer,
            PendingChangeStore pendingChangeStore,
            ProcessDefinitionRegistry processDefinitionRegistry,
            WorkflowInstanceRepository workflowInstanceRepository) {
        if (kernel == null) {
            throw new IllegalArgumentException("kernel is required");
        }
        if (executionTokenRepository == null) {
            throw new IllegalArgumentException("executionTokenRepository is required");
        }
        this.kernel = kernel;
        this.executionTokenRepository = executionTokenRepository;
        this.executionTokenCache = executionTokenCache;
        this.walDispatcher = walDispatcher;
        this.writeBuffer = writeBuffer;
        this.pendingChangeStore = pendingChangeStore;
        this.processDefinitionRegistry = processDefinitionRegistry;
        this.workflowInstanceRepository = workflowInstanceRepository;
        this.nodeStateRepository = null;
        this.serialShardExecutor = null;
        this.permissionPolicy = null;
    }

    /**
     * 方法说明：注入生产 NodeState 恢复仓库，避免连续签核从空任务集合重新计算。
     */
    public KernelCommandSubmitter(
            WorkflowKernel kernel,
            ExecutionTokenRepository executionTokenRepository,
            ExecutionTokenCache executionTokenCache,
            WalGroupCommitDispatcher walDispatcher,
            WriteBuffer writeBuffer,
            PendingChangeStore pendingChangeStore,
            ProcessDefinitionRegistry processDefinitionRegistry,
            WorkflowInstanceRepository workflowInstanceRepository,
            SerialShardExecutor serialShardExecutor,
            PermissionPolicy permissionPolicy,
            NodeStateRepository nodeStateRepository) {
        this(kernel, executionTokenRepository, executionTokenCache, walDispatcher, writeBuffer,
                pendingChangeStore, processDefinitionRegistry, workflowInstanceRepository, serialShardExecutor,
                permissionPolicy);
        this.nodeStateRepository = nodeStateRepository;
    }

    /**
     * 方法说明：注入完整依赖和分片单写者执行池。
     */
    public KernelCommandSubmitter(
            WorkflowKernel kernel,
            ExecutionTokenRepository executionTokenRepository,
            ExecutionTokenCache executionTokenCache,
            WalGroupCommitDispatcher walDispatcher,
            WriteBuffer writeBuffer,
            PendingChangeStore pendingChangeStore,
            ProcessDefinitionRegistry processDefinitionRegistry,
            WorkflowInstanceRepository workflowInstanceRepository,
            SerialShardExecutor serialShardExecutor) {
        this(kernel, executionTokenRepository, executionTokenCache, walDispatcher, writeBuffer,
                pendingChangeStore, processDefinitionRegistry, workflowInstanceRepository, serialShardExecutor, null);
    }

    /**
     * 方法说明：注入生产权限策略和分片单写者执行池。
     */
    public KernelCommandSubmitter(
            WorkflowKernel kernel,
            ExecutionTokenRepository executionTokenRepository,
            ExecutionTokenCache executionTokenCache,
            WalGroupCommitDispatcher walDispatcher,
            WriteBuffer writeBuffer,
            PendingChangeStore pendingChangeStore,
            ProcessDefinitionRegistry processDefinitionRegistry,
            WorkflowInstanceRepository workflowInstanceRepository,
            SerialShardExecutor serialShardExecutor,
            PermissionPolicy permissionPolicy) {
        this(kernel, executionTokenRepository, executionTokenCache, walDispatcher, writeBuffer,
                pendingChangeStore, processDefinitionRegistry, workflowInstanceRepository);
        this.serialShardExecutor = serialShardExecutor;
        this.permissionPolicy = permissionPolicy;
    }

    /** 方法说明：提交外部命令；配置分片执行器时按实例分片串行提交并等待结果，否则直接执行。 */
    @Override
    public boolean submit(Command command) {
        if (serialShardExecutor != null) {
            // 跨分片线程传递租户上下文，防止 Worker 线程丢失请求头租户并误回退到 legacy
            String callerTenant = TenantContext.currentOrLegacy();
            try {
                return serialShardExecutor.submit(command, () -> {
                            try (TenantContext.Scope ignored = TenantContext.open(callerTenant)) {
                                return submitDirect(command);
                            }
                        })
                        .orTimeout(Constants.COMMAND_WAIT_TIMEOUT_MS, TimeUnit.MILLISECONDS)
                        .join();
            } catch (CompletionException error) {
                Throwable cause = error.getCause() == null ? error : error.getCause();
                if (cause instanceof RuntimeException runtimeException) {
                    throw runtimeException;
                }
                throw error;
            }
        }
        return submitDirect(command);
    }

    /**
     * 方法说明：在已获得分片单写者之后执行 Kernel、WAL、CAS 和异步落库。
     *
     * <p>五段式（每段一个私有方法，单点理解/排障）：
     * ① {@link #validateCommand} 权限与背压；
     * ② {@link #loadCommandContext} + {@link #loadAndValidateNodeState} 路由与任务归属校验；
     * ③ {@link #prepareCommandVariables} + kernel.schedule 调度（{@code SUB_PROCESS_RESUME} 先经
     *    {@link #submitSubProcessResume} 严格校验关系与父 Token）；
     * ④ {@link #postScheduleProcessing} 变更收口（快照/子流程/终态事件）；
     * ⑤ {@link #commitChangeSet} + {@link #persistAndPublish} 持久化与内存态发布。</p>
     */
    private boolean submitDirect(Command command) {
        long commandStarted = System.nanoTime();
        if (command == null || command.getInstanceId() == null) {
            log.warn("命令缺少 instanceId，无法提交");
            return false;
        }
        validateCommand(command);

        Long instanceId = command.getInstanceId();
        int shardKey = computeShardKey(instanceId);
        // 子流程恢复是内部回调命令：必须走严格 Token 归属校验与过期短路，绝不按节点模糊匹配或回退任意 Token。
        if (command.getAction() == ActionType.SUB_PROCESS_RESUME) {
            return submitSubProcessResume(command, instanceId, shardKey, commandStarted);
        }
        //实例视图 + 目标 Token + 过期校验
        CommandContext context = loadCommandContext(command, instanceId);
        //节点状态水合 + 任务归属
        context.nodeState = loadAndValidateNodeState(command, instanceId, context.token);
        //子流程退回父流程的打标
        applyParentReturnTargetIfNeeded(command, instanceId, context.token);
        //命令变量帧（含子流程回写叠加）
        prepareCommandVariables(command, instanceId, context);
        return executeScheduledCommand(command, instanceId, shardKey, context, commandStarted);
    }

    /**
     * 方法说明：处理子流程完成后的恢复命令（SUB_PROCESS_RESUME）。
     *
     * <p>核心约束：只允许恢复“关系绑定的父 Token 仍停在对应子流程节点上”的合法回调。
     * 关系已终态/已取消的重复回调直接忽略；关系缺失由协调器安排重试；父 Token 已离开、已终态或
     * 绑定错位时仅收敛关系终态，绝不调度当前 Token——否则当前 Token 若停在并行网关会再次 FORK 扇出。</p>
     */
    private boolean submitSubProcessResume(Command command, Long instanceId, int shardKey, long commandStarted) {
        if (subProcessCoordinator == null) {
            log.warn("未注入子流程协调器，忽略恢复命令 commandId={} instanceId={}",
                    command.getCommandId(), instanceId);
            return true;
        }
        // ① 载入实例视图；父实例已终态或墓碑化时内部恢复回调幂等忽略，不产生新副作用
        WorkflowInstanceView instanceView = null;
        if (workflowInstanceRepository != null
                && (nodeStateContainerManager == null || nodeStateContainerManager.status(instanceId).isEmpty())) {
            instanceView = workflowInstanceRepository.findById(instanceId).orElse(null);
        }
        if (isInstanceTerminalOrTombstoned(instanceId, instanceView)) {
            // 父流程先结束、异步子流程后结束时，仍需收敛父子关系终态，避免关系行长期滞留 CREATED
            WorkflowInstanceView resolvedParent = resolveInstanceViewForSubProcess(instanceId, instanceView);
            SubProcessCoordinator.ResumeDecision terminalOnlyDecision =
                    subProcessCoordinator.prepareResume(command, resolvedParent);
            if (terminalOnlyDecision.terminalRelation() != null) {
                log.debug("父流程已终态，仅收敛子流程关系终态 commandId={} instanceId={} childInstanceId={} status={}",
                        command.getCommandId(), instanceId,
                        terminalOnlyDecision.terminalRelation().childInstanceId(),
                        terminalOnlyDecision.terminalRelation().status());
                persistRelationOnly(command, instanceId, shardKey, terminalOnlyDecision, commandStarted);
            } else {
                log.debug("忽略父流程已终态/墓碑化的子流程恢复命令 commandId={} instanceId={} childInstanceId={}",
                        command.getCommandId(), instanceId,
                        command.getExtra().get(SubProcessCoordinator.EXTRA_CHILD_INSTANCE_ID));
            }
            return true;
        }
        instanceView = resolveInstanceViewForSubProcess(instanceId, instanceView);
        // ② 只读计算恢复决策：关系缺失时协调器内部安排延迟重试；重复/取消/撤回/抑制回调返回空决策
        SubProcessCoordinator.ResumeDecision decision = subProcessCoordinator.prepareResume(command, instanceView);
        SubProcessRelationChange terminal = decision.terminalRelation();
        if (terminal == null) {
            log.debug("子流程恢复命令无需调度父流程 commandId={} instanceId={} childInstanceId={}",
                    command.getCommandId(), instanceId,
                    command.getExtra().get(SubProcessCoordinator.EXTRA_CHILD_INSTANCE_ID));
            return true;
        }
        // ③ 严格按关系绑定的 parentTokenId 定位父 Token，并校验 Token 仍等待在该子流程节点
        ExecutionToken token = resolveResumeParentToken(instanceId, command, terminal);
        if (!isWaitingAtResumeNode(token, terminal)) {
            log.debug("忽略过期/错位子流程恢复命令，仅收敛关系终态 commandId={} instanceId={} childInstanceId={} "
                            + "relationTokenId={} commandTokenId={} tokenNode={} expectedNodeId={}",
                    command.getCommandId(), instanceId, terminal.childInstanceId(), terminal.parentTokenId(),
                    command.getTokenId(), token == null ? null : token.currentNodeKey(), terminal.parentNodeId());
            persistRelationOnly(command, instanceId, shardKey, decision, commandStarted);
            return true;
        }
        // 关系与父 Token 校验通过后，以关系记录为唯一事实源校正命令路由字段，避免错误 tokenId/nodeId 导致混合状态派发
        if (command.getTokenId() == null || command.getTokenId() != token.tokenId()) {
            command.setTokenId(token.tokenId());
        }
        if (command.getNodeId() == null || !Objects.equals(command.getNodeId(), terminal.parentNodeId())) {
            log.warn("子流程恢复命令 nodeId 与关系绑定不一致，已按关系校准 commandId={} oldNodeId={} relationNodeId={}",
                    command.getCommandId(), command.getNodeId(), terminal.parentNodeId());
            command.setNodeId(terminal.parentNodeId());
        }
        // ④ 合法恢复：构造调度上下文并由 Kernel 原子推进父 Token（含回写变量、关系终态、兄弟取消）
        CommandContext context = new CommandContext(instanceView, token);
        context.resumeDecision = decision;
        context.nodeState = loadAndValidateNodeState(command, instanceId, token);
        command.getExtra().put(SubProcessCoordinator.EXTRA_MOVE_TO,
                decision.moveTo() == null ? "" : decision.moveTo());
        command.getExtra().put(SubProcessCoordinator.EXTRA_TERMINATE_PARENT, decision.terminateParent());
        prepareCommandVariables(command, instanceId, context);
        return executeScheduledCommand(command, instanceId, shardKey, context, commandStarted);
    }

    /**
     * 方法说明：已通过恢复归属校验后执行节点调度、后置编排、持久化发布与兄弟取消（普通命令/恢复命令共用）。
     */
    private boolean executeScheduledCommand(Command command, Long instanceId, int shardKey,
                                            CommandContext context, long commandStarted) {
        //Token + NodeState + 命令 + 变量 + 编译制品 + 动态覆盖上下文
        CompiledDefinition compiledDef = resolveCompiledDefinition(instanceId, context.token);
        // 先保留命令执行前的真实变量基线，避免覆盖后导致 Recall 所需的 FormVariableChange.oldValue 失真
        Map<String, Object> prePatchVariables = context.commandVariables == null
                ? Map.of() : new LinkedHashMap<>(context.commandVariables);
        // B4: 分片串行区内执行表单 patch 权限校验、必填校验、并发三方合并与变量投影
        com.workflow.form.FormSubmissionCoordinator.StagedSubmission stagedForm =
                prepareAndReconcileFormPatchInShard(command, instanceId, context, compiledDef);
        if (stagedForm != null && !stagedForm.projectedVariables().isEmpty()) {
            // 仅把投影变量写入 extra.variables；ApprovalNodeExecutor / StartNodeExecutor 会基于
            // command.variables()（即 prePatchVariables）记录真实的 oldValue，并把新值合入下游网关求值。
            Object existingRaw = command.getExtra().get("variables");
            Map<String, Object> cmdVars = new LinkedHashMap<>();
            if (existingRaw instanceof Map<?, ?> m) {
                m.forEach((k, v) -> cmdVars.put(String.valueOf(k), v));
            }
            cmdVars.putAll(stagedForm.projectedVariables());
            command.getExtra().put("variables", cmdVars);
            if (!stagedForm.ignoredVariableKeys().isEmpty()) {
                command.getExtra().put("_ignoredVariableKeys", stagedForm.ignoredVariableKeys());
            }
        }
        RuntimeExecutionOverrides overrides = buildExecutionOverrides(
                command, instanceId, context.token, compiledDef, context.instanceView, false);
        NodeExecutionCommand nodeCommand = new NodeExecutionCommand(
                context.token,
                context.nodeState,
                List.of(command),
                context.commandVariables,
                compiledDef,
                resolveNodeDefinitionProvider(instanceId, context.token),
                overrides);
        // 命令可能产生 MOVE/FORK/SUB_PROCESS 信号；必须使用完整 schedule 继续自动流转，
        // 不能只 dispatch 当前审批节点后把后续节点留在内存信号里。
        // 流转模式决定调度边界：SYNC=整条自动链随命令原子跑完；ASYNC=只跑节点决策，
        // "Token 已推进但节点未激活"的位置落成激活意图，由异步驱动后台续跑。
        TransitionMode mode = resolveTransitionMode(nodeCommand);
        long scheduleStarted = System.nanoTime();
        //推进 Token（唯一"决策"步骤）
        KernelResult result = kernel.schedule(nodeCommand, mode);
        long scheduleNanos = System.nanoTime() - scheduleStarted;

        ExecutionToken updatedToken = result.token();
        ChangeSet changeSet = result.changeSet();
        changeSet.setInstanceId(instanceId);
        if (stagedForm != null) {
            changeSet.setFormRevisionChange(new com.workflow.changeset.FormRevisionChange(
                    instanceId, TenantContext.currentOrLegacy(),
                    stagedForm.formKey(), stagedForm.formVersion(),
                    stagedForm.revisionId(), stagedForm.baseRevisionId()));
            // 若本次表单提交补齐了升级留下的 pendingBackfillVars，在同一 ChangeSet 内原子缩减该清单
            if (context.instanceView != null && !context.instanceView.pendingBackfillVars().isEmpty()) {
                List<String> remaining = new ArrayList<>();
                for (String key : context.instanceView.pendingBackfillVars()) {
                    Object supplied = stagedForm.fullData() == null ? null : stagedForm.fullData().get(key);
                    boolean isPresent = supplied != null && !(supplied instanceof String s && s.isBlank());
                    if (!isPresent) {
                        remaining.add(key);
                    }
                }
                if (remaining.size() < context.instanceView.pendingBackfillVars().size()) {
                    changeSet.setDefinitionRebindChange(new com.workflow.changeset.InstanceDefinitionRebindChange(
                            instanceId, context.instanceView.processDefId(),
                            context.instanceView.definitionVersion(),
                            context.instanceView.processDefId(),
                            context.instanceView.definitionVersion(),
                            remaining));
                }
            }
            // 仅 REJECT（ApprovalNodeExecutor 跳过 applyCommandVariables）需补写 FormVariableChange；
            // RESUBMIT 已由 StartNodeExecutor 基于 prePatchVariables 写入，避免重复覆盖。
            if (command.getAction() == ActionType.REJECT) {
                Map<String, FormVariableChange> existingVarChanges = changeSet.getFormVarChanges();
                stagedForm.projectedVariables().forEach((k, v) -> {
                    if (existingVarChanges != null && existingVarChanges.containsKey(k)) {
                        return;
                    }
                    Object oldV = prePatchVariables.get(k);
                    changeSet.addFormVariableChange(new FormVariableChange(
                            k, oldV == null ? null : VariableCodec.encode(oldV),
                            v == null ? null : VariableCodec.encode(v), null));
                });
            }
        }
        //补全 ChangeSet
        postScheduleProcessing(command, instanceId, context, result, changeSet, mode);
        //WAL/MySQL 确认 → LSN
        long lsn = commitChangeSet(command, instanceId, context, changeSet, commandStarted);
        // 父流程等待状态已持久化（WAL 确认），此时启动子流程实例才没有孤儿窗口：
        // 崩溃时关系表残留 CREATED 记录，由启动恢复扫描补启动。
        launchChildrenIfAny(context.pendingSubProcessLaunches);
        // L1 / WriteBuffer / 内存发布
        persistAndPublish(command, instanceId, shardKey, context, result, changeSet, lsn, mode);
        // 父流程 WAL 已确认且关系 CANCELED 已发布：异步递归取消剩余未完成兄弟子流程（避免同分片自死锁）
        if (subProcessCoordinator != null && context.resumeDecision != null
                && !context.resumeDecision.siblingChildIdsToCancel().isEmpty()) {
            String reason = context.resumeDecision.terminateParent()
                    ? "子流程异常触发父流程终止，系统自动取消剩余未完成子流程"
                    : "主流程子流程节点已达标放行，系统自动取消剩余未完成子流程";
            subProcessCoordinator.cancelSiblingChildren(
                    context.resumeDecision.siblingChildIdsToCancel(), instanceId, reason);
        }

        metrics.commandLatency(instanceId, shardKey, System.nanoTime() - commandStarted);
        log.debug("Kernel 命令调度完成 commandId={} instanceId={} shardKey={} currentNode={} lsn={} "
                        + "forked={} scheduleMs={} totalMs={}",
                command.getCommandId(), instanceId, shardKey, updatedToken.currentNodeKey(), lsn,
                result.hasFork(), scheduleNanos / 1_000_000, (System.nanoTime() - commandStarted) / 1_000_000);
        return true;
    }

    /**
     * 方法说明：父 Flow 实例已终态或进入墓碑态时返回 true（内部恢复回调据此幂等短路）。
     */
    private boolean isInstanceTerminalOrTombstoned(Long instanceId, WorkflowInstanceView instanceView) {
        if (writeBuffer != null && writeBuffer.isTombstoned(instanceId)) {
            return true;
        }
        if (nodeStateContainerManager != null
                && nodeStateContainerManager.status(instanceId).map(this::isTerminalStatus).orElse(false)) {
            return true;
        }
        if (pendingChangeStore != null) {
            String pendingStatus = pendingChangeStore.getAll(instanceId).reversed().stream()
                    .map(ChangeSet::getInstanceStatusChange)
                    .filter(Objects::nonNull)
                    .map(InstanceStatusChange::newStatus)
                    .findFirst().orElse(null);
            if (isTerminalStatus(pendingStatus)) {
                return true;
            }
        }
        return instanceView != null && isTerminalStatus(instanceView.status());
    }

    /**
     * 方法说明：严格按关系绑定的 parentTokenId 读取父 Token（L1 缓存 → 未落库快照 → DB 精确 ID 查询），
     * 绝不回退实例首个 Token 或按节点近似匹配；关系缺失 parentTokenId 时才使用命令携带的 tokenId。
     */
    private ExecutionToken resolveResumeParentToken(Long instanceId, Command command,
                                                    SubProcessRelationChange terminal) {
        Long relationTokenId = terminal.parentTokenId();
        Long expectedTokenId = relationTokenId != null && relationTokenId > 0
                ? relationTokenId : command.getTokenId();
        if (expectedTokenId == null || expectedTokenId <= 0) {
            return null;
        }
        if (command.getTokenId() != null && relationTokenId != null
                && !Objects.equals(command.getTokenId(), relationTokenId)) {
            log.warn("子流程恢复命令 tokenId 与关系绑定不一致，改按关系父 Token 精确校验 commandId={} instanceId={} "
                            + "commandTokenId={} relationTokenId={}",
                    command.getCommandId(), instanceId, command.getTokenId(), relationTokenId);
        }
        return loadTokenStrict(instanceId, expectedTokenId);
    }

    /**
     * 方法说明：判断 Token 是否仍以可恢复状态停留在关系对应的子流程节点上。
     */
    private boolean isWaitingAtResumeNode(ExecutionToken token, SubProcessRelationChange terminal) {
        if (token == null || token.currentNodeKey() == null) {
            return false;
        }
        if (token.tokenState() != TokenState.WAITING && token.tokenState() != TokenState.ACTIVE) {
            return false;
        }
        if (terminal.parentTokenId() != null && token.tokenId() != terminal.parentTokenId()) {
            return false;
        }
        if (terminal.parentNodeDefKey() != null && !terminal.parentNodeDefKey().isBlank()
                && !terminal.parentNodeDefKey().equals(token.currentNodeKey())) {
            return false;
        }
        long actualNodeId = nodeIdFor(token.tokenId(), token.currentNodeKey());
        return Objects.equals(actualNodeId, terminal.parentNodeId());
    }

    /**
     * 方法说明：过期恢复只持久化关系终态与待取消兄弟关系并异步取消兄弟子实例（不改 Token、不回写变量、
     * 不调度节点），供后续回调/恢复扫描幂等收敛。
     */
    private void persistRelationOnly(Command command, Long instanceId, int shardKey,
                                     SubProcessCoordinator.ResumeDecision decision, long commandStarted) {
        SubProcessRelationChange terminal = decision.terminalRelation();
        ChangeSet changeSet = new ChangeSet();
        changeSet.setInstanceId(instanceId);
        changeSet.setNodeId(terminal.parentNodeId());
        changeSet.addSubProcessRelationChange(terminal);
        for (SubProcessRelationChange canceledSibling : decision.canceledSiblingRelations()) {
            changeSet.addSubProcessRelationChange(canceledSibling);
        }
        CommandContext context = new CommandContext(null, null);
        long lsn = commitChangeSet(command, instanceId, context, changeSet, commandStarted);
        if (pendingChangeStore != null) {
            pendingChangeStore.update(instanceId, changeSet);
        }
        if (!context.durablePipelineSubmitted && writeBuffer != null) {
            WriteBuffer.OfferResult offerResult = writeBuffer.offer(changeSet);
            if (offerResult == WriteBuffer.OfferResult.REJECTED_FULL) {
                log.warn("WriteBuffer 队列已满，关系终态 ChangeSet 保留在 WAL 等待重放 instanceId={} lsn={}",
                        instanceId, lsn);
            }
        }
        if (subProcessCoordinator != null && !decision.siblingChildIdsToCancel().isEmpty()) {
            subProcessCoordinator.cancelSiblingChildren(
                    decision.siblingChildIdsToCancel(), instanceId,
                    "主流程子流程节点已完成恢复，系统自动取消剩余未完成子流程");
        }
        if (context.walOrDurableSubmitted) {
            metrics.requestPostWal(System.nanoTime() - context.durableAckNanos);
        }
        metrics.commandLatency(instanceId, shardKey, System.nanoTime() - commandStarted);
        log.debug("过期子流程恢复已仅收敛关系终态 commandId={} instanceId={} childInstanceId={} lsn={}",
                command.getCommandId(), instanceId, terminal.childInstanceId(), lsn);
    }

    /**
     * 方法说明：按精确 tokenId 查询 Token：L1 缓存 → PendingChangeStore 最新快照 → DB findById/实例内精确匹配。
     */
    private ExecutionToken loadTokenStrict(Long instanceId, long tokenId) {
        if (executionTokenCache != null) {
            Optional<ExecutionToken> cached = executionTokenCache.get(tokenId);
            if (cached.isPresent() && cached.get().tokenId() == tokenId) {
                return cached.get();
            }
        }
        // 按 LSN 逆序读取未刷盘 Token 快照，保证返回最新版本
        if (pendingChangeStore != null) {
            List<ChangeSet> pending = pendingChangeStore.getAll(instanceId);
            for (int i = pending.size() - 1; i >= 0; i--) {
                List<ExecutionToken> snapshots = pending.get(i).getTokenSnapshots();
                for (int j = snapshots.size() - 1; j >= 0; j--) {
                    ExecutionToken snapshot = snapshots.get(j);
                    if (snapshot.tokenId() == tokenId) {
                        return snapshot;
                    }
                }
            }
        }
        if (executionTokenRepository != null) {
            Optional<StoredExecutionToken> stored = executionTokenRepository.findById(tokenId);
            if (stored.isPresent()) {
                StoredExecutionToken entry = stored.get();
                if (entry.instanceId() == null || Objects.equals(entry.instanceId(), instanceId)) {
                    ExecutionToken token = entry.token();
                    // DB 命中后回填 L1 缓存，兼容仅支持按实例查询的仓库
                    if (executionTokenCache != null) {
                        executionTokenCache.put(token.tokenId(), token);
                    }
                    return token;
                }
            }
            // 兼容未实现 findById 或仅按实例返回的仓库实现：仅在实例内按 tokenId 精确命中
            for (StoredExecutionToken entry : executionTokenRepository.findByInstanceId(instanceId)) {
                if (entry.token().tokenId() == tokenId) {
                    return entry.token();
                }
            }
        }
        return null;
    }

    /**
     * 方法说明：命令变量帧解析——回写变量叠加进变量帧，保证恢复链下一节点立即可见。
     */
    private void prepareCommandVariables(Command command, Long instanceId, CommandContext context) {
        boolean needVariables = needsVariables(instanceId, context.token, context.instanceView, command)
                || context.resumeDecision != null;
        context.commandVariables = needVariables
                ? resolveVariables(instanceId, context.instanceView, Map.of())
                : Map.of();
        context.preWritebackVariables = context.commandVariables;
        if (context.resumeDecision != null && !context.resumeDecision.writebackVariables().isEmpty()) {
            // 回写变量叠加进命令变量帧：恢复链上的下一节点（网关/审批）立即看到子流程输出
            Map<String, Object> merged = new HashMap<>(context.commandVariables);
            merged.putAll(context.resumeDecision.writebackVariables());
            context.commandVariables = merged;
        }
    }
    private static final class CommandContext {
        private WorkflowInstanceView instanceView;
        private final ExecutionToken token;
        private NodeState nodeState;
        private SubProcessCoordinator.ResumeDecision resumeDecision;
        private Map<String, Object> commandVariables = Map.of();
        private Map<String, Object> preWritebackVariables = Map.of();
        private List<StartSubProcessRequest> pendingSubProcessLaunches = List.of();
        private ExecutionToken completedParent;
        private long durableStartedNanos;
        private long durableAckNanos;
        private boolean durablePipelineSubmitted;
        private boolean walOrDurableSubmitted;

        /** 方法说明：保存单次命令执行期间的实例视图与目标 Token 上下文。 */
        private CommandContext(WorkflowInstanceView instanceView, ExecutionToken token) {
            this.instanceView = instanceView;
            this.token = token;
        }
    }

    /**
     * 方法说明：命令级权限与持久化背压校验——未通过直接抛错，不做任何状态变更。
     */
    private void validateCommand(Command command) {
        boolean delegatedAuthorized = false;
        Long operatorId = command.getOperatorId();
        ActionType action = command.getAction();
        boolean isTaskScopedHuman = command.getTaskId() != null
                && operatorId != null && operatorId > 0L
                && action != null && action != ActionType.TIMEOUT_TRIGGER
                && action != ActionType.SUB_PROCESS_RESUME;
        boolean permissionGranted;
        if (delegationResolver != null && isTaskScopedHuman && command.getInstanceId() != null) {
            String tenantId = TenantContext.currentOrLegacy();
            TaskAuthMeta meta = resolveTaskAuthorizationMeta(command.getInstanceId(), command.getTaskId());
            if (meta.principalUserId() != null && meta.principalUserId() > 0L) {
                long principalId = meta.principalUserId();
                boolean autoTransfer = Boolean.TRUE.equals(command.getExtra().get("delegationAutoTransfer"));
                if (autoTransfer && action == ActionType.TRANSFER) {
                    // 新建独占委托规则触发的在途自动转办：内部系统动作，放行并保留委托审计字段
                    permissionGranted = true;
                    delegatedAuthorized = true;
                } else if (meta.delegatorId() != null && meta.delegatorId() > 0L
                        && operatorId == meta.delegatorId()) {
                    // 实际派给代理人的任务也可能被原审批人通过 taskId 访问。
                    // 独占模式必须按逻辑原审批人拦截，不能退化到通用权限策略而绕过委托约束。
                    Optional<DelegationRule> blocking = delegationResolver.findBlockingExclusiveRule(
                            tenantId, meta.delegatorId(), meta.processDefId(), action);
                    if (blocking.isPresent()) {
                        log.warn("委托授权拒绝（独占委托阻塞原审批人访问代理任务） tenantId={} actorUserId={} principalUserId={} ruleId={} action={}",
                                tenantId, operatorId, meta.delegatorId(), blocking.get().id(), action);
                        throw new DelegationForbiddenException(
                                "当前任务已独占委托给用户 " + blocking.get().delegateUserId()
                                        + "，委托生效期间原审批人不可操作");
                    }
                    // 双方可办模式下保留原审批人的处理权；不写代理审计身份，操作人即原审批人本身。
                    permissionGranted = permissionPolicy == null
                            || permissionPolicy.canExecute(operatorId, action)
                            || delegationResolver.hasAnyActiveRuleAsPrincipal(
                            tenantId, meta.delegatorId(), meta.processDefId(), action);
                } else if (operatorId == principalId && meta.delegatorId() != null && meta.delegatorId() > 0L) {
                    // Case A0：运行时已直接派发给代理人的委托任务（assignee=代理人, delegator=原审批人）
                    permissionGranted = true;
                    delegatedAuthorized = true;
                    command.getExtra().put("delegationPrincipalUserId", meta.delegatorId());
                    if (meta.delegationRuleId() != null) {
                        command.getExtra().put("delegationRuleId", meta.delegationRuleId());
                    }
                } else if (meta.delegatorId() != null && meta.delegatorId() > 0L) {
                    // 已派发的代理任务只能由原审批人或第一跳代理人处理，禁止 A -> B -> C 链式越权；
                    // 非严格归属模式下，允许经由 PermissionPolicy 显式授权的白名单管理员代为处置（不写委托审计字段）。
                    if (!strictTaskOwnership && permissionPolicy != null
                            && permissionPolicy.canExecute(operatorId, action)) {
                        permissionGranted = true;
                    } else {
                        log.warn("委托授权拒绝（禁止链式代理） tenantId={} actorUserId={} principalUserId={} delegateUserId={} action={}",
                                tenantId, operatorId, meta.delegatorId(), principalId, action);
                        throw new DelegationForbiddenException("委托任务仅允许原审批人或第一跳代理人处理，禁止链式转委托");
                    }
                } else if (operatorId == principalId) {
                    // Case A：原审批人亲自处理——先检查是否存在生效中的独占委托规则
                    Optional<DelegationRule> blocking = delegationResolver.findBlockingExclusiveRule(
                            tenantId, principalId, meta.processDefId(), action);
                    if (blocking.isPresent()) {
                        log.warn("委托授权拒绝（独占委托阻塞原审批人） tenantId={} actorUserId={} principalUserId={} ruleId={} action={}",
                                tenantId, operatorId, principalId, blocking.get().id(), action);
                        throw new DelegationForbiddenException(
                                "当前任务已独占委托给用户 " + blocking.get().delegateUserId()
                                        + "，委托生效期间原审批人不可操作");
                    }
                    permissionGranted = permissionPolicy == null
                            || permissionPolicy.canExecute(operatorId, action)
                            || delegationResolver.hasAnyActiveRuleAsPrincipal(
                            tenantId, principalId, meta.processDefId(), action);
                } else {
                    // Case B：非任务原审批人操作——优先判定单跳委托规则
                    Optional<DelegationRule> matched = delegationResolver.resolveMatch(
                            new DelegationRequest(tenantId, operatorId, principalId, meta.processDefId(), action));
                    if (matched.isPresent()) {
                        permissionGranted = true;
                        delegatedAuthorized = true;
                        command.getExtra().put("delegationPrincipalUserId", principalId);
                        command.getExtra().put("delegationRuleId", matched.get().id());
                    } else if (strictTaskOwnership) {
                        log.warn("委托授权拒绝（严格归属模式下未命中有效委托规则） tenantId={} actorUserId={} principalUserId={} action={}",
                                tenantId, operatorId, principalId, action);
                        throw new DelegationForbiddenException(
                                "当前操作人无权代办用户 " + principalId + " 的任务（未命中有效单跳委托规则）");
                    } else {
                        permissionGranted = permissionPolicy == null
                                || permissionPolicy.canExecute(operatorId, action);
                        if (!permissionGranted) {
                            log.warn("委托授权拒绝（未命中委托规则且不在白名单） tenantId={} actorUserId={} principalUserId={} action={}",
                                    tenantId, operatorId, principalId, action);
                        }
                    }
                }
            } else {
                permissionGranted = permissionPolicy == null
                        || permissionPolicy.canExecute(operatorId, action);
            }
        } else {
            permissionGranted = permissionPolicy == null
                    || (operatorId == null
                    ? permissionPolicy.canSystemExecute(action)
                    : permissionPolicy.canExecute(operatorId, action));
        }
        if (!permissionGranted) {
            throw new SecurityException("操作人未被授权执行命令 commandId=" + command.getCommandId());
        }
        if ((durableCommitter != null && durableCommitter.isBackpressured())
                || (walDispatcher != null && durableCommitter == null && walDispatcher.isBackpressured())
                || (writeBuffer != null && writeBuffer.isBackpressured())
                || (databasePoolPressure != null && databasePoolPressure.isBackpressured())) {
            metrics.backpressureRejected();
            if (log.isDebugEnabled()) {
                DatabasePoolPressure.Snapshot pool = databasePoolPressure == null ? null : databasePoolPressure.snapshot();
                log.debug("命令背压拒绝 commandId={} durableCommitter={} walDispatcher={} writeBuffer={} pool={}",
                        command.getCommandId(),
                        durableCommitter != null && durableCommitter.isBackpressured(),
                        walDispatcher != null && durableCommitter == null && walDispatcher.isBackpressured(),
                        writeBuffer != null && writeBuffer.isBackpressured(),
                        pool == null ? "n/a"
                                : "active=" + pool.active() + "/total=" + pool.total() + "/waiting=" + pool.waiting());
            }
            throw new SystemBusyException(
                    "workflow persistence pipeline is backpressured; retry with the same commandId");
        }
        if (databasePoolPressure != null) {
            DatabasePoolPressure.Snapshot pool = databasePoolPressure.snapshot();
            metrics.databasePool(pool.active(), pool.idle(), pool.total(), pool.waiting());
        }
        if (permissionPolicy != null
                && (action == ActionType.ADD_SIGN || action == ActionType.TRANSFER)) {
            if (delegatedAuthorized) {
                if (command.getTargetAssigneeId() == null) {
                    throw new SecurityException("操作人未被授权将任务交给目标用户 commandId=" + command.getCommandId());
                }
            } else if (!permissionPolicy.canAssign(operatorId, command.getTargetAssigneeId(), action)) {
                throw new SecurityException("操作人未被授权将任务交给目标用户 commandId=" + command.getCommandId());
            }
        }
    }

    /** 方法说明：解析任务鉴权元数据（优先从 PendingChangeStore 读取未落库新任务与启动定义）。 */
    private TaskAuthMeta resolveTaskAuthorizationMeta(Long instanceId, Long taskId) {
        Long principalUserId = null;
        Long processDefId = null;
        Long delegatorId = null;
        Long delegationRuleId = null;
        if (pendingChangeStore != null && instanceId != null) {
            for (ChangeSet cs : pendingChangeStore.getAll(instanceId)) {
                if (processDefId == null && cs.getInstanceStartChange() != null) {
                    processDefId = cs.getInstanceStartChange().processDefId();
                }
                if (principalUserId == null && taskId != null) {
                    for (NewTask nt : cs.getNewTasks()) {
                        if (Objects.equals(nt.id(), taskId)) {
                            principalUserId = nt.assigneeId();
                            delegatorId = nt.delegatorId();
                            delegationRuleId = nt.delegationRuleId();
                            break;
                        }
                    }
                }
            }
        }
        if (principalUserId == null && taskInstanceMapper != null && taskId != null) {
            TaskInstanceEntity taskEntity = taskInstanceMapper.selectById(taskId);
            if (taskEntity != null) {
                principalUserId = taskEntity.getAssigneeId();
                delegatorId = taskEntity.getDelegatorId();
                delegationRuleId = taskEntity.getDelegationRuleId();
                if (processDefId == null) {
                    processDefId = taskEntity.getProcessDefId();
                }
            }
        }
        if (processDefId == null && workflowInstanceRepository != null && instanceId != null) {
            WorkflowInstanceView view = workflowInstanceRepository.findById(instanceId).orElse(null);
            if (view != null) {
                processDefId = view.processDefId();
            }
        }
        return new TaskAuthMeta(principalUserId, processDefId, delegatorId, delegationRuleId);
    }

    /** 任务鉴权最小元数据（当前办理人、流程定义 ID、派发被代理人与命中的委托规则 ID）。 */
    private record TaskAuthMeta(Long principalUserId, Long processDefId, Long delegatorId, Long delegationRuleId) { }

    /**
     * 方法说明：加载实例视图与目标 Token，并拒绝终态实例/过期任务命令。
     * 实例控制面状态优先走内存 Holder（缺失才读 DB 一次，终态拒绝与变量基线共用），消除每命令一次 DB 读。
     */
    private CommandContext loadCommandContext(Command command, Long instanceId) {
        WorkflowInstanceView instanceView = null;
        if (workflowInstanceRepository != null
                && (nodeStateContainerManager == null || nodeStateContainerManager.status(instanceId).isEmpty())) {
            instanceView = workflowInstanceRepository.findById(instanceId).orElse(null);
        }
        rejectTerminalInstance(instanceId, instanceView);
        ExecutionToken token = loadToken(instanceId, command);
        // 任务/超时命令必须落在 Token 当前节点：任务所属节点与 Token 位置不一致说明命令已过期
        // （节点已终态/已流转，如网关 fork 后旧分支任务被重复提交）。若不拒绝，命令会以
        // "旧 nodeId + Token 当前节点 key"的混合状态派发——Token 停在网关时会导致重复 fork、
        // 任务被反复作废重建（实测 9 次重复 fork / 70 个 VOIDED 任务）。
        // SUB_PROCESS_RESUME 等实例级命令不在此列：恢复语义由协调器按 stillWaitingAtSubNode 处理。
        boolean nodeScopedCommand = command.getTaskId() != null
                || command.getExtra().get("timeoutTaskIds") instanceof List<?>;
        if (nodeScopedCommand && command.getNodeId() != null && token.currentNodeKey() != null
                && nodeIdFor(token.tokenId(), token.currentNodeKey()) != command.getNodeId()) {
            throw new WorkflowNodeTerminalException(command.getNodeId());
        }
        return new CommandContext(instanceView, token);
    }

    /**
     * 方法说明：加载节点状态并校验任务归属（Holder 陈旧时做一次 DB+WAL 读修复）；
     * 陌生任务/终态节点直接拒绝，避免混合状态派发。
     */
    private NodeState loadAndValidateNodeState(Command command, Long instanceId, ExecutionToken token) {
        Long nodeId = command.getNodeId() != null ? command.getNodeId() : 1L;
        NodeState nodeState;
        if (nodeStateContainerManager != null) {
            nodeState = nodeStateContainerManager.getOrHydrate(instanceId, nodeId, token.currentNodeKey());
        } else {
            nodeState = nodeStateRepository == null
                    ? NodeState.freshInit(instanceId, nodeId, token.currentNodeKey(), 1)
                    : nodeStateRepository.find(instanceId, nodeId, token.currentNodeKey())
                    .orElseGet(() -> NodeState.freshInit(instanceId, nodeId, token.currentNodeKey(), 1));
            mergePendingNodeChanges(nodeState, instanceId, nodeId);
        }
        // 派发诊断：命令目标节点 / Token 位置 / 节点状态三者必须一致；不一致是"混合状态派发"的
        // 直接证据（历史上导致网关重复 fork）。保留 DEBUG 级供排障。
        log.debug("Kernel 派发准备 commandId={} instanceId={} commandNodeId={} tokenId={} "
                        + "executionNode={} stateNodeId={} stateNodeKey={}",
                command.getCommandId(), instanceId, command.getNodeId(), token.tokenId(),
                token.currentNodeKey(), nodeState.getNodeId(), nodeState.getNodeDefKey());
        if (command.getTaskId() != null) {
            if (nodeStateRepository != null && !nodeState.hasTask(command.getTaskId())) {
                // 防御性读修复：Holder 可能是"预注册占位/被其他进程推进后的陈旧副本"，
                // 任务已持久化但 Holder 未含 → 强制从 DB 基线 + WAL 增量重建一次再判定，
                // 避免跨节点/重启窗口下合法命令被误拒（重建仍缺失才判定任务不属于当前节点）。
                NodeState refreshed = nodeStateRepository
                        .find(instanceId, nodeId, token.currentNodeKey())
                        .orElse(null);
                if (refreshed != null) {
                    mergePendingNodeChanges(refreshed, instanceId, nodeId);
                    if (refreshed.hasTask(command.getTaskId())) {
                        nodeState = refreshed;
                        if (nodeStateContainerManager != null) {
                            nodeStateContainerManager.publish(refreshed, 0L);
                        }
                    }
                }
            }
            if (nodeStateRepository != null && !nodeState.hasTask(command.getTaskId())) {
                throw new IllegalArgumentException("task does not belong to active node, taskId=" + command.getTaskId());
            }
            // 无持久化恢复器仅用于兼容内存单测/扩展；生产配置始终走上面的任务归属校验。
            if (nodeStateRepository == null) {
                nodeState.registerTask(command.getTaskId());
            }
            if (nodeState.isTerminated()) {
                throw new WorkflowNodeTerminalException(nodeId);
            }
            if (requiresPendingTask(command.getAction()) && nodeState.hasTask(command.getTaskId())) {
                TaskStatus currentTaskStatus = nodeState.getStatus(command.getTaskId());
                if (currentTaskStatus != TaskStatus.PENDING) {
                    throw new WorkflowNodeTerminalException(
                            "workflow task is already completed, taskId=" + command.getTaskId()
                                    + ", status=" + currentTaskStatus);
                }
            }
        }
        Object timeoutTaskIds = command.getExtra().get("timeoutTaskIds");
        if (timeoutTaskIds instanceof List<?> ids) {
            if (nodeState.isTerminated()) {
                throw new WorkflowNodeTerminalException(nodeId);
            }
            for (Object rawTaskId : ids) {
                if (!(rawTaskId instanceof Number number)) {
                    throw new IllegalArgumentException("timeoutTaskIds must contain numeric task IDs");
                }
                // 仅在无持久化仓库的纯内存测试场景补充登记；生产环境下节点任务由水合还原，
                // 严禁把上一周期旧定时任务 ID 重新注入新激活周期的 NodeState。
                if (nodeStateRepository == null) {
                    nodeState.registerTask(number.longValue());
                }
            }
        }
        return nodeState;
    }

    /** 方法说明：判断动作是否要求目标任务当前必须处于 PENDING（超时等系统调度动作允许对已完结任务幂等跳过）。 */
    private static boolean requiresPendingTask(ActionType action) {
        return action == ActionType.APPROVE
                || action == ActionType.REJECT
                || action == ActionType.TRANSFER
                || action == ActionType.ADD_SIGN
                || action == ActionType.REJECT_TO_NODE
                || action == ActionType.JUMP_TO_NODE
                || action == ActionType.RESUBMIT;
    }

    /** 方法说明：加载动态指派、退回路由栈、已访问历史节点与退回目标历史审批人。 */
    private RuntimeExecutionOverrides buildExecutionOverrides(
            Command command,
            Long instanceId,
            ExecutionToken token,
            CompiledDefinition compiledDef,
            WorkflowInstanceView instanceView,
            boolean returningToStartFlag) {
        if (runtimeOverrideLoader == null) {
            return RuntimeExecutionOverrides.empty();
        }
        RuntimeExecutionOverrides overrides = runtimeOverrideLoader.loadOverrides(
                instanceId, token.tokenId(), compiledDef, instanceView, returningToStartFlag);
        // REJECT_TO_NODE 且目标节点采用历史审批人策略时，注入目标节点上一轮通过人
        if (command != null && command.getAction() == ActionType.REJECT_TO_NODE
                && compiledDef != null && compiledDef.graph() != null
                && token.currentNodeKey() != null
                && !command.getExtra().containsKey(SubProcessCoordinator.EXTRA_PARENT_RETURN_TARGET)) {
            ExecutionGraphNode sourceNode = compiledDef.graph().node(token.currentNodeKey()).orElse(null);
            if (sourceNode != null
                    && sourceNode.returnPolicy().assigneeMode() == ReturnAssigneeMode.HISTORICAL_APPROVERS) {
                String targetKey = command.getTargetNodeDefKey();
                if ((targetKey == null || targetKey.isBlank()) && sourceNode.returnPolicy().hasFixedTarget()) {
                    targetKey = sourceNode.returnPolicy().fixedTargetNodeKey();
                }
                if (targetKey != null && !targetKey.isBlank()
                        && !targetKey.equals(compiledDef.startNodeKey())) {
                    List<Long> historical = runtimeOverrideLoader.resolveHistoricalApprovers(
                            instanceId, token.tokenId(), targetKey.trim());
                    if (!historical.isEmpty()) {
                        overrides = overrides.withReturnTargetAssignees(Map.of(targetKey.trim(), historical));
                    }
                }
            }
        } else if (command == null && compiledDef != null && token.currentNodeKey() != null
                && !token.currentNodeKey().equals(compiledDef.startNodeKey())) {
            // ASYNC 续跑激活退回目标节点时，从活跃退回路由还原历史审批人
            // ASYNC 续跑激活退回目标节点时，同样按活跃退回路由还原 HISTORICAL_APPROVERS
            RuntimeExecutionOverrides.ActiveReturnRoute activeRoute =
                    overrides.topReturnRouteFor(token.tokenId(), token.currentNodeKey()).orElse(null);
            if (activeRoute != null
                    && activeRoute.assigneeMode() == ReturnAssigneeMode.HISTORICAL_APPROVERS) {
                List<Long> historical = runtimeOverrideLoader.resolveHistoricalApprovers(
                        instanceId, token.tokenId(), token.currentNodeKey());
                if (!historical.isEmpty()) {
                    overrides = overrides.withReturnTargetAssignees(Map.of(token.currentNodeKey(), historical));
                }
            }
        }
        return overrides;
    }

    /**
     * 方法说明：子流程任务退回/跳转到主流程——目标不在子定义、但在父定义中时打标，
     * 子实例终态事件据此携带父目标节点；子实例以终态收口，父 Token 由恢复链移动。
     */
    private void applyParentReturnTargetIfNeeded(Command command, Long instanceId, ExecutionToken token) {
        if (subProcessCoordinator == null || command.getTargetNodeDefKey() == null
                || (command.getAction() != ActionType.JUMP_TO_NODE
                && command.getAction() != ActionType.REJECT_TO_NODE)) {
            return;
        }
        String parentTarget = subProcessCoordinator.resolveParentReturnTarget(
                instanceId, command.getTargetNodeDefKey(), resolveCompiledDefinition(instanceId, token));
        if (parentTarget != null) {
            command.getExtra().put(SubProcessCoordinator.EXTRA_PARENT_RETURN_TARGET, parentTarget);
        }
    }

    /**
     * 方法说明：调度后的变更收口——Token 快照、子流程编排、fork 父推进、实例终态事件与网关重评估。
     */
    private void postScheduleProcessing(Command command, Long instanceId, CommandContext context,
                                        KernelResult result, ChangeSet changeSet, TransitionMode mode) {
        ExecutionToken updatedToken = result.token();
        addTokenSnapshots(changeSet, updatedToken, result.parentToken(), result.forkedTokens(), null);
        context.completedParent = completeAndContinueParentScope(
                instanceId, result.scopeCompletion(), changeSet, context.instanceView,
                updatedToken, result.parentToken(), result.forkedTokens(), mode);
        // 子流程编排：启动意图落实（解析 key、预生成子实例 ID、登记 CREATED 关系、父 Token 挂起）
        // 与恢复命令持久化（关系终态 CAS、变量回写、挂起快照），全部在 WAL 之前完成。
        if (subProcessCoordinator != null) {
            if (!changeSet.getSubProcessLaunches().isEmpty()) {
                // 父实例行可能尚未被 WriteBuffer 异步刷盘（启动后立刻进入子流程节点）：
                // 实例视图优先用待落库 InstanceStartChange 兜底，避免子流程编排拿不到定义绑定。
                context.instanceView = resolveInstanceViewForSubProcess(instanceId, context.instanceView);
                context.pendingSubProcessLaunches = subProcessCoordinator.prepareLaunches(
                        changeSet, updatedToken, context.instanceView, context.commandVariables);
            }
            if (context.resumeDecision != null) {
                if (context.resumeDecision.terminalRelation() != null) {
                    changeSet.addSubProcessRelationChange(context.resumeDecision.terminalRelation());
                }
                for (var canceledSibling : context.resumeDecision.canceledSiblingRelations()) {
                    changeSet.addSubProcessRelationChange(canceledSibling);
                }
                final Map<String, Object> parentFrame = context.preWritebackVariables;
                context.resumeDecision.writebackVariables().forEach((key, value) ->
                        changeSet.addFormVariableChange(new FormVariableChange(
                                key,
                                parentFrame.get(key) == null ? null
                                        : VariableCodec.encode(parentFrame.get(key)),
                                VariableCodec.encode(value), null)));
                if (context.resumeDecision.keepWaiting()) {
                    // 快照后置覆盖：挂起 Token 以 WAITING 状态落库，保证恢复语义可持久化
                    changeSet.addTokenSnapshot(updatedToken.withTokenState(TokenState.WAITING));
                }
            }
        }
        // 分支全部完成后推进 fork 父 Token：网关父 Token 等待子分支结束，没有子完成事件；
        // 若不显式推进，父 Token 会永远停留在网关上（合并产物完成不代表父 Token 完成）。
        // 必须先加入本命令快照，propagate 才能看到分支的最终状态。
        boolean terminalInstance = changeSet.getInstanceStatusChange() != null
                && isTerminalStatus(changeSet.getInstanceStatusChange().newStatus());
        boolean allBranchesCompleted = terminalInstance
                || propagateParentCompletion(instanceId, changeSet, updatedToken, result.forkedTokens());
        // 实例终态 = 全部 Token 完成（无 ACTIVE/WAITING/JOINING token）且无显式状态变更。
        // 不能只认当前命令的 ROOT Token：子流程/多实例完成时 updatedToken 是
        // SUB_PROCESS/MULTI_INSTANCE scope 的子 Token，父 ROOT 由 propagate 推进为 COMPLETED。
        if (!terminalInstance && allBranchesCompleted) {
            changeSet.setInstanceStatusChange(new InstanceStatusChange("RUNNING", "COMPLETED"));
        }
        // 终态实例不允许残留活跃分支：只在“本命令显式进入终态”时扫描取消，
        // 正常“所有分支自然完成”不需要额外查询仓库。
        if (terminalInstance) {
            cancelUnfinishedTokensWhenTerminal(instanceId, changeSet, updatedToken,
                    result.parentToken(), result.forkedTokens(), context.completedParent);
        }
        // 子流程实例进入终态：发出 SUB_PROCESS_COMPLETED 回调事件（与终态 ChangeSet 同批落库，
        // 事件 Outbox 保证重启后不丢），由监听器把恢复命令投递给父流程分片。
        boolean suppressCompletionEvent = Boolean.TRUE.equals(
                command.getExtra().get(SubProcessCoordinator.EXTRA_SUPPRESS_COMPLETION_EVENT));
        if (!suppressCompletionEvent && subProcessCoordinator != null && changeSet.getInstanceStatusChange() != null
                && isTerminalStatus(changeSet.getInstanceStatusChange().newStatus())) {
            subProcessCoordinator.maybeEmitCompletionEvent(
                    instanceId, changeSet.getInstanceStatusChange().newStatus(), changeSet,
                    (String) command.getExtra().get(SubProcessCoordinator.EXTRA_PARENT_RETURN_TARGET));
        }
        // 审批携带变量变更且流程尚未终态时，仅当定义含条件网关才重算挂起网关，避免简单线性终态白查一次 token 仓库
        CompiledDefinition compiledDef = resolveCompiledDefinition(instanceId, updatedToken);
        if (!terminalInstance
                && command.getAction() == ActionType.APPROVE
                && command.getExtra().get("variables") instanceof Map<?, ?> vars && !vars.isEmpty()
                && (compiledDef == null || hasConditionalGateway(compiledDef))) {
            reassessPendingGateways(changeSet, instanceId, updatedToken, context.instanceView);
        }
        // B2 统一边界 2：WAL 提交前对 ChangeSet 的变量变更统一应用 variableMode 过滤与路径裁剪
        applyVariableScopeFilterIfUsedOnly(command, instanceId, compiledDef, changeSet);
        // 自动链重入已持久化自动节点（如终态复活后再次进入 END）：校准期望版本，防乐观锁冲突
        reconcileAutoNodeStatusVersions(instanceId,
                context.nodeState == null ? null : context.nodeState.getNodeId(), changeSet);
        // 热路径纯内存构造可撤回操作台账，随同一 WAL / WriteBuffer 原子提交（零额外 DB 查询）
        recordActionRecallFrame(command, instanceId, context, result, changeSet, compiledDef);
    }

    /** 方法说明：USED_ONLY 模式下在进 WAL 前统一裁剪 ChangeSet 变量变更，避免未引用字段污染 WAL 与 form_variable。 */
    private void applyVariableScopeFilterIfUsedOnly(Command command,
                                                    Long instanceId,
                                                    CompiledDefinition compiledDef,
                                                    ChangeSet changeSet) {
        if (compiledDef == null || changeSet == null
                || compiledDef.variableMode() != com.workflow.common.enums.VariableMode.USED_ONLY
                || changeSet.getFormVarChanges().isEmpty()) {
            return;
        }
        Map<String, Object> decodedNew = new LinkedHashMap<>();
        for (var entry : changeSet.getFormVarChanges().entrySet()) {
            FormVariableChange ch = entry.getValue();
            decodedNew.put(entry.getKey(), ch.newValue() == null ? null : VariableCodec.decode(ch.newValue()));
        }
        var filterResult = com.workflow.runtime.variable.VariableScopeFilter.filter(
                compiledDef, decodedNew, "command:" + instanceId);
        Map<String, FormVariableChange> retained = new LinkedHashMap<>();
        for (var entry : filterResult.kept().entrySet()) {
            FormVariableChange orig = changeSet.getFormVarChanges().get(entry.getKey());
            String newEncoded = entry.getValue() == null ? null : VariableCodec.encode(entry.getValue());
            retained.put(entry.getKey(), new FormVariableChange(
                    entry.getKey(),
                    orig == null ? null : orig.oldValue(),
                    newEncoded,
                    orig == null ? null : orig.expectedVersion()));
        }
        changeSet.replaceFormVariableChanges(retained);
        if (!filterResult.ignoredKeys().isEmpty() && command != null) {
            command.getExtra().put("_ignoredVariableKeys", filterResult.ignoredKeys());
        }
    }

    /** 方法说明：分片串行区内执行表单权限校验、必填校验与字段级三方合并；无表单或无协调器时返回 null。 */
    @SuppressWarnings("unchecked")
    private com.workflow.form.FormSubmissionCoordinator.StagedSubmission prepareAndReconcileFormPatchInShard(
            Command command, Long instanceId, CommandContext context, CompiledDefinition compiledDef) {
        com.workflow.form.FormSubmissionCoordinator coordinator = this.formSubmissionCoordinator;
        if (coordinator == null || compiledDef == null || command == null) {
            return null;
        }
        ActionType action = command.getAction();
        if (action != ActionType.APPROVE && action != ActionType.REJECT && action != ActionType.RESUBMIT) {
            return null;
        }
        ExecutionGraphNode nodeDef = (context.token != null && compiledDef.graph() != null)
                ? compiledDef.graph().node(context.token.currentNodeKey()).orElse(null) : null;
        Object rawPatch = command.getExtra().get("formPatch");
        Map<String, Object> formPatch = null;
        if (rawPatch instanceof Map<?, ?> m && !m.isEmpty()) {
            formPatch = new LinkedHashMap<>();
            for (var e : m.entrySet()) {
                formPatch.put(String.valueOf(e.getKey()), e.getValue());
            }
        }
        Long baseRevId = null;
        Object rawBase = command.getExtra().get("baseRevisionId");
        if (rawBase instanceof Number num) {
            baseRevId = num.longValue();
        } else if (rawBase instanceof String s && !s.isBlank()) {
            baseRevId = Long.parseLong(s.trim());
        }
        String tenantId = TenantContext.currentOrLegacy();
        List<String> backfill = context.instanceView == null ? List.of() : context.instanceView.pendingBackfillVars();
        boolean isReject = action == ActionType.REJECT;
        var staged = coordinator.prepareTaskPatchSubmission(
                tenantId, instanceId, command.getTaskId(), compiledDef, nodeDef,
                formPatch, baseRevId, isReject, command.getOperatorId(), backfill);
        if (staged == null) {
            return null;
        }
        return coordinator.reconcileInShard(
                tenantId, instanceId, command.getTaskId(), compiledDef, nodeDef,
                staged, formPatch, command.getOperatorId());
    }

    /**
     * 方法说明：WAL/同步持久化提交——失败即抛错拒绝推进状态；记录 durableAck 与 preWal 指标。
     */
    private long commitChangeSet(Command command, Long instanceId, CommandContext context,
                                 ChangeSet changeSet, long commandStarted) {
        long lsn = 0L;
        long beforeDurableNanos = System.nanoTime();
        context.durableStartedNanos = beforeDurableNanos;
        context.durablePipelineSubmitted = durableCommitter != null && changeSet != null;
        context.walOrDurableSubmitted = (context.durablePipelineSubmitted || walDispatcher != null) && changeSet != null;
        boolean mysqlCommitted = context.durablePipelineSubmitted && durableCommitter instanceof MySqlGroupCommitter;
        if (context.durablePipelineSubmitted) {
            try {
                lsn = durableCommitter.submit(changeSet).join();
                context.durableAckNanos = System.nanoTime();
                metrics.requestDurableAck(context.durableAckNanos - beforeDurableNanos);
                log.debug("Kernel 命令持久化确认 mode={} commandId={} instanceId={} lsn={}",
                        mysqlCommitted ? "MYSQL" : "WAL", command.getCommandId(), instanceId, lsn);
            } catch (Exception error) {
                throw new IllegalStateException("持久化提交失败，拒绝推进状态 instanceId=" + instanceId, error);
            }
        } else if (walDispatcher != null && changeSet != null) {
            try {
                lsn = walDispatcher.submit(changeSet).join();
                context.durableAckNanos = System.nanoTime();
                metrics.requestDurableAck(context.durableAckNanos - beforeDurableNanos);
                log.debug("Kernel 命令 WAL 确认 commandId={} instanceId={} lsn={}",
                        command.getCommandId(), instanceId, lsn);
            } catch (Exception error) {
                log.error("Kernel 命令 WAL 提交失败，拒绝推进状态 instanceId={} commandId={}",
                        instanceId, command.getCommandId(), error);
                throw new IllegalStateException("WAL 提交失败，拒绝推进状态 instanceId=" + instanceId, error);
            }
        }
        if (context.walOrDurableSubmitted) {
            metrics.requestPreWal(beforeDurableNanos - commandStarted);
        }
        return lsn;
    }

    /**
     * 方法说明：子流程启动——父等待状态已持久化（WAL 确认）后才启动，避免孤儿窗口。
     */
    private void launchChildrenIfAny(List<StartSubProcessRequest> pending) {
        if (subProcessCoordinator != null && !pending.isEmpty()) {
            subProcessCoordinator.launchChildren(pending);
        }
    }

    /**
     * 方法说明：Token 快照持久化、L1 发布、WriteBuffer 投递与内存态统一发布（命令/异步续跑共用语义）。
     */
    private void persistAndPublish(Command command, Long instanceId, int shardKey, CommandContext context,
                                   KernelResult result, ChangeSet changeSet, long lsn, TransitionMode mode) {
        ExecutionToken updatedToken = result.token();
        if (!changeSet.getFormVarChanges().isEmpty()) {
            formVariablePresenceCache.put(instanceId, Boolean.TRUE);
        }
        // 生产链路中 WAL 已经记录完整 ChangeSet，L1 缓存承接本节点后续命令，
        // execution_token 由 WriteBuffer 批量落库，避免每个命令额外执行一次同步 MySQL CAS。
        boolean executionPersistenceDeferred = context.durablePipelineSubmitted || (walDispatcher != null
                && writeBuffer != null
                && executionTokenCache != null);
        boolean persisted = executionPersistenceDeferred || walDispatcher == null
                ? (executionPersistenceDeferred || persistWithoutWal(instanceId, lsn, updatedToken))
                : executionTokenRepository.saveIfNewer(instanceId, lsn, updatedToken);
        if (!persisted) {
            throw new ExecutionTokenConflictException(
                    "Token 已被更新，拒绝覆盖 instanceId=" + instanceId
                            + " tokenId=" + updatedToken.tokenId() + " lsn=" + lsn);
        }
        if (!executionPersistenceDeferred && result.parentToken() != null) {
            persistFork(instanceId, lsn, result.parentToken());
        }
        if (!executionPersistenceDeferred) {
            result.forkedTokens().forEach(child -> persistFork(instanceId, lsn, child));
        }
        if (context.completedParent != null) {
            if (!executionPersistenceDeferred) {
                Map<Long, ExecutionToken> latestSnapshots = new LinkedHashMap<>();
                if (changeSet != null) {
                    changeSet.getTokenSnapshots().forEach(snap -> latestSnapshots.put(snap.tokenId(), snap));
                }
                latestSnapshots.put(context.completedParent.tokenId(), context.completedParent);
                latestSnapshots.values().stream()
                        .filter(snap -> snap.tokenId() != updatedToken.tokenId())
                        .forEach(snap -> persistFork(instanceId, lsn, snap));
            }
            if (executionTokenCache != null) {
                executionTokenCache.put(context.completedParent);
            }
            log.debug("父 Scope 汇聚完成并已绑定 WAL instanceId={} parentTokenId={} currentNode={}",
                    instanceId, context.completedParent.tokenId(), context.completedParent.currentNodeKey());
        }
        if (executionTokenCache != null) {
            // 先写调度结果 Token，再用 ChangeSet 快照最后覆盖，确保子流程 WAITING/keepWaiting、
            // 汇聚 COMPLETED 与终态 CANCELED 等后置覆盖快照在 L1 中胜出，不被旧 ACTIVE 状态反超。
            executionTokenCache.put(updatedToken);
            if (executionPersistenceDeferred && result.parentToken() != null) {
                executionTokenCache.put(result.parentToken());
            }
            if (executionPersistenceDeferred) {
                result.forkedTokens().forEach(executionTokenCache::put);
            }
            if (changeSet != null) {
                changeSet.getTokenSnapshots().forEach(executionTokenCache::put);
            }
            // 同步刷新 instanceId -> 根 Token 快照（优先取 ChangeSet 最后覆盖后的根快照）
            ExecutionToken instanceKeyToken = null;
            if (changeSet != null) {
                for (ExecutionToken snap : changeSet.getTokenSnapshots()) {
                    if (snap.parentTokenId() == null) {
                        instanceKeyToken = snap;
                    }
                }
            }
            if (instanceKeyToken == null) {
                instanceKeyToken = (result.parentToken() != null && result.parentToken().parentTokenId() == null)
                        ? result.parentToken()
                        : (updatedToken != null && updatedToken.parentTokenId() == null ? updatedToken : null);
            }
            if (instanceKeyToken != null) {
                executionTokenCache.put(instanceId, instanceKeyToken);
            }
        }
        // WAL/同步持久化确认后统一发布内存态：状态缓存、任务路由、待办源、节点 Holder、终态清理。
        // 必须在非 durablePipeline 路径投递 WriteBuffer 之前执行，确保 pendingChangeStore.update 先于 flush/evict。
        // 命令路径与异步续跑路径共用（见 processOne），保证两条路径的内存发布语义一致。
        publishCommittedState(instanceId, context.nodeState, updatedToken, result, changeSet, lsn);
        if (!context.durablePipelineSubmitted && writeBuffer != null && changeSet != null) {
            WriteBuffer.OfferResult offerResult = writeBuffer.offer(changeSet);
            if (offerResult == WriteBuffer.OfferResult.REJECTED_FULL) {
                // WAL 已确认，拒绝只表示本地异步队列暂满；启动恢复会按 pending_change LSN 重放。
                log.warn("WriteBuffer 队列已满，ChangeSet 保留在 WAL 等待恢复重放 instanceId={} lsn={} shardKey={}",
                        instanceId, lsn, shardKey);
            }
        }
        // 异步模式（ASYNC）：决策单元已提交，把"Token 已推进但节点未激活"的激活意图
        // 交给异步驱动后台续跑——下游自动链与本次请求解耦，请求即刻返回。
        if (mode == TransitionMode.ASYNC
                && changeSet != null && !changeSet.getActivationIntents().isEmpty()) {
            triggerAsyncContinuation(instanceId);
        }
        if (context.walOrDurableSubmitted) {
            metrics.requestPostWal(System.nanoTime() - context.durableAckNanos);
        }
    }

    // ────────────────────────────────────────────────────────────────
    // 异步流转驱动（TransitionMode.ASYNC）
    // ────────────────────────────────────────────────────────────────

    /**
     * 单次触发最多处理的激活意图数：防止单次续跑批把实例分片队列长时间占满，
     * 超出的部分由下一轮触发或恢复扫描接管（每轮各自独立 WAL 单元，无状态丢失）。
     */
    private static final int INTENTS_PER_TRIGGER = 32;
    /**
     * 激活意图处理失败的最大尝试次数，超限置 FAILED 交管理员人工处理。
     */
    private static final int INTENT_MAX_ATTEMPTS = 5;
    /**
     * 意图处理失败后的退避重试间隔（秒），由恢复扫描按 next_retry_at 决定是否补投。
     */
    private static final long INTENT_RETRY_BACKOFF_SECONDS = 10L;
    /**
     * 决策单元刚提交时意图行可能还在 WriteBuffer 队列（毫秒级滞后），
     * 第一轮轮询空时短暂等待后再查一次，避免"即时触发"落空。
     */
    private static final long INTENT_POLL_INTERVAL_MS = 25L;

    /**
     * 方法说明：触发实例的异步续跑——把"处理该实例待激活意图"作为内部命令投入同一分片队列。
     *
     * <p>为什么必须走分片队列：续跑段（dispatch + 自动流转）与用户命令共享同一份
     * NodeState/Token 状态，若绕过分片串行直连内核，会与并发用户命令产生竞态；
     * 入队后由 SerialShardExecutor 保证同实例命令串行执行，顺序天然正确。</p>
     *
     * <p>意图行的持久化来源是决策单元 ChangeSet（同 WAL 记录），由 WriteBuffer 异步
     * 刷入 activation_intent 表；本方法入队的任务轮询该表领取 PENDING 行处理。
     * 若入队失败（停机/队列满）无需补偿——恢复扫描按表内状态补投，不丢。</p>
     */
    @Override
    public void triggerAsyncContinuation(Long instanceId) {
        if (instanceId == null || activationIntentMapper == null) {
            return;
        }
        if (serialShardExecutor != null) {
            String callerTenant = TenantContext.currentOrLegacy();
            try {
                Command internal = new Command();
                internal.setAction(ActionType.AUTO_ACTIVATE);
                internal.setInstanceId(instanceId);
                serialShardExecutor.submit(internal, () -> {
                    try (TenantContext.Scope ignored = TenantContext.open(callerTenant)) {
                        return processPendingActivations(instanceId);
                    }
                });
            } catch (RejectedExecutionException error) {
                log.warn("异步续跑入队失败，等待恢复扫描补投 instanceId={} message={}",
                        instanceId, error.getMessage());
            }
        } else {
            processPendingActivations(instanceId);
        }
    }

    /**
     * 方法说明：异步驱动主循环——领取实例的待激活意图并逐个处理（每段一个独立 WAL 单元）。
     *
     * <p>为什么分轮轮询：决策单元提交后意图行尚未落库（WriteBuffer 毫秒级滞后），
     * 首轮可能为空，短暂等待后重查一次即可命中；段内产生的残余意图（链深耗尽）
     * 同样由后续轮次接管。处理上限 {@link #INTENTS_PER_TRIGGER} 防止一次入队
     * 长时间独占分片 worker，超出部分由下次触发/恢复扫描继续。</p>
     */
    public boolean processPendingActivations(Long instanceId) {
        if (activationIntentMapper == null) {
            return true;
        }
        int processed = 0;
        boolean firstRound = true;
        while (processed < INTENTS_PER_TRIGGER) {
            List<ActivationIntentEntity> pending =
                    activationIntentMapper.selectPendingByInstance(instanceId,
                            LocalDateTime.now(), INTENTS_PER_TRIGGER);
            if (pending.isEmpty()) {
                if (!firstRound) {
                    break;
                }
                // 首轮空 = WriteBuffer 尚未刷入意图行，短暂等待后重查
                sleepQuietly(INTENT_POLL_INTERVAL_MS);
                firstRound = false;
                continue;
            }
            firstRound = false;
            boolean progress = false;
            for (ActivationIntentEntity plannedAction : pending) {
                if (processed >= INTENTS_PER_TRIGGER) {
                    break;
                }
                // CAS 抢占：并发触发（即时触发 + 恢复扫描）只有一方抢到，保证单次执行
                if (activationIntentMapper.claimById(plannedAction.getId()) == 0) {
                    continue;
                }
                progress = true;
                processed++;
                try {
                    processOne(instanceId, plannedAction);
                } catch (Exception error) {
                    recordIntentFailure(plannedAction, error);
                }
            }
            if (!progress) {
                break;
            }
            // 处理完一批后可能已有新意图（残余续跑/其他分支决策），留一次轮询余量
            sleepQuietly(INTENT_POLL_INTERVAL_MS);
        }
        return true;
    }

    /**
     * 方法说明：处理单个激活意图——从意图记录的节点继续跑一段自动链并提交为独立 WAL 单元。
     *
     * <p>段语义与同步模式一致（dispatch + 自动流转至"人点"建任务或 END 收口），
     * 只是提交边界变成"每段一个 WAL 单元"：决策单元之后的每个自动段都是独立的
     * 原子单元，任何一段失败只影响本段，已提交的前序单元不受污染。</p>
     *
     * <p>幂等兜底：目标节点可能已被其他路径激活（WAL 重放/并发恢复），
     * 已激活（有任务/已终态）则直接跳过，保证重放不重复建任务。</p>
     */
    private void processOne(Long instanceId, ActivationIntentEntity plannedAction) {
        long tokenId = plannedAction.getTokenId();
        String nodeKey = plannedAction.getNodeKey();
        long nodeId = nodeIdFor(tokenId, nodeKey);
        // ① 幂等兜底：目标节点已激活（有任务或已终态）则本意图已无意义，直接完成
        if (nodeStateContainerManager != null) {
            boolean alreadyActive = nodeStateContainerManager.get(instanceId, nodeId)
                    .map(state -> state.getTaskCount() > 0 || state.isTerminated())
                    .orElse(false);
            if (alreadyActive) {
                log.debug("激活意图目标节点已激活，跳过 intentId={} instanceId={} nodeKey={}",
                        plannedAction.getId(), instanceId, nodeKey);
                activationIntentMapper.markDone(plannedAction.getId());
                return;
            }
        }
        // ② 定位 Token 并校验与意图一致（Token 必须确实停在该节点）
        ExecutionToken token = loadTokenById(instanceId, tokenId);
        if (token == null) {
            throw new IllegalStateException("Token 不存在，无法续跑 tokenId=" + tokenId);
        }
        if (!nodeKey.equals(token.currentNodeKey())) {
            throw new IllegalStateException("Token 当前位置与意图不一致 tokenId=" + tokenId
                    + " intentNode=" + nodeKey + " actualNode=" + token.currentNodeKey());
        }
        // ③ 组装续跑命令：节点状态复用 Holder（preRegisterReachable 已放占位）或 DB 水合，
        //    变量帧按实例基线 + 持久化表单变量 + 未刷盘窗口增量解析（与命令路径一致）
        Map<String, Object> segmentVariables = resolveVariables(instanceId);
        NodeState nodeState = nodeStateContainerManager != null
                ? nodeStateContainerManager.getOrHydrate(instanceId, nodeId, nodeKey)
                : (nodeStateRepository == null
                ? NodeState.freshInit(instanceId, nodeId, nodeKey, 1)
                : nodeStateRepository.find(instanceId, nodeId, nodeKey)
                .orElseGet(() -> NodeState.freshInit(instanceId, nodeId, nodeKey, 1)));
        CompiledDefinition contDef = resolveCompiledDefinition(instanceId, token);
        RuntimeExecutionOverrides contOverrides = buildExecutionOverrides(
                null, instanceId, token, contDef, null, false);
        NodeExecutionCommand nodeCommand = new NodeExecutionCommand(
                token,
                nodeState,
                List.of(),
                segmentVariables,
                contDef,
                resolveNodeDefinitionProvider(instanceId, token),
                contOverrides);
        // ④ 跑自动段：SYNC 语义（dispatch + 自动流转至人点/END）；段内链深耗尽时
        //    内核会把残余位置落成新意图（同 ChangeSet），由后续轮次继续
        KernelResult result = kernel.schedule(nodeCommand);
        ExecutionToken updatedToken = result.token();
        ChangeSet changeSet = result.changeSet();
        changeSet.setInstanceId(instanceId);
        addTokenSnapshots(changeSet, updatedToken, result.parentToken(), result.forkedTokens(), null);
        ExecutionToken completedParent = completeAndContinueParentScope(
                instanceId, result.scopeCompletion(), changeSet, null,
                updatedToken, result.parentToken(), result.forkedTokens(), TransitionMode.SYNC);
        // ⑤ 子流程启动意图（段内可能到达 SUBPROCESS 节点），WAL 确认后启动子实例
        List<StartSubProcessRequest> pendingSubProcessLaunches =
                List.of();
        if (subProcessCoordinator != null && !changeSet.getSubProcessLaunches().isEmpty()) {
            WorkflowInstanceView instanceView =
                    resolveInstanceViewForSubProcess(instanceId, null);
            pendingSubProcessLaunches = subProcessCoordinator.prepareLaunches(
                    changeSet, updatedToken, instanceView, segmentVariables);
        }
        // ⑥ 分支全部完成时推进 fork 父 Token；全部 Token 完成时实例收口 COMPLETED
        boolean terminalInstance = changeSet.getInstanceStatusChange() != null
                && isTerminalStatus(changeSet.getInstanceStatusChange().newStatus());
        boolean allBranchesCompleted = terminalInstance
                || propagateParentCompletion(instanceId, changeSet, updatedToken, result.forkedTokens());
        if (!terminalInstance && allBranchesCompleted) {
            changeSet.setInstanceStatusChange(
                    new InstanceStatusChange("RUNNING", "COMPLETED"));
        }
        if (terminalInstance) {
            cancelUnfinishedTokensWhenTerminal(instanceId, changeSet, updatedToken,
                    result.parentToken(), result.forkedTokens(), completedParent);
        }
        if (subProcessCoordinator != null && changeSet.getInstanceStatusChange() != null
                && isTerminalStatus(changeSet.getInstanceStatusChange().newStatus())) {
            subProcessCoordinator.maybeEmitCompletionEvent(
                    instanceId, changeSet.getInstanceStatusChange().newStatus(), changeSet);
        }
        // ⑦ 独立 WAL 单元提交：段内全部变更（含残余意图）原子落盘后才发布内存态
        long lsn = 0L;
        if (durableCommitter != null && changeSet != null) {
            lsn = durableCommitter.submit(changeSet).join();
        } else if (walDispatcher != null && changeSet != null) {
            lsn = walDispatcher.submit(changeSet).join();
        } else {
            // 无持久化管线（内存测试/扩展链路）：直接发布缓存并完成意图
            if (executionTokenCache != null && changeSet != null) {
                changeSet.getTokenSnapshots().forEach(snap -> {
                    if (executionTokenCache.get(snap.tokenId()).isPresent()) {
                        executionTokenCache.put(snap);
                    }
                });
            }
            publishCommittedState(instanceId, nodeState, updatedToken, result, changeSet, 0L);
            activationIntentMapper.markDone(plannedAction.getId());
            log.debug("异步续跑段完成（无持久化管线）intentId={} nodeKey={} finalNode={}",
                    plannedAction.getId(), nodeKey, updatedToken.currentNodeKey());
            return;
        }
        // ⑧ 发布内存态（与命令路径共用同一发布语义）
        if (executionTokenCache != null && changeSet != null) {
            changeSet.getTokenSnapshots().forEach(snap -> {
                if (executionTokenCache.get(snap.tokenId()).isPresent()) {
                    executionTokenCache.put(snap);
                }
            });
        }
        publishCommittedState(instanceId, nodeState, updatedToken, result, changeSet, lsn);
        // ⑨ 子流程启动（父等待状态已持久化，无孤儿窗口）
        if (subProcessCoordinator != null && !pendingSubProcessLaunches.isEmpty()) {
            subProcessCoordinator.launchChildren(pendingSubProcessLaunches);
        }
        // ⑩ 意图完成；段内残余意图（链深耗尽续跑点）随同一 ChangeSet 落库后再次触发
        activationIntentMapper.markDone(plannedAction.getId());
        if (!changeSet.getActivationIntents().isEmpty()) {
            triggerAsyncContinuation(instanceId);
        }
        log.debug("异步续跑段完成 intentId={} nodeKey={} finalNode={} plannedActions={}",
                plannedAction.getId(), nodeKey, updatedToken.currentNodeKey(),
                changeSet.getActivationIntents().size());
    }

    /**
     * 方法说明：记录激活意图处理失败——退避重试，超限置 FAILED 并标记实例异常（交管理员）。
     */
    private void recordIntentFailure(ActivationIntentEntity plannedAction,
                                     Exception error) {
        int attempts = (plannedAction.getAttemptCount() == null ? 0 : plannedAction.getAttemptCount()) + 1;
        String message = error.getMessage() == null ? error.getClass().getSimpleName() : error.getMessage();
        if (message.length() > 1000) {
            message = message.substring(0, 1000);
        }
        if (attempts >= INTENT_MAX_ATTEMPTS) {
            activationIntentMapper.markFailed(plannedAction.getId());
            if (instanceFlagMapper != null) {
                instanceFlagMapper.markPendingError(plannedAction.getInstanceId(), message);
            }
            log.error("激活意图重试耗尽，交管理员处理 intentId={} instanceId={} nodeKey={} attempts={} error={}",
                    plannedAction.getId(), plannedAction.getInstanceId(), plannedAction.getNodeKey(), attempts, message);
        } else {
            activationIntentMapper.markError(plannedAction.getId(), message,
                    LocalDateTime.now().plusSeconds(INTENT_RETRY_BACKOFF_SECONDS));
            log.error("激活意图处理失败，退避重试 intentId={} instanceId={} nodeKey={} attempts={} error={}",
                    plannedAction.getId(), plannedAction.getInstanceId(), plannedAction.getNodeKey(), attempts, message);
        }
    }

    /**
     * 方法说明：按 Token ID 加载 Token，优先 L1 缓存，其次按实例全量查询（与 loadToken 同源语义）。
     */
    private ExecutionToken loadTokenById(Long instanceId, long tokenId) {
        if (executionTokenCache != null) {
            Optional<ExecutionToken> cached = executionTokenCache.get(tokenId);
            if (cached.isPresent()) {
                return cached.get();
            }
        }
        for (StoredExecutionToken stored : executionTokenRepository.findByInstanceId(instanceId)) {
            if (stored.token().tokenId() == tokenId) {
                return stored.token();
            }
        }
        return null;
    }

    /**
     * 方法说明：解析命令携带的编译制品的流转模式，定义缺失时回退同步（兼容测试/扩展链路）。
     */
    private TransitionMode resolveTransitionMode(NodeExecutionCommand nodeCommand) {
        if (nodeCommand == null || nodeCommand.compiledDefinition() == null) {
            return TransitionMode.SYNC;
        }
        TransitionMode mode = nodeCommand.compiledDefinition().transitionMode();
        return mode == null ? TransitionMode.SYNC : mode;
    }

    /**
     * 方法说明：短暂休眠，用于意图轮询等待 WriteBuffer 落库（毫秒级，不阻塞其他分片）。
     */
    private void sleepQuietly(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * 方法说明：WAL/同步持久化确认后统一发布内存态——命令路径与异步续跑路径共用。
     *
     * <p>包含：PendingChangeStore 增量更新、新任务路由索引（含所属 Token）、待办源
     * 登记/移除、节点 Holder 发布（含重新激活节点重建）、可达节点占位预注册、实例状态
     * 发布与终态清理。两条路径必须走同一套发布逻辑，否则异步续跑段与命令段的内存态
     * 会不一致（如新任务路由缺失导致下一命令落 DB 兜底）。</p>
     */
    private void publishCommittedState(Long instanceId, NodeState nodeState,
                                       ExecutionToken updatedToken, KernelResult result,
                                       ChangeSet changeSet, long lsn) {
        if (pendingChangeStore != null && changeSet != null) {
            pendingChangeStore.update(instanceId, changeSet);
        }
        if (recallRecordStore != null && changeSet != null) {
            for (ActionRecallRecord record : changeSet.getActionRecallRecords()) {
                recallRecordStore.recordCommitted(lsn > 0 ? record.withActionLsn(lsn) : record);
            }
            if (!changeSet.getRecalledRecordIds().isEmpty()) {
                recallRecordStore.markRecalledInMemory(changeSet.getRecalledRecordIds());
            }
        }
        Map<Long, ExecutionToken> tokenByNodeId = null;
        if (routeIndex != null && changeSet != null) {
            // 激活的新任务立即写入 Redis 路由（含所属 Token），后续命令免数据库兜底查询且可命中 L1。
            // tokenId 必须指向任务所属分支 Token：fork 后 updatedToken 只是调度链终点，
            // 若全部任务共享其 ID，兄弟分支的审批命令会被 dispatch 到错误节点（网关被重新执行）。
            List<NewTask> newTasks = changeSet.getNewTasks();
            if (!newTasks.isEmpty()) {
                tokenByNodeId = buildTokenByNodeIdMap(updatedToken, result, changeSet);
                Long defaultTokenId = updatedToken == null ? null : updatedToken.tokenId();
                for (NewTask task : newTasks) {
                    ExecutionToken owner = tokenByNodeId.get(task.nodeId());
                    Long ownerTokenId = owner != null ? owner.tokenId() : defaultTokenId;
                    routeIndex.putTaskRoute(task.id(),
                            new RouteInfo(instanceId, task.nodeId(), ownerTokenId));
                    routeIndex.putActiveNode(instanceId, task.nodeId());
                    if (pendingTaskFeed != null) {
                        pendingTaskFeed.register(task.id(), instanceId, task.nodeId(), task.assigneeId());
                    }
                }
            }
            // 节点终态回收活动节点：集合只增不减会让实例级命令命中陈旧节点（WF-3101 歧义）
            // 并导致 Redis 键随历史任务无限增长
            for (NodeStatusChange change : changeSet.getNodeStatusChanges()) {
                if (change.newStatus() != null && change.newStatus().code != 0 && change.nodeId() != null) {
                    routeIndex.removeActiveNode(instanceId, change.nodeId());
                }
            }
            // 实例终态清空活动节点集合键（Redis DEL + 本地失效）
            if (changeSet.getInstanceStatusChange() != null
                    && isTerminalStatus(changeSet.getInstanceStatusChange().newStatus())) {
                routeIndex.clearActiveNodes(instanceId);
            }
        }
        if (pendingTaskFeed != null && changeSet != null) {
            // 任务状态变更即从待办源移除（审批/驳回/作废/加签迟到作废），保持待办流实时性
            for (var taskChange : changeSet.getTaskChanges()) {
                pendingTaskFeed.complete(taskChange.taskId());
            }
            // 节点终态（或签/比例签提前达标、驳回、退回、跳审）同步摘除同节点被隐式作废的兄弟待办，
            // 排除本批刚创建的新任务（防止自环/重新激活误删新待办）
            List<NodeStatusChange> nodeChanges = changeSet.getNodeStatusChanges();
            if (!nodeChanges.isEmpty()) {
                List<NewTask> newTasks = changeSet.getNewTasks();
                java.util.Set<Long> freshTaskIds;
                if (newTasks.isEmpty()) {
                    freshTaskIds = java.util.Set.of();
                } else {
                    freshTaskIds = java.util.HashSet.newHashSet(newTasks.size());
                    for (NewTask nt : newTasks) {
                        freshTaskIds.add(nt.id());
                    }
                }
                for (NodeStatusChange nc : nodeChanges) {
                    if (nc.newStatus() != null && nc.newStatus().code != 0) {
                        Long targetNodeId = nc.nodeId() != null ? nc.nodeId() : changeSet.getNodeId();
                        if (targetNodeId != null && targetNodeId != 0L) {
                            pendingTaskFeed.removeByNodeId(instanceId, targetNodeId, freshTaskIds);
                        }
                    }
                }
            }
            // 实例进入终态时摘除该实例下全部残留待办登记（防止刷盘后僵尸待办回流）
            if (changeSet.getInstanceStatusChange() != null
                    && isTerminalStatus(changeSet.getInstanceStatusChange().newStatus())) {
                pendingTaskFeed.removeByInstanceId(instanceId);
            }
        }
        if (nodeStateContainerManager != null) {
            // 自环/节点重新激活场景：同一节点的新周期任务与本轮终止在同一 ChangeSet，
            // 发布前必须把新任务注册进节点状态并重置终止标记，否则后续命令会误判任务归属或节点已终。
            // 回签/跳转激活的目标节点可能是全新节点 ID（同一 Token 移动到新节点）：
            // 新任务必须发布到目标节点的 Holder，不能注册进当前命令的旧节点状态。
            Map<Long, List<NewTask>> tasksByNode = new LinkedHashMap<>();
            if (changeSet != null) {
                for (NewTask task : changeSet.getNewTasks()) {
                    tasksByNode.computeIfAbsent(task.nodeId(), ignored -> new ArrayList<>()).add(task);
                }
            }
            if (tasksByNode.isEmpty()) {
                applyChangeSetToNodeState(nodeState, changeSet);
                // 只有 WAL/同步持久化确认后才发布 Holder，失败命令不会污染长期内存状态。
                nodeStateContainerManager.publish(nodeState, lsn);
            } else {
                if (tokenByNodeId == null) {
                    tokenByNodeId = buildTokenByNodeIdMap(updatedToken, result, changeSet);
                }
                for (Map.Entry<Long, List<NewTask>> entry : tasksByNode.entrySet()) {
                    Long targetNodeId = entry.getKey();
                    List<NewTask> tasks = entry.getValue();
                    boolean sameNode = nodeState.getNodeId() != null
                            && nodeState.getNodeId().equals(targetNodeId);
                    ExecutionToken ownerToken = sameNode ? null : tokenByNodeId.get(targetNodeId);
                    NodeState targetState = sameNode
                            ? nodeState
                            : nodeStateContainerManager.getOrHydrate(instanceId, targetNodeId,
                                    ownerToken != null ? ownerToken.currentNodeKey() : null);
                    // 节点重新激活（如回签/跳转回到已终态节点）：旧周期的任务（含 VOIDED）属于上一轮
                    // 签核集合，混入新周期会导致 allDone 永远无法满足；必须重建只含新任务的 NodeState。
                    // 重建必须保留乐观锁版本：版本归零会让新周期的首个终态命令 expectedVersion 与
                    // DB node_aggregate.version 冲突，落库被"业务竞争收敛"丢弃。
                    if (targetState.isTerminated()) {
                        long keepVersion = targetState.getVersion();
                        targetState = NodeState.freshInit(
                                instanceId, targetNodeId, targetState.getNodeDefKey(), tasks.size());
                        targetState.setVersion(keepVersion);
                    }
                    applyChangeSetToNodeState(targetState, changeSet);
                    nodeStateContainerManager.publish(targetState, lsn);
                }
                // 原命令节点自身没有新任务时也要发布终态/版本变更（如回签源节点 JUMPED）。
                if (nodeState.getNodeId() != null && !tasksByNode.containsKey(nodeState.getNodeId())) {
                    applyChangeSetToNodeState(nodeState, changeSet);
                    nodeStateContainerManager.publish(nodeState, lsn);
                }
            }
            if (changeSet != null && changeSet.getInstanceStatusChange() != null) {
                nodeStateContainerManager.publishStatus(instanceId,
                        changeSet.getInstanceStatusChange().newStatus());
            } else if (changeSet != null && changeSet.getInstanceStartChange() != null) {
                nodeStateContainerManager.publishStatus(instanceId,
                        changeSet.getInstanceStartChange().status());
            }
            if (changeSet != null && changeSet.getInstanceStatusChange() != null
                    && isTerminalStatus(changeSet.getInstanceStatusChange().newStatus())) {
                // 终态实例不再需要命令热状态；PendingChangeStore/WAL/DB 仍保留可查询与恢复事实。
                nodeStateContainerManager.evict(instanceId);
            }
        }
    }

    /**
     * 方法说明：当 Fork 父 Token 的全部子分支完成时，沿父节点 transitions 推进父 Token
     * （无出口则标记 COMPLETED），并向上递归；结果快照写入同一 ChangeSet。
     * 返回推进后实例是否已无活跃 Token（回签/跳转后的旧分支仍活跃时返回 false）。
     * 状态视图 = 仓库基线 + 本命令 Token（updatedToken/forked）+ ChangeSet 快照，
     * 避免 WriteBuffer 落库延迟导致父 Token 看不到分支完成。
     */
    private boolean propagateParentCompletion(Long instanceId, ChangeSet changeSet,
                                              ExecutionToken updatedToken,
                                              List<ExecutionToken> forkedTokens) {
        if (executionTokenRepository == null || changeSet == null) {
            return false;
        }
        // 快速路径：本命令执行链无派生 Token（无 fork/子流程/多实例、父无子 Token）时，
        // 不需要查询仓库推进父 Token——单链终态直接由 updatedToken 判定，
        // 避免每命令一次 execution_token 查询（RTT 6.5ms 环境下 ~16ms 命令延迟）。
        boolean hasForkTree = (forkedTokens != null && !forkedTokens.isEmpty())
                || updatedToken.parentTokenId() != null
                || (updatedToken.childTokenIds() != null && !updatedToken.childTokenIds().isEmpty())
                || changeSet.getTokenSnapshots().stream()
                .anyMatch(snapshot -> snapshot.tokenId() != updatedToken.tokenId()
                        || (snapshot.childTokenIds() != null && !snapshot.childTokenIds().isEmpty()));
        if (!hasForkTree) {
            return updatedToken.tokenState() == TokenState.COMPLETED;
        }
        List<StoredExecutionToken> stored = executionTokenRepository.findByInstanceId(instanceId);
        Map<Long, ExecutionToken> byId = new LinkedHashMap<>();
        stored.forEach(entry -> {
            ExecutionToken token = executionTokenCache == null ? entry.token()
                    : executionTokenCache.get(entry.token().tokenId())
                    .orElse(entry.token());
            byId.put(token.tokenId(), token);
        });
        // 先叠加 PendingChangeStore 中的未落库 Token 快照，再覆盖本命令内部变更，防止 L1 淘汰+刷盘延迟导致兄弟状态缺失
        overlayPendingTokenSnapshots(instanceId, byId);
        if (updatedToken != null) {
            byId.put(updatedToken.tokenId(), updatedToken);
        }
        if (forkedTokens != null) {
            forkedTokens.forEach(token -> byId.put(token.tokenId(), token));
        }
        // 本条命令的快照尚未落库，必须先叠加到视图，否则父 Token 会看到子分支的旧状态
        changeSet.getTokenSnapshots().forEach(snapshot ->
                byId.put(snapshot.tokenId(), snapshot));
        boolean changed = true;
        int guard = 0;
        while (changed && guard++ < 16) {
            changed = false;
            for (ExecutionToken token : new ArrayList<>(byId.values())) {
                if (token.tokenState() != TokenState.ACTIVE) {
                    continue;
                }
                if (token.childTokenIds().isEmpty()) {
                    continue;
                }
                boolean allCompleted = true;
                for (Long childId : token.childTokenIds()) {
                    ExecutionToken child = resolveChildToken(childId, byId);
                    if (child != null && child.tokenState() != TokenState.COMPLETED) {
                        allCompleted = false;
                        break;
                    }
                }
                if (log.isDebugEnabled()) {
                    List<String> childStates = new ArrayList<>(token.childTokenIds().size());
                    for (Long id : token.childTokenIds()) {
                        ExecutionToken child = byId.get(id);
                        childStates.add(id + "=" + (child == null ? "MISSING" : child.tokenState()));
                    }
                    log.debug("propagate 检查父 Token instanceId={} tokenId={} node={} children={} allCompleted={} childStates={}",
                            instanceId, token.tokenId(), token.currentNodeKey(),
                            token.childTokenIds(), allCompleted, childStates);
                }
                if (!allCompleted) {
                    continue;
                }
                CompiledDefinition definition = resolveCompiledDefinition(instanceId, token);
                // 网关锚点 Token（并行/包容）在其全部子分支完成后本身即收敛终态，
                // 不得沿出边第一条线重新 moveTo 业务分支，否则会残留 ACTIVE 锚点甚至重放分支。
                NodeType anchorType = definition == null || definition.graph() == null
                        ? null
                        : definition.graph().node(token.currentNodeKey())
                                .map(com.workflow.definition.model.ExecutionGraphNode::nodeType)
                                .orElse(null);
                ExecutionToken advanced;
                if (anchorType == NodeType.PARALLEL_GATEWAY || anchorType == NodeType.INCLUSIVE_GATEWAY) {
                    advanced = token.withTokenState(TokenState.COMPLETED);
                } else {
                    String nextNode = definition == null ? null
                            : RouteTableReader.unconditionalTarget(token.currentNodeKey(), definition.routeTable())
                            .orElse(null);
                    advanced = nextNode == null || nextNode.isBlank()
                            ? token.withTokenState(TokenState.COMPLETED)
                            : token.moveTo(nextNode);
                }
                changeSet.addTokenSnapshot(advanced);
                byId.put(token.tokenId(), advanced);
                changed = true;
            }
        }
        return byId.values().stream().noneMatch(token ->
                token.tokenState() == TokenState.ACTIVE
                        || token.tokenState() == TokenState.WAITING
                        || token.tokenState() == TokenState.JOINING);
    }

    /**
     * 方法说明：实例进入终态后，把同一实例中仍未完成的 Token 统一置为 CANCELED。
     *
     * <p>为什么必须做：ROOT 作用域的 END 是实例终止事件，但 fork 出的兄弟分支可能还停在
     * 审批/Join。如果只改实例状态而不收口 Token，execution_token 会残留 ACTIVE/WAITING 分支，
     * 恢复、排障和后续补偿都会看到“终态实例还有活跃分支”的矛盾状态。</p>
     *
     * <p>状态视图 = 仓库基线 + 本命令快照：本命令的 Token 快照尚未落库，必须覆盖仓库旧值。
     * 只处理 ACTIVE/WAITING/JOINING；COMPLETED/CANCELED 保持不变，方法天然幂等。</p>
     */
    private void cancelUnfinishedTokensWhenTerminal(Long instanceId, ChangeSet changeSet,
                                                    ExecutionToken updatedToken,
                                                    ExecutionToken parentToken,
                                                    List<ExecutionToken> forkedTokens,
                                                    ExecutionToken completedParent) {
        if (changeSet == null || changeSet.getInstanceStatusChange() == null
                || !isTerminalStatus(changeSet.getInstanceStatusChange().newStatus())) {
            return;
        }
        Map<Long, ExecutionToken> byId = new LinkedHashMap<>();
        // 单根 Token 且流程定义不可能派生多分支/子流程时，跳过 execution_token DB 扫描，仅清理本次 ChangeSet 内快照
        boolean singleRootOnly = updatedToken != null
                && updatedToken.parentTokenId() == null
                && updatedToken.childTokenIds().isEmpty()
                && !canHaveMultipleTokens(resolveCompiledDefinition(instanceId, updatedToken));
        if (executionTokenRepository != null && !singleRootOnly) {
            executionTokenRepository.findByInstanceId(instanceId)
                    .forEach(stored -> byId.put(stored.token().tokenId(), stored.token()));
        }
        // 本命令快照优先于仓库旧值（Join 终态化、fork 父推进等可能只存在于 ChangeSet）
        changeSet.getTokenSnapshots().forEach(snapshot -> byId.put(snapshot.tokenId(), snapshot));
        if (updatedToken != null) {
            byId.put(updatedToken.tokenId(), updatedToken);
        }
        if (parentToken != null) {
            byId.put(parentToken.tokenId(), parentToken);
        }
        if (forkedTokens != null) {
            forkedTokens.forEach(token -> byId.put(token.tokenId(), token));
        }
        if (completedParent != null) {
            byId.put(completedParent.tokenId(), completedParent);
        }
        int canceled = 0;
        for (ExecutionToken token : byId.values()) {
            if (token.tokenState() == TokenState.ACTIVE
                    || token.tokenState() == TokenState.WAITING
                    || token.tokenState() == TokenState.JOINING) {
                changeSet.replaceTokenSnapshot(token.withTokenState(TokenState.CANCELED));
                canceled++;
            }
        }
        if (canceled > 0) {
            log.debug("实例进入终态，取消未完成 Token instanceId={} canceledTokens={} status={}",
                    instanceId, canceled, changeSet.getInstanceStatusChange().newStatus());
        }
    }

    /** 方法说明：判断流程定义是否包含可能依赖条件求值的排他或包容网关，定义缺失时保守返回 true。 */
    private static boolean hasConditionalGateway(CompiledDefinition definition) {
        if (definition.graph() == null) {
            return true;
        }
        return definition.graph().nodes().values().stream().anyMatch(node ->
                node.nodeType() == NodeType.EXCLUSIVE_GATEWAY
                        || node.nodeType() == NodeType.INCLUSIVE_GATEWAY);
    }

    /** 方法说明：判断流程定义是否存在并行网关、子流程、多实例或多出线节点等可派生多 Token 的结构。 */
    private static boolean canHaveMultipleTokens(CompiledDefinition definition) {
        if (definition == null || definition.graph() == null) {
            return true;
        }
        for (var node : definition.graph().nodes().values()) {
            NodeType type = node.nodeType();
            if (type == NodeType.PARALLEL_GATEWAY || type == NodeType.INCLUSIVE_GATEWAY
                    || type == NodeType.SUBPROCESS || type == NodeType.MULTI_INSTANCE) {
                return true;
            }
            // Start / Approval 等非网关节点若有 >1 条非驳回出线也可能派生并行子 Token
            if (!node.isGateway()) {
                long forwardEdges = definition.routeTable().outgoing(node.nodeDefKey()).stream()
                        .filter(edge -> !edge.isReject())
                        .count();
                if (forwardEdges > 1) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * 方法说明：按最新 Token 快照预构建 nodeId -> ExecutionToken 索引（保持首次命中优先级），避免每任务线性扫描。
     */
    private Map<Long, ExecutionToken> buildTokenByNodeIdMap(ExecutionToken updatedToken,
                                                            KernelResult result,
                                                            ChangeSet changeSet) {
        Map<Long, ExecutionToken> byTokenId = new LinkedHashMap<>();
        if (updatedToken != null) {
            byTokenId.put(updatedToken.tokenId(), updatedToken);
        }
        for (ExecutionToken t : result.forkedTokens()) {
            byTokenId.put(t.tokenId(), t);
        }
        if (changeSet != null) {
            for (ExecutionToken t : changeSet.getTokenSnapshots()) {
                byTokenId.put(t.tokenId(), t);
            }
        }
        Map<Long, ExecutionToken> byNodeId = HashMap.newHashMap(byTokenId.size());
        for (ExecutionToken candidate : byTokenId.values()) {
            if (candidate.currentNodeKey() != null) {
                byNodeId.putIfAbsent(nodeIdFor(candidate.tokenId(), candidate.currentNodeKey()), candidate);
            }
        }
        return byNodeId;
    }

    /**
     * 方法说明：把本轮 ChangeSet 的节点新任务注册进节点状态；同一节点重新激活时重置终止标记。
     */
    private void applyChangeSetToNodeState(NodeState nodeState, ChangeSet changeSet) {
        if (nodeState == null || changeSet == null) {
            return;
        }
        boolean reactivated = false;
        boolean hasPeerLink = false;
        List<NewTask> newTasks = changeSet.getNewTasks();
        for (NewTask task : newTasks) {
            if (Objects.equals(task.nodeId(), nodeState.getNodeId())) {
                if (!nodeState.hasTask(task.id())) {
                    if (nodeState.isTerminated()) {
                        nodeState.resetTasksForReactivation();
                        reactivated = true;
                    }
                    nodeState.registerTask(task.id());
                }
                if (task.delegationPeerTaskId() != null) {
                    hasPeerLink = true;
                }
            }
        }
        if (hasPeerLink) {
            for (NewTask task : newTasks) {
                if (Objects.equals(task.nodeId(), nodeState.getNodeId()) && task.delegationPeerTaskId() != null
                        && nodeState.hasTask(task.id()) && nodeState.hasTask(task.delegationPeerTaskId())) {
                    nodeState.registerDelegationPeer(task.id(), task.delegationPeerTaskId());
                }
            }
        }
        for (var link : changeSet.getTaskPeerLinkChanges()) {
            if (link.taskId() != null && link.peerTaskId() != null
                    && nodeState.hasTask(link.taskId()) && nodeState.hasTask(link.peerTaskId())) {
                nodeState.registerDelegationPeer(link.taskId(), link.peerTaskId());
            }
        }
        if (reactivated) {
            log.debug("节点重新激活，重置终止标记并注册新周期任务 instanceId={} nodeId={} newTasks={}",
                    nodeState.getInstanceId(), nodeState.getNodeId(), newTasks.size());
        }
    }

    /**
     * 方法说明：把 WAL 已确认但尚未刷入 MySQL 的同节点变更叠加到恢复状态，维持异步窗口内的强一致。
     */
    private void mergePendingNodeChanges(NodeState state, Long instanceId, Long nodeId) {
        if (pendingChangeStore == null) {
            return;
        }
        for (ChangeSet pending : pendingChangeStore.getAll(instanceId)) {
            boolean hasPeerLink = false;
            List<NewTask> newTasks = pending.getNewTasks();
            for (NewTask task : newTasks) {
                if (Objects.equals(nodeId, task.nodeId())) {
                    if (!state.hasTask(task.id())) {
                        if (state.isTerminated()) {
                            state.resetTasksForReactivation();
                        }
                        state.registerTask(task.id());
                    }
                    if (task.delegationPeerTaskId() != null) {
                        hasPeerLink = true;
                    }
                }
            }
            if (hasPeerLink) {
                for (NewTask task : newTasks) {
                    if (Objects.equals(nodeId, task.nodeId()) && task.delegationPeerTaskId() != null
                            && state.hasTask(task.id()) && state.hasTask(task.delegationPeerTaskId())) {
                        state.registerDelegationPeer(task.id(), task.delegationPeerTaskId());
                    }
                }
            }
            for (var link : pending.getTaskPeerLinkChanges()) {
                if (link.taskId() != null && link.peerTaskId() != null
                        && state.hasTask(link.taskId()) && state.hasTask(link.peerTaskId())) {
                    state.registerDelegationPeer(link.taskId(), link.peerTaskId());
                }
            }
            for (var change : pending.getTaskChanges()) {
                if (state.hasTask(change.taskId()) || Objects.equals(nodeId, pending.getNodeId())) {
                    if (!state.hasTask(change.taskId())) {
                        state.registerTask(change.taskId());
                    }
                    state.setStatus(change.taskId(), TaskStatus.fromCode(change.newStatus()));
                    state.setTaskVersion(change.taskId(), change.expectedVersion() + 1L);
                }
            }
            for (var nodeChange : pending.getNodeStatusChanges()) {
                Long targetNodeId = nodeChange.nodeId() != null ? nodeChange.nodeId() : pending.getNodeId();
                if (Objects.equals(nodeId, targetNodeId)) {
                    state.setVersion(Math.max(state.getVersion(), nodeChange.expectedVersion() + 1L));
                    state.setTerminated(nodeChange.newStatus() != null && nodeChange.newStatus().code != 0);
                }
            }
        }
    }

    /**
     * 方法说明：读取实例控制面和待刷盘状态，终态或已因冲突进入墓碑态的实例拒绝所有后续任务命令。
     */
    private void rejectTerminalInstance(Long instanceId, WorkflowInstanceView instanceView) {
        if (writeBuffer != null && instanceId != null && writeBuffer.isTombstoned(instanceId)) {
            throw new WorkflowInstanceNotFoundException(instanceId);
        }
        if (nodeStateContainerManager != null
                && nodeStateContainerManager.status(instanceId).map(this::isTerminalStatus).orElse(false)) {
            throw new WorkflowInstanceTerminalException("workflow instance is already terminal, instanceId=" + instanceId);
        }
        if (pendingChangeStore != null) {
            String pendingStatus = pendingChangeStore.getAll(instanceId).reversed().stream()
                    .map(ChangeSet::getInstanceStatusChange)
                    .filter(Objects::nonNull)
                    .map(InstanceStatusChange::newStatus)
                    .findFirst().orElse(null);
            if (isTerminalStatus(pendingStatus)) {
                throw new WorkflowInstanceTerminalException("workflow instance is already terminal, instanceId=" + instanceId);
            }
            // 实例存在性兜底：DB 视图与内存状态都缺失时才需要 pendingStart 证据，
            // 否则活跃实例（Holder 已 publish status）在 WriteBuffer 刷盘后仍可能误判不存在
            boolean hasMemoryStatus = nodeStateContainerManager != null
                    && nodeStateContainerManager.status(instanceId).isPresent();
            if (instanceView == null && workflowInstanceRepository != null
                    && !hasMemoryStatus && !hasPendingStart(instanceId)) {
                throw new WorkflowInstanceNotFoundException(instanceId);
            }
        }
        if (instanceView != null && isTerminalStatus(instanceView.status())) {
            throw new WorkflowInstanceTerminalException(
                    "workflow instance is already terminal, instanceId=" + instanceId);
        }
    }

    /**
     * 方法说明：判断实例启动变更是否仍在待刷盘缓存中，用于实例存在性兜底。
     */
    private boolean hasPendingStart(Long instanceId) {
        return pendingChangeStore != null && pendingChangeStore.getAll(instanceId).stream()
                .anyMatch(change -> change.getInstanceStartChange() != null);
    }

    /**
     * 方法说明：统一识别不可再接受命令的实例状态。
     */
    private boolean isTerminalStatus(String status) {
        return "COMPLETED".equalsIgnoreCase(status)
                || "REJECTED".equalsIgnoreCase(status)
                || "CANCELED".equalsIgnoreCase(status)
                || "TERMINATED".equalsIgnoreCase(status);
    }

    /**
     * 方法说明：无 WAL 的单元测试兼容路径仍允许覆盖内存快照，不作为生产持久化路径。
     */
    private boolean persistWithoutWal(Long instanceId, long lsn, ExecutionToken token) {
        executionTokenRepository.save(instanceId, lsn, token);
        return true;
    }

    /**
     * 方法说明：按命令是否接入 WAL 选择 Fork Token 的持久化策略。
     */
    private void persistFork(Long instanceId, long lsn, ExecutionToken token) {
        if (walDispatcher == null) {
            executionTokenRepository.save(instanceId, lsn, token);
        } else if (!executionTokenRepository.saveIfNewer(instanceId, lsn, token)) {
            throw new ExecutionTokenConflictException(
                    "Fork Token 已被更新，拒绝覆盖 tokenId=" + token.tokenId());
        }
    }

    /**
     * 方法说明：子 Scope 完成后回收子 Token、推进父 Scope 光标，并在全部子 Scope 结束时
     * 继续沿父节点出线调度下游节点（激活审批/触发 Join 汇聚/级联嵌套 Scope），与当前命令共用同一 ChangeSet。
     */
    private ExecutionToken completeAndContinueParentScope(
            Long instanceId,
            ScopeCompletion initialCompletion,
            ChangeSet changeSet,
            WorkflowInstanceView instanceView,
            ExecutionToken primaryToken,
            ExecutionToken primaryParent,
            List<ExecutionToken> primaryForked,
            TransitionMode mode) {
        if (initialCompletion == null) {
            return null;
        }
        Map<Long, ExecutionToken> byId = new LinkedHashMap<>();
        if (executionTokenRepository != null) {
            executionTokenRepository.findByInstanceId(instanceId).forEach(entry -> {
                ExecutionToken token = executionTokenCache == null ? entry.token()
                        : executionTokenCache.get(entry.token().tokenId()).orElse(entry.token());
                byId.put(token.tokenId(), token);
            });
        }
        // 叠加 PendingChangeStore 中的未落库兄弟子 Token 快照，避免刷盘窗口内且 L1 未命中时误判兄弟全部完成
        overlayPendingTokenSnapshots(instanceId, byId);
        changeSet.getTokenSnapshots().forEach(snap -> byId.put(snap.tokenId(), snap));
        if (primaryToken != null) {
            byId.put(primaryToken.tokenId(), primaryToken);
        }
        if (primaryParent != null) {
            byId.put(primaryParent.tokenId(), primaryParent);
        }
        if (primaryForked != null) {
            primaryForked.forEach(token -> byId.put(token.tokenId(), token));
        }

        ScopeCompletion completion = initialCompletion;
        ExecutionToken lastParent = null;
        int depth = 0;
        // 逐层向上推进父 Scope，最多循环 16 层防止异常嵌套导致无限递归
        while (completion != null && depth++ < 16) {
            long parentTokenId = completion.parentTokenId();
            ExecutionToken parent = byId.get(parentTokenId);
            if (parent == null && executionTokenCache != null) {
                parent = executionTokenCache.get(parentTokenId).orElse(null);
            }
            if (parent == null && executionTokenRepository != null) {
                parent = executionTokenRepository.findById(parentTokenId)
                        .map(StoredExecutionToken::token)
                        .orElse(null);
            }
            if (parent == null) {
                throw new IllegalStateException("父 Scope 不存在 parentTokenId=" + parentTokenId);
            }
            // 从父 Token 子列表中移除已完成子 Token，并检查是否仍有活动兄弟
            long completedChildId = completion.tokenId();
            List<Long> remaining = parent.childTokenIds().stream()
                    .filter(childId -> childId != completedChildId)
                    .toList();
            boolean hasActiveChild = false;
            for (Long childId : remaining) {
                ExecutionToken child = resolveChildToken(childId, byId);
                if (child != null && (child.tokenState() == TokenState.ACTIVE
                        || child.tokenState() == TokenState.WAITING
                        || child.tokenState() == TokenState.JOINING)) {
                    hasActiveChild = true;
                    break;
                }
            }
            ExecutionToken updatedParent = parent.withChildren(remaining);
            // 仍有活跃兄弟时仅更新父 Token 子列表并停止向上推进
            if (hasActiveChild) {
                changeSet.addTokenSnapshot(updatedParent);
                byId.put(updatedParent.tokenId(), updatedParent);
                lastParent = updatedParent;
                break;
            }
            // 所有兄弟完成后沿父节点无条件出线自动推进，并递归调度下游节点
            CompiledDefinition definition = resolveCompiledDefinition(instanceId, updatedParent);
            String fromNodeKey = updatedParent.currentNodeKey();
            String nextNode = definition == null || fromNodeKey == null ? null
                    : RouteTableReader.unconditionalTarget(fromNodeKey, definition.routeTable()).orElse(null);
            // 无后续出线时父 Token 进入 COMPLETED，并结束向上推进
            if (nextNode == null || nextNode.isBlank()) {
                updatedParent = updatedParent.withTokenState(TokenState.COMPLETED);
                changeSet.addTokenSnapshot(updatedParent);
                byId.put(updatedParent.tokenId(), updatedParent);
                lastParent = updatedParent;
                break;
            }
            long transitionId = Math.abs(System.currentTimeMillis() * 1_000_003L
                    + (scopeTransitionSeq.incrementAndGet() & 0xFFFFF));
            changeSet.addTransitionLogChange(new TransitionLogChange(
                    transitionId,
                    instanceId,
                    fromNodeKey,
                    nextNode,
                    "NODE_TRANSITION",
                    LocalDateTime.now()));
            ExecutionToken movedParent = updatedParent.moveTo(nextNode);
            if (movedParent.tokenState() == TokenState.WAITING) {
                movedParent = movedParent.withTokenState(TokenState.ACTIVE);
            }
            long nextNodeId = nodeIdFor(movedParent.tokenId(), nextNode);
            NodeState nextState = NodeState.freshInit(instanceId, nextNodeId, nextNode, 0);
            Map<String, Object> latestVariables = resolveVariables(
                    instanceId, instanceView, changeSet.getFormVarChanges());
            RuntimeExecutionOverrides parentOverrides = buildExecutionOverrides(
                    null, instanceId, movedParent, definition, instanceView, false);
            NodeExecutionCommand parentCommand = new NodeExecutionCommand(
                    movedParent,
                    nextState,
                    List.of(),
                    latestVariables,
                    definition,
                    resolveNodeDefinitionProvider(instanceId, movedParent),
                    parentOverrides);
            TransitionMode parentMode = mode != null ? mode : resolveTransitionMode(parentCommand);
            // 合并下游调度产生的 ChangeSet 与 Token 快照，继续处理新的 ScopeCompletion
            KernelResult parentResult = kernel.schedule(parentCommand, parentMode);
            changeSet.merge(parentResult.changeSet());
            parentResult.changeSet().getTokenSnapshots().forEach(snap -> byId.put(snap.tokenId(), snap));
            addTokenSnapshots(changeSet, parentResult.token(), parentResult.parentToken(),
                    parentResult.forkedTokens(), null);
            byId.put(parentResult.token().tokenId(), parentResult.token());
            if (parentResult.parentToken() != null) {
                byId.put(parentResult.parentToken().tokenId(), parentResult.parentToken());
            }
            if (parentResult.forkedTokens() != null) {
                parentResult.forkedTokens().forEach(forked -> byId.put(forked.tokenId(), forked));
            }
            log.debug("父 Scope 子链路全部完成，自动推进并调度下游 instanceId={} parentTokenId={} {} -> {} finalNode={}",
                    instanceId, movedParent.tokenId(), fromNodeKey, nextNode,
                    parentResult.token().currentNodeKey());
            lastParent = parentResult.token();
            completion = parentResult.scopeCompletion();
        }
        return lastParent;
    }

    /** 方法说明：按 LSN 顺序叠加 PendingChangeStore 中的未落库 Token 快照，避免刷盘窗口且 L1 淘汰时丢失兄弟节点最新状态。 */
    private void overlayPendingTokenSnapshots(Long instanceId, Map<Long, ExecutionToken> byId) {
        if (pendingChangeStore == null || instanceId == null) {
            return;
        }
        for (ChangeSet pending : pendingChangeStore.getAll(instanceId)) {
            for (ExecutionToken snapshot : pending.getTokenSnapshots()) {
                if (snapshot != null) {
                    byId.put(snapshot.tokenId(), snapshot);
                }
            }
        }
    }

    /** 方法说明：按子 Token ID 从当前映射或 L1 缓存解析子 Token，缺失时返回 null。 */
    private ExecutionToken resolveChildToken(Long childId, Map<Long, ExecutionToken> byId) {
        if (childId == null) {
            return null;
        }
        ExecutionToken token = byId.get(childId);
        if (token == null && executionTokenCache != null) {
            token = executionTokenCache.get(childId).orElse(null);
        }
        return token;
    }

    /**
     * 方法说明：将本次命令涉及的主、父、子 Token 快照绑定到同一 WAL。
     */
    private void addTokenSnapshots(ChangeSet changeSet, ExecutionToken primary,
                                       ExecutionToken parent, List<ExecutionToken> children,
                                       ExecutionToken completedParent) {
        changeSet.addTokenSnapshot(primary);
        if (parent != null) {
            changeSet.addTokenSnapshot(parent);
        }
        children.forEach(changeSet::addTokenSnapshot);
        if (completedParent != null) {
            changeSet.addTokenSnapshot(completedParent);
        }
    }

    /**
     * 方法说明：重新评估同一实例中因旧变量而挂起的排他/包容网关，命中结果与本次命令同批次落库。
     */
    private void reassessPendingGateways(ChangeSet changeSet, Long instanceId,
                                         ExecutionToken currentToken, WorkflowInstanceView instanceView) {
        reassessPendingGateways(changeSet, instanceId, currentToken, instanceView, Map.of());
    }

    /**
     * 方法说明：支持传入内存重绑定 Token 覆盖表的网关重评估（供 v1→v2 升级在 WAL 提交前用新版本评估网关）。
     */
    private void reassessPendingGateways(ChangeSet changeSet, Long instanceId,
                                         ExecutionToken currentToken, WorkflowInstanceView instanceView,
                                         Map<Long, ExecutionToken> tokenOverrides) {
        // 变量帧循环外解析一次，避免候选 Token 逐个重复查库
        Map<String, Object> latestVariables = resolveVariables(instanceId, instanceView, changeSet.getFormVarChanges());
        Map<Long, ExecutionToken> candidates = new LinkedHashMap<>();
        for (StoredExecutionToken stored : executionTokenRepository.findByInstanceId(instanceId)) {
            ExecutionToken candidate = stored.token();
            if (executionTokenCache != null) {
                candidate = executionTokenCache.get(candidate.tokenId()).orElse(candidate);
            }
            candidates.put(candidate.tokenId(), candidate);
        }
        if (tokenOverrides != null && !tokenOverrides.isEmpty()) {
            candidates.putAll(tokenOverrides);
        }
        for (ExecutionToken candidate : candidates.values()) {
            if (candidate.tokenId() == currentToken.tokenId()) {
                continue;
            }
            // 只重评估"真正在网关等人点、尚未派生的活动 Token"：
            // ① 非 ACTIVE（COMPLETED/WAITING）没有路由语义；
            // ② fork 父 Token 停在网关是在等子分支汇聚（childTokenIds 非空），不是等变量路由——
            //    重新派发会再次 fork（历史缺陷：同一实例重复 fork 9 次、旧分支任务被反复作废重建）。
            if (candidate.tokenState() != TokenState.ACTIVE
                    || (candidate.childTokenIds() != null && !candidate.childTokenIds().isEmpty())) {
                continue;
            }
            String nodeKey = candidate.currentNodeKey();
            CompiledDefinition def = resolveCompiledDefinition(instanceId, candidate);
            boolean isGateway = def != null && def.graph().node(nodeKey)
                    .map(node -> node.nodeType() == NodeType.EXCLUSIVE_GATEWAY
                            || node.nodeType() == NodeType.INCLUSIVE_GATEWAY)
                    .orElse(false);
            if (!isGateway) {
                continue;
            }
            long nodeId = nodeIdFor(candidate.tokenId(), nodeKey);
            NodeState gwState =
                    NodeState.freshInit(instanceId, nodeId, nodeKey, 0);
            try {
                RuntimeExecutionOverrides gwOverrides = buildExecutionOverrides(
                        null, instanceId, candidate, def, null, false);
                KernelResult gwResult = kernel.schedule(new NodeExecutionCommand(
                        candidate, gwState, List.of(), latestVariables, def,
                        resolveNodeDefinitionProvider(instanceId, candidate), gwOverrides));
                if (gwResult.changeSet().getInstanceStatusChange() != null) {
                    gwResult.changeSet().setInstanceStatusChange(null);
                }
                changeSet.merge(gwResult.changeSet());
                if (tokenOverrides != null && !tokenOverrides.isEmpty()) {
                    // 升级场景下同一 Token 已含重绑定快照，使用 replace 避免同 LSN 双快照导致重放丢新态
                    if (gwResult.token() != null) {
                        changeSet.replaceTokenSnapshot(gwResult.token());
                    }
                    if (gwResult.parentToken() != null) {
                        changeSet.replaceTokenSnapshot(gwResult.parentToken());
                    }
                    if (gwResult.forkedTokens() != null) {
                        gwResult.forkedTokens().forEach(changeSet::replaceTokenSnapshot);
                    }
                } else {
                    addTokenSnapshots(changeSet, gwResult.token(), gwResult.parentToken(),
                            gwResult.forkedTokens(), null);
                }
            } catch (Exception error) {
                // 变量变更已随本次命令落库，网关未重新评估不影响审批本身；WARN 便于诊断
                log.warn("审批变量变更后重新评估网关失败，变量已提交但网关保持原状 "
                        + "nodeKey={} error={}", nodeKey, error.getMessage());
            }
        }
    }

    /**
     * 方法说明：按 instanceId 计算分片 key，保证同一实例路由到同一分片。
     */
    private int computeShardKey(Long instanceId) {
        return ShardHash.shardOf(instanceId, Constants.SHARD_COUNT);
    }

    /**
     * 组装当前命令使用的变量帧。
     * <p>
     * 网关条件不能依赖启动请求的局部变量；审批发生在启动之后，必须从实例持久化视图读取基线，
     * 再叠加尚未由 WriteBuffer 刷入业务表的最新 ChangeSet 变量。这样 WAL 确认到最终落库之间，
     * 条件路由仍然读取到同一份最新变量。
     */
    private Map<String, Object> resolveVariables(Long instanceId) {
        return resolveVariables(instanceId, null, Map.of());
    }

    /** 方法说明：组装变量帧入口，委托给带实例视图的重载以便复用未刷盘变更叠加逻辑。 */
    private Map<String, Object> resolveVariables(Long instanceId, Map<String, FormVariableChange> pendingChanges) {
        return resolveVariables(instanceId, null, pendingChanges);
    }

    /** 方法说明：组装变量帧；优先使用内存 PendingChangeStore（WAL 已确认的最新基线+增量），
     * 实例视图仅作为内存缺失时的降级基线，避免每命令一次 DB 读。 */
    /**
     * 方法说明：判断当前命令是否需要解析变量帧。
     * 仅当定义包含网关/服务/脚本/子流程（会读变量）或命令携带变量变更（审批改量需基线合并）时
     * 才触发 resolveVariables；纯审批链命令零 DB 查询（RTT 6.5ms 环境下每命令省 2 次查询）。
     */
    private boolean needsVariables(Long instanceId, ExecutionToken token,
                                   WorkflowInstanceView instanceView, Command command) {
        if (command.getExtra().get("variables") instanceof Map<?, ?> vars && !vars.isEmpty()) {
            return true;
        }
        CompiledDefinition definition = resolveCompiledDefinition(instanceId, token);
        if (definition == null || definition.graph() == null) {
            // 定义缺失（测试/兼容链路）时保守解析，保证变量帧语义不丢
            return true;
        }
        return definition.graph().nodes().values().stream().anyMatch(node ->
                node.nodeType() == NodeType.EXCLUSIVE_GATEWAY
                        || node.nodeType() == NodeType.INCLUSIVE_GATEWAY
                        || node.nodeType() == NodeType.SERVICE_TASK
                        || node.nodeType() == NodeType.SCRIPT
                        || node.nodeType() == NodeType.SUBPROCESS);
    }

    /**
     * 方法说明：按启动基线、持久化表单变量、未刷盘 ChangeSet 增量顺序组装命令变量帧，
     * 并借助正负缓存减少重复查询。
     */
    private Map<String, Object> resolveVariables(Long instanceId, WorkflowInstanceView instanceView,
                                                 Map<String, FormVariableChange> pendingChanges) {
        Map<String, Object> variables = new HashMap<>();
        Map<String, Object> cachedBaseline = startupVariableCache.getIfPresent(instanceId);
        if (cachedBaseline != null) {
            variables.putAll(cachedBaseline);
        } else if (instanceView != null) {
            variables.putAll(instanceView.variables());
            startupVariableCache.put(instanceId, instanceView.variables());
        } else if (workflowInstanceRepository != null) {
            // instanceView 缺失（Holder 有 status 时命令路径不读 DB）时，必须用
            // process_instance.variables 作为持久化变量基线：启动 ChangeSet 被 WriteBuffer
            // flush 清理后，网关条件仍能读到启动变量（如金额阈值），否则条件路由会挂起。
            workflowInstanceRepository.findById(instanceId)
                    .map(WorkflowInstanceView::variables)
                    .ifPresent(baseline -> {
                        variables.putAll(baseline);
                        startupVariableCache.put(instanceId, baseline);
                    });
        }
        // 持久化表单变量（审批改量）是条件路由的权威基线：WAL 确认后由 WriteBuffer 落到
        // form_variable 表，但 PendingChangeStore 仅保留未刷盘窗口内的 ChangeSet，窗口过后被
        // evict；若不回读持久化表单变量，变量帧会回退到启动基线（如 amount=100），导致后续节点
        // 的条件分支取不到上一步改的值。这里在基线之后、缓存叠加之前回读表单变量表。
        // 改量存在性标记（正/负缓存）：从未改量的实例跳过查询；标记缺失（未知）时查询一次并回填。
        Boolean presence = formVariablePresenceCache.getIfPresent(instanceId);
        if (presence == null || presence) {
            if (formVariableMapper != null) {
                try {
                    var rows = formVariableMapper.selectByInstanceId(instanceId);
                    rows.forEach(e -> variables.put(e.getVarKey(),
                            VariableCodec.decode(e.getVarValue())));
                    formVariablePresenceCache.put(instanceId, !rows.isEmpty());
                } catch (Exception ex) {
                    log.warn("回读持久化表单变量失败，变量帧可能回退到基线 instanceId={}", instanceId, ex);
                }
            } else {
                formVariablePresenceCache.put(instanceId, Boolean.FALSE);
            }
        }
        if (pendingChangeStore != null) {
            pendingChangeStore.getAll(instanceId).forEach(changeSet -> {
                if (changeSet.getInstanceStartChange() != null) {
                    changeSet.getInstanceStartChange().variables().forEach(variables::put);
                }
                changeSet.getFormVarChanges().values().forEach(change -> {
                    if (change.newValue() == null) {
                        variables.remove(change.key());
                    } else {
                        variables.put(change.key(), VariableCodec.decode(change.newValue()));
                    }
                });
            });
        }
        // 叠加本次命令尚未落库的变量变更，保证同批次网关重评估读到最新值
        pendingChanges.forEach((key, change) -> {
            if (change.newValue() == null) {
                variables.remove(key);
            } else {
                variables.put(key, VariableCodec.decode(change.newValue()));
            }
        });
        return Map.copyOf(variables);
    }

    /**
     * 方法说明：按 tokenId 加载 Token，优先查 L1 缓存，其次按实例一次查询，最后回退实例绑定创建根 Token。
     */
    private ExecutionToken loadToken(Long instanceId, Command command) {
        long tokenId = command.getTaskId() != null ? command.getTaskId() : instanceId;

        if (executionTokenCache != null) {
            // 路由回填的 tokenId 是 L1 主键，命中即零 DB 读（Read-after-write 由 L1 承担）
            if (command.getTokenId() != null) {
                Optional<ExecutionToken> routed = executionTokenCache.get(command.getTokenId());
                if (routed.isPresent()) {
                    return routed.get();
                }
            }
            Optional<ExecutionToken> cached = executionTokenCache.get(tokenId);
            if (cached.isPresent()) {
                ExecutionToken token = cached.get();
                // 实例级命令以 instanceId 为键命中（start 时已按实例键写入）；
                // 命中必须校验节点归属，避免 fork 链下把网关父 Token 误当活动分支返回。
                if (command.getNodeId() == null
                        || (token.currentNodeKey() != null
                        && nodeIdFor(token.tokenId(), token.currentNodeKey()) == command.getNodeId())) {
                    return token;
                }
            }
        }

        // 任务 id 是任务标识而非 tokenId（单分支下 tokenId 是独立雪花 id），
        // 按 ID 查询必然 miss；直接按实例一次查询全部 Token，再按节点归属匹配目标分支。
        List<StoredExecutionToken> instanceTokens = executionTokenRepository.findByInstanceId(instanceId);
        if (command.getNodeId() != null) {
            for (StoredExecutionToken stored : instanceTokens) {
                ExecutionToken candidate = stored.token();
                if (candidate.currentNodeKey() != null
                        && nodeIdFor(candidate.tokenId(), candidate.currentNodeKey()) == command.getNodeId()) {
                    if (executionTokenCache != null) {
                        executionTokenCache.put(candidate);
                        executionTokenCache.put(instanceId, candidate);
                    }
                    return candidate;
                }
            }
        }

        if (!instanceTokens.isEmpty()) {
            ExecutionToken token = instanceTokens.getFirst().token();
            if (executionTokenCache != null) {
                executionTokenCache.put(token);
                executionTokenCache.put(instanceId, token);
            }
            return token;
        }

        ExecutionToken root = createFallbackRoot(instanceId, tokenId, command);
        executionTokenRepository.save(instanceId, 0L, root);
        if (executionTokenCache != null) {
            executionTokenCache.put(root);
        }
        return root;
    }

    /**
     * 方法说明：与 Kernel 的节点聚合 ID 公式计算节点 ID，必须与 DefaultWorkflowKernel.nodeIdFor 保持一致。
     */
    private long nodeIdFor(long tokenId, String nodeKey) {
        return NodeIdCodec.nodeIdFor(tokenId, nodeKey);
    }

    /**
     * 方法说明：子流程编排所需实例视图——先查 DB 行，行未落库（WriteBuffer 异步窗口）时
     * 用 pendingChangeStore 中的 InstanceStartChange 兜底组装，保证启动即进入子流程节点的
     * 首个命令不因最终一致窗口拿不到定义绑定/嵌套深度。
     */
    private WorkflowInstanceView resolveInstanceViewForSubProcess(Long instanceId, WorkflowInstanceView instanceView) {
        WorkflowInstanceView base = instanceView;
        List<ChangeSet> pendingList = pendingChangeStore == null ? List.of() : pendingChangeStore.getAll(instanceId);
        if (base == null) {
            for (ChangeSet pending : pendingList) {
                InstanceStartChange start = pending.getInstanceStartChange();
                if (start != null) {
                    base = new WorkflowInstanceView(
                            instanceId, start.processDefId(), start.definitionVersion(),
                            start.rootTokenId(), "RUNNING", start.startedBy(), start.variables(),
                            start.startedAt(), null, start.parentProcessInstanceId(),
                            start.parentActivityId(), start.subProcessDepth(),
                            start.businessKey(), start.summaryTitle());
                    break;
                }
            }
        }
        if (base == null) {
            base = workflowInstanceRepository == null ? null
                    : workflowInstanceRepository.findById(instanceId).orElse(null);
        }
        if (base == null || pendingList.isEmpty()) {
            return base;
        }
        // 叠加尚未落库的最新定义重绑定/待补充变量变更，确保刷盘窗口内读到最新版本与清单
        com.workflow.changeset.InstanceDefinitionRebindChange rebind = null;
        for (int i = pendingList.size() - 1; i >= 0; i--) {
            if (pendingList.get(i).getDefinitionRebindChange() != null) {
                rebind = pendingList.get(i).getDefinitionRebindChange();
                break;
            }
        }
        if (rebind == null) {
            return base;
        }
        Long defId = rebind.newProcessDefId() != null ? rebind.newProcessDefId() : base.processDefId();
        int defVer = rebind.newProcessDefId() != null ? rebind.newVersion() : base.definitionVersion();
        return new WorkflowInstanceView(
                base.instanceId(), defId, defVer, base.rootTokenId(), base.status(),
                base.startedBy(), base.variables(), base.startedAt(), base.finishedAt(),
                base.parentProcessInstanceId(), base.parentActivityId(), base.subProcessDepth(),
                base.businessKey(), base.summaryTitle(), base.ignoredVariableKeys(), rebind.pendingBackfillVars());
    }

    /**
     * 方法说明：从实例绑定解析定义版本创建根 Token，实例不存在时抛错避免静默重建。
     * 实例行可能仍在 WriteBuffer 异步落库窗口（启动后立即收到命令）：优先用 pendingChangeStore
     * 中已 WAL 确认的 InstanceStartChange 兜底，避免窗口内合法命令被"实例不存在"误拒。
     */
    private ExecutionToken createFallbackRoot(Long instanceId, long tokenId, Command command) {
        Long processDefId = null;
        int definitionVersion = 0;
        WorkflowInstanceView instance = resolveInstanceViewForSubProcess(instanceId, null);
        if (instance == null && workflowInstanceRepository != null) {
            throw new IllegalStateException(
                    "流程实例不存在，无法重建 Token instanceId=" + instanceId);
        }
        if (instance != null) {
            processDefId = instance.processDefId();
            definitionVersion = instance.definitionVersion();
        }
        String nodeKey = command.getTargetNodeDefKey() != null ? command.getTargetNodeDefKey() : "start";
        ExecutionToken root = ExecutionToken.root(
                tokenId, nodeKey, processDefId, definitionVersion);
        log.debug("创建根 Token tokenId={} instanceId={} nodeKey={} processDefId={} version={}",
                tokenId, instanceId, nodeKey, processDefId, definitionVersion);
        return root;
    }

    /**
     * 方法说明：按 Token 绑定解析编译制品，未绑定定义时返回 null（兼容测试链路）。
     */
    private CompiledDefinition resolveCompiledDefinition(Long instanceId, ExecutionToken token) {
        Binding binding = resolveBinding(instanceId, token);
        if (binding == null || processDefinitionRegistry == null) {
            return null;
        }
        return processDefinitionRegistry.find(binding.processDefId(), binding.definitionVersion())
                .orElseThrow(() -> new IllegalStateException(
                        "编译制品未注册 processDefId=" + binding.processDefId()
                                + " version=" + binding.definitionVersion()));
    }

    /**
     * 方法说明：按 Token 绑定解析节点定义提供者，未绑定定义时返回 null（兼容测试链路）。
     */
    private NodeDefinitionProvider resolveNodeDefinitionProvider(Long instanceId, ExecutionToken token) {
        Binding binding = resolveBinding(instanceId, token);
        if (binding == null || processDefinitionRegistry == null) {
            return null;
        }
        return processDefinitionRegistry.getNodeDefinitionProvider(binding.processDefId(), binding.definitionVersion());
    }

    /**
     * 方法说明：优先使用 Token 自身绑定，其次回退查询实例绑定。
     */
    private Binding resolveBinding(Long instanceId, ExecutionToken token) {
        if (token.processDefId() != null) {
            return new Binding(token.processDefId(), token.definitionVersion());
        }
        if (workflowInstanceRepository != null) {
            return workflowInstanceRepository.findById(instanceId)
                    .map(instance -> new Binding(instance.processDefId(), instance.definitionVersion()))
                    .orElse(null);
        }
        return null;
    }

    /**
     * 内部绑定记录，承载流程定义编号与版本。
     */
    private record Binding(Long processDefId, int definitionVersion) {
    }

    // ────────────────────────────────────────────────────────────────
    // 动作级撤回（RECALL）台账采集与分片提交辅助
    // ────────────────────────────────────────────────────────────────

    /** 方法说明：纯内存构造可撤回操作台账并写入当前 ChangeSet，随同一 WAL 确认（热路径零 DB I/O）。 */
    private void recordActionRecallFrame(Command command, Long instanceId, CommandContext context,
                                         KernelResult result, ChangeSet changeSet,
                                         CompiledDefinition compiledDef) {
        if (recallRecordStore == null || changeSet == null || context == null || context.token == null) {
            return;
        }
        // 仅采集可撤回用户动作与子流程恢复动作，且需本次产生实际业务变更
        boolean isUserAction = ActionRecallRecord.isRecallableUserAction(command.getAction())
                && command.getTaskId() != null;
        boolean isSubProcessResume = command.getAction() == ActionType.SUB_PROCESS_RESUME
                && context.resumeDecision != null
                && context.resumeDecision.terminalRelation() != null;
        if (!isUserAction && !isSubProcessResume) {
            return;
        }
        if (isUserAction && changeSet.getTaskChanges().isEmpty()
                && changeSet.getNewTasks().isEmpty()
                && changeSet.getNodeStatusChanges().isEmpty()
                && changeSet.getFormVarChanges().isEmpty()
                && context.pendingSubProcessLaunches.isEmpty()) {
            return;
        }
        String sourceNodeDefKey = isSubProcessResume
                ? context.resumeDecision.terminalRelation().parentNodeDefKey()
                : context.token.currentNodeKey();
        if (sourceNodeDefKey == null || sourceNodeDefKey.isBlank()) {
            sourceNodeDefKey = context.token.currentNodeKey();
        }
        // 解析动作发生的源节点 key 与节点 ID
        long sourceNodeId = isSubProcessResume
                ? context.resumeDecision.terminalRelation().parentNodeId()
                : (command.getNodeId() != null ? command.getNodeId() : nodeIdFor(context.token.tokenId(), sourceNodeDefKey));

        // 汇总本命令后的 Token 快照，确定动作后节点/状态及分叉子 Token
        Map<Long, ExecutionToken> finalTokensById = new LinkedHashMap<>();
        for (ExecutionToken snapshot : changeSet.getTokenSnapshots()) {
            finalTokensById.put(snapshot.tokenId(), snapshot);
        }
        if (result.token() != null) {
            finalTokensById.putIfAbsent(result.token().tokenId(), result.token());
        }
        ExecutionToken primaryAfter = finalTokensById.getOrDefault(context.token.tokenId(), result.token());
        String afterNodeKey = primaryAfter != null ? primaryAfter.currentNodeKey() : sourceNodeDefKey;
        String afterTokenState = primaryAfter != null ? primaryAfter.tokenState().name() : context.token.tokenState().name();

        Map<Long, String> nodeKeyById = new HashMap<>();
        nodeKeyById.put(sourceNodeId, sourceNodeDefKey);
        finalTokensById.values().forEach(token -> {
            if (token.currentNodeKey() != null) {
                nodeKeyById.put(nodeIdFor(token.tokenId(), token.currentNodeKey()), token.currentNodeKey());
            }
        });

        // 固化任务状态迁移、派生任务、变量快照、启动子流程与分叉 Token 快照，供后续撤回还原
        List<ActionRecallRecord.TaskTransition> taskTransitions = isSubProcessResume
                ? List.of()
                : changeSet.getTaskChanges().stream()
                .map(tc -> new ActionRecallRecord.TaskTransition(tc.taskId(), tc.oldStatus(), tc.newStatus()))
                .toList();
        List<ActionRecallRecord.SpawnedTask> spawnedTasks = changeSet.getNewTasks().stream()
                .map(t -> new ActionRecallRecord.SpawnedTask(
                        t.id(),
                        t.nodeId(),
                        nodeKeyById.getOrDefault(t.nodeId(), afterNodeKey),
                        t.assigneeId() == null ? 0L : t.assigneeId()))
                .toList();
        List<ActionRecallRecord.VariableSnapshot> variableSnapshots = changeSet.getFormVarChanges().values().stream()
                .map(v -> new ActionRecallRecord.VariableSnapshot(v.key(), v.oldValue(), v.newValue()))
                .toList();
        List<Long> launchedChildren = context.pendingSubProcessLaunches.stream()
                .map(StartSubProcessRequest::instanceId)
                .toList();
        List<ActionRecallRecord.ForkedTokenSnapshot> forkedTokens = finalTokensById.values().stream()
                .filter(token -> token.tokenId() != context.token.tokenId())
                .map(token -> new ActionRecallRecord.ForkedTokenSnapshot(
                        token.tokenId(), token.currentNodeKey(), token.tokenState().name()))
                .toList();

        boolean hasOtherTokenMutation = finalTokensById.values().stream()
                .anyMatch(token -> token.tokenId() != context.token.tokenId()
                        && !Objects.equals(token.parentTokenId(), context.token.tokenId()));
        boolean nodeTerminated = !isSubProcessResume && changeSet.getNodeStatusChanges().stream()
                .anyMatch(c -> Objects.equals(c.nodeId() == null ? sourceNodeId : c.nodeId(), sourceNodeId)
                        && c.newStatus() != null && c.newStatus().code != 0);
        boolean instanceTerminated = changeSet.getInstanceStatusChange() != null
                && isTerminalStatus(changeSet.getInstanceStatusChange().newStatus());
        String afterInstanceStatus = changeSet.getInstanceStatusChange() == null
                ? "RUNNING"
                : changeSet.getInstanceStatusChange().newStatus();
        List<ActionRecallRecord.JoinArrivalSnapshot> pendingJoinArrivals =
                changeSet.getJoinArrivalRemovals().isEmpty()
                        ? changeSet.getJoinArrivals().stream()
                        .map(a -> new ActionRecallRecord.JoinArrivalSnapshot(a.joinNodeKey(), a.tokenId()))
                        .toList()
                        : List.of();
        // 存在 Join 移除、激活意图、父 Scope 推进、他分支变更或不可逆自动节点时标记为不可撤回
        boolean hasIrreversibleSideEffect = !changeSet.getJoinArrivalRemovals().isEmpty()
                || !changeSet.getActivationIntents().isEmpty()
                || context.completedParent != null
                || hasOtherTokenMutation
                || containsIrreversibleAutoNode(compiledDef, changeSet.getTransitionLogChanges());

        long recordTaskId = isSubProcessResume
                ? context.resumeDecision.terminalRelation().childInstanceId()
                : command.getTaskId();
        Long operatorId = isSubProcessResume
                ? 0L
                : (command.getOperatorId() == null ? 0L : command.getOperatorId());
        String beforeTokenState = context.token.tokenState().name();

        // 以 ACTIVE 状态写入可撤回台账，随同一 WAL 确认后由内存索引发布（同步记录表单修订前后指针）
        com.workflow.changeset.FormRevisionChange formRev = changeSet.getFormRevisionChange();
        changeSet.addActionRecallRecord(new ActionRecallRecord(
                recallRecordIdGenerator.getAsLong(),
                instanceId,
                recordTaskId,
                sourceNodeId,
                sourceNodeDefKey,
                context.token.tokenId(),
                command.getAction().name(),
                operatorId,
                sourceNodeDefKey,
                beforeTokenState,
                afterNodeKey,
                afterTokenState,
                nodeTerminated,
                instanceTerminated,
                afterInstanceStatus,
                taskTransitions,
                spawnedTasks,
                variableSnapshots,
                launchedChildren,
                forkedTokens,
                pendingJoinArrivals,
                hasIrreversibleSideEffect,
                "ACTIVE",
                0L,
                LocalDateTime.now(),
                formRev == null ? null : formRev.previousRevisionId(),
                formRev == null ? null : formRev.revisionId()));
    }

    /** 方法说明：判断流转轨迹的起点或终点是否涉及不可逆自动节点（服务任务、脚本、定时器）。 */
    private static boolean containsIrreversibleAutoNode(CompiledDefinition def,
                                                        List<TransitionLogChange> transitions) {
        if (def == null || def.graph() == null || transitions == null || transitions.isEmpty()) {
            return false;
        }
        for (TransitionLogChange transition : transitions) {
            if (isIrreversibleNodeType(def, transition.fromNodeDefKey())
                    || isIrreversibleNodeType(def, transition.toNodeDefKey())) {
                return true;
            }
        }
        return false;
    }

    /** 方法说明：判断指定节点 key 在编译定义中是否为不可逆自动节点类型。 */
    private static boolean isIrreversibleNodeType(CompiledDefinition def, String nodeKey) {
        if (nodeKey == null || nodeKey.isBlank()) {
            return false;
        }
        return def.graph().node(nodeKey)
                .map(node -> node.nodeType() == NodeType.SERVICE_TASK
                        || node.nodeType() == NodeType.SCRIPT
                        || node.nodeType() == NodeType.TIMER)
                .orElse(false);
    }

    /**
     * 方法说明：自动链重入已落库自动节点（如终态复活后再次进入 END）时校准乐观锁期望版本。
     * <p>热路径零额外 DB I/O：正常实例已在 Holder 预注册 version=0 占位状态，内存命中即跳过；仅当曾复活发布过
     * 新版本或冷启动 Holder 缺失时，才从 Holder/DB 校准为真实版本号，避免与 node_aggregate 版本冲突。</p>
     */
    private void reconcileAutoNodeStatusVersions(Long instanceId, Long sourceNodeId, ChangeSet changeSet) {
        if (instanceId == null || changeSet == null) {
            return;
        }
        List<NodeStatusChange> changes = changeSet.getNodeStatusChanges();
        if (changes.isEmpty()) {
            return;
        }
        boolean anyChanged = false;
        List<NodeStatusChange> adjusted = null;
        for (int i = 0; i < changes.size(); i++) {
            NodeStatusChange change = changes.get(i);
            Long targetNodeId = change.nodeId() != null ? change.nodeId() : changeSet.getNodeId();
            if (targetNodeId != null && !targetNodeId.equals(sourceNodeId) && change.expectedVersion() == 0L) {
                Optional<NodeState> cached = nodeStateContainerManager == null
                        ? Optional.empty()
                        : nodeStateContainerManager.get(instanceId, targetNodeId);
                long actualVersion = cached.isPresent()
                        ? cached.get().getVersion()
                        : loadNodeStateForRecall(instanceId, targetNodeId, change.nodeDefKey()).getVersion();
                if (actualVersion != change.expectedVersion()) {
                    if (adjusted == null) {
                        adjusted = new ArrayList<>(changes);
                    }
                    adjusted.set(i, new NodeStatusChange(
                            change.oldStatus(), change.newStatus(), actualVersion,
                            change.nodeDefKey(), targetNodeId));
                    anyChanged = true;
                }
            }
        }
        if (anyChanged) {
            changeSet.replaceNodeStatusChanges(adjusted);
        }
    }

    /** 方法说明：在实例所属分片单写者内同步执行操作（避免父子分片同线程嵌套造成死锁）。 */
    public <T> T executeInInstanceShard(long instanceId, String commandId, Supplier<T> action) {
        if (serialShardExecutor == null) {
            return action.get();
        }
        Command routingCommand = new Command();
        routingCommand.setInstanceId(instanceId);
        routingCommand.setCommandId(commandId);
        routingCommand.setAction(ActionType.RECALL);
        var holder = new Object() {
            T value;
        };
        try {
            serialShardExecutor.submit(routingCommand, () -> {
                holder.value = action.get();
                return true;
            }).orTimeout(Constants.COMMAND_WAIT_TIMEOUT_MS, TimeUnit.MILLISECONDS).join();
            return holder.value;
        } catch (CompletionException error) {
            Throwable cause = error.getCause() == null ? error : error.getCause();
            if (cause instanceof RuntimeException runtimeException) {
                throw runtimeException;
            }
            throw error;
        }
    }

    /** 方法说明：校验 RECALL 命令权限与持久层背压。 */
    public void validateRecallPermission(Long operatorId) {
        validateRecallPermission(operatorId, null, null);
    }

    /** 方法说明：校验任务级 RECALL 权限（允许原操作人、任务原审批人及有效单跳代理人通过）与持久层背压。 */
    public void validateRecallPermission(Long operatorId, Long taskId, Long instanceId) {
        Command check = new Command();
        check.setAction(ActionType.RECALL);
        check.setOperatorId(operatorId == null ? 0L : operatorId);
        check.setTaskId(taskId);
        check.setInstanceId(instanceId);
        check.setCommandId("recall-perm-check");
        // 撤回时即使原审批人被独占委托阻塞了新审批，按业务约定（A2）双方均可撤回，故这里单独校验而不走独占拒绝
        boolean granted = permissionPolicy == null
                || (operatorId != null && permissionPolicy.canExecute(operatorId, ActionType.RECALL));
        if (!granted && delegationResolver != null && taskId != null && instanceId != null
                && operatorId != null && operatorId > 0L) {
            TaskAuthMeta meta = resolveTaskAuthorizationMeta(instanceId, taskId);
            if (meta.principalUserId() != null) {
                if (Objects.equals(meta.principalUserId(), operatorId)
                        || Objects.equals(meta.delegatorId(), operatorId)) {
                    granted = true;
                } else {
                    granted = delegationResolver.canAct(new DelegationRequest(
                            TenantContext.currentOrLegacy(), operatorId, meta.principalUserId(),
                            meta.processDefId(), ActionType.RECALL));
                }
            }
        }
        if (!granted) {
            throw new SecurityException("操作人未被授权执行撤回 commandId=" + check.getCommandId());
        }
        if ((durableCommitter != null && durableCommitter.isBackpressured())
                || (walDispatcher != null && durableCommitter == null && walDispatcher.isBackpressured())
                || (writeBuffer != null && writeBuffer.isBackpressured())
                || (databasePoolPressure != null && databasePoolPressure.isBackpressured())) {
            metrics.backpressureRejected();
            throw new SystemBusyException(
                    "workflow persistence pipeline is backpressured; retry with the same commandId");
        }
    }

    /** 方法说明：读取实例当前全部 Token 快照（DB + L1 缓存 + 未刷盘 ChangeSet 合并最新值）。 */
    public List<ExecutionToken> loadInstanceTokens(long instanceId) {
        Map<Long, ExecutionToken> byId = new LinkedHashMap<>();
        if (executionTokenRepository != null) {
            for (StoredExecutionToken stored : executionTokenRepository.findByInstanceId(instanceId)) {
                byId.put(stored.token().tokenId(), stored.token());
            }
        }
        if (executionTokenCache != null) {
            for (Long tokenId : new ArrayList<>(byId.keySet())) {
                executionTokenCache.get(tokenId).ifPresent(cached -> byId.put(cached.tokenId(), cached));
            }
            // 实例级缓存仅作兜底（如启动尚未落库），禁止覆盖已查出的 tokenId 最新状态
            executionTokenCache.get(instanceId).ifPresent(cached -> byId.putIfAbsent(cached.tokenId(), cached));
        }
        if (pendingChangeStore != null) {
            for (ChangeSet pending : pendingChangeStore.getAll(instanceId)) {
                for (ExecutionToken snapshot : pending.getTokenSnapshots()) {
                    byId.put(snapshot.tokenId(), snapshot);
                }
            }
        }
        return List.copyOf(byId.values());
    }

    /** 方法说明：按强一致语义水合指定节点的最新 NodeState（用于撤回校验与还原）。 */
    public NodeState loadNodeStateForRecall(long instanceId, long nodeId, String nodeDefKey) {
        if (nodeStateContainerManager != null) {
            return nodeStateContainerManager.getOrHydrate(instanceId, nodeId, nodeDefKey);
        }
        NodeState state = nodeStateRepository == null
                ? NodeState.freshInit(instanceId, nodeId, nodeDefKey, 1)
                : nodeStateRepository.find(instanceId, nodeId, nodeDefKey)
                .orElseGet(() -> NodeState.freshInit(instanceId, nodeId, nodeDefKey, 1));
        mergePendingNodeChanges(state, instanceId, nodeId);
        return state;
    }

    /**
     * 方法说明：在双方均可处理委托规则创建时，为已有在途待办派生一条互斥配对的委托待办（按实例分片串行执行，幂等防重）。
     */
    public Optional<Long> spawnDelegatedPeerTask(long instanceId, long nodeId, long sourceTaskId,
                                                 long principalUserId, long delegateUserId, long delegationRuleId) {
        if (serialShardExecutor != null) {
            String callerTenant = TenantContext.currentOrLegacy();
            Command routing = new Command();
            routing.setInstanceId(instanceId);
            routing.setNodeId(nodeId);
            routing.setTaskId(sourceTaskId);
            routing.setAction(ActionType.TRANSFER);
            routing.setCommandId("del-peer-" + delegationRuleId + "-" + sourceTaskId);
            java.util.concurrent.atomic.AtomicReference<Optional<Long>> ref =
                    new java.util.concurrent.atomic.AtomicReference<>(Optional.empty());
            try {
                serialShardExecutor.submit(routing, () -> {
                    try (TenantContext.Scope ignored = TenantContext.open(callerTenant)) {
                        ref.set(spawnDelegatedPeerTaskDirect(
                                instanceId, nodeId, sourceTaskId, principalUserId, delegateUserId, delegationRuleId));
                        return true;
                    }
                }).orTimeout(Constants.COMMAND_WAIT_TIMEOUT_MS, TimeUnit.MILLISECONDS).join();
            } catch (CompletionException error) {
                Throwable cause = error.getCause() == null ? error : error.getCause();
                if (cause instanceof RuntimeException runtimeException) {
                    throw runtimeException;
                }
                throw error;
            }
            return ref.get();
        }
        return spawnDelegatedPeerTaskDirect(
                instanceId, nodeId, sourceTaskId, principalUserId, delegateUserId, delegationRuleId);
    }

    /** 方法说明：在分片单写者内校验源任务仍待办且未配对，然后原子提交配对任务与双向互斥链接。 */
    private Optional<Long> spawnDelegatedPeerTaskDirect(long instanceId, long nodeId, long sourceTaskId,
                                                        long principalUserId, long delegateUserId, long delegationRuleId) {
        // ① 终态实例直接跳过
        if (nodeStateContainerManager != null) {
            Optional<String> status = nodeStateContainerManager.status(instanceId);
            if (status.isPresent() && isTerminalStatus(status.get())) {
                return Optional.empty();
            }
        }
        if (workflowInstanceRepository != null) {
            WorkflowInstanceView view = workflowInstanceRepository.findById(instanceId).orElse(null);
            if (view != null && isTerminalStatus(view.status())) {
                return Optional.empty();
            }
        }
        // ② 加载节点状态并检查源任务仍为 PENDING 且尚未存在配对任务
        NodeState nodeState = loadNodeStateForRecall(instanceId, nodeId, null);
        if (nodeState.isTerminated() || !nodeState.hasTask(sourceTaskId)
                || nodeState.getStatus(sourceTaskId) != TaskStatus.PENDING
                || nodeState.delegationPeerOf(sourceTaskId).isPresent()) {
            return Optional.empty();
        }
        long peerTaskId = recallRecordIdGenerator.getAsLong();
        nodeState.registerTask(peerTaskId);
        nodeState.registerDelegationPeer(sourceTaskId, peerTaskId);

        ChangeSet changeSet = new ChangeSet();
        changeSet.setInstanceId(instanceId);
        changeSet.setNodeId(nodeId);
        changeSet.getNewTasks().add(new NewTask(
                peerTaskId, nodeId, delegateUserId, principalUserId, delegationRuleId, sourceTaskId));
        changeSet.addTaskPeerLinkChange(new com.workflow.changeset.TaskPeerLinkChange(sourceTaskId, peerTaskId));

        CommandContext dummyCtx = new CommandContext(null, null);
        Command dummyCmd = new Command();
        dummyCmd.setInstanceId(instanceId);
        dummyCmd.setNodeId(nodeId);
        dummyCmd.setTaskId(sourceTaskId);
        dummyCmd.setAction(ActionType.ADD_SIGN);
        dummyCmd.setCommandId("del-peer-" + delegationRuleId + "-" + sourceTaskId);
        long lsn = commitChangeSet(dummyCmd, instanceId, dummyCtx, changeSet, System.nanoTime());

        if (lsn > 0) {
            nodeState.advanceLsn(lsn);
        }
        if (pendingChangeStore != null) {
            pendingChangeStore.update(instanceId, changeSet);
        }
        // 此路径不经过常规 persistAndPublish：WAL 确认后仍必须投递 WriteBuffer，
        // 否则配对任务和源任务的 peer 链接只留在内存/WAL，进程重启后会丢失。
        if (writeBuffer != null) {
            WriteBuffer.OfferResult offerResult = writeBuffer.offer(changeSet);
            if (offerResult == WriteBuffer.OfferResult.REJECTED_FULL) {
                // WAL 已持久化，恢复任务会按 LSN 重放；这里仅记录可观测告警，不能回滚已确认的配对关系。
                log.warn("在途委托配对任务写缓冲暂满，将由 WAL 恢复落库 instanceId={} nodeId={} sourceTaskId={} peerTaskId={} lsn={}",
                        instanceId, nodeId, sourceTaskId, peerTaskId, lsn);
            }
        }
        if (nodeStateContainerManager != null) {
            nodeStateContainerManager.publish(nodeState, lsn);
        }
        if (pendingTaskFeed != null) {
            pendingTaskFeed.register(peerTaskId, instanceId, nodeId, delegateUserId);
        }
        if (routeIndex != null) {
            Long ownerTokenId = loadInstanceTokens(instanceId).stream()
                    .filter(candidate -> candidate.currentNodeKey() != null
                            && nodeIdFor(candidate.tokenId(), candidate.currentNodeKey()) == nodeId)
                    .map(ExecutionToken::tokenId)
                    .findFirst()
                    .orElseGet(() -> executionTokenCache != null
                            ? executionTokenCache.get(instanceId).map(ExecutionToken::tokenId).orElse(instanceId)
                            : instanceId);
            routeIndex.putTaskRoute(peerTaskId, new RouteInfo(instanceId, nodeId, ownerTokenId));
        }
        log.info("在途任务派生双发委托配对待办 instanceId={} nodeId={} sourceTaskId={} peerTaskId={} delegate={} ruleId={}",
                instanceId, nodeId, sourceTaskId, peerTaskId, delegateUserId, delegationRuleId);
        return Optional.of(peerTaskId);
    }

    /** 方法说明：从 PendingChangeStore 或实例仓库解析流程定义 ID，供待办 Feed 索引使用。 */
    private Long resolveProcessDefIdForTask(long instanceId) {
        if (pendingChangeStore != null) {
            List<ChangeSet> pending = pendingChangeStore.getAll(instanceId);
            for (int i = pending.size() - 1; i >= 0; i--) {
                var rebind = pending.get(i).getDefinitionRebindChange();
                if (rebind != null && rebind.newProcessDefId() != null) {
                    return rebind.newProcessDefId();
                }
            }
            for (ChangeSet cs : pending) {
                if (cs.getInstanceStartChange() != null) {
                    return cs.getInstanceStartChange().processDefId();
                }
            }
        }
        if (workflowInstanceRepository != null) {
            return workflowInstanceRepository.findById(instanceId).map(WorkflowInstanceView::processDefId).orElse(null);
        }
        return null;
    }

    /** 方法说明：强一致读取实例当前运行状态（Holder -> PendingChangeStore -> DB）。 */
    public String resolveCurrentInstanceStatus(long instanceId) {
        if (nodeStateContainerManager != null) {
            Optional<String> holderStatus = nodeStateContainerManager.status(instanceId);
            if (holderStatus.isPresent()) {
                return holderStatus.get();
            }
        }
        if (pendingChangeStore != null) {
            List<ChangeSet> pending = pendingChangeStore.getAll(instanceId);
            for (int i = pending.size() - 1; i >= 0; i--) {
                InstanceStatusChange sc = pending.get(i).getInstanceStatusChange();
                if (sc != null && sc.newStatus() != null) {
                    return sc.newStatus();
                }
            }
            for (ChangeSet cs : pending) {
                if (cs.getInstanceStartChange() != null) {
                    return cs.getInstanceStartChange().status();
                }
            }
        }
        if (workflowInstanceRepository != null) {
            return workflowInstanceRepository.findById(instanceId)
                    .map(WorkflowInstanceView::status)
                    .orElse(null);
        }
        return null;
    }

    /** 方法说明：强一致读取实例控制面视图（未刷盘窗口兜底 InstanceStartChange）。 */
    public WorkflowInstanceView resolveInstanceViewForRecall(long instanceId) {
        return resolveInstanceViewForSubProcess(instanceId, null);
    }

    /** 方法说明：解析实例与 Token 对应的不可变编译制品。 */
    public CompiledDefinition resolveCompiledDefinitionForRecall(long instanceId, ExecutionToken token) {
        return resolveCompiledDefinition(instanceId, token);
    }

    /** 方法说明：强一致解析实例当前变量帧（启动基线 + form_variable + 待刷盘增量）。 */
    public Map<String, Object> resolveVariablesForRecall(long instanceId) {
        return resolveVariables(instanceId);
    }

    /** 方法说明：从待刷盘 ChangeSet 中读取尚未落库的任务 assigneeId，便于撤回后恢复 PendingTaskFeed。 */
    public Map<Long, Long> findCachedTaskAssignees(long instanceId) {
        if (pendingChangeStore == null) {
            return Map.of();
        }
        Map<Long, Long> result = new HashMap<>();
        for (ChangeSet pending : pendingChangeStore.getAll(instanceId)) {
            for (NewTask task : pending.getNewTasks()) {
                result.put(task.id(), task.assigneeId());
            }
        }
        return result;
    }

    /** 方法说明：读取父实例在 PendingChangeStore 中尚未刷入 DB 的子流程关系变更（按提交顺序）。 */
    public List<com.workflow.changeset.SubProcessRelationChange> findPendingSubProcessRelations(long parentInstanceId) {
        if (pendingChangeStore == null) {
            return List.of();
        }
        List<com.workflow.changeset.SubProcessRelationChange> result = new ArrayList<>();
        for (ChangeSet pending : pendingChangeStore.getAll(parentInstanceId)) {
            result.addAll(pending.getSubProcessRelationChanges());
        }
        return result;
    }

    /** 方法说明：提交撤回 ChangeSet 到 WAL / WriteBuffer 并同步更新内存态缓存、路由索引与待办源。 */
    public long commitAndPublishRecall(RecallCommitRequest req) {
        long startedNanos = System.nanoTime();
        Long instanceId = req.instanceId();
        ChangeSet changeSet = req.changeSet();
        changeSet.setInstanceId(instanceId);

        // 复用统一命令提交流程获取 WAL LSN 并写入 ChangeSet
        CommandContext dummyCtx = new CommandContext(null, req.updatedTokens().isEmpty()
                ? null : req.updatedTokens().getFirst());
        Command dummyCmd = new Command();
        dummyCmd.setInstanceId(instanceId);
        dummyCmd.setAction(ActionType.RECALL);
        dummyCmd.setCommandId("recall-" + instanceId);
        long lsn = commitChangeSet(dummyCmd, instanceId, dummyCtx, changeSet, startedNanos);

        if (req.hasFormVariableChanges() && !changeSet.getFormVarChanges().isEmpty()) {
            formVariablePresenceCache.put(instanceId, Boolean.TRUE);
        }

        // 非延迟持久化路径直接落 Token 仓库；延迟路径由异步管线处理
        boolean executionPersistenceDeferred = dummyCtx.durablePipelineSubmitted || (walDispatcher != null
                && writeBuffer != null
                && executionTokenCache != null);
        if (!executionPersistenceDeferred && executionTokenRepository != null) {
            for (ExecutionToken token : req.updatedTokens()) {
                persistFork(instanceId, lsn, token);
            }
        }
        // 先更新 L1 Token 缓存与待刷盘缓存，保证后续查询看到撤回结果
        if (executionTokenCache != null) {
            for (ExecutionToken token : changeSet.getTokenSnapshots()) {
                executionTokenCache.put(token);
            }
            ExecutionToken primary = req.updatedTokens().stream()
                    .filter(t -> t.tokenState() == TokenState.ACTIVE || t.tokenState() == TokenState.WAITING)
                    .findFirst()
                    .orElse(req.updatedTokens().isEmpty() ? null : req.updatedTokens().getFirst());
            if (primary != null) {
                executionTokenCache.put(instanceId, primary);
            }
        }
        if (pendingChangeStore != null) {
            pendingChangeStore.update(instanceId, changeSet);
        }
        // 同步撤回台账内存索引：已撤回标记 + 激活/恢复记录
        if (recallRecordStore != null) {
            if (!changeSet.getRecalledRecordIds().isEmpty()) {
                recallRecordStore.markRecalledInMemory(changeSet.getRecalledRecordIds());
            }
            java.util.Set<Long> reactivatedSet = changeSet.getReactivatedRecordIds().isEmpty()
                    ? java.util.Set.of()
                    : new java.util.HashSet<>(changeSet.getReactivatedRecordIds());
            for (ActionRecallRecord rec : changeSet.getActionRecallRecords()) {
                ActionRecallRecord normalized = lsn > 0 && rec.actionLsn() <= 0
                        ? rec.withActionLsn(lsn) : rec;
                if (reactivatedSet.contains(normalized.id())) {
                    recallRecordStore.restoreRecalledInMemory(normalized);
                } else {
                    recallRecordStore.recordCommitted(normalized);
                }
            }
        }
        // 先更新 PendingChangeStore 与 RecallRecordStore，再投递 WriteBuffer，防止高速后台刷盘先 evict 导致滞后覆盖
        if (!dummyCtx.durablePipelineSubmitted && writeBuffer != null) {
            WriteBuffer.OfferResult offerResult = writeBuffer.offer(changeSet);
            if (offerResult == WriteBuffer.OfferResult.REJECTED_FULL) {
                log.warn("撤回 WriteBuffer 队列已满，ChangeSet 保留在 WAL 等待恢复重放 instanceId={} lsn={}",
                        instanceId, lsn);
            }
        }
        // 发布节点状态与实例状态到 Holder，并按需淘汰实例快照
        if (nodeStateContainerManager != null) {
            for (NodeState ns : req.updatedNodeStates()) {
                nodeStateContainerManager.publish(ns, lsn);
            }
            if (req.newInstanceStatus() != null) {
                nodeStateContainerManager.publishStatus(instanceId, req.newInstanceStatus());
            }
            if (req.evictInstanceHolder()) {
                nodeStateContainerManager.evict(instanceId);
            }
        }
        // 清理已作废节点路由并恢复待办任务路由与活跃节点
        if (routeIndex != null) {
            for (Long voidedNodeId : req.voidedNodeIds()) {
                routeIndex.removeActiveNode(instanceId, voidedNodeId);
            }
            for (RecallCommitRequest.RestoredTaskInfo restored : req.restoredPendingTasks()) {
                routeIndex.putTaskRoute(restored.taskId(),
                        new RouteInfo(instanceId, restored.nodeId(), restored.tokenId()));
                routeIndex.putActiveNode(instanceId, restored.nodeId());
            }
            if (req.evictInstanceHolder()) {
                routeIndex.clearActiveNodes(instanceId);
            }
        }
        // 完成已作废待办流并重新登记恢复的待办任务
        if (pendingTaskFeed != null) {
            for (Long voidedTaskId : req.voidedTaskIds()) {
                pendingTaskFeed.complete(voidedTaskId);
            }
            for (RecallCommitRequest.RestoredTaskInfo restored : req.restoredPendingTasks()) {
                pendingTaskFeed.register(restored.taskId(), instanceId, restored.nodeId(), restored.assigneeId());
            }
        }
        return lsn;
    }

    /** 方法说明：汇总实例全部 Token 快照（DB ∪ L1 缓存 ∪ PendingChangeStore），供版本升级兼容性预检与重绑定使用。 */
    public List<ExecutionToken> loadTokensForUpgrade(long instanceId) {
        Map<Long, ExecutionToken> merged = new LinkedHashMap<>();
        if (executionTokenRepository != null) {
            for (StoredExecutionToken stored : executionTokenRepository.findByInstanceId(instanceId)) {
                merged.put(stored.token().tokenId(), stored.token());
            }
        }
        if (executionTokenCache != null) {
            for (Long tokenId : new ArrayList<>(merged.keySet())) {
                executionTokenCache.get(tokenId).ifPresent(cached -> merged.put(cached.tokenId(), cached));
            }
            executionTokenCache.get(instanceId).ifPresent(cached -> merged.putIfAbsent(cached.tokenId(), cached));
        }
        if (pendingChangeStore != null) {
            for (ChangeSet cs : pendingChangeStore.getAll(instanceId)) {
                for (ExecutionToken snap : cs.getTokenSnapshots()) {
                    merged.put(snap.tokenId(), snap);
                }
            }
        }
        return List.copyOf(merged.values());
    }

    /**
     * 方法说明：提交定义版本升级 ChangeSet（含可选网关重评估、WAL fsync、L1/PendingChangeStore/WriteBuffer 发布）。
     *
     * <p>必须在目标实例的分片单写者内调用（通过 {@link #executeInInstanceShard}）。</p>
     */
    public long commitAndPublishUpgrade(long instanceId,
                                        String commandId,
                                        ChangeSet changeSet,
                                        List<ExecutionToken> reboundTokens,
                                        WorkflowInstanceView upgradedView,
                                        boolean triggerGatewayReassess) {
        long startedNanos = System.nanoTime();
        changeSet.setInstanceId(instanceId);
        // ① 网关重评估必须在 WAL 提交前完成，使回填变量与推进的网关节点同属一个原子 ChangeSet
        if (triggerGatewayReassess && !changeSet.getFormVarChanges().isEmpty() && !reboundTokens.isEmpty()) {
            Map<Long, ExecutionToken> reboundById = new LinkedHashMap<>();
            for (ExecutionToken rt : reboundTokens) {
                reboundById.put(rt.tokenId(), rt);
            }
            // 传入合成占位 Token ID，避免跳过当前本身就停在条件网关上等待变量回填的活动 Token
            ExecutionToken sentinel = ExecutionToken.root(Long.MAX_VALUE,
                    reboundTokens.getFirst().currentNodeKey(),
                    upgradedView == null ? null : upgradedView.processDefId(),
                    upgradedView == null ? 0 : upgradedView.definitionVersion());
            reassessPendingGateways(changeSet, instanceId, sentinel, upgradedView, reboundById);
        }
        ExecutionToken primary = reboundTokens.stream()
                .filter(t -> t.tokenState() == TokenState.ACTIVE || t.tokenState() == TokenState.WAITING)
                .findFirst()
                .orElse(reboundTokens.isEmpty() ? null : reboundTokens.getFirst());

        CommandContext dummyCtx = new CommandContext(upgradedView, primary);
        Command dummyCmd = new Command();
        dummyCmd.setInstanceId(instanceId);
        dummyCmd.setAction(ActionType.APPROVE);
        dummyCmd.setCommandId(commandId);
        long lsn = commitChangeSet(dummyCmd, instanceId, dummyCtx, changeSet, startedNanos);

        if (!changeSet.getFormVarChanges().isEmpty()) {
            formVariablePresenceCache.put(instanceId, Boolean.TRUE);
        }
        boolean executionPersistenceDeferred = dummyCtx.durablePipelineSubmitted || (walDispatcher != null
                && writeBuffer != null
                && executionTokenCache != null);
        if (!executionPersistenceDeferred && executionTokenRepository != null) {
            for (ExecutionToken snap : changeSet.getTokenSnapshots()) {
                persistFork(instanceId, lsn, snap);
            }
        }
        // 先更新 L1 Token 缓存与 PendingChangeStore，再投递 WriteBuffer，防止高速刷盘先 evict 导致旧值回退
        if (executionTokenCache != null) {
            for (ExecutionToken snap : changeSet.getTokenSnapshots()) {
                executionTokenCache.put(snap);
            }
            if (primary != null) {
                executionTokenCache.put(instanceId, primary);
            }
        }
        if (pendingChangeStore != null) {
            pendingChangeStore.update(instanceId, changeSet);
        }
        if (!dummyCtx.durablePipelineSubmitted && writeBuffer != null) {
            WriteBuffer.OfferResult offerResult = writeBuffer.offer(changeSet);
            if (offerResult == WriteBuffer.OfferResult.REJECTED_FULL) {
                log.warn("定义升级 WriteBuffer 队列已满，ChangeSet 保留在 WAL 等待恢复重放 instanceId={} lsn={}",
                        instanceId, lsn);
            }
        }
        // 网关重评估若创建了新审批任务，同步登记路由索引与待办 Feed
        if (!changeSet.getNewTasks().isEmpty()) {
            long fallbackTokenId = primary == null ? instanceId : primary.tokenId();
            Map<Long, Long> tokenIdByNodeId = new HashMap<>();
            for (ExecutionToken snap : changeSet.getTokenSnapshots()) {
                tokenIdByNodeId.put(nodeIdFor(snap.tokenId(), snap.currentNodeKey()), snap.tokenId());
            }
            for (NewTask nt : changeSet.getNewTasks()) {
                long ownerTokenId = tokenIdByNodeId.getOrDefault(nt.nodeId(), fallbackTokenId);
                if (routeIndex != null) {
                    routeIndex.putTaskRoute(nt.id(), new RouteInfo(instanceId, nt.nodeId(), ownerTokenId));
                    routeIndex.putActiveNode(instanceId, nt.nodeId());
                }
                if (pendingTaskFeed != null) {
                    pendingTaskFeed.register(nt.id(), instanceId, nt.nodeId(), nt.assigneeId());
                }
            }
        }
        log.info("实例定义升级 WAL 提交完成 instanceId={} commandId={} lsn={} rebind={} backfilledVars={}",
                instanceId, commandId, lsn,
                changeSet.getDefinitionRebindChange() == null ? "none"
                        : changeSet.getDefinitionRebindChange().oldVersion() + "->"
                                + changeSet.getDefinitionRebindChange().newVersion(),
                changeSet.getFormVarChanges().keySet());
        return lsn;
    }
}
