/**
 * 模块说明：实现流程实例发起和查询服务。
 */
package com.workflow.instance;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.workflow.api.dto.ApiResponse;
import com.workflow.api.dto.Command;
import com.workflow.infra.idempotent.IdempotencyRecord;
import com.workflow.infra.idempotent.IdempotencyStatus;
import com.workflow.infra.idempotent.IdempotencyStore;
import com.workflow.resolver.SystemBusyException;
import com.workflow.changeset.AuditEntry;
import com.workflow.changeset.ChangeSet;
import com.workflow.changeset.EventChange;
import com.workflow.changeset.NewTask;
import com.workflow.changeset.InstanceStartChange;
import com.workflow.changeset.CurrentNodeChange;
import com.workflow.changeset.SubProcessRelationChange;
import com.workflow.changeset.TransitionLogChange;
import com.workflow.common.Constants;
import com.workflow.common.enums.ActionType;
import com.workflow.definition.model.CompiledDefinition;
import com.workflow.definition.registry.ProcessDefinitionRegistry;
import com.workflow.definition.repository.ProcessDefinitionRepository;
import com.workflow.persistence.entity.ProcessDefinitionEntity;
import com.workflow.runtime.cache.PendingChangeStore;
import com.workflow.runtime.cache.ExecutionTokenCache;
import com.workflow.runtime.token.ExecutionTokenRepository;
import com.workflow.runtime.kernel.KernelCommandSubmitter;
import com.workflow.runtime.kernel.WorkflowKernel;
import com.workflow.runtime.kernel.KernelResult;
import com.workflow.runtime.token.StoredExecutionToken;
import com.workflow.runtime.model.ExecutionToken;
import com.workflow.runtime.model.ScopeType;
import com.workflow.runtime.node.NodeDefinitionProvider;
import com.workflow.runtime.node.NodeExecutionCommand;
import com.workflow.runtime.state.NodeState;
import com.workflow.wal.WalGroupCommitDispatcher;
import com.workflow.writebuffer.WriteBuffer;
import com.workflow.writebuffer.DurableCommitter;
import com.workflow.writebuffer.AsyncPipelineCommitter;
import com.workflow.writebuffer.MyBatisStorageSink;
import com.workflow.writebuffer.MySqlGroupCommitter;
import com.workflow.runtime.worker.SerialShardExecutor;
import com.workflow.tenant.TenantContext;
import com.workflow.runtime.metrics.EngineMetrics;
import com.workflow.identity.PermissionPolicy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.LongSupplier;
import java.util.concurrent.atomic.AtomicReference;

import com.workflow.resolver.CommandSubmitter;
import com.workflow.resolver.RouteIndex;
import com.workflow.instance.StartSubProcessRequest;
import com.workflow.resolver.RouteInfo;
import com.workflow.common.ShardHash;
import com.workflow.common.NodeIdCodec;
import com.workflow.runtime.cache.NodeStateContainerManager;
import com.workflow.runtime.subprocess.SubProcessCoordinator;
import com.workflow.persistence.mapper.SubProcessRelationMapper;
import com.workflow.runtime.ownership.LocalOwnedIdAllocator;
import com.workflow.runtime.cache.PendingTaskFeed;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.CompletionException;

import com.workflow.runtime.model.TokenState;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.ObjectMapper;


/**
 * 流程实例发起和查询服务。
 * <p>
 * 依赖说明：
 * - repository 读写实例元数据（实例、当前节点、流转记录）。
 * - executionTokenRepository 读写 Token 快照（同步写入，强一致查询用）。
 * - processDefinitionRegistry 从编译制品中解析起始节点 key。
 * - kernel 可选，发起后调度 start 节点自动流转到首个审批节点。
 * - walDispatcher 可选，发起时走 WAL 保证持久化。
 * - writeBuffer 可选，发起后变更集进入异步批量落库。
 * - pendingChangeStore 可选，发起后缓存 ChangeSet 供强一致查询叠加。
 * <p>
 * 发起流程的完整链路：
 * 1. 从注册中心解析 startNodeKey（调用方不需要知道）
 * 2. 创建绑定定义版本的 root ExecutionToken 位于 start 节点
 * 3. 调用 Kernel.schedule() 调度 start 节点
 * → StartNodeExecutor 查 JUMPED 转移 → MOVE 到首个审批节点
 * → Kernel 自动流转 Token 到首个审批节点
 * 4. 将实例、当前节点、流转记录和 Token 状态装入同一个启动 ChangeSet/WAL
 * 5. WAL 确认后即可返回；控制面业务表由 WriteBuffer 异步刷盘，跨节点查询存在短暂最终一致窗口
 * 5. WAL 确认后返回 ACK
 */
public class WorkflowInstanceService {
    private static final Logger log = LoggerFactory.getLogger(WorkflowInstanceService.class);
    private final WorkflowInstanceRepository repository;
    private final LongSupplier instanceIdGenerator;
    private final LongSupplier tokenIdGenerator;
    private final ProcessDefinitionRegistry processDefinitionRegistry;
    private final ExecutionTokenRepository executionTokenRepository;
    private final WorkflowKernel kernel;
    private final WalGroupCommitDispatcher walDispatcher;
    private final WriteBuffer writeBuffer;
    private final PendingChangeStore pendingChangeStore;
    private final SerialShardExecutor serialShardExecutor;
    private final PermissionPolicy permissionPolicy;
    private final ExecutionTokenCache executionTokenCache;
    /**
     * 命令提交器：ASYNC 模式 start 决策单元提交后触发异步续跑（下游激活与发起请求解耦）。
     */
    private CommandSubmitter commandSubmitter;
    private DurableCommitter durableCommitter;
    /**
     * 新实例没有既有实例内顺序依赖；生产强一致模式可让 HTTP 请求直接等待提交，释放分片 Worker。
     */
    private boolean bypassWorkerForMySqlStart;
    /**
     * ASYNC 新实例也没有历史命令顺序依赖；默认关闭，需通过同构压测验证后再启用。
     */
    private boolean bypassWorkerForAsyncStart;
    private NodeStateContainerManager nodeStateContainerManager;
    private RouteIndex routeIndex;
    private SubProcessCoordinator subProcessCoordinator;
    private SubProcessRelationMapper subProcessRelationMapper;
    private EngineMetrics metrics = new EngineMetrics();
    private IdempotencyStore idempotencyStore;
    /** 流程定义仓库（可选）：发起前校验启用状态，停用或已删除版本禁止创建新实例。 */
    private ProcessDefinitionRepository processDefinitionRepository;
    /** 表单提交协调器（可选）：绑定发起表单时执行校验、重算、暂存、标题渲染与变量裁剪投影。 */
    private volatile com.workflow.form.FormSubmissionCoordinator formSubmissionCoordinator;
    /** 业务幂等键本地热点缓存：同节点重复按相同 businessKey 发起时毫秒级返回已创建实例。 */
    private final Cache<String, WorkflowInstanceView> businessKeyInstanceCache = Caffeine.newBuilder()
            .maximumSize(100_000)
            .expireAfterWrite(Duration.ofMinutes(30))
            .build();
    /** 同进程单飞防穿透锁：并发相同 businessKey 到达时仅放行一个请求执行真实启动，其余等待复用其结果。 */
    private final ConcurrentHashMap<String, CompletableFuture<WorkflowInstanceView>> inFlightByBusinessKey =
            new ConcurrentHashMap<>();
    /** 跨节点 businessKey 处理中短锁 TTL：防止上游节点宕机后长时间锁死业务单。 */
    private static final Duration BUSINESS_KEY_PROCESSING_TTL = Duration.ofSeconds(30);
    /** 跨节点 businessKey 成功结果缓存 TTL：加速后续跨节点幂等重试直接命中。 */
    private static final Duration BUSINESS_KEY_SUCCEEDED_TTL = Duration.ofMinutes(30);
    /** 轨迹图只聚合最近 200 个实例，与控台实例列表口径一致并避免全历史扫描。 */
    private static final int TRAJECTORY_INSTANCE_LIMIT = 200;

    /**
     * 方法说明：注入仓库和 ID 生成器（基础构造函数，无 Kernel 和 WAL）。
     */
    public WorkflowInstanceService(
            WorkflowInstanceRepository repository,
            LongSupplier instanceIdGenerator,
            LongSupplier tokenIdGenerator) {
        this(repository, instanceIdGenerator, tokenIdGenerator, null, null, null, null, null, null);
    }

    /**
     * 方法说明：注入仓库、ID 生成器、注册中心和 Token 仓库。
     */
    public WorkflowInstanceService(
            WorkflowInstanceRepository repository,
            LongSupplier instanceIdGenerator,
            LongSupplier tokenIdGenerator,
            ProcessDefinitionRegistry processDefinitionRegistry,
            ExecutionTokenRepository executionTokenRepository) {
        this(repository, instanceIdGenerator, tokenIdGenerator,
                processDefinitionRegistry, executionTokenRepository, null, null, null, null);
    }

    /**
     * 方法说明：注入全部依赖，创建完整流程实例服务（含 Kernel 调度和 WAL 持久化）。
     */
    public WorkflowInstanceService(
            WorkflowInstanceRepository repository,
            LongSupplier instanceIdGenerator,
            LongSupplier tokenIdGenerator,
            ProcessDefinitionRegistry processDefinitionRegistry,
            ExecutionTokenRepository executionTokenRepository,
            WorkflowKernel kernel,
            WalGroupCommitDispatcher walDispatcher,
            PendingChangeStore pendingChangeStore) {
        this(repository, instanceIdGenerator, tokenIdGenerator,
                processDefinitionRegistry, executionTokenRepository,
                kernel, walDispatcher, null, pendingChangeStore);
    }

    /**
     * 方法说明：注入全部依赖，创建完整流程实例服务（含 Kernel 调度、WAL 持久化和 WriteBuffer 落库）。
     */
    public WorkflowInstanceService(
            WorkflowInstanceRepository repository,
            LongSupplier instanceIdGenerator,
            LongSupplier tokenIdGenerator,
            ProcessDefinitionRegistry processDefinitionRegistry,
            ExecutionTokenRepository executionTokenRepository,
            WorkflowKernel kernel,
            WalGroupCommitDispatcher walDispatcher,
            WriteBuffer writeBuffer,
            PendingChangeStore pendingChangeStore) {
        this(repository, instanceIdGenerator, tokenIdGenerator, processDefinitionRegistry,
                executionTokenRepository, kernel, walDispatcher, writeBuffer, pendingChangeStore, null, null);
    }

    /**
     * 方法说明：注入完整运行时依赖，并让实例启动与命令共用静态分片单写者。
     */
    public WorkflowInstanceService(
            WorkflowInstanceRepository repository,
            LongSupplier instanceIdGenerator,
            LongSupplier tokenIdGenerator,
            ProcessDefinitionRegistry processDefinitionRegistry,
            ExecutionTokenRepository executionTokenRepository,
            WorkflowKernel kernel,
            WalGroupCommitDispatcher walDispatcher,
            WriteBuffer writeBuffer,
            PendingChangeStore pendingChangeStore,
            SerialShardExecutor serialShardExecutor) {
        this(repository, instanceIdGenerator, tokenIdGenerator, processDefinitionRegistry,
                executionTokenRepository, kernel, walDispatcher, writeBuffer, pendingChangeStore,
                serialShardExecutor, null);
    }

    /**
     * 方法说明：注入完整运行时依赖和生产权限策略。
     */
    public WorkflowInstanceService(
            WorkflowInstanceRepository repository,
            LongSupplier instanceIdGenerator,
            LongSupplier tokenIdGenerator,
            ProcessDefinitionRegistry processDefinitionRegistry,
            ExecutionTokenRepository executionTokenRepository,
            WorkflowKernel kernel,
            WalGroupCommitDispatcher walDispatcher,
            WriteBuffer writeBuffer,
            PendingChangeStore pendingChangeStore,
            SerialShardExecutor serialShardExecutor,
            PermissionPolicy permissionPolicy) {
        this(repository, instanceIdGenerator, tokenIdGenerator, processDefinitionRegistry,
                executionTokenRepository, kernel, walDispatcher, writeBuffer, pendingChangeStore,
                serialShardExecutor, permissionPolicy, null);
    }

    /**
     * 方法说明：创建生产运行时实例服务。
     * <p>
     * 当 WAL、WriteBuffer 和待落库缓存同时存在时，Token 快照只进入 WAL 与 L1，
     * 由 StorageSink 异步批量落库；这样启动请求不再被单条 execution_token 写入阻塞。
     * 无缓存或无异步管线时仍保留同步落库，保证测试和简配环境的安全降级。
     */
    public WorkflowInstanceService(
            WorkflowInstanceRepository repository,
            LongSupplier instanceIdGenerator,
            LongSupplier tokenIdGenerator,
            ProcessDefinitionRegistry processDefinitionRegistry,
            ExecutionTokenRepository executionTokenRepository,
            WorkflowKernel kernel,
            WalGroupCommitDispatcher walDispatcher,
            WriteBuffer writeBuffer,
            PendingChangeStore pendingChangeStore,
            SerialShardExecutor serialShardExecutor,
            PermissionPolicy permissionPolicy,
            ExecutionTokenCache executionTokenCache) {
        if (repository == null) {
            throw new IllegalArgumentException("repository is required");
        }
        if (instanceIdGenerator == null) {
            throw new IllegalArgumentException("instanceIdGenerator is required");
        }
        if (tokenIdGenerator == null) {
            throw new IllegalArgumentException("tokenIdGenerator is required");
        }
        this.repository = repository;
        // 归属亲和 ID 分配：多节点部署时保证"创建节点 = 归属节点"——
        // 否则新实例的 WAL/数据可能落在非归属节点，节点永久宕机时已 ACK 数据无人可恢复；
        // 单节点或未注入 Worker（测试）时透传，零开销。
        this.instanceIdGenerator = new LocalOwnedIdAllocator(
                instanceIdGenerator, serialShardExecutor == null ? null : serialShardExecutor.ownership());
        this.tokenIdGenerator = tokenIdGenerator;
        this.processDefinitionRegistry = processDefinitionRegistry;
        this.executionTokenRepository = executionTokenRepository;
        this.kernel = kernel;
        this.walDispatcher = walDispatcher;
        this.writeBuffer = writeBuffer;
        this.pendingChangeStore = pendingChangeStore;
        this.serialShardExecutor = serialShardExecutor;
        this.permissionPolicy = permissionPolicy;
        this.executionTokenCache = executionTokenCache;
        if (this.writeBuffer != null) {
            this.writeBuffer.setBusinessKeyConflictListener(this::compensateBusinessKeyConflict);
        }
    }

    /**
     * 方法说明：绑定生产 MySQL Group Commit；绑定后启动请求等待完整事务提交。
     */
    public void setDurableCommitter(DurableCommitter durableCommitter) {
        this.durableCommitter = durableCommitter;
    }

    /**
     * 方法说明：显式开启新实例 MySQL 强一致提交绕过 Worker，默认关闭以兼容旧嵌入式调用方。
     */
    public void setBypassWorkerForMySqlStart(boolean bypassWorkerForMySqlStart) {
        this.bypassWorkerForMySqlStart = bypassWorkerForMySqlStart;
    }

    /**
     * 方法说明：显式开启 ASYNC 新实例启动绕过 Worker，关闭时保持兼容的串行入口。
     */
    public void setBypassWorkerForAsyncStart(boolean bypassWorkerForAsyncStart) {
        this.bypassWorkerForAsyncStart = bypassWorkerForAsyncStart;
    }

    /**
     * 方法说明：仅当配置未启用安全绕过时才占用分片 Worker；实例启动 ID 尚未对外可见，保持顺序语义。
     */
    boolean shouldUseShardWorkerForStart() {
        if (serialShardExecutor == null) {
            return false;
        }
        // 多节点部署（nodeCount>1）：start 必须走归属 Worker——bypass 会让跨分片实例的
        // 启动 ChangeSet 写进非归属节点的本地 WAL，该节点永久宕机时已 ACK 数据无人可恢复；
        // 单节点部署才允许 bypass（省一次线程切换的性能优化）。
        if (serialShardExecutor.ownership().nodeCount() > 1) {
            return true;
        }
        return !(bypassWorkerForMySqlStart && durableCommitter instanceof MySqlGroupCommitter)
                && !(bypassWorkerForAsyncStart && durableCommitter instanceof AsyncPipelineCommitter);
    }

    /**
     * 方法说明：绑定节点状态 Holder 管理器；绑定后启动命令把调度链节点状态发布进 Holder。
     */
    public void setNodeStateContainerManager(
            NodeStateContainerManager nodeStateContainerManager) {
        this.nodeStateContainerManager = nodeStateContainerManager;
    }

    /**
     * 方法说明：绑定子流程协调器；子流程实例启动、完成事件与父流程恢复共用。
     */
    public void setSubProcessCoordinator(SubProcessCoordinator subProcessCoordinator) {
        this.subProcessCoordinator = subProcessCoordinator;
    }

    /**
     * 方法说明：绑定命令提交器；绑定后 ASYNC 定义发起时决策单元提交即触发异步续跑。
     */
    public void setCommandSubmitter(CommandSubmitter submitter) {
        this.commandSubmitter = submitter;
    }

    /**
     * 方法说明：绑定跨节点幂等存储；用于按客户端 businessKey 发起流程时的跨节点分布式防重。
     */
    public void setIdempotencyStore(IdempotencyStore idempotencyStore) {
        this.idempotencyStore = idempotencyStore;
    }

    /**
     * 方法说明：绑定流程定义仓库，供发起实例前校验定义启用状态。
     */
    public void setProcessDefinitionRepository(ProcessDefinitionRepository processDefinitionRepository) {
        this.processDefinitionRepository = processDefinitionRepository;
    }

    /** 方法说明：注入表单提交协调器（可选），启用发起表单校验与变量投影。 */
    public void setFormSubmissionCoordinator(com.workflow.form.FormSubmissionCoordinator coordinator) {
        this.formSubmissionCoordinator = coordinator;
    }

    /**
     * 方法说明：绑定父子流程关系 Mapper，供运行控台父子关联查询。
     */
    public void setSubProcessRelationMapper(SubProcessRelationMapper mapper) {
        this.subProcessRelationMapper = mapper;
    }

    /**
     * 方法说明：绑定 Redis 任务路由索引；绑定后启动激活的任务立即写入路由。
     */
    public void setRouteIndex(RouteIndex routeIndex) {
        this.routeIndex = routeIndex;
    }

    private PendingTaskFeed pendingTaskFeed;

    /**
     * 方法说明：注入内存待办任务源（启动激活的任务同步登记）。
     */
    public void setPendingTaskFeed(PendingTaskFeed pendingTaskFeed) {
        this.pendingTaskFeed = pendingTaskFeed;
    }

    /**
     * 方法说明：绑定统一请求阶段指标；旧构造函数继续使用本地指标保证兼容。
     */
    public void setEngineMetrics(EngineMetrics metrics) {
        this.metrics = metrics == null ? new EngineMetrics() : metrics;
    }

    /**
     * 发起流程实例。
     * <p>
     * 调用方只需提供流程定义 ID、版本、发起人和变量。
     * 开始节点由引擎从 CompiledDefinition 自动解析，调用方不需要知道。
     * <p>
     * 流程：
     * 1. 从注册中心解析 startNodeKey
     * 2. 创建 root Token 位于 start 节点
     * 3. 调用 Kernel.schedule() 调度 start 节点 → 自动流转到首个审批节点
     * 4. 将实例元数据、当前节点、流转记录和 Token 状态装入同一个启动 ChangeSet
     * 5. ChangeSet 写入 WAL 后返回 ACK；业务控制面表由 WriteBuffer 异步刷盘
     */
    public WorkflowInstanceView start(StartWorkflowRequest request) {
        if (permissionPolicy != null && !permissionPolicy.canExecute(request.startedBy(), ActionType.AUTO_ACTIVATE)) {
            throw new SecurityException("操作人未被授权发起流程");
        }
        if (request.businessKey() != null) {
            return startIdempotentlyByBusinessKey(request);
        }
        return startNewInstance(request);
    }

    /**
     * 按 businessKey 幂等发起：同一个业务单只创建一个流程实例。
     * <p>
     * 四道防线从快到慢：
     * 1. 本机热点缓存 + 未刷盘 WAL（Caffeine -> PendingChangeStore），命中直接返回；
     * 2. 本机 single-flight，并发同 key 只放行一个线程，其余等它的结果；
     * 3. 跨节点幂等存储，用 PROCESSING 抢占、SUCCEEDED 复用已有结果；
     * 4. 数据库 business_key 唯一键，冲突后回查已创建实例。
     * Redis 不可用时按高可用策略 fail-open 放行，由 1/2/4 继续兜底。
     */
    private WorkflowInstanceView startIdempotentlyByBusinessKey(StartWorkflowRequest request) {
        String businessKey = request.businessKey();
        // 锁前只查纯内存（Caffeine + PendingChangeStore），避免全新单在并发锁外先打一次无效 DB SELECT
        WorkflowInstanceView memoryHit = findInMemoryByBusinessKey(businessKey);
        if (memoryHit != null) {
            return memoryHit;
        }

        // 本机 single-flight：同一 key 只让一个线程真正执行启动，其余线程等它的结果。
        CompletableFuture<WorkflowInstanceView> myFlight = new CompletableFuture<>();
        CompletableFuture<WorkflowInstanceView> existingFlight =
                inFlightByBusinessKey.putIfAbsent(businessKey, myFlight);
        if (existingFlight != null) {
            // 已有请求在跑：使用 copy() 派生独立超时视图，防止单个等待者超时毒化共享 myFlight 拖垮其余等待者。
            try {
                return existingFlight.copy().orTimeout(Constants.COMMAND_WAIT_TIMEOUT_MS, TimeUnit.MILLISECONDS).join();
            } catch (CompletionException error) {
                // 拆掉 CompletionException 包装，把里面的业务异常原样抛给调用方。
                Throwable cause = error.getCause() == null ? error : error.getCause();
                if (cause instanceof RuntimeException runtimeException) {
                    throw runtimeException;
                }
                throw error;
            }
        }

        // 跨节点幂等键：加前缀，避免和普通命令的幂等键混在一起。
        String storeKey = "biz-start:" + businessKey;
        boolean acquiredStoreLock = false;
        try {
            // 拿到本机执行权后再查一次完整链路：抢锁期间可能已有其他请求完成启动，
            // 命中内存或 DB 就不再创建；全新单的正常路径只查这一次库。
            WorkflowInstanceView existing = findExistingByBusinessKey(businessKey);
            if (existing != null) {
                myFlight.complete(existing);
                return existing;
            }

            if (idempotencyStore != null) {
                try {
                    // 原子操作：记录不存在就登记 PROCESSING（本节点抢到锁）；
                    // 已存在则把原记录返回，由下面按状态决定复用还是等待。
                    Optional<IdempotencyRecord> existingRecord =
                            idempotencyStore.getOrCreateProcessing(storeKey, businessKey, BUSINESS_KEY_PROCESSING_TTL);
                    if (existingRecord.isPresent()) {
                        IdempotencyRecord record = existingRecord.get();
                        if (record.status() == IdempotencyStatus.SUCCEEDED) {
                            // 之前已经成功启动过：直接复用固化结果；
                            // 结果解析失败时 extractInstanceView 会回查内存/DB，仍查不到才继续走新启动。
                            WorkflowInstanceView view = extractInstanceView(record, businessKey);
                            if (view != null) {
                                businessKeyInstanceCache.put(businessKey, view);
                                myFlight.complete(view);
                                return view;
                            }
                        } else if (record.status() == IdempotencyStatus.PROCESSING) {
                            // 另一个节点正在启动：先确认它是不是已经提交、只是锁还没改成 SUCCEEDED；
                            // 确实没有就让调用方稍后重试，避免两个节点同时创建。
                            WorkflowInstanceView committedView = findExistingByBusinessKey(businessKey);
                            if (committedView != null) {
                                myFlight.complete(committedView);
                                return committedView;
                            }
                            throw new SystemBusyException(
                                    "workflow start with businessKey=" + businessKey + " is in progress");
                        }
                    } else {
                        // 本节点抢到了跨节点锁，后续成功后要负责把记录改成 SUCCEEDED。
                        acquiredStoreLock = true;
                    }
                } catch (SystemBusyException busy) {
                    // “别人正在处理”是明确结果，不能按存储故障 fail-open，否则会重复创建。
                    throw busy;
                } catch (RuntimeException storeError) {
                    // 高可用优先（fail-open）：Redis 异常时降级放行，由本机 PendingChangeStore 与数据库唯一键兜底
                    log.warn("跨节点 businessKey 幂等存储访问异常，fail-open 降级为本地内存与 DB 唯一键兜底 businessKey={} error={}",
                            businessKey, storeError.getMessage());
                }
            }

            // 真正创建实例；成功后先写本机缓存，让同节点后续重试立即命中。
            WorkflowInstanceView started = startNewInstance(request);
            businessKeyInstanceCache.put(businessKey, started);
            if (acquiredStoreLock) {
                // 只有抢到跨节点锁的节点才回写 SUCCEEDED，避免覆盖别的节点的处理中状态。
                markBusinessKeySucceededSafely(storeKey, businessKey, started);
            }
            myFlight.complete(started);
            return started;
        } catch (RuntimeException error) {
            // 同步落库路径撞上 business_key 唯一键：说明别的节点已经创建成功，
            // 回查出来按幂等命中返回，而不是把冲突抛给调用方。
            if (isBusinessKeyConflict(error)) {
                WorkflowInstanceView existingView = findExistingByBusinessKey(businessKey);
                if (existingView != null) {
                    businessKeyInstanceCache.put(businessKey, existingView);
                    if (acquiredStoreLock) {
                        markBusinessKeySucceededSafely(storeKey, businessKey, existingView);
                    }
                    myFlight.complete(existingView);
                    return existingView;
                }
            }
            // 真正失败：释放 PROCESSING 锁，允许调用方立即重试，不用等 30 秒 TTL 自然过期。
            if (acquiredStoreLock) {
                deleteBusinessKeyLockSafely(storeKey, businessKey);
            }
            myFlight.completeExceptionally(error);
            throw error;
        } finally {
            // 只移除自己的 flight；如果已被后续请求替换，不能误删别人的。
            inFlightByBusinessKey.remove(businessKey, myFlight);
        }
    }

    /** 纯内存命中查询：Caffeine 热点缓存 -> PendingChangeStore（已入 WAL 未刷 DB）。 */
    private WorkflowInstanceView findInMemoryByBusinessKey(String businessKey) {
        WorkflowInstanceView cached = businessKeyInstanceCache.getIfPresent(businessKey);
        if (cached != null) {
            return cached;
        }
        if (pendingChangeStore != null) {
            Optional<InstanceStartChange> pending = pendingChangeStore.findStartByBusinessKey(businessKey);
            if (pending.isPresent()) {
                WorkflowInstanceView view = toInstanceView(pending.get());
                businessKeyInstanceCache.put(businessKey, view);
                return view;
            }
        }
        return null;
    }

    /** 完整三层查询：纯内存（Caffeine -> PendingChangeStore）-> 数据库（最多 1 次 SELECT）。 */
    private WorkflowInstanceView findExistingByBusinessKey(String businessKey) {
        WorkflowInstanceView memoryHit = findInMemoryByBusinessKey(businessKey);
        if (memoryHit != null) {
            return memoryHit;
        }
        Optional<WorkflowInstanceView> fromDb = repository.findByBusinessKey(businessKey);
        if (fromDb.isPresent()) {
            WorkflowInstanceView view = fromDb.get();
            businessKeyInstanceCache.put(businessKey, view);
            return view;
        }
        return null;
    }

    /** 方法说明：从幂等成功记录中还原实例视图，失败时回退按 businessKey 查询最新实例。 */
    private WorkflowInstanceView extractInstanceView(IdempotencyRecord record, String businessKey) {
        if (record.response() != null && record.response().data() != null) {
            Object raw = record.response().data();
            if (raw instanceof WorkflowInstanceView view) {
                return view;
            }
            try {
                return WRITEBACK_MAPPER.convertValue(raw, WorkflowInstanceView.class);
            } catch (IllegalArgumentException ignored) {
                // 反序列化失败时回退查询未刷盘内存与 DB
            }
        }
        return findExistingByBusinessKey(businessKey);
    }

    /** 方法说明：尽力固化 businessKey 幂等成功结果，写入异常仅记录告警不阻塞主流程。 */
    private void markBusinessKeySucceededSafely(String storeKey, String businessKey, WorkflowInstanceView view) {
        if (idempotencyStore == null) {
            return;
        }
        try {
            idempotencyStore.markSucceeded(storeKey, businessKey, ApiResponse.ok(view), BUSINESS_KEY_SUCCEEDED_TTL);
        } catch (RuntimeException markError) {
            log.warn("跨节点 businessKey 幂等结果固化失败（已持久化，忽略缓存写入异常） businessKey={} instanceId={}",
                    businessKey, view.instanceId(), markError);
        }
    }

    /** 方法说明：尽力释放 businessKey 幂等锁，删除异常仅记录告警。 */
    private void deleteBusinessKeyLockSafely(String storeKey, String businessKey) {
        if (idempotencyStore == null) {
            return;
        }
        try {
            idempotencyStore.delete(storeKey);
        } catch (RuntimeException deleteError) {
            log.warn("释放失败 businessKey 幂等锁异常 businessKey={}", businessKey, deleteError);
        }
    }

    /** 方法说明：沿异常原因链判断是否由存储乐观冲突/唯一键冲突引起。 */
    private static boolean isBusinessKeyConflict(Throwable error) {
        for (Throwable current = error; current != null; current = current.getCause()) {
            if (current instanceof MyBatisStorageSink.OptimisticConflictException) {
                return true;
            }
        }
        return false;
    }

    /**
     * 方法说明：异步刷盘阶段检测到跨节点 businessKey 唯一键冲突时的补偿清理：
     * 标记实例墓碑拦截后续 ChangeSet、摘除全部任务/Token/路由索引/待办流与 NodeState 容器，
     * 并回查 DB 胜出实例（ownerInstanceId）纠正本地 businessKey 映射与幂等记录。
     */
    public void compensateBusinessKeyConflict(
            ChangeSet rejectedChangeSet,
            MyBatisStorageSink.BusinessKeyConflictException conflict) {
        if (conflict == null) {
            return;
        }
        String businessKey = conflict.businessKey();
        Long rejectedId = conflict.rejectedInstanceId() != null
                ? conflict.rejectedInstanceId()
                : (rejectedChangeSet == null ? null : rejectedChangeSet.getInstanceId());
        int purgedTasks = 0;
        int purgedTokens = 0;
        if (rejectedId != null) {
            // 标记墓碑并汇总待清理任务/Token，随后逐层清理缓存、路由、待办流与状态容器
            if (writeBuffer != null && !writeBuffer.isTombstoned(rejectedId)) {
                writeBuffer.markTombstoned(
                        rejectedId, businessKey, conflict.ownerInstanceId(), conflict.getMessage());
            }
            Set<Long> taskIdsToClean = new HashSet<>();
            Set<Long> tokenIdsToClean = new HashSet<>();
            tokenIdsToClean.add(rejectedId);
            if (rejectedChangeSet != null) {
                rejectedChangeSet.getNewTasks().forEach(task -> taskIdsToClean.add(task.id()));
                rejectedChangeSet.getTokenSnapshots().forEach(token -> tokenIdsToClean.add(token.tokenId()));
            }
            if (pendingChangeStore != null) {
                for (ChangeSet pending : pendingChangeStore.getAll(rejectedId)) {
                    pending.getNewTasks().forEach(task -> taskIdsToClean.add(task.id()));
                    pending.getTokenSnapshots().forEach(token -> tokenIdsToClean.add(token.tokenId()));
                }
                pendingChangeStore.evict(rejectedId);
            }
            if (pendingTaskFeed != null) {
                taskIdsToClean.addAll(pendingTaskFeed.removeByInstanceId(rejectedId));
                taskIdsToClean.forEach(pendingTaskFeed::complete);
            }
            if (executionTokenRepository != null) {
                try {
                    executionTokenRepository.findByInstanceId(rejectedId)
                            .forEach(stored -> tokenIdsToClean.add(stored.token().tokenId()));
                } catch (RuntimeException ignored) {
                    // 冲突实例尚未落库或持久化暂不可用时，仍继续清理已收集的全部内存缓存
                }
            }
            if (nodeStateContainerManager != null) {
                nodeStateContainerManager.evict(rejectedId);
            }
            if (executionTokenCache != null) {
                tokenIdsToClean.forEach(executionTokenCache::remove);
            }
            if (routeIndex != null) {
                routeIndex.clearInstanceRoutes(rejectedId);
                taskIdsToClean.forEach(routeIndex::removeTaskRoute);
            }
            purgedTasks = taskIdsToClean.size();
            purgedTokens = tokenIdsToClean.size();
        }
        // 修正本机 businessKey 映射：回查 DB 胜出实例并固化幂等成功结果，否则释放幂等锁
        if (businessKey != null && !businessKey.isBlank()) {
            businessKeyInstanceCache.invalidate(businessKey);
            Optional<WorkflowInstanceView> winner = repository.findByBusinessKey(businessKey);
            if (winner.isPresent()) {
                businessKeyInstanceCache.put(businessKey, winner.get());
                markBusinessKeySucceededSafely("biz-start:" + businessKey, businessKey, winner.get());
            } else {
                deleteBusinessKeyLockSafely("biz-start:" + businessKey, businessKey);
            }
        }
        log.warn("已完成异步 businessKey 冲突幻影实例全链路隔离清理 businessKey={} ownerInstanceId={} "
                        + "rejectedInstanceId={} purgedTasks={} purgedTokens={}",
                businessKey, conflict.ownerInstanceId(), rejectedId, purgedTasks, purgedTokens);
    }

    /** 方法说明：将未刷盘启动变更转换为实例视图。 */
    private static WorkflowInstanceView toInstanceView(InstanceStartChange start) {
        return new WorkflowInstanceView(
                start.instanceId(), start.processDefId(), start.definitionVersion(),
                start.rootTokenId(), start.status(), start.startedBy(), start.variables(),
                start.startedAt(), null, start.parentProcessInstanceId(),
                start.parentActivityId(), start.subProcessDepth(), start.businessKey());
    }

    /** 方法说明：启动新实例，需要时提交到实例分片 Worker 串行执行，否则在当前线程直接启动。 */
    private WorkflowInstanceView startNewInstance(StartWorkflowRequest request) {
        long instanceId = instanceIdGenerator.getAsLong();
        if (shouldUseShardWorkerForStart()) {
            AtomicReference<WorkflowInstanceView> result = new AtomicReference<>();
            Command command = new Command();
            command.setInstanceId(instanceId);
            command.setCommandId("start-" + instanceId);
            // 跨分片线程传递租户上下文，保证启动时节点激活能按请求租户读取委托规则
            String callerTenant = com.workflow.tenant.TenantContext.currentOrLegacy();
            try {
                serialShardExecutor.submit(command, () -> {
                    try (com.workflow.tenant.TenantContext.Scope ignored =
                                 com.workflow.tenant.TenantContext.open(callerTenant)) {
                        result.set(startDirect(request, instanceId, null));
                        return true;
                    }
                }).orTimeout(Constants.COMMAND_WAIT_TIMEOUT_MS,
                        TimeUnit.MILLISECONDS).join();
            } catch (CompletionException error) {
                Throwable cause = error.getCause() == null ? error : error.getCause();
                if (cause instanceof RuntimeException runtimeException) {
                    throw runtimeException;
                }
                throw error;
            }
            return result.get();
        }
        return startDirect(request, instanceId, null);
    }

    /**
     * 方法说明：启动子流程实例（内部路径）：子流程是全新实例、无历史命令顺序依赖，
     * 直接在当前线程执行启动闭环，不占用子流程分片 Worker（避免父 Worker 等待同分片死锁）。
     * 实例 ID 由协调器预生成，父链路与嵌套深度随启动 ChangeSet 原子落库。
     */
    public WorkflowInstanceView startSubProcessInstance(StartSubProcessRequest request) {
        if (permissionPolicy != null && !permissionPolicy.canExecute(0L, ActionType.AUTO_ACTIVATE)) {
            throw new SecurityException("系统操作未被授权发起子流程");
        }
        StartWorkflowRequest startRequest = new StartWorkflowRequest(
                request.processDefId(), request.definitionVersion(), request.startedBy(), request.variables());
        return startDirect(startRequest, request.instanceId(), request);
    }

    /**
     * 方法说明：执行流程实例启动的核心闭环（可在分片单写者线程或直连线程中运行）。
     * <p>
     * 【给开发者的核心设计导读】
     * 为什么启动一个流程不像传统 CRUD 那样直接调几个 Mapper insert 数据库？
     * 因为高并发下每个请求如果同步执行 7~8 条随机 SQL，数据库连接池和行锁会立刻成为瓶颈。
     * 因此本方法采用「纯内存推演 -> 单次 WAL 顺序写确认 -> 异步批量落库 + 内存缓存兜底」架构，共分 6 步：
     * <p>
     * 阶段 1 [查图纸] {@link #resolveCompiledDefinition}：从注册中心取出编译好的不可变流程定义图纸，定位起点 startNodeKey；
     * 阶段 2 [推光标] {@link #runInitialKernelSchedule}：创建根光标 (Root Token)，让内核在内存中自动从起点推到首个需要停顿的节点（如第一个审批节点）；
     * 阶段 3 [装信封] {@link #buildStartupPlan}：把内核产出的业务变更（待办任务/变量）与实例控制面数据（实例主表/当前节点/流转日志/启动事件）全部装入同一个 {@link ChangeSet} 原子信封；
     * 阶段 4 [记账本] {@link #commitToDurableLog}：将 ChangeSet 刷入 WAL（或组提交管线）拿到 LSN 账单号——这是唯一向客户端承诺“数据绝不丢失”的 ACK 边界；父状态落盘后再安全拉起子流程；
     * 阶段 5 [防双写] {@link #persistFallbackIfNoAsyncPipeline}：生产环境下控制面数据由 WriteBuffer 异步批量写库；仅在未配置 WAL/WriteBuffer 的轻量单测环境下才同步直写 Repository；
     * 阶段 6 [刷缓存] {@link #publishToRuntimeCaches}：因为 MySQL 是异步落库的，为了保证“刚启动立刻查详情/立刻点审批”能读到最新状态（读己之写），将节点状态、路由索引、Token 和未刷盘变更同步刷入本机内存。
     */
    private WorkflowInstanceView startDirect(StartWorkflowRequest request, long instanceId,
                                             StartSubProcessRequest subProcess) {
        final long requestStartedNanos = System.nanoTime();
        final LocalDateTime now = LocalDateTime.now();

        // 启动前校验流程定义启用状态：停用/已删除版本只能查看历史，不能创建新实例
        ensureDefinitionEnabled(request.processDefId(), request.definitionVersion());

        // ==================== 阶段 1：查图纸（解析不可变流程定义） ====================
        CompiledDefinition compiled = resolveCompiledDefinition(request);
        String startNodeKey = compiled.startNodeKey();
        // B4: 若流程绑定发起表单，先校验/重算/暂存 form_data 修订并渲染摘要标题与投影变量
        com.workflow.form.FormSubmissionCoordinator.StagedSubmission stagedForm = null;
        String summaryTitle = null;
        Map<String, Object> effectiveVars = request.variables();
        List<String> formIgnoredKeys = List.of();
        if (formSubmissionCoordinator != null && compiled.formBinding().isBound()) {
            stagedForm = formSubmissionCoordinator.prepareStartSubmission(
                    TenantContext.currentOrLegacy(), instanceId, compiled,
                    request.formData(), request.variables(), request.startedBy());
            if (stagedForm != null) {
                summaryTitle = stagedForm.summaryTitle();
                effectiveVars = stagedForm.projectedVariables();
                formIgnoredKeys = stagedForm.ignoredVariableKeys();
            }
        }
        // B2 统一边界 1：按 variableMode 过滤启动变量（USED_ONLY 裁剪未引用字段并返回 ignoredVariableKeys）
        var varFilter = com.workflow.runtime.variable.VariableScopeFilter.filter(
                compiled, effectiveVars, "start:" + request.processDefId());
        java.util.Set<String> mergedIgnored = new java.util.LinkedHashSet<>(formIgnoredKeys);
        mergedIgnored.addAll(varFilter.ignoredKeys());
        StartWorkflowRequest effectiveRequest = varFilter.ignoredKeys().isEmpty()
                && varFilter.kept().equals(request.variables())
                ? request
                : new StartWorkflowRequest(request.processDefId(), request.definitionVersion(),
                        request.startedBy(), varFilter.kept(), request.businessKey(), request.formData());
        log.info("发起流程实例 instanceId={} processDefId={} startNodeKey={}",
                instanceId, request.processDefId(), startNodeKey);

        // ==================== 阶段 2：推光标（创建根 Token 并执行内核首轮自动流转） ====================
        long rootTokenId = tokenIdGenerator.getAsLong();
        ExecutionToken rootToken = ExecutionToken.root(
                rootTokenId, startNodeKey, request.processDefId(), request.definitionVersion());
        KernelResult kernelResult = runInitialKernelSchedule(instanceId, rootToken, effectiveRequest, compiled);

        // ==================== 阶段 3：装信封（汇总控制面变更、启动事件与子流程准备） ====================
        StartupPlan plan = buildStartupPlan(
                instanceId, rootToken, effectiveRequest, subProcess, compiled, kernelResult, now,
                summaryTitle, stagedForm);

        // ==================== 阶段 4：记账本（WAL/持久化确认 + 安全拉起子流程） ====================
        final long beforeWalNanos = System.nanoTime();
        long lsn = commitToDurableLog(plan.changeSet(), instanceId);
        final long durableAckNanos = System.nanoTime();
        // 注意顺序：必须等父流程的 WAITING 挂起状态在 WAL 落盘后，才能真正拉起子流程实例，避免崩溃产生孤儿实例
        runNonFatalPostWal("launchPendingSubProcesses", instanceId,
                () -> launchPendingSubProcesses(plan.pendingSubProcesses()));

        // ==================== 阶段 5：防双写（生产走异步批量刷盘，轻量单测走同步直写兜底） ====================
        boolean controlPlaneDeferred = isControlPlaneHandledAsync(plan.changeSet());
        if (!controlPlaneDeferred) {
            persistFallbackIfNoAsyncPipeline(plan, startNodeKey, lsn, now);
        }

        // ==================== 阶段 6：刷缓存（发布内存运行态，保障读己之写与后续审批零查库） ====================
        publishToRuntimeCaches(instanceId, lsn, compiled, plan, controlPlaneDeferred);

        // 记录各阶段耗时指标，并在 ASYNC 模式下触发后续节点的后台异步推进（均隔离异常，防止已持久化请求反手报 500）
        runNonFatalPostWal("recordStartMetrics", instanceId,
                () -> recordStartMetrics(instanceId, plan.changeSet(), requestStartedNanos, beforeWalNanos, durableAckNanos));
        log.debug("流程实例发起完成 instanceId={} rootTokenId={} startNode={} -> currentNode={} lsn={}",
                instanceId, rootTokenId, startNodeKey, plan.currentToken().currentNodeKey(), lsn);
        runNonFatalPostWal("triggerAsyncContinuation", instanceId,
                () -> triggerAsyncContinuationIfPresent(instanceId, plan.changeSet()));

        return mergedIgnored.isEmpty()
                ? plan.instanceView()
                : plan.instanceView().withIgnoredVariableKeys(List.copyOf(mergedIgnored));
    }

    /**
     * 方法说明：校验目标流程定义版本处于启用状态；仅 status=1 允许发起新实例。
     * <p>未注入定义仓库或仓库中无该行时交由后续编译制品解析统一处理，兼容轻量单测。</p>
     */
    private void ensureDefinitionEnabled(Long processDefId, int definitionVersion) {
        ProcessDefinitionRepository definitionRepository = this.processDefinitionRepository;
        if (definitionRepository == null || processDefId == null) {
            return;
        }
        ProcessDefinitionEntity entity = definitionRepository.findById(processDefId)
                .filter(found -> found.getVersion() == definitionVersion)
                .orElse(null);
        if (entity == null || entity.getStatus() == 1) {
            return;
        }
        String reason = entity.getStatus() == 2 ? "已删除" : "已停用";
        throw new ProcessDefinitionDisabledException(
                "流程定义" + reason + "，不能发起流程：" + entity.getName() + " v" + entity.getVersion());
    }

    /**
     * 阶段 1：从定义注册中心解析本次启动使用的编译蓝图 {@link CompiledDefinition}。
     * <p>
     * 为什么只查一次？
     * 以前 startNodeKey、CompiledDefinition、NodeDefinitionProvider 分三次调注册中心，既浪费缓存查询，
     * 又可能在并发发布新版本时读到不同数据。现在入口一次取出，后续阶段全部复用同一份不可变快照。
     */
    private CompiledDefinition resolveCompiledDefinition(StartWorkflowRequest request) {
        if (processDefinitionRegistry == null) {
            throw new IllegalArgumentException("ProcessDefinitionRegistry is required to resolve startNodeKey");
        }
        CompiledDefinition compiled;
        try {
            // 优先命中本地 Caffeine 缓存，未命中时由 Registry 自动回源数据库加载并编译
            compiled = processDefinitionRegistry.find(request.processDefId(), request.definitionVersion())
                    .orElseThrow(() -> new IllegalArgumentException(
                            "No compiled definition found for processDefId=" + request.processDefId()
                                    + ", version=" + request.definitionVersion()));
        } catch (IllegalArgumentException missingDefinition) {
            // 定义不存在属于调用方传参错误，转换为 404 (WF-1404)，不能当成 500 内部异常报警
            throw new WorkflowInstanceNotFoundException(request.processDefId());
        }

        // 校验流程图必须有合法的起点 key
        String startNodeKey = compiled.startNodeKey();
        if (startNodeKey == null || startNodeKey.isBlank()) {
            throw new WorkflowInstanceNotFoundException(request.processDefId());
        }
        return compiled;
    }

    /**
     * 阶段 2：将根光标放在 start 节点上，交由 Kernel 在内存中自动往前推进。
     * <p>
     * 内核干了什么？
     * 1. 执行 start 节点，拿到 MOVE 信号走向下一个节点（比如经过排他网关、并行网关，最后停在首个审批节点）；
     * 2. 激活首个审批节点并在内存中生成待办任务（NewTask），此时审批节点返回 NONE 信号，内核停止推进；
     * 3. 把这一路产生的所有变更（任务、变量、节点状态）和最终停下的 Token 快照打包成 {@link KernelResult} 返回。
     * （注：整个过程纯内存计算，零数据库 I/O）。
     */
    private KernelResult runInitialKernelSchedule(long instanceId, ExecutionToken rootToken,
                                                  StartWorkflowRequest request, CompiledDefinition compiled) {
        // 兼容轻量级单元测试：如果未注入 Kernel，则不执行图流转，仅停留在根 Token
        if (kernel == null) {
            return null;
        }

        String startNodeKey = compiled.startNodeKey();
        // 构造节点定义查询器：直接从当前已锁定的 compiled 快照里按 nodeKey 取节点配置
        NodeDefinitionProvider nodeDefinitionProvider = nodeDefKey -> compiled.graph().node(nodeDefKey)
                .orElseThrow(() -> new IllegalArgumentException("Node definition not found: " + nodeDefKey));

        // 构造 start 节点的初始空白状态，连同根 Token、启动变量一起装入内核调度命令
        NodeState startNodeState = NodeState.freshInit(instanceId, rootToken.tokenId(), startNodeKey, 1);
        NodeExecutionCommand startCommand = new NodeExecutionCommand(
                rootToken, startNodeState, List.of(), request.variables(), compiled, nodeDefinitionProvider);

        // 启动内核调度：
        // - SYNC 模式：沿着 MOVE 信号一路跑到底，直到遇见人工审批节点或等待点才停下；
        // - ASYNC 模式：只跑完 start 节点决策，把下一步写成 ActivationIntent（激活意图），交由后台线程异步续跑。
        KernelResult kernelResult = kernel.schedule(startCommand, compiled.transitionMode());

        // 将本轮调度后的所有 Token 快照存入 ChangeSet，供 WAL 落盘以及崩溃恢复时原样重建 Token 树：
        // 1) 主线当前 Token；2) 若发生网关 Fork 或子流程，记录父 Token；3) 并行网关派生的所有子分支 Token。
        ChangeSet startupChangeSet = kernelResult.changeSet();
        startupChangeSet.setInstanceId(instanceId);
        startupChangeSet.addTokenSnapshot(kernelResult.token());
        if (kernelResult.parentToken() != null) {
            startupChangeSet.addTokenSnapshot(kernelResult.parentToken());
        }
        kernelResult.forkedTokens().forEach(startupChangeSet::addTokenSnapshot);

        log.debug("流程实例 Kernel 调度完成 instanceId={} startNode={} -> currentNode={}",
                instanceId, startNodeKey, kernelResult.token().currentNodeKey());
        return kernelResult;
    }

    /**
     * 阶段 3：装配启动计划 {@link StartupPlan}（将业务变更与实例控制面变更装进同一个原子信封）。
     * <p>
     * 为什么要合成同一个 ChangeSet？
     * 因为启动一个流程不仅有阶段 2 产生的“待办任务”，还要写“流程实例主表 (process_instance)”、
     * “当前活动节点表 (current_nodes)”、“节点流转日志表 (node_transition_log)”和“启动领域事件 (event_outbox)”。
     * 把它们塞进同一个 ChangeSet，才能在阶段 4 用一次 WAL 追加保证原子性（要么全成功，要么全失败）。
     */
    private StartupPlan buildStartupPlan(long instanceId, ExecutionToken rootToken,
                                         StartWorkflowRequest request, StartSubProcessRequest subProcess,
                                         CompiledDefinition compiled, KernelResult kernelResult,
                                         LocalDateTime now,
                                         String summaryTitle,
                                         com.workflow.form.FormSubmissionCoordinator.StagedSubmission stagedForm) {
        long rootTokenId = rootToken.tokenId();
        // 如果有 Kernel 调度结果，取推进后的最新 Token 和 ChangeSet；否则（无 Kernel 测试）退回根 Token
        ExecutionToken currentToken = (kernelResult != null) ? kernelResult.token() : rootToken;
        ChangeSet startupChangeSet = (kernelResult != null) ? kernelResult.changeSet() : null;

        // 提取父子流程关联信息（普通根流程启动时 subProcess 为 null，深度为 0）
        Long parentInstanceId = (subProcess == null) ? null : subProcess.parentInstanceId();
        Long parentActivityId = (subProcess == null) ? null : subProcess.parentActivityId();
        int subProcessDepth = (subProcess == null) ? 0 : subProcess.subProcessDepth();

        // 1. 构造返回给调用方的实例视图 DTO
        WorkflowInstanceView instanceView = new WorkflowInstanceView(
                instanceId, request.processDefId(), request.definitionVersion(),
                rootTokenId, "RUNNING", request.startedBy(), request.variables(),
                now, null, parentInstanceId, parentActivityId, subProcessDepth, request.businessKey(),
                summaryTitle);

        // 2. 向 ChangeSet 信封中塞入控制面三件套 + PROCESS_STARTED 事件
        if (startupChangeSet != null) {
            // (a) 实例主表新增记录 (对应 process_instance 表)
            startupChangeSet.setInstanceStartChange(new InstanceStartChange(
                    instanceId, request.processDefId(), request.definitionVersion(), request.startedBy(),
                    "RUNNING", request.variables(), now, rootTokenId,
                    parentInstanceId, parentActivityId, subProcessDepth, request.businessKey(),
                    TenantContext.currentOrLegacy(), summaryTitle));
            if (stagedForm != null) {
                startupChangeSet.setFormRevisionChange(new com.workflow.changeset.FormRevisionChange(
                        instanceId, TenantContext.currentOrLegacy(),
                        stagedForm.formKey(), stagedForm.formVersion(), stagedForm.revisionId(), null));
            }
            // (b) 当前停留的活动节点记录 (对应 current_nodes 表)
            startupChangeSet.setCurrentNodeChange(new CurrentNodeChange(
                    instanceId, rootTokenId, currentToken.currentNodeKey(), "ACTIVE", now));
            // (c) 启动流转历史轨迹 (对应 node_transition_log 表) + 发起审计日志 (对应 audit_log 表)
            startupChangeSet.addTransitionLogChange(new TransitionLogChange(
                    rootTokenId, instanceId, null, compiled.startNodeKey(), "START", now));
            startupChangeSet.getAuditEntries().add(new AuditEntry(
                    rootTokenId, null, request.startedBy(), "START", null, true));
            // (d) 流程已启动领域事件 (对应 event_outbox 表，供外部系统订阅)
            startupChangeSet.addEventChange(new EventChange(
                    "PROCESS_STARTED", instanceId, null, List.of(rootTokenId),
                    Map.of("processDefId", request.processDefId(),
                            "definitionVersion", request.definitionVersion(),
                            "startedBy", request.startedBy())));

            // 特殊边界 A：当前启动的是一个子流程实例，且定义极简（例如 start -> end，中间无任何人工节点），
            // 启动当场就已经达到 COMPLETED 终态，则直接在同一个信封里补发“子流程已完成”事件通知父流程。
            if (subProcess != null
                    && currentToken.tokenState() == TokenState.COMPLETED
                    && subProcessCoordinator != null) {
                subProcessCoordinator.emitCompletionEvent(
                        instanceId, "COMPLETED", startupChangeSet,
                        parentInstanceId, parentActivityId);
            }
        }

        // 3. 特殊边界 B：父流程一启动就直接滑入了子流程节点（例如 start -> subProcessNode）。
        // 此时在进 WAL 之前先由协调器做好准备（预生成子实例 ID、在 ChangeSet 登记父子关系、把父 Token 置为 WAITING），
        // 但【绝不在这里立刻启动子流程】——必须等阶段 4 父流程 WAL 确认落盘后才真正启动子实例。
        List<StartSubProcessRequest> pendingSubProcesses = List.of();
        if (subProcessCoordinator != null && startupChangeSet != null
                && !startupChangeSet.getSubProcessLaunches().isEmpty()) {
            pendingSubProcesses = subProcessCoordinator.prepareLaunches(
                    startupChangeSet, currentToken, instanceView, request.variables());
        }

        return new StartupPlan(rootTokenId, currentToken, instanceView, startupChangeSet,
                pendingSubProcesses, kernelResult);
    }

    /**
     * 阶段 4：将启动 ChangeSet 提交至持久化日志（唯一 ACK 确认边界）。
     * <p>
     * 【三种运行装配模式说明】
     * - 模式 A（生产默认，注入了 {@code durableCommitter}）：由统一提交器负责写 WAL（或 MySQL 组提交）并自动投递 WriteBuffer；
     * - 模式 B（分离集成测试，仅注入了 {@code walDispatcher}）：先在此处写本地 WAL，稍后在阶段 6 手动投递 WriteBuffer；
     * - 模式 C（纯内存/轻量单测，两者皆未注入）：跳过 WAL 返回 LSN=0，在阶段 5 直接调 Repository 写库。
     */
    private long commitToDurableLog(ChangeSet changeSet, long instanceId) {
        if (changeSet == null) {
            return 0L;
        }
        // 模式 A：走统一持久化管线 (AsyncPipelineCommitter 或 MySqlGroupCommitter)
        if (durableCommitter != null) {
            try {
                long lsn = durableCommitter.submit(changeSet).join();
                boolean mysqlCommitted = durableCommitter instanceof MySqlGroupCommitter;
                log.debug("流程实例发起持久化确认 mode={} instanceId={} lsn={}",
                        mysqlCommitted ? "MYSQL" : "WAL", instanceId, lsn);
                return lsn;
            } catch (Exception error) {
                // 持久化失败必须立刻抛异常中断，绝不能向客户端返回 HTTP 200 ACK
                log.error("流程实例发起持久化失败，拒绝返回 ACK instanceId={}", instanceId, error);
                throw new IllegalStateException("流程实例发起持久化失败 instanceId=" + instanceId, error);
            }
        }
        // 模式 B：仅配置了独立 WAL 分发器
        if (walDispatcher != null) {
            try {
                long lsn = walDispatcher.submit(changeSet).join();
                log.debug("流程实例发起 WAL 确认 instanceId={} lsn={}", instanceId, lsn);
                return lsn;
            } catch (Exception error) {
                log.error("流程实例发起 WAL 失败，拒绝返回 ACK instanceId={}", instanceId, error);
                throw new IllegalStateException("流程实例发起 WAL 失败 instanceId=" + instanceId, error);
            }
        }
        // 模式 C：无 WAL 的轻量测试环境
        return 0L;
    }

    /**
     * 阶段 4 补充：在父流程挂起状态已经通过 WAL 持久化之后，真正拉起子流程实例。
     * 为什么必须在 WAL 之后？如果先拉起子流程，子流程瞬间跑完回调父流程时，父流程可能还没落库，就会造成状态丢失。
     */
    private void launchPendingSubProcesses(List<StartSubProcessRequest> pendingSubProcesses) {
        if (subProcessCoordinator != null && !pendingSubProcesses.isEmpty()) {
            subProcessCoordinator.launchChildren(pendingSubProcesses);
        }
    }

    /**
     * 判断实例控制面数据（实例主表、当前节点、流转日志）是否已交由异步管线（WriteBuffer）负责落库。
     * 返回 true 表示生产异步管线已接管，阶段 5 无需再同步直写数据库，防止同一条记录插入两次（双写冲突）。
     */
    private boolean isControlPlaneHandledAsync(ChangeSet changeSet) {
        if (changeSet == null) {
            return false;
        }
        boolean handledByUnifiedCommitter = (durableCommitter != null);
        boolean handledBySplitWalAndBuffer = (walDispatcher != null && writeBuffer != null);
        return handledByUnifiedCommitter || handledBySplitWalAndBuffer;
    }

    /**
     * 阶段 5（仅降级/单测模式执行）：当未启用异步持久化管线时，直接同步调用 Repository 写入控制面三张表。
     * 生产环境下 {@link #isControlPlaneHandledAsync} 为 true，不会进入此方法。
     */
    private void persistFallbackIfNoAsyncPipeline(StartupPlan plan, String startNodeKey,
                                                  long lsn, LocalDateTime now) {
        long instanceId = plan.instanceView().instanceId();
        long rootTokenId = plan.rootTokenId();
        String currentNodeKey = plan.currentToken().currentNodeKey();

        repository.saveInstance(plan.instanceView());
        repository.saveCurrentNode(new CurrentNodeView(
                instanceId, rootTokenId, currentNodeKey, "ACTIVE", now));
        repository.appendRecord(new WorkflowRecordView(
                rootTokenId, instanceId, startNodeKey, currentNodeKey, "START", lsn, now));
    }

    /**
     * 阶段 6：WAL 已经确认后，将最新运行态刷入本机内存缓存与路由索引。
     * <p>
     * 【为什么需要这 6 个内存动作？】
     * 因为生产环境下 WAL 确认后就立刻返回 HTTP 200 了，而真正的 MySQL 业务表还在 WriteBuffer 队列里排队等待异步批量刷盘（通常有几毫秒到几十毫秒延迟）。
     * 如果用户拿到返回结果后立刻查详情、查待办，或者立刻发审批请求，直接查 MySQL 会查不到！
     * 所以必须在这里把最新状态同步写进内存缓存，实现「读己之写强一致」和「后续审批免查库」：
     * 1. {@link #publishActiveNodeStates}：把首个人工节点的任务位图放进 NodeState 容器，下次审批直接改内存；
     * 2. {@link #preRegisterReachableStates}：提前为往后 8 跳内的可达节点建好空白占位，省去后续流转查库水合；
     * 3. {@link #publishTaskRouteIndex}：写入 taskId -> (instanceId, nodeId, tokenId) 路由，下次按 taskId 审批时直接定位分片和分支；
     * 4. {@link #syncExecutionTokenCache}：把 Token 树放进 L1 缓存，下次推进免查 execution_token 表；
     * 5. {@link #offerToWriteBufferIfSplitMode}：在分离式 WAL 模式下，把 ChangeSet 送进 WriteBuffer 队列异步刷 MySQL；
     * 6. {@code pendingChangeStore.update}：把未刷盘的 ChangeSet 记入在途缓存，查询接口会用它叠加在 DB 数据之上。
     */
    private void publishToRuntimeCaches(long instanceId, long lsn, CompiledDefinition compiled,
                                        StartupPlan plan, boolean controlPlaneDeferred) {
        KernelResult kernelResult = plan.kernelResult();
        ChangeSet changeSet = plan.changeSet();
        ExecutionToken currentToken = plan.currentToken();

        // 预先构建「当前活跃的所有分支 Token 列表」以及「nodeId -> 所属分支 Token」的速查表，供 6.1~6.3 复用
        List<ExecutionToken> activeTokens = collectActiveTokens(kernelResult);
        Map<Long, ExecutionToken> tokenByNodeId = mapActiveTokensByNodeId(activeTokens);

        // 6.1 发布当前激活节点的 NodeState（含任务列表与乐观锁版本号）到内存容器
        runNonFatalPostWal("publishActiveNodeStates", instanceId,
                () -> publishActiveNodeStates(instanceId, lsn, changeSet, currentToken, tokenByNodeId));

        // 6.2 预注册当前各个分支 Token 往后 8 跳内可达节点的空白占位状态
        runNonFatalPostWal("preRegisterReachableStates", instanceId,
                () -> preRegisterReachableStates(instanceId, activeTokens, compiled));

        // 6.3 注册新任务的路由索引 (RouteIndex) 与审批人待办列表 (PendingTaskFeed)
        runNonFatalPostWal("publishTaskRouteIndex", instanceId,
                () -> publishTaskRouteIndex(instanceId, plan.rootTokenId(), changeSet, tokenByNodeId));

        // 6.4 将 Token 快照写入 L1 缓存（若无异步落库管线则同步写 Token 仓库兜底）
        syncExecutionTokenCache(instanceId, lsn, kernelResult, changeSet, currentToken, controlPlaneDeferred);

        // 6.5 若处于分离式 WAL 模式（未配置统一 DurableCommitter），手动将 ChangeSet 投入 WriteBuffer 异步刷库
        runNonFatalPostWal("offerToWriteBuffer", instanceId,
                () -> offerToWriteBufferIfSplitMode(instanceId, lsn, changeSet));

        // 6.6 将未落库的 ChangeSet 写入在途存储，保障详情/流转记录查询的“读己之写”
        runNonFatalPostWal("pendingChangeStore.update", instanceId, () -> {
            if (pendingChangeStore != null && changeSet != null) {
                changeSet.setLsn(lsn);
                pendingChangeStore.update(instanceId, changeSet);
            }
        });

        // 6.7 预热提交器变量基线与表单变量存在标记，消除后续审批带变量时的冷库回源查询
        runNonFatalPostWal("seedStartupVariables", instanceId, () -> {
            if (commandSubmitter instanceof KernelCommandSubmitter kernelSubmitter) {
                boolean hasFormVars = changeSet != null && !changeSet.getFormVarChanges().isEmpty();
                kernelSubmitter.seedStartupVariables(instanceId, plan.instanceView().variables(), hasFormVars);
            }
        });
    }

    /**
     * WAL 已确认后的非致命步骤异常隔离：单点缓存或预热失败仅记录 ERROR 日志，绝不向客户端返回 500。
     */
    private void runNonFatalPostWal(String stepName, long instanceId, Runnable action) {
        try {
            action.run();
        } catch (RuntimeException error) {
            log.error("WAL 已确认但后置非致命步骤失败（已隔离降级，由读修复/后台补偿兜底） step={} instanceId={}",
                    stepName, instanceId, error);
        }
    }

    /**
     * 6.1 将本次启动激活的待办任务按所属节点（nodeId）分组，构建 {@link NodeState} 并发布到内存容器。
     * <p>
     * 【为什么要按 task.nodeId 分组，不能塞进同一个 NodeState？】
     * 假设流程定义是：start -> 并行网关 -> 同时激活「法务审批」和「财务审批」两个分支节点。
     * 此时 ChangeSet 里会有法务和财务两批任务（它们有不同的 nodeId）。
     * 如果不按 nodeId 分组而混进同一个 NodeState，会签策略会把财务的任务也算成法务节点的待办，导致两边都永远无法审批通过！
     */
    private void publishActiveNodeStates(long instanceId, long lsn, ChangeSet changeSet,
                                         ExecutionToken currentToken,
                                         Map<Long, ExecutionToken> tokenByNodeId) {
        if (nodeStateContainerManager == null || changeSet == null || changeSet.getNewTasks().isEmpty()) {
            return;
        }

        // 第 1 步：把本次新建的所有任务按它们所属的 nodeId 分组
        Map<Long, List<NewTask>> tasksByNode = new LinkedHashMap<>();
        for (NewTask task : changeSet.getNewTasks()) {
            tasksByNode.computeIfAbsent(task.nodeId(), ignored -> new ArrayList<>()).add(task);
        }

        // 第 2 步：为每个激活的节点构建 NodeState 并发布到内存 Holder
        String fallbackNodeKey = currentToken.currentNodeKey();
        tasksByNode.forEach((nodeId, tasks) -> {
            // 从速查表中找出停在该 nodeId 上的分支 Token，从而拿到该节点的定义标识 nodeDefKey
            ExecutionToken ownerToken = tokenByNodeId.get(nodeId);
            String nodeDefKey = (ownerToken != null && ownerToken.currentNodeKey() != null)
                    ? ownerToken.currentNodeKey()
                    : fallbackNodeKey;

            // 初始化该节点的内存状态（注册该节点下的所有任务 ID，初始化 3-bit 任务状态位图）
            NodeState activeState = NodeState.freshInit(instanceId, nodeId, nodeDefKey, tasks.size());
            tasks.forEach(task -> activeState.registerTask(task.id()));
            // 同步注册双方均可处理模式下的互斥委托配对关系，确保首节点立即具备配对作废与逻辑槽位去重能力
            tasks.forEach(task -> {
                if (task.delegationPeerTaskId() != null && activeState.hasTask(task.delegationPeerTaskId())) {
                    activeState.registerDelegationPeer(task.id(), task.delegationPeerTaskId());
                }
            });

            // 同步节点乐观锁版本号，确保后续内存 CAS 与数据库版本一致
            changeSet.getNodeStatusChanges().forEach(status ->
                    activeState.setVersion(Math.max(activeState.getVersion(), status.expectedVersion() + 1L)));

            nodeStateContainerManager.publish(activeState, lsn);
        });

        // 标记该实例在内存容器中的整体状态为 RUNNING
        nodeStateContainerManager.publishStatus(instanceId, "RUNNING");
    }

    /**
     * 6.2 预注册当前所有活跃 Token 往后 8 跳内可达节点的空白占位状态。
     * 作用：当后续用户点击“同意”或“跳审”推进到下一个节点时，直接命中内存占位，省去一次查库水合。
     */
    private void preRegisterReachableStates(long instanceId, List<ExecutionToken> activeTokens,
                                            CompiledDefinition compiled) {
        if (nodeStateContainerManager == null || activeTokens.isEmpty()) {
            return;
        }
        for (ExecutionToken token : activeTokens) {
            nodeStateContainerManager.preRegisterReachable(
                    instanceId, token.tokenId(), token.currentNodeKey(), compiled, 8);
        }
    }

    /**
     * 6.3 为本次生成的每个待办任务建立路由索引：{@code taskId -> RouteInfo(instanceId, nodeId, ownerTokenId)}。
     * <p>
     * 【为什么 ownerTokenId 必须精确指向分支 Token，不能一律填 rootTokenId？】
     * 当流程经过并行网关 fork 后，根 Token (rootToken) 会作为父光标停留在网关上，真正走到审批节点的是子分支 Token。
     * 当用户针对某个 taskId 发起审批请求时，引擎靠 RouteInfo 里的 ownerTokenId 找到对应的光标去推进；
     * 如果误填了 rootTokenId，审批命令就会被错误分发到网关父 Token 上空转，导致审批无效！
     */
    private void publishTaskRouteIndex(long instanceId, long rootTokenId,
                                       ChangeSet changeSet, Map<Long, ExecutionToken> tokenByNodeId) {
        if (routeIndex == null || changeSet == null || changeSet.getNewTasks().isEmpty()) {
            return;
        }
        for (NewTask task : changeSet.getNewTasks()) {
            // 根据任务的 nodeId 反查它所属的分支 Token；仅在无分支匹配时才退回 rootTokenId
            ExecutionToken ownerToken = tokenByNodeId.get(task.nodeId());
            long ownerTokenId = (ownerToken != null) ? ownerToken.tokenId() : rootTokenId;

            // 写入任务路由表（本地缓存 + Redis）与实例活跃节点集合
            routeIndex.putTaskRoute(task.id(), new RouteInfo(instanceId, task.nodeId(), ownerTokenId));
            routeIndex.putActiveNode(instanceId, task.nodeId());

            // 同步登记到对应审批人的内存待办 Feed 流，让 GET /tasks/pending-feed 立即能查到
            if (pendingTaskFeed != null) {
                pendingTaskFeed.register(task.id(), instanceId, task.nodeId(), task.assigneeId());
            }
        }
    }

    /**
     * 6.4 将本次产生的 Token 快照（当前 Token、父 Token、并行分支子 Token）同步到 L1 内存缓存。
     * 若当前环境未开启异步持久化管线（或未配 L1 缓存），则同步调用 {@code executionTokenRepository.save} 写库兜底。
     */
    private void syncExecutionTokenCache(long instanceId, long lsn, KernelResult kernelResult,
                                         ChangeSet changeSet, ExecutionToken currentToken,
                                         boolean controlPlaneDeferred) {
        boolean hasUnifiedCommitter = (durableCommitter != null && changeSet != null);
        // 只要由统一提交器托管，或已走异步控制面且配有 L1 缓存，Token 表就由 WriteBuffer 异步批量落库，无需在此同步写库
        boolean tokenPersistenceDeferred = hasUnifiedCommitter
                || (controlPlaneDeferred && executionTokenCache != null);

        // 1. 刷入 L1 Token 内存缓存，供后续审批命令直接读取（非致命，失败隔离）
        if (executionTokenCache != null) {
            runNonFatalPostWal("syncExecutionTokenCache.l1", instanceId, () -> {
                executionTokenCache.put(currentToken);
                executionTokenCache.put(instanceId, currentToken);
                if (kernelResult != null) {
                    if (kernelResult.parentToken() != null) {
                        executionTokenCache.put(kernelResult.parentToken());
                    }
                    kernelResult.forkedTokens().forEach(executionTokenCache::put);
                }
                // 叠加 ChangeSet 的后置覆盖快照（如启动即进入子流程时 SubProcessCoordinator 写入的 WAITING 快照）
                if (changeSet != null) {
                    changeSet.getTokenSnapshots().forEach(executionTokenCache::put);
                    ExecutionToken rootSnapshot = null;
                    for (ExecutionToken snap : changeSet.getTokenSnapshots()) {
                        if (snap.parentTokenId() == null) {
                            rootSnapshot = snap;
                        }
                    }
                    if (rootSnapshot != null) {
                        executionTokenCache.put(instanceId, rootSnapshot);
                    }
                }
            });
        }

        // 2. 降级/单测兜底：没有异步管线接管时，直接同步写入 Token 仓库（模式 C 为主持久化，保留异常语义）
        if (!tokenPersistenceDeferred && executionTokenRepository != null) {
            Runnable saveTokens = () -> {
                executionTokenRepository.save(instanceId, lsn, currentToken);
                if (kernelResult != null) {
                    if (kernelResult.parentToken() != null) {
                        executionTokenRepository.save(instanceId, lsn, kernelResult.parentToken());
                    }
                    kernelResult.forkedTokens().forEach(
                            child -> executionTokenRepository.save(instanceId, lsn, child));
                }
                if (changeSet != null) {
                    changeSet.getTokenSnapshots().forEach(
                            snap -> executionTokenRepository.save(instanceId, lsn, snap));
                }
            };
            if (controlPlaneDeferred) {
                runNonFatalPostWal("syncExecutionTokenCache.fallbackRepo", instanceId, saveTokens);
            } else {
                saveTokens.run();
            }
        }
    }

    /**
     * 6.5 在「分离式 WAL + WriteBuffer」模式（模式 B）下，将 ChangeSet 投入 WriteBuffer 异步落库队列。
     * 注：若配置了 {@code durableCommitter}（模式 A），其 {@code submit()} 内部已自动入队 WriteBuffer，此处不重复投递。
     */
    private void offerToWriteBufferIfSplitMode(long instanceId, long lsn, ChangeSet changeSet) {
        boolean hasUnifiedCommitter = (durableCommitter != null && changeSet != null);
        if (!hasUnifiedCommitter && writeBuffer != null && changeSet != null) {
            changeSet.setLsn(lsn);
            WriteBuffer.OfferResult offerResult = writeBuffer.offer(changeSet);
            if (offerResult == WriteBuffer.OfferResult.REJECTED_FULL) {
                // 队列满时绝不抛错回滚（因为客户端 ACK 所需的 WAL 已经落盘成功），由后台恢复任务按 WAL LSN 补刷入库
                log.warn("流程启动 WriteBuffer 队列已满，ChangeSet 保留在 WAL 等待恢复重放 instanceId={} lsn={}",
                        instanceId, lsn);
            }
        }
    }

    /**
     * 收集本次内核调度后所有处于活跃状态的分支 Token（主线 Token + 并行 Fork 出的子 Token）。
     */
    private List<ExecutionToken> collectActiveTokens(KernelResult kernelResult) {
        List<ExecutionToken> activeTokens = new ArrayList<>();
        if (kernelResult != null) {
            if (kernelResult.token() != null) {
                activeTokens.add(kernelResult.token());
            }
            activeTokens.addAll(kernelResult.forkedTokens());
        }
        return activeTokens;
    }

    /**
     * 建立「节点聚合 ID (nodeId) -> 停在该节点上的分支 Token」的 O(1) 速查映射表。
     * <p>
     * 【原理说明】
     * ChangeSet 中的 NewTask 只有数字型的 {@code task.nodeId()}，没有直接保存字符串 {@code nodeDefKey} 和 {@code tokenId}。
     * 而内核在激活节点时，{@code nodeId} 是通过 {@code nodeIdFor(tokenId, currentNodeKey)} 确定性算出来的。
     * 因此这里把所有活跃 Token 的 {@code nodeId} 预先算好放入 Map，后续阶段 6.1 和 6.3 就能直接按 {@code task.nodeId()} 查出所属 Token。
     */
    private Map<Long, ExecutionToken> mapActiveTokensByNodeId(List<ExecutionToken> activeTokens) {
        Map<Long, ExecutionToken> tokenByNodeId = new LinkedHashMap<>();
        for (ExecutionToken token : activeTokens) {
            if (token.currentNodeKey() != null) {
                long computedNodeId = nodeIdFor(token.tokenId(), token.currentNodeKey());
                tokenByNodeId.putIfAbsent(computedNodeId, token);
            }
        }
        return tokenByNodeId;
    }

    /**
     * 记录流程启动各阶段的分段耗时指标（WAL 前计算耗时、WAL 刷盘耗时、提交后缓存发布耗时、总耗时）。
     * 仅在实际经过持久化管线时记录，避免纯内存单元测试污染监控指标。
     */
    private void recordStartMetrics(long instanceId, ChangeSet changeSet,
                                    long requestStartedNanos, long beforeWalNanos, long durableAckNanos) {
        if (changeSet == null) {
            return;
        }
        long completedNanos = System.nanoTime();
        if (log.isDebugEnabled()) {
            log.debug("流程启动阶段耗时 instanceId={} preWalMs={} durableAckMs={} postWalMs={} totalMs={} "
                            + "tasks={} events={} variables={} snapshots={}",
                    instanceId,
                    (beforeWalNanos - requestStartedNanos) / 1_000_000.0,
                    (durableAckNanos - beforeWalNanos) / 1_000_000.0,
                    (completedNanos - durableAckNanos) / 1_000_000.0,
                    (completedNanos - requestStartedNanos) / 1_000_000.0,
                    changeSet.getNewTasks().size(), changeSet.getEventChanges().size(),
                    changeSet.getFormVarChanges().size(), changeSet.getTokenSnapshots().size());
        }
        boolean durablePipelineSubmitted = (durableCommitter != null);
        if (durablePipelineSubmitted || walDispatcher != null) {
            metrics.requestPreWal(beforeWalNanos - requestStartedNanos);
            metrics.requestDurableAck(durableAckNanos - beforeWalNanos);
            metrics.requestPostWal(completedNanos - durableAckNanos);
            metrics.commandLatency(instanceId,
                    ShardHash.shardOf(instanceId, Constants.SHARD_COUNT),
                    completedNanos - requestStartedNanos);
        }
    }

    /**
     * 当流程定义配置为 ASYNC（异步流转模式）时，阶段 2 只跑完了 start 节点并生成了 ActivationIntent（激活意图）；
     * 此处在 WAL 提交完成后唤醒后台异步驱动器，在后台分片队列中继续推进后续节点（与当前发起请求解耦）。
     */
    private void triggerAsyncContinuationIfPresent(long instanceId, ChangeSet changeSet) {
        if (changeSet != null && !changeSet.getActivationIntents().isEmpty() && commandSubmitter != null) {
            commandSubmitter.triggerAsyncContinuation(instanceId);
        }
    }

    /**
     * 流程启动计划载体：汇总阶段 2~3 构建出的核心运行态对象，在后续持久化与缓存发布阶段之间清晰传递，
     * 避免在多个方法之间散落传递七八个零散参数。
     *
     * @param rootTokenId          根光标 ID
     * @param currentToken         内核首轮推进后停留的主光标（无 Kernel 时等于 rootToken）
     * @param instanceView         返回给调用方的流程实例视图
     * @param changeSet            包含控制面与业务变更的完整原子信封（无 Kernel 时为 null）
     * @param pendingSubProcesses  等待在父流程 WAL 确认后拉起的子流程请求列表
     * @param kernelResult         内核调度的原始结果（含父 Token 与并行派生子 Token）
     */
    private record StartupPlan(
            long rootTokenId,
            ExecutionToken currentToken,
            WorkflowInstanceView instanceView,
            ChangeSet changeSet,
            List<StartSubProcessRequest> pendingSubProcesses,
            KernelResult kernelResult
    ) {
    }

    /**
     * 方法说明：查询流程实例详情，不存在时抛出明确异常。
     */
    public WorkflowInstanceView detail(Long instanceId) {
        return repository.findById(instanceId)
                .orElseThrow(() -> new WorkflowInstanceNotFoundException(instanceId));
    }

    /**
     * 方法说明：查询流程实例轻量状态。
     */
    public WorkflowStatusView status(Long instanceId) {
        WorkflowInstanceView instance = detail(instanceId);
        return new WorkflowStatusView(instance.instanceId(), instance.status(), instance.rootTokenId());
    }

    /**
     * 方法说明：查询流程实例当前活动节点列表。
     */
    public List<CurrentNodeView> currentNodes(Long instanceId) {
        detail(instanceId);
        return repository.findCurrentNodes(instanceId);
    }

    /**
     * 方法说明：查询流程实例流转记录（强一致：内存未落库增量叠加 DB 基线）。
     * 为什么做内存兜底：WAL ACK 到 DB 落库之间存在 WriteBuffer 异步窗口，
     * 纯 DB 直读时刚发起的实例既查不到记录、还会被误判"实例不存在"（404）——
     * 语义错误（实例明明已发起）；本方法先按内存态（Holder/PendingChangeStore）
     * 判定实例存在性，再叠加 PendingChangeStore 中未落库的流转记录
     * （ChangeSet.transitionLogChanges，ACK 时已入内存），按 recordId 去重合并，
     * 保证 ACK 后立即查询即可见、DB 落库后查询无重复。
     */
    public List<WorkflowRecordView> records(Long instanceId) {
        assertInstanceExistsForQuery(instanceId);
        List<WorkflowRecordView> baseline = repository.findRecords(instanceId);
        List<WorkflowRecordView> pending = pendingRecords(instanceId);
        Comparator<WorkflowRecordView> timelineOrder = Comparator
                .comparing(WorkflowRecordView::occurredAt, Comparator.nullsLast(Comparator.naturalOrder()))
                .thenComparing(WorkflowRecordView::triggerLsn, Comparator.nullsLast(Comparator.naturalOrder()))
                .thenComparing(WorkflowRecordView::recordId, Comparator.nullsLast(Comparator.naturalOrder()));
        if (pending.isEmpty()) {
            return baseline.stream().sorted(timelineOrder).toList();
        }
        Map<Long, WorkflowRecordView> merged = new LinkedHashMap<>();
        for (WorkflowRecordView record : pending) {
            merged.put(record.recordId(), record);
        }
        for (WorkflowRecordView record : baseline) {
            // 内存增量优先（recordId 确定性，重放/WAL 窗口内不与 DB 重复）
            merged.putIfAbsent(record.recordId(), record);
        }
        return merged.values().stream()
                .sorted(timelineOrder)
                .toList();
    }

    /**
     * 方法说明：实例存在性判定的强一致顺序——内存 Holder → PendingChangeStore → DB。
     * 为什么先查内存：ACK 后实例行可能尚未落库，直接查 DB 会把"已发起未落库"
     * 误判为"实例不存在"；内存中有该实例任何变更（启动/流转/快照）即视为存在。
     */
    private void assertInstanceExistsForQuery(Long instanceId) {
        if (nodeStateContainerManager != null
                && nodeStateContainerManager.status(instanceId).isPresent()) {
            return;
        }
        if (pendingChangeStore != null
                && pendingChangeStore.getAll(instanceId).stream().anyMatch(
                changeSet -> changeSet.getInstanceStartChange() != null
                        || !changeSet.getTransitionLogChanges().isEmpty()
                        || !changeSet.getTokenSnapshots().isEmpty())) {
            return;
        }
        detail(instanceId);
    }

    /**
     * 方法说明：从 PendingChangeStore 提取实例未落库的流转记录（强一致合并的来源）。
     */
    private List<WorkflowRecordView> pendingRecords(Long instanceId) {
        if (pendingChangeStore == null) {
            return List.of();
        }
        List<WorkflowRecordView> pending = new ArrayList<>();
        for (ChangeSet changeSet : pendingChangeStore.getAll(instanceId)) {
            for (TransitionLogChange change : changeSet.getTransitionLogChanges()) {
                pending.add(new WorkflowRecordView(
                        change.recordId(),
                        change.instanceId(),
                        change.fromNodeDefKey(),
                        change.toNodeDefKey(),
                        change.transitionType(),
                        changeSet.getLsn(),
                        change.occurredAt()));
            }
        }
        return pending;
    }

    /**
     * 方法说明：按流程定义查询最近实例，供运行控台建立实例选择卡片（读库前后快照 PendingChangeStore 并叠加 Holder，
     * 确保异步 WriteBuffer 刷盘窗口内新建与终态实例均实时可见）。
     */
    public List<WorkflowInstanceView> listByProcessDefId(Long processDefId) {
        if (processDefId == null) {
            return repository.findByProcessDefId(null);
        }
        Map<Long, List<ChangeSet>> prePending = pendingChangeStore == null
                ? Map.of() : pendingChangeStore.snapshotAll();
        List<WorkflowInstanceView> dbRows = repository.findByProcessDefId(processDefId);
        Map<Long, List<ChangeSet>> postPending = pendingChangeStore == null
                ? Map.of() : pendingChangeStore.snapshotAll();
        if (prePending.isEmpty() && postPending.isEmpty() && nodeStateContainerManager == null) {
            return dbRows;
        }
        // 合并数据库基线、前后快照中的未刷盘启动实例，并叠加有效状态
        Map<Long, WorkflowInstanceView> merged = new LinkedHashMap<>();
        for (WorkflowInstanceView row : dbRows) {
            if (row != null && row.instanceId() != null) {
                merged.put(row.instanceId(), row);
            }
        }
        mergePendingStartedInstances(merged, processDefId, prePending);
        mergePendingStartedInstances(merged, processDefId, postPending);

        List<WorkflowInstanceView> overlaid = new ArrayList<>(merged.size());
        for (WorkflowInstanceView view : merged.values()) {
            Long instId = view.instanceId();
            String effectiveStatus = resolveEffectiveInstanceStatus(
                    instId, view.status(), prePending.getOrDefault(instId, List.of()),
                    postPending.getOrDefault(instId, List.of()));
            if (Objects.equals(effectiveStatus, view.status())) {
                overlaid.add(view);
            } else {
                LocalDateTime finishedAt = isTerminalInstanceStatus(effectiveStatus)
                        ? (view.finishedAt() != null ? view.finishedAt() : LocalDateTime.now())
                        : null;
                overlaid.add(new WorkflowInstanceView(
                        view.instanceId(), view.processDefId(), view.definitionVersion(),
                        view.rootTokenId(), effectiveStatus, view.startedBy(), view.variables(),
                        view.startedAt(), finishedAt, view.parentProcessInstanceId(),
                        view.parentActivityId(), view.subProcessDepth(), view.businessKey()));
            }
        }
        int limit = Math.max(dbRows.size(), 200);
        return overlaid.stream()
                .sorted(Comparator.comparing(WorkflowInstanceView::instanceId,
                        Comparator.nullsLast(Comparator.reverseOrder())))
                .limit(limit)
                .toList();
    }

    /** 方法说明：将未刷盘启动变更中属于指定流程定义且未在数据库结果中的实例补入查询结果。 */
    private void mergePendingStartedInstances(Map<Long, WorkflowInstanceView> merged,
                                              Long processDefId,
                                              Map<Long, List<ChangeSet>> pendingMap) {
        if (pendingMap == null || pendingMap.isEmpty()) {
            return;
        }
        for (var entry : pendingMap.entrySet()) {
            Long instId = entry.getKey();
            if (instId == null || merged.containsKey(instId)) {
                continue;
            }
            for (ChangeSet cs : entry.getValue()) {
                var start = cs.getInstanceStartChange();
                if (start != null && Objects.equals(processDefId, start.processDefId())) {
                    merged.putIfAbsent(instId, new WorkflowInstanceView(
                            start.instanceId(), start.processDefId(), start.definitionVersion(),
                            start.rootTokenId(), start.status(), start.startedBy(), start.variables(),
                            start.startedAt(), isTerminalInstanceStatus(start.status()) ? LocalDateTime.now() : null,
                            start.parentProcessInstanceId(), start.parentActivityId(),
                            start.subProcessDepth(), start.businessKey()));
                    break;
                }
            }
        }
    }

    /** 方法说明：按未刷盘后快照、内存 Holder、前快照顺序解析实例当前有效状态。 */
    private String resolveEffectiveInstanceStatus(Long instanceId,
                                                  String baselineStatus,
                                                  List<ChangeSet> preChanges,
                                                  List<ChangeSet> postChanges) {
        for (int i = postChanges.size() - 1; i >= 0; i--) {
            var sc = postChanges.get(i).getInstanceStatusChange();
            if (sc != null && sc.newStatus() != null) {
                return sc.newStatus();
            }
        }
        if (nodeStateContainerManager != null && instanceId != null) {
            Optional<String> holderStatus = nodeStateContainerManager.status(instanceId);
            if (holderStatus.isPresent() && holderStatus.get() != null) {
                return holderStatus.get();
            }
        }
        if (!preChanges.isEmpty()) {
            com.workflow.changeset.InstanceStatusChange firstPre = null;
            com.workflow.changeset.InstanceStatusChange lastPre = null;
            for (ChangeSet cs : preChanges) {
                var sc = cs.getInstanceStatusChange();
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
        }
        return baselineStatus;
    }

    /** 方法说明：判断实例状态字符串是否属于终态。 */
    private static boolean isTerminalInstanceStatus(String status) {
        if (status == null) {
            return false;
        }
        return "COMPLETED".equalsIgnoreCase(status)
                || "REJECTED".equalsIgnoreCase(status)
                || "CANCELED".equalsIgnoreCase(status)
                || "TERMINATED".equalsIgnoreCase(status);
    }

    /**
     * 方法说明：按流程定义聚合最近实例的节点轨迹。
     * 弱一致读，供流程管理页热力图；节点访问次数由边统计的到达节点累计。
     */
    public DefinitionTrajectoryView trajectoryByProcessDefId(Long processDefId) {
        if (processDefId == null) {
            throw new IllegalArgumentException("processDefId is required");
        }
        // 展平多目标节点轨迹并按 (from,to) 聚合访问次数
        List<DefinitionTrajectoryView.EdgeVisit> rawEdges =
                repository.findTrajectoryEdges(processDefId, TRAJECTORY_INSTANCE_LIMIT);
        record EdgeKey(String from, String to) {
        }
        Map<EdgeKey, Long> mergedEdges = new LinkedHashMap<>();
        for (DefinitionTrajectoryView.EdgeVisit edge : rawEdges) {
            if (edge.toNodeDefKey() == null) {
                continue;
            }
            for (String rawTo : edge.toNodeDefKey().split(",")) {
                String toKey = rawTo.trim();
                if (toKey.isEmpty()) {
                    continue;
                }
                mergedEdges.merge(new EdgeKey(edge.fromNodeDefKey(), toKey), edge.traversalCount(), Long::sum);
            }
        }
        List<DefinitionTrajectoryView.EdgeVisit> edges = mergedEdges.entrySet().stream()
                .map(entry -> new DefinitionTrajectoryView.EdgeVisit(
                        entry.getKey().from(), entry.getKey().to(), entry.getValue()))
                .sorted(Comparator.comparingLong(DefinitionTrajectoryView.EdgeVisit::traversalCount).reversed()
                        .thenComparing(DefinitionTrajectoryView.EdgeVisit::fromNodeDefKey,
                                Comparator.nullsFirst(String::compareTo))
                        .thenComparing(DefinitionTrajectoryView.EdgeVisit::toNodeDefKey,
                                Comparator.nullsFirst(String::compareTo)))
                .toList();
        DefinitionTrajectoryView.Summary summary =
                repository.findTrajectorySummary(processDefId, TRAJECTORY_INSTANCE_LIMIT);
        if (summary == null) {
            summary = DefinitionTrajectoryView.Summary.empty();
        }
        // 汇总到达节点访问次数并按次数降序、节点 key 升序输出
        Map<String, Long> visits = new HashMap<>();
        for (DefinitionTrajectoryView.EdgeVisit edge : edges) {
            if (edge.toNodeDefKey() != null) {
                visits.merge(edge.toNodeDefKey(), edge.traversalCount(), Long::sum);
            }
        }
        List<DefinitionTrajectoryView.NodeVisit> nodes = visits.entrySet().stream()
                .sorted((a, b) -> {
                    int byCount = Long.compare(b.getValue(), a.getValue());
                    return byCount != 0 ? byCount : a.getKey().compareTo(b.getKey());
                })
                .map(entry -> new DefinitionTrajectoryView.NodeVisit(entry.getKey(), entry.getValue()))
                .toList();
        return new DefinitionTrajectoryView(
                processDefId,
                TRAJECTORY_INSTANCE_LIMIT,
                summary.instanceCount(),
                summary.totalTransitions(),
                summary.firstOccurredAt(),
                summary.lastOccurredAt(),
                nodes,
                edges);
    }

    /**
     * 方法说明：查询父流程实例下的全部子流程关系（含完成状态），叠加未刷盘 ChangeSet 保证启动立即可见。
     */
    public List<SubProcessLinkView> subProcessLinks(Long instanceId) {
        // 先做存在性校验（内存 Holder → PendingChangeStore → DB），避免 ASYNC 刷盘窗口内误报 404
        assertInstanceExistsForQuery(instanceId);
        List<SubProcessLinkView> links = new ArrayList<>();
        // ① 独立实例/动态解析模式：DB 关系表基线 + pendingChangeStore 未刷盘增量（按 childInstanceId 覆盖合并）
        Map<Long, SubProcessLinkView> instanceLinks = new LinkedHashMap<>();
        if (subProcessRelationMapper != null) {
            subProcessRelationMapper.findByParentInstance(instanceId).forEach(entity -> {
                if (entity.getChildInstanceId() != null) {
                    instanceLinks.put(entity.getChildInstanceId(), new SubProcessLinkView(
                            entity.getChildInstanceId(),
                            entity.getChildProcessDefId(),
                            entity.getChildProcessDefVersion() == null ? 0 : entity.getChildProcessDefVersion(),
                            entity.getChildProcessKey(),
                            entity.getStatus(),
                            entity.getCompletionCondition(),
                            entity.getRequiredCount() == null ? 1 : entity.getRequiredCount(),
                            entity.getOnErrorPolicy(),
                            parseWriteback(entity.getWritebackVariablesJson()),
                            entity.getCreatedAt(),
                            entity.getCompletedAt(),
                            "INSTANCE",
                            null,
                            null,
                            null,
                            entity.getParentNodeDefKey()));
                }
            });
        }
        List<ChangeSet> pendingChanges = pendingChangeStore == null ? List.of() : pendingChangeStore.getAll(instanceId);
        for (ChangeSet changeSet : pendingChanges) {
            for (SubProcessRelationChange rel : changeSet.getSubProcessRelationChanges()) {
                if (!Objects.equals(instanceId, rel.parentInstanceId()) || rel.childInstanceId() == null) {
                    continue;
                }
                instanceLinks.put(rel.childInstanceId(), new SubProcessLinkView(
                        rel.childInstanceId(),
                        rel.childProcessDefId(),
                        rel.childProcessDefVersion(),
                        rel.childProcessKey(),
                        rel.status(),
                        rel.completionCondition() == null ? null : rel.completionCondition().name(),
                        rel.requiredCount(),
                        rel.onErrorPolicy() == null ? null : rel.onErrorPolicy().name(),
                        rel.writebackVariables(),
                        rel.createdAt(),
                        rel.completedAt(),
                        "INSTANCE",
                        null,
                        null,
                        null,
                        rel.parentNodeDefKey()));
            }
        }
        links.addAll(instanceLinks.values());
        // ② 内联片段模式：DB Token 基线 + pendingChangeStore 最新快照，覆盖启动后未刷盘的内联子 Token
        Map<Long, ExecutionToken> tokenById = new LinkedHashMap<>();
        if (executionTokenRepository != null) {
            executionTokenRepository.findByInstanceId(instanceId).forEach(stored ->
                    tokenById.put(stored.token().tokenId(), stored.token()));
        }
        for (ChangeSet changeSet : pendingChanges) {
            for (ExecutionToken snap : changeSet.getTokenSnapshots()) {
                if (snap != null) {
                    tokenById.put(snap.tokenId(), snap);
                }
            }
        }
        if (!tokenById.isEmpty()) {
            Map<Long, String> nodeKeyByTokenId = new HashMap<>();
            tokenById.values().forEach(token -> nodeKeyByTokenId.put(token.tokenId(), token.currentNodeKey()));
            tokenById.values().stream()
                    .filter(token -> token.scopeType() == ScopeType.SUB_PROCESS && token.parentTokenId() != null)
                    .forEach(token -> links.add(new SubProcessLinkView(
                            null, null, 0, null,
                            token.tokenState().name(), null, 1, null, List.of(), null, null,
                            "INLINE", token.tokenId(), token.currentNodeKey(),
                            token.tokenState().name(),
                            nodeKeyByTokenId.get(token.parentTokenId()))));
        }
        return List.copyOf(links);
    }

    /**
     * 方法说明：查询子流程实例的父流程实例，非子流程返回空。
     */
    public WorkflowInstanceView parentOf(Long instanceId) {
        WorkflowInstanceView view = findInstanceViewWithPending(instanceId)
                .orElseThrow(() -> new WorkflowInstanceNotFoundException(instanceId));
        if (view.parentProcessInstanceId() == null) {
            return null;
        }
        return findInstanceViewWithPending(view.parentProcessInstanceId()).orElse(null);
    }

    /** 方法说明：按 DB → PendingChangeStore 顺序查找实例视图，避免 ASYNC 未刷盘窗口内误报 404。 */
    private Optional<WorkflowInstanceView> findInstanceViewWithPending(Long instanceId) {
        Optional<WorkflowInstanceView> fromDb = repository.findById(instanceId);
        if (fromDb.isPresent()) {
            return fromDb;
        }
        if (pendingChangeStore != null) {
            for (ChangeSet changeSet : pendingChangeStore.getAll(instanceId)) {
                InstanceStartChange start = changeSet.getInstanceStartChange();
                if (start != null) {
                    return Optional.of(toInstanceView(start));
                }
            }
        }
        return Optional.empty();
    }

    /**
     * 方法说明：解析关系表回写变量 JSON，解析失败按空列表处理。
     */
    private List<String> parseWriteback(String json) {
        if (json == null || json.isBlank()) {
            return List.of();
        }
        try {
            return WRITEBACK_MAPPER.readValue(json,
                    new TypeReference<List<String>>() {
                    });
        } catch (Exception error) {
            log.debug("子流程回写变量解析失败 json={}", json);
            return List.of();
        }
    }

    private static final ObjectMapper WRITEBACK_MAPPER =
            tools.jackson.databind.json.JsonMapper.builder().findAndAddModules().build();

    /**
     * 方法说明：暴露仓库给测试验证边界；生产代码不应绕过 Service。
     */
    WorkflowInstanceRepository repository() {
        return repository;
    }

    /**
     * 方法说明：与 Kernel 一致的节点聚合 ID 推导（tokenId * 1_000_003 + nodeKey.hashCode 取绝对值）。
     */
    private long nodeIdFor(long tokenId, String nodeKey) {
        return NodeIdCodec.nodeIdFor(tokenId, nodeKey);
    }
}
