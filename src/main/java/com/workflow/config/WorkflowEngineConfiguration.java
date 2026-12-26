/**
 * 模块说明：流程引擎 Spring Bean 装配配置，全部使用 MyBatis + MySQL，无 InMemory 回退。
 */
package com.workflow.config;

import com.workflow.common.enums.SignStrategyType;
import com.workflow.common.Constants;
import com.workflow.definition.compiler.JsonDefinitionCompiler;
import com.workflow.definition.registry.InMemoryProcessDefinitionRegistry;
import com.workflow.definition.registry.ProcessDefinitionRegistry;
import com.workflow.definition.repository.MyBatisProcessDefinitionRepository;
import com.workflow.definition.repository.ProcessDefinitionRepository;
import com.workflow.definition.service.ProcessDefinitionService;
import com.workflow.infra.id.SnowflakeGenerator;
import com.workflow.infra.datasource.DatabasePoolPressure;
import com.workflow.infra.datasource.MyBatisSqlMetricsInterceptor;
import com.workflow.api.filter.RequestDeduplicationFilter;
import com.workflow.tenant.TenantContextFilter;
import com.workflow.infra.idempotent.IdempotencyGuard;
import com.workflow.infra.idempotent.IdempotencyStore;
import com.workflow.infra.idempotent.InMemoryRequestDeduplicationStore;
import com.workflow.infra.idempotent.LocalFirstIdempotencyStore;
import com.workflow.infra.idempotent.RedisIdempotencyStore;
import com.workflow.infra.idempotent.RedisRequestDeduplicationStore;
import com.workflow.infra.idempotent.RequestDeduplicationStore;
import com.workflow.instance.MyBatisWorkflowInstanceRepository;
import com.workflow.instance.InstanceGraphPreviewService;
import com.workflow.instance.InstanceQueryService;
import com.workflow.instance.WorkflowInstanceRepository;
import com.workflow.instance.WorkflowInstanceService;
import com.workflow.delegation.DelegationResolver;
import com.workflow.delegation.DelegationRuleRepository;
import com.workflow.identity.PermissionPolicy;
import com.workflow.identity.defaults.AllowListPermissionPolicy;
import com.workflow.job.JobScheduler;
import com.workflow.job.MyBatisScheduledJobRepository;
import com.workflow.job.ScheduledJobRepository;
import com.workflow.job.handler.TimeoutJobHandler;
import com.workflow.persistence.mapper.AuditLogMapper;
import com.workflow.persistence.mapper.DeadLetterMapper;
import com.workflow.persistence.mapper.ExecutionTokenMapper;
import com.workflow.persistence.mapper.FormVariableMapper;
import com.workflow.persistence.mapper.ForkGroupMapper;
import com.workflow.persistence.mapper.InstanceFlagMapper;
import com.workflow.persistence.mapper.JoinArrivalMapper;
import com.workflow.persistence.mapper.NodeAggregateMapper;
import com.workflow.persistence.mapper.PendingChangeMapper;
import com.workflow.persistence.mapper.ProcessDefinitionMapper;
import com.workflow.persistence.mapper.ShardFlushOffsetMapper;
import com.workflow.persistence.mapper.TaskInstanceMapper;
import com.workflow.persistence.mapper.TaskRelationMapper;
import com.workflow.persistence.mapper.WorkflowInstanceMapper;
import com.workflow.persistence.mapper.EventOutboxMapper;
import com.workflow.persistence.mapper.ScheduledJobMapper;
import com.workflow.persistence.mapper.SubProcessRelationMapper;
import com.workflow.persistence.mapper.ActionRecallRecordMapper;
import com.workflow.persistence.mapper.NodeDesignationMapper;
import com.workflow.persistence.mapper.FormDataMapper;
import com.workflow.persistence.mapper.FormDefinitionMapper;
import com.workflow.persistence.mapper.DefinitionUpgradeJobMapper;
import com.workflow.definition.upgrade.DefinitionUpgradeService;
import com.workflow.definition.upgrade.DefinitionVersionDiffService;
import com.workflow.form.FormDataService;
import com.workflow.form.FormDefinitionService;
import com.workflow.persistence.mapper.ReturnRouteStateMapper;
import com.workflow.runtime.recall.RecallRecordStore;
import com.workflow.runtime.recall.RecallService;
import com.workflow.recovery.RecoveryOrchestrator;
import com.workflow.resolver.BatchTaskApprovalService;
import com.workflow.resolver.CommandResolver;
import com.workflow.resolver.CommandSubmitter;
import com.workflow.resolver.DefaultCommandResolver;
import com.workflow.resolver.MyBatisTaskRouteRepository;
import com.workflow.resolver.RedisRouteIndex;
import com.workflow.resolver.AsyncRouteIndex;
import com.workflow.resolver.RouteIndex;
import com.workflow.resolver.TaskRouteRepository;
import com.workflow.runtime.cache.ExecutionTokenCache;
import com.workflow.runtime.cache.L1ExecutionTokenCache;
import com.workflow.runtime.cache.PendingChangeStore;
import com.workflow.runtime.cache.NodeStateContainerManager;
import com.workflow.runtime.token.DefaultExecutionTokenManager;
import com.workflow.runtime.token.ExecutionTokenManager;
import com.workflow.runtime.token.ExecutionTokenRepository;
import com.workflow.runtime.token.MyBatisExecutionTokenRepository;
import com.workflow.runtime.applier.DefaultPlannedActionApplier;
import com.workflow.runtime.applier.PlannedActionApplier;
import com.workflow.runtime.kernel.DefaultWorkflowKernel;
import com.workflow.runtime.kernel.KernelCommandSubmitter;
import com.workflow.runtime.kernel.RuntimeOverrideLoader;
import com.workflow.runtime.kernel.WorkflowKernel;
import com.workflow.runtime.metrics.EngineMetrics;
import com.workflow.runtime.metrics.EngineMetricsReporter;
import com.workflow.runtime.node.ApprovalNodeExecutor;
import com.workflow.runtime.node.AutomaticHandlerRegistry;
import com.workflow.runtime.node.AutomaticNodeExecutor;
import com.workflow.runtime.node.AutomaticNodeHandler;
import com.workflow.runtime.node.JavaTaskHandler;
import com.workflow.runtime.node.DefinitionScopedNodeExecutorRouter;
import com.workflow.runtime.node.EndNodeExecutor;
import com.workflow.runtime.node.NodeDefinitionProvider;
import com.workflow.runtime.node.NodeExecutorResolver;
import com.workflow.runtime.node.StartNodeExecutor;
import com.workflow.runtime.ownership.ModuloShardOwnership;
import com.workflow.runtime.ownership.ShardOwnership;
import com.workflow.runtime.worker.SerialShardExecutor;
import com.workflow.runtime.planner.ApprovalPlanner;
import com.workflow.runtime.planner.Planner;
import com.workflow.runtime.planner.strategy.CountersignStrategy;
import com.workflow.runtime.planner.strategy.GatewayStrategy;
import com.workflow.runtime.planner.strategy.OrSignStrategy;
import com.workflow.runtime.planner.strategy.SignStrategy;
import com.workflow.runtime.state.MyBatisNodeStateRepository;
import com.workflow.runtime.state.NodeStateRepository;
import com.workflow.wal.FileWalRepository;
import com.workflow.wal.WalGroupCommitDispatcher;
import com.workflow.wal.WalRepository;
import com.workflow.writebuffer.MyBatisStorageSink;
import com.workflow.writebuffer.StorageSink;
import com.workflow.writebuffer.WriteBuffer;
import com.workflow.writebuffer.DurableCommitter;
import com.workflow.writebuffer.MySqlGroupCommitter;
import com.workflow.writebuffer.AsyncPipelineCommitter;
import com.workflow.event.EventDispatcher;
import com.workflow.event.SubProcessCompletionListener;
import com.workflow.runtime.subprocess.SubProcessCoordinator;
import com.workflow.runtime.subprocess.SubProcessResolverRegistry;
import tools.jackson.databind.ObjectMapper;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
import org.springframework.core.Ordered;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.apache.ibatis.plugin.Interceptor;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.nio.file.Path;

import com.zaxxer.hikari.HikariDataSource;
import java.util.Set;
import java.util.HashSet;
import com.workflow.resolver.InMemoryRouteIndex;
import java.util.Locale;
import com.workflow.infra.redis.RedisAsyncWriter;
import com.workflow.runtime.cache.PendingTaskFeed;
import com.workflow.runtime.ownership.NodeHeartbeatService;
import com.workflow.persistence.mapper.NodeHeartbeatMapper;
import java.net.InetAddress;
import java.net.UnknownHostException;
import com.workflow.persistence.mapper.ActivationIntentMapper;
import com.workflow.runtime.ownership.LocalOwnedIdAllocator;
import com.workflow.runtime.kernel.AsyncContinuationRecovery;


/**
 * 流程引擎 Bean 装配配置。
 * <p>
 * 设计原则：
 * - 全部使用 MyBatis + MySQL，无 InMemory 回退。
 * - 生产环境和测试环境使用相同的持久化路径。
 * - ProcessDefinitionRegistry 是内存缓存（编译制品不可变，启动时从 DB 加载），不是 DB 回退。
 * - IdempotencyStore 和 RouteIndex 需要外部提供（Redis 实现），未配置时启动失败。
 */
@Configuration
public class WorkflowEngineConfiguration {

    @Bean
    /** 方法说明：创建自动节点 Java 处理器注册中心，自动汇聚 Spring Bean、Java ServiceLoader SPI 与 CLASS 包白名单。 */
    public AutomaticHandlerRegistry automaticHandlerRegistry(
            Map<String, AutomaticNodeHandler> lowLevelBeans,
            Map<String, JavaTaskHandler> javaTaskBeans,
            @Value("${workflow.automatic.allowed-class-packages:}") String allowedClassPackagesRaw) {
        List<String> allowedPackages = (allowedClassPackagesRaw == null || allowedClassPackagesRaw.isBlank())
                ? List.of()
                : List.of(allowedClassPackagesRaw.split(","));
        return AutomaticHandlerRegistry.createWithDiscovery(
                lowLevelBeans,
                javaTaskBeans,
                allowedPackages,
                Thread.currentThread().getContextClassLoader());
    }

    @Bean
    /** 方法说明：创建自动节点执行器，由 AutomaticHandlerRegistry 统一解析 Bean / SPI / 白名单 Class 处理器。 */
    public AutomaticNodeExecutor automaticNodeExecutor(AutomaticHandlerRegistry automaticHandlerRegistry) {
        return new AutomaticNodeExecutor(automaticHandlerRegistry);
    }

    /** 方法说明：兼容无参构造调用路径（默认空注册表，未注册处理器时 fail-closed）。 */
    public AutomaticNodeExecutor automaticNodeExecutor() {
        return new AutomaticNodeExecutor(Map.of());
    }

    @Bean
    /** 方法说明：创建 Snowflake ID 生成器。 */
    public SnowflakeGenerator snowflakeGenerator() {
        return new SnowflakeGenerator();
    }

    @Bean
    /** 方法说明：创建基于配置取模的静态分片归属，不依赖外部协调组件。
     * nodeId 同时复用为 Snowflake workerId，启动即校验取值范围，避免运行期首次生成 ID 才暴露配置错误。 */
    public ShardOwnership shardOwnership(
            @Value("${workflow.shard-count:4096}") int shardCount,
            @Value("${workflow.node-id:0}") int nodeId,
            @Value("${workflow.node-count:1}") int nodeCount) {
        int maxWorkerId = (1 << Constants.WORKER_ID_BITS) - 1;
        if (nodeId < 0 || nodeId > maxWorkerId) {
            throw new IllegalStateException(
                    "workflow.node-id 必须在 0.." + maxWorkerId + " 之间（Snowflake workerId 位宽 12 限制），实际=" + nodeId);
        }
        org.slf4j.LoggerFactory.getLogger(WorkflowEngineConfiguration.class)
                .info("节点身份初始化 nodeId={} nodeCount={} shardCount={}（nodeId 同时作为 Snowflake workerId）",
                        nodeId, nodeCount, shardCount);
        return new ModuloShardOwnership(shardCount, nodeId, nodeCount);
    }

    @Bean(destroyMethod = "close")
    /**方法说明：创建固定线程池承载分片内串行命令队列。 */
    public SerialShardExecutor serialShardExecutor(
            ShardOwnership ownership,
            @Value("${workflow.worker-count:10}") int workerCount,
            @Value("${workflow.command-queue-capacity:1000}") int queueCapacity,
            @Value("${workflow.instance-command-quota:32}") int instanceCommandQuota,
            EngineMetrics metrics) {
        return new SerialShardExecutor(ownership, Math.max(1, workerCount), queueCapacity, instanceCommandQuota, metrics);
    }

    @Bean
    /** 方法说明：创建流程定义注册中心（内存缓存，启动时由 Bootstrap 从 DB 加载；
     * 缓存淘汰后由 DB 兜底加载器恢复，保证历史实例定义永远可执行）。 */
    public ProcessDefinitionRegistry processDefinitionRegistry(
            ProcessDefinitionRepository definitionRepository,
            JsonDefinitionCompiler compiler) {
        InMemoryProcessDefinitionRegistry registry = new InMemoryProcessDefinitionRegistry(compiler);
        registry.setFallbackLoader((processDefId, version) ->
                definitionRepository.findById(processDefId)
                        .filter(entity -> entity.getVersion() == version)
                        .filter(entity -> entity.getStatus() != 2)
                        .map(entity -> compiler.compileArtifacts(entity.getDefinitionJson()))
                        .orElse(null));
        return registry;
    }

    @Bean
    /**
     *方法说明：创建生产安全默认的操作人白名单策略，空白名单拒绝所有命令。
     */
    public PermissionPolicy permissionPolicy(
            @Value("${workflow.permission.allowed-operator-ids:}") String rawIds) {
        Set<Long> ids = new HashSet<>();
        if (rawIds != null && !rawIds.isBlank()) {
            for (String rawId : rawIds.split(",")) {
                if (!rawId.isBlank()) {
                    ids.add(Long.parseLong(rawId.trim()));
                }
            }
        }
        return new AllowListPermissionPolicy(ids);
    }

    @Bean
    /** 方法说明：创建单跳委托规则解析器（默认系统时区，与数据库 DATETIME 及控制台输入一致）。 */
    public DelegationResolver delegationResolver(DelegationRuleRepository delegationRuleRepository) {
        return new DelegationResolver(delegationRuleRepository);
    }

    @Bean
    /** 方法说明：创建审批 Planner。 */
    public Planner approvalPlanner() {
        Map<SignStrategyType, SignStrategy> strategies = Map.of(
                SignStrategyType.COUNTERSIGN, new CountersignStrategy(),
                SignStrategyType.OR_SIGN, new OrSignStrategy(),
                SignStrategyType.GATEWAY, new GatewayStrategy(state -> {
                    throw new IllegalStateException("No GatewayConditionEvaluator configured");
                }));
        return new ApprovalPlanner(strategies);
    }

    @Bean
    /** 方法说明：创建默认 PlannedActionApplier。 */
    public PlannedActionApplier defaultPlannedActionApplier() {
        return new DefaultPlannedActionApplier();
    }

    @Bean
    /** 方法说明：创建节点定义提供者（fail-fast 兜底，生产链路由命令上下文注入按定义作用域的提供者）。 */
    public NodeDefinitionProvider nodeDefinitionProvider(ProcessDefinitionRegistry registry) {
        return nodeDefKey -> {
            throw new IllegalArgumentException("NodeDefinitionProvider not configured for key=" + nodeDefKey);
        };
    }

    @Bean
    /** 方法说明：创建审批节点执行器（任务 ID 由 Snowflake 生成，CPU-only 无 IO）。
     * workerId 必须使用本节点 nodeId：多节点部署时同毫秒并发生成才会落在不同 ID 空间，避免主键碰撞。 */
    public ApprovalNodeExecutor approvalNodeExecutor(
            Planner planner,
            PlannedActionApplier applier,
            NodeDefinitionProvider nodeDefinitionProvider,
            SnowflakeGenerator snowflakeGenerator,
            ObjectMapper objectMapper,
            DelegationResolver delegationResolver,
            @Value("${workflow.node-id:0}") int nodeId) {
        ApprovalNodeExecutor executor = new ApprovalNodeExecutor(planner, applier, nodeDefinitionProvider,
                () -> snowflakeGenerator.next(nodeId), objectMapper);
        executor.setDelegationResolver(delegationResolver);
        return executor;
    }

    /**
     * 兼容旧测试和扩展方通过反射调用的四参数工厂，生产装配使用上面的 Spring Bean 方法。
     * 单节点默认 workerId=0；多节点请使用带 nodeId 的 Bean 装配。
     */
    public ApprovalNodeExecutor approvalNodeExecutor(
            Planner planner,
            PlannedActionApplier applier,
            NodeDefinitionProvider nodeDefinitionProvider,
            SnowflakeGenerator snowflakeGenerator) {
        ApprovalNodeExecutor executor = new ApprovalNodeExecutor(planner, applier, nodeDefinitionProvider,
                () -> snowflakeGenerator.next(0),
                tools.jackson.databind.json.JsonMapper.builder().findAndAddModules().build());
        return executor;
    }

    @Bean
    /** 方法说明：创建起始节点执行器（注入任务 ID 生成器以支持退回至开始节点时生成发起人待办任务）。 */
    public StartNodeExecutor startNodeExecutor(
            NodeDefinitionProvider nodeDefinitionProvider,
            SnowflakeGenerator snowflakeGenerator,
            @Value("${workflow.node-id:0}") int nodeId) {
        return new StartNodeExecutor(nodeDefinitionProvider, null, () -> snowflakeGenerator.next(nodeId));
    }

    /** 兼容旧测试和扩展方调用的单参数工厂方法（不带退回开始节点任务生成器）。 */
    public StartNodeExecutor startNodeExecutor(NodeDefinitionProvider nodeDefinitionProvider) {
        return new StartNodeExecutor(nodeDefinitionProvider);
    }

    @Bean
    /** 方法说明：创建终止节点执行器（默认终态 VOIDED）。 */
    public EndNodeExecutor endNodeExecutor() {
        return new EndNodeExecutor();
    }

    @Bean
    /** 方法说明：创建按编译制品作用域路由的节点执行器（生产主入口）。 */
    public DefinitionScopedNodeExecutorRouter definitionScopedNodeExecutorRouter(
            ApprovalNodeExecutor approvalNodeExecutor,
            StartNodeExecutor startNodeExecutor,
            EndNodeExecutor endNodeExecutor,
            AutomaticNodeExecutor automaticNodeExecutor) {
        return new DefinitionScopedNodeExecutorRouter(
                approvalNodeExecutor, startNodeExecutor, endNodeExecutor, approvalNodeExecutor, automaticNodeExecutor);
    }

    /**
     * 方法说明：兼容没有自动节点处理器的单元测试装配路径。
     */
    public DefinitionScopedNodeExecutorRouter definitionScopedNodeExecutorRouter(
            ApprovalNodeExecutor approvalNodeExecutor,
            StartNodeExecutor startNodeExecutor,
            EndNodeExecutor endNodeExecutor) {
        return new DefinitionScopedNodeExecutorRouter(
                approvalNodeExecutor, startNodeExecutor, endNodeExecutor, approvalNodeExecutor);
    }

    @Bean
    /** 方法说明：创建 Workflow Kernel 调度器；若容器中存在自定义 NodeExecutorResolver，
     *  它优先于默认的 NodeType 路由，返回 null 时回退 DefinitionScopedNodeExecutorRouter。 */
    public WorkflowKernel workflowKernel(
            DefinitionScopedNodeExecutorRouter nodeExecutor,
            ExecutionTokenManager executionTokenManager,
            ObjectProvider<NodeExecutorResolver> customNodeExecutorResolver,
            ObjectProvider<ExecutionTokenRepository> executionTokenRepositoryProvider) {
        DefaultWorkflowKernel kernel = new DefaultWorkflowKernel(
                nodeExecutor, customNodeExecutorResolver.getIfAvailable(), executionTokenManager, null);
        ExecutionTokenRepository tokenRepository = executionTokenRepositoryProvider.getIfAvailable();
        if (tokenRepository != null) {
            kernel.setExecutionTokenRepository(tokenRepository);
        }
        return kernel;
    }

    /** 方法说明：兼容测试与三参数调用路径。 */
    public WorkflowKernel workflowKernel(
            DefinitionScopedNodeExecutorRouter nodeExecutor,
            ExecutionTokenManager executionTokenManager,
            ObjectProvider<NodeExecutorResolver> customNodeExecutorResolver) {
        return new DefaultWorkflowKernel(
                nodeExecutor, customNodeExecutorResolver.getIfAvailable(), executionTokenManager, null);
    }

    /** 方法说明：兼容测试与未注册自定义解析器的装配路径。 */
    public WorkflowKernel workflowKernel(
            DefinitionScopedNodeExecutorRouter nodeExecutor,
            ExecutionTokenManager executionTokenManager) {
        return new DefaultWorkflowKernel(nodeExecutor, null, executionTokenManager, null);
    }

    @Bean
    /** 方法说明：创建 Token 管理器（fork/子流程派生的 Token ID 由本节点 nodeId 生成，
     * 多节点部署时避免同毫秒碰撞）。 */
    public ExecutionTokenManager executionTokenManager(
            SnowflakeGenerator snowflakeGenerator,
            @Value("${workflow.node-id:0}") int nodeId) {
        return new DefaultExecutionTokenManager(() -> snowflakeGenerator.next(nodeId));
    }

    @Bean
    /** 方法说明：创建 L1 Token LRU 缓存。 */
    public ExecutionTokenCache executionTokenCache(
            @Value("${workflow.token-cache-entries:${workflow.execution-cache-entries:200000}}") int maxEntries) {
        return new L1ExecutionTokenCache(Math.max(1, maxEntries));
    }

    /**
     * 方法说明：无参版本，供单元测试与无配置上下文使用默认容量。
     */
    public ExecutionTokenCache executionTokenCache() {
        return new L1ExecutionTokenCache(200_000);
    }

    @Bean
    /** 方法说明：创建 MyBatis Token 仓库。 */
    public ExecutionTokenRepository executionTokenRepository(
            ExecutionTokenMapper mapper,
            ObjectMapper objectMapper) {
        return new MyBatisExecutionTokenRepository(mapper, objectMapper);
    }

    @Bean(destroyMethod = "close")
    /** 方法说明：创建本地优先、异步刷新 Redis 的任务路由索引，避免 Redis RTT 占用流程 Worker。
     * 单节点部署开启 route-index-local-only=true 时省略 Redis 客户端（无 Lettuce 连接、
     * 无重连告警、无 Redis 可用性依赖），热点由本地 LRU 承担、未命中回退 DB；
     * 多节点部署必须保持默认 false（Redis 是跨节点共享索引源）。 */
    public AsyncRouteIndex redisRouteIndex(
            StringRedisTemplate redisTemplate,
            RedisAsyncWriter redisAsyncWriter,
            @Value("${workflow.route-index-local-cache-max-entries:100000}") long maxEntries,
            @Value("${workflow.route-index-local-cache-ttl-ms:1800000}") long ttlMs,
            @Value("${workflow.route-index-update-threads:1}") int workerCount,
            @Value("${workflow.route-index-update-queue-capacity:10000}") int queueCapacity,
            @Value("${workflow.route-index-local-only:false}") boolean localOnly,
            EngineMetrics metrics) {
        // 单节点/本地模式不创建 Redis 路由索引，热点由本地 LRU 承担
        if (localOnly) {
            return new AsyncRouteIndex(
                    new InMemoryRouteIndex(),
                    Math.max(1L, maxEntries),
                    Duration.ofMillis(Math.max(1L, ttlMs)),
                    Math.max(1, workerCount),
                    Math.max(1, queueCapacity), metrics, null);
        }
        return new AsyncRouteIndex(
                new RedisRouteIndex(redisTemplate),
                Math.max(1L, maxEntries),
                Duration.ofMillis(Math.max(1L, ttlMs)),
                Math.max(1, workerCount),
                Math.max(1, queueCapacity), metrics, redisAsyncWriter);
    }


    @Bean
    /** 方法说明：内存待办任务源——激活登记、完成移除，任务流消费零落库延迟读取。 */
    public PendingTaskFeed pendingTaskFeed() {
        return new PendingTaskFeed();
    }

    @Bean(destroyMethod = "close")
    /** 方法说明：独立连接的 Redis 异步写器，供路由索引与幂等结果副本批量落 Redis
     * （fire-and-forget；共享连接在命令并发下实测被串行化，独立连接保持微秒级分发）。 */
    public RedisAsyncWriter redisAsyncWriter(
            org.springframework.boot.data.redis.autoconfigure.DataRedisProperties redisProperties) {
        return new RedisAsyncWriter(redisProperties);
    }

    @Bean(destroyMethod = "close")
    /** 方法说明：创建本地优先幂等存储：进程内 L2 缓存 + Redis 跨节点事实源；
     * 结果固化走异步批量写者，命令热路径只保留一次 Redis 原子抢占。 */
    public IdempotencyStore redisIdempotencyStore(
            StringRedisTemplate redisTemplate,
            ObjectMapper objectMapper,
            RedisAsyncWriter redisAsyncWriter,
            @Value("${workflow.idempotency-local-entries:100000}") int maxLocalEntries,
            @Value("${workflow.idempotency-local-ttl-minutes:10}") long localTtlMinutes,
            @Value("${workflow.idempotency-write-queue-capacity:10000}") int writeQueueCapacity) {
        return new LocalFirstIdempotencyStore(
                new RedisIdempotencyStore(redisTemplate, objectMapper),
                Math.max(1, maxLocalEntries),
                Duration.ofMinutes(Math.max(1, localTtlMinutes)),
                Math.max(1, writeQueueCapacity),
                redisAsyncWriter,
                objectMapper);
    }

    @Bean
    /** 方法说明：创建事务模板，供 WAL、存储落库和任务领取使用同一事务边界。 */
    public TransactionTemplate transactionTemplate(org.springframework.transaction.PlatformTransactionManager transactionManager) {
        return new TransactionTemplate(transactionManager);
    }

    @Bean
    /** 方法说明：注册 MyBatis SQL 归因插件，统计 mapped SQL 调用而不改变执行计划和事务语义。 */
    public Interceptor myBatisSqlMetricsInterceptor(EngineMetrics metrics) {
        return new MyBatisSqlMetricsInterceptor(metrics);
    }

    @Bean
    /** 方法说明：创建 MyBatis 流程实例仓库（实例、当前节点、流转记录）。 */
    public WorkflowInstanceRepository workflowInstanceRepository(
            WorkflowInstanceMapper mapper,
            ObjectMapper objectMapper) {
        return new MyBatisWorkflowInstanceRepository(mapper, objectMapper);
    }

    @Bean
    /** 方法说明：创建带默认 TTL 的幂等保护器（需外部提供 IdempotencyStore）。 */
    public IdempotencyGuard idempotencyGuard(IdempotencyStore store) {
        return new IdempotencyGuard(store, Duration.ofMinutes(30));
    }

    @Bean
    /** 方法说明：创建短窗口请求指纹防抖存储（单节点模式直接使用有界内存，仅多节点集群才启用 Redis SET NX）。 */
    public RequestDeduplicationStore requestDeduplicationStore(
            ObjectProvider<StringRedisTemplate> redisTemplateProvider,
            @Value("${workflow.node-count:1}") int nodeCount,
            @Value("${workflow.route-index-local-only:false}") boolean localOnly,
            @Value("${workflow.request-dedup-max-entries:100000}") int maxEntries,
            @Value("${workflow.request-dedup-window-ms:2000}") long windowMs) {
        Duration maxTtl = Duration.ofMillis(Math.max(10_000L, windowMs * 5));
        InMemoryRequestDeduplicationStore local =
                new InMemoryRequestDeduplicationStore(maxEntries, maxTtl);
        // 单节点或本地模式使用内存防重；多节点且 Redis 可用时启用跨节点防重
        if (nodeCount <= 1 || localOnly) {
            return local;
        }
        StringRedisTemplate redisTemplate = redisTemplateProvider.getIfAvailable();
        return redisTemplate == null ? local : new RedisRequestDeduplicationStore(redisTemplate, local);
    }

    @Bean
    @ConditionalOnProperty(name = "workflow.request-dedup-enabled", havingValue = "true", matchIfMissing = true)
    /** 方法说明：注册 2 秒请求指纹防抖过滤器，在 Controller 之前拦截 /api/* 下的重复写请求。 */
    public FilterRegistrationBean<RequestDeduplicationFilter> requestDeduplicationFilter(
            RequestDeduplicationStore store,
            ObjectMapper objectMapper,
            @Value("${workflow.request-dedup-window-ms:2000}") long windowMs) {
        FilterRegistrationBean<RequestDeduplicationFilter> registration = new FilterRegistrationBean<>();
        registration.setFilter(new RequestDeduplicationFilter(
                store, Duration.ofMillis(Math.max(1L, windowMs)), objectMapper));
        registration.addUrlPatterns("/api/*");
        registration.setOrder(Ordered.HIGHEST_PRECEDENCE + 20);
        return registration;
    }

    @Bean
    /** 方法说明：最先建立租户上下文，后续幂等、控制器和 MyBatis 查询均在同一租户作用域内执行。 */
    public FilterRegistrationBean<TenantContextFilter> tenantContextFilter(ObjectMapper objectMapper) {
        FilterRegistrationBean<TenantContextFilter> registration = new FilterRegistrationBean<>();
        registration.setFilter(new TenantContextFilter(objectMapper));
        registration.addUrlPatterns("/api/*");
        registration.setOrder(Ordered.HIGHEST_PRECEDENCE);
        return registration;
    }

    @Bean
    /** 方法说明：创建后台任务仓库，事务内 CAS 领取到期任务（无锁快照读 + status 条件抢占）。 */
    public ScheduledJobRepository scheduledJobRepository(
            ScheduledJobMapper mapper,
            TransactionTemplate transactionTemplate) {
        return new MyBatisScheduledJobRepository(mapper, transactionTemplate);
    }

    @Bean(destroyMethod = "close")
    /** 方法说明：创建节点心跳服务并启动——同一 nodeId 双实例检测（fail-fast），
     * 防止两进程同时消费同一分片（重复建任务/WAL 双写）。宕机后心跳过期可被新实例接管。 */
    public NodeHeartbeatService nodeHeartbeatService(
            NodeHeartbeatMapper heartbeatMapper,
            ShardOwnership ownership,
            @Value("${workflow.node-heartbeat-lease-seconds:30}") long leaseSeconds,
            @Value("${workflow.node-heartbeat-interval-seconds:10}") long intervalSeconds) {
        // 节点标识取主机名与进程号，主机名解析失败时退化为进程号
        String nodeInfo;
        try {
            nodeInfo = InetAddress.getLocalHost().getHostName() + ":" + ProcessHandle.current().pid();
        } catch (UnknownHostException error) {
            nodeInfo = "pid:" + ProcessHandle.current().pid();
        }
        NodeHeartbeatService service =
                new NodeHeartbeatService(
                        heartbeatMapper, ownership.nodeId(), nodeInfo, leaseSeconds, intervalSeconds);
        service.start();
        return service;
    }

    @Bean(destroyMethod = "close")
    /** 方法说明：创建统一后台任务调度器（超时/重试/补偿），启动后持续轮询到期任务；
     * 领取租约用于回收"节点领取后崩溃"的 RUNNING 残留（重置重调度）。 */
    public JobScheduler jobScheduler(
            ScheduledJobRepository repository,
            CommandResolver commandResolver,
            ObjectMapper objectMapper,
            ShardOwnership shardOwnership,
            @Value("${workflow.job-claim-lease-seconds:300}") long claimLeaseSeconds) {
        JobScheduler scheduler = new JobScheduler(repository, Map.of(
                "TIMEOUT", new TimeoutJobHandler(commandResolver, objectMapper)), claimLeaseSeconds);
        // 多节点：只执行本节点归属实例的超时任务，避免命令被 WF-3102 拒绝后重试耗尽丢超时
        scheduler.setOwnershipFilter(shardOwnership, objectMapper);
        scheduler.start();
        return scheduler;
    }

    @Bean
    /** 方法说明：创建 MyBatis 任务路由仓库。 */
    public TaskRouteRepository taskRouteRepository(TaskInstanceMapper mapper) {
        return new MyBatisTaskRouteRepository(mapper);
    }

    @Bean
    /** 方法说明：创建生产 NodeState 恢复仓库，连续审批必须读取完整任务聚合而非空状态。 */
    public NodeStateRepository nodeStateRepository(NodeAggregateMapper nodeAggregateMapper,
                                                   TaskInstanceMapper taskInstanceMapper,
                                                   TaskRelationMapper taskRelationMapper) {
        return new MyBatisNodeStateRepository(nodeAggregateMapper, taskInstanceMapper, taskRelationMapper);
    }

    @Bean
    /** 方法说明：创建 MyBatis StorageSink（异步批量落库适配器）。 */
    public StorageSink myBatisStorageSink(
            TransactionTemplate transactionTemplate,
            org.springframework.transaction.PlatformTransactionManager transactionManager,
            TaskInstanceMapper taskMapper,
            NodeAggregateMapper nodeMapper,
            AuditLogMapper auditMapper,
            FormVariableMapper variableMapper,
            PendingChangeMapper pendingMapper,
            ShardFlushOffsetMapper offsetMapper,
            DeadLetterMapper deadLetterMapper,
            InstanceFlagMapper instanceFlagMapper,
            JoinArrivalMapper joinArrivalMapper,
            TaskRelationMapper taskRelationMapper,
            WorkflowInstanceMapper workflowInstanceMapper,
            ObjectMapper objectMapper,
            EventOutboxMapper eventOutboxMapper,
            ScheduledJobMapper scheduledJobMapper,
            ExecutionTokenMapper executionTokenMapper,
            SubProcessRelationMapper subProcessRelationMapper,
            ActivationIntentMapper activationIntentMapper,
            ForkGroupMapper forkGroupMapper,
            ActionRecallRecordMapper actionRecallRecordMapper,
            NodeDesignationMapper nodeDesignationMapper,
            ReturnRouteStateMapper returnRouteStateMapper,
            FormDataMapper formDataMapper,
            EngineMetrics metrics) {
        MyBatisStorageSink sink = new MyBatisStorageSink(transactionTemplate, taskMapper, nodeMapper, auditMapper,
                variableMapper, pendingMapper, offsetMapper, deadLetterMapper, instanceFlagMapper,
                joinArrivalMapper, taskRelationMapper, workflowInstanceMapper, objectMapper,
                eventOutboxMapper, scheduledJobMapper, executionTokenMapper, subProcessRelationMapper);
        sink.setEngineMetrics(metrics);
        sink.setTransactionManager(transactionManager);
        // 激活意图与决策单元同事务落库（activation_intent 表），异步驱动/恢复扫描据此续跑
        sink.setActivationIntentMapper(activationIntentMapper);
        // 网关 fork 组配额与 Token 快照同批落库，重启后 Join 才能按实际分支数继续汇聚
        sink.setForkGroupMapper(forkGroupMapper);
        // 动作级撤回台账与业务变更同批异步落库，热路径零同步 SQL
        sink.setActionRecallRecordMapper(actionRecallRecordMapper);
        // 动态指派与退回路由状态随业务变更同批落库
        sink.setNodeDesignationMapper(nodeDesignationMapper);
        sink.setReturnRouteStateMapper(returnRouteStateMapper);
        // 温层表单数据修订随同一事务批量提交并按单调 LSN 推进 head 指针
        sink.setFormDataMapper(formDataMapper);
        return sink;
    }

    @Bean
    /** 方法说明：创建表单定义建模服务（版本化、发布不可变、编译期校验）。 */
    public FormDefinitionService formDefinitionService(
            FormDefinitionMapper formDefinitionMapper,
            SnowflakeGenerator snowflakeGenerator,
            ObjectMapper objectMapper,
            @Value("${workflow.node-id:0}") int nodeId) {
        return new FormDefinitionService(formDefinitionMapper, () -> snowflakeGenerator.next(nodeId), objectMapper);
    }

    @Bean
    /** 方法说明：创建表单数据温层修订服务（Stage-then-WAL + PendingChangeStore 叠加）。 */
    public FormDataService formDataService(
            FormDataMapper formDataMapper,
            PendingChangeStore pendingChangeStore,
            SnowflakeGenerator snowflakeGenerator,
            ObjectMapper objectMapper,
            @Value("${workflow.node-id:0}") int nodeId) {
        return new FormDataService(formDataMapper, pendingChangeStore, () -> snowflakeGenerator.next(nodeId), objectMapper);
    }

    @Bean(destroyMethod = "close")
    /** 方法说明：创建最终生产提交器，按通道聚合后以 MySQL 事务提交作为 ACK 边界。 */
    public DurableCommitter durableCommitter(
            StorageSink storageSink,
            WalGroupCommitDispatcher walDispatcher,
            WriteBuffer writeBuffer,
            PendingChangeStore pendingChangeStore,
            SnowflakeGenerator snowflakeGenerator,
            EngineMetrics metrics,
            @Value("${workflow.storage-commit-channel-count:4}") int channelCount,
            @Value("${workflow.storage-commit-queue-capacity:2000}") int queueCapacity,
            @Value("${workflow.storage-commit-batch-size:200}") int batchSize,
            @Value("${workflow.storage-commit-linger-ms:20}") long lingerMs,
            @Value("${workflow.storage-commit-batching-mode:PER_CHANNEL}") String batchingMode,
            @Value("${workflow.storage-commit-batch-workers:4}") int batchWorkers,
            @Value("${workflow.storage-commit-max-channels-per-batch:2}") int maxChannelsPerBatch,
            @Value("${workflow.node-id:0}") int nodeId,
            @Value("${workflow.storage-ack-mode:ASYNC}") String ackMode) {
        // ASYNC 模式走异步流水线提交器；其余模式走 MySQL 分组提交并校验批量模式配置
        if ("ASYNC".equalsIgnoreCase(ackMode)) {
            return new AsyncPipelineCommitter(walDispatcher, writeBuffer,
                    () -> snowflakeGenerator.next(nodeId), metrics, pendingChangeStore);
        }
        MySqlGroupCommitter.BatchingMode selectedMode;
        try {
            selectedMode = MySqlGroupCommitter.BatchingMode.valueOf(
                    batchingMode == null ? "PER_CHANNEL" : batchingMode.trim().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException invalidMode) {
            throw new IllegalArgumentException("Unsupported workflow.storage-commit-batching-mode=" + batchingMode,
                    invalidMode);
        }
        return new MySqlGroupCommitter(storageSink, () -> snowflakeGenerator.next(nodeId),
                channelCount, queueCapacity, batchSize, Duration.ofMillis(Math.max(0, lingerMs)), metrics,
                selectedMode, batchWorkers, maxChannelsPerBatch);
    }

    @Bean(destroyMethod = "close")
    /** 方法说明：创建本地文件 WAL；MySQL pending_change 仅由异步 Sink 保存镜像。 */
    public FileWalRepository walRepository(
            ObjectMapper objectMapper,
            SnowflakeGenerator snowflakeGenerator,
            @Value("${workflow.wal-directory:./data/wal}") String walDirectory,
            @Value("${workflow.node-id:0}") int nodeId,
            @Value("${workflow.wal-channel-count:1}") int channelCount,
            @Value("${workflow.wal-max-bytes:107374182400}") long maxWalBytes,
            @Value("${workflow.wal-min-free-bytes:10737418240}") long minFreeBytes) {
        return new FileWalRepository(Path.of(walDirectory), Constants.SHARD_COUNT,
                Math.max(1, channelCount), objectMapper, () -> snowflakeGenerator.next(nodeId),
                maxWalBytes, minFreeBytes);
    }


    @Bean
    /** 方法说明：创建按配置并行度运行的 WAL Group Commit 分发器，默认与 16 Worker 对齐。 */
    public WalGroupCommitDispatcher walGroupCommitDispatcher(
            WalRepository walRepository,
            EngineMetrics metrics,
            @Value("${workflow.wal-channel-count:1}") int channelCount,
            @Value("${workflow.wal-batch-size:200}") int batchSize,
            @Value("${workflow.wal-linger-ms:2}") long lingerMs) {
        return WalGroupCommitDispatcher.inMemory(
                walRepository, Math.max(1, channelCount), Math.max(1, batchSize),
                Duration.ofMillis(Math.max(0, lingerMs)), metrics);
    }

    @Bean(initMethod = "recover")
    /** 方法说明：创建启动恢复编排器，重放未落库 WAL 并重建 Join 半汇聚/fork 组/撤回台账状态。 */
    public RecoveryOrchestrator recoveryOrchestrator(
            WalRepository walRepository,
            StorageSink storageSink,
            WriteBuffer writeBuffer,
            PendingChangeStore pendingChangeStore,
            RecallRecordStore recallRecordStore,
            JoinArrivalMapper joinArrivalMapper,
            ForkGroupMapper forkGroupMapper,
            WorkflowKernel kernel,
            EngineMetrics metrics,
            ExecutionTokenRepository executionTokenRepository,
            @Value("${workflow.fork-group-retention-days:7}") int forkGroupRetentionDays) {
        RecoveryOrchestrator orchestrator = new RecoveryOrchestrator(
                walRepository, storageSink, writeBuffer, joinArrivalMapper, kernel, metrics,
                executionTokenRepository);
        orchestrator.setForkGroupMapper(forkGroupMapper);
        orchestrator.setForkGroupRetentionDays(Math.max(1, forkGroupRetentionDays));
        orchestrator.setPendingChangeStore(pendingChangeStore);
        orchestrator.setRecallRecordStore(recallRecordStore);
        return orchestrator;
    }

    @Bean(destroyMethod = "close")
    /** 方法说明：创建异步写缓冲区，批量刷盘到 StorageSink，落库成功后清理运行时状态缓存。 */
    public WriteBuffer writeBuffer(StorageSink storageSink, PendingChangeStore pendingChangeStore,
                                   EngineMetrics metrics,
                                   @Value("${workflow.write-buffer-flush-size:200}") int flushSize,
                                   @Value("${workflow.write-buffer-queue-capacity:1000}") int queueCapacity,
                                   @Value("${workflow.write-buffer-flush-linger-ms:50}") long flushLingerMs,
                                   @Value("${workflow.write-buffer-cross-shard-max-change-sets:32}") int crossShardMaxChangeSets,
                                   @Value("${workflow.write-buffer-cross-shard-max-entities:256}") int crossShardMaxEntities,
                                   @Value("${workflow.write-buffer-cross-shard-linger-ms:50}") long crossShardLingerMs,
                                   @Value("${workflow.write-buffer-cross-shard-enabled:true}") boolean crossShardBatchingEnabled,
                                   @Value("${workflow.write-buffer-cross-shard-concurrency:4}") int crossShardConcurrency,
                                   WalRepository walRepository,
                                   @Value("${workflow.wal-gc-interval-ms:10000}") long walGcIntervalMs) {
        // 将分片批量、跨分片 ChangeSet/实体上限和时间窗口暴露为配置，便于按真实 MySQL
        // 多表事务成本校准；自定义 Sink 不声明支持跨分片时仍保持原分片路径。
        WriteBuffer writeBuffer = new WriteBuffer(storageSink, Math.max(1, flushSize), Math.max(1, queueCapacity),
                pendingChangeStore, metrics, Math.max(1, flushLingerMs), Math.max(1, walGcIntervalMs),
                Math.max(1, crossShardMaxChangeSets), Math.max(1, crossShardMaxEntities),
                Math.max(1, crossShardLingerMs), crossShardBatchingEnabled,
                Math.max(1, crossShardConcurrency));
        writeBuffer.setWalRepository(walRepository);
        return writeBuffer;
    }

    @Bean
    /** 方法说明：创建运行时状态缓存，保存 ACK 后待落库的 ChangeSet。 */
    public PendingChangeStore pendingChangeStore() {
        return new PendingChangeStore();
    }

    @Bean
    /** 方法说明：创建有界实例级节点状态 Holder，命中后避免审批命令重复查询任务表。 */
    public NodeStateContainerManager nodeStateContainerManager(
            @Value("${workflow.state-holder-max-instances:100000}") int maxInstances,
            NodeStateRepository nodeStateRepository,
            PendingChangeStore pendingChangeStore) {
        return new NodeStateContainerManager(maxInstances, nodeStateRepository, pendingChangeStore);
    }

    @Bean
    /** 方法说明：创建无需额外基础设施的运行时指标采集器。 */
    public EngineMetrics engineMetrics() {
        return new EngineMetrics();
    }

    @Bean(destroyMethod = "close")
    /** 方法说明：按需开启性能快照日志，默认关闭以保证生产基线不受观测线程影响。 */
    public EngineMetricsReporter engineMetricsReporter(
            EngineMetrics metrics,
            @Value("${workflow.runtime-metrics-log-interval-ms:0}") long intervalMs) {
        return new EngineMetricsReporter(metrics, intervalMs);
    }

    @Bean
    /** 方法说明：创建强一致查询服务。 */
    public InstanceQueryService instanceQueryService(
            ExecutionTokenRepository executionTokenRepository,
            ExecutionTokenCache executionTokenCache,
            PendingChangeStore pendingChangeStore,
            WorkflowInstanceRepository workflowInstanceRepository,
            NodeStateContainerManager nodeStateContainerManager,
            FormVariableMapper formVariableMapper) {
        InstanceQueryService service = new InstanceQueryService(
                executionTokenRepository, executionTokenCache,
                pendingChangeStore, workflowInstanceRepository, nodeStateContainerManager);
        service.setFormVariableMapper(formVariableMapper);
        return service;
    }

    @Bean(destroyMethod = "close")
    /** 方法说明：创建动作级撤回台账存储（L1 Caffeine + PendingChangeStore + DB 强一致叠加 + 过期记录定期分批清理）。 */
    public RecallRecordStore recallRecordStore(
            PendingChangeStore pendingChangeStore,
            ActionRecallRecordMapper actionRecallRecordMapper,
            ObjectMapper objectMapper,
            @Value("${workflow.recall.recalled-retention-days:7}") long recalledRetentionDays,
            @Value("${workflow.recall.active-retention-days:30}") long activeRetentionDays,
            @Value("${workflow.recall.purge-batch-size:1000}") int purgeBatchSize,
            @Value("${workflow.recall.purge-max-batches:200}") int purgeMaxBatches,
            @Value("${workflow.recall.purge-interval-minutes:5}") long purgeIntervalMinutes,
            @Value("${workflow.recall.purge-time-budget-ms:15000}") long purgeTimeBudgetMs) {
        RecallRecordStore store = new RecallRecordStore(pendingChangeStore, actionRecallRecordMapper, objectMapper);
        if (purgeIntervalMinutes > 0) {
            store.startRetentionCleaner(
                    Duration.ofDays(Math.max(1L, recalledRetentionDays)),
                    Duration.ofDays(Math.max(1L, activeRetentionDays)),
                    Math.max(1, purgeBatchSize),
                    Math.max(1, purgeMaxBatches),
                    Duration.ofMinutes(purgeIntervalMinutes),
                    Duration.ofMillis(Math.max(100L, purgeTimeBudgetMs)));
        }
        return store;
    }

    @Bean
    /** 方法说明：创建动态指派与退回路由运行时覆盖加载器（叠加 DB 与 PendingChangeStore）。 */
    public RuntimeOverrideLoader runtimeOverrideLoader(
            NodeDesignationMapper nodeDesignationMapper,
            ReturnRouteStateMapper returnRouteStateMapper,
            PendingChangeStore pendingChangeStore,
            TaskInstanceMapper taskInstanceMapper,
            WorkflowInstanceRepository workflowInstanceRepository,
            NodeStateContainerManager nodeStateContainerManager,
            ObjectMapper objectMapper) {
        return new RuntimeOverrideLoader(
                nodeDesignationMapper, returnRouteStateMapper, pendingChangeStore,
                taskInstanceMapper, workflowInstanceRepository, nodeStateContainerManager, objectMapper);
    }

    @Bean
    /** 方法说明：创建基于 Kernel、WAL 和 WriteBuffer 的完整命令提交器，按实例定义绑定解析编译制品。 */
    public KernelCommandSubmitter commandSubmitter(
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
            NodeStateRepository nodeStateRepository,
            EngineMetrics metrics,
            DurableCommitter durableCommitter,
            HikariDataSource dataSource,
            NodeStateContainerManager nodeStateContainerManager,
            RouteIndex routeIndex,
            FormVariableMapper formVariableMapper,
            SubProcessCoordinator subProcessCoordinator,
            PendingTaskFeed pendingTaskFeed,
            ActivationIntentMapper activationIntentMapper,
            InstanceFlagMapper instanceFlagMapper,
            RecallRecordStore recallRecordStore,
            RuntimeOverrideLoader runtimeOverrideLoader,
            DelegationResolver delegationResolver,
            TaskInstanceMapper taskInstanceMapper,
            SnowflakeGenerator snowflakeGenerator,
            @Value("${workflow.delegation.strict-task-ownership:false}") boolean strictTaskOwnership,
            @Value("${workflow.node-id:0}") int nodeId,
            com.workflow.form.FormSubmissionCoordinator formSubmissionCoordinator) {
        KernelCommandSubmitter submitter = new KernelCommandSubmitter(kernel, executionTokenRepository, executionTokenCache,
                walDispatcher, writeBuffer, pendingChangeStore,
                processDefinitionRegistry, workflowInstanceRepository, serialShardExecutor, permissionPolicy,
                nodeStateRepository);
        submitter.setEngineMetrics(metrics);
        submitter.setDurableCommitter(durableCommitter);
        submitter.setDatabasePoolPressure(new DatabasePoolPressure(dataSource, 0.90));
        submitter.setNodeStateContainerManager(nodeStateContainerManager);
        submitter.setRouteIndex(routeIndex);
        submitter.setPendingTaskFeed(pendingTaskFeed);
        submitter.setFormVariableMapper(formVariableMapper);
        submitter.setSubProcessCoordinator(subProcessCoordinator);
        // 异步模式（ASYNC）的激活意图 Mapper 与实例异常标志：绑定后决策单元可落意图、
        // 触发后台续跑，重试耗尽时标记实例交管理员处理
        submitter.setActivationIntentMapper(activationIntentMapper);
        submitter.setInstanceFlagMapper(instanceFlagMapper);
        submitter.setRecallRecordStore(recallRecordStore);
        submitter.setRecallRecordIdGenerator(() -> snowflakeGenerator.next(nodeId));
        submitter.setRuntimeOverrideLoader(runtimeOverrideLoader);
        submitter.setDelegationResolver(delegationResolver, taskInstanceMapper);
        submitter.setStrictTaskOwnership(strictTaskOwnership);
        submitter.setFormSubmissionCoordinator(formSubmissionCoordinator);
        return submitter;
    }

    @Bean
    /** 方法说明：创建任务/动作级撤回服务（支持跨节点、跨子流程联动回滚、Join 持久兜底校验及终态复活）。 */
    public RecallService recallService(
            KernelCommandSubmitter submitter,
            RecallRecordStore recallRecordStore,
            SubProcessCoordinator subProcessCoordinator,
            SubProcessRelationMapper subProcessRelationMapper,
            TaskInstanceMapper taskInstanceMapper,
            JoinArrivalMapper joinArrivalMapper,
            PendingChangeStore pendingChangeStore,
            WorkflowKernel workflowKernel,
            FormDataService formDataService,
            SnowflakeGenerator snowflakeGenerator,
            @Value("${workflow.node-id:0}") int nodeId) {
        subProcessCoordinator.setRecallRecordStore(recallRecordStore);
        RecallService service = new RecallService(
                submitter, recallRecordStore, subProcessCoordinator,
                subProcessRelationMapper, taskInstanceMapper, workflowKernel,
                () -> snowflakeGenerator.next(nodeId));
        service.setJoinArrivalMapper(joinArrivalMapper);
        service.setPendingChangeStore(pendingChangeStore);
        service.setFormDataService(formDataService);
        return service;
    }

    @Bean
    /** 方法说明：创建命令解析器。 */
    public CommandResolver commandResolver(
            RouteIndex routeIndex,
            TaskRouteRepository taskRouteRepository,
            CommandSubmitter submitter) {
        return new DefaultCommandResolver(routeIndex, taskRouteRepository, submitter);
    }

    @Bean(destroyMethod = "close")
    /** 方法说明：创建并发安全的批量审批通过/驳回服务（同实例串行 + 跨实例有界并行）。 */
    public BatchTaskApprovalService batchTaskApprovalService(
            CommandResolver commandResolver,
            RouteIndex routeIndex,
            TaskRouteRepository taskRouteRepository) {
        return new BatchTaskApprovalService(commandResolver, routeIndex, taskRouteRepository);
    }

    @Bean
    /** 方法说明：创建 JSON 流程定义编译器。 */
    public JsonDefinitionCompiler jsonDefinitionCompiler() {
        return new JsonDefinitionCompiler();
    }

    @Bean
    /** 方法说明：创建 MyBatis ProcessDefinition 仓库。 */
    public ProcessDefinitionRepository processDefinitionRepository(ProcessDefinitionMapper mapper) {
        return new MyBatisProcessDefinitionRepository(mapper);
    }

    @Bean
    /** 方法说明：创建表单提交协调器（连接表单定义、温层修订、变量投影与三方合并）。 */
    public com.workflow.form.FormSubmissionCoordinator formSubmissionCoordinator(
            FormDefinitionService formDefinitionService,
            FormDataService formDataService) {
        return new com.workflow.form.FormSubmissionCoordinator(formDefinitionService, formDataService);
    }

    @Bean
    /** 方法说明：创建流程定义管理服务（定义 ID 由本节点 nodeId 生成，多节点部署避免碰撞）。 */
    public ProcessDefinitionService processDefinitionService(
            ProcessDefinitionRepository repository,
            ProcessDefinitionRegistry registry,
            JsonDefinitionCompiler compiler,
            SnowflakeGenerator snowflakeGenerator,
            PendingChangeStore pendingChangeStore,
            FormDefinitionService formDefinitionService,
            @Value("${workflow.node-id:0}") int nodeId) {
        ProcessDefinitionService service = new ProcessDefinitionService(
                repository,
                registry,
                compiler,
                () -> snowflakeGenerator.next(nodeId));
        service.setPendingChangeStore(pendingChangeStore);
        service.setFormDefinitionService(formDefinitionService);
        return service;
    }

    @Bean
    /** 方法说明：创建流程定义版本差异对比服务。 */
    public DefinitionVersionDiffService definitionVersionDiffService(
            ProcessDefinitionRepository repository,
            JsonDefinitionCompiler compiler) {
        return new DefinitionVersionDiffService(repository, compiler);
    }

    @Bean
    /** 方法说明：创建在途实例版本升级与变量回填服务（使用 ObjectProvider 注入控制器避免循环依赖）。 */
    public DefinitionUpgradeService definitionUpgradeService(
            DefinitionUpgradeJobMapper jobMapper,
            WorkflowInstanceMapper instanceMapper,
            ProcessDefinitionRepository definitionRepository,
            ProcessDefinitionRegistry definitionRegistry,
            JsonDefinitionCompiler compiler,
            KernelCommandSubmitter submitter,
            FormDefinitionService formDefinitionService,
            FormDataService formDataService,
            SnowflakeGenerator snowflakeGenerator,
            ObjectMapper objectMapper,
            ObjectProvider<ForkGroupMapper> forkGroupMapper,
            ObjectProvider<JoinArrivalMapper> joinArrivalMapper,
            ObjectProvider<SubProcessRelationMapper> subProcessRelationMapper,
            ObjectProvider<ActivationIntentMapper> activationIntentMapper,
            ObjectProvider<ReturnRouteStateMapper> returnRouteStateMapper,
            ObjectProvider<NodeDesignationMapper> nodeDesignationMapper,
            PendingChangeStore pendingChangeStore,
            ObjectProvider<com.workflow.api.controller.TaskQueryController> taskQueryController,
            @Value("${workflow.node-id:0}") int nodeId) {
        DefinitionUpgradeService service = new DefinitionUpgradeService(
                jobMapper, instanceMapper, definitionRepository, definitionRegistry,
                compiler, submitter, formDefinitionService, formDataService,
                () -> snowflakeGenerator.next(nodeId), objectMapper);
        forkGroupMapper.ifAvailable(service::setForkGroupMapper);
        joinArrivalMapper.ifAvailable(service::setJoinArrivalMapper);
        subProcessRelationMapper.ifAvailable(service::setSubProcessRelationMapper);
        activationIntentMapper.ifAvailable(service::setActivationIntentMapper);
        returnRouteStateMapper.ifAvailable(service::setReturnRouteStateMapper);
        nodeDesignationMapper.ifAvailable(service::setNodeDesignationMapper);
        service.setPendingChangeStore(pendingChangeStore);
        taskQueryController.ifAvailable(service::setTaskQueryController);
        return service;
    }

    @Bean
    /** 方法说明：创建流程实例生命周期服务，接入 Kernel 调度、WAL、WriteBuffer 和状态缓存。 */
    public WorkflowInstanceService workflowInstanceService(
            WorkflowInstanceRepository repository,
            SnowflakeGenerator snowflakeGenerator,
            ProcessDefinitionRegistry processDefinitionRegistry,
            ExecutionTokenRepository executionTokenRepository,
            WorkflowKernel kernel,
            WalGroupCommitDispatcher walDispatcher,
            WriteBuffer writeBuffer,
            PendingChangeStore pendingChangeStore,
            SerialShardExecutor serialShardExecutor,
            PermissionPolicy permissionPolicy,
            ExecutionTokenCache executionTokenCache,
            DurableCommitter durableCommitter,
            NodeStateContainerManager nodeStateContainerManager,
            RouteIndex routeIndex,
            EngineMetrics metrics,
            SubProcessCoordinator subProcessCoordinator,
            CommandResolver commandResolver,
            SubProcessRelationMapper subProcessRelationMapper,
            PendingTaskFeed pendingTaskFeed,
            CommandSubmitter commandSubmitter,
            ProcessDefinitionRepository processDefinitionRepository,
            com.workflow.form.FormSubmissionCoordinator formSubmissionCoordinator,
            ObjectProvider<IdempotencyStore> idempotencyStoreProvider,
            @Value("${workflow.node-id:0}") int nodeId,
            @Value("${workflow.node-count:1}") int nodeCount,
            @Value("${workflow.mysql-start-bypass-worker:true}") boolean bypassWorkerForMySqlStart,
            @Value("${workflow.async-start-bypass-worker:false}") boolean bypassWorkerForAsyncStart) {
        WorkflowInstanceService service = new WorkflowInstanceService(
                repository,
                // 实例 ID / 根 Token ID 由本节点 nodeId 生成：多节点部署时同毫秒并发生成不碰撞
                () -> snowflakeGenerator.next(nodeId),
                () -> snowflakeGenerator.next(nodeId),
                processDefinitionRegistry,
                executionTokenRepository,
                kernel,
                walDispatcher,
                writeBuffer,
                pendingChangeStore,
                serialShardExecutor,
                permissionPolicy,
                executionTokenCache);
        service.setDurableCommitter(durableCommitter);
        service.setBypassWorkerForMySqlStart(bypassWorkerForMySqlStart);
        service.setBypassWorkerForAsyncStart(bypassWorkerForAsyncStart);
        service.setNodeStateContainerManager(nodeStateContainerManager);
        service.setRouteIndex(routeIndex);
        service.setPendingTaskFeed(pendingTaskFeed);
        service.setEngineMetrics(metrics);
        service.setProcessDefinitionRepository(processDefinitionRepository);
        service.setFormSubmissionCoordinator(formSubmissionCoordinator);
        // 子流程协调器与实例服务互相引用：实例服务持有协调器（启动即终态事件钩子），
        // 协调器持有实例服务（启动子流程实例）与命令解析器（恢复命令投递）。
        service.setSubProcessCoordinator(subProcessCoordinator);
        service.setSubProcessRelationMapper(subProcessRelationMapper);
        subProcessCoordinator.setWorkflowInstanceService(service);
        subProcessCoordinator.setCommandResolver(commandResolver);
        subProcessCoordinator.setNodeStateContainerManager(nodeStateContainerManager);
        subProcessCoordinator.setPendingChangeStore(pendingChangeStore);
        // ASYNC 定义发起：start 决策单元提交后由命令提交器触发异步续跑
        service.setCommandSubmitter(commandSubmitter);
        // 仅多节点部署才为 businessKey 发起绑定跨节点 Redis 幂等存储，单节点直接走进程内 single-flight + PendingChangeStore + DB 唯一键
        if (nodeCount > 1) {
            service.setIdempotencyStore(idempotencyStoreProvider.getIfAvailable());
        }
        return service;
    }

    @Bean
    /** 方法说明：创建实例运行图全景预览服务（状态区分、子流程阻塞等待汇总与路径/审批人预测）。 */
    public InstanceGraphPreviewService instanceGraphPreviewService(
            InstanceQueryService instanceQueryService,
            WorkflowInstanceService workflowInstanceService,
            ProcessDefinitionRegistry processDefinitionRegistry,
            ProcessDefinitionRepository processDefinitionRepository,
            RuntimeOverrideLoader runtimeOverrideLoader,
            TaskInstanceMapper taskInstanceMapper,
            PendingChangeStore pendingChangeStore,
            ExecutionTokenRepository executionTokenRepository) {
        InstanceGraphPreviewService previewService = new InstanceGraphPreviewService(
                instanceQueryService, workflowInstanceService, processDefinitionRegistry);
        previewService.setDependencies(
                processDefinitionRepository, runtimeOverrideLoader, taskInstanceMapper,
                pendingChangeStore, executionTokenRepository);
        return previewService;
    }

    @Bean
    /** 方法说明：创建子流程解析器注册中心，供流程定义按 bean 名引用动态子流程解析 SPI。 */
    public SubProcessResolverRegistry subProcessResolverRegistry() {
        return new SubProcessResolverRegistry();
    }

    @Bean(destroyMethod = "close")
    /** 方法说明：创建子流程生命周期协调器，负责启动编排、完成回调、条件判定与变量回写；
     * 注入分片归属后恢复扫描只处理本节点归属的父实例（多节点防重复补启动）。 */
    public SubProcessCoordinator subProcessCoordinator(
            ProcessDefinitionRepository definitionRepository,
            ProcessDefinitionRegistry processDefinitionRegistry,
            SubProcessResolverRegistry subProcessResolverRegistry,
            SubProcessRelationMapper subProcessRelationMapper,
            WorkflowInstanceRepository workflowInstanceRepository,
            FormVariableMapper formVariableMapper,
            SnowflakeGenerator snowflakeGenerator,
            ObjectMapper objectMapper,
            ShardOwnership shardOwnership,
            @Value("${workflow.node-id:0}") int nodeId,
            @Value("${workflow.subprocess-max-depth:8}") int maxDepth) {
        SubProcessCoordinator coordinator = new SubProcessCoordinator(
                definitionRepository, processDefinitionRegistry, subProcessResolverRegistry,
                subProcessRelationMapper, workflowInstanceRepository, formVariableMapper,
                // 子实例 ID 由本节点 nodeId 生成且保证归属亲和（多节点下子实例落在父实例同节点），
                // 避免同毫秒碰撞与非归属节点的 WAL 风险
                new LocalOwnedIdAllocator(
                        () -> snowflakeGenerator.next(nodeId), shardOwnership),
                maxDepth, objectMapper);
        coordinator.setShardOwnership(shardOwnership);
        return coordinator;
    }

    @Bean
    /** 方法说明：启动时扫描并补启动孤儿子流程关系（父流程已挂起但子实例未创建的崩溃窗口）。 */
    public org.springframework.boot.ApplicationRunner subProcessOrphanReconciler(SubProcessCoordinator subProcessCoordinator) {
        return args -> subProcessCoordinator.reconcileOrphans();
    }

    @Bean(destroyMethod = "close")
    /** 方法说明：创建激活意图恢复扫描器——周期补投待处理/可重试的异步续跑意图，
     * 兜底"即时触发丢失/崩溃残留/失败退避到期"场景（正确性由意图表状态保证）。 */
    public AsyncContinuationRecovery asyncContinuationRecovery(
            KernelCommandSubmitter submitter,
            ActivationIntentMapper activationIntentMapper,
            @Value("${workflow.async-continuation-scan-interval-ms:5000}") long scanIntervalMs) {
        AsyncContinuationRecovery recovery =
                new AsyncContinuationRecovery(submitter, activationIntentMapper);
        recovery.start(scanIntervalMs);
        return recovery;
    }

    @Bean
    /** 方法说明：启动时补投残留激活意图（进程崩溃窗口内决策单元已提交但续跑未完成）。 */
    public org.springframework.boot.ApplicationRunner asyncContinuationStartupScanner(
            AsyncContinuationRecovery recovery) {
        return args -> recovery.scanOnce(500);
    }

    @Bean(destroyMethod = "close")
    /** 方法说明：创建事件 Outbox 批量派发器，领取与回调均按批处理，不阻塞 Workflow Kernel。 */
    public EventDispatcher eventDispatcher(
            EventOutboxMapper eventOutboxMapper,
            TransactionTemplate transactionTemplate,
            org.springframework.transaction.PlatformTransactionManager transactionManager,
            ObjectMapper objectMapper,
            CommandResolver commandResolver,
            SubProcessRelationMapper subProcessRelationMapper,
            ShardOwnership shardOwnership,
            @Value("${workflow.event-dispatch-batch-limit:200}") int batchLimit,
            @Value("${workflow.event-dispatch-poll-interval-ms:100}") long pollIntervalMs,
            @Value("${workflow.event-dispatch-threads:2}") int dispatchThreads,
            @Value("${workflow.event-claim-lease-seconds:60}") long claimLeaseSeconds) {
        // Outbox 领取采用 CAS 两段式（无锁快照读 SELECT + status=0→PROCESSING 条件 UPDATE 抢占），
        // 但单独使用 READ COMMITTED，避免默认 RR 的 gap/next-key 锁扩大到 StorageSink
        // 正在 INSERT 的 event_outbox 范围；业务 ChangeSet 事务边界不受影响。
        TransactionTemplate eventTransactionTemplate = new TransactionTemplate(transactionManager);
        eventTransactionTemplate.setIsolationLevel(TransactionDefinition.ISOLATION_READ_COMMITTED);
        EventDispatcher dispatcher = new EventDispatcher(eventOutboxMapper, eventTransactionTemplate,
                objectMapper, Math.max(1, batchLimit), Math.max(1, pollIntervalMs), Math.max(1, dispatchThreads),
                Math.max(1L, claimLeaseSeconds));
        // 多节点：只领取本节点归属实例的事件——非 owner 执行恢复会被 WF-3102 拒绝且事件被误标 SENT
        dispatcher.setShardOwnership(shardOwnership);
        // 子流程完成回调：事件 → 父流程恢复命令（事件 Outbox 保证重启不丢、重复投递幂等）
        dispatcher.addListener(new SubProcessCompletionListener(commandResolver, subProcessRelationMapper));
        dispatcher.start();
        return dispatcher;
    }
}
