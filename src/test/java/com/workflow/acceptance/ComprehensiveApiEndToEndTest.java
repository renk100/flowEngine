/** 模块说明：全链路 HTTP API 端到端测试（MockMvc + 真实 Controller + 真实引擎内核/子流程/退回/指派/撤回/批量审批/运行图预测），每次 mvn test 自动执行。 */
package com.workflow.acceptance;

import com.workflow.api.controller.ApprovalController;
import com.workflow.api.controller.AuditLogController;
import com.workflow.api.controller.AutomaticHandlerController;
import com.workflow.api.controller.DelegationController;
import com.workflow.api.controller.TaskQueryController;
import com.workflow.api.controller.WorkflowExceptionHandler;
import com.workflow.api.controller.WorkflowInstanceController;
import com.workflow.changeset.AuditEntry;
import com.workflow.common.AuditIdCodec;
import com.workflow.delegation.DelegationResolver;
import com.workflow.delegation.DelegationRule;
import com.workflow.delegation.DelegationRuleRepository;
import com.workflow.persistence.entity.AuditLogEntity;
import com.workflow.persistence.mapper.AuditLogMapper;
import com.workflow.api.security.OperatorId;
import com.workflow.changeset.ChangeSet;
import com.workflow.changeset.EventChange;
import com.workflow.changeset.NewTask;
import com.workflow.changeset.NodeDesignationChange;
import com.workflow.changeset.ReturnRouteChange;
import com.workflow.changeset.SubProcessRelationChange;
import com.workflow.changeset.TaskStatusChange;
import com.workflow.changeset.TransitionLogChange;
import com.workflow.common.enums.NodeStatus;
import com.workflow.common.enums.SignStrategyType;
import com.workflow.common.enums.TaskStatus;
import com.workflow.definition.registry.InMemoryProcessDefinitionRegistry;
import com.workflow.definition.repository.ProcessDefinitionRepository;
import com.workflow.event.DispatchedEvent;
import com.workflow.event.SubProcessCompletionListener;
import com.workflow.identity.defaults.AllowListPermissionPolicy;
import com.workflow.instance.CurrentNodeView;
import com.workflow.instance.InstanceGraphPreviewService;
import com.workflow.instance.InstanceQueryService;
import com.workflow.instance.WorkflowInstanceRepository;
import com.workflow.instance.WorkflowInstanceService;
import com.workflow.instance.WorkflowInstanceView;
import com.workflow.instance.WorkflowRecordView;
import com.workflow.persistence.entity.FormVariableEntity;
import com.workflow.persistence.entity.NodeDesignationEntity;
import com.workflow.persistence.entity.ProcessDefinitionEntity;
import com.workflow.persistence.entity.ReturnRouteStateEntity;
import com.workflow.persistence.entity.SubProcessRelationEntity;
import com.workflow.persistence.entity.TaskInstanceEntity;
import com.workflow.persistence.mapper.FormVariableMapper;
import com.workflow.persistence.mapper.NodeDesignationMapper;
import com.workflow.persistence.mapper.ReturnRouteStateMapper;
import com.workflow.persistence.mapper.SubProcessRelationMapper;
import com.workflow.persistence.mapper.TaskInstanceMapper;
import com.workflow.TestDoubles;
import com.workflow.resolver.BatchTaskApprovalService;
import com.workflow.resolver.DefaultCommandResolver;
import com.workflow.resolver.AsyncRouteIndex;
import com.workflow.resolver.InMemoryRouteIndex;
import com.workflow.resolver.MyBatisTaskRouteRepository;
import com.workflow.resolver.RouteIndex;
import com.workflow.resolver.TaskRouteRepository;
import com.workflow.runtime.applier.DefaultPlannedActionApplier;
import com.workflow.runtime.cache.L1ExecutionTokenCache;
import com.workflow.runtime.cache.NodeStateContainerManager;
import com.workflow.runtime.cache.PendingChangeStore;
import com.workflow.runtime.cache.PendingTaskFeed;
import com.workflow.runtime.kernel.DefaultWorkflowKernel;
import com.workflow.runtime.kernel.KernelCommandSubmitter;
import com.workflow.runtime.kernel.RuntimeOverrideLoader;
import com.workflow.runtime.model.ExecutionToken;
import com.workflow.runtime.node.ApprovalNodeExecutor;
import com.workflow.runtime.node.DefinitionScopedNodeExecutorRouter;
import com.workflow.runtime.node.EndNodeExecutor;
import com.workflow.runtime.node.StartNodeExecutor;
import com.workflow.runtime.planner.ApprovalPlanner;
import com.workflow.runtime.planner.strategy.CountersignStrategy;
import com.workflow.runtime.planner.strategy.OrSignStrategy;
import com.workflow.runtime.planner.strategy.PercentageSignStrategy;
import com.workflow.runtime.recall.RecallRecordStore;
import com.workflow.runtime.recall.RecallService;
import com.workflow.runtime.state.NodeState;
import com.workflow.runtime.state.NodeStateRepository;
import com.workflow.runtime.subprocess.SubProcessCoordinator;
import com.workflow.runtime.subprocess.SubProcessResolverRegistry;
import com.workflow.runtime.token.DefaultExecutionTokenManager;
import com.workflow.runtime.token.ExecutionTokenRepository;
import com.workflow.runtime.token.StoredExecutionToken;
import com.workflow.wal.WalEntry;
import com.workflow.wal.WalGroupCommitDispatcher;
import com.workflow.wal.WalRepository;
import com.workflow.writebuffer.StorageSink;
import com.workflow.writebuffer.WriteBuffer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.core.MethodParameter;
import org.springframework.http.MediaType;
import org.springframework.http.converter.json.JacksonJsonHttpMessageConverter;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.bind.support.WebDataBinderFactory;
import org.springframework.web.context.request.NativeWebRequest;
import org.springframework.web.method.support.HandlerMethodArgumentResolver;
import org.springframework.web.method.support.ModelAndViewContainer;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.json.JsonMapper;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * 覆盖核心业务场景的全链路 HTTP API 端到端测试：
 * 1. 409951995227537408 同构拓扑（4 路并行 + 嵌套 2 路包容 + 3 子流程 ANY 取消兄弟 + join1 -> join0 -> approval_5）正序与逆序；
 * 2. 3 层深度嵌套 Fork-Join；
 * 3. 外层并行分支内的单分支排他/包容 Join 直通不死锁；
 * 4. 动态指派（审批人指派 + 网关分支指派）与 /graph-preview 预测；
 * 5. 退回前置节点（DIRECT_RETURN 直达、SEQUENTIAL 顺序重走、退回 START 重新提交 RESUBMIT）；
 * 6. 任务级撤回（未收敛 Join 到达撤回 + 跨节点撤回 + 跨子流程撤回）；
 * 7. 批量审批（batch-approve / batch-reject，含或签冲突说明）+ taskId 精确搜索 + 404 友好提示。
 */
class ComprehensiveApiEndToEndTest {
    private static final TypeReference<Map<String, Object>> MAP_TYPE = new TypeReference<>() {};

    private final JsonMapper mapper = JsonMapper.builder().findAndAddModules().build();
    private final AtomicLong instanceSeq = new AtomicLong(100_000L);
    private final AtomicLong tokenSeq = new AtomicLong(200_000L);
    private final AtomicLong taskSeq = new AtomicLong(300_000L);
    private final AtomicLong recallSeq = new AtomicLong(400_000L);
    private final AtomicLong recordSeq = new AtomicLong(500_000L);

    private InMemoryProcessDefinitionRegistry registry;
    private InMemoryDefinitionRepo defRepo;
    private WorkflowInstanceRepository instanceRepo;
    private ExecutionTokenRepository tokenRepo;
    private InMemoryTaskMapper taskMapper;
    private InMemoryRelationMapper relationMapper;
    private InMemoryFormVarMapper varMapper;
    private InMemoryDesignationMapper designationMapper;
    private InMemoryReturnRouteMapper returnRouteMapper;
    private PendingChangeStore pendingChangeStore;
    private PendingTaskFeed pendingTaskFeed;
    private L1ExecutionTokenCache tokenCache;
    private NodeStateContainerManager containerManager;
    private RecallRecordStore recallRecordStore;
    private DefaultWorkflowKernel kernel;
    private SubProcessCoordinator coordinator;
    private SubProcessCompletionListener subProcessListener;
    private KernelCommandSubmitter submitter;
    private WorkflowInstanceService instanceService;
    private InstanceQueryService queryService;
    private InstanceGraphPreviewService previewService;
    private DefaultCommandResolver commandResolver;
    private BatchTaskApprovalService batchService;
    private RecallService recallService;
    private WalGroupCommitDispatcher wal;
    private WriteBuffer writeBuffer;
    private AsyncRouteIndex routeIndex;
    private InMemorySink sink;
    private MockMvc mvc;

    /** 方法说明：装配真实 Controller、内核、WAL/WriteBuffer、子流程协调器与内存持久化桩，构建端到端 MockMvc 环境。 */
    @BeforeEach
    void setUp() {
        registry = new InMemoryProcessDefinitionRegistry();
        defRepo = new InMemoryDefinitionRepo();
        instanceRepo = TestDoubles.workflowInstanceRepository();
        tokenRepo = TestDoubles.executionTokenRepository();
        taskMapper = new InMemoryTaskMapper(tokenRepo);
        relationMapper = new InMemoryRelationMapper();
        varMapper = new InMemoryFormVarMapper();
        designationMapper = new InMemoryDesignationMapper();
        returnRouteMapper = new InMemoryReturnRouteMapper();
        pendingChangeStore = new PendingChangeStore();
        pendingTaskFeed = new PendingTaskFeed();
        tokenCache = new L1ExecutionTokenCache(10_000);
        recallRecordStore = new RecallRecordStore(null, null, mapper);
        routeIndex = new AsyncRouteIndex(new InMemoryRouteIndex(), 100_000, Duration.ofMinutes(5), 1, 4_096);
        TaskRouteRepository taskRouteRepo = new MyBatisTaskRouteRepository(taskMapper);

        NodeStateRepository nodeStateRepo = (instId, nodeId, nodeKey) -> {
            List<TaskInstanceEntity> tasks = taskMapper.selectByNodeId(nodeId).stream()
                    .filter(t -> Objects.equals(t.getInstanceId(), instId))
                    .toList();
            if (tasks.isEmpty()) {
                return Optional.empty();
            }
            NodeState ns = NodeState.freshInit(instId, nodeId, nodeKey, tasks.size());
            for (TaskInstanceEntity t : tasks) {
                TaskStatus st = TaskStatus.fromCode(t.getStatus());
                ns.registerTask(t.getId());
                ns.setTaskVersion(t.getId(), t.getVersion() == null ? 0L : t.getVersion());
                if (st != TaskStatus.PENDING) {
                    ns.setStatus(t.getId(), st);
                }
            }
            // 模拟生产恢复：双发委托任务重建后仍必须恢复互斥配对索引。
            for (TaskInstanceEntity t : tasks) {
                if (t.getDelegationPeerTaskId() != null && ns.hasTask(t.getDelegationPeerTaskId())) {
                    ns.registerDelegationPeer(t.getId(), t.getDelegationPeerTaskId());
                }
            }
            return Optional.of(ns);
        };
        containerManager = new NodeStateContainerManager(10_000, nodeStateRepo, pendingChangeStore);

        ApprovalPlanner planner = new ApprovalPlanner(Map.of(
                SignStrategyType.COUNTERSIGN, new CountersignStrategy(),
                SignStrategyType.OR_SIGN, new OrSignStrategy(),
                SignStrategyType.PERCENTAGE, new PercentageSignStrategy(0.5)));
        var nodeDefProvider = new com.workflow.runtime.node.NodeDefinitionProvider() {
            /** 方法说明：测试替身节点定义提供器，统一返回 null（审批节点执行器不依赖具体节点定义）。 */
            @Override public com.workflow.definition.model.ExecutionGraphNode resolve(String nodeKey) { return null; }
        };
        ApprovalNodeExecutor approvalExecutor = new ApprovalNodeExecutor(
                planner, new DefaultPlannedActionApplier(), nodeDefProvider, taskSeq::incrementAndGet, mapper);
        StartNodeExecutor startExecutor = new StartNodeExecutor(nodeDefProvider, null, taskSeq::incrementAndGet);
        com.workflow.runtime.node.AutomaticHandlerRegistry automaticRegistry =
                com.workflow.runtime.node.AutomaticHandlerRegistry.createWithDiscovery(
                        Map.of(),
                        Map.of("riskScoreBean", new com.workflow.runtime.node.JavaTaskHandler() {
                            @Override
                            public String description() {
                                return "根据金额与系数计算风控分";
                            }

                            @Override
                            public com.workflow.runtime.node.JavaTaskResult execute(
                                    com.workflow.runtime.node.JavaTaskContext ctx) {
                                int amount = ctx.variable("amount") instanceof Number n ? n.intValue() : 0;
                                int factor = ctx.param("factor") instanceof Number n ? n.intValue() : 1;
                                int score = amount * factor;
                                return com.workflow.runtime.node.JavaTaskResult.withVariables(
                                        Map.of("riskScore", score, "tier", score >= 100 ? "HIGH" : "LOW",
                                                "internalSecret", "DO-NOT-LOG-42"),
                                        "完成风控评分");
                            }
                        }),
                        List.of("com.workflow.runtime.node."),
                        Thread.currentThread().getContextClassLoader());
        com.workflow.runtime.node.AutomaticNodeExecutor automaticExecutor =
                new com.workflow.runtime.node.AutomaticNodeExecutor(automaticRegistry);
        DefinitionScopedNodeExecutorRouter router = new DefinitionScopedNodeExecutorRouter(
                approvalExecutor, startExecutor, new EndNodeExecutor(), approvalExecutor, automaticExecutor);

        kernel = new DefaultWorkflowKernel(
                router, null, new DefaultExecutionTokenManager(tokenSeq::incrementAndGet), null);
        kernel.setExecutionTokenRepository(tokenRepo);

        sink = new InMemorySink(instanceRepo, tokenRepo, taskMapper, relationMapper,
                varMapper, designationMapper, returnRouteMapper, recordSeq, mapper);
        wal = WalGroupCommitDispatcher.inMemory(TestDoubles.walRepository(), 1, 16, Duration.ofMillis(1));
        writeBuffer = new WriteBuffer(sink, 4, 32, pendingChangeStore, null, 1, 1_000);

        AllowListPermissionPolicy policy = new AllowListPermissionPolicy(
                Set.of(0L, 1L, 88L, 100L, 101L, 102L, 201L, 202L, 301L, 401L, 777L, 888L));

        coordinator = new SubProcessCoordinator(
                defRepo, registry, new SubProcessResolverRegistry(), relationMapper,
                instanceRepo, varMapper, instanceSeq::incrementAndGet, 8, mapper);
        coordinator.setPendingChangeStore(pendingChangeStore);
        coordinator.setNodeStateContainerManager(containerManager);
        coordinator.setRecallRecordStore(recallRecordStore);

        RuntimeOverrideLoader overrideLoader = new RuntimeOverrideLoader(
                designationMapper, returnRouteMapper, pendingChangeStore,
                taskMapper, instanceRepo, containerManager, mapper);

        submitter = new KernelCommandSubmitter(
                kernel, tokenRepo, tokenCache, wal, writeBuffer, pendingChangeStore,
                registry, instanceRepo, null, policy, nodeStateRepo);
        submitter.setNodeStateContainerManager(containerManager);
        submitter.setRuntimeOverrideLoader(overrideLoader);
        submitter.setRouteIndex(routeIndex);
        submitter.setFormVariableMapper(varMapper);
        submitter.setSubProcessCoordinator(coordinator);
        InMemoryDelegationRepo delegationRepo = new InMemoryDelegationRepo();
        DelegationResolver delegationResolver = new DelegationResolver(delegationRepo);
        // 与生产装配保持一致：节点首次激活时按当前生效委托规则生成待办。
        approvalExecutor.setDelegationResolver(delegationResolver);
        AtomicLong delegationSeq = new AtomicLong(700_000L);
        List<AuditLogEntity> auditRows = java.util.Collections.synchronizedList(new ArrayList<>());
        sink.auditRows = auditRows;
        AuditLogMapper auditLogMapper = (AuditLogMapper) java.lang.reflect.Proxy.newProxyInstance(
                AuditLogMapper.class.getClassLoader(),
                new Class<?>[]{AuditLogMapper.class},
                (proxy, method, args) -> {
                    String name = method.getName();
                    if ("findByInstanceId".equals(name) && args != null && args[0] instanceof Long iid) {
                        synchronized (auditRows) {
                            return auditRows.stream().filter(a -> Objects.equals(a.getInstanceId(), iid)).toList();
                        }
                    }
                    if ("findByInstanceIds".equals(name) && args != null && args[0] instanceof List<?> iids) {
                        synchronized (auditRows) {
                            return auditRows.stream().filter(a -> iids.contains(a.getInstanceId())).toList();
                        }
                    }
                    if ("findDelegatedRecords".equals(name) && args != null && args.length == 5) {
                        Long delegatorId = (Long) args[1];
                        Long operatorId = (Long) args[2];
                        Long ruleId = (Long) args[3];
                        int limit = (int) args[4];
                        synchronized (auditRows) {
                            return auditRows.stream()
                                    .filter(a -> a.getDelegatorId() != null)
                                    .filter(a -> delegatorId == null || delegatorId.equals(a.getDelegatorId()))
                                    .filter(a -> operatorId == null || operatorId.equals(a.getOperatorId()))
                                    .filter(a -> ruleId == null || ruleId.equals(a.getDelegationRuleId()))
                                    .limit(limit)
                                    .toList();
                        }
                    }
                    return method.getReturnType().equals(int.class) ? 0 : List.of();
                });

        submitter.setRecallRecordStore(recallRecordStore);
        submitter.setPendingTaskFeed(pendingTaskFeed);
        submitter.setDelegationResolver(delegationResolver, taskMapper);

        instanceService = new WorkflowInstanceService(
                instanceRepo, instanceSeq::incrementAndGet, tokenSeq::incrementAndGet,
                registry, tokenRepo, kernel, wal, writeBuffer, pendingChangeStore,
                null, policy, tokenCache);
        instanceService.setNodeStateContainerManager(containerManager);
        instanceService.setSubProcessCoordinator(coordinator);
        instanceService.setSubProcessRelationMapper(relationMapper);
        instanceService.setPendingTaskFeed(pendingTaskFeed);
        instanceService.setRouteIndex(routeIndex);

        coordinator.setWorkflowInstanceService(instanceService);
        commandResolver = new DefaultCommandResolver(routeIndex, taskRouteRepo, submitter);
        coordinator.setCommandResolver(commandResolver);
        subProcessListener = new SubProcessCompletionListener(commandResolver, relationMapper);

        recallService = new RecallService(
                submitter, recallRecordStore, coordinator, relationMapper,
                taskMapper, kernel, recallSeq::incrementAndGet);
        recallService.setPendingChangeStore(pendingChangeStore);

        queryService = new InstanceQueryService(
                tokenRepo, tokenCache, pendingChangeStore, instanceRepo, containerManager);
        queryService.setFormVariableMapper(varMapper);

        previewService = new InstanceGraphPreviewService(queryService, instanceService, registry);
        previewService.setDependencies(defRepo, overrideLoader, taskMapper, pendingChangeStore, tokenRepo);

        batchService = new BatchTaskApprovalService(commandResolver, routeIndex, taskRouteRepo);

        ApprovalController approvalController = new ApprovalController(commandResolver, recallService);
        approvalController.setBatchTaskApprovalService(batchService);

        WorkflowInstanceController instanceController = new WorkflowInstanceController(instanceService, queryService);
        instanceController.setGraphPreviewService(previewService);

        com.workflow.persistence.mapper.WorkflowInstanceMapper instanceMapper =
                (com.workflow.persistence.mapper.WorkflowInstanceMapper) java.lang.reflect.Proxy.newProxyInstance(
                        com.workflow.persistence.mapper.WorkflowInstanceMapper.class.getClassLoader(),
                        new Class<?>[]{com.workflow.persistence.mapper.WorkflowInstanceMapper.class},
                        (proxy, method, args) -> {
                            String name = method.getName();
                            if ("selectById".equals(name) && args != null && args.length == 1 && args[0] instanceof Long id) {
                                return instanceRepo.findById(id).map(ComprehensiveApiEndToEndTest::toInstanceEntity).orElse(null);
                            }
                            if ("selectByIds".equals(name) && args != null && args.length == 1 && args[0] instanceof List<?> ids) {
                                return ids.stream()
                                        .filter(Long.class::isInstance)
                                        .map(Long.class::cast)
                                        .map(id -> instanceRepo.findById(id).map(ComprehensiveApiEndToEndTest::toInstanceEntity).orElse(null))
                                        .filter(Objects::nonNull)
                                        .toList();
                            }
                            if ("findInstanceById".equals(name) && args != null && args.length == 1 && args[0] instanceof Long id) {
                                return instanceRepo.findById(id).map(ComprehensiveApiEndToEndTest::toInstanceEntity);
                            }
                            if ("findInstancesByIds".equals(name) && args != null && args.length == 1 && args[0] instanceof List<?> ids) {
                                return ids.stream()
                                        .filter(Long.class::isInstance)
                                        .map(Long.class::cast)
                                        .map(id -> instanceRepo.findById(id).map(ComprehensiveApiEndToEndTest::toInstanceEntity).orElse(null))
                                        .filter(Objects::nonNull)
                                        .toList();
                            }
                            return method.getReturnType().equals(int.class) ? 0 : null;
                        });
        TaskQueryController taskQueryController = new TaskQueryController(
                taskMapper, pendingChangeStore, instanceMapper, tokenRepo, registry, pendingTaskFeed);
        taskQueryController.setSubProcessRelationMapper(relationMapper);
        taskQueryController.setDefinitionNameDependencies(defRepo, mapper);
        taskQueryController.setActionContextDependencies(overrideLoader, containerManager, planner);
        taskQueryController.setDelegationResolver(delegationResolver);

        DelegationController delegationController = new DelegationController(
                delegationRepo, delegationResolver, delegationSeq::incrementAndGet);
        delegationController.setAuditLogMapper(auditLogMapper);
        delegationController.setPendingChangeStore(pendingChangeStore);
        delegationController.setDefinitionRepository(defRepo);
        delegationController.setWorkflowInstanceMapper(instanceMapper);
        delegationController.setTaskInstanceMapper(taskMapper);
        delegationController.setObjectMapper(mapper);
        // 新建规则需要通过同一个 Kernel 分片串行地同步已有在途待办，不能绕过命令通道直接改库。
        delegationController.setInFlightSyncDependencies(commandResolver, submitter, pendingTaskFeed);

        AuditLogController auditLogController = new AuditLogController(auditLogMapper);
        auditLogController.setPendingChangeStore(pendingChangeStore);
        auditLogController.setTaskInstanceMapper(taskMapper);
        auditLogController.setWorkflowInstanceMapper(instanceMapper);
        auditLogController.setExecutionTokenRepository(tokenRepo);
        auditLogController.setProcessDefinitionRegistry(registry);
        auditLogController.setDefinitionRepository(defRepo);
        auditLogController.setObjectMapper(mapper);

        AutomaticHandlerController automaticHandlerController = new AutomaticHandlerController(automaticRegistry);

        mvc = MockMvcBuilders.standaloneSetup(instanceController, approvalController, taskQueryController,
                        delegationController, auditLogController, automaticHandlerController)
                .setControllerAdvice(new WorkflowExceptionHandler())
                .setCustomArgumentResolvers(new TestOperatorIdResolver())
                .setMessageConverters(new JacksonJsonHttpMessageConverter(mapper))
                .build();
    }

    /** 方法说明：关闭批处理、写缓冲、路由索引与 WAL 调度器，释放异步资源。 */
    @AfterEach
    void tearDown() {
        if (batchService != null) batchService.close();
        if (writeBuffer != null) writeBuffer.close();
        if (routeIndex != null) routeIndex.close();
        if (wal != null) wal.shutdown();
    }

    // ==================== 场景 A：完整复刻 409951995227537408（正序 + 逆序） ====================

    /** 方法说明：复刻拓扑 409951995227537408 正序场景：内层并行与子流程先完成，外层 join_gateway0 必须等待 4/4 收敛后才能激活 approval_5。 */
    @Test
    void replica409951995227537408InnerAndSubProcessFinishFirstJoin0MustWait() throws Exception {
        registerReplicaDefinitions();
        long parentId = startViaHttp(1000L, 1, Map.of("x", 1));
        drainSubProcessEvents();

        // 1. 验证 4 路并行 + 内层 2 路（approval_3 + subprocess01 3个子流程）均已激活
        assertTrue(pendingTasksOfNode(parentId, "approve").size() >= 1);
        assertTrue(pendingTasksOfNode(parentId, "approval0").size() >= 1);
        assertTrue(pendingTasksOfNode(parentId, "approval_2").size() >= 1);
        assertTrue(pendingTasksOfNode(parentId, "approval_3").size() >= 1);
        List<Map<String, Object>> subLinks = getSubProcesses(parentId);
        assertEquals(3, subLinks.size(), "subprocess01 应派生 3 个子流程实例");

        // 2. 完成其中 1 个子流程（ANY 策略，且默认 cancelRemainingOnComplete=true）
        long firstChildId = num(subLinks.getFirst().get("childInstanceId"));
        long firstChildTaskId = pendingTasksOf(firstChildId).getFirst().id();
        approveTask(firstChildTaskId, 88L, "cmd-child-1", "子流程完成");
        drainSubProcessEvents();
        flushAndWait();
        drainSubProcessEvents();
        flushAndWait();

        // 确认另外 2 个未完成子流程已被自动取消且待办为 0
        List<Map<String, Object>> subLinksAfter = getSubProcesses(parentId);
        long canceledCount = subLinksAfter.stream()
                .filter(link -> "CANCELED".equals(link.get("status")))
                .count();
        assertEquals(2, canceledCount, "ANY 放行后其余 2 个子流程应被自动取消: " + subLinksAfter);
        for (Map<String, Object> link : subLinksAfter) {
            long cid = num(link.get("childInstanceId"));
            if ("CANCELED".equals(link.get("status"))) {
                assertTrue(pendingTasksOf(cid).isEmpty(), "被取消的子流程不得残留待办任务 childId=" + cid);
            }
        }

        // 3. 完成内层 approval_3 → 触发 join_gateway_1 收敛 → 进入 join_gateway0 必须 WAITING（1/4），绝不能提前激活 approval_5！
        approveTask(pendingTasksOfNode(parentId, "approval_3").getFirst().id(), 88L, "cmd-ap3", "内层审批通过");
        flushAndWait();

        Map<String, Object> previewAfterInner = getGraphPreview(parentId);
        Map<String, Object> nodesAfterInner = map(previewAfterInner.get("nodes"));
        assertEquals("COMPLETED", map(nodesAfterInner.get("join_gateway_1")).get("state"));
        assertEquals("WAITING", map(nodesAfterInner.get("join_gateway0")).get("state"));
        assertNotEqualsActive("approval_5", nodesAfterInner);
        assertTrue(pendingTasksOfNode(parentId, "approval_5").isEmpty(),
                "join_gateway0 仅到达 1/4，不得提前生成 approval_5 待办");

        // 4. 依次完成外层 approve、approval0 → 仍等待（2/4, 3/4）
        approveTask(pendingTasksOfNode(parentId, "approve").getFirst().id(), 88L, "cmd-ap", "ok");
        flushAndWait();
        assertTrue(pendingTasksOfNode(parentId, "approval_5").isEmpty());

        approveTask(pendingTasksOfNode(parentId, "approval0").getFirst().id(), 88L, "cmd-ap0", "ok");
        flushAndWait();
        assertTrue(pendingTasksOfNode(parentId, "approval_5").isEmpty());

        // 5. 完成最后一路 approval_2 → 4/4 收敛！join_gateway0 不再 WAITING，approval_5 激活
        approveTask(pendingTasksOfNode(parentId, "approval_2").getFirst().id(), 88L, "cmd-ap2", "ok");
        flushAndWait();

        List<Map<String, Object>> currentAfterJoin0 = getCurrentNodes(parentId);
        assertTrue(currentAfterJoin0.stream().noneMatch(n -> "join_gateway0".equals(n.get("nodeDefKey"))),
                "join_gateway0 收敛后不得残留 WAITING currentNode: " + currentAfterJoin0);
        Map<String, Object> previewAfterOuter = getGraphPreview(parentId);
        Map<String, Object> nodesAfterOuter = map(previewAfterOuter.get("nodes"));
        assertEquals("COMPLETED", map(nodesAfterOuter.get("join_gateway0")).get("state"));
        assertEquals("ACTIVE", map(nodesAfterOuter.get("approval_5")).get("state"));

        // 6. 完成 approval_5 → 经过排他网关与顺序 Join → 最终实例 COMPLETED 且无活跃/等待节点
        approveTask(pendingTasksOfNode(parentId, "approval_5").getFirst().id(), 88L, "cmd-ap5", "ok");
        flushAndWait();
        assertEquals("COMPLETED", getDetail(parentId).get("status"));
        assertTrue(getCurrentNodes(parentId).isEmpty(), "COMPLETED 实例不得残留活跃或等待节点");
    }

    /** 方法说明：复刻拓扑 409951995227537408 逆序场景：外层 3 路先到达等待，内层审批与子流程完成后级联收敛并最终完成实例。 */
    @Test
    void replica409951995227537408OuterBranchesFinishFirstConvergesWhenInnerFinishes() throws Exception {
        registerReplicaDefinitions();
        long parentId = startViaHttp(1000L, 1, Map.of("x", 1));
        drainSubProcessEvents();

        // 1. 先审批完外层 3 路 → 全部在 join_gateway0 等待（3/4），approval_5 不激活
        approveTask(pendingTasksOfNode(parentId, "approve").getFirst().id(), 88L, "cmd-r-ap", "ok");
        approveTask(pendingTasksOfNode(parentId, "approval0").getFirst().id(), 88L, "cmd-r-ap0", "ok");
        approveTask(pendingTasksOfNode(parentId, "approval_2").getFirst().id(), 88L, "cmd-r-ap2", "ok");
        flushAndWait();
        assertTrue(pendingTasksOfNode(parentId, "approval_5").isEmpty());
        assertEquals("WAITING", map(map(getGraphPreview(parentId).get("nodes")).get("join_gateway0")).get("state"));

        // 2. 再完成内层 approval_3 + 1 个子流程 → 级联收敛 join_gateway_1 + join_gateway0 → 激活 approval_5
        approveTask(pendingTasksOfNode(parentId, "approval_3").getFirst().id(), 88L, "cmd-r-ap3", "ok");
        long firstChildId = num(getSubProcesses(parentId).getFirst().get("childInstanceId"));
        approveTask(pendingTasksOf(firstChildId).getFirst().id(), 88L, "cmd-r-c1", "ok");
        drainSubProcessEvents();
        flushAndWait();
        drainSubProcessEvents();
        flushAndWait();

        assertEquals("COMPLETED", map(map(getGraphPreview(parentId).get("nodes")).get("join_gateway0")).get("state"));
        assertEquals("ACTIVE", map(map(getGraphPreview(parentId).get("nodes")).get("approval_5")).get("state"));
        assertTrue(getCurrentNodes(parentId).stream().noneMatch(n -> "join_gateway0".equals(n.get("nodeDefKey"))));

        approveTask(pendingTasksOfNode(parentId, "approval_5").getFirst().id(), 88L, "cmd-r-ap5", "ok");
        flushAndWait();
        assertEquals("COMPLETED", getDetail(parentId).get("status"));
    }

    // ==================== 场景 B：3 层嵌套 Fork-Join ====================

    /** 方法说明：验证 3 层嵌套并行 Fork-Join 经 HTTP 链路逐层收敛，最终完成末端审批与实例。 */
    @Test
    void threeLevelNestedForkJoinCompletesCleanlyViaHttp() throws Exception {
        String json = """
                {
                  "processDefId": 2000, "version": 1, "startNodeKey": "start",
                  "nodes": [
                    { "key": "start", "type": "START", "edges": [{ "target": "p0" }] },
                    { "key": "p0", "type": "PARALLEL_GATEWAY", "edges": [{ "target": "a0" }, { "target": "p1" }] },
                    { "key": "p1", "type": "PARALLEL_GATEWAY", "edges": [{ "target": "a1" }, { "target": "p2" }] },
                    { "key": "p2", "type": "PARALLEL_GATEWAY", "edges": [{ "target": "a2" }, { "target": "b2" }] },
                    { "key": "a2", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [88], "edges": [{ "target": "j2" }] },
                    { "key": "b2", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [88], "edges": [{ "target": "j2" }] },
                    { "key": "j2", "type": "JOIN_GATEWAY", "edges": [{ "target": "j1" }] },
                    { "key": "a1", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [88], "edges": [{ "target": "j1" }] },
                    { "key": "j1", "type": "JOIN_GATEWAY", "edges": [{ "target": "j0" }] },
                    { "key": "a0", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [88], "edges": [{ "target": "j0" }] },
                    { "key": "j0", "type": "JOIN_GATEWAY", "edges": [{ "target": "finalAp" }] },
                    { "key": "finalAp", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [88], "edges": [{ "target": "end" }] },
                    { "key": "end", "type": "END" }
                  ]
                }
                """;
        registerDef(2000L, "nested3", 1, json);
        long id = startViaHttp(2000L, 1, Map.of());

        approveTask(pendingTasksOfNode(id, "a2").getFirst().id(), 88L, "3l-a2", "ok");
        approveTask(pendingTasksOfNode(id, "b2").getFirst().id(), 88L, "3l-b2", "ok");
        flushAndWait();
        assertTrue(pendingTasksOfNode(id, "finalAp").isEmpty());
        assertEquals("WAITING", map(map(getGraphPreview(id).get("nodes")).get("j1")).get("state"));

        approveTask(pendingTasksOfNode(id, "a1").getFirst().id(), 88L, "3l-a1", "ok");
        flushAndWait();
        assertTrue(pendingTasksOfNode(id, "finalAp").isEmpty());
        assertEquals("WAITING", map(map(getGraphPreview(id).get("nodes")).get("j0")).get("state"));

        approveTask(pendingTasksOfNode(id, "a0").getFirst().id(), 88L, "3l-a0", "ok");
        flushAndWait();
        assertEquals(1, pendingTasksOfNode(id, "finalAp").size());

        approveTask(pendingTasksOfNode(id, "finalAp").getFirst().id(), 88L, "3l-final", "ok");
        flushAndWait();
        assertEquals("COMPLETED", getDetail(id).get("status"));
        assertTrue(getCurrentNodes(id).isEmpty());
    }

    // ==================== 场景 C：外层并行内的单分支包容/排他网关直通 ====================

    /** 方法说明：验证外层并行分支内嵌单分支排他/包容网关与 Join 时直通不产生死锁。 */
    @Test
    void singleBranchInnerJoinInsideOuterParallelCompletesWithoutDeadlock() throws Exception {
        String json = """
                {
                  "processDefId": 2100, "version": 1, "startNodeKey": "start",
                  "nodes": [
                    { "key": "start", "type": "START", "edges": [{ "target": "pOuter" }] },
                    { "key": "pOuter", "type": "PARALLEL_GATEWAY", "edges": [{ "target": "brA" }, { "target": "exInner" }] },
                    { "key": "brA", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [88], "edges": [{ "target": "jOuter" }] },
                    { "key": "exInner", "type": "EXCLUSIVE_GATEWAY", "edges": [
                        { "target": "b1", "condition": "flag == 1" },
                        { "target": "b2" }
                      ] },
                    { "key": "b1", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [88], "edges": [{ "target": "jInner" }] },
                    { "key": "b2", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [88], "edges": [{ "target": "jInner" }] },
                    { "key": "jInner", "type": "JOIN_GATEWAY", "edges": [{ "target": "jOuter" }] },
                    { "key": "jOuter", "type": "JOIN_GATEWAY", "edges": [{ "target": "afterAp" }] },
                    { "key": "afterAp", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [88], "edges": [{ "target": "end" }] },
                    { "key": "end", "type": "END" }
                  ]
                }
                """;
        registerDef(2100L, "single-inner-join", 1, json);
        long id = startViaHttp(2100L, 1, Map.of("flag", 1));

        // b1 经过 jInner 应直接放行到 jOuter 等待（1/2）
        approveTask(pendingTasksOfNode(id, "b1").getFirst().id(), 88L, "sj-b1", "ok");
        flushAndWait();
        assertTrue(pendingTasksOfNode(id, "afterAp").isEmpty());
        assertEquals("WAITING", map(map(getGraphPreview(id).get("nodes")).get("jOuter")).get("state"));

        // brA 到达 jOuter → 2/2 收敛到 afterAp
        approveTask(pendingTasksOfNode(id, "brA").getFirst().id(), 88L, "sj-brA", "ok");
        flushAndWait();
        assertEquals(1, pendingTasksOfNode(id, "afterAp").size());

        approveTask(pendingTasksOfNode(id, "afterAp").getFirst().id(), 88L, "sj-after", "ok");
        flushAndWait();
        assertEquals("COMPLETED", getDetail(id).get("status"));
    }

    // ==================== 场景 D：动态指派 + Graph Preview 预测 ====================

    /** 方法说明：验证动态指派可覆盖网关分支与审批人，并在运行图预测中实时反映预测结果。 */
    @Test
    void dynamicDesignationOverridesGatewayAndAssigneeAndPreviewReflectsIt() throws Exception {
        String json = """
                {
                  "processDefId": 2200, "version": 1, "startNodeKey": "start",
                  "nodes": [
                    { "key": "start", "type": "START", "edges": [{ "target": "ap1" }] },
                    { "key": "ap1", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [88],
                      "designations": [
                        { "targetNodeKey": "gw1", "type": "GATEWAY_BRANCH", "required": false },
                        { "targetNodeKey": "smallAp", "type": "ASSIGNEE", "required": false, "multiple": true }
                      ],
                      "edges": [{ "target": "gw1" }] },
                    { "key": "gw1", "type": "EXCLUSIVE_GATEWAY", "edges": [
                        { "target": "bigAp", "condition": "amount > 1000" },
                        { "target": "smallAp" }
                      ] },
                    { "key": "bigAp", "type": "APPROVAL", "strategy": "COUNTERSIGN", "assignees": [201, 202], "edges": [{ "target": "end" }] },
                    { "key": "smallAp", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [301], "edges": [{ "target": "end" }] },
                    { "key": "end", "type": "END" }
                  ]
                }
                """;
        registerDef(2200L, "designation-demo", 1, json);

        // 1. 无变量：gw1 必须 UNKNOWN
        long noVarId = startViaHttp(2200L, 1, Map.of());
        Map<String, Object> gwNoVar = map(map(getGraphPreview(noVarId).get("nodes")).get("gw1"));
        assertEquals(Boolean.FALSE, gwNoVar.get("predictable"));
        assertEquals("UNKNOWN", gwNoVar.get("routeSource"));

        // 2. 有变量 amount=5000 且 ap1 存在指向 gw1 的待指派规则 → gw1 标记为待上游指派（UNKNOWN）
        long varId = startViaHttp(2200L, 1, Map.of("amount", 5000));
        Map<String, Object> gwVar = map(map(getGraphPreview(varId).get("nodes")).get("gw1"));
        assertEquals("UNKNOWN", gwVar.get("routeSource"));
        assertEquals(Boolean.FALSE, gwVar.get("predictable"));

        // 2b. 纯条件排他网关（无前置指派规则）：有变量 amount=5000 → CONDITION_EVAL 命中 bigAp；缺变量 → UNKNOWN
        String condJson = """
                {
                  "processDefId": 2201, "version": 1, "startNodeKey": "start",
                  "nodes": [
                    { "key": "start", "type": "START", "edges": [{ "target": "ap1" }] },
                    { "key": "ap1", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [88], "edges": [{ "target": "gwCond" }] },
                    { "key": "gwCond", "type": "EXCLUSIVE_GATEWAY", "edges": [
                        { "target": "bigAp", "condition": "amount > 1000" },
                        { "target": "smallAp" }
                      ] },
                    { "key": "bigAp", "type": "APPROVAL", "strategy": "COUNTERSIGN", "assignees": [201, 202], "edges": [{ "target": "end" }] },
                    { "key": "smallAp", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [301], "edges": [{ "target": "end" }] },
                    { "key": "end", "type": "END" }
                  ]
                }
                """;
        registerDef(2201L, "cond-preview-demo", 1, condJson);
        long condVarId = startViaHttp(2201L, 1, Map.of("amount", 5000));
        Map<String, Object> gwCond = map(map(getGraphPreview(condVarId).get("nodes")).get("gwCond"));
        assertEquals("CONDITION_EVAL", gwCond.get("routeSource"));
        assertEquals(Boolean.TRUE, gwCond.get("predictable"));
        assertEquals("PREDICTED", map(map(getGraphPreview(condVarId).get("nodes")).get("bigAp")).get("state"));
        assertEquals("UNSTARTED", map(map(getGraphPreview(condVarId).get("nodes")).get("smallAp")).get("state"));

        // 3. 审批 ap1 时动态指派 gw1 -> smallAp 并指定审批人 [777, 888]
        long ap1TaskId = pendingTasksOfNode(varId, "ap1").getFirst().id();
        postJson("/api/v1/tasks/" + ap1TaskId + "/approve", Map.of(
                "commandId", "desig-ap1",
                "opinion", "改走小额并指派两人",
                "designations", List.of(
                        Map.of("targetNodeKey", "gw1", "designationType", "GATEWAY_BRANCH", "values", List.of("smallAp")),
                        Map.of("targetNodeKey", "smallAp", "designationType", "ASSIGNEE", "values", List.of("777", "888")))),
                88L);
        flushAndWait();

        List<TaskRef> smallTasks = pendingTasksOfNode(varId, "smallAp");
        assertEquals(2, smallTasks.size());
        Set<Long> assignees = smallTasks.stream().map(TaskRef::assigneeId).collect(Collectors.toSet());
        assertEquals(Set.of(777L, 888L), assignees);
        assertEquals("ACTIVE", map(map(getGraphPreview(varId).get("nodes")).get("smallAp")).get("state"));
        assertEquals("UNSTARTED", map(map(getGraphPreview(varId).get("nodes")).get("bigAp")).get("state"));
    }

    // ==================== 场景 E：退回前置节点（DIRECT_RETURN + SEQUENTIAL + START/RESUBMIT） ====================

    /** 方法说明：验证退回前置节点的 DIRECT_RETURN 直达、SEQUENTIAL 顺序重走以及退回 START 后重提直达目标节点。 */
    @Test
    void returnToPreviousNodeDirectAndSequentialAndStartResubmit() throws Exception {
        String json = """
                {
                  "processDefId": 2300, "version": 1, "startNodeKey": "start",
                  "nodes": [
                    { "key": "start", "type": "START", "edges": [{ "target": "apA" }] },
                    { "key": "apA", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [88], "edges": [{ "target": "apB" }] },
                    { "key": "apB", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [100], "edges": [{ "target": "apC" }] },
                    { "key": "apC", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [101],
                      "returnPolicy": { "enabled": true, "mode": "USER_SELECT", "assigneeMode": "CONFIGURED_ASSIGNEES", "allowReturnToStart": true },
                      "edges": [{ "target": "end" }] },
                    { "key": "end", "type": "END" }
                  ]
                }
                """;
        registerDef(2300L, "return-demo", 1, json);

        // 1. DIRECT_RETURN：apC 退回到 apA，apA 通过后直达 apC，跳过 apB
        long directId = startViaHttp(2300L, 1, Map.of());
        approveTask(pendingTasksOfNode(directId, "apA").getFirst().id(), 88L, "dr-a1", "ok");
        approveTask(pendingTasksOfNode(directId, "apB").getFirst().id(), 100L, "dr-b1", "ok");
        long apCTask1 = pendingTasksOfNode(directId, "apC").getFirst().id();
        postJson("/api/v1/tasks/" + apCTask1 + "/reject-to-node", Map.of(
                "commandId", "dr-ret", "targetNodeDefKey", "apA", "returnMode", "DIRECT_RETURN", "opinion", "退回直达"), 101L);
        flushAndWait();
        approveTask(pendingTasksOfNode(directId, "apA").getFirst().id(), 88L, "dr-a2", "重审通过");
        flushAndWait();
        assertEquals(1, pendingTasksOfNode(directId, "apC").size(), "DIRECT_RETURN 应直达 apC");
        assertTrue(pendingTasksOfNode(directId, "apB").isEmpty(), "DIRECT_RETURN 应跳过 apB");

        // 2. SEQUENTIAL：apC 退回到 apA，apA 通过后顺序流向 apB -> apC
        long seqId = startViaHttp(2300L, 1, Map.of());
        approveTask(pendingTasksOfNode(seqId, "apA").getFirst().id(), 88L, "sq-a1", "ok");
        approveTask(pendingTasksOfNode(seqId, "apB").getFirst().id(), 100L, "sq-b1", "ok");
        postJson("/api/v1/tasks/" + pendingTasksOfNode(seqId, "apC").getFirst().id() + "/reject-to-node", Map.of(
                "commandId", "sq-ret", "targetNodeDefKey", "apA", "returnMode", "SEQUENTIAL", "opinion", "顺序重走"), 101L);
        flushAndWait();
        approveTask(pendingTasksOfNode(seqId, "apA").getFirst().id(), 88L, "sq-a2", "ok");
        flushAndWait();
        assertEquals(1, pendingTasksOfNode(seqId, "apB").size(), "SEQUENTIAL 应先流向 apB");
        approveTask(pendingTasksOfNode(seqId, "apB").getFirst().id(), 100L, "sq-b2", "ok");
        flushAndWait();
        assertEquals(1, pendingTasksOfNode(seqId, "apC").size());

        // 3. 退回到 START 节点并重新提交 RESUBMIT（直达 apC）
        postJson("/api/v1/tasks/" + pendingTasksOfNode(seqId, "apC").getFirst().id() + "/reject-to-node", Map.of(
                "commandId", "st-ret", "targetNodeDefKey", "start", "returnMode", "DIRECT_RETURN", "opinion", "退回发起人"), 101L);
        flushAndWait();
        long startTaskId = pendingTasksOfNode(seqId, "start").getFirst().id();
        postJson("/api/v1/tasks/" + startTaskId + "/resubmit", Map.of(
                "commandId", "st-resubmit", "opinion", "修改后重提"), 88L);
        flushAndWait();
        assertEquals(1, pendingTasksOfNode(seqId, "apC").size(), "退回 START 直达模式重提后应直达 apC");
    }

    // ==================== 场景 F：任务级撤回（未收敛 Join 到达撤回 + 跨节点撤回） ====================

    /** 方法说明：验证未收敛 Join 到达可撤回、收敛后禁止撤回，以及实例完成后跨节点撤回可复活重审。 */
    @Test
    void recallUnconvergedJoinArrivalAndCrossNodeTask() throws Exception {
        String json = """
                {
                  "processDefId": 2400, "version": 1, "startNodeKey": "start", "allowRecallAfterComplete": true,
                  "nodes": [
                    { "key": "start", "type": "START", "edges": [{ "target": "pg" }] },
                    { "key": "pg", "type": "PARALLEL_GATEWAY", "edges": [{ "target": "b1" }, { "target": "b2" }] },
                    { "key": "b1", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [88], "edges": [{ "target": "jg" }] },
                    { "key": "b2", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [100], "edges": [{ "target": "jg" }] },
                    { "key": "jg", "type": "JOIN_GATEWAY", "edges": [{ "target": "after" }] },
                    { "key": "after", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [101], "edges": [{ "target": "end" }] },
                    { "key": "end", "type": "END" }
                  ]
                }
                """;
        registerDef(2400L, "recall-join", 1, json);
        long id = startViaHttp(2400L, 1, Map.of());

        long b1TaskId = pendingTasksOfNode(id, "b1").getFirst().id();
        approveTask(b1TaskId, 88L, "rj-b1-1", "先通过");
        flushAndWait();
        assertEquals("WAITING", map(map(getGraphPreview(id).get("nodes")).get("jg")).get("state"));

        // 汇聚尚未放行 → 允许撤回 b1
        postJson("/api/v1/tasks/" + b1TaskId + "/recall", Map.of(
                "commandId", "rj-recall-1", "opinion", "撤回重审"), 88L);
        flushAndWait();
        assertEquals(1, pendingTasksOfNode(id, "b1").size(), "撤回后 b1 应重新回到待办");

        // 重新通过 b1 + 通过 b2 → jg 放行到 after
        approveTask(pendingTasksOfNode(id, "b1").getFirst().id(), 88L, "rj-b1-2", "再通过");
        approveTask(pendingTasksOfNode(id, "b2").getFirst().id(), 100L, "rj-b2-1", "ok");
        flushAndWait();
        assertEquals(1, pendingTasksOfNode(id, "after").size());

        // 汇聚已放行 → 撤回 b1 必须被业务拒绝（409 / WF-3204）
        MvcResult rejectedRecall = mvc.perform(post("/api/v1/tasks/" + b1TaskId + "/recall")
                        .contentType(MediaType.APPLICATION_JSON)
                        .header("X-Operator-Id", "88")
                        .content(mapper.writeValueAsString(Map.of("commandId", "rj-recall-denied"))))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.errorCode").value("WF-3204"))
                .andReturn();
        assertNotNull(rejectedRecall);

        // after 审批完成后，未到达终态前可跨节点撤回（或终态复活）
        long afterTaskId = pendingTasksOfNode(id, "after").getFirst().id();
        approveTask(afterTaskId, 101L, "rj-after-1", "完成");
        flushAndWait();
        assertEquals("COMPLETED", getDetail(id).get("status"));
        postJson("/api/v1/tasks/" + afterTaskId + "/recall", Map.of(
                "commandId", "rj-recall-after", "opinion", "复活重审"), 101L);
        flushAndWait();
        assertEquals("RUNNING", getDetail(id).get("status"));
        assertEquals(1, pendingTasksOfNode(id, "after").size());
    }

    // ==================== 场景 G：批量审批 + taskId 精确搜索 + 404 友好提示 ====================

    /** 方法说明：验证批量审批或签冲突返回 WF-3203、taskId 精确搜索及不存在实例的 404 友好提示。 */
    @Test
    void batchApproveOrSignConflictTaskSearchAndFriendly404() throws Exception {
        String json = """
                {
                  "processDefId": 2500, "version": 1, "startNodeKey": "start",
                  "nodes": [
                    { "key": "start", "type": "START", "edges": [{ "target": "orAp" }] },
                    { "key": "orAp", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [88, 100], "edges": [{ "target": "end" }] },
                    { "key": "end", "type": "END" }
                  ]
                }
                """;
        registerDef(2500L, "batch-or", 1, json);
        long id = startViaHttp(2500L, 1, Map.of());
        List<TaskRef> tasks = pendingTasksOfNode(id, "orAp");
        assertEquals(2, tasks.size());

        // 1. 按 taskId 精确搜索
        long firstTaskId = tasks.get(0).id();
        mvc.perform(get("/api/v1/tasks").param("taskId", String.valueOf(firstTaskId)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(true))
                .andExpect(jsonPath("$.data.length()").value(1))
                .andExpect(jsonPath("$.data[0].id").value(firstTaskId));

        // 2. 不存在的实例 返回 404 / WF-1404
        mvc.perform(get("/api/v1/instances/999999999/graph-preview"))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.errorCode").value("WF-1404"));

        // 3. 批量同意同一个或签节点的两条任务：1 成功、1 返回 WF-3203（节点已终态）
        Map<String, Object> batchResp = postJson("/api/v1/tasks/batch-approve", Map.of(
                "commandId", "batch-or-1",
                "taskIds", List.of(tasks.get(0).id(), tasks.get(1).id()),
                "opinion", "批量测试"), 88L);
        Map<String, Object> batchData = map(batchResp.get("data"));
        assertEquals(1L, num(batchData.get("succeeded")));
        assertEquals(1L, num(batchData.get("failed")));
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> results = (List<Map<String, Object>>) batchData.get("results");
        assertTrue(results.stream().anyMatch(r -> "WF-3203".equals(r.get("errorCode"))),
                "或签第二个任务应明确返回 WF-3203 而不是自动跳过: " + results);
    }

    // ==================== 场景 M-02：并行分支 + 异步子流程 + 兄弟汇聚 + 运行图 ====================

    /** 方法说明：验证并行分支中异步不阻塞子流程启动后父流程直接推进完成，且父终态后子流程仍可独立收敛。 */
    @Test
    void parallelBranchWithAsyncSubProcessConvergesJoinAndGraphPreviewReflectsState() throws Exception {
        String childJson = """
                {
                  "processDefId": 2601, "version": 1, "startNodeKey": "start",
                  "nodes": [
                    { "key": "start", "type": "START", "edges": [{ "target": "childAp" }] },
                    { "key": "childAp", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [88], "edges": [{ "target": "end" }] },
                    { "key": "end", "type": "END" }
                  ]
                }
                """;
        String parentJson = """
                {
                  "processDefId": 2600, "version": 1, "startNodeKey": "start",
                  "nodes": [
                    { "key": "start", "type": "START", "edges": [{ "target": "pg" }] },
                    { "key": "pg", "type": "PARALLEL_GATEWAY", "edges": [{ "target": "asyncSub" }, { "target": "sibling" }] },
                    { "key": "asyncSub", "type": "SUBPROCESS", "subProcessKeys": ["m02-async-child"],
                      "completionCondition": "ALL", "waitForCompletion": false,
                      "edges": [{ "target": "jg" }] },
                    { "key": "sibling", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [100], "edges": [{ "target": "jg" }] },
                    { "key": "jg", "type": "JOIN_GATEWAY", "edges": [{ "target": "after" }] },
                    { "key": "after", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [101], "edges": [{ "target": "end" }] },
                    { "key": "end", "type": "END" }
                  ]
                }
                """;
        registerDef(2601L, "m02-async-child", 1, childJson);
        registerDef(2600L, "m02-async-parent", 1, parentJson);

        long parentId = startViaHttp(2600L, 1, Map.of());
        flushAndWait();

        // 1. 异步子流程已拉起，但父流程 jg 仅等待兄弟分支 sibling
        List<Map<String, Object>> subs = getSubProcesses(parentId);
        assertEquals(1, subs.size(), "异步子流程关系应已创建");
        long childId = num(subs.getFirst().get("childInstanceId"));
        assertEquals("RUNNING", getDetail(childId).get("status"));
        assertEquals("WAITING", map(map(getGraphPreview(parentId).get("nodes")).get("jg")).get("state"));
        assertNotEqualsActive("after", map(getGraphPreview(parentId).get("nodes")));

        // 2. 完成兄弟分支即可汇聚放行至 after（不阻塞等待子流程）
        approveTask(pendingTasksOfNode(parentId, "sibling").getFirst().id(), 100L, "m02-sib", "兄弟完成");
        flushAndWait();
        List<TaskRef> afterTasks = pendingTasksOfNode(parentId, "after");
        assertEquals(1, afterTasks.size(), "异步子流程不应阻塞 Join 汇聚到 after");
        assertEquals("ACTIVE", map(map(getGraphPreview(parentId).get("nodes")).get("after")).get("state"));

        // 3. 父流程先终态 COMPLETED，此时异步子流程仍独立处于 RUNNING
        approveTask(afterTasks.getFirst().id(), 101L, "m02-after", "父完成");
        flushAndWait();
        assertEquals("COMPLETED", getDetail(parentId).get("status"));
        assertTrue(pendingTasksOf(parentId).isEmpty(), "终态父实例不得残留待办任务");
        assertEquals("RUNNING", getDetail(childId).get("status"));

        // 4. 随后完成异步子流程并派发完成事件，父状态不受污染且子关系收敛
        approveTask(pendingTasksOfNode(childId, "childAp").getFirst().id(), 88L, "m02-child", "子完成");
        drainSubProcessEvents();
        assertEquals("COMPLETED", getDetail(childId).get("status"));
        assertEquals("COMPLETED", getDetail(parentId).get("status"));
    }

    // ==================== 场景 M-03：FEEL 复合表达式 + 动态指派覆盖 + 跨节点 ALL_NODE_TASKS 撤回 ====================

    /** 方法说明：验证 FEEL 复合条件被动态指派覆盖、跨节点全员撤回恢复双人待办及重审最新指派生效。 */
    @Test
    void feelExpressionWithDesignationOverrideAndCrossNodeAllTasksRecall() throws Exception {
        String json = """
                {
                  "processDefId": 2700, "version": 1, "startNodeKey": "start",
                  "nodes": [
                    { "key": "start", "type": "START", "edges": [{ "target": "ap1" }] },
                    { "key": "ap1", "type": "APPROVAL", "strategy": "COUNTERSIGN",
                      "recallStrategy": "ALL_NODE_TASKS", "assignees": [88, 100],
                      "designations": [
                        { "targetNodeKey": "gw1", "type": "GATEWAY_BRANCH", "required": false }
                      ],
                      "edges": [{ "target": "gw1" }] },
                    { "key": "gw1", "type": "EXCLUSIVE_GATEWAY", "edges": [
                        { "target": "highAp", "condition": "amount >= 1000 and level in [\\"P7\\", \\"P8\\"]" },
                        { "target": "lowAp" }
                      ] },
                    { "key": "highAp", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [101], "edges": [{ "target": "end" }] },
                    { "key": "lowAp", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [102], "edges": [{ "target": "end" }] },
                    { "key": "end", "type": "END" }
                  ]
                }
                """;
        registerDef(2700L, "m03-feel-desig-recall", 1, json);

        // 变量满足 FEEL 高额 P7 条件，但审批时显式指派 gw1 -> lowAp
        long id = startViaHttp(2700L, 1, Map.of("amount", 2500, "level", "P7"));
        List<TaskRef> ap1Tasks = pendingTasksOfNode(id, "ap1");
        assertEquals(2, ap1Tasks.size());
        long t88 = ap1Tasks.stream().filter(t -> t.assigneeId() == 88L).findFirst().orElseThrow().id();
        long t100 = ap1Tasks.stream().filter(t -> t.assigneeId() == 100L).findFirst().orElseThrow().id();

        approveTask(t88, 88L, "m03-88-1", "ok");
        postJson("/api/v1/tasks/" + t100 + "/approve", Map.of(
                "commandId", "m03-100-1",
                "opinion", "覆写走 lowAp",
                "designations", List.of(Map.of(
                        "targetNodeKey", "gw1",
                        "designationType", "GATEWAY_BRANCH",
                        "values", List.of("lowAp")))),
                100L);
        flushAndWait();

        assertEquals(1, pendingTasksOfNode(id, "lowAp").size(), "动态指派应覆盖 FEEL 条件命中 lowAp");
        assertEquals("ACTIVE", map(map(getGraphPreview(id).get("nodes")).get("lowAp")).get("state"));
        assertEquals("UNSTARTED", map(map(getGraphPreview(id).get("nodes")).get("highAp")).get("state"));

        // 跨节点撤回（ALL_NODE_TASKS）：同时恢复 88 与 100 的待办，并作废下游 lowAp
        postJson("/api/v1/tasks/" + t100 + "/recall", Map.of(
                "commandId", "m03-recall-all",
                "reason", "ALL_NODE_TASKS 复合撤回"), 100L);
        flushAndWait();

        List<TaskRef> restored = pendingTasksOfNode(id, "ap1");
        assertEquals(2, restored.size(), "ALL_NODE_TASKS 应恢复 ap1 全部两名审批人任务");
        assertEquals(Set.of(88L, 100L), restored.stream().map(TaskRef::assigneeId).collect(Collectors.toSet()));
        assertTrue(pendingTasksOfNode(id, "lowAp").isEmpty(), "撤回后下游 lowAp 待办应已作废");

        // 重审时更新指派为 highAp（多次指派以最新为准）并最终完成
        long r88 = restored.stream().filter(t -> t.assigneeId() == 88L).findFirst().orElseThrow().id();
        long r100 = restored.stream().filter(t -> t.assigneeId() == 100L).findFirst().orElseThrow().id();
        approveTask(r88, 88L, "m03-88-2", "重审 ok");
        postJson("/api/v1/tasks/" + r100 + "/approve", Map.of(
                "commandId", "m03-100-2",
                "opinion", "最新指派改走 highAp",
                "designations", List.of(Map.of(
                        "targetNodeKey", "gw1",
                        "designationType", "GATEWAY_BRANCH",
                        "values", List.of("highAp")))),
                100L);
        flushAndWait();

        List<TaskRef> highTasks = pendingTasksOfNode(id, "highAp");
        assertEquals(1, highTasks.size(), "多次指派应以最新指派 highAp 为准");
        approveTask(highTasks.getFirst().id(), 101L, "m03-high", "完成");
        flushAndWait();
        assertEquals("COMPLETED", getDetail(id).get("status"));
        assertTrue(pendingTasksOf(id).isEmpty(), "终态实例不得残留待办任务");
    }

    // ==================== 场景 Z-02 / M-06：单跳委托（双方均可 & 独占模式）+ 代理待办 + 审计 + 双方可撤回 ====================

    /** 方法说明：验证委托双方均可模式、独占模式阻塞原审批人、代理待办合并、审计记录与原审批人/代理人双撤回。 */
    @Test
    void delegationBothAndExclusiveModesWithAuditAndRecall() throws Exception {
        String json = """
                {
                  "processDefId": 2800, "version": 1, "startNodeKey": "start",
                  "nodes": [
                    { "key": "start", "type": "START", "edges": [{ "target": "ap1" }] },
                    { "key": "ap1", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [100], "edges": [{ "target": "ap2" }] },
                    { "key": "ap2", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [101], "edges": [{ "target": "end" }] },
                    { "key": "end", "type": "END" }
                  ]
                }
                """;
        registerDef(2800L, "delegation-e2e", 1, json);

        // 1. 创建“双方均可处理”委托规则（100 -> 200，注意 200 不在白名单中）
        Map<String, Object> bothRuleResp = postJson("/api/v1/delegations", Map.of(
                "principalUserId", 100L,
                "delegateUserId", 200L,
                "processDefId", 2800L,
                "principalCanAct", true), 100L);
        assertEquals(Boolean.TRUE, bothRuleResp.get("success"), bothRuleResp.toString());
        long bothRuleId = num(map(bothRuleResp.get("data")).get("id"));

        long id1 = startViaHttp(2800L, 1, Map.of());
        long t1 = pendingTasksOfNode(id1, "ap1").getFirst().id();

        // 2. 代理人查询待办（含代理）应能看到用户 100 的任务并带 delegated=true 标记
        mvc.perform(get("/api/v1/tasks")
                        .param("assigneeId", "200")
                        .param("status", "0")
                        .param("includeDelegated", "true"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data[0].id").value(t1))
                .andExpect(jsonPath("$.data[0].delegated").value(true))
                .andExpect(jsonPath("$.data[0].delegatedFromUserId").value(100))
                .andExpect(jsonPath("$.data[0].delegationRuleId").value(bothRuleId));

        // 3. 代理人 200 代办通过；检查委托审计记录包含 operatorId=200, delegatorId=100, delegationRuleId
        approveTask(t1, 200L, "del-both-approve", "代审批通过");
        flushAndWait();
        assertEquals(1, pendingTasksOfNode(id1, "ap2").size());

        mvc.perform(get("/api/v1/delegations/records").param("delegationRuleId", String.valueOf(bothRuleId)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.length()").value(1))
                .andExpect(jsonPath("$.data[0].operatorId").value(200))
                .andExpect(jsonPath("$.data[0].delegatorId").value(100))
                .andExpect(jsonPath("$.data[0].delegationRuleId").value(bothRuleId));

        // 4. 原审批人 100 可以撤回代理人 200 的代办操作（满足 A2）
        postJson("/api/v1/tasks/" + t1 + "/recall", Map.of(
                "commandId", "del-principal-recall",
                "reason", "原审批人撤回"), 100L);
        flushAndWait();
        assertEquals(1, pendingTasksOfNode(id1, "ap1").size(), "原审批人撤回后应恢复 ap1 待办");

        // 5. 停用双方均可规则，创建独占委托规则（100 -> 200, principalCanAct=false）
        postJson("/api/v1/delegations/" + bothRuleId + "/disable", Map.of(), 100L);
        Map<String, Object> exclRuleResp = postJson("/api/v1/delegations", Map.of(
                "principalUserId", 100L,
                "delegateUserId", 200L,
                "processDefId", 2800L,
                "principalCanAct", false), 100L);
        assertEquals(Boolean.TRUE, exclRuleResp.get("success"), exclRuleResp.toString());

        // 原审批人 100 亲自审批必须被 403 / WF-3403 拒绝
        mvc.perform(post("/api/v1/tasks/" + t1 + "/approve")
                        .contentType(MediaType.APPLICATION_JSON)
                        .header("X-Operator-Id", "100")
                        .content(mapper.writeValueAsString(Map.of("commandId", "del-blocked", "opinion", "尝试自办"))))
                .andExpect(status().isForbidden())
                .andExpect(jsonPath("$.errorCode").value("WF-3403"));

        // 代理人 200 仍可审批通过，并可由代理人自己撤回
        approveTask(t1, 200L, "del-excl-approve", "独占代办");
        flushAndWait();
        assertEquals(1, pendingTasksOfNode(id1, "ap2").size());
        postJson("/api/v1/tasks/" + t1 + "/recall", Map.of(
                "commandId", "del-delegate-recall",
                "reason", "代理人撤回"), 200L);
        flushAndWait();
        assertEquals(1, pendingTasksOfNode(id1, "ap1").size(), "代理人撤回后应恢复 ap1 待办");
    }

    /**
     * 方法说明：规则在任务已到达审批节点后创建时，双方可办模式必须补发互斥代理待办；
     * 任一方完成后对端任务须在同一变更集内作废，重复创建规则也不得把已配对任务二次派发。
     */
    @Test
    void createsPeerTaskForInFlightDelegationAndPreventsDuplicateDispatch() throws Exception {
        String json = """
                {
                  "processDefId": 2802, "version": 1, "startNodeKey": "start",
                  "nodes": [
                    { "key": "start", "type": "START", "edges": [{ "target": "ap1" }] },
                    { "key": "ap1", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [100], "edges": [{ "target": "end" }] },
                    { "key": "end", "type": "END" }
                  ]
                }
                """;
        registerDef(2802L, "delegation-inflight", 1, json);
        long instanceId = startViaHttp(2802L, 1, Map.of());
        flushAndWait();
        long principalTaskId = pendingTasksOfNode(instanceId, "ap1").getFirst().id();

        Map<String, Object> created = postJson("/api/v1/delegations", Map.of(
                "principalUserId", 100L,
                "delegateUserId", 200L,
                "principalCanAct", true,
                "includeInFlightTasks", true), 100L);
        assertEquals(1L, num(map(created.get("data")).get("inFlightSyncedCount")), created.toString());
        flushAndWait();

        List<TaskInstanceEntity> pending = taskMapper.selectByInstanceId(instanceId).stream()
                .filter(t -> Objects.equals(t.getStatus(), TaskStatus.PENDING.code))
                .toList();
        assertEquals(2, pending.size(), "规则创建后应有原审批人和代理人的一对待办");
        TaskInstanceEntity delegateTask = pending.stream()
                .filter(t -> Objects.equals(t.getAssigneeId(), 200L))
                .findFirst().orElseThrow();
        TaskInstanceEntity principalTask = taskMapper.selectById(principalTaskId);
        assertEquals(100L, delegateTask.getDelegatorId());
        assertNotNull(delegateTask.getDelegationRuleId());
        assertEquals(delegateTask.getId(), principalTask.getDelegationPeerTaskId());
        assertEquals(principalTaskId, delegateTask.getDelegationPeerTaskId());

        // 同一在途任务已经建立配对关系，后续规则不得再向第二个代理人派发重复待办。
        Map<String, Object> second = postJson("/api/v1/delegations", Map.of(
                "principalUserId", 100L,
                "delegateUserId", 201L,
                "principalCanAct", true,
                "includeInFlightTasks", true), 100L);
        assertEquals(0L, num(map(second.get("data")).get("inFlightSyncedCount")), second.toString());

        approveTask(principalTaskId, 100L, "inflight-delegation-approve", "原审批人先处理");
        flushAndWait();
        assertEquals(TaskStatus.VOIDED.code, taskMapper.selectById(delegateTask.getId()).getStatus(),
                "一方完成时代理配对任务必须作废，避免同一节点重复流转");
    }

    /** 方法说明：验证链式转委托（100->200->300）与自代理（100->100）均被拒绝。 */
    @Test
    void delegationRejectsChainedAndSelfDelegation() throws Exception {
        String json = """
                {
                  "processDefId": 2801, "version": 1, "startNodeKey": "start",
                  "nodes": [
                    { "key": "start", "type": "START", "edges": [{ "target": "ap1" }] },
                    { "key": "ap1", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [100], "edges": [{ "target": "end" }] },
                    { "key": "end", "type": "END" }
                  ]
                }
                """;
        registerDef(2801L, "delegation-chain", 1, json);

        // 自代理返回 400 / WF-1001
        mvc.perform(post("/api/v1/delegations")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(mapper.writeValueAsString(Map.of("principalUserId", 100L, "delegateUserId", 100L))))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errorCode").value("WF-1001"));

        // 链式委托 100 -> 200 且 200 -> 300：用户 300 不得代办 100 的任务
        postJson("/api/v1/delegations", Map.of("principalUserId", 100L, "delegateUserId", 200L), 100L);
        postJson("/api/v1/delegations", Map.of("principalUserId", 200L, "delegateUserId", 300L), 200L);

        long id = startViaHttp(2801L, 1, Map.of());
        long t1 = pendingTasksOfNode(id, "ap1").getFirst().id();
        mvc.perform(post("/api/v1/tasks/" + t1 + "/approve")
                        .contentType(MediaType.APPLICATION_JSON)
                        .header("X-Operator-Id", "300")
                        .content(mapper.writeValueAsString(Map.of("commandId", "chain-try", "opinion", "试图链式"))))
                .andExpect(status().isForbidden())
                .andExpect(jsonPath("$.errorCode").value("WF-3403"));
    }

    /**
     * 方法说明：复合验收 M-06 —— 覆盖独占委托在途自动转办 + 比例签(0.66, 3 槽位)叠加双发/独占委托
     * + 未刷盘窗口 /tasks 保留 delegated 标记 + 跨节点 ALL_NODE_TASKS 撤回并重新审批完结。
     */
    @Test
    void delegationExclusiveInFlightAutoTransferAndPercentageCompositeRecall() throws Exception {
        // Part 1：独占委托创建时自动转办已有在途待办
        String singleJson = """
                {
                  "processDefId": 2803, "version": 1, "startNodeKey": "start",
                  "nodes": [
                    { "key": "start", "type": "START", "edges": [{ "target": "ap1" }] },
                    { "key": "ap1", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [100], "edges": [{ "target": "end" }] },
                    { "key": "end", "type": "END" }
                  ]
                }
                """;
        registerDef(2803L, "delegation-excl-inflight", 1, singleJson);
        long exInst = startViaHttp(2803L, 1, Map.of());
        flushAndWait();
        long originalTaskId = pendingTasksOfNode(exInst, "ap1").getFirst().id();

        Map<String, Object> exRuleResp = postJson("/api/v1/delegations", Map.of(
                "principalUserId", 100L,
                "delegateUserId", 200L,
                "processDefId", 2803L,
                "principalCanAct", false,
                "includeInFlightTasks", true), 100L);
        assertEquals(1L, num(map(exRuleResp.get("data")).get("inFlightSyncedCount")), exRuleResp.toString());
        long exRuleId = num(map(exRuleResp.get("data")).get("id"));
        flushAndWait();

        assertEquals(TaskStatus.TRANSFERRED.code, taskMapper.selectById(originalTaskId).getStatus(),
                "独占委托在途自动转办后，原任务应置为 TRANSFERRED");
        List<TaskInstanceEntity> afterTransferPending = pendingTasksOfNode(exInst, "ap1").stream()
                .map(t -> taskMapper.selectById(t.id())).toList();
        assertEquals(1, afterTransferPending.size());
        assertEquals(200L, afterTransferPending.getFirst().getAssigneeId());
        assertEquals(100L, afterTransferPending.getFirst().getDelegatorId());
        assertEquals(exRuleId, afterTransferPending.getFirst().getDelegationRuleId());

        approveTask(afterTransferPending.getFirst().getId(), 200L, "ex-inflight-approve", "独占自动转办后完成");
        flushAndWait();
        assertEquals("COMPLETED", instanceRepo.findById(exInst).orElseThrow().status());

        // Part 2：比例签 0.66（3 槽位）+ 双发(100->200) + 独占(101->201) + 未刷盘查询不丢委托元数据 + 跨节点 ALL_NODE_TASKS 撤回
        String pctJson = """
                {
                  "processDefId": 2804, "version": 1, "startNodeKey": "start",
                  "nodes": [
                    { "key": "start", "type": "START", "edges": [{ "target": "pct" }] },
                    { "key": "pct", "type": "APPROVAL", "strategy": "PERCENTAGE", "percentageThreshold": 0.66,
                      "recallStrategy": "ALL_NODE_TASKS", "assignees": [100, 101, 102], "edges": [{ "target": "after" }] },
                    { "key": "after", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [301], "edges": [{ "target": "end" }] },
                    { "key": "end", "type": "END" }
                  ]
                }
                """;
        registerDef(2804L, "delegation-pct-composite", 1, pctJson);
        postJson("/api/v1/delegations", Map.of(
                "principalUserId", 100L, "delegateUserId", 200L,
                "processDefId", 2804L, "principalCanAct", true), 100L);
        postJson("/api/v1/delegations", Map.of(
                "principalUserId", 101L, "delegateUserId", 201L,
                "processDefId", 2804L, "principalCanAct", false), 101L);

        // 启动后故意不立刻 flushAndWait，检验未刷盘窗口 /tasks 查询仍保留 delegated 元数据
        long pctInst = startViaHttp(2804L, 1, Map.of());
        mvc.perform(get("/api/v1/tasks")
                        .param("assigneeId", "200")
                        .param("status", "0")
                        .param("includeDelegated", "true"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data[0].delegated").value(true))
                .andExpect(jsonPath("$.data[0].delegatedFromUserId").value(100));
        mvc.perform(get("/api/v1/tasks")
                        .param("assigneeId", "201")
                        .param("status", "0")
                        .param("includeDelegated", "true"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data[0].delegated").value(true))
                .andExpect(jsonPath("$.data[0].delegatedFromUserId").value(101));

        flushAndWait();
        List<TaskInstanceEntity> pctTasks = taskMapper.selectByInstanceId(pctInst).stream()
                .filter(t -> Objects.equals(t.getStatus(), TaskStatus.PENDING.code)).toList();
        assertEquals(4, pctTasks.size(), "3 个逻辑槽位（1 双发配对 + 1 独占 + 1 普通）应生成 4 条物理待办");
        long t200 = pctTasks.stream().filter(t -> Objects.equals(t.getAssigneeId(), 200L)).findFirst().orElseThrow().getId();
        long t100 = pctTasks.stream().filter(t -> Objects.equals(t.getAssigneeId(), 100L)).findFirst().orElseThrow().getId();
        long t201 = pctTasks.stream().filter(t -> Objects.equals(t.getAssigneeId(), 201L)).findFirst().orElseThrow().getId();
        long t102 = pctTasks.stream().filter(t -> Objects.equals(t.getAssigneeId(), 102L)).findFirst().orElseThrow().getId();

        // 单槽位代理通过仅 1/3 < 0.66，不得放行；对端 t100 自动作废
        approveTask(t200, 200L, "pct-del-1", "双发代理通过");
        flushAndWait();
        assertEquals(TaskStatus.VOIDED.code, taskMapper.selectById(t100).getStatus());
        assertEquals(0, pendingTasksOfNode(pctInst, "after").size());

        // 独占代理 201 通过，达到 2/3 >= 0.66，推进到 after；t102 自动作废
        approveTask(t201, 201L, "pct-del-2", "独占代理通过");
        flushAndWait();
        assertEquals(1, pendingTasksOfNode(pctInst, "after").size());

        // 201 发起跨节点 ALL_NODE_TASKS 撤回：pct 节点 t200/t201 均恢复 PENDING，互斥失败方 t100 仍保持 VOIDED
        postJson("/api/v1/tasks/" + t201 + "/recall", Map.of(
                "commandId", "pct-del-recall",
                "reason", "复合撤回验证"), 201L);
        flushAndWait();
        assertEquals(0, pendingTasksOfNode(pctInst, "after").size());
        assertEquals(TaskStatus.PENDING.code, taskMapper.selectById(t200).getStatus());
        assertEquals(TaskStatus.PENDING.code, taskMapper.selectById(t201).getStatus());
        assertEquals(TaskStatus.VOIDED.code, taskMapper.selectById(t100).getStatus(),
                "跨节点撤回不应复活双发竞争失败的对端任务");

        // 重审两票后完成
        approveTask(t200, 200L, "pct-re-1", "重审1");
        approveTask(t102, 102L, "pct-re-2", "重审2");
        flushAndWait();
        long afterTask = pendingTasksOfNode(pctInst, "after").getFirst().id();
        approveTask(afterTask, 301L, "pct-after-ok", "终审通过");
        flushAndWait();
        assertEquals("COMPLETED", instanceRepo.findById(pctInst).orElseThrow().status());
    }

    /**
     * 方法说明：复合验收 M-07 —— 验证自动节点 Java Bean + Java SPI + 白名单自定义 Java Class、
     * 写变量驱动 FEEL 网关、/automatic-handlers 目录接口、/graph-preview 摘要、脱敏操作流水与不可逆撤回保护。
     */
    @Test
    void automaticJavaBeanSpiClassWithFeelGatewayAuditPreviewAndIrreversibleRecallGuard() throws Exception {
        // 1. 元数据接口返回已注册 Bean 与 ServiceLoader SPI，且正确展示白名单状态
        mvc.perform(get("/api/v1/automatic-handlers"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(true))
                .andExpect(jsonPath("$.data.classLoadingEnabled").value(true))
                .andExpect(jsonPath("$.data.handlers[?(@.name=='riskScoreBean')].source").value("BEAN"))
                .andExpect(jsonPath("$.data.handlers[?(@.name=='testSpiCalculator')].source").value("SPI"));

        // 2. 复合流程：START -> SCRIPT(BEAN) -> FEEL 排他网关 -> APPROVAL -> SERVICE_TASK(CLASS) -> END
        String json = """
                {
                  "processDefId": 2901, "version": 1, "startNodeKey": "start",
                  "allowRecallAfterComplete": true,
                  "nodes": [
                    { "key": "start", "type": "START", "edges": [{ "target": "scriptCalc" }] },
                    {
                      "key": "scriptCalc", "type": "SCRIPT",
                      "automatic": { "mode": "BEAN", "handler": "riskScoreBean", "params": { "factor": 2 } },
                      "edges": [{ "target": "gw1" }]
                    },
                    {
                      "key": "gw1", "type": "EXCLUSIVE_GATEWAY",
                      "edges": [
                        { "target": "highAp", "condition": "riskScore >= 100 and tier == 'HIGH'" },
                        { "target": "lowAp" }
                      ]
                    },
                    { "key": "highAp", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [100], "edges": [{ "target": "svcClass" }] },
                    { "key": "lowAp", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [101], "edges": [{ "target": "end" }] },
                    {
                      "key": "svcClass", "type": "SERVICE_TASK",
                      "automatic": {
                        "mode": "CLASS",
                        "handler": "com.workflow.runtime.node.TestSpiJavaTaskHandler",
                        "params": { "bonus": 30 }
                      },
                      "edges": [{ "target": "end" }]
                    },
                    { "key": "end", "type": "END" }
                  ]
                }
                """;
        registerDef(2901L, "auto-java-composite", 1, json);

        long instId = startViaHttp(2901L, 1, Map.of("amount", 60, "base", 70));
        flushAndWait();

        // SCRIPT(BEAN) 写入 riskScore=120, tier='HIGH' 并立即驱动 FEEL 排他网关落入 highAp
        List<TaskRef> highTasks = pendingTasksOfNode(instId, "highAp");
        assertEquals(1, highTasks.size(), "SCRIPT(BEAN) 输出变量应驱动 FEEL 排他网关命中 highAp");
        long highTaskId = highTasks.getFirst().id();

        // /graph-preview 应展示 SCRIPT 与 SERVICE_TASK 的 Java 处理器绑定摘要
        Map<String, Object> preview = getGraphPreview(instId);
        Map<String, Object> nodes = map(preview.get("nodes"));
        assertTrue(String.valueOf(map(nodes.get("scriptCalc")).get("summary")).contains("riskScoreBean"));
        assertTrue(String.valueOf(map(nodes.get("svcClass")).get("summary")).contains("TestSpiJavaTaskHandler"));

        // 审批通过进入 SERVICE_TASK(CLASS) 并完成流程
        approveTask(highTaskId, 100L, "auto-java-approve", "高风险审批通过");
        flushAndWait();
        assertEquals("COMPLETED", instanceRepo.findById(instId).orElseThrow().status());

        // 校验自定义 CLASS 处理器写入的变量已持久化到变量表（重启可恢复）
        Map<String, String> persistedVars = new java.util.HashMap<>();
        varMapper.selectByInstanceId(instId).forEach(v -> persistedVars.put(v.getVarKey(), v.getVarValue()));
        assertEquals("120", persistedVars.get("riskScore"));
        assertEquals("100", persistedVars.get("spiResult"));

        // 校验经过不可逆自动节点 SERVICE_TASK 后，上游审批任务禁止撤回（即使开启 allowRecallAfterComplete=true）
        mvc.perform(post("/api/v1/tasks/" + highTaskId + "/recall")
                        .contentType(MediaType.APPLICATION_JSON)
                        .header("X-Operator-Id", "100")
                        .content(mapper.writeValueAsString(Map.of("commandId", "auto-recall-blocked", "reason", "尝试撤回"))))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.errorCode").value("WF-3204"));

        // 校验操作流水包含 SCRIPT_EXEC 与 SERVICE_EXEC，且未泄露 internalSecret 明文
        MvcResult auditRes = mvc.perform(get("/api/v1/instances/" + instId + "/audit-logs"))
                .andExpect(status().isOk())
                .andReturn();
        String auditBody = auditRes.getResponse().getContentAsString();
        assertTrue(auditBody.contains("SCRIPT_EXEC"), auditBody);
        assertTrue(auditBody.contains("SERVICE_EXEC"), auditBody);
        assertTrue(auditBody.contains("riskScoreBean"), auditBody);
        assertFalse(auditBody.contains("DO-NOT-LOG-42"), "操作流水严禁泄露敏感变量明文: " + auditBody);

        // 3. 单独验证 SPI 模式端到端执行（ServiceLoader 发现）
        String spiJson = """
                {
                  "processDefId": 2902, "version": 1, "startNodeKey": "start",
                  "nodes": [
                    { "key": "start", "type": "START", "edges": [{ "target": "spiNode" }] },
                    {
                      "key": "spiNode", "type": "SCRIPT",
                      "automatic": { "mode": "SPI", "handler": "testSpiCalculator", "params": { "bonus": 15 } },
                      "edges": [{ "target": "end" }]
                    },
                    { "key": "end", "type": "END" }
                  ]
                }
                """;
        registerDef(2902L, "auto-spi-e2e", 1, spiJson);
        long spiInst = startViaHttp(2902L, 1, Map.of("base", 25));
        flushAndWait();
        assertEquals("COMPLETED", instanceRepo.findById(spiInst).orElseThrow().status());
        Map<String, String> spiVars = new java.util.HashMap<>();
        varMapper.selectByInstanceId(spiInst).forEach(v -> spiVars.put(v.getVarKey(), v.getVarValue()));
        assertEquals("40", spiVars.get("spiResult"));
    }

    // ==================== 辅助方法 ====================

    /** 方法说明：注册复刻拓扑所需的父流程与 3 个子流程测试定义。 */
    private void registerReplicaDefinitions() {
        String childJson = """
                {
                  "processDefId": 1001, "version": 1, "startNodeKey": "start",
                  "nodes": [
                    { "key": "start", "type": "START", "edges": [{ "target": "a1" }] },
                    { "key": "a1", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [88], "edges": [{ "target": "end" }] },
                    { "key": "end", "type": "END" }
                  ]
                }
                """;
        String parentJson = """
                {
                  "processDefId": 1000, "version": 1, "startNodeKey": "start",
                  "nodes": [
                    { "key": "start", "type": "START", "edges": [{ "target": "parallel_gateway_1" }] },
                    { "key": "parallel_gateway_1", "type": "PARALLEL_GATEWAY", "edges": [
                        { "target": "approve" },
                        { "target": "approval0" },
                        { "target": "approval_2" },
                        { "target": "inclusive_gateway_1" }
                      ] },
                    { "key": "approve", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [88], "edges": [{ "target": "join_gateway0" }] },
                    { "key": "approval0", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [88], "edges": [{ "target": "join_gateway0" }] },
                    { "key": "approval_2", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [88], "edges": [{ "target": "join_gateway0" }] },
                    { "key": "inclusive_gateway_1", "type": "INCLUSIVE_GATEWAY", "edges": [
                        { "target": "approval_3" },
                        { "target": "subprocess01" }
                      ] },
                    { "key": "approval_3", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [88], "edges": [{ "target": "join_gateway_1" }] },
                    { "key": "subprocess01", "type": "SUBPROCESS",
                      "subProcessKeys": ["child-a", "child-b", "child-c"],
                      "completionCondition": "ANY",
                      "onErrorPolicy": "WAIT",
                      "edges": [{ "target": "join_gateway_1" }] },
                    { "key": "join_gateway_1", "type": "JOIN_GATEWAY", "edges": [{ "target": "join_gateway0" }] },
                    { "key": "join_gateway0", "type": "JOIN_GATEWAY", "edges": [{ "target": "approval_5" }] },
                    { "key": "approval_5", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [88], "edges": [{ "target": "ex_after" }] },
                    { "key": "ex_after", "type": "EXCLUSIVE_GATEWAY", "edges": [{ "target": "join_seq1" }] },
                    { "key": "join_seq1", "type": "JOIN_GATEWAY", "edges": [{ "target": "join_seq2" }] },
                    { "key": "join_seq2", "type": "JOIN_GATEWAY", "edges": [{ "target": "end" }] },
                    { "key": "end", "type": "END" }
                  ]
                }
                """;
        registerDef(1001L, "child-a", 1, childJson);
        registerDef(1002L, "child-b", 1, childJson.replace("1001", "1002"));
        registerDef(1003L, "child-c", 1, childJson.replace("1001", "1003"));
        registerDef(1000L, "replica-parent", 1, parentJson);
    }

    /** 方法说明：向内存注册中心与定义仓库同时注册指定版本的定义 JSON。 */
    private void registerDef(long id, String keyName, int version, String json) {
        registry.registerJson(json);
        ProcessDefinitionEntity e = new ProcessDefinitionEntity();
        e.setId(id);
        e.setKeyName(keyName);
        e.setName(keyName);
        e.setVersion(version);
        e.setStatus(1);
        e.setDefinitionJson(json);
        defRepo.save(e);
    }

    /** 方法说明：通过 HTTP 发起流程实例并断言成功，返回 instanceId。 */
    private long startViaHttp(long defId, int version, Map<String, Object> variables) throws Exception {
        Map<String, Object> resp = postJson("/api/v1/instances/start", Map.of(
                "processDefId", defId, "definitionVersion", version, "startedBy", 88L, "variables", variables), 88L);
        assertEquals(Boolean.TRUE, resp.get("success"), resp.toString());
        return num(map(resp.get("data")).get("instanceId"));
    }

    /** 方法说明：通过 HTTP 审批指定任务并断言成功。 */
    private void approveTask(long taskId, long operatorId, String commandId, String opinion) throws Exception {
        Map<String, Object> resp = postJson("/api/v1/tasks/" + taskId + "/approve", Map.of(
                "commandId", commandId, "opinion", opinion), operatorId);
        assertEquals(Boolean.TRUE, resp.get("success"), "审批失败 taskId=" + taskId + " resp=" + resp);
    }

    /** 方法说明：通过 HTTP 查询实例详情并返回 data 映射。 */
    private Map<String, Object> getDetail(long instanceId) throws Exception {
        return map(getJson("/api/v1/instances/" + instanceId).get("data"));
    }

    /** 方法说明：通过 HTTP 查询实例当前节点列表。 */
    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> getCurrentNodes(long instanceId) throws Exception {
        return (List<Map<String, Object>>) getJson("/api/v1/instances/" + instanceId + "/current-nodes").get("data");
    }

    /** 方法说明：通过 HTTP 查询实例的子流程关系列表。 */
    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> getSubProcesses(long instanceId) throws Exception {
        return (List<Map<String, Object>>) getJson("/api/v1/instances/" + instanceId + "/sub-processes").get("data");
    }

    /** 方法说明：通过 HTTP 查询实例运行图预测并返回 data 映射。 */
    private Map<String, Object> getGraphPreview(long instanceId) throws Exception {
        return map(getJson("/api/v1/instances/" + instanceId + "/graph-preview").get("data"));
    }

    /** 方法说明：查询实例所有待办任务并转换为 TaskRef 列表。 */
    private List<TaskRef> pendingTasksOf(long instanceId) throws Exception {
        Map<String, Object> resp = getJson("/api/v1/instances/" + instanceId + "/tasks");
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> list = (List<Map<String, Object>>) resp.get("data");
        return list.stream()
                .filter(t -> num(t.get("status")) == 0L)
                .map(t -> new TaskRef(num(t.get("id")), num(t.get("assigneeId")), String.valueOf(t.get("nodeDefKey"))))
                .toList();
    }

    /** 方法说明：查询实例指定节点上的待办任务列表。 */
    private List<TaskRef> pendingTasksOfNode(long instanceId, String nodeDefKey) throws Exception {
        return pendingTasksOf(instanceId).stream()
                .filter(t -> nodeDefKey.equals(t.nodeDefKey()))
                .toList();
    }

    /** 方法说明：断言预测节点状态不为 ACTIVE，防止汇聚未完成时提前激活下游节点。 */
    private void assertNotEqualsActive(String nodeKey, Map<String, Object> nodes) {
        Object state = map(nodes.get(nodeKey)).get("state");
        assertFalse("ACTIVE".equals(state), nodeKey + " 不应提前变为 ACTIVE，当前=" + state);
    }

    /** 方法说明：发起 GET 请求并断言 200，反序列化为 Map。 */
    private Map<String, Object> getJson(String path) throws Exception {
        MvcResult result = mvc.perform(get(path))
                .andExpect(status().isOk())
                .andReturn();
        return mapper.readValue(result.getResponse().getContentAsString(), MAP_TYPE);
    }

    /** 方法说明：发起带操作人头与 JSON 请求体的 POST 请求并反序列化响应。 */
    private Map<String, Object> postJson(String path, Object body, long operatorId) throws Exception {
        MvcResult result = mvc.perform(post(path)
                        .contentType(MediaType.APPLICATION_JSON)
                        .header("X-Operator-Id", String.valueOf(operatorId))
                        .content(mapper.writeValueAsString(body)))
                .andReturn();
        return mapper.readValue(result.getResponse().getContentAsString(), MAP_TYPE);
    }

    private final Set<Long> dispatchedEventLsns = ConcurrentHashMap.newKeySet();

    /** 方法说明：刷盘并消费已完成子流程事件，驱动子流程完成后的父流程续跑。 */
    private void drainSubProcessEvents() throws Exception {
        flushAndWait();
        for (int round = 0; round < 3; round++) {
            boolean dispatchedAny = false;
            for (ChangeSet cs : List.copyOf(sink.changeSets)) {
                for (EventChange event : cs.getEventChanges()) {
                    if (!SubProcessCoordinator.EVENT_SUB_PROCESS_COMPLETED.equals(event.eventType())) {
                        continue;
                    }
                    long key = Objects.hash(cs.getLsn(), event.instanceId(), event.eventType());
                    if (dispatchedEventLsns.add(key)) {
                        subProcessListener.onEvents(List.of(new DispatchedEvent(
                                cs.getLsn(), event.instanceId(), event.nodeId(),
                                event.eventType(), event.subjectIds(), event.payload(), cs.getLsn())));
                        dispatchedAny = true;
                    }
                }
            }
            if (!dispatchedAny) {
                break;
            }
            flushAndWait();
        }
    }

    /** 方法说明：等待 WriteBuffer 队列排空并短暂等待异步落盘完成。 */
    private void flushAndWait() throws InterruptedException {
        // 等待异步 WriteBuffer 队列排空后再留出短暂落盘窗口，避免高负载下固定休眠偶发竞态
        long deadline = System.currentTimeMillis() + 3_000L;
        while (writeBuffer != null && writeBuffer.queuedCount() > 0 && System.currentTimeMillis() < deadline) {
            Thread.sleep(5);
        }
        Thread.sleep(20);
    }

    /** 方法说明：将任意对象安全转换为 Map，非映射时返回空 Map。 */
    @SuppressWarnings("unchecked")
    private Map<String, Object> map(Object obj) {
        return obj instanceof Map<?, ?> m ? (Map<String, Object>) m : Map.of();
    }

    /** 方法说明：将数值或字符串对象转换为 long。 */
    private long num(Object obj) {
        if (obj instanceof Number n) return n.longValue();
        return Long.parseLong(String.valueOf(obj));
    }

    /** 方法说明：将实例视图转换为 ProcessInstanceEntity，供查询控制器桩读取。 */
    private static com.workflow.persistence.entity.ProcessInstanceEntity toInstanceEntity(WorkflowInstanceView view) {
        com.workflow.persistence.entity.ProcessInstanceEntity entity = new com.workflow.persistence.entity.ProcessInstanceEntity();
        entity.setId(view.instanceId());
        entity.setProcessDefId(view.processDefId());
        entity.setProcessDefVersion(view.definitionVersion());
        entity.setStatus(switch (view.status() == null ? "RUNNING" : view.status()) {
            case "COMPLETED" -> 1;
            case "REJECTED" -> 2;
            case "CANCELED", "TERMINATED" -> 3;
            default -> 0;
        });
        entity.setStartedBy(view.startedBy());
        entity.setStartedAt(view.startedAt());
        entity.setFinishedAt(view.finishedAt());
        entity.setParentProcessInstanceId(view.parentProcessInstanceId());
        entity.setParentActivityId(view.parentActivityId());
        entity.setSubProcessDepth(view.subProcessDepth());
        return entity;
    }

    /** 方法说明：待办任务引用（任务 ID、处理人与节点 key）。 */
    private record TaskRef(long id, long assigneeId, String nodeDefKey) {}

    /** 测试用 @OperatorId 解析器：读取 X-Operator-Id 请求头，缺失默认 88L。 */
    private static class TestOperatorIdResolver implements HandlerMethodArgumentResolver {
        /** 方法说明：仅支持带 @OperatorId 注解的方法参数。 */
        @Override
        public boolean supportsParameter(MethodParameter parameter) {
            return parameter.hasParameterAnnotation(OperatorId.class);
        }
        /** 方法说明：从 X-Operator-Id 请求头解析操作人 ID，缺失或空白时默认 88L。 */
        @Override
        public Object resolveArgument(MethodParameter parameter, ModelAndViewContainer mavContainer,
                                      NativeWebRequest webRequest, WebDataBinderFactory binderFactory) {
            String header = webRequest.getHeader("X-Operator-Id");
            return header == null || header.isBlank() ? 88L : Long.parseLong(header);
        }
    }

    // ==================== 内存持久化测试桩 ====================

    private static class InMemoryDefinitionRepo implements ProcessDefinitionRepository {
        private final Map<Long, ProcessDefinitionEntity> byId = new ConcurrentHashMap<>();
        private final Map<String, ProcessDefinitionEntity> byKey = new ConcurrentHashMap<>();
        /** 方法说明：保存流程定义实体并按主键与业务键建立内存索引。 */
        @Override public void save(ProcessDefinitionEntity entity) {
            byId.put(entity.getId(), entity);
            byKey.put(entity.getKeyName(), entity);
        }
        /** 方法说明：按主键查询流程定义实体。 */
        @Override public Optional<ProcessDefinitionEntity> findById(Long id) { return Optional.ofNullable(byId.get(id)); }
        /** 方法说明：按 keyName 与版本号查找流程定义实体。 */
        @Override public Optional<ProcessDefinitionEntity> findByKeyAndVersion(String keyName, int version) {
            return byId.values().stream().filter(e -> keyName.equals(e.getKeyName()) && e.getVersion() == version).findFirst();
        }
        /** 方法说明：按 keyName 返回最近保存的流程定义实体。 */
        @Override public Optional<ProcessDefinitionEntity> findLatestActiveByKey(String keyName) {
            return Optional.ofNullable(byKey.get(keyName));
        }
        /** 方法说明：返回当前内存中的全部流程定义实体。 */
        @Override public List<ProcessDefinitionEntity> findAll() { return List.copyOf(byId.values()); }
        /** 方法说明：内存仓库版本号占位实现，固定返回 1。 */
        @Override public int getNextVersion(String keyName) { return 1; }
    }

    private static class InMemoryTaskMapper implements TaskInstanceMapper {
        private final Map<Long, TaskInstanceEntity> byId = new ConcurrentHashMap<>();
        private final ExecutionTokenRepository tokenRepo;
        /** 方法说明：构造任务 Mapper 内存桩并注入用于查询活动节点的 Token 仓库。 */
        InMemoryTaskMapper(ExecutionTokenRepository tokenRepo) {
            this.tokenRepo = tokenRepo;
        }
        /** 方法说明：插入任务实体到内存映射。 */
        @Override public int insert(TaskInstanceEntity e) { byId.put(e.getId(), e); return 1; }
        /** 方法说明：批量插入任务实体并返回数量。 */
        @Override public int batchInsert(List<TaskInstanceEntity> list) { list.forEach(this::insert); return list.size(); }
        /** 方法说明：按任务 ID 返回用于路由解析的任务实体。 */
        @Override public TaskInstanceEntity selectRouteInfoById(Long taskId) { return byId.get(taskId); }
        /** 方法说明：从 Token 仓库筛选 ACTIVE/WAITING/JOINING 状态的实例活动节点行。 */
        @Override public List<ActiveNodeRow> selectActiveNodeRows(Long instanceId) {
            return tokenRepo.findByInstanceId(instanceId).stream()
                    .filter(s -> Set.of("ACTIVE", "WAITING", "JOINING").contains(s.token().tokenState().name()))
                    .map(s -> new ActiveNodeRow(s.token().tokenId(), s.token().currentNodeKey()))
                    .toList();
        }
        /** 方法说明：按任务 ID 查询任务实体。 */
        @Override public TaskInstanceEntity selectById(Long taskId) { return byId.get(taskId); }
        /** 方法说明：按节点 ID 查询该节点下的全部任务实体。 */
        @Override public List<TaskInstanceEntity> selectByNodeId(Long nodeId) {
            return byId.values().stream().filter(t -> Objects.equals(t.getNodeId(), nodeId)).toList();
        }
        /** 方法说明：按流程定义 ID 查询任务实体，内存桩仅按定义过滤并限制数量。 */
        @Override public List<TaskInstanceEntity> selectByProcessDefId(Long defId, Long assignee, Integer status, Long beforeId, int limit) {
            return byId.values().stream().filter(t -> Objects.equals(t.getProcessDefId(), defId)).limit(limit).toList();
        }
        /** 方法说明：按任务 ID 列表批量查询任务实体并过滤不存在的 ID。 */
        @Override public List<TaskInstanceEntity> selectByIds(List<Long> ids) {
            return ids.stream().map(byId::get).filter(Objects::nonNull).toList();
        }
        /** 方法说明：按实例 ID 查询任务实体并按 ID 升序返回。 */
        @Override public List<TaskInstanceEntity> selectByInstanceId(Long instanceId) {
            return byId.values().stream()
                    .filter(t -> Objects.equals(t.getInstanceId(), instanceId))
                    .sorted(Comparator.comparing(TaskInstanceEntity::getId))
                    .toList();
        }
        /** 方法说明：按处理人及状态过滤任务实体并限制返回数量。 */
        @Override public List<TaskInstanceEntity> selectByAssignee(Long assigneeId, Integer status, Long beforeId, int limit) {
            return byId.values().stream()
                    .filter(t -> Objects.equals(t.getAssigneeId(), assigneeId))
                    .filter(t -> status == null || Objects.equals(t.getStatus(), status))
                    .limit(limit).toList();
        }
        /** 方法说明：按状态过滤全部任务实体并限制返回数量。 */
        @Override public List<TaskInstanceEntity> selectAll(Integer status, Long beforeId, int limit) {
            return byId.values().stream()
                    .filter(t -> status == null || Objects.equals(t.getStatus(), status))
                    .limit(limit).toList();
        }
        /** 方法说明：按任务 ID 更新状态并递增版本号，任务不存在时返回 0。 */
        @Override public int updateStatusIfVersionMatch(Long id, Integer status, Long expectedVersion) {
            TaskInstanceEntity e = byId.get(id);
            if (e != null) { e.setStatus(status); e.setVersion(e.getVersion() + 1); return 1; }
            return 0;
        }
        /** 方法说明：批量更新任务状态并递增版本号。 */
        @Override public int updateStatusesIfVersionMatch(List<TaskStatusChange> items) {
            for (TaskStatusChange c : items) {
                TaskInstanceEntity e = byId.get(c.taskId());
                if (e != null) { e.setStatus(c.newStatus()); e.setVersion(e.getVersion() + 1); }
            }
            return items.size();
        }
        /** 方法说明：作废指定实例下全部待办任务（status=0 置为 4）。 */
        @Override public int voidPendingByInstance(Long instanceId) {
            int n = 0;
            for (TaskInstanceEntity e : byId.values()) {
                if (Objects.equals(e.getInstanceId(), instanceId) && Objects.equals(e.getStatus(), 0)) {
                    e.setStatus(4); n++;
                }
            }
            return n;
        }
        /** 方法说明：作废指定节点下全部待办任务（status=0 置为 4）。 */
        @Override public int voidPendingByNode(Long nodeId) {
            int n = 0;
            for (TaskInstanceEntity e : byId.values()) {
                if (Objects.equals(e.getNodeId(), nodeId) && Objects.equals(e.getStatus(), 0)) { e.setStatus(4); n++; }
            }
            return n;
        }
        /** 方法说明：作废指定节点下除保留任务外的待办任务。 */
        @Override public int voidPendingByNodeExcluding(Long nodeId, List<Long> excludeIds) {
            int n = 0;
            for (TaskInstanceEntity e : byId.values()) {
                if (Objects.equals(e.getNodeId(), nodeId) && Objects.equals(e.getStatus(), 0)
                        && (excludeIds == null || !excludeIds.contains(e.getId()))) {
                    e.setStatus(4); n++;
                }
            }
            return n;
        }
        /** 方法说明：批量按节点排除作废的任务桩实现，固定返回 0。 */
        @Override public int batchVoidPendingByNodesExcluding(List<?> items) { return 0; }
        /** 方法说明：批量作废多个实例下的待办任务并返回总数量。 */
        @Override public int batchVoidPendingByInstances(List<Long> instanceIds) {
            int n = 0;
            for (Long iid : instanceIds) n += voidPendingByInstance(iid);
            return n;
        }
        /** 方法说明：按处理人查询已办任务（内存测试替身）。 */
        @Override public List<TaskInstanceEntity> selectHandledByAssignee(
                Long assigneeId, Long processDefId, Long beforeId, int limit) {
            return byId.values().stream()
                    .filter(t -> assigneeId == null || Objects.equals(t.getAssigneeId(), assigneeId))
                    .filter(t -> t.getStatus() != null && (t.getStatus() == 1 || t.getStatus() == 2 || t.getStatus() == 3 || t.getStatus() == 5))
                    .filter(t -> processDefId == null || Objects.equals(t.getProcessDefId(), processDefId))
                    .filter(t -> beforeId == null || (t.getId() != null && t.getId() < beforeId))
                    .sorted(Comparator.comparing(TaskInstanceEntity::getId).reversed())
                    .limit(limit)
                    .toList();
        }
        /** 方法说明：更新已存在任务的委托配对引用，模拟生产库持久化双向关系。 */
        @Override public int updateDelegationPeerTaskId(Long taskId, Long peerTaskId) {
            TaskInstanceEntity task = byId.get(taskId);
            if (task == null) return 0;
            task.setDelegationPeerTaskId(peerTaskId);
            return 1;
        }
        /** 方法说明：批量更新已存在任务的委托配对引用（内存测试替身）。 */
        @Override public int batchUpdateDelegationPeerTaskIds(List<PeerLinkUpdate> items) {
            int updated = 0;
            if (items == null) return 0;
            for (PeerLinkUpdate item : items) {
                if (item != null && item.taskId() != null && item.peerTaskId() != null) {
                    TaskInstanceEntity task = byId.get(item.taskId());
                    if (task != null && (item.instanceId() == null || Objects.equals(task.getInstanceId(), item.instanceId()))) {
                        task.setDelegationPeerTaskId(item.peerTaskId());
                        updated++;
                    }
                }
            }
            return updated;
        }
        /** 方法说明：按状态汇总任务数量（内存测试替身）。 */
        @Override public List<StatusCountRow> countByStatus() {
            return byId.values().stream()
                    .collect(java.util.stream.Collectors.groupingBy(
                            t -> t.getStatus() == null ? 0 : t.getStatus(),
                            java.util.stream.Collectors.counting()))
                    .entrySet().stream()
                    .map(e -> new StatusCountRow(e.getKey(), e.getValue()))
                    .toList();
        }
        /** 方法说明：按处理人统计待办任务数（内存测试替身）。 */
        @Override public long countPendingByAssignee(Long assigneeId) {
            return byId.values().stream()
                    .filter(t -> Objects.equals(assigneeId, t.getAssigneeId()) && Objects.equals(0, t.getStatus()))
                    .count();
        }
        /** 方法说明：按处理人统计代理待办数（内存测试替身）。 */
        @Override public long countDelegatedPendingByAssignee(Long assigneeId) {
            return byId.values().stream()
                    .filter(t -> Objects.equals(assigneeId, t.getAssigneeId())
                            && Objects.equals(0, t.getStatus())
                            && t.getDelegatorId() != null)
                    .count();
        }
    }

    private static class InMemoryRelationMapper implements SubProcessRelationMapper {
        private final Map<Long, SubProcessRelationEntity> byChild = new ConcurrentHashMap<>();
        /** 方法说明：批量插入子流程关系并按子实例 ID 建立内存索引。 */
        @Override public int batchInsert(List<SubProcessRelationEntity> list) { list.forEach(this::insert); return list.size(); }
        /** 方法说明：插入单条子流程关系并按子实例 ID 保存。 */
        @Override public int insert(SubProcessRelationEntity e) { byChild.put(e.getChildInstanceId(), e); return 1; }
        /** 方法说明：将指定子流程关系标记为终态并记录完成时间，已终态记录保持不变。 */
        @Override public int markTerminal(Long id, String status, LocalDateTime completedAt) {
            byChild.values().stream()
                    .filter(e -> Objects.equals(e.getId(), id) || Objects.equals(e.getChildInstanceId(), id))
                    .filter(e -> !List.of("COMPLETED", "TERMINATED", "FAILED", "RECALLED", "CANCELED").contains(e.getStatus()))
                    .forEach(e -> { e.setStatus(status); e.setCompletedAt(completedAt); });
            return 1;
        }
        /** 方法说明：重置子流程关系为 CREATED 的桩实现。 */
        @Override public int resetToCreated(Long id) { return 1; }
        /** 方法说明：从撤回状态恢复子流程关系的桩实现。 */
        @Override public int restoreFromRecalled(Long id) { return 1; }
        /** 方法说明：按父实例 ID 与父节点 ID 查询子流程关系。 */
        @Override public List<SubProcessRelationEntity> findByParentNode(Long parentId, Long nodeId) {
            return byChild.values().stream()
                    .filter(e -> Objects.equals(e.getParentInstanceId(), parentId) && Objects.equals(e.getParentNodeId(), nodeId))
                    .toList();
        }
        /** 方法说明：按父实例 ID 查询全部子流程关系。 */
        @Override public List<SubProcessRelationEntity> findByParentInstance(Long parentId) {
            return byChild.values().stream().filter(e -> Objects.equals(e.getParentInstanceId(), parentId)).toList();
        }
        /** 方法说明：查询孤儿子流程关系的桩实现，返回空列表。 */
        @Override public List<SubProcessRelationEntity> findOrphanCreatedAfterId(Long afterId, int limit) { return List.of(); }
        /** 方法说明：查询子实例已终态但关系仍挂起记录的桩实现，返回空列表。 */
        @Override public List<SubProcessRelationEntity> findCreatedWithTerminalChildAfterId(Long afterId, int limit) { return List.of(); }
        /** 方法说明：按子实例 ID 查询对应子流程关系。 */
        @Override public SubProcessRelationEntity findByChildInstance(Long childId) { return byChild.get(childId); }
    }

    private static class InMemoryFormVarMapper implements FormVariableMapper {
        private final Map<Long, Map<String, String>> store = new ConcurrentHashMap<>();
        /** 方法说明：按实例与变量键写入或覆盖表单变量值。 */
        @Override public int upsert(FormVariableEntity e) {
            store.computeIfAbsent(e.getInstanceId(), k -> new ConcurrentHashMap<>()).put(e.getVarKey(), e.getVarValue());
            return 1;
        }
        /** 方法说明：按实例与变量键删除表单变量，存在并删除时返回 1。 */
        @Override public int deleteByInstanceAndKey(Long instanceId, String varKey) {
            Map<String, String> m = store.get(instanceId);
            return m != null && m.remove(varKey) != null ? 1 : 0;
        }
        /** 方法说明：批量写入表单变量并返回数量。 */
        @Override public int batchUpsert(List<FormVariableEntity> list) { list.forEach(this::upsert); return list.size(); }
        /** 方法说明：查询指定实例的全部表单变量实体。 */
        @Override public List<FormVariableEntity> selectByInstanceId(Long instanceId) {
            List<FormVariableEntity> out = new ArrayList<>();
            store.getOrDefault(instanceId, Map.of()).forEach((k, v) -> {
                FormVariableEntity e = new FormVariableEntity();
                e.setInstanceId(instanceId); e.setVarKey(k); e.setVarValue(v);
                out.add(e);
            });
            return out;
        }
    }

    private static class InMemoryDesignationMapper implements NodeDesignationMapper {
        private final List<NodeDesignationEntity> list = new CopyOnWriteArrayList<>();
        /** 方法说明：批量保存动态指派记录到内存列表。 */
        @Override public int batchInsert(List<NodeDesignationEntity> entities) { list.addAll(entities); return entities.size(); }
        /** 方法说明：按实例 ID 查询动态指派记录。 */
        @Override public List<NodeDesignationEntity> selectByInstanceId(Long instId) {
            return list.stream().filter(e -> Objects.equals(e.getInstanceId(), instId)).toList();
        }
    }

    private static class InMemoryReturnRouteMapper implements ReturnRouteStateMapper {
        private final Map<Long, ReturnRouteStateEntity> byId = new ConcurrentHashMap<>();
        /** 方法说明：批量保存退回路由状态并按主键建立索引。 */
        @Override public int batchInsert(List<ReturnRouteStateEntity> entities) {
            entities.forEach(e -> byId.put(e.getId(), e));
            return entities.size();
        }
        /** 方法说明：按主键更新退回路由状态与消费时间。 */
        @Override public int updateStatus(Long id, String status, LocalDateTime consumedAt) {
            ReturnRouteStateEntity e = byId.get(id);
            if (e != null) { e.setStatus(status); e.setConsumedAt(consumedAt); return 1; }
            return 0;
        }
        /** 方法说明：取消指定实例与 Token 下所有 ACTIVE 退回路由并记录消费时间。 */
        @Override public int cancelActiveByToken(Long instanceId, Long tokenId, LocalDateTime consumedAt) {
            int count = 0;
            for (ReturnRouteStateEntity e : byId.values()) {
                if (Objects.equals(e.getInstanceId(), instanceId)
                        && Objects.equals(e.getTokenId(), tokenId)
                        && "ACTIVE".equals(e.getStatus())) {
                    e.setStatus("CANCELED");
                    e.setConsumedAt(consumedAt);
                    count++;
                }
            }
            return count;
        }
        /** 方法说明：查询指定实例下所有 ACTIVE 状态的退回路由。 */
        @Override public List<ReturnRouteStateEntity> selectActiveByInstanceId(Long instId) {
            return byId.values().stream()
                    .filter(e -> Objects.equals(e.getInstanceId(), instId) && "ACTIVE".equals(e.getStatus()))
                    .toList();
        }
    }

    private static class InMemorySink implements StorageSink {
        final List<ChangeSet> changeSets = new CopyOnWriteArrayList<>();
        List<AuditLogEntity> auditRows = java.util.Collections.synchronizedList(new ArrayList<>());
        private final WorkflowInstanceRepository instanceRepo;
        private final ExecutionTokenRepository tokenRepo;
        private final InMemoryTaskMapper taskMapper;
        private final InMemoryRelationMapper relationMapper;
        private final InMemoryFormVarMapper varMapper;
        private final InMemoryDesignationMapper designationMapper;
        private final InMemoryReturnRouteMapper returnRouteMapper;
        private final AtomicLong recordSeq;
        private final JsonMapper mapper;

        /** 方法说明：构造内存存储 Sink，注入各内存 Mapper/仓库及记录与 JSON 序列化依赖。 */
        InMemorySink(WorkflowInstanceRepository instanceRepo, ExecutionTokenRepository tokenRepo,
                     InMemoryTaskMapper taskMapper, InMemoryRelationMapper relationMapper,
                     InMemoryFormVarMapper varMapper, InMemoryDesignationMapper designationMapper,
                     InMemoryReturnRouteMapper returnRouteMapper, AtomicLong recordSeq, JsonMapper mapper) {
            this.instanceRepo = instanceRepo;
            this.tokenRepo = tokenRepo;
            this.taskMapper = taskMapper;
            this.relationMapper = relationMapper;
            this.varMapper = varMapper;
            this.designationMapper = designationMapper;
            this.returnRouteMapper = returnRouteMapper;
            this.recordSeq = recordSeq;
            this.mapper = mapper;
        }

        /** 方法说明：将 ChangeSet 批次的实例、Token、任务、流转记录、子流程关系、变量、指派与退回状态写入内存桩。 */
        @Override
        public void write(int shardKey, List<ChangeSet> batch) {
            for (ChangeSet cs : batch) {
                changeSets.add(cs);
                Long iid = cs.getInstanceId();
                if (cs.getInstanceStartChange() != null) {
                    var sc = cs.getInstanceStartChange();
                    instanceRepo.saveInstance(new WorkflowInstanceView(
                            sc.instanceId(), sc.processDefId(), sc.definitionVersion(), sc.rootTokenId(),
                            sc.status(), sc.startedBy(), sc.variables(), sc.startedAt(), null,
                            sc.parentProcessInstanceId(), sc.parentActivityId(), sc.subProcessDepth()));
                }
                for (ExecutionToken t : cs.getTokenSnapshots()) {
                    tokenRepo.save(iid, cs.getLsn() == null ? 0L : cs.getLsn(), t);
                }
                for (NewTask nt : cs.getNewTasks()) {
                    TaskInstanceEntity te = new TaskInstanceEntity();
                    te.setId(nt.id());
                    te.setInstanceId(iid);
                    te.setNodeId(nt.nodeId());
                    te.setAssigneeId(nt.assigneeId());
                    te.setDelegatorId(nt.delegatorId());
                    te.setDelegationRuleId(nt.delegationRuleId());
                    te.setDelegationPeerTaskId(nt.delegationPeerTaskId());
                    te.setStatus(TaskStatus.PENDING.code);
                    te.setVersion(0L);
                    te.setCreatedAt(LocalDateTime.now());
                    taskMapper.insert(te);
                }
                List<TaskInstanceMapper.PeerLinkUpdate> peerUpdates = cs.getTaskPeerLinkChanges().stream()
                        .filter(link -> link.taskId() != null && link.peerTaskId() != null)
                        .map(link -> new TaskInstanceMapper.PeerLinkUpdate(iid, link.taskId(), link.peerTaskId()))
                        .toList();
                if (!peerUpdates.isEmpty()) {
                    taskMapper.batchUpdateDelegationPeerTaskIds(peerUpdates);
                }
                for (TaskStatusChange tsc : cs.getTaskChanges()) {
                    taskMapper.updateStatusIfVersionMatch(tsc.taskId(), tsc.newStatus(), tsc.expectedVersion());
                }
                if (cs.getNodeStatusChange() != null && cs.getNodeStatusChange().newStatus() != NodeStatus.PENDING) {
                    taskMapper.voidPendingByNodeExcluding(cs.getNodeId(), cs.getNewTasks().stream().map(NewTask::id).toList());
                }
                for (int ai = 0; ai < cs.getAuditEntries().size(); ai++) {
                    AuditEntry ae = cs.getAuditEntries().get(ai);
                    AuditLogEntity row = new AuditLogEntity();
                    row.setId(AuditIdCodec.deterministicId(
                            cs.getLsn() == null ? 0L : cs.getLsn(), iid,
                            ae.nodeId(), ae.taskId(), ae.action(), ae.operatorId(), ai));
                    row.setInstanceId(iid);
                    row.setNodeId(ae.nodeId());
                    row.setTaskId(ae.taskId());
                    row.setOperatorId(ae.operatorId() == null ? 0L : ae.operatorId());
                    row.setAction(ae.action());
                    row.setOpinion(ae.opinion());
                    row.setEffective(ae.effective());
                    row.setTraceId(cs.getTraceId() == null ? "" : cs.getTraceId());
                    row.setDelegatorId(ae.delegatorId());
                    row.setDelegationRuleId(ae.delegationRuleId());
                    row.setCreatedAt(LocalDateTime.now());
                    auditRows.add(row);
                }
                for (TransitionLogChange tr : cs.getTransitionLogChanges()) {
                    instanceRepo.appendRecord(new WorkflowRecordView(
                            tr.recordId() != null ? tr.recordId() : recordSeq.incrementAndGet(),
                            iid, tr.fromNodeDefKey(), tr.toNodeDefKey(),
                            tr.transitionType(), cs.getLsn() == null ? 0L : cs.getLsn(),
                            tr.occurredAt() != null ? tr.occurredAt() : LocalDateTime.now()));
                }
                if (cs.getCurrentNodeChange() != null) {
                    var cn = cs.getCurrentNodeChange();
                    instanceRepo.saveCurrentNode(new CurrentNodeView(
                            cn.instanceId(), cn.nodeId(), cn.nodeDefKey(), cn.status(), cn.activatedAt()));
                }
                if (cs.getInstanceStatusChange() != null) {
                    var sc = cs.getInstanceStatusChange();
                    instanceRepo.findById(iid).ifPresent(existing ->
                            instanceRepo.saveInstance(new WorkflowInstanceView(
                                    existing.instanceId(), existing.processDefId(), existing.definitionVersion(),
                                    existing.rootTokenId(), sc.newStatus(), existing.startedBy(), existing.variables(),
                                    existing.startedAt(), LocalDateTime.now(), existing.parentProcessInstanceId(),
                                    existing.parentActivityId(), existing.subProcessDepth())));
                    if (Set.of("COMPLETED", "REJECTED", "CANCELED", "TERMINATED").contains(sc.newStatus())) {
                        taskMapper.voidPendingByInstance(iid);
                    }
                }
                for (SubProcessRelationChange rc : cs.getSubProcessRelationChanges()) {
                    if ("CREATED".equals(rc.status())) {
                        SubProcessRelationEntity e = new SubProcessRelationEntity();
                        e.setId(rc.id());
                        e.setParentInstanceId(rc.parentInstanceId());
                        e.setParentTokenId(rc.parentTokenId());
                        e.setParentNodeId(rc.parentNodeId());
                        e.setParentNodeDefKey(rc.parentNodeDefKey());
                        e.setChildInstanceId(rc.childInstanceId());
                        e.setChildProcessDefId(rc.childProcessDefId());
                        e.setChildProcessDefVersion(rc.childProcessDefVersion());
                        e.setChildProcessKey(rc.childProcessKey());
                        e.setCompletionCondition(rc.completionCondition().name());
                        e.setRequiredCount(rc.requiredCount());
                        e.setOnErrorPolicy(rc.onErrorPolicy().name());
                        e.setWritebackVariablesJson("[]");
                        e.setStatus(rc.status());
                        e.setCreatedAt(rc.createdAt());
                        relationMapper.insert(e);
                    } else {
                        relationMapper.markTerminal(rc.id(), rc.status(), rc.completedAt());
                    }
                }
                cs.getFormVarChanges().forEach((k, fc) -> {
                    FormVariableEntity fe = new FormVariableEntity();
                    fe.setInstanceId(iid); fe.setVarKey(k); fe.setVarValue(fc.newValue());
                    varMapper.upsert(fe);
                });
                for (NodeDesignationChange dc : cs.getNodeDesignationChanges()) {
                    NodeDesignationEntity de = new NodeDesignationEntity();
                    de.setId(dc.id());
                    de.setInstanceId(dc.instanceId());
                    de.setSourceNodeKey(dc.sourceNodeKey());
                    de.setSourceTaskId(dc.sourceTaskId());
                    de.setOperatorId(dc.operatorId());
                    de.setTargetNodeKey(dc.targetNodeKey());
                    de.setDesignationType(dc.designationType());
                    de.setValuesJson(mapper.writeValueAsString(dc.values()));
                    de.setTriggerLsn(cs.getLsn() == null ? 0L : cs.getLsn());
                    de.setCreatedAt(LocalDateTime.now());
                    designationMapper.batchInsert(List.of(de));
                }
                for (ReturnRouteChange rr : cs.getReturnRouteChanges()) {
                    if (rr.cancelExistingOnToken()) {
                        returnRouteMapper.cancelActiveByToken(rr.instanceId(), rr.tokenId(), LocalDateTime.now());
                    }
                    if ("ACTIVE".equals(rr.status())) {
                        ReturnRouteStateEntity re = new ReturnRouteStateEntity();
                        re.setId(rr.id());
                        re.setInstanceId(rr.instanceId());
                        re.setTokenId(rr.tokenId());
                        re.setReturnFromNodeKey(rr.returnFromNodeKey());
                        re.setReturnToNodeKey(rr.returnToNodeKey());
                        re.setReturnMode(rr.returnMode());
                        re.setAssigneeMode(rr.assigneeMode());
                        re.setStatus(rr.status());
                        re.setTriggerLsn(cs.getLsn() == null ? 0L : cs.getLsn());
                        re.setCreatedAt(LocalDateTime.now());
                        returnRouteMapper.batchInsert(List.of(re));
                    } else {
                        returnRouteMapper.updateStatus(rr.id(), rr.status(), LocalDateTime.now());
                    }
                }
            }
        }

        /** 方法说明：死信写入的空实现，内存测试不产生死信。 */
        @Override public void moveToDeadLetter(ChangeSet changeSet, String detail) { }
        /** 方法说明：返回分片检查点占位值 0。 */
        @Override public long lastCheckpoint(int shardKey) { return 0; }
    }

    private static class InMemoryDelegationRepo implements DelegationRuleRepository {
        private final Map<Long, DelegationRule> store = new ConcurrentHashMap<>();

        @Override
        public List<DelegationRule> findActiveByDelegate(String tenantId, long delegateUserId, LocalDateTime now) {
            return store.values().stream()
                    .filter(r -> r.tenantId().equals(tenantId) && r.delegateUserId() == delegateUserId && r.isActiveAt(now))
                    .toList();
        }

        @Override
        public List<DelegationRule> findActiveByPrincipal(String tenantId, long principalUserId, LocalDateTime now) {
            return store.values().stream()
                    .filter(r -> r.tenantId().equals(tenantId) && r.principalUserId() == principalUserId && r.isActiveAt(now))
                    .toList();
        }

        @Override
        public Optional<DelegationRule> findById(String tenantId, long ruleId) {
            DelegationRule r = store.get(ruleId);
            return (r != null && r.tenantId().equals(tenantId)) ? Optional.of(r) : Optional.empty();
        }

        @Override
        public void save(DelegationRule rule) { store.put(rule.id(), rule); }

        @Override
        public boolean disable(String tenantId, long ruleId) {
            DelegationRule r = store.get(ruleId);
            if (r == null || !r.tenantId().equals(tenantId) || !r.enabled()) return false;
            store.put(ruleId, new DelegationRule(r.id(), r.tenantId(), r.principalUserId(), r.delegateUserId(),
                    r.processDefinitionId(), r.actions(), false, r.validFrom(), r.validTo(), r.principalCanAct()));
            return true;
        }

        @Override
        public boolean enable(String tenantId, long ruleId) {
            DelegationRule r = store.get(ruleId);
            if (r == null || !r.tenantId().equals(tenantId) || r.enabled()) return false;
            store.put(ruleId, new DelegationRule(r.id(), r.tenantId(), r.principalUserId(), r.delegateUserId(),
                    r.processDefinitionId(), r.actions(), true, r.validFrom(), r.validTo(), r.principalCanAct()));
            return true;
        }

        @Override
        public List<DelegationRule> list(String tenantId, Long principalUserId, Long delegateUserId,
                                         Long processDefinitionId, Boolean enabled, int limit) {
            return store.values().stream()
                    .filter(r -> r.tenantId().equals(tenantId))
                    .filter(r -> principalUserId == null || r.principalUserId() == principalUserId)
                    .filter(r -> delegateUserId == null || r.delegateUserId() == delegateUserId)
                    .filter(r -> processDefinitionId == null || processDefinitionId.equals(r.processDefinitionId()))
                    .filter(r -> enabled == null || r.enabled() == enabled)
                    .limit(limit)
                    .toList();
        }
    }
}
