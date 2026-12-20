/** 模块说明：端到端验证退回增强（直送/顺序/用户选择/退回开始节点/历史审批人策略）与动态指派（审批人指派/网关分支指派/最新生效/API契约）。 */
package com.workflow.runtime;

import com.workflow.api.controller.ApprovalController;
import com.workflow.api.controller.TaskQueryController;
import com.workflow.api.dto.ApproveRequest;
import com.workflow.api.dto.Command;
import com.workflow.api.dto.DesignationInput;
import com.workflow.api.dto.TaskActionContextView;
import com.workflow.api.dto.TargetNodeRequest;
import com.workflow.changeset.ChangeSet;
import com.workflow.changeset.NewTask;
import com.workflow.changeset.NodeDesignationChange;
import com.workflow.changeset.ReturnRouteChange;
import com.workflow.changeset.TaskStatusChange;
import com.workflow.changeset.TransitionLogChange;
import com.workflow.common.NodeIdCodec;
import com.workflow.common.enums.ActionType;
import com.workflow.common.enums.TaskStatus;
import com.workflow.definition.compiler.JsonDefinitionCompiler;
import com.workflow.definition.model.CompiledDefinition;
import com.workflow.definition.registry.InMemoryProcessDefinitionRegistry;
import com.workflow.definition.repository.ProcessDefinitionRepository;
import com.workflow.instance.CurrentNodeView;
import com.workflow.instance.StartWorkflowRequest;
import com.workflow.instance.WorkflowInstanceRepository;
import com.workflow.instance.WorkflowInstanceService;
import com.workflow.instance.WorkflowInstanceView;
import com.workflow.instance.WorkflowRecordView;
import com.workflow.persistence.entity.NodeDesignationEntity;
import com.workflow.persistence.entity.ProcessDefinitionEntity;
import com.workflow.persistence.entity.ProcessInstanceEntity;
import com.workflow.persistence.entity.ReturnRouteStateEntity;
import com.workflow.persistence.entity.TaskInstanceEntity;
import com.workflow.persistence.mapper.NodeDesignationMapper;
import com.workflow.persistence.mapper.ReturnRouteStateMapper;
import com.workflow.persistence.mapper.TaskInstanceMapper;
import com.workflow.persistence.mapper.WorkflowInstanceMapper;
import com.workflow.resolver.DefaultCommandResolver;
import com.workflow.resolver.MyBatisTaskRouteRepository;
import com.workflow.resolver.RouteIndex;
import com.workflow.resolver.RouteInfo;
import com.workflow.runtime.applier.DefaultPlannedActionApplier;
import com.workflow.runtime.cache.L1ExecutionTokenCache;
import com.workflow.runtime.cache.NodeStateContainerManager;
import com.workflow.runtime.cache.PendingChangeStore;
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
import com.workflow.runtime.token.DefaultExecutionTokenManager;
import com.workflow.runtime.token.ExecutionTokenRepository;
import com.workflow.runtime.token.StoredExecutionToken;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

import java.lang.reflect.Proxy;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ReturnAndDesignationTest {
    private static final long STARTER = 88L;

    private ObjectMapper objectMapper;
    private JsonDefinitionCompiler compiler;
    private InMemoryProcessDefinitionRegistry registry;
    private AtomicLong idSeq;
    private PendingChangeStore pendingChangeStore;
    private NodeStateContainerManager nodeStateContainerManager;

    private Map<Long, WorkflowInstanceView> instances;
    private Map<Long, ProcessDefinitionEntity> definitions;
    private Map<Long, TaskInstanceEntity> tasks;
    private List<WorkflowRecordView> transitionRecords;
    private List<NodeDesignationEntity> designationRows;
    private Map<Long, ReturnRouteStateEntity> routeRows;
    private Map<Long, ExecutionToken> tokensById;
    private Map<Long, List<ExecutionToken>> tokensByInstance;

    private WorkflowInstanceService instanceService;
    private KernelCommandSubmitter submitter;
    private DefaultCommandResolver commandResolver;
    private RuntimeOverrideLoader overrideLoader;
    private ApprovalController approvalController;
    private TaskQueryController taskQueryController;

    @BeforeEach
    /** 方法说明：装配退回增强与动态指派测试的 Kernel、控制器、内存仓库与镜像表。 */
    void setUp() {
        objectMapper = JsonMapper.builder().findAndAddModules().build();
        compiler = new JsonDefinitionCompiler(objectMapper);
        registry = new InMemoryProcessDefinitionRegistry();
        idSeq = new AtomicLong(1000L);
        pendingChangeStore = new PendingChangeStore();
        instances = new ConcurrentHashMap<>();
        definitions = new ConcurrentHashMap<>();
        tasks = new ConcurrentHashMap<>();
        transitionRecords = new CopyOnWriteArrayList<>();
        designationRows = new CopyOnWriteArrayList<>();
        routeRows = new ConcurrentHashMap<>();
        tokensById = new ConcurrentHashMap<>();
        tokensByInstance = new ConcurrentHashMap<>();

        WorkflowInstanceRepository instanceRepo = inMemoryInstanceRepo();
        ProcessDefinitionRepository defRepo = inMemoryDefRepo();
        TaskInstanceMapper taskMapper = inMemoryTaskMapper();
        WorkflowInstanceMapper instanceMapper = inMemoryInstanceMapper();
        NodeDesignationMapper designationMapper = inMemoryDesignationMapper();
        ReturnRouteStateMapper routeMapper = inMemoryRouteMapper();
        ExecutionTokenRepository tokenRepo = inMemoryTokenRepo();
        nodeStateContainerManager = new NodeStateContainerManager(1000, null, pendingChangeStore);

        overrideLoader = new RuntimeOverrideLoader(
                designationMapper, routeMapper, pendingChangeStore, taskMapper,
                instanceRepo, nodeStateContainerManager, objectMapper);

        ApprovalPlanner planner = new ApprovalPlanner(Map.of(
                com.workflow.common.enums.SignStrategyType.COUNTERSIGN, new CountersignStrategy(),
                com.workflow.common.enums.SignStrategyType.OR_SIGN, new OrSignStrategy(),
                com.workflow.common.enums.SignStrategyType.PERCENTAGE, new PercentageSignStrategy(0.6)));
        var applier = new DefaultPlannedActionApplier();
        com.workflow.runtime.node.NodeDefinitionProvider provider = nodeKey -> {
            throw new IllegalArgumentException("unexpected default resolve: " + nodeKey);
        };
        var approvalExec = new ApprovalNodeExecutor(planner, applier, provider, idSeq::incrementAndGet, objectMapper);
        var startExec = new StartNodeExecutor(provider, null, idSeq::incrementAndGet);
        var endExec = new EndNodeExecutor();
        var router = new DefinitionScopedNodeExecutorRouter(approvalExec, startExec, endExec, approvalExec);
        var tokenMgr = new DefaultExecutionTokenManager(idSeq::incrementAndGet);
        var kernel = new DefaultWorkflowKernel(router, null, tokenMgr, null);

        submitter = new KernelCommandSubmitter(
                kernel, tokenRepo, new L1ExecutionTokenCache(10_000),
                null, null, pendingChangeStore,
                registry, instanceRepo);
        submitter.setNodeStateContainerManager(nodeStateContainerManager);
        submitter.setRuntimeOverrideLoader(overrideLoader);

        RouteIndex inMemoryRouteIndex = inMemoryRouteIndex();
        submitter.setRouteIndex(inMemoryRouteIndex);

        instanceService = new WorkflowInstanceService(
                instanceRepo, idSeq::incrementAndGet, idSeq::incrementAndGet,
                registry, tokenRepo, kernel, null, null, pendingChangeStore,
                null, null, new L1ExecutionTokenCache(10_000));
        instanceService.setNodeStateContainerManager(nodeStateContainerManager);
        instanceService.setRouteIndex(inMemoryRouteIndex);
        instanceService.setCommandSubmitter(submitter);

        // 同步镜像 ChangeSet 到内存表（模拟立即落库 + 保留 pendingChangeStore 行为一致）
        mirrorPendingToStores();

        commandResolver = new DefaultCommandResolver(inMemoryRouteIndex, new MyBatisTaskRouteRepository(taskMapper), submitter);
        approvalController = new ApprovalController(commandResolver);
        taskQueryController = new TaskQueryController(taskMapper, pendingChangeStore, instanceMapper, tokenRepo, registry, null);
        taskQueryController.setDefinitionNameDependencies(defRepo, objectMapper);
        taskQueryController.setActionContextDependencies(overrideLoader, nodeStateContainerManager, planner);
    }

    /** 场景 1：退回后直送（A->B->C->D，D 退回 A，A 通过后直接回到 D，跳过 B、C）及嵌套直送栈。 */
    @Test
    void directReturnAndNestedDirectReturnStackWork() {
        long defId = registerDef(1L, "direct_return_flow", """
                {
                  "processDefId": 1, "version": 1, "startNodeKey": "start",
                  "nodes": [
                    { "key": "start", "type": "START", "edges": [{ "target": "a" }] },
                    { "key": "a", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [101], "edges": [{ "target": "b" }] },
                    { "key": "b", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [102],
                      "returnPolicy": { "mode": "DIRECT_RETURN" }, "edges": [{ "target": "c" }] },
                    { "key": "c", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [103], "edges": [{ "target": "d" }] },
                    { "key": "d", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [104],
                      "returnPolicy": { "mode": "DIRECT_RETURN" }, "edges": [{ "target": "end" }] },
                    { "key": "end", "type": "END" }
                  ]
                }
                """);

        long instId = startInstance(defId, Map.of());
        // 顺序走到 d: a -> b -> c -> d
        approve(pendingTask(instId, "a"), 101L);
        approve(pendingTask(instId, "b"), 102L);
        approve(pendingTask(instId, "c"), 103L);
        TaskInstanceEntity td = pendingTask(instId, "d");

        // d 直送退回 b
        rejectToNode(td, 104L, "b", null, "请补充材料");
        TaskInstanceEntity tb2 = pendingTask(instId, "b");

        // 嵌套：b 再直送退回 a
        rejectToNode(tb2, 102L, "a", null, "请重新确认");
        TaskInstanceEntity ta2 = pendingTask(instId, "a");

        // a 通过 -> 必须直送回 b（栈顶），而不是正常流转
        approve(ta2, 101L);
        assertEquals("b", currentNodeKey(instId));
        TaskInstanceEntity tb3 = pendingTask(instId, "b");

        // b 通过 -> 必须直送回 d（次栈顶），跳过 c！
        approve(tb3, 102L);
        assertEquals("d", currentNodeKey(instId));
        assertTrue(pendingTasks(instId, "c").isEmpty(), "退回直送应跳过中间节点 c");

        // d 通过 -> 结束
        approve(pendingTask(instId, "d"), 104L);
        assertEquals("COMPLETED", instanceStatus(instId));
    }

    /** 场景 2：退回后顺序执行（D 退回 A，A 通过后顺序走 B -> C -> D，并清空历史直送栈）。 */
    @Test
    void sequentialReturnClearsDirectStackAndFlowsInOrder() {
        long defId = registerDef(2L, "seq_return_flow", """
                {
                  "processDefId": 2, "version": 1, "startNodeKey": "start",
                  "nodes": [
                    { "key": "start", "type": "START", "edges": [{ "target": "a" }] },
                    { "key": "a", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [101], "edges": [{ "target": "b" }] },
                    { "key": "b", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [102], "edges": [{ "target": "c" }] },
                    { "key": "c", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [103],
                      "returnPolicy": { "mode": "SEQUENTIAL" }, "edges": [{ "target": "d" }] },
                    { "key": "d", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [104],
                      "returnPolicy": { "mode": "DIRECT_RETURN" }, "edges": [{ "target": "end" }] },
                    { "key": "end", "type": "END" }
                  ]
                }
                """);

        long instId = startInstance(defId, Map.of());
        approve(pendingTask(instId, "a"), 101L);
        approve(pendingTask(instId, "b"), 102L);
        approve(pendingTask(instId, "c"), 103L);

        // 先 d 直送退回 c（压入 DIRECT_RETURN）
        rejectToNode(pendingTask(instId, "d"), 104L, "c", null, "直送回c");
        // 再 c 顺序退回 a（应清空旧直送栈）
        rejectToNode(pendingTask(instId, "c"), 103L, "a", null, "顺序回a");

        // a 通过 -> 顺序走 b -> c -> d
        approve(pendingTask(instId, "a"), 101L);
        assertEquals("b", currentNodeKey(instId));
        approve(pendingTask(instId, "b"), 102L);
        assertEquals("c", currentNodeKey(instId));
        approve(pendingTask(instId, "c"), 103L);
        assertEquals("d", currentNodeKey(instId));
        approve(pendingTask(instId, "d"), 104L);
        assertEquals("COMPLETED", instanceStatus(instId));
    }

    /** 场景 3：USER_SELECT 退回模式（必须指定 DIRECT_RETURN 或 SEQUENTIAL）。 */
    @Test
    void userSelectReturnModeEnforcesChoice() {
        long defId = registerDef(3L, "user_select_flow", """
                {
                  "processDefId": 3, "version": 1, "startNodeKey": "start",
                  "nodes": [
                    { "key": "start", "type": "START", "edges": [{ "target": "a" }] },
                    { "key": "a", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [101], "edges": [{ "target": "b" }] },
                    { "key": "b", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [102], "edges": [{ "target": "c" }] },
                    { "key": "c", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [103],
                      "returnPolicy": { "mode": "USER_SELECT" }, "edges": [{ "target": "end" }] },
                    { "key": "end", "type": "END" }
                  ]
                }
                """);

        long instId = startInstance(defId, Map.of());
        approve(pendingTask(instId, "a"), 101L);
        approve(pendingTask(instId, "b"), 102L);

        // 未传 returnMode 拒绝
        assertThrows(IllegalArgumentException.class,
                () -> rejectToNode(pendingTask(instId, "c"), 103L, "a", null, "未选择"));
        // 非法 returnMode 拒绝
        assertThrows(IllegalArgumentException.class,
                () -> rejectToNode(pendingTask(instId, "c"), 103L, "a", "INVALID", "非法"));

        // 选 DIRECT_RETURN -> a 通过直送回 c
        rejectToNode(pendingTask(instId, "c"), 103L, "a", "DIRECT_RETURN", "直送");
        approve(pendingTask(instId, "a"), 101L);
        assertEquals("c", currentNodeKey(instId));

        // 选 SEQUENTIAL -> a 通过顺序走 b -> c
        rejectToNode(pendingTask(instId, "c"), 103L, "a", "SEQUENTIAL", "顺序");
        approve(pendingTask(instId, "a"), 101L);
        assertEquals("b", currentNodeKey(instId));
    }

    /** 场景 4：退回开始节点（生成发起人待办、仅允许 RESUBMIT 与 WITHDRAW、支持直送/顺序重提与终止）。 */
    @Test
    void returnToStartAllowsOnlyResubmitOrWithdraw() {
        long defId = registerDef(4L, "return_start_flow", """
                {
                  "processDefId": 4, "version": 1, "startNodeKey": "start",
                  "nodes": [
                    { "key": "start", "type": "START", "edges": [{ "target": "a" }] },
                    { "key": "a", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [101], "edges": [{ "target": "b" }] },
                    { "key": "b", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [102],
                      "returnPolicy": { "mode": "USER_SELECT" }, "edges": [{ "target": "end" }] },
                    { "key": "end", "type": "END" }
                  ]
                }
                """);

        // 4A. DIRECT_RETURN 退回开始节点
        long instId = startInstance(defId, Map.of("amount", 10));
        approve(pendingTask(instId, "a"), 101L);
        rejectToNode(pendingTask(instId, "b"), 102L, "start", "DIRECT_RETURN", "退回重填");

        assertEquals("start", currentNodeKey(instId));
        TaskInstanceEntity startTask = pendingTask(instId, "start");
        assertEquals(STARTER, startTask.getAssigneeId());

        // 校验动作上下文标识为 start 退回任务
        var ctxResp = taskQueryController.getTaskActionContext(startTask.getId());
        assertTrue(ctxResp.success());
        TaskActionContextView ctx = ctxResp.data();
        assertTrue(ctx.isStartReturnTask());
        assertEquals("DIRECT_RETURN", ctx.startReturnMode());
        assertEquals("b", ctx.startReturnFromNodeKey());

        // 在 START 上不允许 APPROVE / REJECT / TRANSFER / ADD_SIGN / REJECT_TO_NODE / JUMP_TO_NODE
        assertThrows(IllegalArgumentException.class, () -> approve(startTask, STARTER));
        assertThrows(IllegalArgumentException.class, () -> act(startTask, STARTER, ActionType.REJECT, null, null, null));
        assertThrows(IllegalArgumentException.class, () -> act(startTask, STARTER, ActionType.TRANSFER, 201L, null, null));
        assertThrows(IllegalArgumentException.class, () -> act(startTask, STARTER, ActionType.ADD_SIGN, 201L, null, null));
        assertThrows(IllegalArgumentException.class, () -> act(startTask, STARTER, ActionType.REJECT_TO_NODE, null, "a", null));
        assertThrows(IllegalArgumentException.class, () -> act(startTask, STARTER, ActionType.JUMP_TO_NODE, null, "a", null));

        // RESUBMIT 直送回 b
        resubmit(startTask, STARTER, "已修改金额", Map.of("amount", 999));
        assertEquals("b", currentNodeKey(instId));

        // 4B. SEQUENTIAL 退回开始节点 -> RESUBMIT 顺序走 a -> b
        rejectToNode(pendingTask(instId, "b"), 102L, "start", "SEQUENTIAL", "顺序重走");
        resubmit(pendingTask(instId, "start"), STARTER, "顺序重提", Map.of("amount", 500));
        assertEquals("a", currentNodeKey(instId));

        // 4C. 退回开始节点后允许 WITHDRAW 终止流程
        approve(pendingTask(instId, "a"), 101L);
        rejectToNode(pendingTask(instId, "b"), 102L, "start", "SEQUENTIAL", "终止测试");
        act(pendingTask(instId, "start"), STARTER, ActionType.WITHDRAW, null, null, null);
        assertEquals("CANCELED", instanceStatus(instId));
    }

    /** 场景 5：退回目标约束（固定目标拒绝其他目标；手动选择拒绝未经过节点及白名单外节点）。 */
    @Test
    void returnTargetConstraintsAreEnforced() {
        long defId = registerDef(5L, "return_constraint_flow", """
                {
                  "processDefId": 5, "version": 1, "startNodeKey": "start",
                  "nodes": [
                    { "key": "start", "type": "START", "edges": [{ "target": "a" }] },
                    { "key": "a", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [101], "edges": [{ "target": "b" }] },
                    { "key": "b", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [102],
                      "returnPolicy": { "fixedTargetNodeKey": "start" }, "edges": [{ "target": "c" }] },
                    { "key": "c", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [103],
                      "returnPolicy": { "allowedTargetNodeKeys": ["a"] }, "edges": [{ "target": "d" }] },
                    { "key": "d", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [104], "edges": [{ "target": "end" }] },
                    { "key": "end", "type": "END" }
                  ]
                }
                """);

        long instId = startInstance(defId, Map.of());
        approve(pendingTask(instId, "a"), 101L);
        // b 为固定退回 start，试图退回 a 应拒绝
        assertThrows(IllegalArgumentException.class,
                () -> rejectToNode(pendingTask(instId, "b"), 102L, "a", null, "不允许"));

        approve(pendingTask(instId, "b"), 102L);
        // c 白名单仅 ["a"]，试图退回 b 或未经过的 d 均应拒绝
        assertThrows(IllegalArgumentException.class,
                () -> rejectToNode(pendingTask(instId, "c"), 103L, "b", null, "白名单外"));
        assertThrows(IllegalArgumentException.class,
                () -> rejectToNode(pendingTask(instId, "c"), 103L, "d", null, "未访问"));
        // 退回白名单内的 a 成功
        rejectToNode(pendingTask(instId, "c"), 103L, "a", null, "合法退回");
        assertEquals("a", currentNodeKey(instId));
    }

    /** 场景 6：退回目标审批人策略（5 人比例签 3 人通过，HISTORICAL_APPROVERS 仅派原 3 人，CONFIGURED_ASSIGNEES 派全部 5 人）。 */
    @Test
    void returnAssigneeModeHistoricalVsConfiguredWorks() {
        String baseJson = """
                {
                  "processDefId": %d, "version": 1, "startNodeKey": "start",
                  "nodes": [
                    { "key": "start", "type": "START", "edges": [{ "target": "a" }] },
                    { "key": "a", "type": "APPROVAL", "strategy": "PERCENTAGE", "percentageThreshold": 0.6,
                      "assignees": [101, 102, 103, 104, 105], "edges": [{ "target": "b" }] },
                    { "key": "b", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [201],
                      "returnPolicy": { "mode": "SEQUENTIAL", "assigneeMode": "%s" },
                      "edges": [{ "target": "end" }] },
                    { "key": "end", "type": "END" }
                  ]
                }
                """;

        // 6A. HISTORICAL_APPROVERS
        long defHist = registerDef(61L, "hist_assignees", String.format(baseJson, 61L, "HISTORICAL_APPROVERS"));
        long instHist = startInstance(defHist, Map.of());
        // 让 101, 103, 105 通过（3/5 = 0.6 达标流转到 b）
        approve(pendingTaskByAssignee(instHist, "a", 101L), 101L);
        approve(pendingTaskByAssignee(instHist, "a", 103L), 103L);
        approve(pendingTaskByAssignee(instHist, "a", 105L), 105L);
        assertEquals("b", currentNodeKey(instHist));

        rejectToNode(pendingTask(instHist, "b"), 201L, "a", null, "退回原审批人");
        Set<Long> histAssignees = pendingTasks(instHist, "a").stream()
                .map(TaskInstanceEntity::getAssigneeId).collect(Collectors.toSet());
        assertEquals(Set.of(101L, 103L, 105L), histAssignees, "HISTORICAL_APPROVERS 应仅派发给上一轮实际通过的 3 人");

        // 6B. CONFIGURED_ASSIGNEES
        long defCfg = registerDef(62L, "cfg_assignees", String.format(baseJson, 62L, "CONFIGURED_ASSIGNEES"));
        long instCfg = startInstance(defCfg, Map.of());
        approve(pendingTaskByAssignee(instCfg, "a", 101L), 101L);
        approve(pendingTaskByAssignee(instCfg, "a", 103L), 103L);
        approve(pendingTaskByAssignee(instCfg, "a", 105L), 105L);
        rejectToNode(pendingTask(instCfg, "b"), 201L, "a", null, "退回全部配置人");
        Set<Long> cfgAssignees = pendingTasks(instCfg, "a").stream()
                .map(TaskInstanceEntity::getAssigneeId).collect(Collectors.toSet());
        assertEquals(Set.of(101L, 102L, 103L, 104L, 105L), cfgAssignees, "CONFIGURED_ASSIGNEES 应派发给全部 5 人");
    }

    /** 场景 7：动态审批人指派（静态 assignees 为空、EVERY_APPROVER vs LAST_APPROVER_ONLY、候选白名单校验）。 */
    @Test
    void assigneeDesignationSupportsBothTriggerModesAndCandidateValidation() {
        // 7A. LAST_APPROVER_ONLY（会签：第1人可不填，第2人必填）
        long defLast = registerDef(71L, "des_last_only", """
                {
                  "processDefId": 71, "version": 1, "startNodeKey": "start",
                  "nodes": [
                    { "key": "start", "type": "START", "edges": [{ "target": "a" }] },
                    { "key": "a", "type": "APPROVAL", "strategy": "COUNTERSIGN", "assignees": [101, 102],
                      "designationTriggerMode": "LAST_APPROVER_ONLY",
                      "designations": [{ "targetNodeKey": "b", "type": "ASSIGNEE", "required": true, "multiple": true, "candidateAssigneeIds": [201, 202, 203] }],
                      "edges": [{ "target": "b" }] },
                    { "key": "b", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [], "edges": [{ "target": "end" }] },
                    { "key": "end", "type": "END" }
                  ]
                }
                """);
        long instLast = startInstance(defLast, Map.of());
        // 验证 action-context：第 1 人 willCompleteNodeOnApprove=false，第 2 人为 true
        assertFalse(taskQueryController.getTaskActionContext(pendingTaskByAssignee(instLast, "a", 101L).getId()).data().willCompleteNodeOnApprove());
        approve(pendingTaskByAssignee(instLast, "a", 101L), 101L); // 未传指派仍放行
        assertTrue(taskQueryController.getTaskActionContext(pendingTaskByAssignee(instLast, "a", 102L).getId()).data().willCompleteNodeOnApprove());
        // 最后一人未填必填指派 -> 拒绝
        assertThrows(IllegalArgumentException.class, () -> approve(pendingTaskByAssignee(instLast, "a", 102L), 102L));
        // 指派非候选人 -> 拒绝
        assertThrows(IllegalArgumentException.class, () -> approveWithDesignations(
                pendingTaskByAssignee(instLast, "a", 102L), 102L,
                List.of(new DesignationInput("b", "ASSIGNEE", List.of("999")))));
        // 指派合法候选人 -> 成功并创建对应任务
        approveWithDesignations(
                pendingTaskByAssignee(instLast, "a", 102L), 102L,
                List.of(new DesignationInput("b", "ASSIGNEE", List.of("201", "203"))));
        Set<Long> bAssignees = pendingTasks(instLast, "b").stream().map(TaskInstanceEntity::getAssigneeId).collect(Collectors.toSet());
        assertEquals(Set.of(201L, 203L), bAssignees);

        // 7B. EVERY_APPROVER（每人审批都必填/可覆盖，以最新一次为准）
        long defEvery = registerDef(72L, "des_every", """
                {
                  "processDefId": 72, "version": 1, "startNodeKey": "start",
                  "nodes": [
                    { "key": "start", "type": "START", "edges": [{ "target": "a" }] },
                    { "key": "a", "type": "APPROVAL", "strategy": "COUNTERSIGN", "assignees": [101, 102],
                      "designationTriggerMode": "EVERY_APPROVER",
                      "designations": [{ "targetNodeKey": "b", "type": "ASSIGNEE", "required": true, "multiple": false }],
                      "edges": [{ "target": "b" }] },
                    { "key": "b", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [], "edges": [{ "target": "end" }] },
                    { "key": "end", "type": "END" }
                  ]
                }
                """);
        long instEvery = startInstance(defEvery, Map.of());
        assertThrows(IllegalArgumentException.class, () -> approve(pendingTaskByAssignee(instEvery, "a", 101L), 101L));
        approveWithDesignations(pendingTaskByAssignee(instEvery, "a", 101L), 101L,
                List.of(new DesignationInput("b", "ASSIGNEE", List.of("201"))));
        approveWithDesignations(pendingTaskByAssignee(instEvery, "a", 102L), 102L,
                List.of(new DesignationInput("b", "ASSIGNEE", List.of("202"))));
        Set<Long> everyAssignees = pendingTasks(instEvery, "b").stream().map(TaskInstanceEntity::getAssigneeId).collect(Collectors.toSet());
        assertEquals(Set.of(202L), everyAssignees, "EVERY_APPROVER 应以最新指派 202 为准");
    }

    /** 场景 8 & 9：排他/包容网关分支指派（优先级高于条件表达式）+ 退回后多次指派以最新为准且保留历史。 */
    @Test
    void gatewayBranchDesignationOverridesConditionsAndLatestWinsOnReturn() {
        long defEx = registerDef(81L, "gw_exclusive_des", """
                {
                  "processDefId": 81, "version": 1, "startNodeKey": "start",
                  "nodes": [
                    { "key": "start", "type": "START", "edges": [{ "target": "a" }] },
                    { "key": "a", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [101],
                      "designations": [
                        { "targetNodeKey": "gw", "type": "GATEWAY_BRANCH", "required": false, "multiple": false },
                        { "targetNodeKey": "b2", "type": "ASSIGNEE", "required": false, "multiple": false }
                      ],
                      "edges": [{ "target": "gw" }] },
                    { "key": "gw", "type": "EXCLUSIVE_GATEWAY",
                      "edges": [
                        { "target": "b1", "condition": "amount > 10" },
                        { "target": "b2" }
                      ] },
                    { "key": "b1", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [201],
                      "returnPolicy": { "mode": "SEQUENTIAL" }, "edges": [{ "target": "end" }] },
                    { "key": "b2", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [202],
                      "returnPolicy": { "mode": "SEQUENTIAL" }, "edges": [{ "target": "end" }] },
                    { "key": "end", "type": "END" }
                  ]
                }
                """);

        // 虽然 amount=999 满足 b1 条件，但指派 gw -> b2 且指派 b2 处理人 309，必须优先走 b2 且由 309 审批！
        long inst1 = startInstance(defEx, Map.of("amount", 999));
        approveWithDesignations(pendingTask(inst1, "a"), 101L, List.of(
                new DesignationInput("gw", "GATEWAY_BRANCH", List.of("b2")),
                new DesignationInput("b2", "ASSIGNEE", List.of("309"))));
        assertEquals("b2", currentNodeKey(inst1));
        assertEquals(309L, pendingTask(inst1, "b2").getAssigneeId());

        // 退回 a 后重新指派为 b1，验证最新生效且历史保留多条记录
        rejectToNode(pendingTask(inst1, "b2"), 309L, "a", null, "改走 b1");
        approveWithDesignations(pendingTask(inst1, "a"), 101L, List.of(
                new DesignationInput("gw", "GATEWAY_BRANCH", List.of("b1"))));
        assertEquals("b1", currentNodeKey(inst1));
        long gwHistoryCount = designationRows.stream()
                .filter(d -> d.getInstanceId().equals(inst1) && "gw".equals(d.getTargetNodeKey())).count();
        assertTrue(gwHistoryCount >= 2, "指派记录表应保留多次指派的全部历史");

        // 未指派时回退条件表达式（amount=999 -> b1）
        long inst2 = startInstance(defEx, Map.of("amount", 999));
        approve(pendingTask(inst2, "a"), 101L);
        assertEquals("b1", currentNodeKey(inst2));

        // 包容网关多分支指派（覆盖反向条件）
        long defInc = registerDef(82L, "gw_inclusive_des", """
                {
                  "processDefId": 82, "version": 1, "startNodeKey": "start",
                  "nodes": [
                    { "key": "start", "type": "START", "edges": [{ "target": "a" }] },
                    { "key": "a", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [101],
                      "designations": [{ "targetNodeKey": "gw", "type": "GATEWAY_BRANCH", "required": true, "multiple": true }],
                      "edges": [{ "target": "gw" }] },
                    { "key": "gw", "type": "INCLUSIVE_GATEWAY",
                      "edges": [
                        { "target": "b1", "condition": "x == 1" },
                        { "target": "b2", "condition": "x == 2" },
                        { "target": "b3", "condition": "x == 3" }
                      ] },
                    { "key": "b1", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [201], "edges": [{ "target": "end" }] },
                    { "key": "b2", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [202], "edges": [{ "target": "end" }] },
                    { "key": "b3", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [203], "edges": [{ "target": "end" }] },
                    { "key": "end", "type": "END" }
                  ]
                }
                """);
        long instInc = startInstance(defInc, Map.of("x", 1));
        approveWithDesignations(pendingTask(instInc, "a"), 101L, List.of(
                new DesignationInput("gw", "GATEWAY_BRANCH", List.of("b2", "b3"))));
        assertTrue(pendingTasks(instInc, "b1").isEmpty(), "未被指派的 b1 不应激活");
        assertEquals(1, pendingTasks(instInc, "b2").size());
        assertEquals(1, pendingTasks(instInc, "b3").size());
    }

    /** 场景 10：ApprovalController 与 TaskQueryController 契约验证。 */
    @Test
    void controllersExposeActionContextAndResubmitAndDesignations() {
        long defId = registerDef(91L, "controller_flow", """
                {
                  "processDefId": 91, "version": 1, "startNodeKey": "start",
                  "nodes": [
                    { "key": "start", "type": "START", "edges": [{ "target": "a" }] },
                    { "key": "a", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [101],
                      "designations": [{ "targetNodeKey": "gw", "type": "GATEWAY_BRANCH", "required": true, "multiple": false }],
                      "edges": [{ "target": "gw" }] },
                    { "key": "gw", "type": "EXCLUSIVE_GATEWAY",
                      "edges": [{ "target": "b", "condition": "amount > 50" }, { "target": "end" }] },
                    { "key": "b", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [201],
                      "returnPolicy": { "mode": "DIRECT_RETURN" }, "edges": [{ "target": "end" }] },
                    { "key": "end", "type": "END" }
                  ]
                }
                """);
        long instId = startInstance(defId, Map.of("amount", 10));
        TaskInstanceEntity ta = pendingTask(instId, "a");

        // 检查 action-context 包含网关分支及条件表达式
        var ctxResp = taskQueryController.getTaskActionContext(ta.getId());
        assertTrue(ctxResp.success());
        assertEquals(1, ctxResp.data().designationRules().size());
        assertEquals("GATEWAY_BRANCH", ctxResp.data().designationRules().getFirst().designationType());
        assertEquals(2, ctxResp.data().designationRules().getFirst().gatewayBranches().size());

        // 通过 ApprovalController 提交带 designations 的审批
        var approveResp = approvalController.approve(ta.getId(), new ApproveRequest(
                "cmd-c1", "指派走b", null, 101L,
                List.of(new DesignationInput("gw", "GATEWAY_BRANCH", List.of("b")))), 101L);
        flushMirror(instId);
        assertTrue(approveResp.success());
        assertEquals("b", currentNodeKey(instId));

        // 通过 ApprovalController 退回 start 并 resubmit 直送回 b
        TaskInstanceEntity tb = pendingTask(instId, "b");
        var retResp = approvalController.rejectToNode(tb.getId(), new TargetNodeRequest(
                "cmd-c2", "start", 201L, "退回修改"), 201L);
        flushMirror(instId);
        assertTrue(retResp.success());
        TaskInstanceEntity ts = pendingTask(instId, "start");
        var resubResp = approvalController.resubmit(ts.getId(), new ApproveRequest(
                "cmd-c3", "修改完毕", Map.of("amount", 200), STARTER), STARTER);
        flushMirror(instId);
        assertTrue(resubResp.success());
        assertEquals("b", currentNodeKey(instId));
    }

    // ==================== 辅助方法 ====================

    /** 方法说明：编译注册流程定义并保存流程定义实体。 */
    private long registerDef(long defId, String keyName, String json) {
        CompiledDefinition compiled = compiler.compileArtifacts(json);
        registry.register(compiled);
        ProcessDefinitionEntity entity = new ProcessDefinitionEntity();
        entity.setId(defId);
        entity.setKeyName(keyName);
        entity.setName(keyName);
        entity.setVersion(1);
        entity.setStartNodeKey(compiled.startNodeKey());
        entity.setNodeCount(compiled.graph().nodes().size());
        entity.setDefinitionJson(json);
        entity.setStatus(1);
        definitions.put(defId, entity);
        return defId;
    }

    /** 方法说明：启动流程实例并同步刷入内存镜像。 */
    private long startInstance(long defId, Map<String, Object> vars) {
        var resp = instanceService.start(new StartWorkflowRequest(defId, 1, STARTER, vars));
        flushMirror(resp.instanceId());
        return resp.instanceId();
    }

    /** 方法说明：以 APPROVE 动作提交任务审批。 */
    private void approve(TaskInstanceEntity task, long op) {
        act(task, op, ActionType.APPROVE, null, null, null, null, null);
    }

    /** 方法说明：携带动态指派参数提交任务审批。 */
    private void approveWithDesignations(TaskInstanceEntity task, long op, List<DesignationInput> designations) {
        act(task, op, ActionType.APPROVE, null, null, null, null, designations);
    }

    /** 方法说明：提交退回指定节点的决定，可携带退回模式。 */
    private void rejectToNode(TaskInstanceEntity task, long op, String targetNode, String returnMode, String opinion) {
        act(task, op, ActionType.REJECT_TO_NODE, null, targetNode, returnMode, opinion, null);
    }

    /** 方法说明：提交退回开始节点后的重新提交动作及变量。 */
    private void resubmit(TaskInstanceEntity task, long op, String opinion, Map<String, Object> vars) {
        Command cmd = new Command();
        cmd.setCommandId("cmd-" + idSeq.incrementAndGet());
        cmd.setTaskId(task.getId());
        cmd.setInstanceId(task.getInstanceId());
        cmd.setNodeId(task.getNodeId());
        cmd.setAction(ActionType.RESUBMIT);
        cmd.setOperatorId(op);
        cmd.setOpinion(opinion);
        if (vars != null && !vars.isEmpty()) {
            cmd.getExtra().put("variables", vars);
        }
        commandResolver.resolve(cmd);
        flushMirror(task.getInstanceId());
    }

    /** 方法说明：构造六参任务动作命令并委托八参重载执行。 */
    private void act(TaskInstanceEntity task, long op, ActionType action,
                     Long targetAssignee, String targetNode, String opinion) {
        act(task, op, action, targetAssignee, targetNode, null, opinion, null);
    }

    /** 方法说明：构造完整任务动作命令，解析执行并同步刷入内存镜像。 */
    private void act(TaskInstanceEntity task, long op, ActionType action,
                     Long targetAssignee, String targetNode, String returnMode,
                     String opinion, List<DesignationInput> designations) {
        Command cmd = new Command();
        cmd.setCommandId("cmd-" + idSeq.incrementAndGet());
        cmd.setTaskId(task.getId());
        cmd.setInstanceId(task.getInstanceId());
        cmd.setNodeId(task.getNodeId());
        cmd.setAction(action);
        cmd.setOperatorId(op);
        cmd.setTargetAssigneeId(targetAssignee);
        cmd.setTargetNodeDefKey(targetNode);
        cmd.setOpinion(opinion);
        if (returnMode != null) {
            cmd.getExtra().put("returnMode", returnMode);
        }
        if (designations != null) {
            cmd.getExtra().put("designations", designations);
        }
        commandResolver.resolve(cmd);
        flushMirror(task.getInstanceId());
    }

    /** 方法说明：占位钩子，内存镜像统一在 flushMirror 中同步。 */
    private void mirrorPendingToStores() {
        // 占位：所有提交在 flushMirror 中显式同步到内存表，同时保持 pendingChangeStore 一致
    }

    /** 方法说明：将待刷盘变更集应用到实例、任务、日志、指派与退回路由内存表。 */
    private void flushMirror(long instanceId) {
        List<ChangeSet> all = pendingChangeStore.getAll(instanceId);
        for (ChangeSet cs : all) {
            long lsn = cs.getLsn() == null ? idSeq.incrementAndGet() : cs.getLsn();
            if (cs.getInstanceStartChange() != null) {
                var st = cs.getInstanceStartChange();
                instances.put(instanceId, new WorkflowInstanceView(
                        instanceId, st.processDefId(), st.definitionVersion(), st.rootTokenId(),
                        st.status(), st.startedBy(), st.variables(), st.startedAt(), null));
            }
            if (cs.getInstanceStatusChange() != null) {
                var prev = instances.get(instanceId);
                if (prev != null) {
                    instances.put(instanceId, new WorkflowInstanceView(
                            prev.instanceId(), prev.processDefId(), prev.definitionVersion(), prev.rootTokenId(),
                            cs.getInstanceStatusChange().newStatus(), prev.startedBy(), prev.variables(),
                            prev.startedAt(), LocalDateTime.now()));
                }
            }
            for (NewTask nt : cs.getNewTasks()) {
                TaskInstanceEntity te = new TaskInstanceEntity();
                te.setId(nt.id());
                te.setInstanceId(instanceId);
                te.setNodeId(nt.nodeId());
                te.setAssigneeId(nt.assigneeId());
                te.setStatus(0);
                te.setVersion(0L);
                te.setCreatedAt(LocalDateTime.now());
                tasks.putIfAbsent(nt.id(), te);
            }
            for (TaskStatusChange tc : cs.getTaskChanges()) {
                TaskInstanceEntity te = tasks.get(tc.taskId());
                if (te != null) {
                    te.setStatus(tc.newStatus());
                    te.setVersion(te.getVersion() + 1);
                    te.setFinishedAt(tc.newStatus() == 0 ? null : LocalDateTime.now());
                }
            }
            for (TransitionLogChange tl : cs.getTransitionLogChanges()) {
                transitionRecords.add(new WorkflowRecordView(
                        tl.recordId(), instanceId, tl.fromNodeDefKey(), tl.toNodeDefKey(),
                        tl.transitionType(), lsn, tl.occurredAt()));
            }
            for (NodeDesignationChange dc : cs.getNodeDesignationChanges()) {
                boolean exists = designationRows.stream().anyMatch(e -> e.getId() == dc.id());
                if (!exists) {
                    NodeDesignationEntity ent = new NodeDesignationEntity();
                    ent.setId(dc.id());
                    ent.setInstanceId(instanceId);
                    ent.setSourceNodeKey(dc.sourceNodeKey());
                    ent.setSourceTaskId(dc.sourceTaskId());
                    ent.setOperatorId(dc.operatorId());
                    ent.setTargetNodeKey(dc.targetNodeKey());
                    ent.setDesignationType(dc.designationType());
                    ent.setValuesJson(objectMapper.writeValueAsString(dc.values()));
                    ent.setTriggerLsn(lsn);
                    ent.setCreatedAt(LocalDateTime.now());
                    designationRows.add(ent);
                }
            }
            for (ReturnRouteChange rc : cs.getReturnRouteChanges()) {
                if (rc.cancelExistingOnToken()) {
                    routeRows.values().forEach(r -> {
                        if (r.getInstanceId().equals(instanceId) && r.getTokenId().equals(rc.tokenId())
                                && "ACTIVE".equals(r.getStatus())) {
                            r.setStatus("CANCELED");
                            r.setConsumedAt(LocalDateTime.now());
                        }
                    });
                }
                if ("ACTIVE".equalsIgnoreCase(rc.status()) && rc.id() > 0L) {
                    ReturnRouteStateEntity ent = new ReturnRouteStateEntity();
                    ent.setId(rc.id());
                    ent.setInstanceId(instanceId);
                    ent.setTokenId(rc.tokenId());
                    ent.setReturnFromNodeKey(rc.returnFromNodeKey());
                    ent.setReturnToNodeKey(rc.returnToNodeKey());
                    ent.setReturnMode(rc.returnMode());
                    ent.setAssigneeMode(rc.assigneeMode());
                    ent.setStatus("ACTIVE");
                    ent.setTriggerLsn(lsn);
                    ent.setCreatedAt(LocalDateTime.now());
                    routeRows.put(rc.id(), ent);
                } else if (rc.id() > 0L) {
                    ReturnRouteStateEntity ent = routeRows.get(rc.id());
                    if (ent != null) {
                        ent.setStatus(rc.status().toUpperCase());
                        ent.setConsumedAt(LocalDateTime.now());
                    }
                }
            }
        }
        pendingChangeStore.evict(instanceId);
    }

    /** 方法说明：按实例与节点 key 查询内存中的待办任务列表。 */
    private List<TaskInstanceEntity> pendingTasks(long instanceId, String nodeKey) {
        List<ExecutionToken> instTokens = tokensByInstance.getOrDefault(instanceId, List.of());
        Set<Long> nodeIds = instTokens.stream()
                .map(t -> NodeIdCodec.nodeIdFor(t.tokenId(), nodeKey))
                .collect(Collectors.toSet());
        return tasks.values().stream()
                .filter(t -> t.getInstanceId() == instanceId && t.getStatus() == 0 && nodeIds.contains(t.getNodeId()))
                .sorted(Comparator.comparingLong(TaskInstanceEntity::getId))
                .toList();
    }

    /** 方法说明：获取实例指定节点的首个待办任务并断言存在。 */
    private TaskInstanceEntity pendingTask(long instanceId, String nodeKey) {
        List<TaskInstanceEntity> list = pendingTasks(instanceId, nodeKey);
        assertFalse(list.isEmpty(), "Expected pending task at node " + nodeKey + " for instance " + instanceId);
        return list.getFirst();
    }

    /** 方法说明：按处理人查询实例指定节点的待办任务，不存在时抛出断言错误。 */
    private TaskInstanceEntity pendingTaskByAssignee(long instanceId, String nodeKey, long assigneeId) {
        return pendingTasks(instanceId, nodeKey).stream()
                .filter(t -> t.getAssigneeId() == assigneeId)
                .findFirst()
                .orElseThrow(() -> new AssertionError("No pending task at " + nodeKey + " for assignee " + assigneeId));
    }

    /** 方法说明：读取实例当前 ACTIVE Token 所在节点 key。 */
    private String currentNodeKey(long instanceId) {
        return tokensByInstance.getOrDefault(instanceId, List.of()).stream()
                .filter(t -> t.tokenState() == com.workflow.runtime.model.TokenState.ACTIVE)
                .map(ExecutionToken::currentNodeKey)
                .findFirst()
                .orElse(null);
    }

    /** 方法说明：读取内存实例的当前状态。 */
    private String instanceStatus(long instanceId) {
        return instances.get(instanceId).status();
    }

    // ==================== 内存测试替身 ====================

    /** 方法说明：创建基于内存映射的流程实例仓库替身。 */
    private WorkflowInstanceRepository inMemoryInstanceRepo() {
        return new WorkflowInstanceRepository() {
            /** 方法说明：保存流程实例视图到内存仓库（测试替身）。 */
            @Override public void saveInstance(WorkflowInstanceView inst) { instances.put(inst.instanceId(), inst); }
            /** 方法说明：保存实例当前节点（测试替身）。 */
            @Override public void saveCurrentNode(CurrentNodeView cn) { }
            /** 方法说明：追加实例流转记录（测试替身写入内存列表）。 */
            @Override public void appendRecord(WorkflowRecordView rec) { transitionRecords.add(rec); }
            /** 方法说明：按主键查询记录（测试替身返回内存对象）。 */
            @Override public Optional<WorkflowInstanceView> findById(Long id) { return Optional.ofNullable(instances.get(id)); }
            /** 方法说明：查询实例当前节点列表（测试替身）。 */
            @Override public List<CurrentNodeView> findCurrentNodes(Long id) { return List.of(); }
            /** 方法说明：按实例 ID 查询流转记录（测试替身）。 */
            @Override public List<WorkflowRecordView> findRecords(Long id) {
                return transitionRecords.stream().filter(r -> r.instanceId().equals(id)).toList();
            }
        };
    }

    /** 方法说明：创建基于内存映射的流程定义仓库替身。 */
    private ProcessDefinitionRepository inMemoryDefRepo() {
        return new ProcessDefinitionRepository() {
            /** 方法说明：保存记录到内存仓库（测试替身）。 */
            @Override public void save(ProcessDefinitionEntity entity) {
                definitions.put(entity.getId(), entity);
            }
            /** 方法说明：按主键查询记录（测试替身返回内存对象）。 */
            @Override public Optional<ProcessDefinitionEntity> findById(Long id) {
                return Optional.ofNullable(definitions.get(id));
            }
            /** 方法说明：按流程 key 与版本查询定义（测试替身）。 */
            @Override public Optional<ProcessDefinitionEntity> findByKeyAndVersion(String key, int version) {
                return definitions.values().stream()
                        .filter(d -> key.equals(d.getKeyName()) && d.getVersion() == version).findFirst();
            }
            /** 方法说明：查询全部流程定义（测试替身返回内存副本）。 */
            @Override public List<ProcessDefinitionEntity> findAll() { return new ArrayList<>(definitions.values()); }
            /** 方法说明：返回流程定义下一个版本号（测试替身固定为 1）。 */
            @Override public int getNextVersion(String keyName) { return 1; }
        };
    }

    /** 方法说明：创建基于内存映射的 ExecutionToken 仓库替身。 */
    private ExecutionTokenRepository inMemoryTokenRepo() {
        Map<Long, Long> tokenLsn = new ConcurrentHashMap<>();
        return new ExecutionTokenRepository() {
            /** 方法说明：保存记录到内存仓库（测试替身）。 */
            @Override public void save(Long instanceId, long lastAppliedLsn, ExecutionToken token) {
                tokensById.put(token.tokenId(), token);
                tokenLsn.put(token.tokenId(), lastAppliedLsn);
                tokensByInstance.compute(instanceId, (k, list) -> {
                    List<ExecutionToken> updated = new ArrayList<>(list == null ? List.of() : list);
                    updated.removeIf(t -> t.tokenId() == token.tokenId());
                    updated.add(token);
                    return updated;
                });
            }
            /** 方法说明：仅当 LSN 更新时保存 Token 快照（测试替身）。 */
            @Override public boolean saveIfNewer(Long instanceId, long lastAppliedLsn, ExecutionToken token) {
                Long prev = tokenLsn.get(token.tokenId());
                if (prev != null && lastAppliedLsn <= prev) {
                    return false;
                }
                save(instanceId, lastAppliedLsn, token);
                return true;
            }
            /** 方法说明：按主键查询记录（测试替身返回内存对象）。 */
            @Override public Optional<StoredExecutionToken> findById(Long tokenId) {
                ExecutionToken t = tokensById.get(tokenId);
                if (t == null) return Optional.empty();
                long lsn = tokenLsn.getOrDefault(tokenId, 0L);
                return tokensByInstance.entrySet().stream()
                        .filter(e -> e.getValue().stream().anyMatch(x -> x.tokenId() == tokenId))
                        .map(e -> new StoredExecutionToken(e.getKey(), lsn, t))
                        .findFirst();
            }
            /** 方法说明：按实例 ID 查询记录列表（测试替身）。 */
            @Override public List<StoredExecutionToken> findByInstanceId(Long instanceId) {
                return tokensByInstance.getOrDefault(instanceId, List.of()).stream()
                        .map(t -> new StoredExecutionToken(instanceId, tokenLsn.getOrDefault(t.tokenId(), 0L), t)).toList();
            }
        };
    }

    /** 方法说明：创建仅缓存任务路由的内存路由索引替身。 */
    private RouteIndex inMemoryRouteIndex() {
        Map<Long, RouteInfo> taskRoutes = new ConcurrentHashMap<>();
        return new RouteIndex() {
            /** 方法说明：按任务 ID 查询路由信息（测试替身）。 */
            @Override public Optional<RouteInfo> getTaskRoute(Long taskId) { return Optional.ofNullable(taskRoutes.get(taskId)); }
            /** 方法说明：缓存任务路由信息（测试替身）。 */
            @Override public void putTaskRoute(Long taskId, RouteInfo route) { taskRoutes.put(taskId, route); }
            /** 方法说明：查询实例活动节点列表（测试替身）。 */
            @Override public List<Long> getActiveNodes(Long instanceId) { return List.of(); }
            /** 方法说明：登记实例活动节点（测试替身）。 */
            @Override public void putActiveNode(Long instanceId, Long nodeId) { }
            /** 方法说明：移除实例活动节点（测试替身）。 */
            @Override public void removeActiveNode(Long instanceId, Long nodeId) { }
        };
    }

    /** 方法说明：创建基于动态代理的内存任务 Mapper 替身。 */
    private TaskInstanceMapper inMemoryTaskMapper() {
        return (TaskInstanceMapper) Proxy.newProxyInstance(
                TaskInstanceMapper.class.getClassLoader(),
                new Class<?>[]{TaskInstanceMapper.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "selectById" -> tasks.get(args[0]);
                    case "selectRouteInfoById" -> tasks.get(args[0]);
                    case "selectByNodeId" -> tasks.values().stream()
                            .filter(t -> args[0].equals(t.getNodeId())).toList();
                    case "selectByInstanceId" -> tasks.values().stream()
                            .filter(t -> args[0].equals(t.getInstanceId())).toList();
                    case "selectByIds" -> ((List<Long>) args[0]).stream()
                            .map(tasks::get).filter(java.util.Objects::nonNull).toList();
                    default -> null;
                });
    }

    /** 方法说明：创建基于动态代理的内存实例查询 Mapper 替身。 */
    private WorkflowInstanceMapper inMemoryInstanceMapper() {
        return (WorkflowInstanceMapper) Proxy.newProxyInstance(
                WorkflowInstanceMapper.class.getClassLoader(),
                new Class<?>[]{WorkflowInstanceMapper.class},
                (proxy, method, args) -> {
                    if ("findInstanceById".equals(method.getName())) {
                        WorkflowInstanceView view = instances.get(args[0]);
                        if (view == null) return Optional.empty();
                        ProcessInstanceEntity ent = new ProcessInstanceEntity();
                        ent.setId(view.instanceId());
                        ent.setProcessDefId(view.processDefId());
                        ent.setProcessDefVersion(view.definitionVersion());
                        ent.setStatus(0);
                        ent.setStartedBy(view.startedBy());
                        return Optional.of(ent);
                    }
                    if ("findInstancesByIds".equals(method.getName())) {
                        List<ProcessInstanceEntity> list = new ArrayList<>();
                        for (Long id : (List<Long>) args[0]) {
                            WorkflowInstanceView view = instances.get(id);
                            if (view != null) {
                                ProcessInstanceEntity ent = new ProcessInstanceEntity();
                                ent.setId(view.instanceId());
                                ent.setProcessDefId(view.processDefId());
                                ent.setProcessDefVersion(view.definitionVersion());
                                ent.setStatus(0);
                                ent.setStartedBy(view.startedBy());
                                list.add(ent);
                            }
                        }
                        return list;
                    }
                    return null;
                });
    }

    /** 方法说明：创建基于动态代理的动态指派 Mapper 替身，支持按实例排序查询。 */
    private NodeDesignationMapper inMemoryDesignationMapper() {
        return (NodeDesignationMapper) Proxy.newProxyInstance(
                NodeDesignationMapper.class.getClassLoader(),
                new Class<?>[]{NodeDesignationMapper.class},
                (proxy, method, args) -> {
                    if ("selectByInstanceId".equals(method.getName())) {
                        Long instId = (Long) args[0];
                        return designationRows.stream()
                                .filter(r -> instId.equals(r.getInstanceId()))
                                .sorted(Comparator.comparingLong(NodeDesignationEntity::getTriggerLsn)
                                        .thenComparingLong(NodeDesignationEntity::getId))
                                .toList();
                    }
                    return 0;
                });
    }

    /** 方法说明：创建基于动态代理的退回路由 Mapper 替身，支持按实例查询活动路由。 */
    private ReturnRouteStateMapper inMemoryRouteMapper() {
        return (ReturnRouteStateMapper) Proxy.newProxyInstance(
                ReturnRouteStateMapper.class.getClassLoader(),
                new Class<?>[]{ReturnRouteStateMapper.class},
                (proxy, method, args) -> {
                    if ("selectActiveByInstanceId".equals(method.getName())) {
                        Long instId = (Long) args[0];
                        return routeRows.values().stream()
                                .filter(r -> instId.equals(r.getInstanceId()) && "ACTIVE".equals(r.getStatus()))
                                .sorted(Comparator.comparingLong(ReturnRouteStateEntity::getTriggerLsn)
                                        .thenComparingLong(ReturnRouteStateEntity::getId))
                                .toList();
                    }
                    return 0;
                });
    }
}
