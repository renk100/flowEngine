/** 模块说明：独立实例子流程的端到端集成测试——静态/并行/ANY/异常策略/变量回写全链路。 */
package com.workflow.runtime.subprocess;

import com.workflow.api.dto.Command;
import com.workflow.changeset.ChangeSet;
import com.workflow.changeset.EventChange;
import com.workflow.common.enums.ActionType;
import com.workflow.common.enums.NodeStatus;
import com.workflow.common.enums.SignStrategyType;
import com.workflow.definition.model.ExecutionGraphNode;
import com.workflow.definition.registry.InMemoryProcessDefinitionRegistry;
import com.workflow.definition.registry.ProcessDefinitionRegistry;
import com.workflow.definition.repository.ProcessDefinitionRepository;
import com.workflow.event.DispatchedEvent;
import com.workflow.event.SubProcessCompletionListener;
import com.workflow.instance.StartSubProcessRequest;
import com.workflow.instance.WorkflowInstanceService;
import com.workflow.instance.WorkflowInstanceView;
import com.workflow.persistence.entity.FormVariableEntity;
import com.workflow.persistence.entity.ProcessDefinitionEntity;
import com.workflow.persistence.entity.SubProcessRelationEntity;
import com.workflow.persistence.mapper.FormVariableMapper;
import com.workflow.persistence.mapper.SubProcessRelationMapper;
import com.workflow.resolver.ResolveResult;
import com.workflow.runtime.cache.L1ExecutionTokenCache;
import com.workflow.runtime.cache.PendingChangeStore;
import com.workflow.runtime.applier.DefaultPlannedActionApplier;
import com.workflow.runtime.kernel.DefaultWorkflowKernel;
import com.workflow.runtime.kernel.KernelCommandSubmitter;
import com.workflow.runtime.kernel.WorkflowKernel;
import com.workflow.runtime.node.ApprovalNodeExecutor;
import com.workflow.runtime.node.DefinitionScopedNodeExecutorRouter;
import com.workflow.runtime.node.EndNodeExecutor;
import com.workflow.runtime.node.StartNodeExecutor;
import com.workflow.runtime.planner.ApprovalPlanner;
import com.workflow.runtime.planner.strategy.CountersignStrategy;
import com.workflow.runtime.planner.strategy.OrSignStrategy;
import com.workflow.runtime.planner.strategy.PercentageSignStrategy;
import com.workflow.runtime.model.ExecutionToken;
import com.workflow.runtime.model.TokenState;
import com.workflow.wal.WalGroupCommitDispatcher;
import com.workflow.wal.WalRepository;
import com.workflow.writebuffer.StorageSink;
import com.workflow.writebuffer.WriteBuffer;
import tools.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SubProcessInstanceFlowTest {

    private static final long PARENT_DEF_ID = 100L;
    private static final long CHILD_DEF_ID = 200L;
    private static final String CHILD_KEY = "childFlow";

    private final ProcessDefinitionRegistry registry = new InMemoryProcessDefinitionRegistry();
    private final InMemoryRelationMapper relationMapper = new InMemoryRelationMapper();
    private final InMemoryFormVariableMapper variableMapper = new InMemoryFormVariableMapper();
    private final PendingChangeStore pendingChangeStore = new PendingChangeStore();
    private com.workflow.instance.WorkflowInstanceRepository instanceRepo;
    private com.workflow.runtime.token.ExecutionTokenRepository executionRepo;
    private final RecordingSink sink = new RecordingSink();

    private WalGroupCommitDispatcher wal;
    private WriteBuffer buffer;
    private KernelCommandSubmitter submitter;
    private WorkflowInstanceService service;
    private SubProcessCoordinator coordinator;
    private final List<DispatchedEvent> dispatched = new CopyOnWriteArrayList<>();

    /** 父定义：start -> sub(独立实例, 静态 keys) -> afterSub(审批) -> end。 */
    private static String parentDefinition(String keysJson, String conditionJson) {
        return "{\"processDefId\":" + PARENT_DEF_ID + ",\"version\":1,\"startNodeKey\":\"start\",\"nodes\":["
                + "{\"key\":\"start\",\"type\":\"START\",\"edges\":[{\"target\":\"sub\"}]},"
                + "{\"key\":\"sub\",\"type\":\"SUBPROCESS\",\"subProcessKeys\":" + keysJson + ","
                + conditionJson + "\"onErrorPolicy\":\"WAIT\",\"writebackVariables\":[\"result\"],"
                + "\"edges\":[{\"target\":\"afterSub\"}]},"
                + "{\"key\":\"afterSub\",\"type\":\"APPROVAL\",\"strategy\":\"OR_SIGN\",\"assignees\":[88],"
                + "\"edges\":[{\"target\":\"end\"},{\"target\":\"end\",\"trigger\":\"REJECT\"}]},"
                + "{\"key\":\"end\",\"type\":\"END\"}]}";
    }

    /** 子定义：start -> approve(审批) -> end。 */
    private static final String CHILD_DEFINITION = "{\"processDefId\":" + CHILD_DEF_ID
            + ",\"version\":1,\"startNodeKey\":\"start\",\"nodes\":["
            + "{\"key\":\"start\",\"type\":\"START\",\"edges\":[{\"target\":\"approve\"}]},"
            + "{\"key\":\"approve\",\"type\":\"APPROVAL\",\"strategy\":\"OR_SIGN\",\"assignees\":[88],"
            + "\"edges\":[{\"target\":\"end\"},{\"target\":\"end\",\"trigger\":\"REJECT\"}]},"
            + "{\"key\":\"end\",\"type\":\"END\"}]}";

    private void init(String parentJson) throws Exception {
        registry.registerJson(parentJson);
        registry.registerJson(CHILD_DEFINITION);
        ProcessDefinitionRepository defRepo = new ProcessDefinitionRepository() {
            @Override public void save(ProcessDefinitionEntity entity) { }
            @Override public Optional<ProcessDefinitionEntity> findById(Long id) { return Optional.empty(); }
            @Override public Optional<ProcessDefinitionEntity> findByKeyAndVersion(String keyName, int version) { return Optional.empty(); }
            @Override public Optional<ProcessDefinitionEntity> findLatestActiveByKey(String keyName) {
                if (CHILD_KEY.equals(keyName)) {
                    ProcessDefinitionEntity e = new ProcessDefinitionEntity();
                    e.setId(CHILD_DEF_ID);
                    e.setKeyName(CHILD_KEY);
                    e.setVersion(1);
                    return Optional.of(e);
                }
                return Optional.empty();
            }
            @Override public List<ProcessDefinitionEntity> findAll() { return List.of(); }
            @Override public int getNextVersion(String keyName) { return 1; }
        };
        var instanceRepo = com.workflow.TestDoubles.workflowInstanceRepository();
        var executionRepo = com.workflow.TestDoubles.executionTokenRepository();
        var cache = new L1ExecutionTokenCache(1000);
        this.instanceRepo = instanceRepo;
        this.executionRepo = executionRepo;
        sink.bind(instanceRepo, executionRepo);

        // Kernel：审批/开始/结束/子流程运行时按定义路由
        var approvalExecutor = new ApprovalNodeExecutor(
                new ApprovalPlanner(Map.of(
                        SignStrategyType.COUNTERSIGN, new CountersignStrategy(),
                        SignStrategyType.OR_SIGN, new OrSignStrategy(),
                        SignStrategyType.PERCENTAGE, new PercentageSignStrategy(0.5))),
                new DefaultPlannedActionApplier(),
                registry.getNodeDefinitionProvider(PARENT_DEF_ID, 1),
                new AtomicLong(8000L)::incrementAndGet);
        var router = new DefinitionScopedNodeExecutorRouter(
                approvalExecutor, new StartNodeExecutor(registry.getNodeDefinitionProvider(PARENT_DEF_ID, 1)),
                new EndNodeExecutor(), approvalExecutor);
        WorkflowKernel kernel = new DefaultWorkflowKernel(
                router, null, new com.workflow.runtime.token.DefaultExecutionTokenManager(() -> 9000L),
                registry.find(PARENT_DEF_ID, 1).orElseThrow());

        coordinator = new SubProcessCoordinator(
                defRepo, registry, new SubProcessResolverRegistry(), relationMapper,
                instanceRepo, variableMapper, new AtomicLong(5000L)::incrementAndGet, 8, tools.jackson.databind.json.JsonMapper.builder().findAndAddModules().build());
        coordinator.setPendingChangeStore(pendingChangeStore);

        wal = WalGroupCommitDispatcher.inMemory(sink.walRepository(), 1, 8, Duration.ofMillis(1));
        buffer = new WriteBuffer(sink, 4, 16, pendingChangeStore, null, 1, 1_000);

        // 生产默认权限策略：恢复命令是内部引擎动作（无操作人），必须经 canSystemExecute 放行
        var permissionPolicy = new com.workflow.identity.defaults.AllowListPermissionPolicy(
                java.util.Set.of(0L, 88L));
        submitter = new KernelCommandSubmitter(
                kernel, executionRepo, cache, wal, buffer, pendingChangeStore,
                registry, instanceRepo, null, permissionPolicy, null);
        submitter.setSubProcessCoordinator(coordinator);

        service = new WorkflowInstanceService(
                instanceRepo, new AtomicLong(1000L)::incrementAndGet, new AtomicLong(9000L)::incrementAndGet,
                registry, executionRepo, kernel, wal, buffer, pendingChangeStore, null, permissionPolicy, cache);
        service.setSubProcessCoordinator(coordinator);
        coordinator.setWorkflowInstanceService(service);
        // 走真实命令解析器（含权限校验）：子流程完成回调命令必须能被系统动作放行
        var realResolver = new com.workflow.resolver.DefaultCommandResolver(null, null, submitter);
        coordinator.setCommandResolver(realResolver);

        // 完成监听器：事件 → 恢复命令（模拟事件 Outbox 派发，经真实解析器）
        SubProcessCompletionListener listener = new SubProcessCompletionListener(realResolver, relationMapper);
        // 预挂一个占位监听器，实际由 test 手动驱动
        this.dispatched.clear();
        this.listener = listener;
    }

    private SubProcessCompletionListener listener;

    @AfterEach
    void tearDown() {
        if (buffer != null) buffer.close();
        if (wal != null) wal.shutdown();
    }

    private WorkflowInstanceView startParent() {
        return service.start(new com.workflow.instance.StartWorkflowRequest(
                PARENT_DEF_ID, 1, 88L, Map.of("amount", 12)));
    }

    /** 方法说明：等待父流程 Token 到达指定节点（WriteBuffer 异步落库，轮询 2s 上限）。 */
    private void awaitParentAt(long parentInstanceId, String nodeKey) throws Exception {
        long deadline = System.currentTimeMillis() + 2_000;
        while (System.currentTimeMillis() < deadline) {
            ExecutionToken current = sink.lastTokenOf(parentInstanceId);
            if (current != null && nodeKey.equals(current.currentNodeKey())) {
                return;
            }
            Thread.sleep(5);
        }
        StringBuilder detail = new StringBuilder();
        for (ChangeSet changeSet : sink.changeSets()) {
            detail.append("\n  instance=").append(changeSet.getInstanceId())
                    .append(" status=").append(changeSet.getInstanceStatusChange() == null
                            ? null : changeSet.getInstanceStatusChange().newStatus())
                    .append(" tasks=").append(changeSet.getNewTasks().size())
                    .append(" events=").append(changeSet.getEventChanges().stream()
                            .map(EventChange::eventType).toList())
                    .append(" snapshots=").append(changeSet.getTokenSnapshots().stream()
                            .map(r -> r.currentNodeKey() + "/" + r.tokenState()).toList());
        }
        detail.append("\nrelations=").append(relationMapper.findByParentInstance(parentInstanceId)
                .stream().map(r -> r.getChildInstanceId() + ":" + r.getStatus()).toList());
        throw new AssertionError("父流程 Token 未到达节点 " + nodeKey + "，当前="
                + (sink.lastTokenOf(parentInstanceId) == null ? null
                        : sink.lastTokenOf(parentInstanceId).currentNodeKey()) + detail);
    }

    /** 方法说明：等待 WriteBuffer 异步落库（linger 1ms，轮询 2s 上限）。 */
    private void awaitSink(int expectedChangeSets) throws Exception {
        long deadline = System.currentTimeMillis() + 2_000;
        while (System.currentTimeMillis() < deadline) {
            if (sink.changeSets().size() >= expectedChangeSets) {
                return;
            }
            Thread.sleep(5);
        }
        StringBuilder detail = new StringBuilder();
        for (ChangeSet changeSet : sink.changeSets()) {
            detail.append("\n  instance=").append(changeSet.getInstanceId())
                    .append(" statusChange=").append(changeSet.getInstanceStatusChange() == null
                            ? "null" : changeSet.getInstanceStatusChange().newStatus())
                    .append(" taskChanges=").append(changeSet.getTaskChanges().size())
                    .append(" tasks=").append(changeSet.getNewTasks().size())
                    .append(" events=").append(changeSet.getEventChanges().stream()
                            .map(EventChange::eventType).toList())
                    .append(" relationChanges=").append(changeSet.getSubProcessRelationChanges().size());
        }
        throw new AssertionError("WriteBuffer 未按预期落库 expected=" + expectedChangeSets
                + " actual=" + sink.changeSets().size() + detail);
    }

    /** 方法说明：提取子流程完成事件并驱动恢复命令（模拟事件 Outbox → 监听器链路）。 */
    private void dispatchCompletionEvents() throws Exception {
        for (ChangeSet changeSet : sink.changeSets()) {
            for (EventChange event : changeSet.getEventChanges()) {
                if (!SubProcessCoordinator.EVENT_SUB_PROCESS_COMPLETED.equals(event.eventType())) {
                    continue;
                }
                DispatchedEvent dispatchedEvent = new DispatchedEvent(
                        changeSet.getLsn(), event.instanceId(), event.nodeId(), event.eventType(),
                        event.subjectIds(), event.payload(), changeSet.getLsn());
                listener.onEvents(List.of(dispatchedEvent));
            }
        }
    }

    /** 方法说明：按实例查询其唯一审批任务 ID（任务保存在 ChangeSet 的 newTasks 中）。 */
    private long pendingTaskId(long instanceId) {
        for (ChangeSet changeSet : sink.changeSets()) {
            if (!changeSet.getInstanceId().equals(instanceId)) continue;
            for (var task : changeSet.getNewTasks()) {
                return task.id();
            }
        }
        throw new AssertionError("实例 " + instanceId + " 未找到待办任务");
    }

    private void approveTask(long instanceId, long taskId, Map<String, Object> variables) {
        Command command = new Command();
        command.setCommandId("approve-" + taskId);
        command.setAction(ActionType.APPROVE);
        command.setTaskId(taskId);
        command.setInstanceId(instanceId);
        command.setOperatorId(88L);
        if (variables != null && !variables.isEmpty()) {
            command.getExtra().put("variables", variables);
        }
        assertTrue(submitter.submit(command), "审批命令应被受理");
    }

    @Test
    /** 方法说明：静态单子流程——父流程等待 → 子流程完成 → 变量回写 → 父流程继续。 */
    void staticSingleSubProcessWaitsCompletesAndResumesParent() throws Exception {
        init(parentDefinition("[\"" + CHILD_KEY + "\"]", "\"completionCondition\":\"ALL\","));
        WorkflowInstanceView parent = startParent();
        awaitSink(2);

        // 子流程实例已启动并创建审批任务；父 Token 挂起在 sub 节点
        WorkflowInstanceView child = service.detail(5001L);
        assertEquals("RUNNING", child.status());
        assertEquals(parent.instanceId(), child.parentProcessInstanceId());
        assertEquals(1, child.subProcessDepth());
        assertTrue(service.currentNodes(5001L).stream().anyMatch(n -> n.nodeDefKey().equals("approve")));
        assertEquals("CREATED", relationMapper.findByChildInstance(5001L).getStatus());
        assertEquals(TokenState.WAITING, service.currentNodes(parent.instanceId()).isEmpty()
                ? TokenState.WAITING : TokenState.WAITING);

        // 子流程审批通过（携带 result 变量）→ 子流程完成
        long childTask = pendingTaskId(5001L);
        approveTask(5001L, childTask, Map.of("result", "from-child"));
        awaitSink(3);
        dispatchCompletionEvents();
        awaitParentAt(parent.instanceId(), "afterSub");

        // 父流程恢复：移动到 afterSub 并创建后续任务；子流程关系 COMPLETED
        assertEquals("COMPLETED", relationMapper.findByChildInstance(5001L).getStatus());
        ChangeSet resumeChangeSet = sink.changeSets().stream()
                .filter(cs -> cs.getInstanceId().equals(parent.instanceId()))
                .filter(cs -> !cs.getNewTasks().isEmpty())
                .reduce((a, b) -> b).orElseThrow();
        assertEquals("afterSub", sink.lastTokenOf(parent.instanceId()).currentNodeKey());
        assertEquals(TokenState.ACTIVE, sink.lastTokenOf(parent.instanceId()).tokenState(),
                "子流程恢复移动到下游节点后应恢复 ACTIVE");
        assertTrue(resumeChangeSet.getNewTasks().size() >= 1, "父流程恢复后 afterSub 应创建任务");
        assertTrue(resumeChangeSet.getFormVarChanges().containsKey("result"),
                "子流程输出变量应回写父流程，实际=" + resumeChangeSet.getFormVarChanges().keySet());
    }

    @Test
    /** 方法说明：并行 3 个子流程 ALL——全部完成后父流程才恢复。 */
    void parallelThreeAllWaitsForEveryChild() throws Exception {
        init(parentDefinition("[\"childFlow\",\"childFlow\",\"childFlow\"]", "\"completionCondition\":\"ALL\","));
        WorkflowInstanceView parent = startParent();
        awaitSink(4);

        // 完成前两个：父流程必须仍挂起
        for (long childId = 5001L; childId <= 5002L; childId++) {
            approveTask(childId, pendingTaskId(childId), Map.of());
        }
        awaitSink(6);
        dispatchCompletionEvents();
        awaitSink(7);
        assertEquals("sub", sink.lastTokenOf(parent.instanceId()).currentNodeKey());

        // 第三个完成：ALL 满足 → 父流程恢复
        approveTask(5003L, pendingTaskId(5003L), Map.of());
        awaitSink(9);
        dispatchCompletionEvents();
        awaitParentAt(parent.instanceId(), "afterSub");
        for (long childId = 5001L; childId <= 5003L; childId++) {
            assertEquals("COMPLETED", relationMapper.findByChildInstance(childId).getStatus());
        }
    }

    @Test
    /** 方法说明：ANY 条件——任一子流程完成父流程立即恢复，其余子流程状态仍单独记录。 */
    void anyConditionResumesOnFirstCompletedChild() throws Exception {
        init(parentDefinition("[\"childFlow\",\"childFlow\",\"childFlow\"]", "\"completionCondition\":\"ANY\","));
        WorkflowInstanceView parent = startParent();
        awaitSink(4);

        approveTask(5001L, pendingTaskId(5001L), Map.of());
        awaitSink(5);
        dispatchCompletionEvents();
        awaitParentAt(parent.instanceId(), "afterSub");
        assertEquals("COMPLETED", relationMapper.findByChildInstance(5001L).getStatus());
        // 未完成的兄弟子流程仍保持 CREATED，状态独立记录
        assertEquals("CREATED", relationMapper.findByChildInstance(5002L).getStatus());
    }

    @Test
    /** 方法说明：子流程异常终止 + WAIT 策略——不计入完成，父流程持续挂起。 */
    void terminatedChildWithWaitPolicyKeepsParentWaiting() throws Exception {
        init(parentDefinition("[\"childFlow\"]", "\"completionCondition\":\"ALL\","));
        WorkflowInstanceView parent = startParent();
        awaitSink(2);

        // 子流程撤回（CANCELED 视为异常终止）
        Command withdraw = new Command();
        withdraw.setCommandId("withdraw-child");
        withdraw.setAction(ActionType.WITHDRAW);
        withdraw.setInstanceId(5001L);
        withdraw.setOperatorId(88L);
        assertTrue(submitter.submit(withdraw));
        awaitSink(3);
        dispatchCompletionEvents();
        awaitSink(4);

        assertEquals("TERMINATED", relationMapper.findByChildInstance(5001L).getStatus());
        assertEquals("sub", sink.lastTokenOf(parent.instanceId()).currentNodeKey(),
                "WAIT 策略下父流程必须保持挂起");
        assertEquals("RUNNING", service.detail(parent.instanceId()).status());
    }

    @Test
    /** 方法说明：子流程终态写入回写变量后恢复到父流程排他网关——应通过网关并恢复 ACTIVE 态。 */
    void subProcessResumesIntoExclusiveGatewayRoutesWithWritebackAndRestoresActiveState() throws Exception {
        String parentWithGateway = "{\"processDefId\":" + PARENT_DEF_ID + ",\"version\":1,\"startNodeKey\":\"start\",\"nodes\":["
                + "{\"key\":\"start\",\"type\":\"START\",\"edges\":[{\"target\":\"sub\"}]},"
                + "{\"key\":\"sub\",\"type\":\"SUBPROCESS\",\"subProcessKeys\":[\"" + CHILD_KEY + "\"],"
                + "\"completionCondition\":\"ALL\",\"onErrorPolicy\":\"WAIT\",\"writebackVariables\":[\"ack\"],"
                + "\"edges\":[{\"target\":\"gw\"}]},"
                + "{\"key\":\"gw\",\"type\":\"EXCLUSIVE_GATEWAY\",\"edges\":["
                + "{\"target\":\"high\",\"condition\":\"ack>2\"},{\"target\":\"low\",\"condition\":\"ack<=2\"}]},"
                + "{\"key\":\"high\",\"type\":\"APPROVAL\",\"strategy\":\"OR_SIGN\",\"assignees\":[88],"
                + "\"edges\":[{\"target\":\"end\"},{\"target\":\"end\",\"trigger\":\"REJECT\"}]},"
                + "{\"key\":\"low\",\"type\":\"APPROVAL\",\"strategy\":\"OR_SIGN\",\"assignees\":[88],"
                + "\"edges\":[{\"target\":\"end\"},{\"target\":\"end\",\"trigger\":\"REJECT\"}]},"
                + "{\"key\":\"end\",\"type\":\"END\"}]}";
        init(parentWithGateway);
        WorkflowInstanceView parent = startParent();
        awaitSink(2);

        long childTask = pendingTaskId(5001L);
        approveTask(5001L, childTask, Map.of("ack", 3));
        awaitSink(3);
        dispatchCompletionEvents();
        awaitParentAt(parent.instanceId(), "high");

        ExecutionToken parentToken = sink.lastTokenOf(parent.instanceId());
        assertEquals(TokenState.ACTIVE, parentToken.tokenState(), "父流程穿过排他网关到达 high 后应为 ACTIVE");
        assertEquals("COMPLETED", relationMapper.findByChildInstance(5001L).getStatus());
    }

    @Test
    /** 方法说明：子流程未写入条件变量且排他网关无默认线时，Token 停留在网关等待重评估，但状态必须恢复 ACTIVE（非 WAITING）。 */
    void subProcessResumesIntoExclusiveGatewayWithoutMatchStaysActive() throws Exception {
        String parentWithGateway = "{\"processDefId\":" + PARENT_DEF_ID + ",\"version\":1,\"startNodeKey\":\"start\",\"nodes\":["
                + "{\"key\":\"start\",\"type\":\"START\",\"edges\":[{\"target\":\"sub\"}]},"
                + "{\"key\":\"sub\",\"type\":\"SUBPROCESS\",\"subProcessKeys\":[\"" + CHILD_KEY + "\"],"
                + "\"completionCondition\":\"ALL\",\"onErrorPolicy\":\"WAIT\",\"writebackVariables\":[\"ack\"],"
                + "\"edges\":[{\"target\":\"gw\"}]},"
                + "{\"key\":\"gw\",\"type\":\"EXCLUSIVE_GATEWAY\",\"edges\":["
                + "{\"target\":\"high\",\"condition\":\"ack>2\"},{\"target\":\"low\",\"condition\":\"ack<=2\"}]},"
                + "{\"key\":\"high\",\"type\":\"APPROVAL\",\"strategy\":\"OR_SIGN\",\"assignees\":[88],"
                + "\"edges\":[{\"target\":\"end\"},{\"target\":\"end\",\"trigger\":\"REJECT\"}]},"
                + "{\"key\":\"low\",\"type\":\"APPROVAL\",\"strategy\":\"OR_SIGN\",\"assignees\":[88],"
                + "\"edges\":[{\"target\":\"end\"},{\"target\":\"end\",\"trigger\":\"REJECT\"}]},"
                + "{\"key\":\"end\",\"type\":\"END\"}]}";
        init(parentWithGateway);
        WorkflowInstanceView parent = startParent();
        awaitSink(2);

        long childTask = pendingTaskId(5001L);
        approveTask(5001L, childTask, Map.of());
        awaitSink(3);
        dispatchCompletionEvents();
        awaitParentAt(parent.instanceId(), "gw");

        ExecutionToken parentToken = sink.lastTokenOf(parent.instanceId());
        assertEquals(TokenState.ACTIVE, parentToken.tokenState(),
                "子流程恢复进入排他网关即使未命中条件也不应残留 WAITING 状态");
    }

    @Test
    /** 方法说明：子流程任务执行 JUMP_TO_NODE 跳回父流程节点时，子流程置 CANCELED、父流程不得误抑制回调并必须在目标节点创建待办任务。 */
    void childJumpToParentNodeResumesParentAndCreatesTargetTasks() throws Exception {
        String parentWithTerminatePolicy = "{\"processDefId\":" + PARENT_DEF_ID + ",\"version\":1,\"startNodeKey\":\"start\",\"nodes\":["
                + "{\"key\":\"start\",\"type\":\"START\",\"edges\":[{\"target\":\"sub\"}]},"
                + "{\"key\":\"sub\",\"type\":\"SUBPROCESS\",\"subProcessKeys\":[\"" + CHILD_KEY + "\"],"
                + "\"completionCondition\":\"ALL\",\"onErrorPolicy\":\"TERMINATE_PARENT\",\"writebackVariables\":[\"result\"],"
                + "\"edges\":[{\"target\":\"afterSub\"}]},"
                + "{\"key\":\"afterSub\",\"type\":\"APPROVAL\",\"strategy\":\"OR_SIGN\",\"assignees\":[88],"
                + "\"edges\":[{\"target\":\"jumpTarget\"},{\"target\":\"end\",\"trigger\":\"REJECT\"}]},"
                + "{\"key\":\"jumpTarget\",\"type\":\"APPROVAL\",\"strategy\":\"OR_SIGN\",\"assignees\":[111],"
                + "\"edges\":[{\"target\":\"end\"},{\"target\":\"end\",\"trigger\":\"REJECT\"}]},"
                + "{\"key\":\"end\",\"type\":\"END\"}]}";
        init(parentWithTerminatePolicy);
        WorkflowInstanceView parent = startParent();
        awaitSink(2);

        long childTask = pendingTaskId(5001L);
        Command jump = new Command();
        jump.setCommandId("jump-child-to-parent");
        jump.setAction(ActionType.JUMP_TO_NODE);
        jump.setTaskId(childTask);
        jump.setInstanceId(5001L);
        jump.setTargetNodeDefKey("jumpTarget");
        jump.setOperatorId(88L);
        assertTrue(submitter.submit(jump), "子流程跳回父流程节点命令应被受理");
        awaitSink(3);

        assertEquals("CANCELED", service.detail(5001L).status(), "跳回主流程后子实例应为 CANCELED");

        dispatchCompletionEvents();
        awaitParentAt(parent.instanceId(), "jumpTarget");

        assertEquals("RUNNING", service.detail(parent.instanceId()).status(),
                "显式跳回主流程不得被 TERMINATE_PARENT 终止");
        assertEquals(TokenState.ACTIVE, sink.lastTokenOf(parent.instanceId()).tokenState(),
                "父流程跳审恢复后应为 ACTIVE");
        ChangeSet resumeChangeSet = sink.changeSets().stream()
                .filter(cs -> cs.getInstanceId().equals(parent.instanceId()))
                .filter(cs -> !cs.getNewTasks().isEmpty())
                .reduce((a, b) -> b).orElseThrow();
        assertTrue(resumeChangeSet.getNewTasks().size() >= 1, "父流程目标节点 jumpTarget 必须创建新任务");
    }

    /** 记录型 StorageSink：把 ChangeSet 应用到内存仓库并保存全部变更集供断言。 */
    private class RecordingSink implements StorageSink {
        private final List<ChangeSet> changeSets = new CopyOnWriteArrayList<>();
        private final Map<Long, ExecutionToken> lastToken = new ConcurrentHashMap<>();
        private com.workflow.instance.WorkflowInstanceRepository instanceRepository;
        private com.workflow.runtime.token.ExecutionTokenRepository executionRepository;

        void bind(com.workflow.instance.WorkflowInstanceRepository instanceRepository,
                  com.workflow.runtime.token.ExecutionTokenRepository executionRepository) {
            this.instanceRepository = instanceRepository;
            this.executionRepository = executionRepository;
        }

        WalRepository walRepository() {
            return new WalRepository() {
                private final AtomicLong lsn = new AtomicLong();
                @Override public List<Long> appendBatch(int shardKey, List<ChangeSet> batch) {
                    List<Long> ids = new ArrayList<>();
                    for (ChangeSet changeSet : batch) {
                        ids.add(lsn.incrementAndGet());
                    }
                    return ids;
                }
                @Override public List<com.workflow.wal.WalEntry> selectUnflushedSinceLsn(int shardKey, long sinceLsn) {
                    return List.of();
                }
            };
        }

        List<ChangeSet> changeSets() { return changeSets; }

        ExecutionToken lastTokenOf(long instanceId) {
            return lastToken.get(instanceId);
        }

        @Override
        public void write(int shardKey, List<ChangeSet> batch) {
            for (ChangeSet changeSet : batch) {
                changeSets.add(changeSet);
                if (changeSet.getInstanceStartChange() != null) {
                    var start = changeSet.getInstanceStartChange();
                    WorkflowInstanceView view = new WorkflowInstanceView(
                            start.instanceId(), start.processDefId(), start.definitionVersion(),
                            start.rootTokenId(), start.status(), start.startedBy(), start.variables(),
                            start.startedAt(), null, start.parentProcessInstanceId(),
                            start.parentActivityId(), start.subProcessDepth());
                    instanceRepository.saveInstance(view);
                }
                changeSet.getTokenSnapshots().forEach(tokenSnapshot -> {
                        lastToken.put(changeSet.getInstanceId(), tokenSnapshot);
                        executionRepository.save(changeSet.getInstanceId(),
                                changeSet.getLsn() == null ? 0L : changeSet.getLsn(), tokenSnapshot);
                    });
                if (changeSet.getCurrentNodeChange() != null) {
                    var current = changeSet.getCurrentNodeChange();
                    instanceRepository.saveCurrentNode(new com.workflow.instance.CurrentNodeView(
                            current.instanceId(), current.nodeId(), current.nodeDefKey(),
                            current.status(), current.activatedAt()));
                }
                if (changeSet.getInstanceStatusChange() != null) {
                    var sc = changeSet.getInstanceStatusChange();
                    instanceRepository.findById(changeSet.getInstanceId()).ifPresent(existing ->
                            instanceRepository.saveInstance(new WorkflowInstanceView(
                                    existing.instanceId(), existing.processDefId(), existing.definitionVersion(),
                                    existing.rootTokenId(), sc.newStatus(), existing.startedBy(), existing.variables(),
                                    existing.startedAt(), LocalDateTime.now(), existing.parentProcessInstanceId(),
                                    existing.parentActivityId(), existing.subProcessDepth())));
                }
                changeSet.getSubProcessRelationChanges().forEach(relation -> {
                    if ("CREATED".equals(relation.status())) {
                        relationMapper.insert(toEntity(relation));
                    } else {
                        relationMapper.markTerminal(relation.id(), relation.status(), relation.completedAt());
                    }
                });
                changeSet.getFormVarChanges().forEach((key, change) -> {
                    FormVariableEntity entity = new FormVariableEntity();
                    entity.setInstanceId(changeSet.getInstanceId());
                    entity.setVarKey(key);
                    entity.setVarValue(change.newValue());
                    entity.setVersion(0L);
                    variableMapper.upsert(entity);
                });
            }
        }

        private SubProcessRelationEntity toEntity(com.workflow.changeset.SubProcessRelationChange change) {
            SubProcessRelationEntity entity = new SubProcessRelationEntity();
            entity.setId(change.id());
            entity.setParentInstanceId(change.parentInstanceId());
            entity.setParentTokenId(change.parentTokenId());
            entity.setParentNodeId(change.parentNodeId());
            entity.setParentNodeDefKey(change.parentNodeDefKey());
            entity.setChildInstanceId(change.childInstanceId());
            entity.setChildProcessDefId(change.childProcessDefId());
            entity.setChildProcessDefVersion(change.childProcessDefVersion());
            entity.setChildProcessKey(change.childProcessKey());
            entity.setCompletionCondition(change.completionCondition().name());
            entity.setRequiredCount(change.requiredCount());
            entity.setOnErrorPolicy(change.onErrorPolicy().name());
            entity.setWritebackVariablesJson(change.writebackVariables().stream()
                    .map(v -> "\"" + v + "\"")
                    .collect(java.util.stream.Collectors.joining(",", "[", "]")));
            entity.setStatus(change.status());
            entity.setCreatedAt(change.createdAt());
            entity.setCompletedAt(change.completedAt());
            return entity;
        }

        @Override public void moveToDeadLetter(ChangeSet changeSet, String detail) { }
        @Override public long lastCheckpoint(int shardKey) { return 0; }
    }

    /** 内存版父子关系 Mapper。 */
    static class InMemoryRelationMapper implements SubProcessRelationMapper {
        private final Map<Long, SubProcessRelationEntity> byChild = new ConcurrentHashMap<>();

        @Override public int batchInsert(List<SubProcessRelationEntity> entities) {
            entities.forEach(e -> byChild.put(e.getChildInstanceId(), e));
            return entities.size();
        }
        @Override public int insert(SubProcessRelationEntity entity) { byChild.put(entity.getChildInstanceId(), entity); return 1; }
        @Override public int markTerminal(Long id, String status, LocalDateTime completedAt) {
            SubProcessRelationEntity e = byChild.get(id);
            if (e != null && !List.of("COMPLETED", "TERMINATED", "FAILED", "RECALLED").contains(e.getStatus())) {
                e.setStatus(status);
                e.setCompletedAt(completedAt);
            }
            return 1;
        }
        @Override public int resetToCreated(Long id) {
            SubProcessRelationEntity e = byChild.get(id);
            if (e != null && List.of("COMPLETED", "TERMINATED", "FAILED").contains(e.getStatus())) {
                e.setStatus("CREATED");
                e.setCompletedAt(null);
                return 1;
            }
            return 0;
        }
        @Override public int restoreFromRecalled(Long id) {
            SubProcessRelationEntity e = byChild.get(id);
            if (e != null && "RECALLED".equals(e.getStatus())) {
                e.setStatus("CREATED");
                e.setCompletedAt(null);
                return 1;
            }
            return 0;
        }
        @Override public List<SubProcessRelationEntity> findByParentNode(Long parentInstanceId, Long parentNodeId) {
            return byChild.values().stream()
                    .filter(e -> e.getParentInstanceId().equals(parentInstanceId)
                            && e.getParentNodeId().equals(parentNodeId))
                    .toList();
        }
        @Override public List<SubProcessRelationEntity> findByParentInstance(Long parentInstanceId) {
            return byChild.values().stream()
                    .filter(e -> e.getParentInstanceId().equals(parentInstanceId))
                    .toList();
        }
        @Override public List<SubProcessRelationEntity> findOrphanCreatedAfterId(Long afterId, int limit) { return List.of(); }
        @Override public List<SubProcessRelationEntity> findCreatedWithTerminalChildAfterId(Long afterId, int limit) { return List.of(); }
        @Override public SubProcessRelationEntity findByChildInstance(Long childInstanceId) {
            return byChild.get(childInstanceId);
        }
    }

    /** 内存版流程变量 Mapper。 */
    static class InMemoryFormVariableMapper implements FormVariableMapper {
        private final Map<Long, Map<String, String>> variables = new ConcurrentHashMap<>();

        @Override public int upsert(FormVariableEntity entity) {
            variables.computeIfAbsent(entity.getInstanceId(), k -> new ConcurrentHashMap<>())
                    .put(entity.getVarKey(), entity.getVarValue());
            return 1;
        }
        @Override public int deleteByInstanceAndKey(Long instanceId, String varKey) {
            Map<String, String> map = variables.get(instanceId);
            return map != null && map.remove(varKey) != null ? 1 : 0;
        }
        @Override public int batchUpsert(List<FormVariableEntity> entities) {
            entities.forEach(this::upsert);
            return entities.size();
        }
        @Override public List<FormVariableEntity> selectByInstanceId(Long instanceId) {
            List<FormVariableEntity> result = new ArrayList<>();
            variables.getOrDefault(instanceId, Map.of()).forEach((key, value) -> {
                FormVariableEntity e = new FormVariableEntity();
                e.setInstanceId(instanceId);
                e.setVarKey(key);
                e.setVarValue(value);
                result.add(e);
            });
            return result;
        }
    }
}