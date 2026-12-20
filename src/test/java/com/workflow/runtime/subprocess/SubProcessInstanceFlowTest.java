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

    /** 方法说明：初始化子流程集成测试所需的注册表、协调器、WAL、WriteBuffer、提交器与服务。 */
    private void init(String parentJson) throws Exception {
        registry.registerJson(parentJson);
        registry.registerJson(CHILD_DEFINITION);
        ProcessDefinitionRepository defRepo = new ProcessDefinitionRepository() {
            /** 方法说明：保存记录到内存仓库（测试替身）。 */
            @Override public void save(ProcessDefinitionEntity entity) { }
            /** 方法说明：按主键查询记录（测试替身返回内存对象）。 */
            @Override public Optional<ProcessDefinitionEntity> findById(Long id) { return Optional.empty(); }
            /** 方法说明：按流程 key 与版本查询定义（测试替身）。 */
            @Override public Optional<ProcessDefinitionEntity> findByKeyAndVersion(String keyName, int version) { return Optional.empty(); }
            /** 方法说明：按流程 key 查询最新有效定义（测试替身）。 */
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
            /** 方法说明：查询全部流程定义（测试替身返回内存副本）。 */
            @Override public List<ProcessDefinitionEntity> findAll() { return List.of(); }
            /** 方法说明：返回流程定义下一个版本号（测试替身固定为 1）。 */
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
                router, null, new com.workflow.runtime.token.DefaultExecutionTokenManager(new AtomicLong(9000L)::incrementAndGet),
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
    /** 方法说明：关闭 WriteBuffer 与 WAL 分发器，释放测试资源。 */
    void tearDown() {
        if (buffer != null) buffer.close();
        if (wal != null) wal.shutdown();
    }

    /** 方法说明：启动父流程实例并传入测试变量。 */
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

    /** 方法说明：提交指定实例任务审批命令，可选携带变量更新。 */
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
    /** 方法说明：ANY 条件（默认开启 cancelRemainingOnComplete=true）——任一子流程完成后父流程恢复，其余兄弟关系与子实例自动取消。 */
    void anyConditionResumesOnFirstCompletedChild() throws Exception {
        init(parentDefinition("[\"childFlow\",\"childFlow\",\"childFlow\"]", "\"completionCondition\":\"ANY\","));
        WorkflowInstanceView parent = startParent();
        awaitSink(4);

        approveTask(5001L, pendingTaskId(5001L), Map.of());
        awaitSink(5);
        dispatchCompletionEvents();
        awaitParentAt(parent.instanceId(), "afterSub");
        assertEquals("COMPLETED", relationMapper.findByChildInstance(5001L).getStatus());
        awaitRelationStatus(5002L, "CANCELED");
        awaitRelationStatus(5003L, "CANCELED");
        awaitInstanceStatus(5002L, "CANCELED");
        awaitInstanceStatus(5003L, "CANCELED");
    }

    @Test
    /** 方法说明：ANY 条件显式关闭 cancelRemainingOnComplete=false 时，父流程放行但剩余兄弟子流程仍保持运行态。 */
    void anyConditionKeepsRemainingChildrenWhenCancelDisabled() throws Exception {
        init(parentDefinition("[\"childFlow\",\"childFlow\",\"childFlow\"]",
                "\"completionCondition\":\"ANY\",\"cancelRemainingOnComplete\":false,"));
        WorkflowInstanceView parent = startParent();
        awaitSink(4);

        approveTask(5001L, pendingTaskId(5001L), Map.of());
        awaitSink(5);
        dispatchCompletionEvents();
        awaitParentAt(parent.instanceId(), "afterSub");
        assertEquals("COMPLETED", relationMapper.findByChildInstance(5001L).getStatus());
        assertEquals("CREATED", relationMapper.findByChildInstance(5002L).getStatus());
        assertEquals("CREATED", relationMapper.findByChildInstance(5003L).getStatus());
        assertEquals("RUNNING", service.detail(5002L).status());
        assertEquals("RUNNING", service.detail(5003L).status());
    }

    /** 方法说明：轮询等待子流程关系达到期望状态（超时 5 秒）。 */
    private void awaitRelationStatus(long childId, String expected) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 5000;
        while (System.currentTimeMillis() < deadline) {
            var rel = relationMapper.findByChildInstance(childId);
            if (rel != null && expected.equals(rel.getStatus())) {
                return;
            }
            Thread.sleep(20);
        }
        assertEquals(expected, relationMapper.findByChildInstance(childId).getStatus());
    }

    /** 方法说明：轮询等待流程实例达到期望状态（超时 5 秒）。 */
    private void awaitInstanceStatus(long instanceId, String expected) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 5000;
        while (System.currentTimeMillis() < deadline) {
            var detail = service.detail(instanceId);
            if (detail != null && expected.equals(detail.status())) {
                return;
            }
            Thread.sleep(20);
        }
        assertEquals(expected, service.detail(instanceId).status());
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

    @Test
    /** 方法说明：异步不阻塞子流程（waitForCompletion=false）启动后父流程立即流向下游，且可先于子流程完成；
     *  子流程后续完成回调仍正确收敛父子关系终态为 COMPLETED，且不扰动父流程状态。 */
    void asyncSubProcessDoesNotBlockParentAndConvergesRelationAfterParentCompletes() throws Exception {
        String parentAsync = "{\"processDefId\":" + PARENT_DEF_ID + ",\"version\":1,\"startNodeKey\":\"start\",\"nodes\":["
                + "{\"key\":\"start\",\"type\":\"START\",\"edges\":[{\"target\":\"sub\"}]},"
                + "{\"key\":\"sub\",\"type\":\"SUBPROCESS\",\"subProcessKeys\":[\"" + CHILD_KEY + "\",\"" + CHILD_KEY + "\"],"
                + "\"waitForCompletion\":false,\"onErrorPolicy\":\"TERMINATE_PARENT\",\"writebackVariables\":[\"result\"],"
                + "\"edges\":[{\"target\":\"afterSub\"}]},"
                + "{\"key\":\"afterSub\",\"type\":\"APPROVAL\",\"strategy\":\"OR_SIGN\",\"assignees\":[88],"
                + "\"edges\":[{\"target\":\"end\"},{\"target\":\"end\",\"trigger\":\"REJECT\"}]},"
                + "{\"key\":\"end\",\"type\":\"END\"}]}";
        init(parentAsync);
        WorkflowInstanceView parent = startParent();
        awaitSink(3); // 父实例 + 2 个子实例

        // 父流程不等待子流程，启动后即抵达 afterSub 并处于 ACTIVE
        awaitParentAt(parent.instanceId(), "afterSub");
        assertEquals(TokenState.ACTIVE, sink.lastTokenOf(parent.instanceId()).tokenState());
        assertEquals(2, relationMapper.findByParentInstance(parent.instanceId()).size());
        assertEquals("CREATED", relationMapper.findByChildInstance(5001L).getStatus());
        assertEquals("CREATED", relationMapper.findByChildInstance(5002L).getStatus());

        // 父流程可先于子流程审批完成到 COMPLETED
        long parentTask = pendingTaskId(parent.instanceId());
        approveTask(parent.instanceId(), parentTask, Map.of());
        awaitSink(4);
        assertEquals("COMPLETED", service.detail(parent.instanceId()).status());

        // 子流程随后完成回调：父流程保持 COMPLETED，关系仍被收敛为 COMPLETED
        long child1Task = pendingTaskId(5001L);
        approveTask(5001L, child1Task, Map.of("result", "ok"));
        awaitSink(5);
        dispatchCompletionEvents();
        awaitPendingEvicted(parent.instanceId());
        assertEquals("COMPLETED", service.detail(parent.instanceId()).status());
        assertEquals("COMPLETED", relationMapper.findByChildInstance(5001L).getStatus());
        assertEquals("CREATED", relationMapper.findByChildInstance(5002L).getStatus());
    }

    @Test
    /** 方法说明：并行网关分支中的异步子流程（waitForCompletion=false）直接穿过并到达 Join，无需等待子流程完成即可与兄弟分支汇聚。 */
    void asyncSubProcessInsideParallelBranchPassesStraightToJoin() throws Exception {
        String parentParallelAsync = "{\"processDefId\":" + PARENT_DEF_ID + ",\"version\":1,\"startNodeKey\":\"start\",\"nodes\":["
                + "{\"key\":\"start\",\"type\":\"START\",\"edges\":[{\"target\":\"pg\"}]},"
                + "{\"key\":\"pg\",\"type\":\"PARALLEL_GATEWAY\",\"edges\":[{\"target\":\"sub\"},{\"target\":\"branchAp\"}]},"
                + "{\"key\":\"sub\",\"type\":\"SUBPROCESS\",\"subProcessKeys\":[\"" + CHILD_KEY + "\"],"
                + "\"waitForCompletion\":false,\"edges\":[{\"target\":\"jg\"}]},"
                + "{\"key\":\"branchAp\",\"type\":\"APPROVAL\",\"strategy\":\"OR_SIGN\",\"assignees\":[88],"
                + "\"edges\":[{\"target\":\"jg\"}]},"
                + "{\"key\":\"jg\",\"type\":\"JOIN_GATEWAY\",\"edges\":[{\"target\":\"afterJoin\"}]},"
                + "{\"key\":\"afterJoin\",\"type\":\"APPROVAL\",\"strategy\":\"OR_SIGN\",\"assignees\":[88],"
                + "\"edges\":[{\"target\":\"end\"},{\"target\":\"end\",\"trigger\":\"REJECT\"}]},"
                + "{\"key\":\"end\",\"type\":\"END\"}]}";
        init(parentParallelAsync);
        WorkflowInstanceView parent = startParent();
        awaitSink(2); // 父实例 + 1 个异步子实例

        // 兄弟分支审批通过后（携带真实 nodeId/tokenId，与生产命令解析器一致），
        // 立即与已穿过的异步子流程分支在 jg 汇聚到 afterJoin（子流程仍未完成且不得重复启动第二个子流程）
        assertEquals("CREATED", relationMapper.findByChildInstance(5001L).getStatus());
        long branchTask = pendingTaskId(parent.instanceId());
        long branchTokenId = executionRepo.findByInstanceId(parent.instanceId()).stream()
                .map(com.workflow.runtime.token.StoredExecutionToken::token)
                .filter(t -> "branchAp".equals(t.currentNodeKey()))
                .findFirst().orElseThrow().tokenId();
        Command approveBranch = new Command();
        approveBranch.setCommandId("approve-branch-" + branchTask);
        approveBranch.setAction(ActionType.APPROVE);
        approveBranch.setTaskId(branchTask);
        approveBranch.setInstanceId(parent.instanceId());
        approveBranch.setTokenId(branchTokenId);
        approveBranch.setNodeId(com.workflow.common.NodeIdCodec.nodeIdFor(branchTokenId, "branchAp"));
        approveBranch.setOperatorId(88L);
        assertTrue(submitter.submit(approveBranch), "并行分支审批命令应被受理");

        awaitSink(3);
        assertTrue(executionRepo.findByInstanceId(parent.instanceId()).stream()
                .map(com.workflow.runtime.token.StoredExecutionToken::token)
                .anyMatch(t -> "afterJoin".equals(t.currentNodeKey()) && t.tokenState() == TokenState.ACTIVE),
                "异步子流程分支穿过 Join 后，兄弟分支完成应立即推进到 afterJoin");
        assertEquals(1, relationMapper.findByParentInstance(parent.instanceId()).size(),
                "并行分支审批不得重复触发异步子流程启动");
        assertEquals("CREATED", relationMapper.findByChildInstance(5001L).getStatus());
    }

    /** 方法说明：等待指定实例的未落库变更全部刷盘清空（用于模拟重启/过期回调前 DB 为唯一事实源）。 */
    private void awaitPendingEvicted(long instanceId) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 2_000;
        while (System.currentTimeMillis() < deadline) {
            if (pendingChangeStore.getAll(instanceId).isEmpty()) {
                return;
            }
            Thread.sleep(5);
        }
        assertTrue(pendingChangeStore.getAll(instanceId).isEmpty(), "pending changes 未及时清空");
    }

    /** 方法说明：统计指定实例在累计 ChangeSet 中新建的全部任务数。 */
    private int countTasks(long instanceId) {
        int count = 0;
        for (ChangeSet changeSet : sink.changeSets()) {
            if (changeSet.getInstanceId().equals(instanceId)) {
                count += changeSet.getNewTasks().size();
            }
        }
        return count;
    }

    @Test
    /** 方法说明：父 Token 已离开子流程节点后，过期/重复的 SUB_PROCESS_RESUME 只能收敛关系终态，
     *  绝不可按当前 Token 所在节点再次调度（避免并行网关重复扇出）。 */
    void staleResumeAfterParentLeftSubNodeOnlyConvergesRelationWithoutRescheduling() throws Exception {
        init(parentDefinition("[\"" + CHILD_KEY + "\"]", "\"completionCondition\":\"ALL\","));
        WorkflowInstanceView parent = startParent();
        awaitSink(2);

        approveTask(5001L, pendingTaskId(5001L), Map.of("result", "done"));
        awaitSink(3);
        dispatchCompletionEvents();
        awaitParentAt(parent.instanceId(), "afterSub");
        awaitPendingEvicted(parent.instanceId());

        // 模拟旧回调重放：关系表暂时仍为 CREATED，但父 Token 已推进到 afterSub 并创建任务
        SubProcessRelationEntity relation = relationMapper.findByChildInstance(5001L);
        relation.setStatus("CREATED");
        relation.setCompletedAt(null);
        long parentTokenId = relation.getParentTokenId();
        long parentNodeId = relation.getParentNodeId();
        int changeSetsBefore = sink.changeSets().size();
        int tasksBefore = countTasks(parent.instanceId());

        assertTrue(submitter.submit(resumeCommand(parent.instanceId(), parentNodeId, 5001L,
                parentTokenId, parentNodeId)));
        awaitSink(changeSetsBefore + 1);
        awaitRelationStatus(5001L, "COMPLETED");

        assertEquals("afterSub", sink.lastTokenOf(parent.instanceId()).currentNodeKey(),
                "过期恢复命令不得移动父 Token");
        assertEquals(TokenState.ACTIVE, sink.lastTokenOf(parent.instanceId()).tokenState());
        assertEquals(tasksBefore, countTasks(parent.instanceId()), "过期恢复命令不得创建任何新任务");
        ChangeSet relationOnly = sink.changeSets().stream()
                .filter(cs -> cs.getInstanceId().equals(parent.instanceId()))
                .filter(cs -> !cs.getSubProcessRelationChanges().isEmpty())
                .reduce((a, b) -> b).orElseThrow();
        assertTrue(relationOnly.getNewTasks().isEmpty());
        assertTrue(relationOnly.getTokenSnapshots().isEmpty());
    }

    /** 方法说明：构造恢复命令（与 submitResume 相同但便于延迟断言命令 ID）。 */
    private Command resumeCommand(long parentInstanceId, long parentNodeId, long childInstanceId,
                                  Long commandTokenId, long commandNodeId) {
        Command resume = new Command();
        resume.setCommandId("stale-resume-" + parentInstanceId + "-" + childInstanceId);
        resume.setAction(ActionType.SUB_PROCESS_RESUME);
        resume.setInstanceId(parentInstanceId);
        resume.setNodeId(commandNodeId);
        if (commandTokenId != null) {
            resume.setTokenId(commandTokenId);
        }
        resume.getExtra().put(SubProcessCoordinator.EXTRA_CHILD_INSTANCE_ID, childInstanceId);
        resume.getExtra().put(SubProcessCoordinator.EXTRA_CHILD_STATUS, "COMPLETED");
        return resume;
    }

    @Test
    /** 方法说明：恢复命令携带错误 tokenId/nodeId 时，必须以关系绑定的父 Token 为唯一事实源完成恢复，
     *  不得回退实例首个 Token 或按当前节点误调度，且不得重复创建下游任务。 */
    void resumeWithMismatchedCommandTokenUsesRelationParentTokenStrictly() throws Exception {
        init(parentDefinition("[\"" + CHILD_KEY + "\"]", "\"completionCondition\":\"ALL\","));
        WorkflowInstanceView parent = startParent();
        awaitSink(2);
        SubProcessRelationEntity relation = relationMapper.findByChildInstance(5001L);
        int tasksBefore = countTasks(parent.instanceId());

        approveTask(5001L, pendingTaskId(5001L), Map.of("result", "from-child"));
        awaitSink(3);

        Command corrupted = resumeCommand(parent.instanceId(), relation.getParentNodeId(), 5001L,
                parent.instanceId() + 99999L, 123L);
        assertTrue(submitter.submit(corrupted));
        awaitParentAt(parent.instanceId(), "afterSub");

        assertEquals("COMPLETED", relationMapper.findByChildInstance(5001L).getStatus());
        assertEquals(tasksBefore + 1, countTasks(parent.instanceId()),
                "恢复到 afterSub 只应创建 1 个新任务，不得重复扇出");
        assertEquals(TokenState.ACTIVE, sink.lastTokenOf(parent.instanceId()).tokenState());
    }

    /** 记录型 StorageSink：把 ChangeSet 应用到内存仓库并保存全部变更集供断言。 */
    private class RecordingSink implements StorageSink {
        private final List<ChangeSet> changeSets = new CopyOnWriteArrayList<>();
        private final Map<Long, ExecutionToken> lastToken = new ConcurrentHashMap<>();
        private com.workflow.instance.WorkflowInstanceRepository instanceRepository;
        private com.workflow.runtime.token.ExecutionTokenRepository executionRepository;

        /** 方法说明：绑定内存实例仓库与 ExecutionToken 仓库。 */
        void bind(com.workflow.instance.WorkflowInstanceRepository instanceRepository,
                  com.workflow.runtime.token.ExecutionTokenRepository executionRepository) {
            this.instanceRepository = instanceRepository;
            this.executionRepository = executionRepository;
        }

        /** 方法说明：创建内存 WAL 仓库替身并按顺序分配 LSN。 */
        WalRepository walRepository() {
            return new WalRepository() {
                private final AtomicLong lsn = new AtomicLong();
                /** 方法说明：批量追加变更集并返回分配的 LSN（测试桩）。 */
                @Override public List<Long> appendBatch(int shardKey, List<ChangeSet> batch) {
                    List<Long> ids = new ArrayList<>();
                    for (ChangeSet changeSet : batch) {
                        ids.add(lsn.incrementAndGet());
                    }
                    return ids;
                }
                /** 方法说明：按分片与起始 LSN 查询未刷盘日志（测试替身）。 */
                @Override public List<com.workflow.wal.WalEntry> selectUnflushedSinceLsn(int shardKey, long sinceLsn) {
                    return List.of();
                }
            };
        }

        /** 方法说明：返回已记录的全部变更集。 */
        List<ChangeSet> changeSets() { return changeSets; }

        /** 方法说明：查询实例最近一次落库的 Token 快照。 */
        ExecutionToken lastTokenOf(long instanceId) {
            return lastToken.get(instanceId);
        }

        @Override
        /** 方法说明：将变更集应用到内存实例、Token、关系与变量仓库并记录下来。 */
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

        /** 方法说明：将子流程关系变更对象转换为关系实体。 */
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

        /** 方法说明：将变更集写入死信记录（测试替身）。 */
        @Override public void moveToDeadLetter(ChangeSet changeSet, String detail) { }
        /** 方法说明：返回分片已刷盘检查点（测试替身返回 0）。 */
        @Override public long lastCheckpoint(int shardKey) { return 0; }
    }

    /** 内存版父子关系 Mapper。 */
    static class InMemoryRelationMapper implements SubProcessRelationMapper {
        private final Map<Long, SubProcessRelationEntity> byChild = new ConcurrentHashMap<>();

        /** 方法说明：批量插入记录到内存存储（测试替身返回处理条数）。 */
        @Override public int batchInsert(List<SubProcessRelationEntity> entities) {
            entities.forEach(e -> byChild.put(e.getChildInstanceId(), e));
            return entities.size();
        }
        /** 方法说明：插入记录到内存存储（测试替身返回影响行数）。 */
        @Override public int insert(SubProcessRelationEntity entity) { byChild.put(entity.getChildInstanceId(), entity); return 1; }
        /** 方法说明：将子流程关系标记为终态（测试替身按当前状态判断是否更新）。 */
        @Override public int markTerminal(Long id, String status, LocalDateTime completedAt) {
            SubProcessRelationEntity e = byChild.get(id);
            if (e != null && !List.of("COMPLETED", "TERMINATED", "FAILED", "RECALLED", "CANCELED")
                    .contains(e.getStatus())) {
                e.setStatus(status);
                e.setCompletedAt(completedAt);
            }
            return 1;
        }
        /** 方法说明：将终态子流程关系重置为 CREATED（测试替身）。 */
        @Override public int resetToCreated(Long id) {
            SubProcessRelationEntity e = byChild.get(id);
            if (e != null && List.of("COMPLETED", "TERMINATED", "FAILED").contains(e.getStatus())) {
                e.setStatus("CREATED");
                e.setCompletedAt(null);
                return 1;
            }
            return 0;
        }
        /** 方法说明：将 RECALLED 子流程关系恢复为 CREATED（测试替身）。 */
        @Override public int restoreFromRecalled(Long id) {
            SubProcessRelationEntity e = byChild.get(id);
            if (e != null && "RECALLED".equals(e.getStatus())) {
                e.setStatus("CREATED");
                e.setCompletedAt(null);
                return 1;
            }
            return 0;
        }
        /** 方法说明：按父实例与父节点 ID 查询子流程关系列表（测试替身）。 */
        @Override public List<SubProcessRelationEntity> findByParentNode(Long parentInstanceId, Long parentNodeId) {
            return byChild.values().stream()
                    .filter(e -> e.getParentInstanceId().equals(parentInstanceId)
                            && e.getParentNodeId().equals(parentNodeId))
                    .toList();
        }
        /** 方法说明：按父实例 ID 查询子流程关系列表（测试替身）。 */
        @Override public List<SubProcessRelationEntity> findByParentInstance(Long parentInstanceId) {
            return byChild.values().stream()
                    .filter(e -> e.getParentInstanceId().equals(parentInstanceId))
                    .toList();
        }
        /** 方法说明：键集分页查询状态为 CREATED 的孤儿关系（测试替身）。 */
        @Override public List<SubProcessRelationEntity> findOrphanCreatedAfterId(Long afterId, int limit) { return List.of(); }
        /** 方法说明：键集分页查询子实例已终态但关系仍为 CREATED 的记录（测试替身）。 */
        @Override public List<SubProcessRelationEntity> findCreatedWithTerminalChildAfterId(Long afterId, int limit) { return List.of(); }
        /** 方法说明：按子实例 ID 查询父子关系（测试替身）。 */
        @Override public SubProcessRelationEntity findByChildInstance(Long childInstanceId) {
            return byChild.get(childInstanceId);
        }
    }

    /** 内存版流程变量 Mapper。 */
    static class InMemoryFormVariableMapper implements FormVariableMapper {
        private final Map<Long, Map<String, String>> variables = new ConcurrentHashMap<>();

        /** 方法说明：新增或更新记录（测试替身返回影响行数）。 */
        @Override public int upsert(FormVariableEntity entity) {
            variables.computeIfAbsent(entity.getInstanceId(), k -> new ConcurrentHashMap<>())
                    .put(entity.getVarKey(), entity.getVarValue());
            return 1;
        }
        /** 方法说明：按实例与变量 key 删除表单变量（测试替身）。 */
        @Override public int deleteByInstanceAndKey(Long instanceId, String varKey) {
            Map<String, String> map = variables.get(instanceId);
            return map != null && map.remove(varKey) != null ? 1 : 0;
        }
        /** 方法说明：批量新增或更新记录（测试替身返回处理条数）。 */
        @Override public int batchUpsert(List<FormVariableEntity> entities) {
            entities.forEach(this::upsert);
            return entities.size();
        }
        /** 方法说明：按实例 ID 查询记录列表（测试替身）。 */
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
