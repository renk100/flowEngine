/** 模块说明：端到端验证任务/动作级撤回（RECALL），覆盖会签/或签/驳回/转办/加签/退回/跳审、父子流程回滚复活与终态复活。 */
package com.workflow.runtime.recall;

import tools.jackson.databind.ObjectMapper;
import com.workflow.TestDoubles;
import com.workflow.api.dto.Command;
import com.workflow.changeset.ActionRecallRecord;
import com.workflow.changeset.ChangeSet;
import com.workflow.changeset.EventChange;
import com.workflow.changeset.InstanceStatusChange;
import com.workflow.changeset.TaskStatusChange;
import com.workflow.common.VariableCodec;
import com.workflow.common.enums.ActionType;
import com.workflow.common.enums.NodeStatus;
import com.workflow.common.enums.SignStrategyType;
import com.workflow.common.enums.TaskStatus;
import com.workflow.definition.model.CompiledDefinition;
import com.workflow.definition.registry.InMemoryProcessDefinitionRegistry;
import com.workflow.definition.repository.ProcessDefinitionRepository;
import com.workflow.event.DispatchedEvent;
import com.workflow.event.SubProcessCompletionListener;
import com.workflow.identity.PermissionPolicy;
import com.workflow.identity.defaults.AllowListPermissionPolicy;
import com.workflow.instance.CurrentNodeView;
import com.workflow.instance.InstanceQueryService;
import com.workflow.instance.StartWorkflowRequest;
import com.workflow.instance.WorkflowInstanceNotFoundException;
import com.workflow.instance.WorkflowInstanceRepository;
import com.workflow.instance.WorkflowInstanceService;
import com.workflow.instance.WorkflowInstanceView;
import com.workflow.persistence.entity.FormVariableEntity;
import com.workflow.persistence.entity.NodeAggregateEntity;
import com.workflow.persistence.entity.ProcessDefinitionEntity;
import com.workflow.persistence.entity.SubProcessRelationEntity;
import com.workflow.persistence.entity.TaskInstanceEntity;
import com.workflow.persistence.mapper.ActionRecallRecordMapper;
import com.workflow.persistence.mapper.FormVariableMapper;
import com.workflow.persistence.mapper.NodeAggregateMapper;
import com.workflow.persistence.mapper.SubProcessRelationMapper;
import com.workflow.persistence.mapper.TaskInstanceMapper;
import com.workflow.resolver.DefaultCommandResolver;
import com.workflow.resolver.MyBatisTaskRouteRepository;
import com.workflow.resolver.RouteIndex;
import com.workflow.resolver.RouteInfo;
import com.workflow.runtime.applier.DefaultPlannedActionApplier;
import com.workflow.runtime.cache.L1ExecutionTokenCache;
import com.workflow.runtime.cache.NodeStateContainerManager;
import com.workflow.runtime.cache.PendingChangeStore;
import com.workflow.runtime.cache.PendingTaskFeed;
import com.workflow.runtime.kernel.DefaultWorkflowKernel;
import com.workflow.runtime.kernel.KernelCommandSubmitter;
import com.workflow.runtime.model.ExecutionToken;
import com.workflow.runtime.model.TokenState;
import com.workflow.runtime.node.ApprovalNodeExecutor;
import com.workflow.runtime.node.DefinitionScopedNodeExecutorRouter;
import com.workflow.runtime.node.EndNodeExecutor;
import com.workflow.runtime.node.StartNodeExecutor;
import com.workflow.runtime.ownership.ModuloShardOwnership;
import com.workflow.runtime.planner.ApprovalPlanner;
import com.workflow.runtime.planner.strategy.CountersignStrategy;
import com.workflow.runtime.planner.strategy.OrSignStrategy;
import com.workflow.runtime.planner.strategy.PercentageSignStrategy;
import com.workflow.runtime.state.MyBatisNodeStateRepository;
import com.workflow.runtime.state.NodeState;
import com.workflow.runtime.subprocess.SubProcessCoordinator;
import com.workflow.runtime.subprocess.SubProcessResolverRegistry;
import com.workflow.runtime.token.DefaultExecutionTokenManager;
import com.workflow.runtime.token.ExecutionTokenRepository;
import com.workflow.runtime.worker.SerialShardExecutor;
import com.workflow.wal.WalEntry;
import com.workflow.wal.WalGroupCommitDispatcher;
import com.workflow.wal.WalRepository;
import com.workflow.writebuffer.StorageSink;
import com.workflow.writebuffer.WriteBuffer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RecallServiceTest {

    private static final long OP_0 = 0L;
    private static final long OP_101 = 101L;
    private static final long OP_102 = 102L;
    private static final long OP_201 = 201L;
    private static final long OP_301 = 301L;
    private static final long OP_401 = 401L;

    private final ObjectMapper objectMapper = tools.jackson.databind.json.JsonMapper.builder().findAndAddModules().build();
    private final AtomicLong idSeq = new AtomicLong(10_000L);

    private InMemoryProcessDefinitionRegistry registry;
    private InMemoryProcessDefinitionRepo definitionRepository;
    private WorkflowInstanceRepository instanceRepository;
    private ExecutionTokenRepository tokenRepository;
    private L1ExecutionTokenCache tokenCache;
    private PendingChangeStore pendingChangeStore;
    private RecallRecordStore recallRecordStore;
    private PendingTaskFeed pendingTaskFeed;
    private RouteIndex routeIndex;
    private NodeStateContainerManager nodeStateContainerManager;
    private StatefulTaskMapper taskMapper;
    private StatefulNodeAggregateMapper nodeAggregateMapper;
    private StatefulRelationMapper relationMapper;
    private StatefulFormVariableMapper variableMapper;
    private StatefulSink sink;
    private SerialShardExecutor shardExecutor;
    private WalGroupCommitDispatcher walDispatcher;
    private WriteBuffer writeBuffer;
    private DefaultWorkflowKernel kernel;
    private KernelCommandSubmitter submitter;
    private WorkflowInstanceService instanceService;
    private InstanceQueryService queryService;
    private SubProcessCoordinator coordinator;
    private SubProcessCompletionListener completionListener;
    private DefaultCommandResolver commandResolver;
    private RecallService recallService;

    @BeforeEach
    /** 方法说明：装配撤回服务端到端测试所需的 Kernel、提交器、WAL、WriteBuffer、内存仓库与回调监听器。 */
    void setUp() {
        registry = new InMemoryProcessDefinitionRegistry();
        definitionRepository = new InMemoryProcessDefinitionRepo();
        instanceRepository = TestDoubles.workflowInstanceRepository();
        tokenRepository = TestDoubles.executionTokenRepository();
        tokenCache = new L1ExecutionTokenCache(10_000);
        pendingChangeStore = new PendingChangeStore();
        recallRecordStore = new RecallRecordStore(pendingChangeStore);
        pendingTaskFeed = new PendingTaskFeed();
        routeIndex = TestDoubles.routeIndex();
        taskMapper = new StatefulTaskMapper();
        nodeAggregateMapper = new StatefulNodeAggregateMapper();
        relationMapper = new StatefulRelationMapper();
        variableMapper = new StatefulFormVariableMapper();
        sink = new StatefulSink();

        var nodeStateRepo = new MyBatisNodeStateRepository(nodeAggregateMapper, taskMapper);
        nodeStateContainerManager = new NodeStateContainerManager(10_000, nodeStateRepo, pendingChangeStore);

        shardExecutor = new SerialShardExecutor(new ModuloShardOwnership(4096, 0, 1), 2, 1000);
        walDispatcher = WalGroupCommitDispatcher.inMemory(sink.walRepository(), 1, 8, Duration.ofMillis(1));
        writeBuffer = new WriteBuffer(sink, 4, 64, pendingChangeStore, null, 2, 1_000);

        ApprovalNodeExecutor approvalExecutor = new ApprovalNodeExecutor(
                new ApprovalPlanner(Map.of(
                        SignStrategyType.COUNTERSIGN, new CountersignStrategy(),
                        SignStrategyType.OR_SIGN, new OrSignStrategy(),
                        SignStrategyType.PERCENTAGE, new PercentageSignStrategy(0.6))),
                new DefaultPlannedActionApplier(),
                nodeKey -> {
                    throw new IllegalArgumentException("unexpected default resolve: " + nodeKey);
                },
                idSeq::incrementAndGet,
                objectMapper);
        DefinitionScopedNodeExecutorRouter router = new DefinitionScopedNodeExecutorRouter(
                approvalExecutor,
                new StartNodeExecutor(nodeKey -> {
                    throw new IllegalArgumentException("unexpected start resolve: " + nodeKey);
                }),
                new EndNodeExecutor(),
                approvalExecutor);
        kernel = new DefaultWorkflowKernel(
                router, null, new DefaultExecutionTokenManager(idSeq::incrementAndGet), null);

        PermissionPolicy permissionPolicy = new AllowListPermissionPolicy(
                Set.of(OP_0, OP_101, OP_102, OP_201, OP_301, OP_401));

        coordinator = new SubProcessCoordinator(
                definitionRepository, registry, new SubProcessResolverRegistry(),
                relationMapper, instanceRepository, variableMapper,
                idSeq::incrementAndGet, 8, objectMapper);
        coordinator.setNodeStateContainerManager(nodeStateContainerManager);
        coordinator.setPendingChangeStore(pendingChangeStore);
        coordinator.setRecallRecordStore(recallRecordStore);

        submitter = new KernelCommandSubmitter(
                kernel, tokenRepository, tokenCache, walDispatcher, writeBuffer, pendingChangeStore,
                registry, instanceRepository, shardExecutor, permissionPolicy, nodeStateRepo);
        submitter.setNodeStateContainerManager(nodeStateContainerManager);
        submitter.setRouteIndex(routeIndex);
        submitter.setPendingTaskFeed(pendingTaskFeed);
        submitter.setFormVariableMapper(variableMapper);
        submitter.setSubProcessCoordinator(coordinator);
        submitter.setRecallRecordStore(recallRecordStore);
        submitter.setRecallRecordIdGenerator(idSeq::incrementAndGet);

        commandResolver = new DefaultCommandResolver(routeIndex, new MyBatisTaskRouteRepository(taskMapper), submitter);
        coordinator.setCommandResolver(commandResolver);

        instanceService = new WorkflowInstanceService(
                instanceRepository, idSeq::incrementAndGet, idSeq::incrementAndGet,
                registry, tokenRepository, kernel, walDispatcher, writeBuffer, pendingChangeStore,
                shardExecutor, permissionPolicy, tokenCache);
        instanceService.setNodeStateContainerManager(nodeStateContainerManager);
        instanceService.setRouteIndex(routeIndex);
        instanceService.setPendingTaskFeed(pendingTaskFeed);
        instanceService.setSubProcessCoordinator(coordinator);
        instanceService.setSubProcessRelationMapper(relationMapper);
        instanceService.setCommandSubmitter(submitter);
        coordinator.setWorkflowInstanceService(instanceService);

        completionListener = new SubProcessCompletionListener(commandResolver, relationMapper);
        queryService = new InstanceQueryService(
                tokenRepository, tokenCache, pendingChangeStore, instanceRepository, nodeStateContainerManager);
        queryService.setFormVariableMapper(variableMapper);

        recallService = new RecallService(
                submitter, recallRecordStore, coordinator, relationMapper,
                taskMapper, kernel, idSeq::incrementAndGet);
    }

    @AfterEach
    /** 方法说明：关闭子流程协调器、WriteBuffer、WAL 分发器与分片执行器。 */
    void tearDown() {
        if (coordinator != null) coordinator.close();
        if (writeBuffer != null) writeBuffer.close();
        if (walDispatcher != null) walDispatcher.shutdown();
        if (shardExecutor != null) shardExecutor.close();
    }

    // ==================== 1. 会签非终态与终态撤回 ====================

    @Test
    /** 方法说明：会签节点非终态审批通过后可撤回恢复待办，需重新会签通过才能推进下游。 */
    void countersignNonFinalApproveRecallAndReApproveCompletes() throws Exception {
        long defId = 100L;
        registerDef(defId, "cs-flow", """
                {"processDefId":100,"version":1,"startNodeKey":"start","nodes":[
                  {"key":"start","type":"START","edges":[{"target":"ap1"}]},
                  {"key":"ap1","type":"APPROVAL","strategy":"COUNTERSIGN","assignees":[101,102],
                   "edges":[{"target":"ap2"},{"target":"end","trigger":"REJECT"}]},
                  {"key":"ap2","type":"APPROVAL","strategy":"COUNTERSIGN","assignees":[201],
                   "edges":[{"target":"end"},{"target":"end","trigger":"REJECT"}]},
                  {"key":"end","type":"END"}
                ]}""");

        WorkflowInstanceView inst = start(defId, Map.of());
        long instId = inst.instanceId();
        List<Long> ap1Tasks = pendingTaskIdsForInstance(instId);
        assertEquals(2, ap1Tasks.size());
        long t1 = taskForAssignee(instId, OP_101);
        long t2 = taskForAssignee(instId, OP_102);

        // U1 审批同意（非终态），节点仍停留在 ap1
        act(instId, t1, OP_101, ActionType.APPROVE, null, null, null);
        assertEquals(List.of("ap1"), currentNodeKeys(instId));
        assertFalse(isTaskInFeed(t1));
        assertTrue(isTaskInFeed(t2));

        // U1 撤回同意 -> 恢复为 PENDING 并回到待办源
        RecallResult recalled = recall(t1, OP_101, "点错了");
        assertTrue(recalled.recalled());
        assertEquals("ap1", recalled.restoredNodeKey());
        assertFalse(recalled.instanceRevived());
        assertTrue(isTaskInFeed(t1));

        // 若 T1 未再审批而 T2 审批，节点仍不能结束；必须两人都再审批才能推进到 ap2
        act(instId, t2, OP_102, ActionType.APPROVE, null, null, null);
        assertEquals(List.of("ap1"), currentNodeKeys(instId));

        act(instId, t1, OP_101, ActionType.APPROVE, null, null, null);
        assertEquals(List.of("ap2"), currentNodeKeys(instId));
        // ap1 终态后，U2 试图撤回 T2 -> 下游 ap2 已激活但未被操作，此时最后一人 U1 才刚推到 ap2，
        // T2(非终态记录) 因节点已流转到 ap2 被拒绝，T1(终态记录) 允许撤回
        assertThrows(RecallNotAllowedException.class, () -> recall(t2, OP_102, "试图跨后继节点撤回"));
    }

    @Test
    /** 方法说明：会签终态审批撤回后重开原节点，保留其他审批人通过记录并作废下游任务。 */
    void countersignFinalApproveRecallReopensSourcePreservingOtherApprovalsAndVoidsDownstream() throws Exception {
        long defId = 101L;
        registerDef(defId, "cs-final-flow", """
                {"processDefId":101,"version":1,"startNodeKey":"start","nodes":[
                  {"key":"start","type":"START","edges":[{"target":"ap1"}]},
                  {"key":"ap1","type":"APPROVAL","strategy":"COUNTERSIGN","assignees":[101,102],
                   "edges":[{"target":"ap2"},{"target":"end","trigger":"REJECT"}]},
                  {"key":"ap2","type":"APPROVAL","strategy":"OR_SIGN","assignees":[201],
                   "edges":[{"target":"end"},{"target":"end","trigger":"REJECT"}]},
                  {"key":"end","type":"END"}
                ]}""");

        long instId = start(defId, Map.of()).instanceId();
        long t1 = taskForAssignee(instId, OP_101);
        long t2 = taskForAssignee(instId, OP_102);

        act(instId, t1, OP_101, ActionType.APPROVE, null, null, null);
        act(instId, t2, OP_102, ActionType.APPROVE, null, null, null);
        assertEquals(List.of("ap2"), currentNodeKeys(instId));
        long tAp2First = taskForAssignee(instId, OP_201);
        assertTrue(isTaskInFeed(tAp2First));

        // 等待异步落库并验证跨批也能撤回
        flushAll();
        RecallResult res = recall(t2, OP_102, "重审");
        assertTrue(res.recalled());
        assertEquals("ap1", res.restoredNodeKey());
        assertEquals(List.of("ap1"), currentNodeKeys(instId));
        assertFalse(isTaskInFeed(tAp2First), "ap2 旧任务应作废");
        assertTrue(isTaskInFeed(t2), "T2 应恢复为待办");
        assertFalse(isTaskInFeed(t1), "T1 仍保持 APPROVED，不应重开为待办");

        // T2 再次审批 -> 重新激活 ap2 并生成新任务，最终可完结
        act(instId, t2, OP_102, ActionType.APPROVE, null, null, null);
        assertEquals(List.of("ap2"), currentNodeKeys(instId));
        long tAp2Second = taskForAssignee(instId, OP_201);
        assertTrue(tAp2Second != tAp2First);
        act(instId, tAp2Second, OP_201, ActionType.APPROVE, null, null, null);
        assertEquals("COMPLETED", queryService.queryStatus(instId).orElseThrow().status());
    }

    // ==================== 2. 或签兄弟作废任务恢复 ====================

    @Test
    /** 方法说明：或签审批撤回后恢复自动作废的兄弟任务，兄弟审批人可重新审批推进流程。 */
    void orSignApproveRecallRestoresAutoVoidedSiblingTaskSoSiblingCanApprove() throws Exception {
        long defId = 102L;
        registerDef(defId, "or-flow", """
                {"processDefId":102,"version":1,"startNodeKey":"start","nodes":[
                  {"key":"start","type":"START","edges":[{"target":"ap1"}]},
                  {"key":"ap1","type":"APPROVAL","strategy":"OR_SIGN","assignees":[101,102],
                   "edges":[{"target":"ap2"},{"target":"end","trigger":"REJECT"}]},
                  {"key":"ap2","type":"APPROVAL","strategy":"OR_SIGN","assignees":[201],
                   "edges":[{"target":"end"},{"target":"end","trigger":"REJECT"}]},
                  {"key":"end","type":"END"}
                ]}""");

        long instId = start(defId, Map.of()).instanceId();
        long t1 = taskForAssignee(instId, OP_101);
        long t2 = taskForAssignee(instId, OP_102);

        // 或签 U1 通过 -> T2 自动作废，流转到 ap2
        act(instId, t1, OP_101, ActionType.APPROVE, null, null, null);
        assertEquals(List.of("ap2"), currentNodeKeys(instId));
        assertFalse(isTaskInFeed(t2));

        // U1 撤回 -> T1 与被自动作废的 T2 均应恢复为 PENDING
        RecallResult res = recall(t1, OP_101, "误同意");
        assertEquals("ap1", res.restoredNodeKey());
        assertTrue(isTaskInFeed(t1));
        assertTrue(isTaskInFeed(t2));

        // 改由兄弟 U2 审批通过 -> 正常推到 ap2
        act(instId, t2, OP_102, ActionType.APPROVE, null, null, null);
        assertEquals(List.of("ap2"), currentNodeKeys(instId));
    }

    // ==================== 3. 驳回 REJECT / 转办 TRANSFER / 加签 ADD_SIGN / 退回 REJECT_TO_NODE / 跳审 JUMP_TO_NODE ====================

    @Test
    /** 方法说明：驳回动作在非终态与跨节点流转后均可撤回，恢复原任务并作废下游任务。 */
    void rejectActionRecallWorksBothNonTerminalAndCrossNode() throws Exception {
        long defId = 103L;
        registerDef(defId, "reject-flow", """
                {"processDefId":103,"version":1,"startNodeKey":"start","allowRecallAfterComplete":true,"nodes":[
                  {"key":"start","type":"START","edges":[{"target":"ap1"}]},
                  {"key":"ap1","type":"APPROVAL","strategy":"OR_SIGN","assignees":[101,102],
                   "edges":[{"target":"end"},{"target":"ap2","trigger":"REJECT"}]},
                  {"key":"ap2","type":"APPROVAL","strategy":"OR_SIGN","assignees":[201],
                   "edges":[{"target":"end"},{"target":"end","trigger":"REJECT"}]},
                  {"key":"end","type":"END"}
                ]}""");

        long instId = start(defId, Map.of()).instanceId();
        long t1 = taskForAssignee(instId, OP_101);
        long t2 = taskForAssignee(instId, OP_102);

        // 3a) 或签首个 REJECT（非终态）可撤回
        act(instId, t1, OP_101, ActionType.REJECT, null, null, null);
        assertEquals(List.of("ap1"), currentNodeKeys(instId));
        assertTrue(recall(t1, OP_101, "撤回非终态驳回").recalled());
        assertTrue(isTaskInFeed(t1));

        // 3b) 两个人都 REJECT 触发 REJECT->ap2，可撤回回到 ap1 并作废 ap2
        act(instId, t1, OP_101, ActionType.REJECT, null, null, null);
        act(instId, t2, OP_102, ActionType.REJECT, null, null, null);
        assertEquals(List.of("ap2"), currentNodeKeys(instId));
        long ap2Task = taskForAssignee(instId, OP_201);
        assertTrue(recall(t2, OP_102, "撤回终态驳回").recalled());
        assertEquals(List.of("ap1"), currentNodeKeys(instId));
        assertFalse(isTaskInFeed(ap2Task));
        assertTrue(isTaskInFeed(t2));
    }

    @Test
    /** 方法说明：转办撤回可恢复原处理人；若转办对象已加签则拒绝撤回，需先撤回加签。 */
    void transferRecallRestoresOriginalAndRejectsIfTargetActedOrAddSigned() throws Exception {
        long defId = 104L;
        registerDef(defId, "transfer-flow", """
                {"processDefId":104,"version":1,"startNodeKey":"start","nodes":[
                  {"key":"start","type":"START","edges":[{"target":"ap1"}]},
                  {"key":"ap1","type":"APPROVAL","strategy":"OR_SIGN","assignees":[101],
                   "edges":[{"target":"end"},{"target":"end","trigger":"REJECT"}]},
                  {"key":"end","type":"END"}
                ]}""");

        long instId = start(defId, Map.of()).instanceId();
        long t1 = taskForAssignee(instId, OP_101);

        // T1 转交给 U2(102) -> T1=TRANSFERRED, T2=PENDING
        act(instId, t1, OP_101, ActionType.TRANSFER, OP_102, null, null);
        long t2 = taskForAssignee(instId, OP_102);
        assertFalse(isTaskInFeed(t1));
        assertTrue(isTaskInFeed(t2));

        // T2 未处理时 T1 可撤回转交 -> T2 作废，T1 恢复 PENDING
        assertTrue(recall(t1, OP_101, "撤回转交").recalled());
        assertFalse(isTaskInFeed(t2));
        assertTrue(isTaskInFeed(t1));

        // 再次转交给 U2，若 U2 发起加签（哪怕 T2 自身仍 PENDING）-> 禁止 U1 撤回
        act(instId, t1, OP_101, ActionType.TRANSFER, OP_102, null, null);
        long t2Again = taskForAssignee(instId, OP_102);
        act(instId, t2Again, OP_102, ActionType.ADD_SIGN, OP_201, null, null);
        assertThrows(RecallNotAllowedException.class, () -> recall(t1, OP_101, "下游转交对象已加签"));

        // U2 先撤回加签后，U1 才能再撤回转交，并最终由 U1 自己完成审批
        assertTrue(recall(t2Again, OP_102, "U2撤回加签").recalled());
        assertTrue(recall(t1, OP_101, "U1撤回转交").recalled());
        assertTrue(isTaskInFeed(t1));
        act(instId, t1, OP_101, ActionType.APPROVE, null, null, null);
        assertEquals("COMPLETED", queryService.queryStatus(instId).orElseThrow().status());
    }

    @Test
    /** 方法说明：多次加签按后进先出顺序逐次撤回并移除加签关系，原审批人可正常完成审批。 */
    void addSignRecallLifoRemovesRelationSoOriginalApproverCanComplete() throws Exception {
        long defId = 105L;
        registerDef(defId, "add-sign-flow", """
                {"processDefId":105,"version":1,"startNodeKey":"start","nodes":[
                  {"key":"start","type":"START","edges":[{"target":"ap1"}]},
                  {"key":"ap1","type":"APPROVAL","strategy":"OR_SIGN","assignees":[101],
                   "edges":[{"target":"end"},{"target":"end","trigger":"REJECT"}]},
                  {"key":"end","type":"END"}
                ]}""");

        long instId = start(defId, Map.of()).instanceId();
        long t1 = taskForAssignee(instId, OP_101);

        // 连续两次加签：U2(102) 与 U3(201)
        act(instId, t1, OP_101, ActionType.ADD_SIGN, OP_102, null, null);
        long tAdd1 = taskForAssignee(instId, OP_102);
        act(instId, t1, OP_101, ActionType.ADD_SIGN, OP_201, null, null);
        long tAdd2 = taskForAssignee(instId, OP_201);

        // 第 1 次撤回（LIFO 先撤回最后加的 TAdd2）
        assertTrue(recall(t1, OP_101, "撤回第二次加签").recalled());
        assertFalse(isTaskInFeed(tAdd2));
        assertTrue(isTaskInFeed(tAdd1));

        // 第 2 次撤回（再撤回 TAdd1）-> hasPendingAddSignTask 归零
        assertTrue(recall(t1, OP_101, "撤回第一次加签").recalled());
        assertFalse(isTaskInFeed(tAdd1));

        // 此时无任何未完成加签任务，原审批人 U1 审批可直接通过结束流程
        act(instId, t1, OP_101, ActionType.APPROVE, null, null, null);
        assertEquals("COMPLETED", queryService.queryStatus(instId).orElseThrow().status());
    }

    @Test
    /** 方法说明：退回与跳审动作在下游未动作时可撤回，下游已审批后拒绝撤回。 */
    void rejectToNodeAndJumpToNodeRecallAndRejectAfterDownstreamActed() throws Exception {
        long defId = 106L;
        registerDef(defId, "jump-reject-flow", """
                {"processDefId":106,"version":1,"startNodeKey":"start","nodes":[
                  {"key":"start","type":"START","edges":[{"target":"ap1"}]},
                  {"key":"ap1","type":"APPROVAL","strategy":"OR_SIGN","assignees":[101],
                   "edges":[{"target":"ap2"},{"target":"end","trigger":"REJECT"}]},
                  {"key":"ap2","type":"APPROVAL","strategy":"OR_SIGN","assignees":[201],
                   "edges":[{"target":"ap3"},{"target":"end","trigger":"REJECT"}]},
                  {"key":"ap3","type":"APPROVAL","strategy":"OR_SIGN","assignees":[301],
                   "edges":[{"target":"end"},{"target":"end","trigger":"REJECT"}]},
                  {"key":"end","type":"END"}
                ]}""");

        long instId = start(defId, Map.of()).instanceId();
        long tAp1 = taskForAssignee(instId, OP_101);
        act(instId, tAp1, OP_101, ActionType.APPROVE, null, null, null);
        long tAp2 = taskForAssignee(instId, OP_201);

        // 退回至 ap1 -> 可撤回退回操作
        act(instId, tAp2, OP_201, ActionType.REJECT_TO_NODE, null, "ap1", null);
        assertEquals(List.of("ap1"), currentNodeKeys(instId));
        long returnedAp1 = taskForAssignee(instId, OP_101);
        assertTrue(recall(tAp2, OP_201, "撤回退回").recalled());
        assertEquals(List.of("ap2"), currentNodeKeys(instId));
        assertFalse(isTaskInFeed(returnedAp1));
        assertTrue(isTaskInFeed(tAp2));

        // 跳审至 ap3 -> ap3 未操作时可撤回跳审；一旦 ap3 加签则拒绝撤回
        act(instId, tAp2, OP_201, ActionType.JUMP_TO_NODE, null, "ap3", null);
        assertEquals(List.of("ap3"), currentNodeKeys(instId));
        assertTrue(recall(tAp2, OP_201, "撤回跳审").recalled());
        assertEquals(List.of("ap2"), currentNodeKeys(instId));

        act(instId, tAp2, OP_201, ActionType.JUMP_TO_NODE, null, "ap3", null);
        long tAp3 = taskForAssignee(instId, OP_301);
        act(instId, tAp3, OP_301, ActionType.APPROVE, null, null, null);
        assertThrows(RecallNotAllowedException.class, () -> recall(tAp2, OP_201, "下游已审批"));
    }

    // ==================== 4. 校验异常：非原操作人 / 重复撤回 / 变量回滚 ====================

    @Test
    /** 方法说明：撤回仅允许原操作人执行，重复撤回被拒绝，并安全回滚审批修改变量。 */
    void rejectsWrongOperatorDuplicateRecallAndRollsBackVariablesSafely() throws Exception {
        long defId = 107L;
        registerDef(defId, "var-flow", """
                {"processDefId":107,"version":1,"startNodeKey":"start","nodes":[
                  {"key":"start","type":"START","edges":[{"target":"ap1"}]},
                  {"key":"ap1","type":"APPROVAL","strategy":"OR_SIGN","assignees":[101],
                   "edges":[{"target":"ap2"},{"target":"end","trigger":"REJECT"}]},
                  {"key":"ap2","type":"APPROVAL","strategy":"OR_SIGN","assignees":[201],
                   "edges":[{"target":"end"},{"target":"end","trigger":"REJECT"}]},
                  {"key":"end","type":"END"}
                ]}""");

        long instId = start(defId, Map.of("amount", 100)).instanceId();
        long t1 = taskForAssignee(instId, OP_101);

        // 审批改量：amount 100 -> 500，新增 tag="vip"
        act(instId, t1, OP_101, ActionType.APPROVE, null, null, Map.of("amount", 500, "tag", "vip"));
        Map<String, Object> afterApproveVars = queryService.queryVariables(instId);
        assertEquals(500, afterApproveVars.get("amount"));
        assertEquals("vip", afterApproveVars.get("tag"));

        // 非原操作人拒绝撤回
        assertThrows(RecallNotAllowedException.class, () -> recall(t1, OP_102, "他人越权撤回"));

        // 正常撤回 -> amount 恢复 100，新增变量 tag 删除
        assertTrue(recall(t1, OP_101, "撤回变量修改").recalled());
        Map<String, Object> rolledBackVars = queryService.queryVariables(instId);
        assertEquals(100, rolledBackVars.get("amount"));
        assertFalse(rolledBackVars.containsKey("tag"), "原值为 null 的新增变量应被移除");

        // 重复撤回抛出 WF-3204
        assertThrows(RecallNotAllowedException.class, () -> recall(t1, OP_101, "重复撤回"));
    }

    // ==================== 5. 主流程已 End 复活开关控制 ====================

    @Test
    /** 方法说明：主流程终态撤回受 allowRecallAfterComplete 开关控制，开启后可复活并重新完结。 */
    void rootCompletedRevivalRespectsAllowRecallAfterCompleteConfig() throws Exception {
        // 5a) 未开启（默认 false）-> 已 End 不可撤回
        long disabledDefId = 108L;
        registerDef(disabledDefId, "no-terminal-recall", """
                {"processDefId":108,"version":1,"startNodeKey":"start","nodes":[
                  {"key":"start","type":"START","edges":[{"target":"ap1"}]},
                  {"key":"ap1","type":"APPROVAL","strategy":"OR_SIGN","assignees":[101],
                   "edges":[{"target":"end"},{"target":"end","trigger":"REJECT"}]},
                  {"key":"end","type":"END"}
                ]}""");
        long disabledInst = start(disabledDefId, Map.of()).instanceId();
        long tDisabled = taskForAssignee(disabledInst, OP_101);
        act(disabledInst, tDisabled, OP_101, ActionType.APPROVE, null, null, null);
        assertEquals("COMPLETED", queryService.queryStatus(disabledInst).orElseThrow().status());
        assertThrows(RecallNotAllowedException.class, () -> recall(tDisabled, OP_101, "默认不允许终态撤回"));

        // 5b) 显式开启 allowRecallAfterComplete=true -> 可复活回到末尾节点并重新完结
        long enabledDefId = 109L;
        registerDef(enabledDefId, "allow-terminal-recall", """
                {"processDefId":109,"version":1,"startNodeKey":"start","allowRecallAfterComplete":true,"nodes":[
                  {"key":"start","type":"START","edges":[{"target":"ap1"}]},
                  {"key":"ap1","type":"APPROVAL","strategy":"OR_SIGN","assignees":[101],
                   "edges":[{"target":"end"},{"target":"end","trigger":"REJECT"}]},
                  {"key":"end","type":"END"}
                ]}""");
        long enabledInst = start(enabledDefId, Map.of()).instanceId();
        long tEnabled = taskForAssignee(enabledInst, OP_101);
        act(enabledInst, tEnabled, OP_101, ActionType.APPROVE, null, null, null);
        assertEquals("COMPLETED", queryService.queryStatus(enabledInst).orElseThrow().status());

        flushAll();
        RecallResult revived = recall(tEnabled, OP_101, "终态复活撤回");
        assertTrue(revived.recalled());
        assertTrue(revived.instanceRevived());
        assertEquals("ap1", revived.restoredNodeKey());
        assertEquals("RUNNING", queryService.queryStatus(enabledInst).orElseThrow().status());
        assertEquals(List.of("ap1"), currentNodeKeys(enabledInst));
        assertTrue(isTaskInFeed(tEnabled));

        flushAll();
        assertNull(sink.lastFinishedAt(enabledInst), "复活刷盘后 process_instance.finished_at 应清空为 NULL");

        // 再次审批通过，实例再次正常完结
        act(enabledInst, tEnabled, OP_101, ActionType.APPROVE, null, null, null);
        assertEquals("COMPLETED", queryService.queryStatus(enabledInst).orElseThrow().status());
    }

    // ==================== 6. 父流程 A -> 子流程(start -> A1 -> B1 -> C1 -> end) -> B -> C -> End ====================

    @Test
    /** 方法说明：父子流程全生命周期：父撤回级联取消未操作子流程，子流程终态撤回可复活并重新唤醒父流程。 */
    void parentToSubProcessRollbackAndChildToParentRevivalFullLifecycle() throws Exception {
        long parentDefId = 200L;
        long childDefId = 201L;
        registerDef(childDefId, "subChain", """
                {"processDefId":201,"version":1,"startNodeKey":"start","nodes":[
                  {"key":"start","type":"START","edges":[{"target":"A1"}]},
                  {"key":"A1","type":"APPROVAL","strategy":"OR_SIGN","assignees":[201],
                   "edges":[{"target":"B1"},{"target":"end","trigger":"REJECT"}]},
                  {"key":"B1","type":"APPROVAL","strategy":"OR_SIGN","assignees":[301],
                   "edges":[{"target":"C1"},{"target":"end","trigger":"REJECT"}]},
                  {"key":"C1","type":"APPROVAL","strategy":"OR_SIGN","assignees":[401],
                   "edges":[{"target":"end"},{"target":"end","trigger":"REJECT"}]},
                  {"key":"end","type":"END"}
                ]}""");
        registerDef(parentDefId, "mainChain", """
                {"processDefId":200,"version":1,"startNodeKey":"start","allowRecallAfterComplete":true,"nodes":[
                  {"key":"start","type":"START","edges":[{"target":"A"}]},
                  {"key":"A","type":"APPROVAL","strategy":"COUNTERSIGN","assignees":[101,102],
                   "edges":[{"target":"sub"},{"target":"end","trigger":"REJECT"}]},
                  {"key":"sub","type":"SUBPROCESS","subProcessKeys":["subChain"],"completionCondition":"ALL",
                   "onErrorPolicy":"WAIT","writebackVariables":["subResult"],"edges":[{"target":"B"}]},
                  {"key":"B","type":"APPROVAL","strategy":"OR_SIGN","assignees":[201],
                   "edges":[{"target":"C"},{"target":"end","trigger":"REJECT"}]},
                  {"key":"C","type":"APPROVAL","strategy":"OR_SIGN","assignees":[301],
                   "edges":[{"target":"end"},{"target":"end","trigger":"REJECT"}]},
                  {"key":"end","type":"END"}
                ]}""");

        // 1) 主流程 A 会签两人完成 -> 启动子流程 A1
        long parentId = start(parentDefId, Map.of()).instanceId();
        long tA1 = taskForAssignee(parentId, OP_101);
        long tA2 = taskForAssignee(parentId, OP_102);
        act(parentId, tA1, OP_101, ActionType.APPROVE, null, null, null);
        act(parentId, tA2, OP_102, ActionType.APPROVE, null, null, null);
        flushAll();

        List<SubProcessRelationEntity> rels = relationMapper.findByParentInstance(parentId);
        assertEquals(1, rels.size());
        long childId1 = rels.getFirst().getChildInstanceId();
        assertEquals("RUNNING", queryService.queryStatus(childId1).orElseThrow().status());
        long taskA1_1 = pendingTaskIdsForInstance(childId1).getFirst();

        // 2) 子流程 A1 未有任何动作 -> 主流程 A 的最后一人 OP_102 撤回，级联回滚取消子流程且不发 SUB_PROCESS_COMPLETED
        int eventsBefore = countEvents(childId1, SubProcessCoordinator.EVENT_SUB_PROCESS_COMPLETED);
        RecallResult rollbackChild = recall(tA2, OP_102, "A撤回进入子流程");
        assertTrue(rollbackChild.recalled());
        assertEquals(List.of(childId1), rollbackChild.canceledChildInstanceIds());
        assertEquals(List.of("A"), currentNodeKeys(parentId));
        assertEquals("CANCELED", queryService.queryStatus(childId1).orElseThrow().status());
        assertFalse(isTaskInFeed(taskA1_1));
        assertEquals(eventsBefore, countEvents(childId1, SubProcessCoordinator.EVENT_SUB_PROCESS_COMPLETED));
        flushAll();
        assertEquals("RECALLED", relationMapper.findByChildInstance(childId1).getStatus());

        // 3) 主流程 A 再次审批 -> 拉起全新子流程 childId2，在 A1 加签/操作后 A 再试图撤回必须被拒绝
        act(parentId, tA2, OP_102, ActionType.APPROVE, null, null, null);
        flushAll();
        long childId2 = relationMapper.findByParentInstance(parentId).stream()
                .filter(r -> !"RECALLED".equals(r.getStatus()))
                .findFirst().orElseThrow().getChildInstanceId();
        long taskA1_2 = taskForAssignee(childId2, OP_201);
        act(childId2, taskA1_2, OP_201, ActionType.APPROVE, null, null, null);
        assertThrows(RecallNotAllowedException.class, () -> recall(tA2, OP_102, "子流程已操作，禁止A撤回"));

        // 4) 子流程走到 B1 -> C1(带回写变量 subResult="ok") -> end，唤醒主流程到达 B
        long taskB1 = taskForAssignee(childId2, OP_301);
        act(childId2, taskB1, OP_301, ActionType.APPROVE, null, null, null);
        long taskC1 = taskForAssignee(childId2, OP_401);
        act(childId2, taskC1, OP_401, ActionType.APPROVE, null, null, Map.of("subResult", "ok"));
        assertEquals("COMPLETED", queryService.queryStatus(childId2).orElseThrow().status());
        flushAll();
        dispatchCompletionEventsForChild(childId2);
        flushAll();

        assertEquals(List.of("B"), currentNodeKeys(parentId));
        assertEquals("ok", queryService.queryVariables(parentId).get("subResult"));
        assertEquals("COMPLETED", relationMapper.findByChildInstance(childId2).getStatus());
        long taskB = taskForAssignee(parentId, OP_201);

        // 5) 主流程推进 B -> C -> End（主流程也到达终态）
        act(parentId, taskB, OP_201, ActionType.APPROVE, null, null, null);
        long taskC = taskForAssignee(parentId, OP_301);
        act(parentId, taskC, OP_301, ActionType.APPROVE, null, null, null);
        assertEquals("COMPLETED", queryService.queryStatus(parentId).orElseThrow().status());

        // 在 B、C 已处理时，子流程 C1 不能直接撤回
        assertThrows(RecallNotAllowedException.class, () -> recall(taskC1, OP_401, "主流程下游已处理"));

        // 6) 链式全路径逐级撤回：C(主流程终态复活) -> B -> C1(子流程终态复活!) -> B1 -> A1 -> A(回滚子流程!)
        assertTrue(recall(taskC, OP_301, "复活主流程到C").instanceRevived());
        assertTrue(recall(taskB, OP_201, "撤回B后主流程回到待B").recalled());
        assertEquals(List.of("B"), currentNodeKeys(parentId));

        RecallResult childRevived = recall(taskC1, OP_401, "子流程C1撤回复活");
        assertTrue(childRevived.recalled());
        assertTrue(childRevived.instanceRevived());
        assertEquals("C1", childRevived.restoredNodeKey());
        assertEquals("RUNNING", queryService.queryStatus(childId2).orElseThrow().status());
        assertEquals(List.of("C1"), currentNodeKeys(childId2));
        assertTrue(isTaskInFeed(taskC1));
        assertEquals(List.of("sub"), currentNodeKeys(parentId));
        assertFalse(queryService.queryVariables(parentId).containsKey("subResult"), "子流程回写变量应已回滚");
        flushAll();
        assertEquals("CREATED", relationMapper.findByChildInstance(childId2).getStatus());

        // 从 C1 再重审一次完成 -> 子流程重新完结并再次唤醒主流程到 B
        act(childId2, taskC1, OP_401, ActionType.APPROVE, null, null, Map.of("subResult", "ok-v2"));
        flushAll();
        dispatchCompletionEventsForChild(childId2);
        flushAll();
        assertEquals(List.of("B"), currentNodeKeys(parentId));
        assertEquals("ok-v2", queryService.queryVariables(parentId).get("subResult"));
    }

    @Test
    /** 方法说明：子流程完成后、未派发完成事件前抢先撤回复活，过期完成回调被抑制，再次完成后父流程恢复。 */
    void childRecallBeforeSubProcessCompletionEventDispatchedSuppressesStaleResume() throws Exception {
        long parentDefId = 210L;
        long childDefId = 211L;
        registerDef(childDefId, "subRace", """
                {"processDefId":211,"version":1,"startNodeKey":"start","nodes":[
                  {"key":"start","type":"START","edges":[{"target":"C1"}]},
                  {"key":"C1","type":"APPROVAL","strategy":"OR_SIGN","assignees":[201],
                   "edges":[{"target":"end"},{"target":"end","trigger":"REJECT"}]},
                  {"key":"end","type":"END"}
                ]}""");
        registerDef(parentDefId, "mainRace", """
                {"processDefId":210,"version":1,"startNodeKey":"start","nodes":[
                  {"key":"start","type":"START","edges":[{"target":"sub"}]},
                  {"key":"sub","type":"SUBPROCESS","subProcessKeys":["subRace"],"completionCondition":"ALL",
                   "onErrorPolicy":"WAIT","edges":[{"target":"B"}]},
                  {"key":"B","type":"APPROVAL","strategy":"OR_SIGN","assignees":[301],
                   "edges":[{"target":"end"},{"target":"end","trigger":"REJECT"}]},
                  {"key":"end","type":"END"}
                ]}""");

        long parentId = start(parentDefId, Map.of()).instanceId();
        flushAll();
        long childId = relationMapper.findByParentInstance(parentId).getFirst().getChildInstanceId();
        long taskC1 = taskForAssignee(childId, OP_201);

        // 子流程首次审批完成，发出第一条 SUB_PROCESS_COMPLETED 事件（暂未派发给父流程）
        act(childId, taskC1, OP_201, ActionType.APPROVE, null, null, null);
        assertEquals("COMPLETED", queryService.queryStatus(childId).orElseThrow().status());

        // 事件尚在途时，C1 抢先撤回复活
        RecallResult revived = recall(taskC1, OP_201, "抢先撤回");
        assertTrue(revived.recalled());
        assertTrue(revived.instanceRevived());
        assertEquals("RUNNING", queryService.queryStatus(childId).orElseThrow().status());

        // 此时第一条陈旧 SUB_PROCESS_COMPLETED 抵达父流程 -> 必须被抑制，父流程仍停留在 sub(WAITING)
        flushAll();
        dispatchCompletionEventsForChild(childId);
        flushAll();
        assertEquals(List.of("sub"), currentNodeKeys(parentId));

        // C1 再次审批完成并派发新事件 -> 父流程正常恢复到 B
        act(childId, taskC1, OP_201, ActionType.APPROVE, null, null, null);
        flushAll();
        dispatchCompletionEventsForChild(childId);
        flushAll();
        assertEquals(List.of("B"), currentNodeKeys(parentId));
    }

    // ==================== 7. 并行分叉与序列化 ====================

    @Test
    /** 方法说明：并行分叉均未处理时可撤回并作废全部分支任务，任一分支审批后拒绝撤回。 */
    void parallelForkRecallRevertsAllUntouchedBranchesAndRejectsOnceEitherBranchActed() throws Exception {
        long defId = 300L;
        registerDef(defId, "fork-flow", """
                {"processDefId":300,"version":1,"startNodeKey":"start","nodes":[
                  {"key":"start","type":"START","edges":[{"target":"ap1"}]},
                  {"key":"ap1","type":"APPROVAL","strategy":"OR_SIGN","assignees":[101],
                   "edges":[{"target":"fork"},{"target":"end","trigger":"REJECT"}]},
                  {"key":"fork","type":"PARALLEL_GATEWAY","edges":[{"target":"b1"},{"target":"b2"}]},
                  {"key":"b1","type":"APPROVAL","strategy":"OR_SIGN","assignees":[201],"edges":[{"target":"join"}]},
                  {"key":"b2","type":"APPROVAL","strategy":"OR_SIGN","assignees":[301],"edges":[{"target":"join"}]},
                  {"key":"join","type":"JOIN_GATEWAY","edges":[{"target":"end"}]},
                  {"key":"end","type":"END"}
                ]}""");

        long instId = start(defId, Map.of()).instanceId();
        long tAp1 = taskForAssignee(instId, OP_101);
        act(instId, tAp1, OP_101, ActionType.APPROVE, null, null, null);

        List<String> forkedNodes = currentNodeKeys(instId);
        assertTrue(forkedNodes.containsAll(List.of("b1", "b2")));
        long tb1 = taskForAssignee(instId, OP_201);
        long tb2 = taskForAssignee(instId, OP_301);
        assertTrue(isTaskInFeed(tb1));
        assertTrue(isTaskInFeed(tb2));

        // 两个分支均未处理时可撤回到 ap1，并作废双分支任务
        assertTrue(recall(tAp1, OP_101, "撤回并行分叉").recalled());
        assertEquals(List.of("ap1"), currentNodeKeys(instId));
        assertFalse(isTaskInFeed(tb1));
        assertFalse(isTaskInFeed(tb2));
        assertTrue(isTaskInFeed(tAp1));

        // 再次推进到并行分支，一旦其中一支 b1 审批，再撤回 ap1 必须失败
        act(instId, tAp1, OP_101, ActionType.APPROVE, null, null, null);
        long tb1Second = taskForAssignee(instId, OP_201);
        act(instId, tb1Second, OP_201, ActionType.APPROVE, null, null, null);
        assertThrows(RecallNotAllowedException.class, () -> recall(tAp1, OP_101, "分支已处理"));
    }

    @Test
    /** 方法说明：包含 ActionRecallRecord 与撤回记录 ID 的变更集可经 Jackson 序列化往返保留。 */
    void changeSetWithActionRecallRecordSerializesRoundTripWithJackson() throws Exception {
        ChangeSet cs = new ChangeSet();
        cs.setInstanceId(1001L);
        cs.setLsn(88L);
        cs.addActionRecallRecord(new ActionRecallRecord(
                501L, 1001L, 701L, 301L, "ap1", 9001L, "APPROVE", 101L,
                "ap1", "ACTIVE", "ap2", "ACTIVE", true, false, "RUNNING",
                List.of(new ActionRecallRecord.TaskTransition(701L, 0, 1)),
                List.of(new ActionRecallRecord.SpawnedTask(702L, 302L, "ap2", 201L)),
                List.of(new ActionRecallRecord.VariableSnapshot("amount", "100", "200")),
                List.of(8001L),
                List.of(),
                false, "ACTIVE", 88L, LocalDateTime.now()));
        cs.addRecalledRecordId(499L);

        String json = objectMapper.writeValueAsString(cs);
        ChangeSet restored = objectMapper.readValue(json, ChangeSet.class);
        assertEquals(1, restored.getActionRecallRecords().size());
        assertEquals(501L, restored.getActionRecallRecords().getFirst().id());
        assertEquals(List.of(8001L), restored.getActionRecallRecords().getFirst().launchedChildInstanceIds());
        assertEquals(List.of(499L), restored.getRecalledRecordIds());
    }

    @Test
    /** 方法说明：F-02 验证在 WriteBuffer 尚未刷入 sub_process_relation 的 0ms 窗口内立即撤回，仍能叠加 PendingChangeStore 发现嵌套子流程并标记 RECALLED。 */
    void immediateRecallBeforeRelationFlushedToDbCancelsNestedChildrenAndMarksRecalled() {
        registerDef(242L, "grandChildFlow", """
                {"processDefId":242,"version":1,"startNodeKey":"start","nodes":[
                  {"key":"start","type":"START","edges":[{"target":"G1"}]},
                  {"key":"G1","type":"APPROVAL","strategy":"OR_SIGN","assignees":[301],
                   "edges":[{"target":"end"},{"target":"end","trigger":"REJECT"}]},
                  {"key":"end","type":"END"}
                ]}""");
        registerDef(241L, "childNestedFlow", """
                {"processDefId":241,"version":1,"startNodeKey":"start","nodes":[
                  {"key":"start","type":"START","edges":[{"target":"subGrand"}]},
                  {"key":"subGrand","type":"SUBPROCESS","subProcessKeys":["grandChildFlow"],
                   "completionCondition":"ALL","onErrorPolicy":"WAIT","edges":[{"target":"end"}]},
                  {"key":"end","type":"END"}
                ]}""");
        registerDef(240L, "parentNestedFlow", """
                {"processDefId":240,"version":1,"startNodeKey":"start","nodes":[
                  {"key":"start","type":"START","edges":[{"target":"A"}]},
                  {"key":"A","type":"APPROVAL","strategy":"OR_SIGN","assignees":[101],
                   "edges":[{"target":"subChild"},{"target":"end","trigger":"REJECT"}]},
                  {"key":"subChild","type":"SUBPROCESS","subProcessKeys":["childNestedFlow"],
                   "completionCondition":"ALL","onErrorPolicy":"WAIT","edges":[{"target":"end"}]},
                  {"key":"end","type":"END"}
                ]}""");

        long parentId = start(240L, Map.of()).instanceId();
        long taskA = taskForAssignee(parentId, OP_101);
        act(parentId, taskA, OP_101, ActionType.APPROVE, null, null, null);

        // 模拟 WriteBuffer 尚未把 sub_process_relation 落入 DB，关系仅存在于 PendingChangeStore
        ActionRecallRecord parentRec = recallRecordStore.findLatestActiveByTaskId(taskA).orElseThrow();
        long childId = parentRec.launchedChildInstanceIds().getFirst();
        long grandChildId = submitter.findPendingSubProcessRelations(childId).stream()
                .findFirst()
                .map(com.workflow.changeset.SubProcessRelationChange::childInstanceId)
                .orElseGet(() -> relationMapper.findByParentInstance(childId).getFirst().getChildInstanceId());
        long grandTask = taskForAssignee(grandChildId, OP_301);

        // 强制将未刷盘关系保留在 PendingChangeStore 并清空 DB relationMapper 表模拟未刷盘窗口
        ChangeSet parentPendingRel = new ChangeSet();
        parentPendingRel.setInstanceId(parentId);
        parentPendingRel.setLsn(9901L);
        parentPendingRel.addSubProcessRelationChange(new com.workflow.changeset.SubProcessRelationChange(
                childId, parentId, 1L, 1L, "subChild", childId, 241L, 1, "childNestedFlow",
                com.workflow.common.enums.SubProcessCompletionCondition.ALL, 1,
                com.workflow.common.enums.SubProcessErrorPolicy.WAIT, List.of(), "CREATED",
                LocalDateTime.now(), null));
        pendingChangeStore.update(parentId, parentPendingRel);

        ChangeSet childPendingRel = new ChangeSet();
        childPendingRel.setInstanceId(childId);
        childPendingRel.setLsn(9902L);
        childPendingRel.addSubProcessRelationChange(new com.workflow.changeset.SubProcessRelationChange(
                grandChildId, childId, 2L, 2L, "subGrand", grandChildId, 242L, 1, "grandChildFlow",
                com.workflow.common.enums.SubProcessCompletionCondition.ALL, 1,
                com.workflow.common.enums.SubProcessErrorPolicy.WAIT, List.of(), "CREATED",
                LocalDateTime.now(), null));
        pendingChangeStore.update(childId, childPendingRel);
        relationMapper.byChild.clear();

        RecallResult res = recall(taskA, OP_101, "未刷盘窗口立即撤回");
        assertTrue(res.recalled());
        assertTrue(res.canceledChildInstanceIds().containsAll(List.of(childId, grandChildId)),
                "嵌套孙流程必须通过 PendingChangeStore 关系视图一并级联取消");
        assertEquals("CANCELED", queryService.queryStatus(childId).orElseThrow().status());
        assertEquals("CANCELED", queryService.queryStatus(grandChildId).orElseThrow().status());
        assertFalse(isTaskInFeed(grandTask));
        assertEquals(List.of("A"), currentNodeKeys(parentId));

        // 同时验证 F-02 恢复扫描：即便某个已取消子流程在 DB 中残留 CREATED 关系，reconcileOrphans 也会将其收敛为 RECALLED 而绝不会按 COMPLETED 恢复父流程
        flushAll();
        SubProcessRelationEntity staleCreated = new SubProcessRelationEntity();
        staleCreated.setId(childId);
        staleCreated.setParentInstanceId(parentId);
        staleCreated.setParentTokenId(1L);
        staleCreated.setParentNodeId(1L);
        staleCreated.setParentNodeDefKey("subChild");
        staleCreated.setChildInstanceId(childId);
        staleCreated.setChildProcessDefId(241L);
        staleCreated.setChildProcessDefVersion(1);
        staleCreated.setStatus("CREATED");
        relationMapper.byChild.put(childId, staleCreated);
        coordinator.reconcileOrphans();
        assertEquals("RECALLED", relationMapper.findByChildInstance(childId).getStatus());
        assertEquals(List.of("A"), currentNodeKeys(parentId));
    }

    @Test
    /** 方法说明：模拟旧实例重启扫描把子流程关系标为 RECALLED 后，撤回跳审必须恢复关系为 CREATED，重新跳审回父流程必须正常唤醒父节点并生成任务。 */
    void recallChildJumpWhenRelationWasMarkedRecalledRestoresRelationAndAllowsReJump() {
        registerDef(261L, "subReJump", """
                {"processDefId":261,"version":1,"startNodeKey":"start","nodes":[
                  {"key":"start","type":"START","edges":[{"target":"approve"}]},
                  {"key":"approve","type":"APPROVAL","strategy":"OR_SIGN","assignees":[201],
                   "edges":[{"target":"end"},{"target":"end","trigger":"REJECT"}]},
                  {"key":"end","type":"END"}
                ]}""");
        registerDef(260L, "mainReJump", """
                {"processDefId":260,"version":1,"startNodeKey":"start","nodes":[
                  {"key":"start","type":"START","edges":[{"target":"sub"}]},
                  {"key":"sub","type":"SUBPROCESS","subProcessKeys":["subReJump"],
                   "completionCondition":"ALL","onErrorPolicy":"WAIT","edges":[{"target":"afterSub"}]},
                  {"key":"afterSub","type":"APPROVAL","strategy":"OR_SIGN","assignees":[301],
                   "edges":[{"target":"approval_6"},{"target":"end","trigger":"REJECT"}]},
                  {"key":"approval_6","type":"APPROVAL","strategy":"OR_SIGN","assignees":[401],
                   "edges":[{"target":"end"},{"target":"end","trigger":"REJECT"}]},
                  {"key":"end","type":"END"}
                ]}""");

        long parentId = start(260L, Map.of()).instanceId();
        flushAll();
        long childId = relationMapper.findByParentInstance(parentId).getFirst().getChildInstanceId();
        long childTask = taskForAssignee(childId, OP_201);

        // 1) 第一次跨流程跳审到 approval_6，但不投递完成事件（模拟修复前被误丢弃）
        act(childId, childTask, OP_201, ActionType.JUMP_TO_NODE, null, "approval_6", null);
        flushAll();
        assertEquals("CANCELED", queryService.queryStatus(childId).orElseThrow().status());

        // 2) 模拟重启扫描 submitResumeRecovered 将 CANCELED 子流程关系收敛为 RECALLED
        relationMapper.markTerminal(childId, "RECALLED", LocalDateTime.now());
        assertEquals("RECALLED", relationMapper.findByChildInstance(childId).getStatus());

        // 3) 撤回子流程的 JUMP_TO_NODE -> 必须复活子流程并将父子关系恢复为 CREATED
        RecallResult recalled = recall(childTask, OP_201, "撤回跳审");
        assertTrue(recalled.recalled());
        assertEquals("RUNNING", queryService.queryStatus(childId).orElseThrow().status());
        flushAll();
        assertEquals("CREATED", relationMapper.findByChildInstance(childId).getStatus(),
                "父仍 WAITING 且关系已为 RECALLED 时，撤回子流程跳审必须将关系恢复为 CREATED");

        // 4) 重新跳审至 approval_6 并派发完成事件 -> 父流程必须正常唤醒并在 approval_6 创建待办
        act(childId, childTask, OP_201, ActionType.JUMP_TO_NODE, null, "approval_6", null);
        flushAll();
        assertEquals("CANCELED", queryService.queryStatus(childId).orElseThrow().status());
        dispatchCompletionEventsForChild(childId);
        flushAll();

        assertEquals("RUNNING", queryService.queryStatus(parentId).orElseThrow().status());
        assertEquals(List.of("approval_6"), currentNodeKeys(parentId),
                "重新跳审后父流程必须推进到 approval_6");
        long targetTask = taskForAssignee(parentId, 401L);
        assertTrue(isTaskInFeed(targetTask), "approval_6 必须创建待办任务");
    }

    @Test
    /** 方法说明：F-01 验证跨分片撤回中途失败时的逆向自动补偿（分支 A 子取消后父失败自动恢复子为 RUNNING；分支 B 父回滚后子失败自动恢复父为 B）。 */
    void crossInstanceRecallAutomaticallyCompensatesWhenSecondPhaseFails() {
        registerDef(251L, "subComp", """
                {"processDefId":251,"version":1,"startNodeKey":"start","nodes":[
                  {"key":"start","type":"START","edges":[{"target":"A1"}]},
                  {"key":"A1","type":"APPROVAL","strategy":"OR_SIGN","assignees":[201],
                   "edges":[{"target":"end"},{"target":"end","trigger":"REJECT"}]},
                  {"key":"end","type":"END"}
                ]}""");
        registerDef(250L, "mainComp", """
                {"processDefId":250,"version":1,"startNodeKey":"start","nodes":[
                  {"key":"start","type":"START","edges":[{"target":"A"}]},
                  {"key":"A","type":"APPROVAL","strategy":"OR_SIGN","assignees":[101],
                   "edges":[{"target":"sub"},{"target":"end","trigger":"REJECT"}]},
                  {"key":"sub","type":"SUBPROCESS","subProcessKeys":["subComp"],
                   "completionCondition":"ALL","onErrorPolicy":"WAIT","edges":[{"target":"B"}]},
                  {"key":"B","type":"APPROVAL","strategy":"OR_SIGN","assignees":[301],
                   "edges":[{"target":"end"},{"target":"end","trigger":"REJECT"}]},
                  {"key":"end","type":"END"}
                ]}""");

        // 1) 分支 A 补偿测试：父 A -> 子 A1，令父节点 A 的任务状态在子流程取消后出现版本失配，验证子流程自动从 CANCELED 补偿回 RUNNING
        long parentId = start(250L, Map.of()).instanceId();
        long taskA = taskForAssignee(parentId, OP_101);
        act(parentId, taskA, OP_101, ActionType.APPROVE, null, null, null);
        flushAll();
        long childId = relationMapper.findByParentInstance(parentId).getFirst().getChildInstanceId();
        long taskA1 = taskForAssignee(childId, OP_201);

        ActionRecallRecord parentRec = recallRecordStore.findLatestActiveByTaskId(taskA).orElseThrow();
        NodeState tamperedParentNode = submitter.loadNodeStateForRecall(parentId, parentRec.nodeId(), "A");
        tamperedParentNode.setStatus(taskA, TaskStatus.REJECTED);
        nodeStateContainerManager.publish(tamperedParentNode, 999L);

        assertThrows(RecallNotAllowedException.class, () -> recall(taskA, OP_101, "触发父回滚失败以检验子补偿"));
        assertEquals("RUNNING", queryService.queryStatus(childId).orElseThrow().status(),
                "父回滚失败后子流程必须被自动补偿恢复为 RUNNING");
        assertTrue(isTaskInFeed(taskA1), "补偿后子流程待办任务必须恢复到待办源");

        // 还原父节点状态后推进子流程 A1 -> end -> 父流程 B，测试分支 B 补偿
        tamperedParentNode.setStatus(taskA, TaskStatus.APPROVED);
        nodeStateContainerManager.publish(tamperedParentNode, 1000L);

        act(childId, taskA1, OP_201, ActionType.APPROVE, null, null, null);
        flushAll();
        dispatchCompletionEventsForChild(childId);
        flushAll();
        assertEquals(List.of("B"), currentNodeKeys(parentId));
        long taskB = taskForAssignee(parentId, OP_301);

        // 2) 分支 B 补偿测试：篡改子流程节点 A1 的任务状态，使父流程回滚到 sub(WAITING) 后子流程复活失败 -> 验证父流程自动补偿恢复到 B
        ActionRecallRecord childRec = recallRecordStore.findLatestActiveByTaskId(taskA1).orElseThrow();
        NodeState tamperedChildNode = submitter.loadNodeStateForRecall(childId, childRec.nodeId(), "A1");
        tamperedChildNode.setStatus(taskA1, TaskStatus.REJECTED);
        nodeStateContainerManager.publish(tamperedChildNode, 1001L);

        assertThrows(RecallNotAllowedException.class, () -> recall(taskA1, OP_201, "触发子复活失败以检验父补偿"));
        assertEquals(List.of("B"), currentNodeKeys(parentId),
                "子流程复活失败后父流程必须从 WAITING 自动补偿恢复到节点 B");
        assertTrue(isTaskInFeed(taskB), "父流程节点 B 的待办任务必须恢复");
        assertTrue(recallRecordStore.findLatestActiveSubProcessResume(parentId, childId).isPresent(),
                "父流程的 SUB_PROCESS_RESUME 台账必须恢复为 ACTIVE");
        // F-R2-02: 父补偿恢复台账必须通过 ChangeSet.reactivatedRecordIds 同事务落库，不能绕过 WAL 私下改 DB
        flushAll();
        assertTrue(sink.changeSets.stream().anyMatch(cs -> cs.getInstanceId().equals(parentId)
                        && cs.getReactivatedRecordIds().contains(
                                recallRecordStore.findLatestActiveSubProcessResume(parentId, childId).orElseThrow().id())),
                "补偿 ChangeSet 必须携带 reactivatedRecordIds 随 WAL/WriteBuffer 原子提交");
    }

    @Test
    /** 方法说明：F-R2-01 验证嵌套父->子->孙三层撤回中途失败后，COMPENSATED_CREATED 必须把孙 relation 从 RECALLED 还原为 CREATED 并最终正常推进父流程。 */
    void nestedGrandChildCompensationRestoresCreatedStatusAndCompletesParentFlow() {
        registerDef(262L, "nestedGrandFlow", """
                {"processDefId":262,"version":1,"startNodeKey":"start","nodes":[
                  {"key":"start","type":"START","edges":[{"target":"G1"}]},
                  {"key":"G1","type":"APPROVAL","strategy":"OR_SIGN","assignees":[301],
                   "edges":[{"target":"end"},{"target":"end","trigger":"REJECT"}]},
                  {"key":"end","type":"END"}
                ]}""");
        registerDef(261L, "nestedChildFlow", """
                {"processDefId":261,"version":1,"startNodeKey":"start","nodes":[
                  {"key":"start","type":"START","edges":[{"target":"subGrand"}]},
                  {"key":"subGrand","type":"SUBPROCESS","subProcessKeys":["nestedGrandFlow"],
                   "completionCondition":"ALL","onErrorPolicy":"WAIT","edges":[{"target":"end"}]},
                  {"key":"end","type":"END"}
                ]}""");
        registerDef(2601L, "nestedParentFlow", """
                {"processDefId":2601,"version":1,"startNodeKey":"start","nodes":[
                  {"key":"start","type":"START","edges":[{"target":"A"}]},
                  {"key":"A","type":"APPROVAL","strategy":"OR_SIGN","assignees":[101],
                   "edges":[{"target":"subChild"},{"target":"end","trigger":"REJECT"}]},
                  {"key":"subChild","type":"SUBPROCESS","subProcessKeys":["nestedChildFlow"],
                   "completionCondition":"ALL","onErrorPolicy":"WAIT","edges":[{"target":"B"}]},
                  {"key":"B","type":"APPROVAL","strategy":"OR_SIGN","assignees":[401],
                   "edges":[{"target":"end"},{"target":"end","trigger":"REJECT"}]},
                  {"key":"end","type":"END"}
                ]}""");

        long parentId = start(2601L, Map.of()).instanceId();
        long taskA = taskForAssignee(parentId, OP_101);
        act(parentId, taskA, OP_101, ActionType.APPROVE, null, null, null);
        flushAll();

        long childId = relationMapper.findByParentInstance(parentId).getFirst().getChildInstanceId();
        long grandChildId = relationMapper.findByParentInstance(childId).getFirst().getChildInstanceId();
        long taskG1 = taskForAssignee(grandChildId, OP_301);

        // 篡改父节点 A 的任务状态，使 child/grandChild 级联取消并标 RECALLED 后在父阶段失败触发逆向补偿
        ActionRecallRecord parentRec = recallRecordStore.findLatestActiveByTaskId(taskA).orElseThrow();
        NodeState tamperedParent = submitter.loadNodeStateForRecall(parentId, parentRec.nodeId(), "A");
        tamperedParent.setStatus(taskA, TaskStatus.REJECTED);
        nodeStateContainerManager.publish(tamperedParent, 1999L);

        assertThrows(RecallNotAllowedException.class, () -> recall(taskA, OP_101, "触发三层嵌套逆向补偿"));
        flushAll();

        assertEquals("RUNNING", queryService.queryStatus(childId).orElseThrow().status());
        assertEquals("RUNNING", queryService.queryStatus(grandChildId).orElseThrow().status());
        assertTrue(isTaskInFeed(taskG1));
        assertEquals("CREATED", relationMapper.findByChildInstance(grandChildId).getStatus(),
                "孙流程关系必须由 RECALLED 经 COMPENSATED_CREATED 恢复为 CREATED，否则完成回调会被 SubProcessCoordinator 忽略");

        // 还原父状态，随后正常完成孙流程 G1 -> 唤醒子流程完结 -> 唤醒父流程到达 B，证明嵌套等待链彻底自愈
        tamperedParent.setStatus(taskA, TaskStatus.APPROVED);
        nodeStateContainerManager.publish(tamperedParent, 2000L);
        act(grandChildId, taskG1, OP_301, ActionType.APPROVE, null, null, null);
        flushAll();
        dispatchCompletionEventsForChild(grandChildId);
        flushAll();
        assertEquals("COMPLETED", queryService.queryStatus(childId).orElseThrow().status());
        dispatchCompletionEventsForChild(childId);
        flushAll();
        assertEquals(List.of("B"), currentNodeKeys(parentId));
    }

    @Test
    /** 方法说明：F-R2-02/F-R2-03/F-R2-05 专项验证：纯内存补偿发布不调 DB、分片索引过期清理与时间预算、PendingChangeStore 叠加抑制重启窗口旧完成事件。 */
    void recallStoreMemoryOnlyReactivationIndexedPurgeAndPendingOverlaySuppression() {
        AtomicInteger recalledBatchCalls = new AtomicInteger();
        AtomicInteger activeBatchCalls = new AtomicInteger();
        AtomicInteger otherMapperCalls = new AtomicInteger();
        ActionRecallRecordMapper spyMapper = (ActionRecallRecordMapper) Proxy.newProxyInstance(
                ActionRecallRecordMapper.class.getClassLoader(),
                new Class<?>[]{ActionRecallRecordMapper.class},
                (proxy, method, args) -> {
                    switch (method.getName()) {
                        case "deleteExpiredRecalledBatch" -> {
                            int round = recalledBatchCalls.incrementAndGet();
                            int batchSize = (int) args[1];
                            return round == 1 ? batchSize : 12;
                        }
                        case "deleteExpiredTerminalActiveBatch" -> {
                            activeBatchCalls.incrementAndGet();
                            return 8;
                        }
                        default -> {
                            otherMapperCalls.incrementAndGet();
                            return null;
                        }
                    }
                });

        PendingChangeStore localPending = new PendingChangeStore();
        RecallRecordStore localStore = new RecallRecordStore(localPending, spyMapper, objectMapper);

        // 1) F-R2-02: restoreRecalledInMemory 纯内存发布，绝不私下直连 DB Mapper
        ActionRecallRecord sample = new ActionRecallRecord(
                8801L, 8800L, 8802L, 8803L, "sub", 8804L, "SUB_PROCESS_RESUME", OP_0,
                "sub", "ACTIVE", "B", "ACTIVE", true, false, "RUNNING",
                List.of(), List.of(), List.of(), List.of(), List.of(), false, "ACTIVE", 50L, LocalDateTime.now());
        localStore.markRecalledInMemory(List.of(8801L));
        localStore.restoreRecalledInMemory(sample);
        assertEquals(0, otherMapperCalls.get(), "restoreRecalledInMemory 不应发起任何同步 DB 更新");
        assertTrue(localStore.findLatestActiveSubProcessResume(8800L, 8802L).isPresent());

        // 2) F-R2-03: purgeExpiredRecords 分别走 RECALLED 索引清理与终态保护 ACTIVE 清理，遵守 batchSize/maxBatches/timeBudget
        int purged = localStore.purgeExpiredRecords(Duration.ofDays(7), Duration.ofDays(30), 100, 10, Duration.ofSeconds(5));
        assertEquals(120, purged);
        assertEquals(2, recalledBatchCalls.get());
        assertEquals(1, activeBatchCalls.get());

        // 3) F-R2-05: WriteBuffer 尚未刷入撤回 ChangeSet 时，PendingChangeStore 必须拦住早于撤回点的完成回调而不误伤新周期
        long childId = 9910L;
        RecallRecordStore coldStore = new RecallRecordStore(localPending);
        ChangeSet recallCs = new ChangeSet();
        recallCs.setInstanceId(childId);
        recallCs.setLsn(60L);
        recallCs.addRecalledRecordId(901L);
        recallCs.setInstanceStatusChange(new InstanceStatusChange("COMPLETED", "RUNNING"));
        localPending.update(childId, recallCs);

        assertTrue(coldStore.isCompletionLsnRecalled(childId, 50L), "未刷盘撤回 ChangeSet 之前完成的事件必须被抑制");
        assertFalse(coldStore.isCompletionLsnRecalled(childId, 70L), "撤回之后新产生的完成事件不得被抑制");

        // 新周期重新完成（不带 reactivatedRecordIds）入 PendingChangeStore 后，旧周期 50L 仍必须被抑制
        ChangeSet newCompleteCs = new ChangeSet();
        newCompleteCs.setInstanceId(childId);
        newCompleteCs.setLsn(70L);
        newCompleteCs.setInstanceStatusChange(new InstanceStatusChange("RUNNING", "COMPLETED"));
        localPending.update(childId, newCompleteCs);
        assertTrue(coldStore.isCompletionLsnRecalled(childId, 50L));
        assertFalse(coldStore.isCompletionLsnRecalled(childId, 70L));
    }

    @Test
    /** 方法说明：F-04/F-06/F-10/F-03 综合验证：0 值操作人撤回拒绝、台账过期清理、跨重启完成抑制与异步 businessKey 冲突幻影缓存补偿。 */
    void operatorZeroRejectionAndRetentionPurgeAndBusinessKeyConflictCompensation() {
        long defId = 260L;
        registerDef(defId, "sec-flow", """
                {"processDefId":260,"version":1,"startNodeKey":"start","nodes":[
                  {"key":"start","type":"START","edges":[{"target":"ap1"}]},
                  {"key":"ap1","type":"APPROVAL","strategy":"COUNTERSIGN","assignees":[101,102],
                   "edges":[{"target":"end"},{"target":"end","trigger":"REJECT"}]},
                  {"key":"end","type":"END"}
                ]}""");

        long instId = start(defId, Map.of()).instanceId();
        long t1 = taskForAssignee(instId, OP_101);
        long t2 = taskForAssignee(instId, OP_102);

        // 1) F-04: 正常记录 operatorId=101 的动作，调用方以 operatorId=0 或 null 尝试撤回必须拒绝
        act(instId, t1, OP_101, ActionType.APPROVE, null, null, null);
        assertThrows(RecallNotAllowedException.class, () -> recall(t1, 0L, "匿名0撤回必须被拒"));
        assertThrows(RecallNotAllowedException.class, () -> recallService.recall(t1, "recall-null-op", null, "空操作人必须被拒"));

        // 若历史/匿名动作记录的 operatorId=0，即便传入 operatorId=101 也禁止撤回
        act(instId, t2, OP_0, ActionType.APPROVE, null, null, null);
        assertThrows(RecallNotAllowedException.class, () -> recall(t2, OP_102, "operatorId=0的记录禁止撤回"));

        // 2) F-10: 跨重启/缓存清空后的陈旧完成事件抑制（通过 RecallRecordStore.isCompletionLsnRecalled）
        recallRecordStore.recordCommitted(new ActionRecallRecord(
                99001L, 88001L, 77001L, 66001L, "C1", 55001L, "APPROVE", OP_101,
                "C1", "ACTIVE", "end", "COMPLETED", true, true, "COMPLETED",
                List.of(), List.of(), List.of(), List.of(), List.of(), false, "RECALLED", 50L, LocalDateTime.now()));
        assertTrue(recallRecordStore.isCompletionLsnRecalled(88001L, 50L));
        assertTrue(recallRecordStore.isCompletionLsnRecalled(88001L, 49L));
        assertFalse(recallRecordStore.isCompletionLsnRecalled(88001L, 51L));

        // 3) F-03 & F-R2-04: 异步刷盘阶段检测到跨实例 businessKey 冲突时，清理失败方幻影实例全部任务/路由/Token/待办并设置墓碑隔离后续操作与刷盘
        WorkflowInstanceView winnerView = new WorkflowInstanceView(
                7001L, defId, 1, 7002L, "RUNNING", OP_0, Map.of(), LocalDateTime.now(), null, null, null, 0, "bk-conflict-1");
        instanceRepository.saveInstance(winnerView);
        long phantomId = 7999L;
        long phantomTaskId = 7998L;
        long followUpPhantomTaskId = 7995L;
        long phantomTokenId = 7997L;
        ExecutionToken phantomToken = ExecutionToken.root(phantomTokenId, "ap1", defId, 1);
        tokenCache.put(phantomToken);
        tokenCache.put(phantomId, phantomToken);
        nodeStateContainerManager.publishStatus(phantomId, "RUNNING");
        routeIndex.putActiveNode(phantomId, 7996L);
        routeIndex.putTaskRoute(phantomTaskId, new RouteInfo(phantomId, 7996L, phantomTokenId));
        routeIndex.putTaskRoute(followUpPhantomTaskId, new RouteInfo(phantomId, 7994L, phantomTokenId));
        pendingTaskFeed.register(phantomTaskId, phantomId, OP_101);
        pendingTaskFeed.register(followUpPhantomTaskId, phantomId, OP_102);
        ChangeSet phantomCs = new ChangeSet();
        phantomCs.setInstanceId(phantomId);
        phantomCs.addTokenSnapshot(phantomToken);
        phantomCs.getNewTasks().add(new com.workflow.changeset.NewTask(phantomTaskId, 7996L, OP_101));

        instanceService.compensateBusinessKeyConflict(
                phantomCs,
                new com.workflow.writebuffer.MyBatisStorageSink.BusinessKeyConflictException(
                        "bk-conflict-1", 7001L, phantomId, "conflict"));

        assertTrue(tokenCache.get(phantomTokenId).isEmpty(), "幻影实例 Token 必须从 L1 缓存移除");
        assertTrue(tokenCache.get(phantomId).isEmpty(), "幻影实例主键必须从 L1 缓存移除");
        assertTrue(nodeStateContainerManager.status(phantomId).isEmpty(), "幻影实例 NodeState 容器必须驱逐");
        assertFalse(isTaskInFeed(phantomTaskId), "幻影实例初始待办任务必须从待办流摘除");
        assertFalse(isTaskInFeed(followUpPhantomTaskId), "幻影实例后续派生的全部待办任务也必须从待办流摘除");
        assertTrue(routeIndex.getTaskRoute(phantomTaskId).isEmpty(), "初始任务路由必须删除");
        assertTrue(routeIndex.getTaskRoute(followUpPhantomTaskId).isEmpty(), "后续任务路由必须一并清除");
        assertTrue(routeIndex.getActiveNodes(phantomId).isEmpty(), "实例活动节点路由必须清空");
        assertTrue(writeBuffer.isTombstoned(phantomId), "冲突幻影实例必须写入 WriteBuffer 墓碑拦截后续变更");

        Command rogueCmd = new Command();
        rogueCmd.setCommandId("cmd-rogue-" + idSeq.incrementAndGet());
        rogueCmd.setInstanceId(phantomId);
        rogueCmd.setAction(ActionType.WITHDRAW);
        rogueCmd.setOperatorId(OP_0);
        // 路由已清理 -> DefaultCommandResolver 直接拦截；显式携带 nodeId 进入 submitter 后由 WriteBuffer 墓碑拦截抛出 WorkflowInstanceNotFoundException
        assertThrows(IllegalStateException.class, () -> commandResolver.resolve(rogueCmd));
        rogueCmd.setNodeId(7996L);
        assertThrows(WorkflowInstanceNotFoundException.class, () -> commandResolver.resolve(rogueCmd),
                "已墓碑隔离的幻影实例不得再接收新命令");
    }

    // ==================== 8. 会签/比例签整节点撤回策略 & 未收敛 Join 撤回 ====================

    @Test
    /** 方法说明：会签 ALL_NODE_TASKS 撤回在跨节点时重置全部审批人，同节点未流转时仅撤回本人。 */
    void countersignRecallAllNodeTasksResetsAllApproversOnCrossNodeButOnlySelfOnSameNode() throws Exception {
        long defId = 310L;
        registerDef(defId, "cs-all-recall", """
                {"processDefId":310,"version":1,"startNodeKey":"start","nodes":[
                  {"key":"start","type":"START","edges":[{"target":"ap1"}]},
                  {"key":"ap1","type":"APPROVAL","strategy":"COUNTERSIGN","recallStrategy":"ALL_NODE_TASKS",
                   "assignees":[101,102,201],"edges":[{"target":"ap2"},{"target":"end","trigger":"REJECT"}]},
                  {"key":"ap2","type":"APPROVAL","strategy":"OR_SIGN","assignees":[301],
                   "edges":[{"target":"end"}]},
                  {"key":"end","type":"END"}
                ]}""");

        long instId = start(defId, Map.of()).instanceId();
        long t1 = taskForAssignee(instId, OP_101);
        long t2 = taskForAssignee(instId, OP_102);
        long t3 = taskForAssignee(instId, OP_201);

        // 同节点未流转时：U1 审批再撤回，仍只撤回本人
        act(instId, t1, OP_101, ActionType.APPROVE, null, null, Map.of("step", 1));
        assertTrue(recall(t1, OP_101, "同节点自撤").recalled());
        assertEquals(List.of("ap1"), currentNodeKeys(instId));
        assertTrue(isTaskInFeed(t1));
        assertTrue(isTaskInFeed(t2));
        assertTrue(isTaskInFeed(t3));
        assertFalse(queryService.queryVariables(instId).containsKey("step"));

        // U1、U2 先后审批，节点仍在 ap1；U2 撤回时也仅撤回 U2，U1 保持已通过
        act(instId, t1, OP_101, ActionType.APPROVE, null, null, Map.of("s1", 10));
        act(instId, t2, OP_102, ActionType.APPROVE, null, null, Map.of("s2", 20));
        assertTrue(recall(t2, OP_102, "节点未流转前撤自己").recalled());
        assertFalse(isTaskInFeed(t1));
        assertTrue(isTaskInFeed(t2));
        assertEquals(10, queryService.queryVariables(instId).get("s1"));
        assertFalse(queryService.queryVariables(instId).containsKey("s2"));

        // U2、U3 通过并推进到 ap2 后，最后审批人 U3 触发跨节点撤回（ALL_NODE_TASKS）-> ap1 三人全部重审
        act(instId, t2, OP_102, ActionType.APPROVE, null, null, Map.of("s2", 21));
        act(instId, t3, OP_201, ActionType.APPROVE, null, null, Map.of("s1", 30));
        assertEquals(List.of("ap2"), currentNodeKeys(instId));
        long tAp2 = taskForAssignee(instId, OP_301);

        RecallResult crossRecalled = recall(t3, OP_201, "整节点全部任务撤回");
        assertTrue(crossRecalled.recalled());
        assertEquals("ap1", crossRecalled.restoredNodeKey());
        assertEquals(List.of("ap1"), currentNodeKeys(instId));
        assertFalse(isTaskInFeed(tAp2));
        assertTrue(isTaskInFeed(t1));
        assertTrue(isTaskInFeed(t2));
        assertTrue(isTaskInFeed(t3));
        assertTrue(recallRecordStore.findLatestActiveByTaskId(t1).isEmpty());
        assertTrue(recallRecordStore.findLatestActiveByTaskId(t2).isEmpty());
        assertTrue(recallRecordStore.findLatestActiveByTaskId(t3).isEmpty());
        assertFalse(queryService.queryVariables(instId).containsKey("s1"));
        assertFalse(queryService.queryVariables(instId).containsKey("s2"));

        // 重审：仅 U3 通过不能推进，必须三人都重审通过才推进到 ap2 并完成实例
        act(instId, t3, OP_201, ActionType.APPROVE, null, null, null);
        assertEquals(List.of("ap1"), currentNodeKeys(instId));
        act(instId, t1, OP_101, ActionType.APPROVE, null, null, null);
        assertEquals(List.of("ap1"), currentNodeKeys(instId));
        act(instId, t2, OP_102, ActionType.APPROVE, null, null, null);
        assertEquals(List.of("ap2"), currentNodeKeys(instId));
        long tAp2Retry = taskForAssignee(instId, OP_301);
        act(instId, tAp2Retry, OP_301, ActionType.APPROVE, null, null, null);
        assertEquals("COMPLETED", queryService.queryStatus(instId).orElseThrow().status());
    }

    @Test
    /** 方法说明：比例签 ALL_NODE_TASKS 撤回重置所有已通过及自动作废任务，对比默认策略仅撤本人。 */
    void percentageRecallAllNodeTasksResetsEarlierApprovedAndAutoVoidedTasks() throws Exception {
        long defAll = 321L;
        registerDef(defAll, "pct-all-recall", """
                {"processDefId":321,"version":1,"startNodeKey":"start","nodes":[
                  {"key":"start","type":"START","edges":[{"target":"ap1"}]},
                  {"key":"ap1","type":"APPROVAL","strategy":"PERCENTAGE","percentageThreshold":0.6,
                   "recallStrategy":"ALL_NODE_TASKS","assignees":[101,102,201],"edges":[{"target":"ap2"}]},
                  {"key":"ap2","type":"APPROVAL","strategy":"OR_SIGN","assignees":[301],"edges":[{"target":"end"}]},
                  {"key":"end","type":"END"}
                ]}""");

        long instAll = start(defAll, Map.of()).instanceId();
        long a1 = taskForAssignee(instAll, OP_101);
        long a2 = taskForAssignee(instAll, OP_102);
        long a3 = taskForAssignee(instAll, OP_201);
        act(instAll, a1, OP_101, ActionType.APPROVE, null, null, Map.of("score", 1));
        act(instAll, a2, OP_102, ActionType.APPROVE, null, null, Map.of("score", 2));
        assertEquals(List.of("ap2"), currentNodeKeys(instAll));

        assertTrue(recall(a2, OP_102, "比例签整节点撤回").recalled());
        assertEquals(List.of("ap1"), currentNodeKeys(instAll));
        assertTrue(isTaskInFeed(a1));
        assertTrue(isTaskInFeed(a2));
        assertTrue(isTaskInFeed(a3));
        assertFalse(queryService.queryVariables(instAll).containsKey("score"));

        // 对比默认 SELF_ONLY：U1 保持已通过，仅恢复 U2 和被自动作废的 U3
        long defSelf = 322L;
        registerDef(defSelf, "pct-self-recall", """
                {"processDefId":322,"version":1,"startNodeKey":"start","nodes":[
                  {"key":"start","type":"START","edges":[{"target":"ap1"}]},
                  {"key":"ap1","type":"APPROVAL","strategy":"PERCENTAGE","percentageThreshold":0.6,
                   "assignees":[101,102,201],"edges":[{"target":"ap2"}]},
                  {"key":"ap2","type":"APPROVAL","strategy":"OR_SIGN","assignees":[301],"edges":[{"target":"end"}]},
                  {"key":"end","type":"END"}
                ]}""");

        long instSelf = start(defSelf, Map.of()).instanceId();
        long s1 = taskForAssignee(instSelf, OP_101);
        long s2 = taskForAssignee(instSelf, OP_102);
        long s3 = taskForAssignee(instSelf, OP_201);
        act(instSelf, s1, OP_101, ActionType.APPROVE, null, null, null);
        act(instSelf, s2, OP_102, ActionType.APPROVE, null, null, null);
        assertEquals(List.of("ap2"), currentNodeKeys(instSelf));

        assertTrue(recall(s2, OP_102, "默认仅撤自己").recalled());
        assertEquals(List.of("ap1"), currentNodeKeys(instSelf));
        assertFalse(isTaskInFeed(s1));
        assertTrue(isTaskInFeed(s2));
        assertTrue(isTaskInFeed(s3));
        flushAll();
        assertEquals(TaskStatus.APPROVED.code, taskMapper.selectById(s1).getStatus());
    }

    @Test
    /** 方法说明：会签整节点撤回仅恢复有效待办，不得复活已转办任务或已撤回的加签任务。 */
    void countersignAllNodeTasksDoesNotResurrectTransferredOrRecalledAddSignTasks() throws Exception {
        long defId = 325L;
        registerDef(defId, "cs-no-resurrect", """
                {"processDefId":325,"version":1,"startNodeKey":"start","nodes":[
                  {"key":"start","type":"START","edges":[{"target":"ap1"}]},
                  {"key":"ap1","type":"APPROVAL","strategy":"COUNTERSIGN","recallStrategy":"ALL_NODE_TASKS",
                   "assignees":[101,102],"edges":[{"target":"ap2"}]},
                  {"key":"ap2","type":"APPROVAL","strategy":"OR_SIGN","assignees":[301],"edges":[{"target":"end"}]},
                  {"key":"end","type":"END"}
                ]}""");

        long instId = start(defId, Map.of()).instanceId();
        long t1 = taskForAssignee(instId, OP_101);
        long t2 = taskForAssignee(instId, OP_102);

        // 先后加签再撤回加签 -> 产生一条历史 VOIDED 加签任务 tAdd
        act(instId, t1, OP_101, ActionType.ADD_SIGN, OP_401, null, null);
        long tAdd = taskForAssignee(instId, OP_401);
        assertTrue(recall(t1, OP_101, "撤回加签").recalled());
        assertFalse(isTaskInFeed(tAdd));

        // t1 转办给 OP_201 -> 原 t1 变为 TRANSFERRED，新任务 tTransferred 为 PENDING
        act(instId, t1, OP_101, ActionType.TRANSFER, OP_201, null, null);
        long tTransferred = taskForAssignee(instId, OP_201);
        assertFalse(isTaskInFeed(t1));

        // OP_201 与 OP_102 依次通过推进到 ap2
        act(instId, tTransferred, OP_201, ActionType.APPROVE, null, null, null);
        act(instId, t2, OP_102, ActionType.APPROVE, null, null, null);
        assertEquals(List.of("ap2"), currentNodeKeys(instId));

        // OP_102 跨节点 ALL_NODE_TASKS 撤回：仅恢复 tTransferred 与 t2，绝不复活已转办 t1 与已作废 tAdd
        assertTrue(recall(t2, OP_102, "跨节点整节点撤回").recalled());
        assertEquals(List.of("ap1"), currentNodeKeys(instId));
        assertTrue(isTaskInFeed(t2));
        assertTrue(isTaskInFeed(tTransferred));
        assertFalse(isTaskInFeed(t1));
        assertFalse(isTaskInFeed(tAdd));
        flushAll();
        assertEquals(TaskStatus.TRANSFERRED.code, taskMapper.selectById(t1).getStatus());
        assertEquals(TaskStatus.VOIDED.code, taskMapper.selectById(tAdd).getStatus());
    }

    @Test
    /** 方法说明：未收敛的汇聚分支到达可撤回并移除半汇聚记录，重新审批后汇聚才正确放行。 */
    void unconvergedJoinGatewayArrivalCanBeRecalledAndLaterConvergesCorrectly() throws Exception {
        long defId = 330L;
        registerDef(defId, "join-recall-flow", """
                {"processDefId":330,"version":1,"startNodeKey":"start","nodes":[
                  {"key":"start","type":"START","edges":[{"target":"fork"}]},
                  {"key":"fork","type":"PARALLEL_GATEWAY","edges":[{"target":"b1"},{"target":"b2"}]},
                  {"key":"b1","type":"APPROVAL","strategy":"OR_SIGN","assignees":[201],"edges":[{"target":"join"}]},
                  {"key":"b2","type":"APPROVAL","strategy":"OR_SIGN","assignees":[301],"edges":[{"target":"join"}]},
                  {"key":"join","type":"JOIN_GATEWAY","edges":[{"target":"end"}]},
                  {"key":"end","type":"END"}
                ]}""");

        long instId = start(defId, Map.of()).instanceId();
        long tb1 = taskForAssignee(instId, OP_201);
        long tb2 = taskForAssignee(instId, OP_301);

        // b1 先审批通过 -> 停在 join_gateway 等待 b2（尚未收敛）
        act(instId, tb1, OP_201, ActionType.APPROVE, null, null, null);
        assertEquals("RUNNING", queryService.queryStatus(instId).orElseThrow().status());

        // 此时允许 b1 撤回，并移除本次写入的半汇聚到达记录
        RecallResult recalled = recall(tb1, OP_201, "汇前撤回");
        assertTrue(recalled.recalled());
        assertEquals("b1", recalled.restoredNodeKey());
        assertTrue(isTaskInFeed(tb1));
        flushAll();
        assertTrue(sink.changeSets.stream().anyMatch(cs -> cs.getInstanceId().equals(instId)
                && !cs.getJoinArrivalRemovals().isEmpty()));

        // b2 再审批通过 -> 因为 b1 的 join_arrival 已被撤销，join 绝不能误放行，仍等待 b1
        act(instId, tb2, OP_301, ActionType.APPROVE, null, null, null);
        assertEquals("RUNNING", queryService.queryStatus(instId).orElseThrow().status());
        assertTrue(isTaskInFeed(tb1));

        // b1 重新通过 -> 两条分支都到达，join 收敛放行至 COMPLETED；已放行后两分支均不可再撤回
        act(instId, tb1, OP_201, ActionType.APPROVE, null, null, null);
        assertEquals("COMPLETED", queryService.queryStatus(instId).orElseThrow().status());
        assertThrows(RecallNotAllowedException.class, () -> recall(tb1, OP_201, "汇聚已放行禁止撤回"));
        assertThrows(RecallNotAllowedException.class, () -> recall(tb2, OP_301, "汇聚已放行禁止撤回"));
    }

    @Test
    /** 方法说明：子流程恢复父流程未收敛的汇聚分支后，子流程撤回可使父流程回退到子流程等待态并移除半汇聚记录。 */
    void subProcessResumeIntoUnconvergedJoinCanBeRecalledFromChild() throws Exception {
        long childDefId = 341L;
        long parentDefId = 340L;
        registerDef(childDefId, "subJoinChild", """
                {"processDefId":341,"version":1,"startNodeKey":"start","nodes":[
                  {"key":"start","type":"START","edges":[{"target":"C1"}]},
                  {"key":"C1","type":"APPROVAL","strategy":"OR_SIGN","assignees":[201],"edges":[{"target":"end"}]},
                  {"key":"end","type":"END"}
                ]}""");
        registerDef(parentDefId, "parentForkJoinSub", """
                {"processDefId":340,"version":1,"startNodeKey":"start","nodes":[
                  {"key":"start","type":"START","edges":[{"target":"fork"}]},
                  {"key":"fork","type":"PARALLEL_GATEWAY","edges":[{"target":"sub"},{"target":"b2"}]},
                  {"key":"sub","type":"SUBPROCESS","subProcessKeys":["subJoinChild"],
                   "completionCondition":"ALL","onErrorPolicy":"WAIT","edges":[{"target":"join"}]},
                  {"key":"b2","type":"APPROVAL","strategy":"OR_SIGN","assignees":[301],"edges":[{"target":"join"}]},
                  {"key":"join","type":"JOIN_GATEWAY","edges":[{"target":"end"}]},
                  {"key":"end","type":"END"}
                ]}""");

        long parentId = start(parentDefId, Map.of()).instanceId();
        flushAll();
        long childId = relationMapper.findByParentInstance(parentId).getFirst().getChildInstanceId();
        long taskC1 = taskForAssignee(childId, OP_201);
        long tb2 = taskForAssignee(parentId, OP_301);

        // 子流程审批完成并回调父流程 -> 父分支 1 进入 join 等待 b2（尚未收敛）
        act(childId, taskC1, OP_201, ActionType.APPROVE, null, null, null);
        assertEquals("COMPLETED", queryService.queryStatus(childId).orElseThrow().status());
        flushAll();
        dispatchCompletionEventsForChild(childId);
        flushAll();
        assertEquals("RUNNING", queryService.queryStatus(parentId).orElseThrow().status());

        // 子流程最后审批人 C1 撤回复活 -> 父流程从 join_gateway 回退到 sub 等待态并撤掉半汇聚记录
        RecallResult revived = recall(taskC1, OP_201, "子流程从汇前等待撤回复活");
        assertTrue(revived.recalled());
        assertTrue(revived.instanceRevived());
        assertEquals("RUNNING", queryService.queryStatus(childId).orElseThrow().status());
        assertTrue(isTaskInFeed(taskC1));
        assertTrue(currentNodeKeys(parentId).contains("sub"));
        flushAll();
        assertEquals("CREATED", relationMapper.findByChildInstance(childId).getStatus());

        // 若 b2 先通过，父流程应仍等待 sub 分支（不提前收敛）
        act(parentId, tb2, OP_301, ActionType.APPROVE, null, null, null);
        assertEquals("RUNNING", queryService.queryStatus(parentId).orElseThrow().status());

        // 子流程 C1 再次完成并回调 -> join 收齐两分支后完成父流程
        act(childId, taskC1, OP_201, ActionType.APPROVE, null, null, null);
        flushAll();
        dispatchCompletionEventsForChild(childId);
        flushAll();
        assertEquals("COMPLETED", queryService.queryStatus(parentId).orElseThrow().status());
    }

    @Test
    /** 方法说明：流程启动写入 START 审计，流转记录接口在撤回场景下仍保持时间顺序。 */
    void startWritesStartAuditEntryAndRecordsEndpointPreservesChronologicalOrderAcrossRecall() {
        long defId = 350L;
        registerDef(defId, "audit-start-and-order", """
                {"processDefId":350,"version":1,"startNodeKey":"start","nodes":[
                  {"key":"start","type":"START","edges":[{"target":"ap1"}]},
                  {"key":"ap1","type":"APPROVAL","strategy":"OR_SIGN","assignees":[101],
                   "edges":[{"target":"ap2"}]},
                  {"key":"ap2","type":"APPROVAL","strategy":"OR_SIGN","assignees":[201],
                   "edges":[{"target":"end"}]},
                  {"key":"end","type":"END"}
                ]}""");

        long instId = start(defId, Map.of()).instanceId();
        long t1 = taskForAssignee(instId, OP_101);
        act(instId, t1, OP_101, ActionType.APPROVE, null, null, null);
        assertTrue(recall(t1, OP_101, "测试时序").recalled());
        act(instId, t1, OP_101, ActionType.APPROVE, null, null, null);
        flushAll();

        assertTrue(sink.changeSets.stream()
                .filter(cs -> cs.getInstanceId().equals(instId))
                .flatMap(cs -> cs.getAuditEntries().stream())
                .anyMatch(a -> "START".equals(a.action())));

        List<String> types = instanceService.records(instId).stream()
                .map(com.workflow.instance.WorkflowRecordView::transitionType)
                .toList();
        assertEquals(List.of("START", "NODE_TRANSITION", "NODE_TRANSITION", "RECALL", "NODE_TRANSITION"), types);
    }

    @Test
    /** 方法说明：重启后重入曾被作废的节点再退回、撤回，不得出现节点版本冲突。 */
    void reenterVoidedNodeAfterRestartThenRejectToNodeAndRecallSucceedsWithoutVersionConflict() {
        long defId = 360L;
        registerDef(defId, "restart-reenter-reject-recall", """
                {"processDefId":360,"version":1,"startNodeKey":"start","nodes":[
                  {"key":"start","type":"START","edges":[{"target":"ap1"}]},
                  {"key":"ap1","type":"APPROVAL","strategy":"COUNTERSIGN","assignees":[101,102],
                   "edges":[{"target":"ap2"}]},
                  {"key":"ap2","type":"APPROVAL","strategy":"PERCENTAGE","percentageThreshold":0.4,
                   "assignees":[101,102,201,301,401],"edges":[{"target":"end"}]},
                  {"key":"end","type":"END"}
                ]}""");

        long instId = start(defId, Map.of()).instanceId();
        long ap1u1 = taskForAssignee(instId, OP_101);
        long ap1u2 = taskForAssignee(instId, OP_102);

        // 第一轮：ap1 两人通过进入 ap2 -> ap1 撤回使得 ap2 在持久层留下 VOIDED(version=1)
        act(instId, ap1u1, OP_101, ActionType.APPROVE, null, null, null);
        act(instId, ap1u2, OP_102, ActionType.APPROVE, null, null, null);
        assertEquals(List.of("ap2"), currentNodeKeys(instId));
        assertTrue(recall(ap1u2, OP_102, "首轮撤回使ap2留存version=1").recalled());
        flushAll();

        // 模拟应用重启：清空 Holder 与 L1 Token 缓存（DB 中 ap2 已是 status=4, version=1）
        nodeStateContainerManager.evict(instId);
        tokenRepository.findByInstanceId(instId).forEach(st -> tokenCache.remove(st.token().tokenId()));

        // 第二轮：ap1u2 再次审批通过，重入 ap2；此时绝不可被 version=0 占位毒化，且随后退回与撤回都能精确落库
        act(instId, ap1u2, OP_102, ActionType.APPROVE, null, null, null);
        flushAll();
        assertEquals(List.of("ap2"), currentNodeKeys(instId));

        long ap2u1 = taskForAssignee(instId, OP_101);
        act(instId, ap2u1, OP_101, ActionType.REJECT_TO_NODE, null, "ap1", null);
        flushAll();
        assertEquals(List.of("ap1"), currentNodeKeys(instId));
        assertEquals(TaskStatus.REJECTED.code, taskMapper.selectById(ap2u1).getStatus());

        // 对已退回的任务执行 RECALL：必须成功把 Token 拉回 ap2 并重开 5 个待办任务，然后正常完结
        RecallResult recalled = recall(ap2u1, OP_101, "撤回退回动作");
        assertTrue(recalled.recalled());
        assertEquals("ap2", recalled.restoredNodeKey());
        flushAll();
        assertEquals(List.of("ap2"), currentNodeKeys(instId));
        assertEquals(5, pendingTaskIdsForInstance(instId).size());

        long ap2u2 = taskForAssignee(instId, OP_102);
        act(instId, ap2u1, OP_101, ActionType.APPROVE, null, null, null);
        act(instId, ap2u2, OP_102, ActionType.APPROVE, null, null, null);
        flushAll();
        assertEquals("COMPLETED", queryService.queryStatus(instId).orElseThrow().status());
    }

    @Test
    /** 方法说明：超时任务执行自动通过/自动驳回并忽略上一周期过期定时器，重复触发保持幂等。 */
    void timeoutAutoApproveAndAutoRejectAdvanceWorkflowAndIgnoreStaleCycleTimer() {
        long defId = 370L;
        registerDef(defId, "timeout-e2e-flow", """
                {"processDefId":370,"version":1,"startNodeKey":"start","nodes":[
                  {"key":"start","type":"START","edges":[{"target":"ap1"}]},
                  {"key":"ap1","type":"APPROVAL","strategy":"OR_SIGN","assignees":[101],
                   "edges":[{"target":"ap2"}]},
                  {"key":"ap2","type":"APPROVAL","strategy":"PERCENTAGE","percentageThreshold":0.4,
                   "assignees":[101,102,201,301,401],
                   "timeout":{"afterSeconds":3600,"action":"AUTO_APPROVE","notify":true},
                   "edges":[{"target":"ap3"}]},
                  {"key":"ap3","type":"APPROVAL","strategy":"COUNTERSIGN","assignees":[201,301],
                   "timeout":{"afterSeconds":3600,"action":"AUTO_REJECT","notify":false},
                   "edges":[{"target":"end"},{"target":"end","trigger":"REJECT"}]},
                  {"key":"end","type":"END"}
                ]}""");

        com.workflow.job.handler.TimeoutJobHandler timeoutHandler =
                new com.workflow.job.handler.TimeoutJobHandler(commandResolver, objectMapper);

        long instId = start(defId, Map.of()).instanceId();
        long ap1Task = taskForAssignee(instId, OP_101);
        act(instId, ap1Task, OP_101, ActionType.APPROVE, null, null, null);
        flushAll();
        assertEquals(List.of("ap2"), currentNodeKeys(instId));

        // 记下第一轮 ap2 生成的 TIMEOUT 调度载荷（随后先撤回再重入 ap2，制造上一周期过期定时器）
        var round1Job = latestTimeoutJob(instId);
        assertTrue(recall(ap1Task, OP_101, "测试过期定时器隔离").recalled());
        flushAll();

        // 重新审批通过进入第二轮 ap2
        act(instId, ap1Task, OP_101, ActionType.APPROVE, null, null, null);
        flushAll();
        assertEquals(List.of("ap2"), currentNodeKeys(instId));
        var round2Job = latestTimeoutJob(instId);

        // 先误触发第一轮过期定时器：必须被静默忽略，第二轮 5 个任务纹丝不动，且不写空 AUDIT
        assertTrue(timeoutHandler.execute(round1Job).isSuccess());
        assertEquals(List.of("ap2"), currentNodeKeys(instId));
        assertEquals(5, pendingTaskIdsForInstance(instId).size());

        // 触发当前周期 ap2 的 AUTO_APPROVE 超时：应全部自动通过并流转到 ap3
        assertTrue(timeoutHandler.execute(round2Job).isSuccess());
        flushAll();
        assertEquals(List.of("ap3"), currentNodeKeys(instId));
        assertTrue(sink.changeSets.stream()
                .filter(cs -> cs.getInstanceId().equals(instId))
                .flatMap(cs -> cs.getAuditEntries().stream())
                .anyMatch(a -> "TIMEOUT_TRIGGER".equals(a.action())
                        && a.opinion() != null && a.opinion().contains("超时自动通过")));

        // 重复触发已流转的 round2Job：必须幂等成功返回，不报错
        assertTrue(timeoutHandler.execute(round2Job).isSuccess());

        // 触发 ap3 的 AUTO_REJECT 超时：应自动驳回并沿 REJECT 线走完到 REJECTED/COMPLETED 终态
        var ap3Job = latestTimeoutJob(instId);
        assertTrue(timeoutHandler.execute(ap3Job).isSuccess());
        flushAll();
        assertEquals("COMPLETED", queryService.queryStatus(instId).orElseThrow().status());
        assertTrue(sink.changeSets.stream()
                .filter(cs -> cs.getInstanceId().equals(instId))
                .flatMap(cs -> cs.getAuditEntries().stream())
                .anyMatch(a -> "TIMEOUT_TRIGGER".equals(a.action())
                        && a.opinion() != null && a.opinion().contains("超时自动驳回")));
    }

    @Test
    /** 方法说明：W-02 回归——进程重启后内存 completedJoins 为空时，已放行 Join 分支仍 fail-closed 禁止撤回，未收敛 Join 恢复后仍可撤回。 */
    void joinRecallFailsClosedAfterRestartWhenJoinAlreadyCompleted() {
        long defId = 360L;
        registerDef(defId, "join-restart-recall", """
                {"processDefId":360,"version":1,"startNodeKey":"start","nodes":[
                  {"key":"start","type":"START","edges":[{"target":"fork"}]},
                  {"key":"fork","type":"PARALLEL_GATEWAY","edges":[{"target":"b1"},{"target":"b2"}]},
                  {"key":"b1","type":"APPROVAL","strategy":"OR_SIGN","assignees":[201],"edges":[{"target":"join"}]},
                  {"key":"b2","type":"APPROVAL","strategy":"OR_SIGN","assignees":[301],"edges":[{"target":"join"}]},
                  {"key":"join","type":"JOIN_GATEWAY","edges":[{"target":"end"}]},
                  {"key":"end","type":"END"}
                ]}""");

        // ① 已放行案例：b1 与 b2 均审批后 join 放行完成
        long completedInst = start(defId, Map.of()).instanceId();
        long completedTb1 = taskForAssignee(completedInst, OP_201);
        long completedTb2 = taskForAssignee(completedInst, OP_301);
        act(completedInst, completedTb1, OP_201, ActionType.APPROVE, null, null, null);
        act(completedInst, completedTb2, OP_301, ActionType.APPROVE, null, null, null);
        assertEquals("COMPLETED", queryService.queryStatus(completedInst).orElseThrow().status());

        // ② 未收敛案例：仅 b1 审批到达 join，等待 b2
        long unconvergedInst = start(defId, Map.of()).instanceId();
        long unconvergedTb1 = taskForAssignee(unconvergedInst, OP_201);
        act(unconvergedInst, unconvergedTb1, OP_201, ActionType.APPROVE, null, null, null);
        flushAll();
        long unconvergedB1TokenId = tokenRepository.findByInstanceId(unconvergedInst).stream()
                .map(com.workflow.runtime.token.StoredExecutionToken::token)
                .filter(t -> "join".equals(t.currentNodeKey()))
                .findFirst().orElseThrow().tokenId();

        // 模拟服务重启：全新的 DefaultWorkflowKernel（内存 completedJoins / joinArrivals 均清空）
        DefaultWorkflowKernel restartedKernel = new DefaultWorkflowKernel(
                cmd -> null, null, new DefaultExecutionTokenManager(idSeq::incrementAndGet), null);
        // 恢复链路仅对尚未完成收敛的 unconvergedInst 重建存活的 join_arrival 行；已收敛实例不再有任何 join_arrival
        restartedKernel.seedJoinArrival(unconvergedInst, "join", unconvergedB1TokenId);

        RecallService restartedRecall = new RecallService(
                submitter, recallRecordStore, coordinator, relationMapper,
                taskMapper, restartedKernel, idSeq::incrementAndGet);

        // 重启后已放行的 Join 必须 fail-closed 拒绝撤回（即使 completedJoins 内存已丢）
        assertThrows(RecallNotAllowedException.class,
                () -> restartedRecall.recall(completedTb1, "restart-denied", OP_201, "重启后误撤回"));

        // 重启后未收敛且存活 join_arrival 已恢复的 Join 分支仍可正常撤回
        RecallResult unconvergedRes = restartedRecall.recall(unconvergedTb1, "restart-allowed", OP_201, "重启后正常撤回");
        assertTrue(unconvergedRes.recalled());
        assertEquals("b1", unconvergedRes.restoredNodeKey());
    }

    @Test
    /** 方法说明：内存半汇聚集合被清理或未命中的场景下，撤回校验通过 join_arrival 表与 PendingChangeStore 兜底放行未收敛分支并拒绝已放行分支。 */
    void unconvergedJoinRecallSucceedsViaDurableFallbackWhenMemoryArrivalMissing() {
        long defId = 361L;
        registerDef(defId, "join-durable-fallback", """
                {"processDefId":361,"version":1,"startNodeKey":"start","nodes":[
                  {"key":"start","type":"START","edges":[{"target":"fork"}]},
                  {"key":"fork","type":"PARALLEL_GATEWAY","edges":[{"target":"b1"},{"target":"b2"}]},
                  {"key":"b1","type":"APPROVAL","strategy":"OR_SIGN","assignees":[201],"edges":[{"target":"join"}]},
                  {"key":"b2","type":"APPROVAL","strategy":"OR_SIGN","assignees":[301],"edges":[{"target":"join"}]},
                  {"key":"join","type":"JOIN_GATEWAY","edges":[{"target":"end"}]},
                  {"key":"end","type":"END"}
                ]}""");

        // ① 已放行案例（DB 中无存活 join_arrival 行）
        long completedInst = start(defId, Map.of()).instanceId();
        long completedTb1 = taskForAssignee(completedInst, OP_201);
        long completedTb2 = taskForAssignee(completedInst, OP_301);
        act(completedInst, completedTb1, OP_201, ActionType.APPROVE, null, null, null);
        act(completedInst, completedTb2, OP_301, ActionType.APPROVE, null, null, null);
        flushAll();

        // ② 未收敛案例（b1 已到 join 等待 b2，DB join_arrival 仍保留记录）
        long unconvergedInst = start(defId, Map.of()).instanceId();
        long unconvergedTb1 = taskForAssignee(unconvergedInst, OP_201);
        act(unconvergedInst, unconvergedTb1, OP_201, ActionType.APPROVE, null, null, null);
        flushAll();
        long unconvergedB1TokenId = tokenRepository.findByInstanceId(unconvergedInst).stream()
                .map(com.workflow.runtime.token.StoredExecutionToken::token)
                .filter(t -> "join".equals(t.currentNodeKey()))
                .findFirst().orElseThrow().tokenId();

        // 全新 Kernel（不调 seedJoinArrival），模拟内存半汇聚已被清理/未命中
        DefaultWorkflowKernel evictedKernel = new DefaultWorkflowKernel(
                cmd -> null, null, new DefaultExecutionTokenManager(idSeq::incrementAndGet), null);
        assertFalse(evictedKernel.hasJoinArrival(unconvergedInst, "join", unconvergedB1TokenId));

        com.workflow.persistence.mapper.JoinArrivalMapper durableJoinMapper =
                new com.workflow.persistence.mapper.JoinArrivalMapper() {
                    /** 方法说明：批量插入并忽略已存在记录（测试替身返回处理条数）。 */
                    @Override public int batchInsertIgnore(List<com.workflow.persistence.entity.JoinArrivalEntity> entities) { return 0; }
                    /** 方法说明：按实例与汇聚节点批量删除到达记录（测试桩返回 0）。 */
                    @Override public int batchDeleteByInstanceAndJoin(Long instanceId, String joinNodeKey, List<Long> tokenIds) { return 0; }
                    /** 方法说明：查询全部记录（测试替身）。 */
                    @Override public List<com.workflow.persistence.entity.JoinArrivalEntity> selectAll() { return List.of(); }
                    /** 方法说明：统计指定 Join 到达记录数量（测试桩按目标 Token 返回）。 */
                    @Override public int countArrival(Long instanceId, String joinNodeKey, Long tokenId) {
                        return Objects.equals(instanceId, unconvergedInst)
                                && "join".equals(joinNodeKey)
                                && Objects.equals(tokenId, unconvergedB1TokenId) ? 1 : 0;
                    }
                };

        RecallService fallbackRecall = new RecallService(
                submitter, recallRecordStore, coordinator, relationMapper,
                taskMapper, evictedKernel, idSeq::incrementAndGet);
        fallbackRecall.setJoinArrivalMapper(durableJoinMapper);
        fallbackRecall.setPendingChangeStore(pendingChangeStore);

        // 已放行案例：内存无记录且 DB countArrival==0 -> 仍 fail-closed 拒绝
        assertThrows(RecallNotAllowedException.class,
                () -> fallbackRecall.recall(completedTb1, "fallback-denied", OP_201, "已汇聚禁止撤回"));

        // 未收敛案例：内存无记录但 DB join_arrival 有存活到达记录 -> 成功撤回
        RecallResult res = fallbackRecall.recall(unconvergedTb1, "fallback-allowed", OP_201, "持久兜底允许撤回");
        assertTrue(res.recalled());
        assertEquals("b1", res.restoredNodeKey());
    }

    /** 方法说明：从最近落库变更集中提取实例最新的超时调度任务。 */
    private com.workflow.persistence.entity.ScheduledJobEntity latestTimeoutJob(long instanceId) {
        for (int i = sink.changeSets.size() - 1; i >= 0; i--) {
            ChangeSet cs = sink.changeSets.get(i);
            if (!Objects.equals(cs.getInstanceId(), instanceId)) {
                continue;
            }
            var jobs = cs.getScheduledJobChanges();
            if (!jobs.isEmpty()) {
                var job = new com.workflow.persistence.entity.ScheduledJobEntity();
                job.setId(idSeq.incrementAndGet());
                job.setJobType(jobs.getLast().jobType());
                job.setPayloadJson(jobs.getLast().payloadJson());
                return job;
            }
        }
        throw new AssertionError("未找到实例超时调度记录 instanceId=" + instanceId);
    }

    // ==================== 测试驱动辅助方法 ====================

    /** 方法说明：注册流程定义并保存定义实体，断言定义 ID 一致。 */
    private void registerDef(long defId, String keyName, String json) {
        CompiledDefinition compiled = registry.registerJson(json);
        ProcessDefinitionEntity entity = new ProcessDefinitionEntity();
        entity.setId(defId);
        entity.setKeyName(keyName);
        entity.setName(keyName);
        entity.setVersion(1);
        entity.setDefinitionJson(json);
        entity.setStatus(1);
        definitionRepository.save(entity);
        assertEquals(defId, compiled.graph().processDefId());
    }

    /** 方法说明：以默认发起人启动流程实例。 */
    private WorkflowInstanceView start(long defId, Map<String, Object> vars) {
        return instanceService.start(new StartWorkflowRequest(defId, 1, OP_0, vars));
    }

    /** 方法说明：构造并解析任务动作命令，断言命令被受理。 */
    private void act(long instanceId, long taskId, long operatorId, ActionType action,
                     Long targetAssigneeId, String targetNodeKey, Map<String, Object> variables) {
        Command cmd = new Command();
        cmd.setCommandId("cmd-" + idSeq.incrementAndGet());
        cmd.setInstanceId(instanceId);
        cmd.setTaskId(taskId);
        cmd.setOperatorId(operatorId);
        cmd.setAction(action);
        cmd.setTargetAssigneeId(targetAssigneeId);
        cmd.setTargetNodeDefKey(targetNodeKey);
        if (variables != null && !variables.isEmpty()) {
            cmd.getExtra().put("variables", variables);
        }
        assertTrue(commandResolver.resolve(cmd).accepted());
    }

    /** 方法说明：调用撤回服务并生成唯一撤回命令 ID。 */
    private RecallResult recall(long taskId, long operatorId, String reason) {
        return recallService.recall(taskId, "recall-" + idSeq.incrementAndGet(), operatorId, reason);
    }

    /** 方法说明：从待办源收集实例全部待办任务 ID。 */
    private List<Long> pendingTaskIdsForInstance(long instanceId) {
        return pendingTaskFeed.entries().stream()
                .filter(e -> e.instanceId() == instanceId)
                .map(PendingTaskFeed.FeedTask::taskId)
                .toList();
    }

    /** 方法说明：从待办源查找实例下指定处理人的任务 ID。 */
    private long taskForAssignee(long instanceId, long assigneeId) {
        return pendingTaskFeed.entries().stream()
                .filter(e -> e.instanceId() == instanceId && Objects.equals(e.assigneeId(), assigneeId))
                .map(PendingTaskFeed.FeedTask::taskId)
                .findFirst()
                .orElseThrow(() -> new AssertionError(
                        "未找到待办任务 instanceId=" + instanceId + " assigneeId=" + assigneeId));
    }

    /** 方法说明：判断任务是否仍在待办源中。 */
    private boolean isTaskInFeed(long taskId) {
        return pendingTaskFeed.entries().stream().anyMatch(e -> e.taskId() == taskId);
    }

    /** 方法说明：查询实例当前节点 key 列表。 */
    private List<String> currentNodeKeys(long instanceId) {
        return queryService.queryCurrentNodes(instanceId).stream()
                .map(CurrentNodeView::nodeDefKey)
                .toList();
    }

    /** 方法说明：统计内存落库记录中指定实例与类型的事件数。 */
    private int countEvents(long instanceId, String eventType) {
        return (int) sink.dispatchedEventsSnapshot().stream()
                .filter(e -> e.getInstanceId().equals(instanceId) && eventType.equals(e.getEventType()))
                .count();
    }

    /** 方法说明：从落库变更集中提取子流程完成事件并驱动回调监听器。 */
    private void dispatchCompletionEventsForChild(long childInstanceId) {
        for (int idx = sink.changeSets.size() - 1; idx >= 0; idx--) {
            ChangeSet cs = sink.changeSets.get(idx);
            if (!cs.getInstanceId().equals(childInstanceId)) {
                continue;
            }
            for (EventChange event : cs.getEventChanges()) {
                if (!SubProcessCoordinator.EVENT_SUB_PROCESS_COMPLETED.equals(event.eventType())) {
                    continue;
                }
                long eventId = Math.abs((cs.getLsn() << 8) ^ idx);
                if (sink.dispatchedEventIds.add(eventId)) {
                    completionListener.onEvents(List.of(new DispatchedEvent(
                            eventId, event.instanceId(), event.nodeId(), event.eventType(),
                            event.subjectIds(), event.payload(), cs.getLsn())));
                    return;
                }
            }
        }
    }

    /** 方法说明：轮询等待 PendingChangeStore 中的变更全部刷盘清空（超时 2 秒）。 */
    private void flushAll() {
        long start = System.currentTimeMillis();
        while (pendingChangeStore.size() > 0 && System.currentTimeMillis() - start < 2_000) {
            try {
                Thread.sleep(5);
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
                break;
            }
        }
    }

    /** 方法说明：空安全比较两个 Long 值（测试辅助）。 */
    private static boolean Objects_equals(Long a, Long b) {
        return a == null ? b == null : a.equals(b);
    }

    private static final class InMemoryProcessDefinitionRepo implements ProcessDefinitionRepository {
        private final Map<Long, ProcessDefinitionEntity> byId = new ConcurrentHashMap<>();
        /** 方法说明：保存记录到内存仓库（测试替身）。 */
        @Override public void save(ProcessDefinitionEntity entity) { byId.put(entity.getId(), entity); }
        /** 方法说明：按主键查询记录（测试替身返回内存对象）。 */
        @Override public Optional<ProcessDefinitionEntity> findById(Long id) { return Optional.ofNullable(byId.get(id)); }
        /** 方法说明：按流程 key 与版本查询定义（测试替身）。 */
        @Override public Optional<ProcessDefinitionEntity> findByKeyAndVersion(String keyName, int version) {
            return byId.values().stream()
                    .filter(e -> e.getKeyName().equals(keyName) && e.getVersion() == version)
                    .findFirst();
        }
        /** 方法说明：按流程 key 查询最新有效定义（测试替身）。 */
        @Override public Optional<ProcessDefinitionEntity> findLatestActiveByKey(String keyName) {
            return byId.values().stream()
                    .filter(e -> e.getKeyName().equals(keyName))
                    .max(Comparator.comparingInt(ProcessDefinitionEntity::getVersion));
        }
        /** 方法说明：查询全部流程定义（测试替身返回内存副本）。 */
        @Override public List<ProcessDefinitionEntity> findAll() { return List.copyOf(byId.values()); }
        /** 方法说明：返回流程定义下一个版本号（测试替身固定为 1）。 */
        @Override public int getNextVersion(String keyName) { return 1; }
    }

    /** 完整内存持久化 Sink：模拟任务/节点/实例乐观锁 CAS、变量增删、子流程 REOPENED/RECALLED，暴露缺陷即立刻失败。 */
    private final class StatefulSink implements StorageSink {
        final List<ChangeSet> changeSets = new CopyOnWriteArrayList<>();
        final Set<Long> dispatchedEventIds = ConcurrentHashMap.newKeySet();
        private final Map<Long, LocalDateTime> finishedAtByInstance = new ConcurrentHashMap<>();

        /** 方法说明：查询实例最近一次终态落库的完成时间。 */
        LocalDateTime lastFinishedAt(long instanceId) {
            return finishedAtByInstance.get(instanceId);
        }

        /** 方法说明：汇总所有已落库变更集中的事件快照供断言。 */
        List<EventRecord> dispatchedEventsSnapshot() {
            List<EventRecord> out = new ArrayList<>();
            for (ChangeSet cs : changeSets) {
                for (EventChange ev : cs.getEventChanges()) {
                    out.add(new EventRecord(ev.instanceId(), ev.eventType()));
                }
            }
            return out;
        }

        record EventRecord(Long getInstanceId, String getEventType) { }

        /** 方法说明：创建内存 WAL 仓库替身并按顺序分配 LSN。 */
        WalRepository walRepository() {
            return new WalRepository() {
                private final AtomicLong seq = new AtomicLong();
                private final List<WalEntry> entries = new CopyOnWriteArrayList<>();
                /** 方法说明：批量追加变更集并返回分配的 LSN（测试桩）。 */
                @Override public List<Long> appendBatch(int shardKey, List<ChangeSet> batch) {
                    List<Long> lsns = new ArrayList<>(batch.size());
                    for (ChangeSet cs : batch) {
                        long lsn = seq.incrementAndGet();
                        cs.setLsn(lsn);
                        cs.freeze();
                        entries.add(new WalEntry(lsn, shardKey, cs, java.time.Instant.now()));
                        lsns.add(lsn);
                    }
                    return lsns;
                }
                /** 方法说明：按分片与起始 LSN 查询未刷盘日志（测试替身）。 */
                @Override public List<WalEntry> selectUnflushedSinceLsn(int shardKey, long sinceLsn) {
                    return List.of();
                }
            };
        }

        @Override
        /** 方法说明：将变更集状态同步到内存实例、任务、节点、变量、Token 与子流程关系表，暴露 CAS 不一致。 */
        public synchronized void write(int shardKey, List<ChangeSet> batch) {
            for (ChangeSet cs : batch) {
                changeSets.add(cs);
                if (cs.getInstanceStartChange() != null) {
                    var st = cs.getInstanceStartChange();
                    WorkflowInstanceView view = new WorkflowInstanceView(
                            st.instanceId(), st.processDefId(), st.definitionVersion(), st.rootTokenId(),
                            st.status(), st.startedBy(), st.variables(), st.startedAt(), null,
                            st.parentProcessInstanceId(), st.parentActivityId(), st.subProcessDepth(), st.businessKey());
                    instanceRepository.saveInstance(view);
                }
                if (cs.getCurrentNodeChange() != null) {
                    var c = cs.getCurrentNodeChange();
                    instanceRepository.saveCurrentNode(new CurrentNodeView(
                            c.instanceId(), c.nodeId(), c.nodeDefKey(), c.status(), c.activatedAt()));
                }
                for (var t : cs.getTransitionLogChanges()) {
                    instanceRepository.appendRecord(new com.workflow.instance.WorkflowRecordView(
                            t.recordId(), t.instanceId(), t.fromNodeDefKey(), t.toNodeDefKey(),
                            t.transitionType(), cs.getLsn(), t.occurredAt()));
                }
                if (!cs.getNewTasks().isEmpty()) {
                    List<TaskInstanceEntity> newEntities = cs.getNewTasks().stream().map(nt -> {
                        TaskInstanceEntity e = new TaskInstanceEntity();
                        e.setId(nt.id());
                        e.setInstanceId(cs.getInstanceId());
                        e.setNodeId(nt.nodeId());
                        e.setAssigneeId(nt.assigneeId());
                        e.setStatus(0);
                        e.setVersion(0L);
                        e.setCreatedAt(LocalDateTime.now());
                        return e;
                    }).toList();
                    taskMapper.batchInsert(newEntities);
                }
                if (!cs.getTaskChanges().isEmpty()) {
                    int affected = taskMapper.updateStatusesIfVersionMatch(cs.getTaskChanges());
                    if (affected != cs.getTaskChanges().size()) {
                        throw new IllegalStateException("Task CAS mismatch in StatefulSink affected="
                                + affected + " expected=" + cs.getTaskChanges().size());
                    }
                }
                if (!cs.getNodeStatusChanges().isEmpty()) {
                    List<Long> freshIds = cs.getNewTasks().stream().map(com.workflow.changeset.NewTask::id).toList();
                    for (var nc : cs.getNodeStatusChanges()) {
                        long nid = nc.nodeId() == null ? cs.getNodeId() : nc.nodeId();
                        nodeAggregateMapper.insertOrUpdate(nid, cs.getInstanceId(), nc.nodeDefKey(),
                                nc.newStatus().code, cs.getLsn() == null ? 0L : cs.getLsn(),
                                nc.newStatus().code == 0 ? null : LocalDateTime.now(),
                                nc.expectedVersion());
                        if (nc.newStatus().code != 0) {
                            taskMapper.voidPendingByNodeExcluding(nid, freshIds);
                        }
                    }
                }
                if (cs.getInstanceStatusChange() != null) {
                    var isc = cs.getInstanceStatusChange();
                    WorkflowInstanceView existing = instanceRepository.findById(cs.getInstanceId()).orElseThrow();
                    LocalDateTime fin = "RUNNING".equals(isc.newStatus()) ? null : LocalDateTime.now();
                    if (fin == null) {
                        finishedAtByInstance.remove(cs.getInstanceId());
                    } else {
                        finishedAtByInstance.put(cs.getInstanceId(), fin);
                    }
                    instanceRepository.saveInstance(new WorkflowInstanceView(
                            existing.instanceId(), existing.processDefId(), existing.definitionVersion(),
                            existing.rootTokenId(), isc.newStatus(), existing.startedBy(),
                            existing.variables(), existing.startedAt(), fin,
                            existing.parentProcessInstanceId(), existing.parentActivityId(),
                            existing.subProcessDepth(), existing.businessKey()));
                    if (!"RUNNING".equals(isc.newStatus())) {
                        taskMapper.voidPendingByInstance(cs.getInstanceId());
                    }
                }
                cs.getFormVarChanges().forEach((k, fc) -> {
                    if (fc.newValue() == null) {
                        variableMapper.deleteByInstanceAndKey(cs.getInstanceId(), fc.key());
                    } else {
                        FormVariableEntity ve = new FormVariableEntity();
                        ve.setInstanceId(cs.getInstanceId());
                        ve.setVarKey(fc.key());
                        ve.setVarValue(fc.newValue());
                        ve.setVersion(0L);
                        variableMapper.upsert(ve);
                    }
                });
                cs.getTokenSnapshots().forEach(tok ->
                        tokenRepository.save(cs.getInstanceId(), cs.getLsn() == null ? 0L : cs.getLsn(), tok));
                cs.getSubProcessRelationChanges().forEach(rel -> {
                    if ("CREATED".equals(rel.status())) {
                        SubProcessRelationEntity e = new SubProcessRelationEntity();
                        e.setId(rel.id());
                        e.setParentInstanceId(rel.parentInstanceId());
                        e.setParentTokenId(rel.parentTokenId());
                        e.setParentNodeId(rel.parentNodeId());
                        e.setParentNodeDefKey(rel.parentNodeDefKey());
                        e.setChildInstanceId(rel.childInstanceId());
                        e.setChildProcessDefId(rel.childProcessDefId());
                        e.setChildProcessDefVersion(rel.childProcessDefVersion());
                        e.setChildProcessKey(rel.childProcessKey());
                        e.setCompletionCondition(rel.completionCondition().name());
                        e.setRequiredCount(rel.requiredCount());
                        e.setOnErrorPolicy(rel.onErrorPolicy().name());
                        e.setWritebackVariablesJson("[\"subResult\"]");
                        e.setStatus("CREATED");
                        e.setCreatedAt(rel.createdAt());
                        relationMapper.insert(e);
                    } else if ("REOPENED".equals(rel.status())) {
                        relationMapper.resetToCreated(rel.id());
                    } else if ("COMPENSATED_CREATED".equals(rel.status())) {
                        relationMapper.restoreFromRecalled(rel.id());
                    } else {
                        int updated = relationMapper.markTerminal(rel.id(), rel.status(), rel.completedAt());
                        if (updated == 0 && "RECALLED".equals(rel.status())) {
                            SubProcessRelationEntity e = new SubProcessRelationEntity();
                            e.setId(rel.id());
                            e.setParentInstanceId(rel.parentInstanceId());
                            e.setParentTokenId(rel.parentTokenId());
                            e.setParentNodeId(rel.parentNodeId());
                            e.setParentNodeDefKey(rel.parentNodeDefKey());
                            e.setChildInstanceId(rel.childInstanceId());
                            e.setChildProcessDefId(rel.childProcessDefId());
                            e.setChildProcessDefVersion(rel.childProcessDefVersion());
                            e.setChildProcessKey(rel.childProcessKey());
                            e.setCompletionCondition(rel.completionCondition().name());
                            e.setRequiredCount(rel.requiredCount());
                            e.setOnErrorPolicy(rel.onErrorPolicy().name());
                            e.setStatus("RECALLED");
                            e.setCreatedAt(rel.createdAt());
                            e.setCompletedAt(rel.completedAt());
                            relationMapper.insert(e);
                        }
                    }
                });
            }
        }

        /** 方法说明：将变更集写入死信记录（测试替身）。 */
        @Override public void moveToDeadLetter(ChangeSet changeSet, String detail) { }
        /** 方法说明：返回分片已刷盘检查点（测试替身返回 0）。 */
        @Override public long lastCheckpoint(int shardKey) { return 0; }
    }

    private static final class StatefulTaskMapper implements TaskInstanceMapper {
        private final Map<Long, TaskInstanceEntity> rows = new ConcurrentHashMap<>();

        /** 方法说明：按任务 ID 查询内存任务记录。 */
        TaskInstanceEntity findRoute(Long taskId) {
            return rows.get(taskId);
        }

        /** 方法说明：插入记录到内存存储（测试替身返回影响行数）。 */
        @Override public int insert(TaskInstanceEntity entity) { rows.put(entity.getId(), entity); return 1; }
        /** 方法说明：批量插入记录到内存存储（测试替身返回处理条数）。 */
        @Override public int batchInsert(List<TaskInstanceEntity> entities) {
            entities.forEach(e -> rows.putIfAbsent(e.getId(), e));
            return entities.size();
        }
        /** 方法说明：按任务 ID 查询路由信息（测试替身）。 */
        @Override public TaskInstanceEntity selectRouteInfoById(Long taskId) { return rows.get(taskId); }
        /** 方法说明：按主键查询记录（测试替身返回内存对象）。 */
        @Override public TaskInstanceEntity selectById(Long taskId) { return rows.get(taskId); }
        /** 方法说明：按主键集合批量查询记录（测试替身）。 */
        @Override public List<TaskInstanceEntity> selectByIds(List<Long> ids) {
            if (ids == null || ids.isEmpty()) {
                return List.of();
            }
            return ids.stream().map(rows::get).filter(Objects::nonNull).toList();
        }
        /** 方法说明：按流程定义与过滤条件查询任务（测试替身返回空列表）。 */
        @Override public List<TaskInstanceEntity> selectByProcessDefId(Long processDefId, Long assigneeId,
                                                                      Integer status, Long beforeId, int limit) {
            return List.of();
        }
        /** 方法说明：查询实例活动节点行（测试替身返回空列表）。 */
        @Override public List<ActiveNodeRow> selectActiveNodeRows(Long instanceId) { return List.of(); }
        /** 方法说明：按节点 ID 查询任务列表（测试替身）。 */
        @Override public List<TaskInstanceEntity> selectByNodeId(Long nodeId) {
            return rows.values().stream().filter(t -> nodeId.equals(t.getNodeId())).toList();
        }
        /** 方法说明：按实例 ID 查询记录列表（测试替身）。 */
        @Override public List<TaskInstanceEntity> selectByInstanceId(Long instanceId) {
            return rows.values().stream().filter(t -> instanceId.equals(t.getInstanceId())).toList();
        }
        /** 方法说明：按处理人查询任务（测试替身返回空列表）。 */
        @Override public List<TaskInstanceEntity> selectByAssignee(Long assigneeId, Integer status, Long beforeId, int limit) {
            return List.of();
        }
        /** 方法说明：查询全部记录（测试替身）。 */
        @Override public List<TaskInstanceEntity> selectAll(Integer status, Long beforeId, int limit) { return List.of(); }
        /** 方法说明：按版本 CAS 更新状态（测试替身模拟乐观锁）。 */
        @Override public synchronized int updateStatusIfVersionMatch(Long id, Integer status, Long expectedVersion) {
            TaskInstanceEntity e = rows.get(id);
            if (e == null || !expectedVersion.equals(e.getVersion())) {
                return 0;
            }
            e.setStatus(status);
            e.setVersion(e.getVersion() + 1);
            e.setFinishedAt(status != null && status == 0 ? null : LocalDateTime.now());
            return 1;
        }
        /** 方法说明：按版本批量 CAS 更新任务状态（测试替身模拟乐观锁）。 */
        @Override public synchronized int updateStatusesIfVersionMatch(List<TaskStatusChange> items) {
            for (TaskStatusChange item : items) {
                TaskInstanceEntity e = rows.get(item.taskId());
                if (e == null || !Long.valueOf(item.expectedVersion()).equals(e.getVersion())) {
                    return 0;
                }
            }
            for (TaskStatusChange item : items) {
                TaskInstanceEntity e = rows.get(item.taskId());
                e.setStatus(item.newStatus());
                e.setVersion(e.getVersion() + 1);
                e.setFinishedAt(item.newStatus() == 0 ? null : LocalDateTime.now());
            }
            return items.size();
        }
        /** 方法说明：作废实例下全部待办任务（测试替身）。 */
        @Override public synchronized int voidPendingByInstance(Long instanceId) {
            int count = 0;
            for (TaskInstanceEntity e : rows.values()) {
                if (instanceId.equals(e.getInstanceId()) && e.getStatus() == 0) {
                    e.setStatus(4);
                    e.setVersion(e.getVersion() + 1);
                    e.setFinishedAt(LocalDateTime.now());
                    count++;
                }
            }
            return count;
        }
        /** 方法说明：作废节点下全部待办任务（测试替身）。 */
        @Override public int voidPendingByNode(Long nodeId) { return voidPendingByNodeExcluding(nodeId, List.of()); }
        /** 方法说明：作废节点下待办任务并排除指定任务（测试替身）。 */
        @Override public synchronized int voidPendingByNodeExcluding(Long nodeId, List<Long> excludeIds) {
            int count = 0;
            for (TaskInstanceEntity e : rows.values()) {
                if (nodeId.equals(e.getNodeId()) && e.getStatus() == 0
                        && (excludeIds == null || !excludeIds.contains(e.getId()))) {
                    e.setStatus(4);
                    e.setVersion(e.getVersion() + 1);
                    e.setFinishedAt(LocalDateTime.now());
                    count++;
                }
            }
            return count;
        }
        /** 方法说明：按节点批量作废待办任务并排除指定任务（测试桩返回处理条数）。 */
        @Override public int batchVoidPendingByNodesExcluding(List<?> items) { return 0; }
        /** 方法说明：按实例批量作废待办任务（测试桩返回处理条数）。 */
        @Override public int batchVoidPendingByInstances(List<Long> instanceIds) { return 0; }
        /** 方法说明：按处理人查询已办任务（测试替身）。 */
        @Override public synchronized List<TaskInstanceEntity> selectHandledByAssignee(
                Long assigneeId, Long processDefId, Long beforeId, int limit) {
            return rows.values().stream()
                    .filter(t -> assigneeId == null || assigneeId.equals(t.getAssigneeId()))
                    .filter(t -> t.getStatus() != null && (t.getStatus() == 1 || t.getStatus() == 2 || t.getStatus() == 3 || t.getStatus() == 5))
                    .filter(t -> processDefId == null || processDefId.equals(t.getProcessDefId()))
                    .filter(t -> beforeId == null || (t.getId() != null && t.getId() < beforeId))
                    .sorted(Comparator.comparing(TaskInstanceEntity::getId).reversed())
                    .limit(limit)
                    .toList();
        }
        /** 方法说明：更新委托任务的互斥配对关系（测试替身）。 */
        @Override public int updateDelegationPeerTaskId(Long taskId, Long peerTaskId) {
            TaskInstanceEntity task = rows.get(taskId);
            if (task == null) return 0;
            task.setDelegationPeerTaskId(peerTaskId);
            return 1;
        }
        /** 方法说明：批量保存委托任务的互斥配对关系（测试替身）。 */
        @Override public int batchUpdateDelegationPeerTaskIds(List<PeerLinkUpdate> items) {
            int updated = 0;
            if (items == null) return 0;
            for (PeerLinkUpdate item : items) {
                if (item != null && item.taskId() != null && item.peerTaskId() != null) {
                    updated += updateDelegationPeerTaskId(item.taskId(), item.peerTaskId());
                }
            }
            return updated;
        }
        /** 方法说明：按状态汇总任务数量（测试替身）。 */
        @Override public List<StatusCountRow> countByStatus() { return List.of(); }
        /** 方法说明：按处理人统计待办任务数（测试替身）。 */
        @Override public long countPendingByAssignee(Long assigneeId) {
            return rows.values().stream()
                    .filter(t -> Objects.equals(assigneeId, t.getAssigneeId()) && Objects.equals(0, t.getStatus()))
                    .count();
        }
        /** 方法说明：按处理人统计代理待办数（测试替身）。 */
        @Override public long countDelegatedPendingByAssignee(Long assigneeId) {
            return rows.values().stream()
                    .filter(t -> Objects.equals(assigneeId, t.getAssigneeId())
                            && Objects.equals(0, t.getStatus())
                            && t.getDelegatorId() != null)
                    .count();
        }
    }

    private static final class StatefulNodeAggregateMapper implements NodeAggregateMapper {
        private final Map<Long, NodeAggregateEntity> byId = new ConcurrentHashMap<>();

        /** 方法说明：按乐观锁版本插入或更新节点聚合（内存节点表替身）。 */
        synchronized void insertOrUpdate(long nodeId, long instanceId, String key, int status,
                                         long lsn, LocalDateTime terminatedAt, long expectedVersion) {
            NodeAggregateEntity existing = byId.get(nodeId);
            if (existing == null) {
                NodeAggregateEntity entity = new NodeAggregateEntity();
                entity.setId(nodeId);
                entity.setInstanceId(instanceId);
                entity.setNodeDefKey(key);
                entity.setStatus(status);
                entity.setVersion(expectedVersion + 1);
                entity.setLastAppliedLsn(lsn);
                entity.setTerminatedAt(terminatedAt);
                byId.put(nodeId, entity);
                return;
            }
            if (!Long.valueOf(expectedVersion).equals(existing.getVersion())) {
                throw new IllegalStateException("Node version mismatch nodeId=" + nodeId
                        + " expected=" + expectedVersion + " actual=" + existing.getVersion());
            }
            existing.setStatus(status);
            existing.setVersion(existing.getVersion() + 1);
            existing.setLastAppliedLsn(lsn);
            existing.setTerminatedAt(terminatedAt);
        }

        /** 方法说明：按主键查询记录（测试替身返回内存对象）。 */
        @Override public NodeAggregateEntity selectById(Long nodeId) { return byId.get(nodeId); }
        /** 方法说明：按实例与节点 key 查询最新节点聚合（测试替身）。 */
        @Override public NodeAggregateEntity selectLatestByKey(Long instanceId, String nodeDefKey) { return null; }
        /** 方法说明：按版本 CAS 更新状态（测试替身模拟乐观锁）。 */
        @Override public int updateStatusIfVersionMatch(Long id, Integer status, Long lsn,
                                                        LocalDateTime terminatedAt, Long expectedVersion) { return 0; }
        /** 方法说明：插入节点聚合状态（测试桩返回成功）。 */
        @Override public int insertStatus(Long id, Long instanceId, String nodeDefKey, Integer status,
                                        Long lsn, LocalDateTime terminatedAt, Long expectedVersion) { return 0; }
        /** 方法说明：批量插入节点状态并忽略主键冲突（测试桩返回处理条数）。 */
        @Override public int batchInsertStatusIgnore(List<?> items) { return 0; }
        /** 方法说明：按版本批量 CAS 更新节点状态（测试桩模拟处理）。 */
        @Override public int batchUpdateStatusesIfVersionMatch(List<?> items) { return 0; }
    }

    private static final class StatefulRelationMapper implements SubProcessRelationMapper {
        private final Map<Long, SubProcessRelationEntity> byChild = new ConcurrentHashMap<>();
        /** 方法说明：批量插入记录到内存存储（测试替身返回处理条数）。 */
        @Override public int batchInsert(List<SubProcessRelationEntity> entities) {
            entities.forEach(e -> byChild.putIfAbsent(e.getChildInstanceId(), e));
            return entities.size();
        }
        /** 方法说明：插入记录到内存存储（测试替身返回影响行数）。 */
        @Override public int insert(SubProcessRelationEntity entity) {
            byChild.putIfAbsent(entity.getChildInstanceId(), entity);
            return 1;
        }
        /** 方法说明：将子流程关系标记为终态（测试替身按当前状态判断是否更新）。 */
        @Override public int markTerminal(Long id, String status, LocalDateTime completedAt) {
            SubProcessRelationEntity e = byChild.get(id);
            if (e != null && !List.of("COMPLETED", "TERMINATED", "FAILED", "RECALLED").contains(e.getStatus())) {
                e.setStatus(status);
                e.setCompletedAt(completedAt);
                return 1;
            }
            return 0;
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
                    .filter(e -> parentInstanceId.equals(e.getParentInstanceId())
                            && parentNodeId.equals(e.getParentNodeId()))
                    .toList();
        }
        /** 方法说明：按父实例 ID 查询子流程关系列表（测试替身）。 */
        @Override public List<SubProcessRelationEntity> findByParentInstance(Long parentInstanceId) {
            return byChild.values().stream()
                    .filter(e -> parentInstanceId.equals(e.getParentInstanceId()))
                    .toList();
        }
        /** 方法说明：键集分页查询状态为 CREATED 的孤儿关系（测试替身）。 */
        @Override public List<SubProcessRelationEntity> findOrphanCreatedAfterId(Long afterId, int limit) { return List.of(); }
        /** 方法说明：键集分页查询子实例已终态但关系仍为 CREATED 的记录（测试替身）。 */
        @Override public List<SubProcessRelationEntity> findCreatedWithTerminalChildAfterId(Long afterId, int limit) {
            long minId = afterId == null ? 0L : afterId;
            return byChild.values().stream()
                    .filter(e -> "CREATED".equals(e.getStatus()) && e.getId() != null && e.getId() > minId)
                    .sorted(java.util.Comparator.comparingLong(SubProcessRelationEntity::getId))
                    .limit(limit)
                    .toList();
        }
        /** 方法说明：按子实例 ID 查询父子关系（测试替身）。 */
        @Override public SubProcessRelationEntity findByChildInstance(Long childInstanceId) {
            return byChild.get(childInstanceId);
        }
    }

    private static final class StatefulFormVariableMapper implements FormVariableMapper {
        private final Map<Long, Map<String, String>> store = new ConcurrentHashMap<>();
        /** 方法说明：按实例与变量 key 删除表单变量（测试替身）。 */
        @Override public int deleteByInstanceAndKey(Long instanceId, String varKey) {
            Map<String, String> map = store.get(instanceId);
            return map != null && map.remove(varKey) != null ? 1 : 0;
        }
        /** 方法说明：新增或更新记录（测试替身返回影响行数）。 */
        @Override public int upsert(FormVariableEntity entity) {
            store.computeIfAbsent(entity.getInstanceId(), k -> new ConcurrentHashMap<>())
                    .put(entity.getVarKey(), entity.getVarValue());
            return 1;
        }
        /** 方法说明：批量新增或更新记录（测试替身返回处理条数）。 */
        @Override public int batchUpsert(List<FormVariableEntity> entities) {
            entities.forEach(this::upsert);
            return entities.size();
        }
        /** 方法说明：按实例 ID 查询记录列表（测试替身）。 */
        @Override public List<FormVariableEntity> selectByInstanceId(Long instanceId) {
            List<FormVariableEntity> list = new ArrayList<>();
            store.getOrDefault(instanceId, Map.of()).forEach((k, v) -> {
                FormVariableEntity e = new FormVariableEntity();
                e.setInstanceId(instanceId);
                e.setVarKey(k);
                e.setVarValue(v);
                list.add(e);
            });
            return list;
        }
    }
}
