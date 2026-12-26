/** 模块说明：验证异步流转（ASYNC）——决策单元同步提交、激活意图落库、异步驱动按段续跑。 */
package com.workflow.runtime.kernel;

import com.workflow.TestDoubles;
import com.workflow.api.dto.Command;
import com.workflow.changeset.ActivationIntent;
import com.workflow.changeset.ChangeSet;
import com.workflow.common.enums.ActionType;
import com.workflow.common.enums.EdgeTrigger;
import com.workflow.common.enums.NodeType;
import com.workflow.common.enums.SignStrategyType;
import com.workflow.common.enums.TransitionMode;
import com.workflow.definition.model.CapabilityTable;
import com.workflow.definition.model.CompiledDefinition;
import com.workflow.definition.model.Edge;
import com.workflow.definition.model.ExecutionGraph;
import com.workflow.definition.model.ExecutionGraphNode;
import com.workflow.definition.model.JoinDependency;
import com.workflow.definition.model.RouteTable;
import com.workflow.persistence.entity.ActivationIntentEntity;
import com.workflow.persistence.mapper.ActivationIntentMapper;
import com.workflow.runtime.cache.L1ExecutionTokenCache;
import com.workflow.runtime.cache.NodeStateContainerManager;
import com.workflow.runtime.token.DefaultExecutionTokenManager;
import com.workflow.runtime.token.ExecutionTokenRepository;
import com.workflow.runtime.applier.DefaultPlannedActionApplier;
import com.workflow.runtime.model.ExecutionToken;
import com.workflow.runtime.node.ApprovalNodeExecutor;
import com.workflow.runtime.node.EndNodeExecutor;
import com.workflow.runtime.node.GatewayNodeExecutor;
import com.workflow.runtime.node.NodeExecutionCommand;
import com.workflow.runtime.node.NodeExecutorResolver;
import com.workflow.runtime.node.StartNodeExecutor;
import com.workflow.runtime.planner.ApprovalPlanner;
import com.workflow.runtime.planner.strategy.OrSignStrategy;
import com.workflow.runtime.state.NodeState;
import com.workflow.writebuffer.DurableCommitter;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 异步流转（ASYNC）端到端语义验证：
 * - 决策单元：请求只跑一个节点，产出"任务/节点终态 + 激活意图"，链在此停住；
 * - 异步驱动：消费激活意图，每段一个独立 WAL 单元，跑到"人点"建任务或 END 收口；
 * - 网关自动段：段内 dispatch + 自动流转，与同步语义一致；
 * - 链深耗尽：段内残余位置再次落成激活意图，链式续跑。
 */
class AsyncTransitionFlowTest {

    private static final long INSTANCE_ID = 1001L;
    private static final long PROCESS_DEF_ID = 200L;

    private CompiledDefinition definition;
    private DefaultWorkflowKernel kernel;
    private KernelCommandSubmitter submitter;
    private ExecutionTokenRepository repository;
    private NodeStateContainerManager container;
    private InMemoryActivationIntentMapper intentMapper;
    private RecordingCommitter committer;
    private List<ChangeSet> committed;
    private com.workflow.definition.registry.InMemoryProcessDefinitionRegistry registry;

    @BeforeEach
    /** 方法说明：装配异步流转测试的 ASYNC 定义、Kernel、提交器与内存激活意图表。 */
    void setUp() {
        // 定义：start → approval1 → gateway → approval2 → end（ASYNC）
        definition = asyncChainDefinition();
        Map<String, ExecutionGraphNode> graphNodes = definition.graph().nodes();
        NodeExecutorResolver resolver = command -> {
            String key = command.token().currentNodeKey();
            if ("start".equals(key)) {
                return new StartNodeExecutor(k -> graphNodes.get(k));
            }
            if ("end".equals(key)) {
                return new EndNodeExecutor();
            }
            ExecutionGraphNode node = graphNodes.get(key);
            if (node == null) {
                return null;
            }
            return switch (node.nodeType()) {
                case APPROVAL -> new ApprovalNodeExecutor(
                        new ApprovalPlanner(Map.of(SignStrategyType.OR_SIGN, new OrSignStrategy())),
                        new DefaultPlannedActionApplier(),
                        k -> graphNodes.get(k),
                        new AtomicLong(5000L)::incrementAndGet);
                case EXCLUSIVE_GATEWAY -> new GatewayNodeExecutor();
                default -> null;
            };
        };
        kernel = new DefaultWorkflowKernel(
                new EndNodeExecutor(), resolver,
                new DefaultExecutionTokenManager(new AtomicLong(9000L)::incrementAndGet), definition);

        repository = TestDoubles.executionTokenRepository();
        registry = new com.workflow.definition.registry.InMemoryProcessDefinitionRegistry();
        registry.register(definition);
        submitter = new KernelCommandSubmitter(kernel, repository, new L1ExecutionTokenCache(100),
                null, null, null, registry, TestDoubles.workflowInstanceRepository());
        container = new NodeStateContainerManager(100);
        submitter.setNodeStateContainerManager(container);
        intentMapper = new InMemoryActivationIntentMapper();
        submitter.setActivationIntentMapper(intentMapper);
        committed = new ArrayList<>();
        committer = new RecordingCommitter(committed);
        submitter.setDurableCommitter(committer);
    }

    @Test
    /** 方法说明：ASYNC 决策单元——start 只跑一步，Token 停在 approval1，产出激活意图，链不再继续。 */
    void asyncScheduleStopsAtDecisionAndProducesActivationIntent() {
        NodeExecutionCommand startCommand = startCommandAt("start");

        KernelResult result = kernel.schedule(startCommand, TransitionMode.ASYNC);

        // 决策边界：只推进到 approval1，不继续自动流转
        assertEquals("approval1", result.token().currentNodeKey());
        List<ActivationIntent> activationIntents = result.changeSet().getActivationIntents();
        assertEquals(1, activationIntents.size(), "决策单元应产出一条激活意图");
        assertEquals("approval1", activationIntents.getFirst().nodeKey());
        assertEquals(INSTANCE_ID, activationIntents.getFirst().instanceId());
        assertEquals(result.token().tokenId(), activationIntents.getFirst().tokenId());
    }

    @Test
    /** 方法说明：SYNC 对比——同一命令整条链原子跑完到第一个"人点"（approval1 激活建任务后停），
     * 无激活意图（审批节点返回 NONE 等人，天然断链）。 */
    void syncScheduleRunsFullChainToNextHumanPoint() {
        NodeExecutionCommand startCommand = startCommandAt("start");

        KernelResult result = kernel.schedule(startCommand, TransitionMode.SYNC);

        assertEquals("approval1", result.token().currentNodeKey(), "同步链应停在第一个审批人点");
        assertTrue(result.changeSet().getActivationIntents().isEmpty(), "同步模式不应产出激活意图");
        assertEquals(1, result.changeSet().getNewTasks().size(), "同步链应已为 approval1 建好任务");
    }

    @Test
    /** 方法说明：完整异步链路——决策(1) → 驱动激活 approval1 → 审批决策(2) → 驱动跑网关段 → approval2 建任务。 */
    void asyncDriverContinuesChainAfterDecisionUnits() {
        // ── 决策 1：start（Token 推进到 approval1，产出意图）
        NodeExecutionCommand startCommand = startCommandAt("start");
        KernelResult decision1 = kernel.schedule(startCommand, TransitionMode.ASYNC);
        repository.save(INSTANCE_ID, 0L, decision1.token());
        seedActivationIntents(decision1.changeSet().getActivationIntents());

        // ── 驱动段 1：激活 approval1（人点，建任务后停）
        assertTrue(submitter.processPendingActivations(INSTANCE_ID));
        long approval1NodeId = nodeIdFor(decision1.token().tokenId(), "approval1");
        NodeState approval1 = container.get(INSTANCE_ID, approval1NodeId).orElseThrow();
        assertEquals(1, approval1.getTaskCount(), "approval1 应被激活并建 1 个待办任务");
        assertEquals(0, intentMapper.pendingCount(), "段 1 结束后意图应全部 DONE");
        ChangeSet segment1 = committed.get(committed.size() - 1);
        assertTrue(segment1.getActivationIntents().isEmpty(), "人点段不应产生残余意图");

        // ── 决策 2：审批通过 approval1（决策单元：任务终态 + 节点终态 + 意图指向网关）
        Long approvalTaskId = approval1.pendingTaskIds().getFirst();
        KernelResult decision2 = kernel.schedule(
                approvalCommand(decision1.token(), approval1, approvalTaskId, ActionType.APPROVE),
                TransitionMode.ASYNC);
        assertEquals("gateway", decision2.token().currentNodeKey(), "审批决策后 Token 应指向网关");
        assertEquals(1, decision2.changeSet().getActivationIntents().size());
        repository.save(INSTANCE_ID, 0L, decision2.token());
        seedActivationIntents(decision2.changeSet().getActivationIntents());

        // ── 驱动段 2：网关段（gateway → approval2）自动流转并建任务
        assertTrue(submitter.processPendingActivations(INSTANCE_ID));
        long approval2NodeId = nodeIdFor(decision2.token().tokenId(), "approval2");
        NodeState approval2 = container.get(INSTANCE_ID, approval2NodeId).orElseThrow();
        assertEquals(1, approval2.getTaskCount(), "approval2 应由驱动段自动激活并建任务");
        assertEquals(0, intentMapper.pendingCount());
    }

    @Test
    /** 方法说明：段内链深耗尽（ASYNC 定义允许超长自动段）——残余位置再次落意图，链式续跑直至人点。 */
    void asyncDriverChainsSegmentsWhenAutoSegmentExceedsChainDepth() {
        // 构造 ASYNC 定义：approval1 → 18 个连续网关 → approval2（编译期不拦截，运行时按段续跑）
        CompiledDefinition longChain = longGatewayChainDefinition();
        kernel = kernelWithDefinition(longChain);
        // 重建提交器（绑定新 Kernel 与长链定义注册）
        registry = new com.workflow.definition.registry.InMemoryProcessDefinitionRegistry();
        registry.register(longChain);
        submitter = new KernelCommandSubmitter(kernel, repository, new L1ExecutionTokenCache(100),
                null, null, null, registry, TestDoubles.workflowInstanceRepository());
        submitter.setNodeStateContainerManager(container);
        submitter.setActivationIntentMapper(intentMapper);
        submitter.setDurableCommitter(committer);

        // 决策：approval1 审批通过 → 意图指向 gw0（必须用长链定义构造审批命令，否则路由表不符）
        ExecutionToken atApproval1 = ExecutionToken.root(INSTANCE_ID, "approval1", PROCESS_DEF_ID, 1);
        NodeState approval1State = NodeState.freshInit(INSTANCE_ID, nodeIdFor(atApproval1.tokenId(), "approval1"), "approval1", 1);
        approval1State.registerTask(7001L);
        KernelResult decision = kernel.schedule(
                approvalCommand(longChain, atApproval1, approval1State, 7001L, ActionType.APPROVE),
                TransitionMode.ASYNC);
        assertEquals(1, decision.changeSet().getActivationIntents().size());
        repository.save(INSTANCE_ID, 0L, decision.token());
        seedActivationIntents(decision.changeSet().getActivationIntents());

        // ── 链式续跑：每段 16 跳预算，18 个网关需要两段（第一段残余 gw16 意图，第二段到 approval2）
        int segmentCount = 0;
        while (intentMapper.pendingCount() > 0 && segmentCount < 10) {
            assertTrue(submitter.processPendingActivations(INSTANCE_ID));
            // 模拟 WriteBuffer 落库：段内 Token 快照写回仓库（真实链路由 WAL→DB 持久化）
            committed.get(committed.size() - 1).getTokenSnapshots()
                    .forEach(snapshot -> repository.save(INSTANCE_ID, 0L, snapshot));
            seedActivationIntents(newCommittedActivationIntents());
            segmentCount++;
        }
        assertTrue(segmentCount >= 2, "超长自动段应分段续跑，实际段数=" + segmentCount);

        // 最终 approval2 被激活并建任务，实例 Token 停在人点
        long approval2NodeId = nodeIdFor(decision.token().tokenId(), "approval2");
        NodeState approval2 = container.get(INSTANCE_ID, approval2NodeId).orElse(null);
        assertTrue(approval2 != null && approval2.getTaskCount() > 0, "approval2 应被最终段激活并建任务");
        assertEquals(0, intentMapper.pendingCount(), "全部意图应处理完毕");
    }

    // ────────────────────────────────────────────────────────────────
    // 测试装配辅助
    // ────────────────────────────────────────────────────────────────

    /** 方法说明：构建 start → approval1 → gateway → approval2 → end 的 ASYNC 编译制品。
     * 注意：网关节点必须显式带 defaultChainDepth>0（测试工厂 gateway(key,type) 默认为 0，
     * 会让 MOVE 信号 chainDepth=0、段内不自动流转——与真实编译器默认 8 不一致）。 */
    private static CompiledDefinition asyncChainDefinition() {
        Map<String, ExecutionGraphNode> nodes = new HashMap<>();
        nodes.put("start", ExecutionGraphNode.start("start", 8));
        nodes.put("approval1", ExecutionGraphNode.approval("approval1", SignStrategyType.OR_SIGN, 1.0, 8, List.of(1001L)));
        nodes.put("gateway", gatewayNode("gateway"));
        nodes.put("approval2", ExecutionGraphNode.approval("approval2", SignStrategyType.OR_SIGN, 1.0, 8, List.of(1002L)));
        nodes.put("end", ExecutionGraphNode.end("end"));
        ExecutionGraph graph = new ExecutionGraph(PROCESS_DEF_ID, 1, nodes);
        Map<String, List<Edge>> edges = new LinkedHashMap<>();
        edges.put("start", List.of(new Edge("approval1", null, null)));
        edges.put("approval1", List.of(new Edge("gateway", null, null), new Edge("end", EdgeTrigger.REJECT, null)));
        edges.put("gateway", List.of(new Edge("approval2", null, null)));
        edges.put("approval2", List.of(new Edge("end", null, null), new Edge("end", EdgeTrigger.REJECT, null)));
        edges.put("end", List.of());
        return new CompiledDefinition(graph, "start", new RouteTable(edges), JoinDependency.empty(),
                Map.of(), Set.copyOf(nodes.keySet()), List.of("test"), CapabilityTable.empty(), "end",
                TransitionMode.ASYNC);
    }

    /** 方法说明：构建 approval1 → 18 个连续网关 → approval2 的 ASYNC 编译制品（测试链深耗尽分段续跑）。 */
    private static CompiledDefinition longGatewayChainDefinition() {
        Map<String, ExecutionGraphNode> nodes = new HashMap<>();
        nodes.put("approval1", ExecutionGraphNode.approval("approval1", SignStrategyType.OR_SIGN, 1.0, 8, List.of(1001L)));
        nodes.put("approval2", ExecutionGraphNode.approval("approval2", SignStrategyType.OR_SIGN, 1.0, 8, List.of(1002L)));
        nodes.put("end", ExecutionGraphNode.end("end"));
        Map<String, List<Edge>> edges = new LinkedHashMap<>();
        edges.put("approval1", List.of(new Edge("gw0", null, null), new Edge("end", EdgeTrigger.REJECT, null)));
        for (int i = 0; i < 18; i++) {
            String key = "gw" + i;
            nodes.put(key, gatewayNode(key));
            String target = i == 17 ? "approval2" : "gw" + (i + 1);
            edges.put(key, List.of(new Edge(target, null, null)));
        }
        edges.put("approval2", List.of(new Edge("end", null, null), new Edge("end", EdgeTrigger.REJECT, null)));
        edges.put("end", List.of());
        return new CompiledDefinition(new ExecutionGraph(PROCESS_DEF_ID, 1, nodes), "approval1",
                new RouteTable(edges), JoinDependency.empty(), Map.of(), Set.copyOf(nodes.keySet()),
                List.of("test"), CapabilityTable.empty(), "end", TransitionMode.ASYNC);
    }

    /** 方法说明：创建带默认链深 8 的排他网关节点（测试工厂的 0 链深会导致段内不流转）。 */
    private static ExecutionGraphNode gatewayNode(String key) {
        return new ExecutionGraphNode(key, NodeType.EXCLUSIVE_GATEWAY, null, 1.0, 8,
                null, List.of(), List.of(), 0, null, null);
    }

    /** 方法说明：为指定定义重建带类型路由的 Kernel（长链测试需要网关运行时）。 */
    private DefaultWorkflowKernel kernelWithDefinition(CompiledDefinition def) {
        Map<String, ExecutionGraphNode> graphNodes = def.graph().nodes();
        NodeExecutorResolver resolver = command -> {
            String key = command.token().currentNodeKey();
            if ("end".equals(key)) {
                return new EndNodeExecutor();
            }
            ExecutionGraphNode node = graphNodes.get(key);
            if (node == null) {
                return null;
            }
            return switch (node.nodeType()) {
                case APPROVAL -> new ApprovalNodeExecutor(
                        new ApprovalPlanner(Map.of(SignStrategyType.OR_SIGN, new OrSignStrategy())),
                        new DefaultPlannedActionApplier(),
                        k -> graphNodes.get(k),
                        new AtomicLong(5000L)::incrementAndGet);
                case EXCLUSIVE_GATEWAY -> new GatewayNodeExecutor();
                default -> null;
            };
        };
        return new DefaultWorkflowKernel(
                new EndNodeExecutor(), resolver,
                new DefaultExecutionTokenManager(new AtomicLong(9000L)::incrementAndGet), def);
    }

    /** 方法说明：构造位于指定节点 key 的 start 决策命令（Token 从根 Token 开始）。 */
    private NodeExecutionCommand startCommandAt(String nodeKey) {
        ExecutionToken root = ExecutionToken.root(INSTANCE_ID, nodeKey, PROCESS_DEF_ID, 1);
        NodeState state = NodeState.freshInit(INSTANCE_ID, nodeIdFor(root.tokenId(), nodeKey), nodeKey, 1);
        return new NodeExecutionCommand(root, state, List.of(), Map.of(), definition,
                key -> definition.graph().node(key).orElse(null));
    }

    /** 方法说明：构造审批命令（approve/reject 动作 + 目标任务），携带指定定义。 */
    private NodeExecutionCommand approvalCommand(CompiledDefinition def, ExecutionToken token, NodeState state,
                                                 Long taskId, ActionType action) {
        Command command = new Command();
        command.setAction(action);
        command.setTaskId(taskId);
        command.setOperatorId(1001L);
        return new NodeExecutionCommand(token, state, List.of(command), Map.of(), def,
                key -> def.graph().node(key).orElse(null));
    }

    /** 方法说明：构造审批命令（使用默认短链定义）。 */
    private NodeExecutionCommand approvalCommand(ExecutionToken token, NodeState state,
                                                 Long taskId, ActionType action) {
        return approvalCommand(definition, token, state, taskId, action);
    }

    /** 方法说明：模拟 Sink 把决策单元的激活意图写入意图表（真实链路由 WriteBuffer 落库）。 */
    private void seedActivationIntents(List<ActivationIntent> activationIntents) {
        activationIntents.forEach(activationIntent -> intentMapper.insert(new ActivationIntentEntity() {{
            setId(activationIntent.tokenId() * 31 + activationIntent.nodeKey().hashCode());
            setInstanceId(activationIntent.instanceId());
            setTokenId(activationIntent.tokenId());
            setNodeKey(activationIntent.nodeKey());
            setBudget(activationIntent.budget());
            setStatus(0);
            setAttemptCount(0);
            setCreatedAt(LocalDateTime.now());
            setUpdatedAt(LocalDateTime.now());
        }}));
    }

    /** 方法说明：取最近一次提交段中新增的残余激活意图（模拟 Sink 落库后再续跑）。 */
    private List<ActivationIntent> newCommittedActivationIntents() {
        return committed.get(committed.size() - 1).getActivationIntents();
    }

    /** 方法说明：与内核一致的节点聚合 ID 推导（测试断言用）。 */
    private long nodeIdFor(long tokenId, String nodeKey) {
        long mixed = tokenId * 1_000_003L + nodeKey.hashCode();
        return mixed == Long.MIN_VALUE ? Long.MAX_VALUE : Math.abs(mixed);
    }

    /** 内存激活意图表替身：模拟 PENDING → PROCESSING → DONE 状态机与 CAS 领取。 */
    static final class InMemoryActivationIntentMapper implements ActivationIntentMapper {
        private final Map<Long, ActivationIntentEntity> rows = new LinkedHashMap<>();

        /** 方法说明：单条插入（模拟 Sink 落库单行）。 */
        void insert(ActivationIntentEntity entity) {
            rows.put(entity.getId(), entity);
        }

        /** 方法说明：批量插入并忽略已存在记录（测试替身返回处理条数）。 */
        @Override public int batchInsertIgnore(List<ActivationIntentEntity> entities) {
            entities.forEach(e -> rows.putIfAbsent(e.getId(), e));
            return entities.size();
        }
        /** 方法说明：查询实例下待处理或到期的激活意图。 */
        @Override public List<ActivationIntentEntity> selectPendingByInstance(Long instanceId, LocalDateTime now, int limit) {
            return rows.values().stream()
                    .filter(e -> e.getInstanceId().equals(instanceId)
                            && (e.getStatus() == 0 || (e.getStatus() == 3 && e.getNextRetryAt() != null
                            && !e.getNextRetryAt().isAfter(now))))
                    .limit(limit).toList();
        }
        /** 方法说明：按 ID CAS 领取激活意图并置为 PROCESSING。 */
        @Override public int claimById(Long id) {
            ActivationIntentEntity row = rows.get(id);
            if (row != null && (row.getStatus() == 0 || row.getStatus() == 3)) {
                row.setStatus(1);
                return 1;
            }
            return 0;
        }
        /** 方法说明：将激活意图标记为 DONE。 */
        @Override public int markDone(Long id) {
            ActivationIntentEntity row = rows.get(id);
            if (row != null && row.getStatus() == 1) {
                row.setStatus(2);
                return 1;
            }
            return 0;
        }
        /** 方法说明：将激活意图标记为 ERROR 并记录错误与重试时间。 */
        @Override public int markError(Long id, String error, LocalDateTime nextRetryAt) {
            ActivationIntentEntity row = rows.get(id);
            if (row != null && row.getStatus() == 1) {
                row.setStatus(3);
                row.setAttemptCount((row.getAttemptCount() == null ? 0 : row.getAttemptCount()) + 1);
                row.setLastError(error);
                row.setNextRetryAt(nextRetryAt);
                return 1;
            }
            return 0;
        }
        /** 方法说明：将记录标记为失败状态（测试替身）。 */
        @Override public int markFailed(Long id) {
            ActivationIntentEntity row = rows.get(id);
            if (row != null && row.getStatus() == 1) {
                row.setStatus(4);
                row.setAttemptCount((row.getAttemptCount() == null ? 0 : row.getAttemptCount()) + 1);
                return 1;
            }
            return 0;
        }
        /** 方法说明：查询存在可重试激活意图的实例 ID。 */
        @Override public List<Long> selectRetryableInstanceIds(int limit, LocalDateTime now) {
            return rows.values().stream()
                    .filter(e -> e.getStatus() == 0 || (e.getStatus() == 3 && e.getNextRetryAt() != null
                            && !e.getNextRetryAt().isAfter(now)))
                    .map(ActivationIntentEntity::getInstanceId)
                    .distinct().limit(limit).toList();
        }
        /** 方法说明：按主键查询记录（测试替身返回内存对象）。 */
        @Override public ActivationIntentEntity selectById(Long id) {
            return rows.get(id);
        }
        /** 方法说明：按实例与状态过滤激活意图。 */
        @Override public List<ActivationIntentEntity> selectByFilter(Long instanceId, Integer status, int limit) {
            return rows.values().stream()
                    .filter(e -> (instanceId == null || e.getInstanceId().equals(instanceId))
                            && (status == null || e.getStatus().equals(status)))
                    .limit(limit).toList();
        }
        /** 方法说明：将 FAILED 激活意图重置为 PENDING 并清空错误信息。 */
        @Override public int resetForRetry(Long id) {
            ActivationIntentEntity row = rows.get(id);
            if (row != null && row.getStatus() == 4) {
                row.setStatus(0);
                row.setAttemptCount(0);
                row.setLastError(null);
                row.setNextRetryAt(null);
                return 1;
            }
            return 0;
        }

        /** 方法说明：统计当前 PENDING 状态的激活意图数量。 */
        int pendingCount() {
            return (int) rows.values().stream().filter(e -> e.getStatus() == 0).count();
        }

        /** 方法说明：按状态统计激活意图数量（测试替身）。 */
        @Override public long countByStatus(int status) {
            return rows.values().stream().filter(e -> e.getStatus() != null && e.getStatus() == status).count();
        }
    }

    @Test
    /** 方法说明：异步段失败 → 退避重试 → 重试耗尽 FAILED（交管理员）→ 管理面重置后重新续跑。 */
    void asyncDriverErrorEscalatesToFailedThenAdminRetryRestores() {
        // 意图指向不存在的 Token → 处理必然失败（无法定位续跑 Token）
        ActivationIntentEntity bad = new ActivationIntentEntity();
        bad.setId(99901L);
        bad.setInstanceId(INSTANCE_ID);
        bad.setTokenId(999999L);
        bad.setNodeKey("approval1");
        bad.setBudget(16);
        bad.setStatus(0);
        bad.setAttemptCount(0);
        intentMapper.insert(bad);

        // 首次失败 → ERROR + 退避（attempts=1，记录错误信息供管理员排查）
        assertTrue(submitter.processPendingActivations(INSTANCE_ID));
        ActivationIntentEntity errored = intentMapper.selectByFilter(INSTANCE_ID, 3, 10).getFirst();
        assertEquals(1, errored.getAttemptCount());
        assertTrue(errored.getLastError() != null && errored.getLastError().contains("Token 不存在"),
                "错误记录应携带可诊断信息，实际=" + errored.getLastError());

        // 模拟退避到期 + 重试 4 次仍失败 → 重试耗尽置 FAILED（交管理员人工处理）
        for (int i = 0; i < 4; i++) {
            errored.setNextRetryAt(LocalDateTime.now().minusSeconds(1));
            assertTrue(submitter.processPendingActivations(INSTANCE_ID));
            errored = intentMapper.selectByFilter(INSTANCE_ID, null, 10).stream()
                    .filter(e -> e.getId() == 99901L).findFirst().orElseThrow();
        }
        assertEquals(4, errored.getStatus(), "重试耗尽后意图应置 FAILED(4)");
        assertEquals(5, errored.getAttemptCount());

        // 管理面重试：FAILED → PENDING（管理员确认问题修复后执行）
        assertEquals(1, intentMapper.resetForRetry(99901L));
        ActivationIntentEntity restored = intentMapper.selectByFilter(INSTANCE_ID, null, 10).stream()
                .filter(e -> e.getId() == 99901L).findFirst().orElseThrow();
        assertEquals(0, restored.getStatus(), "重置后应回到 PENDING 重新排队");
        assertEquals(0, restored.getAttemptCount());
    }

    /** 记录型提交器：把每个提交单元存入列表，供测试断言与模拟 Sink 落库。 */
    static final class RecordingCommitter implements DurableCommitter {
        private final List<ChangeSet> committed;

        /** 方法说明：初始化记录型提交器，保存已提交变更集列表引用。 */
        RecordingCommitter(List<ChangeSet> committed) {
            this.committed = committed;
        }

        /** 方法说明：提交变更集并返回完成 Future（测试替身立即完成）。 */
        @Override public CompletableFuture<Long> submit(ChangeSet changeSet) {
            committed.add(changeSet);
            return CompletableFuture.completedFuture(1L);
        }
        /** 方法说明：返回是否处于背压状态（测试替身恒为 false）。 */
        @Override public boolean isBackpressured() { return false; }
        /** 方法说明：关闭组件（测试替身为空实现）。 */
        @Override public void close() { }
    }
}
