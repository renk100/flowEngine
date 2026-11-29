/** 模块说明：验证网关 fork 后 join 用"运行时实际分支数"动态汇聚，而非编译期静态入边数。
 *  <p>核心场景：包容/并行网关 fork 的分支是<strong>条件的</strong>，实际派生数运行时才确定。
 *  若 join 用静态入边数（如定义入边=3，但某条件分支未命中只走 2 条），join 永远等不满 → 死锁。
 *  本测试验证修复：fork 组登记实际分支数，join 按它汇聚。</p> */
package com.workflow.runtime.kernel;

import com.workflow.common.enums.NodeType;
import com.workflow.definition.model.CompiledDefinition;
import com.workflow.definition.model.Edge;
import com.workflow.definition.model.ExecutionGraph;
import com.workflow.definition.model.ExecutionGraphNode;
import com.workflow.definition.model.JoinDependency;
import com.workflow.definition.model.RouteTable;
import com.workflow.runtime.token.DefaultExecutionTokenManager;
import com.workflow.runtime.model.ExecutionToken;
import com.workflow.runtime.model.ForkGroupInfo;
import com.workflow.runtime.model.ScopeType;
import com.workflow.runtime.model.TokenState;
import com.workflow.runtime.node.GatewayNodeExecutor;
import com.workflow.runtime.node.NodeExecutionCommand;
import com.workflow.runtime.node.NodeExecutionResult;
import com.workflow.runtime.node.NodeExecutor;
import com.workflow.runtime.node.NodeExecutorResolver;
import com.workflow.runtime.node.KernelSignal;
import com.workflow.runtime.state.NodeState;
import com.workflow.changeset.ChangeSet;
import com.workflow.changeset.ForkGroupChange;
import com.workflow.changeset.NodeStatusChange;
import com.workflow.common.enums.NodeStatus;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class GatewayForkJoinDynamicCountTest {

    /**
     * 场景：inclusive 网关 fork 出 p1、p2 两个分支（条件只命中这两条），随后汇聚到 join。
     * 定义上 join 的静态入边数被人为设为 3（模拟"还有一条 p3 条件分支未命中"），
     * 若 join 用静态 3，则 2 条分支到达后仍等不满 → 永远 WAITING 死锁。
     * 修复后：fork 组记录 expectedCount=2，join 用 2，第二条到达即汇聚。
     */
    @Test
    void inclusiveForkJoinUsesDynamicBranchCount() {
        var executionTokenManager = new DefaultExecutionTokenManager(new AtomicLong(9000L)::incrementAndGet);
        var gatewayExecutor = new GatewayNodeExecutor();
        var kernel = new DefaultWorkflowKernel(gatewayExecutor, executionTokenManager);

        // join 静态入边数 = 3（故意错误，模拟"未命中条件分支 p3 也计入入边"的场景）
        JoinDependency joinDep = new JoinDependency("join", 3);
        CompiledDefinition definition = definition(
                Map.of("gw", List.of(new Edge("p1", null, null), new Edge("p2", null, null)),
                        "join", List.of(new Edge("end", null, null))),
                Map.of("join", joinDep),
                Map.of("gw", NodeType.INCLUSIVE_GATEWAY, "join", NodeType.JOIN_GATEWAY),
                "gw");

        // ① 派发 inclusive 网关：fork 出 p1、p2 两个分支，fork 组登记 expectedCount=2
        ExecutionToken root = ExecutionToken.root(1001L, "gw", 1L, 1);
        NodeState gwState = NodeState.freshInit(100L, 1L, "gw", 1);
        KernelResult forkResult = kernel.dispatch(new NodeExecutionCommand(
                root, gwState, List.of(), Map.of(), definition, null));

        assertTrue(forkResult.hasFork());
        // fork 配额必须随 ChangeSet 落库，否则重启后 Join 只能退化成 required=1
        ForkGroupChange forkChange = forkResult.changeSet().getForkGroupChanges().getFirst();
        assertEquals(1001L, forkChange.forkTokenId());
        assertEquals(2, forkChange.expectedCount());
        assertEquals(0, forkChange.droppedCount());

        // ② 两个分支各自走到 join（父 Token仍指向 fork 父 1001，可反查 fork 组）
        ExecutionToken branchA = forkResult.token().moveTo("join");
        ExecutionToken branchB = forkResult.forkedTokens().getFirst().moveTo("join");

        NodeState joinStateA = NodeState.freshInit(100L, 10L, "join", 1);
        KernelResult first = kernel.dispatch(new NodeExecutionCommand(
                branchA, joinStateA, List.of(), Map.of(), definition, null));
        // 第一条到达：required=2（动态），arrived=1 < 2 → 挂起 WAITING
        assertEquals(TokenState.WAITING, first.token().tokenState());

        // ③ 第二条到达：arrived=2 >= 2（动态），而非静态 3 → 汇聚并推进到 join 下一跳
        NodeState joinStateB = NodeState.freshInit(100L, 11L, "join", 1);
        KernelResult second = kernel.dispatch(new NodeExecutionCommand(
                branchB, joinStateB, List.of(), Map.of(), definition, null));
        // 汇聚完成后 token 移到 join 下一跳（end），不再是 WAITING 挂起
        assertEquals(TokenState.ACTIVE, second.token().tokenState());
        assertEquals("end", second.token().currentNodeKey());
        // 收敛后配额行必须随同一 ChangeSet 删除，表只保留在途 fork 组
        assertEquals(1001L, second.changeSet().getForkGroupRemovals().getFirst().forkTokenId());
    }

    /**
     * 场景：进程在"网关已 fork、Join 未收敛"时重启。
     * 恢复编排从 fork_group_state 读到 expectedCount=2 后 seed 到新 Kernel，
     * Join 必须仍等 2 条分支，而不是退化为 required=1 提前合并。
     */
    @Test
    void seededForkGroupRestoresJoinCountAfterRestart() {
        var executionTokenManager = new DefaultExecutionTokenManager(new AtomicLong(9000L)::incrementAndGet);
        var gatewayExecutor = new GatewayNodeExecutor();
        var oldKernel = new DefaultWorkflowKernel(gatewayExecutor, executionTokenManager);

        CompiledDefinition definition = definition(
                Map.of("gw", List.of(new Edge("p1", null, null), new Edge("p2", null, null)),
                        "join", List.of(new Edge("end", null, null))),
                Map.of("join", new JoinDependency("join", 3)),
                Map.of("gw", NodeType.INCLUSIVE_GATEWAY, "join", NodeType.JOIN_GATEWAY),
                "gw");

        KernelResult forkResult = oldKernel.dispatch(new NodeExecutionCommand(
                ExecutionToken.root(1001L, "gw", 1L, 1),
                NodeState.freshInit(100L, 1L, "gw", 1), List.of(), Map.of(), definition, null));
        ExecutionToken branchA = forkResult.token().moveTo("join");
        ExecutionToken branchB = forkResult.forkedTokens().getFirst().moveTo("join");

        // 模拟重启：全新 Kernel 没有任何内存状态，只通过恢复入口 seed 持久化的 fork 组
        var restartedKernel = new DefaultWorkflowKernel(
                new GatewayNodeExecutor(),
                new DefaultExecutionTokenManager(new AtomicLong(10_000L)::incrementAndGet));
        restartedKernel.seedForkGroup(1001L, 2, 0);

        KernelResult first = restartedKernel.dispatch(new NodeExecutionCommand(
                branchA, NodeState.freshInit(100L, 10L, "join", 1), List.of(), Map.of(), definition, null));
        assertEquals(TokenState.WAITING, first.token().tokenState()); // 1 < 2，不能提前放行

        KernelResult second = restartedKernel.dispatch(new NodeExecutionCommand(
                branchB, NodeState.freshInit(100L, 11L, "join", 1), List.of(), Map.of(), definition, null));
        assertEquals("end", second.token().currentNodeKey()); // 2 >= 2，正常汇聚
    }

    /**
     * 场景：普通节点扇出（无 fork 组）的分支到达 join → 直接穿过不等待（required=1）。
     * 验证"非网关分支不参与 join count 等待"。
     */
    @Test
    void normalFanoutBranchPassesThroughJoinWithoutWaiting() {
        var executionTokenManager = new DefaultExecutionTokenManager(new AtomicLong(9000L)::incrementAndGet);
        var gatewayExecutor = new GatewayNodeExecutor();
        var kernel = new DefaultWorkflowKernel(gatewayExecutor, executionTokenManager);

        JoinDependency joinDep = new JoinDependency("join", 3);
        CompiledDefinition definition = definition(
                Map.of("join", List.of(new Edge("end", null, null))),
                Map.of("join", joinDep),
                Map.of("join", NodeType.JOIN_GATEWAY),
                "join");

        // 直接构造"普通扇出"分支：parentTokenId 无法命中任何 fork 组（forkGroups 为空）
        ExecutionToken normalBranch = ExecutionToken.child(2002L, 9999L, "join", ScopeType.ROOT, 1L, 1);
        NodeState state = NodeState.freshInit(100L, 20L, "join", 1);
        KernelResult result = kernel.dispatch(new NodeExecutionCommand(
                normalBranch, state, List.of(), Map.of(), definition, null));

        // 普通扇出分支：required=1（无 fork 组记录），第一个到达即穿过到 join 下一跳（end），不挂起
        assertEquals("end", result.token().currentNodeKey());
        assertEquals(TokenState.ACTIVE, result.token().tokenState());
    }

    /**
     * 场景：网关 fork 出 3 个分支（expectedCount=3），其中 p1 分支被驳回（进入 REJECTED 脱离终态）。
     * join 配 DROP_TERMINATED：剔除该分支后需到达数 = 3-1 = 2，其余 2 分支到达即汇聚。
     */
    @Test
    void dropTerminatedBranchReducesJoinRequiredCount() {
        var executionTokenManager = new DefaultExecutionTokenManager(new AtomicLong(9000L)::incrementAndGet);
        // 路由：gw / join → 网关执行器；p1 → 拒审 stub（返回 REJECTED 终态）
        NodeExecutor rejectStub = cmd -> {
            ChangeSet cs = new ChangeSet();
            cs.setInstanceId(cmd.nodeState().getInstanceId());
            cs.setNodeId(cmd.nodeState().getNodeId());
            cs.setNodeStatusChange(new NodeStatusChange(NodeStatus.PENDING, NodeStatus.REJECTED, 1L, "p1", 1L));
            return new NodeExecutionResult(cs, List.of(KernelSignal.none()));
        };
        NodeExecutorResolver resolver = command ->
                command.token().currentNodeKey().equals("p1") ? rejectStub : new GatewayNodeExecutor();
        var kernel = new DefaultWorkflowKernel(new GatewayNodeExecutor(), resolver, executionTokenManager, null);

        // join 配 DROP_TERMINATED（分支终态即剔除）
        JoinDependency joinDep = new JoinDependency("join", 3, ForkGroupInfo.JoinMode.DROP_TERMINATED);
        CompiledDefinition definition = definition(
                Map.of(
                        "gw", List.of(new Edge("p1", null, null), new Edge("p2", null, null), new Edge("p3", null, null)),
                        "p1", List.of(new Edge("join", null, null)),
                        "join", List.of(new Edge("end", null, null))),
                Map.of("join", joinDep),
                Map.of("gw", NodeType.PARALLEL_GATEWAY, "p1", NodeType.APPROVAL, "join", NodeType.JOIN_GATEWAY),
                "gw");

        // ① 派发网关：fork 出 3 个分支，fork 组登记 expectedCount=3
        ExecutionToken root = ExecutionToken.root(1001L, "gw", 1L, 1);
        KernelResult forkResult = kernel.dispatch(new NodeExecutionCommand(
                root, NodeState.freshInit(100L, 1L, "gw", 1), List.of(), Map.of(), definition, null));
        assertTrue(forkResult.hasFork());

        // ② p1 分支进入 REJECTED 脱离终态 → 剔除累计 droppedCount=1，并持久化配额
        ExecutionToken brA = forkResult.token().moveTo("p1");
        KernelResult rejected = kernel.dispatch(new NodeExecutionCommand(
                brA, NodeState.freshInit(100L, 10L, "p1", 1), List.of(), Map.of(), definition, null));
        ForkGroupChange dropped = rejected.changeSet().getForkGroupChanges().getFirst();
        assertEquals(3, dropped.expectedCount());
        assertEquals(1, dropped.droppedCount());

        // ③ 其余两个分支依次到 join：DROP_TERMINATED 剔除后 required=2，第二条到达即汇聚到 end
        ExecutionToken p2 = forkResult.forkedTokens().get(0).moveTo("join");
        ExecutionToken p3 = forkResult.forkedTokens().get(1).moveTo("join");

        KernelResult first = kernel.dispatch(new NodeExecutionCommand(
                p2, NodeState.freshInit(100L, 20L, "join", 1), List.of(), Map.of(), definition, null));
        assertEquals(TokenState.WAITING, first.token().tokenState()); // arrived=1 < 2，仍挂起

        KernelResult second = kernel.dispatch(new NodeExecutionCommand(
                p3, NodeState.freshInit(100L, 21L, "join", 1), List.of(), Map.of(), definition, null));
        assertEquals("end", second.token().currentNodeKey()); // arrived=2 >= 2，汇聚并到 end
        assertEquals(1001L, second.changeSet().getForkGroupRemovals().getFirst().forkTokenId());
    }

    /** 构建含网关出线 + join 依赖的编译制品。 */
    private static CompiledDefinition definition(
            Map<String, List<Edge>> edgesByNode,
            Map<String, JoinDependency> joinDependencies,
            Map<String, NodeType> nodeTypes,
            String startNodeKey) {
        Map<String, ExecutionGraphNode> nodes = new java.util.HashMap<>();
        nodeTypes.forEach((key, type) -> nodes.put(key, ExecutionGraphNode.gateway(key, type)));
        ExecutionGraph graph = new ExecutionGraph(1L, 1, Map.copyOf(nodes));
        return new CompiledDefinition(graph, startNodeKey, new RouteTable(Map.copyOf(edgesByNode)),
                JoinDependency.empty(), Map.copyOf(joinDependencies),
                Set.copyOf(nodeTypes.keySet()), List.of(),
                com.workflow.definition.model.CapabilityTable.empty(),
                "end", com.workflow.common.enums.TransitionMode.SYNC);
    }
}
