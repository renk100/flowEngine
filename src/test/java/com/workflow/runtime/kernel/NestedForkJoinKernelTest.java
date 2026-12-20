/** 模块说明：验证嵌套 Fork-Join 回挂外层父 Token、内层锚点终态化、单分支 Join 拓扑直通与崩溃恢复元数据重建。 */
package com.workflow.runtime.kernel;

import com.workflow.common.enums.NodeType;
import com.workflow.definition.model.CompiledDefinition;
import com.workflow.definition.model.Edge;
import com.workflow.definition.model.ExecutionGraph;
import com.workflow.definition.model.ExecutionGraphNode;
import com.workflow.definition.model.JoinDependency;
import com.workflow.definition.model.RouteTable;
import com.workflow.runtime.model.ExecutionToken;
import com.workflow.runtime.model.TokenState;
import com.workflow.runtime.node.GatewayNodeExecutor;
import com.workflow.runtime.node.NodeExecutionCommand;
import com.workflow.runtime.state.NodeState;
import com.workflow.runtime.token.DefaultExecutionTokenManager;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class NestedForkJoinKernelTest {

    /**
     * 场景 1A：完整复刻实例 409951995227537408 的拓扑（内层先汇聚）。
     * parallel(4: approve, approval0, approval_2, inclusive(2: approval_3, subprocess01) -> join1) -> join0 -> approval_5 -> end
     * 断言：inner join1 汇聚后合并 Token M1 回挂外层 P，进入 join0 时必须 WAITING（1/4），
     * 直到外层其余 3 路全部到达才汇聚并推进到 approval_5。
     */
    @Test
    void nestedParallelInclusiveInnerFinishesFirstWaitsAtOuterJoin() {
        var tokenManager = new DefaultExecutionTokenManager(new AtomicLong(2000L)::incrementAndGet);
        var kernel = new DefaultWorkflowKernel(new GatewayNodeExecutor(), tokenManager);
        CompiledDefinition def = replica409951995227537408();

        // ① 外层 parallel_gateway_1 派生 4 路
        ExecutionToken outerAnchor = ExecutionToken.root(1000L, "parallel_gateway_1", 1L, 1);
        KernelResult outerFork = dispatch(kernel, 100L, 1L, outerAnchor, def);
        assertTrue(outerFork.hasFork());
        ExecutionToken tApprove = outerFork.token();
        ExecutionToken tApproval0 = outerFork.forkedTokens().get(0);
        ExecutionToken tApproval2 = outerFork.forkedTokens().get(1);
        ExecutionToken tInclusive = outerFork.forkedTokens().get(2);
        assertEquals("inclusive_gateway_1", tInclusive.currentNodeKey());
        assertEquals(1000L, tInclusive.parentTokenId());

        // ② 第 4 路进入嵌套 inclusive_gateway_1，派生 2 路
        KernelResult innerFork = dispatch(kernel, 100L, 2L, tInclusive, def);
        assertTrue(innerFork.hasFork());
        ExecutionToken tApproval3 = innerFork.token();
        ExecutionToken tSub = innerFork.forkedTokens().get(0);
        assertEquals(tInclusive.tokenId(), tApproval3.parentTokenId());
        assertEquals(tInclusive.tokenId(), tSub.parentTokenId());

        // ③ 内层 approval_3 先到 join_gateway_1 → WAITING（1/2）
        KernelResult j1First = dispatch(kernel, 100L, 3L, tApproval3.moveTo("join_gateway_1"), def);
        assertEquals(TokenState.WAITING, j1First.token().tokenState());

        // ④ 内层 subprocess01 后到 join_gateway_1 → 内层汇聚，M1 回挂外层 1000L，自动推进到 join_gateway0 后 WAITING（1/4）
        KernelResult j1Second = dispatch(kernel, 100L, 4L, tSub.moveTo("join_gateway_1"), def);
        assertEquals(1000L, j1Second.token().parentTokenId());
        assertEquals("join_gateway0", j1Second.token().currentNodeKey());
        // 内层网关锚点 Token 必须在 ChangeSet 中显式终态化
        ExecutionToken innerAnchorSnapshot = j1Second.changeSet().getTokenSnapshots().stream()
                .filter(t -> t.tokenId() == tInclusive.tokenId())
                .findFirst()
                .orElse(null);
        assertNotNull(innerAnchorSnapshot);
        assertEquals(TokenState.COMPLETED, innerAnchorSnapshot.tokenState());

        // ⑤ M1 到达外层 join_gateway0 → 必须 WAITING（1/4），绝不能提前放行 approval_5！
        KernelResult j0One = dispatch(kernel, 100L, 5L, j1Second.token(), def);
        assertEquals(TokenState.WAITING, j0One.token().tokenState());
        assertEquals("join_gateway0", j0One.token().currentNodeKey());

        // ⑥ 外层 approve / approval0 到达 → 仍 WAITING（2/4, 3/4）
        KernelResult j0Two = dispatch(kernel, 100L, 6L, tApprove.moveTo("join_gateway0"), def);
        assertEquals(TokenState.WAITING, j0Two.token().tokenState());
        KernelResult j0Three = dispatch(kernel, 100L, 7L, tApproval0.moveTo("join_gateway0"), def);
        assertEquals(TokenState.WAITING, j0Three.token().tokenState());

        // ⑦ 最后一路 approval_2 到达 → 4/4 收敛，放行到 approval_5
        KernelResult j0Four = dispatch(kernel, 100L, 8L, tApproval2.moveTo("join_gateway0"), def);
        assertEquals(TokenState.ACTIVE, j0Four.token().tokenState());
        assertEquals("approval_5", j0Four.token().currentNodeKey());
    }

    /**
     * 场景 1B：逆序到达（外层 3 路先到 join_gateway0 等待，内层后汇聚再触发外层收敛）。
     */
    @Test
    void nestedParallelInclusiveOuterArrivesFirstConvergesWhenInnerFinishes() {
        var tokenManager = new DefaultExecutionTokenManager(new AtomicLong(3000L)::incrementAndGet);
        var kernel = new DefaultWorkflowKernel(new GatewayNodeExecutor(), tokenManager);
        CompiledDefinition def = replica409951995227537408();

        ExecutionToken outerAnchor = ExecutionToken.root(1100L, "parallel_gateway_1", 1L, 1);
        KernelResult outerFork = dispatch(kernel, 200L, 1L, outerAnchor, def);
        ExecutionToken tApprove = outerFork.token();
        ExecutionToken tApproval0 = outerFork.forkedTokens().get(0);
        ExecutionToken tApproval2 = outerFork.forkedTokens().get(1);
        ExecutionToken tInclusive = outerFork.forkedTokens().get(2);

        // ① 外层 3 路先到达 join_gateway0 → 全部 WAITING（1/4, 2/4, 3/4）
        assertEquals(TokenState.WAITING, dispatch(kernel, 200L, 2L, tApprove.moveTo("join_gateway0"), def).token().tokenState());
        assertEquals(TokenState.WAITING, dispatch(kernel, 200L, 3L, tApproval0.moveTo("join_gateway0"), def).token().tokenState());
        assertEquals(TokenState.WAITING, dispatch(kernel, 200L, 4L, tApproval2.moveTo("join_gateway0"), def).token().tokenState());

        // ② 第 4 路完成内层 fork 与 join_gateway_1 收敛
        KernelResult innerFork = dispatch(kernel, 200L, 5L, tInclusive, def);
        assertEquals(TokenState.WAITING, dispatch(kernel, 200L, 6L, innerFork.token().moveTo("join_gateway_1"), def).token().tokenState());
        KernelResult innerMerged = dispatch(kernel, 200L, 7L, innerFork.forkedTokens().get(0).moveTo("join_gateway_1"), def);
        assertEquals(1100L, innerMerged.token().parentTokenId());

        // ③ 内层合并产物到达 join_gateway0 → 立即凑齐 4/4 收敛到 approval_5
        KernelResult outerMerged = dispatch(kernel, 200L, 8L, innerMerged.token().moveTo("join_gateway0"), def);
        assertEquals(TokenState.ACTIVE, outerMerged.token().tokenState());
        assertEquals("approval_5", outerMerged.token().currentNodeKey());
    }

    /**
     * 场景 2：3 层深度嵌套 Fork-Join（P0 -> P1 -> P2 -> J2 -> J1 -> J0 -> end）。
     */
    @Test
    void threeLevelNestedForkJoinPropagatesParentChainCorrectly() {
        var tokenManager = new DefaultExecutionTokenManager(new AtomicLong(4000L)::incrementAndGet);
        var kernel = new DefaultWorkflowKernel(new GatewayNodeExecutor(), tokenManager);
        CompiledDefinition def = definition(
                Map.of(
                        "p0", List.of(edge("a0"), edge("p1")),
                        "p1", List.of(edge("a1"), edge("p2")),
                        "p2", List.of(edge("a2"), edge("b2")),
                        "a2", List.of(edge("j2")),
                        "b2", List.of(edge("j2")),
                        "j2", List.of(edge("j1")),
                        "a1", List.of(edge("j1")),
                        "j1", List.of(edge("j0")),
                        "a0", List.of(edge("j0")),
                        "j0", List.of(edge("end"))),
                Map.of(
                        "j2", new JoinDependency("j2", 2),
                        "j1", new JoinDependency("j1", 2),
                        "j0", new JoinDependency("j0", 2)),
                Map.of(
                        "p0", NodeType.PARALLEL_GATEWAY,
                        "p1", NodeType.PARALLEL_GATEWAY,
                        "p2", NodeType.PARALLEL_GATEWAY,
                        "j2", NodeType.JOIN_GATEWAY,
                        "j1", NodeType.JOIN_GATEWAY,
                        "j0", NodeType.JOIN_GATEWAY),
                "p0");

        ExecutionToken root = ExecutionToken.root(1200L, "p0", 1L, 1);
        KernelResult f0 = dispatch(kernel, 300L, 1L, root, def);
        ExecutionToken tA0 = f0.token();
        KernelResult f1 = dispatch(kernel, 300L, 2L, f0.forkedTokens().get(0), def);
        ExecutionToken tA1 = f1.token();
        KernelResult f2 = dispatch(kernel, 300L, 3L, f1.forkedTokens().get(0), def);

        // 最内层 J2 汇聚 → 回挂到 p1
        assertEquals(TokenState.WAITING, dispatch(kernel, 300L, 4L, f2.token().moveTo("j2"), def).token().tokenState());
        KernelResult m2 = dispatch(kernel, 300L, 5L, f2.forkedTokens().get(0).moveTo("j2"), def);
        assertEquals(f0.forkedTokens().get(0).tokenId(), m2.token().parentTokenId());

        // 中层 J1 先到 M2 → 必须 WAITING，等 a1 到达后回挂到 p0
        assertEquals(TokenState.WAITING, dispatch(kernel, 300L, 6L, m2.token().moveTo("j1"), def).token().tokenState());
        KernelResult m1 = dispatch(kernel, 300L, 7L, tA1.moveTo("j1"), def);
        assertEquals(1200L, m1.token().parentTokenId());

        // 外层 J0 先到 M1 → 必须 WAITING，等 a0 到达后收敛到 end
        assertEquals(TokenState.WAITING, dispatch(kernel, 300L, 8L, m1.token().moveTo("j0"), def).token().tokenState());
        KernelResult m0 = dispatch(kernel, 300L, 9L, tA0.moveTo("j0"), def);
        assertEquals(TokenState.ACTIVE, m0.token().tokenState());
        assertEquals("end", m0.token().currentNodeKey());
    }

    /**
     * 场景 3：外层并行分支内的单分支包容/排他网关经过内部专属 Join（J_inner），
     * 必须拓扑直通（不误抢外层 forkGroup，不死锁），并在 J_outer 与兄弟分支正确汇聚。
     */
    @Test
    void singleBranchInnerJoinInsideOuterParallelPassesThroughWithoutDeadlock() {
        var tokenManager = new DefaultExecutionTokenManager(new AtomicLong(5000L)::incrementAndGet);
        var kernel = new DefaultWorkflowKernel(new GatewayNodeExecutor(), tokenManager);
        CompiledDefinition def = definition(
                Map.of(
                        "pOuter", List.of(edge("branchA"), edge("exInner")),
                        "branchA", List.of(edge("jOuter")),
                        "exInner", List.of(edge("innerB1"), edge("innerB2")),
                        "innerB1", List.of(edge("jInner")),
                        "innerB2", List.of(edge("jInner")),
                        "jInner", List.of(edge("jOuter")),
                        "jOuter", List.of(edge("end"))),
                Map.of(
                        "jInner", new JoinDependency("jInner", 2),
                        "jOuter", new JoinDependency("jOuter", 2)),
                Map.of(
                        "pOuter", NodeType.PARALLEL_GATEWAY,
                        "exInner", NodeType.EXCLUSIVE_GATEWAY,
                        "jInner", NodeType.JOIN_GATEWAY,
                        "jOuter", NodeType.JOIN_GATEWAY),
                "pOuter");

        ExecutionToken root = ExecutionToken.root(1300L, "pOuter", 1L, 1);
        KernelResult fork = dispatch(kernel, 400L, 1L, root, def);
        ExecutionToken branchA = fork.token();
        // branchB 经过 exInner（仅 1 条分支命中 innerB1，parentTokenId 仍为 1300L）到达 jInner
        ExecutionToken branchB = fork.forkedTokens().get(0).moveTo("jInner");

        // jInner 仅 1 条 pOuter 分支可达 → 直通，保持 ACTIVE 和 parentTokenId=1300L，并自动推进到 jOuter
        KernelResult passThrough = dispatch(kernel, 400L, 2L, branchB, def);
        assertEquals(TokenState.ACTIVE, passThrough.token().tokenState());
        assertEquals(1300L, passThrough.token().parentTokenId());
        assertEquals("jOuter", passThrough.token().currentNodeKey());

        // 随后到达 jOuter → 正常 WAITING（1/2），等待 branchA
        KernelResult jOuterFirst = dispatch(kernel, 400L, 3L, passThrough.token(), def);
        assertEquals(TokenState.WAITING, jOuterFirst.token().tokenState());

        // branchA 到达 jOuter → 2/2 收敛到 end
        KernelResult jOuterSecond = dispatch(kernel, 400L, 4L, branchA.moveTo("jOuter"), def);
        assertEquals(TokenState.ACTIVE, jOuterSecond.token().tokenState());
        assertEquals("end", jOuterSecond.token().currentNodeKey());
    }

    /**
     * 场景 4：同层双嵌套并行分支（P -> [F1(A,B)->J1, F2(C,D)->J2] -> J0 -> end）。
     */
    @Test
    void siblingNestedForksBothReattachToOuterParent() {
        var tokenManager = new DefaultExecutionTokenManager(new AtomicLong(6000L)::incrementAndGet);
        var kernel = new DefaultWorkflowKernel(new GatewayNodeExecutor(), tokenManager);
        CompiledDefinition def = definition(
                Map.of(
                        "pOuter", List.of(edge("f1"), edge("f2")),
                        "f1", List.of(edge("a"), edge("b")),
                        "f2", List.of(edge("c"), edge("d")),
                        "a", List.of(edge("j1")),
                        "b", List.of(edge("j1")),
                        "c", List.of(edge("j2")),
                        "d", List.of(edge("j2")),
                        "j1", List.of(edge("j0")),
                        "j2", List.of(edge("j0")),
                        "j0", List.of(edge("end"))),
                Map.of(
                        "j1", new JoinDependency("j1", 2),
                        "j2", new JoinDependency("j2", 2),
                        "j0", new JoinDependency("j0", 2)),
                Map.of(
                        "pOuter", NodeType.PARALLEL_GATEWAY,
                        "f1", NodeType.PARALLEL_GATEWAY,
                        "f2", NodeType.PARALLEL_GATEWAY,
                        "j1", NodeType.JOIN_GATEWAY,
                        "j2", NodeType.JOIN_GATEWAY,
                        "j0", NodeType.JOIN_GATEWAY),
                "pOuter");

        KernelResult outer = dispatch(kernel, 500L, 1L, ExecutionToken.root(1400L, "pOuter", 1L, 1), def);
        KernelResult f1 = dispatch(kernel, 500L, 2L, outer.token(), def);
        KernelResult f2 = dispatch(kernel, 500L, 3L, outer.forkedTokens().get(0), def);

        assertEquals(TokenState.WAITING, dispatch(kernel, 500L, 4L, f1.token().moveTo("j1"), def).token().tokenState());
        KernelResult m1 = dispatch(kernel, 500L, 5L, f1.forkedTokens().get(0).moveTo("j1"), def);
        assertEquals(1400L, m1.token().parentTokenId());
        assertEquals(TokenState.WAITING, dispatch(kernel, 500L, 6L, m1.token().moveTo("j0"), def).token().tokenState());

        assertEquals(TokenState.WAITING, dispatch(kernel, 500L, 7L, f2.token().moveTo("j2"), def).token().tokenState());
        KernelResult m2 = dispatch(kernel, 500L, 8L, f2.forkedTokens().get(0).moveTo("j2"), def);
        assertEquals(1400L, m2.token().parentTokenId());

        KernelResult finalResult = dispatch(kernel, 500L, 9L, m2.token().moveTo("j0"), def);
        assertEquals(TokenState.ACTIVE, finalResult.token().tokenState());
        assertEquals("end", finalResult.token().currentNodeKey());
    }

    /**
     * 场景 5：模拟进程在嵌套 Fork 已产生、内层 Join 半汇聚未完成时宕机重启。
     * 新 Kernel 仅通过 seedForkGroup + seedForkGroupMeta + seedJoinArrival 重建内存，
     * 验证恢复后内层汇聚仍能回挂外层父 Token 并在 join_gateway0 准确等待 4 路。
     */
    @Test
    void crashRecoveryPreservesNestedForkJoinParentChain() {
        var oldTokenManager = new DefaultExecutionTokenManager(new AtomicLong(7000L)::incrementAndGet);
        var oldKernel = new DefaultWorkflowKernel(new GatewayNodeExecutor(), oldTokenManager);
        CompiledDefinition def = replica409951995227537408();

        ExecutionToken outerAnchor = ExecutionToken.root(1500L, "parallel_gateway_1", 1L, 1);
        KernelResult outerFork = dispatch(oldKernel, 600L, 1L, outerAnchor, def);
        ExecutionToken tApprove = outerFork.token();
        ExecutionToken tApproval0 = outerFork.forkedTokens().get(0);
        ExecutionToken tApproval2 = outerFork.forkedTokens().get(1);
        ExecutionToken tInclusive = outerFork.forkedTokens().get(2);

        KernelResult innerFork = dispatch(oldKernel, 600L, 2L, tInclusive, def);
        ExecutionToken tApproval3 = innerFork.token();
        ExecutionToken tSub = innerFork.forkedTokens().get(0);
        dispatch(oldKernel, 600L, 3L, tApproval3.moveTo("join_gateway_1"), def);

        // 模拟重启：全新 Kernel，仅用恢复编排的 seed 接口重建状态
        var newTokenManager = new DefaultExecutionTokenManager(new AtomicLong(8000L)::incrementAndGet);
        var recoveredKernel = new DefaultWorkflowKernel(new GatewayNodeExecutor(), newTokenManager);
        recoveredKernel.seedForkGroup(1500L, 4, 0);
        recoveredKernel.seedForkGroupMeta(1500L, null, "parallel_gateway_1");
        recoveredKernel.seedForkGroup(tInclusive.tokenId(), 2, 0);
        recoveredKernel.seedForkGroupMeta(tInclusive.tokenId(), 1500L, "inclusive_gateway_1");
        recoveredKernel.seedJoinArrival(600L, "join_gateway_1", tApproval3.tokenId());

        // 恢复后 subprocess01 到达 join_gateway_1 → 内层汇聚并回挂 1500L
        KernelResult innerMerged = dispatch(recoveredKernel, 600L, 4L, tSub.moveTo("join_gateway_1"), def);
        assertEquals(1500L, innerMerged.token().parentTokenId());

        // 进入外层 join_gateway0 → 必须等待剩余 3 路（1/4）
        assertEquals(TokenState.WAITING,
                dispatch(recoveredKernel, 600L, 5L, innerMerged.token().moveTo("join_gateway0"), def).token().tokenState());
        assertEquals(TokenState.WAITING,
                dispatch(recoveredKernel, 600L, 6L, tApprove.moveTo("join_gateway0"), def).token().tokenState());
        assertEquals(TokenState.WAITING,
                dispatch(recoveredKernel, 600L, 7L, tApproval0.moveTo("join_gateway0"), def).token().tokenState());

        KernelResult done = dispatch(recoveredKernel, 600L, 8L, tApproval2.moveTo("join_gateway0"), def);
        assertEquals(TokenState.ACTIVE, done.token().tokenState());
        assertEquals("approval_5", done.token().currentNodeKey());
    }

    /** 方法说明：构造复刻问题实例 409951995227537408 的嵌套并行/包容网关编译制品。 */
    private CompiledDefinition replica409951995227537408() {
        return definition(
                Map.of(
                        "parallel_gateway_1", List.of(
                                edge("approve"), edge("approval0"), edge("approval_2"), edge("inclusive_gateway_1")),
                        "approve", List.of(edge("join_gateway0")),
                        "approval0", List.of(edge("join_gateway0")),
                        "approval_2", List.of(edge("join_gateway0")),
                        "inclusive_gateway_1", List.of(edge("approval_3"), edge("subprocess01")),
                        "approval_3", List.of(edge("join_gateway_1")),
                        "subprocess01", List.of(edge("join_gateway_1")),
                        "join_gateway_1", List.of(edge("join_gateway0")),
                        "join_gateway0", List.of(edge("approval_5")),
                        "approval_5", List.of(edge("end"))),
                Map.of(
                        "join_gateway_1", new JoinDependency("join_gateway_1", 2),
                        "join_gateway0", new JoinDependency("join_gateway0", 4)),
                Map.of(
                        "parallel_gateway_1", NodeType.PARALLEL_GATEWAY,
                        "inclusive_gateway_1", NodeType.INCLUSIVE_GATEWAY,
                        "join_gateway_1", NodeType.JOIN_GATEWAY,
                        "join_gateway0", NodeType.JOIN_GATEWAY),
                "parallel_gateway_1");
    }

    /** 方法说明：使用给定 Token 和节点状态通过 Kernel 派发节点执行。 */
    private KernelResult dispatch(DefaultWorkflowKernel kernel, long instanceId, long nodeId,
                                  ExecutionToken token, CompiledDefinition def) {
        return kernel.dispatch(new NodeExecutionCommand(
                token, NodeState.freshInit(instanceId, nodeId, token.currentNodeKey(), 1),
                List.of(), Map.of(), def, null));
    }

    /** 方法说明：构造无触发条件与表达式的普通边。 */
    private Edge edge(String target) {
        return new Edge(target, null, null);
    }

    /** 方法说明：根据边表、汇聚依赖与节点类型映射构造编译制品。 */
    private CompiledDefinition definition(Map<String, List<Edge>> edges,
                                          Map<String, JoinDependency> joins,
                                          Map<String, NodeType> specialTypes,
                                          String startNodeKey) {
        Map<String, ExecutionGraphNode> nodes = new LinkedHashMap<>();
        edges.forEach((k, list) -> {
            nodes.putIfAbsent(k, node(k, specialTypes.getOrDefault(k, NodeType.APPROVAL)));
            for (Edge e : list) {
                nodes.putIfAbsent(e.targetNodeKey(), node(e.targetNodeKey(), specialTypes.getOrDefault(e.targetNodeKey(), NodeType.APPROVAL)));
            }
        });
        ExecutionGraph graph = new ExecutionGraph(1L, 1, Map.copyOf(nodes));
        return new CompiledDefinition(graph, startNodeKey, new RouteTable(Map.copyOf(edges)),
                JoinDependency.empty(), Map.copyOf(joins),
                java.util.Set.copyOf(nodes.keySet()), List.of(),
                com.workflow.definition.model.CapabilityTable.empty(),
                "end", com.workflow.common.enums.TransitionMode.SYNC);
    }

    /** 方法说明：创建指定类型的执行图节点（测试辅助）。 */
    private ExecutionGraphNode node(String key, NodeType type) {
        return ExecutionGraphNode.gateway(key, type);
    }
}
