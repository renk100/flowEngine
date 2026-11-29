/** 模块说明：验证 Parallel Gateway Fork 与 Join 在 DefaultWorkflowKernel 中的调度。 */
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
import com.workflow.runtime.node.GatewayNodeExecutor;
import com.workflow.runtime.node.NodeExecutionCommand;
import com.workflow.runtime.state.NodeState;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ParallelGatewayKernelTest {

    @Test
    /** 方法说明：验证 Kernel 处理默认 Gateway 的 Fork 信号并推进 Token。 */
    void kernelHandlesForkSignalAndSpawnsChildTokens() {
        var executionTokenManager = new DefaultExecutionTokenManager(new AtomicLong(9000L)::incrementAndGet);
        var gatewayExecutor = new GatewayNodeExecutor();
        var kernel = new DefaultWorkflowKernel(gatewayExecutor, executionTokenManager);

        ExecutionToken root = ExecutionToken.root(1001L, "parallelGateway");
        NodeState state = NodeState.freshInit(100L, 1L, "parallelGateway", 1);
        NodeExecutionCommand command = new NodeExecutionCommand(
                root, state, List.of(), Map.of(),
                gatewayDefinition("parallelGateway", NodeType.PARALLEL_GATEWAY, Map.of(), JoinDependency.empty()),
                null);

        KernelResult result = kernel.dispatch(command);

        assertNotNull(result.token());
        assertEquals("end", result.token().currentNodeKey());
    }

    @Test
    /** 方法说明：验证 Kernel 处理 Join 信号，在满足阈值后汇聚多个 Token。 */
    void kernelHandlesJoinSignalAndMergesTokensWhenThresholdReached() {
        var executionTokenManager = new DefaultExecutionTokenManager(new AtomicLong(9000L)::incrementAndGet);
        JoinDependency joinDep = new JoinDependency("archiveNode", 2);
        var gatewayExecutor = new GatewayNodeExecutor();
        var kernel = new DefaultWorkflowKernel(gatewayExecutor, executionTokenManager);
        CompiledDefinition definition = gatewayDefinition(
                "archiveNode", NodeType.JOIN_GATEWAY, Map.of(), joinDep);

        ExecutionToken child1 = ExecutionToken.child(1001L, 900L, "archiveNode", com.workflow.runtime.model.ScopeType.ROOT);
        NodeState state1 = NodeState.freshInit(100L, 1L, "archiveNode", 1);
        NodeExecutionCommand cmd1 = new NodeExecutionCommand(child1, state1, List.of(), Map.of(), definition, null);

        KernelResult res1 = kernel.dispatch(cmd1);
        assertEquals("archiveNode", res1.token().currentNodeKey());

        ExecutionToken child2 = ExecutionToken.child(1002L, 900L, "archiveNode", com.workflow.runtime.model.ScopeType.ROOT);
        NodeState state2 = NodeState.freshInit(100L, 2L, "archiveNode", 1);
        NodeExecutionCommand cmd2 = new NodeExecutionCommand(child2, state2, List.of(), Map.of(), definition, null);

        KernelResult res2 = kernel.dispatch(cmd2);
        assertNotNull(res2.token());
        assertEquals("archiveNode", res2.token().currentNodeKey());
    }

    @Test
    /** 方法说明：验证 Fork 返回全部子 Token 到 KernelResult.forkedTokens。 */
    void forkReturnsAllChildTokensInResult() {
        var executionTokenManager = new DefaultExecutionTokenManager(new AtomicLong(9000L)::incrementAndGet);
        var gatewayExecutor = new GatewayNodeExecutor();
        var kernel = new DefaultWorkflowKernel(gatewayExecutor, executionTokenManager);
        CompiledDefinition definition = gatewayDefinition("parallelGw", NodeType.PARALLEL_GATEWAY,
                Map.of("parallelGw", List.of(new Edge("finance", null, null),
                        new Edge("hr", null, null))),
                JoinDependency.empty());

        ExecutionToken root = ExecutionToken.root(1001L, "parallelGw");
        NodeState state = NodeState.freshInit(100L, 1L, "parallelGw", 1);
        NodeExecutionCommand command = new NodeExecutionCommand(root, state, List.of(), Map.of(), definition, null);

        KernelResult result = kernel.dispatch(command);

        assertTrue(result.hasFork());
        assertEquals(1, result.forkedTokens().size());
        assertTrue(List.of("finance", "hr").contains(result.token().currentNodeKey()));
        assertTrue(List.of("finance", "hr").contains(result.forkedTokens().getFirst().currentNodeKey()));
    }

    @Test
    /** 方法说明：验证排他网关只选择一条分支前进，不产生 Fork。 */
    void exclusiveGatewaySelectsSingleBranch() {
        var executionTokenManager = new DefaultExecutionTokenManager(new AtomicLong(9000L)::incrementAndGet);
        var gatewayExecutor = new GatewayNodeExecutor();
        var kernel = new DefaultWorkflowKernel(gatewayExecutor, executionTokenManager);
        CompiledDefinition definition = gatewayDefinition("exclusiveGw", NodeType.EXCLUSIVE_GATEWAY,
                Map.of("exclusiveGw", List.of(new Edge("finance", null, null),
                        new Edge("reject", null, null))),
                JoinDependency.empty());

        ExecutionToken root = ExecutionToken.root(1001L, "exclusiveGw");
        NodeState state = NodeState.freshInit(100L, 1L, "exclusiveGw", 1);
        NodeExecutionCommand command = new NodeExecutionCommand(root, state, List.of(), Map.of(), definition, null);

        KernelResult result = kernel.dispatch(command);

        assertEquals("finance", result.token().currentNodeKey());
        assertTrue(!result.hasFork());
    }

    @Test
    /** 方法说明：验证包容网关同时 Fork 到多个满足条件的分支。 */
    void inclusiveGatewayForksToMultipleBranches() {
        var executionTokenManager = new DefaultExecutionTokenManager(new AtomicLong(9000L)::incrementAndGet);
        var gatewayExecutor = new GatewayNodeExecutor();
        var kernel = new DefaultWorkflowKernel(gatewayExecutor, executionTokenManager);
        CompiledDefinition definition = gatewayDefinition("inclusiveGw", NodeType.INCLUSIVE_GATEWAY,
                Map.of("inclusiveGw", List.of(new Edge("finance", null, null),
                        new Edge("risk", null, null))),
                JoinDependency.empty());

        ExecutionToken root = ExecutionToken.root(1001L, "inclusiveGw");
        NodeState state = NodeState.freshInit(100L, 1L, "inclusiveGw", 1);
        NodeExecutionCommand command = new NodeExecutionCommand(root, state, List.of(), Map.of(), definition, null);

        KernelResult result = kernel.dispatch(command);

        assertTrue(result.hasFork());
        assertEquals(1, result.forkedTokens().size());
    }

    @Test
    /** 方法说明：验证并行网关 FORK 为每条分支单独生成流转记录（避免逗号拼接导致运行图/轨迹无法匹配）。 */
    void forkRecordsSeparateTransitionLogPerBranch() {
        var executionTokenManager = new DefaultExecutionTokenManager(new AtomicLong(9000L)::incrementAndGet);
        var gatewayExecutor = new GatewayNodeExecutor();
        var kernel = new DefaultWorkflowKernel(gatewayExecutor, executionTokenManager);
        CompiledDefinition definition = gatewayDefinition("parallelGw", NodeType.PARALLEL_GATEWAY,
                Map.of("parallelGw", List.of(new Edge("finance", null, null),
                        new Edge("hr", null, null))),
                JoinDependency.empty());

        ExecutionToken root = ExecutionToken.root(1001L, "parallelGw");
        NodeState state = NodeState.freshInit(100L, 1L, "parallelGw", 1);
        NodeExecutionCommand command = new NodeExecutionCommand(root, state, List.of(), Map.of(), definition, null);

        KernelResult result = kernel.dispatch(command);

        var transitions = result.changeSet().getTransitionLogChanges();
        assertEquals(2, transitions.size());
        assertTrue(transitions.stream().allMatch(t -> "parallelGw".equals(t.fromNodeDefKey())
                && "NODE_TRANSITION".equals(t.transitionType())));
        assertEquals(List.of("finance", "hr"),
                transitions.stream().map(com.workflow.changeset.TransitionLogChange::toNodeDefKey).toList());
        assertEquals(2, transitions.stream()
                .map(com.workflow.changeset.TransitionLogChange::recordId)
                .distinct()
                .count());
    }

    /** 方法说明：构建仅含单个网关节点的编译制品，网关出线/汇聚依赖从命令携带的定义读取。 */
    private static CompiledDefinition gatewayDefinition(
            String gatewayKey, NodeType type,
            Map<String, List<Edge>> edgesByNode,
            JoinDependency joinDependency) {
        ExecutionGraphNode node = ExecutionGraphNode.gateway(gatewayKey, type);
        ExecutionGraph graph = new ExecutionGraph(1L, 1, Map.of(gatewayKey, node));
        return new CompiledDefinition(graph, gatewayKey, new RouteTable(edgesByNode), joinDependency,
                Set.of(gatewayKey), List.of());
    }
}
