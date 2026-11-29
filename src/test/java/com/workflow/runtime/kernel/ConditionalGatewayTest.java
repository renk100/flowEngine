/** 模块说明：验证网关基于运行时变量动态求值条件分支的路由行为。 */
package com.workflow.runtime.kernel;

import com.workflow.common.enums.NodeType;
import com.workflow.definition.compiler.ExpressionParser;
import com.workflow.definition.model.CompiledDefinition;
import com.workflow.definition.model.Edge;
import com.workflow.definition.model.ExecutionGraph;
import com.workflow.definition.model.ExecutionGraphNode;
import com.workflow.definition.model.ExpressionIR;
import com.workflow.definition.model.JoinDependency;
import com.workflow.definition.model.RouteTable;
import com.workflow.runtime.token.DefaultExecutionTokenManager;
import com.workflow.runtime.model.ExecutionToken;
import com.workflow.runtime.node.GatewayNodeExecutor;
import com.workflow.runtime.node.KernelSignal;
import com.workflow.runtime.node.NodeExecutionCommand;
import com.workflow.runtime.state.NodeState;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ConditionalGatewayTest {

    @Test
    /** 方法说明：验证排他网关根据运行时变量 amount 选择唯一满足条件的分支。 */
    void exclusiveGatewayEvaluatesConditionAndSelectsSingleBranch() {
        List<Edge> edges = List.of(
                new Edge("financeApprove", null, ExpressionParser.compile("amount > 10000")),
                new Edge("leaderApprove", null, ExpressionParser.compile("amount <= 10000"))
        );
        var gatewayExecutor = new GatewayNodeExecutor();
        var kernel = new DefaultWorkflowKernel(gatewayExecutor,
                new DefaultExecutionTokenManager(new AtomicLong(9000L)::incrementAndGet));
        CompiledDefinition definition = branchDefinition("exclusiveGw", NodeType.EXCLUSIVE_GATEWAY, edges);

        ExecutionToken root = ExecutionToken.root(1001L, "exclusiveGw");
        NodeState state = NodeState.freshInit(100L, 1L, "exclusiveGw", 1);

        NodeExecutionCommand highAmount = new NodeExecutionCommand(
                root, state, List.of(), Map.of("amount", 50000), definition, null);
        KernelResult result = kernel.dispatch(highAmount);
        assertEquals("financeApprove", result.token().currentNodeKey());

        NodeExecutionCommand lowAmount = new NodeExecutionCommand(
                root, state, List.of(), Map.of("amount", 5000), definition, null);
        KernelResult result2 = kernel.dispatch(lowAmount);
        assertEquals("leaderApprove", result2.token().currentNodeKey());
    }

    @Test
    /** 方法说明：验证包容网关根据运行时变量同时进入多个满足条件的分支。 */
    void inclusiveGatewayEvaluatesConditionsAndForksToMultipleBranches() {
        List<Edge> edges = List.of(
                new Edge("financeApprove", null, ExpressionParser.compile("amount > 10000")),
                new Edge("riskApprove", null, ExpressionParser.compile("riskLevel == 'HIGH'")),
                new Edge("itApprove", null, ExpressionParser.compile("department == 'IT'"))
        );
        var gatewayExecutor = new GatewayNodeExecutor();
        var kernel = new DefaultWorkflowKernel(gatewayExecutor,
                new DefaultExecutionTokenManager(new AtomicLong(9000L)::incrementAndGet));
        CompiledDefinition definition = branchDefinition("inclusiveGw", NodeType.INCLUSIVE_GATEWAY, edges);

        ExecutionToken root = ExecutionToken.root(1001L, "inclusiveGw");
        NodeState state = NodeState.freshInit(100L, 1L, "inclusiveGw", 1);

        NodeExecutionCommand cmd = new NodeExecutionCommand(
                root, state, List.of(),
                Map.of("amount", 50000, "riskLevel", "HIGH", "department", "Sales"),
                definition, null);
        KernelResult result = kernel.dispatch(cmd);

        assertTrue(result.hasFork());
        assertEquals(1, result.forkedTokens().size());
        List<String> allTargets = List.of(
                result.token().currentNodeKey(),
                result.forkedTokens().getFirst().currentNodeKey());
        assertTrue(allTargets.contains("financeApprove"));
        assertTrue(allTargets.contains("riskApprove"));
    }

    @Test
    /** 方法说明：验证包容网关仅一个条件满足时退化为单分支 Move。 */
    void inclusiveGatewayDegradesToMoveWhenOnlyOneConditionMatches() {
        List<Edge> edges = List.of(
                new Edge("financeApprove", null, ExpressionParser.compile("amount > 10000")),
                new Edge("riskApprove", null, ExpressionParser.compile("riskLevel == 'HIGH'"))
        );
        var gatewayExecutor = new GatewayNodeExecutor();
        var kernel = new DefaultWorkflowKernel(gatewayExecutor,
                new DefaultExecutionTokenManager(new AtomicLong(9000L)::incrementAndGet));
        CompiledDefinition definition = branchDefinition("inclusiveGw", NodeType.INCLUSIVE_GATEWAY, edges);

        ExecutionToken root = ExecutionToken.root(1001L, "inclusiveGw");
        NodeState state = NodeState.freshInit(100L, 1L, "inclusiveGw", 1);

        NodeExecutionCommand cmd = new NodeExecutionCommand(
                root, state, List.of(),
                Map.of("amount", 50000, "riskLevel", "LOW"),
                definition, null);
        KernelResult result = kernel.dispatch(cmd);

        assertEquals("financeApprove", result.token().currentNodeKey());
        assertTrue(!result.hasFork());
    }

    /** 方法说明：构建仅含单个条件网关节点的编译制品，条件出线从命令携带的定义读取。 */
    private static CompiledDefinition branchDefinition(
            String gatewayKey, NodeType type, List<Edge> edges) {
        ExecutionGraphNode node = ExecutionGraphNode.gateway(gatewayKey, type);
        ExecutionGraph graph = new ExecutionGraph(1L, 1, Map.of(gatewayKey, node));
        return new CompiledDefinition(graph, gatewayKey, new RouteTable(Map.of(gatewayKey, edges)),
                JoinDependency.empty(), Set.of(gatewayKey), List.of());
    }
}
