/** 模块说明：验证网关运行时从命令信封中的编译制品读取路由决策表，而不是依赖构造器注入。 */
package com.workflow.runtime.node;

import com.workflow.common.enums.NodeType;
import com.workflow.definition.model.CompiledDefinition;
import com.workflow.definition.model.Edge;
import com.workflow.definition.model.ExecutionGraph;
import com.workflow.definition.model.ExecutionGraphNode;
import com.workflow.definition.model.JoinDependency;
import com.workflow.definition.model.RouteTable;
import com.workflow.runtime.model.ExecutionToken;
import com.workflow.runtime.state.NodeState;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;

class GatewayNodeExecutorTest {

    @Test
    /** 方法说明：无构造器表的共享网关实例必须按本条命令的 CompiledDefinition 路由。 */
    void readsJumpTableFromCommandCompiledDefinition() {
        GatewayNodeExecutor executor = new GatewayNodeExecutor();
        CompiledDefinition definition = definitionWithTargets("exclusiveGw", NodeType.EXCLUSIVE_GATEWAY, "finance");
        NodeState state = NodeState.freshInit(100L, 1L, "exclusiveGw", 1);

        NodeExecutionResult result = executor.execute(new NodeExecutionCommand(
                ExecutionToken.root(1001L, "exclusiveGw"),
                state,
                List.of(),
                Map.of(),
                definition,
                key -> definition.graph().node(key).orElseThrow()));

        assertEquals(KernelSignal.SignalType.MOVE, result.signals().getFirst().type());
        assertEquals("finance", result.signals().getFirst().targetNodeKey());
    }

    @Test
    /** 方法说明：并行网关 mode 由当前节点 NodeType 决定，不依赖 assemble 预计算的 mode 表。 */
    void parallelModeComesFromNodeTypeOnDefinition() {
        GatewayNodeExecutor executor = new GatewayNodeExecutor();
        CompiledDefinition definition = definitionWithTargets("parallelGw", NodeType.PARALLEL_GATEWAY, "a", "b");
        NodeState state = NodeState.freshInit(100L, 1L, "parallelGw", 1);

        NodeExecutionResult result = executor.execute(new NodeExecutionCommand(
                ExecutionToken.root(1001L, "parallelGw"),
                state,
                List.of(),
                Map.of(),
                definition,
                key -> definition.graph().node(key).orElseThrow()));

        assertEquals(KernelSignal.SignalType.FORK, result.signals().getFirst().type());
        assertEquals(2, result.signals().getFirst().forkTargetNodeKeys().size());
    }

    /** 方法说明：构造带指定网关类型与出边的编译制品。 */
    private static CompiledDefinition definitionWithTargets(String gatewayKey, NodeType type, String... targets) {
        ExecutionGraphNode node = ExecutionGraphNode.gateway(gatewayKey, type);
        ExecutionGraph graph = new ExecutionGraph(1L, 1, Map.of(gatewayKey, node));
        RouteTable routeTable = new RouteTable(Map.of(gatewayKey, Stream.of(targets)
                .map(target -> new Edge(target, null, null))
                .collect(Collectors.toList())));
        return new CompiledDefinition(
                graph, gatewayKey, routeTable,
                JoinDependency.empty(),
                Set.of(gatewayKey), List.of());
    }
}
