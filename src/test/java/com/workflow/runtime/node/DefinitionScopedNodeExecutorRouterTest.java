/** 模块说明：验证定义级 NodeExecutor 路由器按编译制品作用域路由。 */
package com.workflow.runtime.node;

import com.workflow.common.enums.NodeType;
import com.workflow.common.enums.SignStrategyType;
import com.workflow.definition.model.CompiledDefinition;
import com.workflow.definition.model.Edge;
import com.workflow.definition.model.ExecutionGraph;
import com.workflow.definition.model.ExecutionGraphNode;
import com.workflow.definition.model.JoinDependency;
import com.workflow.definition.model.RouteTable;
import com.workflow.runtime.applier.DefaultPlannedActionApplier;
import com.workflow.runtime.model.ExecutionToken;
import com.workflow.runtime.planner.ApprovalPlanner;
import com.workflow.runtime.planner.strategy.CountersignStrategy;
import com.workflow.runtime.state.NodeState;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;

class DefinitionScopedNodeExecutorRouterTest {

    /** 方法说明：构建包含审批与排他网关节点的编译制品。 */
    private CompiledDefinition buildDefinition() {
        Map<String, ExecutionGraphNode> nodes = Map.of(
                "approve", ExecutionGraphNode.approval(
                        "approve", SignStrategyType.COUNTERSIGN, 1.0, 8, List.of()),
                "gateway", ExecutionGraphNode.gateway("gateway", NodeType.EXCLUSIVE_GATEWAY));
        ExecutionGraph graph = new ExecutionGraph(200L, 1, nodes);
        RouteTable routeTable = new RouteTable(Map.of(
                "approve", List.of(new Edge("gateway", null, null)),
                "gateway", List.of(new Edge("end", null, null))));
        return new CompiledDefinition(
                graph, "approve", routeTable,
                JoinDependency.empty(),
                Set.of("approve", "gateway", "end"),
                List.of("Normalize", "SemanticCheck", "GraphOptimize"));
    }

    /** 方法说明：构建共享节点执行器。 */
    private DefinitionScopedNodeExecutorRouter buildRouter() {
        ApprovalPlanner planner = new ApprovalPlanner(Map.of(SignStrategyType.COUNTERSIGN, new CountersignStrategy()));
        NodeDefinitionProvider provider = key -> ExecutionGraphNode.approval(
                key, SignStrategyType.COUNTERSIGN, 1.0, 8, List.of());
        NodeExecutor approval = new ApprovalNodeExecutor(planner, new DefaultPlannedActionApplier(), provider);
        NodeExecutor start = new StartNodeExecutor(provider);
        NodeExecutor end = new EndNodeExecutor();
        return new DefinitionScopedNodeExecutorRouter(approval, start, end, approval);
    }

    @Test
    /** 方法说明：验证无编译制品命令回退到默认审批运行时。 */
    void routesToFallbackWhenNoCompiledDefinition() {
        DefinitionScopedNodeExecutorRouter router = buildRouter();
        NodeState nodeState = NodeState.freshInit(1001L, 11L, "approve", 1);

        NodeExecutionResult result = router.execute(new NodeExecutionCommand(
                ExecutionToken.root(9001L, "approve"),
                nodeState,
                List.of(),
                Map.of()));

        assertEquals(KernelSignal.SignalType.NONE, result.signals().getFirst().type());
    }

    @Test
    /** 方法说明：验证带编译制品的命令将网关路由到该定义的路由决策表。 */
    void routesGatewayToDefinitionJumpTable() {
        DefinitionScopedNodeExecutorRouter router = buildRouter();
        CompiledDefinition definition = buildDefinition();
        NodeState nodeState = NodeState.freshInit(1001L, 11L, "gateway", 1);

        NodeExecutionResult result = router.execute(new NodeExecutionCommand(
                ExecutionToken.root(9001L, "gateway"),
                nodeState,
                List.of(),
                Map.of(),
                definition,
                definitionNodeProvider(definition)));

        assertEquals(KernelSignal.SignalType.MOVE, result.signals().getFirst().type());
        assertEquals("end", result.signals().getFirst().targetNodeKey());
    }

    /** 方法说明：构建命令级的节点定义提供者。 */
    private NodeDefinitionProvider definitionNodeProvider(CompiledDefinition definition) {
        return key -> definition.graph().node(key).orElseThrow();
    }

    @Test
    /** 方法说明：生产装配（注入自动节点执行器）下网关仍走路由决策表，不被自动运行时误拦截。 */
    void routesGatewayToJumpTableEvenWhenAutomaticExecutorWired() {
        ApprovalPlanner planner = new ApprovalPlanner(Map.of(SignStrategyType.COUNTERSIGN, new CountersignStrategy()));
        NodeExecutor approval = new ApprovalNodeExecutor(planner, new DefaultPlannedActionApplier(),
                key -> ExecutionGraphNode.approval(key, SignStrategyType.COUNTERSIGN, 1.0, 8, List.of()));
        DefinitionScopedNodeExecutorRouter router = new DefinitionScopedNodeExecutorRouter(
                approval, new StartNodeExecutor(key -> null), new EndNodeExecutor(), approval,
                new AutomaticNodeExecutor(Map.of()));
        CompiledDefinition definition = buildDefinition();
        NodeState nodeState = NodeState.freshInit(1001L, 11L, "gateway", 1);

        NodeExecutionResult result = router.execute(new NodeExecutionCommand(
                ExecutionToken.root(9001L, "gateway"),
                nodeState,
                List.of(),
                Map.of(),
                definition,
                definitionNodeProvider(definition)));

        assertEquals(KernelSignal.SignalType.MOVE, result.signals().getFirst().type());
        assertEquals("end", result.signals().getFirst().targetNodeKey());
    }

    @Test
    /** 方法说明：路由只认 NodeType，起始节点 key 不必叫 start。 */
    void routesStartByNodeTypeNotByNodeDefKey() {
        DefinitionScopedNodeExecutorRouter router = buildRouter();
        Map<String, ExecutionGraphNode> nodes = Map.of(
                "begin", ExecutionGraphNode.start("begin", 8));
        ExecutionGraph graph = new ExecutionGraph(300L, 1, nodes);
        RouteTable routeTable = new RouteTable(Map.of(
                "begin", List.of(new Edge("approve", null, null))));
        CompiledDefinition definition = new CompiledDefinition(
                graph, "begin", routeTable, JoinDependency.empty(),
                Set.of("begin"), List.of());
        NodeState nodeState = NodeState.freshInit(1001L, 11L, "begin", 1);

        NodeExecutionResult result = router.execute(new NodeExecutionCommand(
                ExecutionToken.root(9001L, "begin"),
                nodeState,
                List.of(),
                Map.of(),
                definition,
                definitionNodeProvider(definition)));

        assertEquals(KernelSignal.SignalType.MOVE, result.signals().getFirst().type());
        assertEquals("approve", result.signals().getFirst().targetNodeKey());
    }

    @Test
    /** 方法说明：不同定义可以复用同一 nodeDefKey，路由器按各自图上的 NodeType 分发。 */
    void sameNodeDefKeyDifferentTypesUseTypeNotCachedKeyMap() {
        DefinitionScopedNodeExecutorRouter router = buildRouter();

        CompiledDefinition startDef = new CompiledDefinition(
                new ExecutionGraph(401L, 1, Map.of(
                        "foo", ExecutionGraphNode.start("foo", 8))),
                "foo",
                new RouteTable(Map.of("foo", List.of(new Edge("next", null, null)))),
                JoinDependency.empty(),
                Set.of("foo"), List.of());
        NodeExecutionResult startResult = router.execute(new NodeExecutionCommand(
                ExecutionToken.root(1L, "foo"),
                NodeState.freshInit(1L, 1L, "foo", 1),
                List.of(), Map.of(), startDef, definitionNodeProvider(startDef)));
        assertEquals("next", startResult.signals().getFirst().targetNodeKey());

        CompiledDefinition gatewayDef = new CompiledDefinition(
                new ExecutionGraph(402L, 1, Map.of(
                        "foo", ExecutionGraphNode.gateway("foo", NodeType.EXCLUSIVE_GATEWAY))),
                "foo",
                new RouteTable(Map.of("foo", List.of(new Edge("end", null, null)))),
                JoinDependency.empty(),
                Set.of("foo"), List.of());
        NodeExecutionResult gatewayResult = router.execute(new NodeExecutionCommand(
                ExecutionToken.root(2L, "foo"),
                NodeState.freshInit(2L, 2L, "foo", 1),
                List.of(), Map.of(), gatewayDef, definitionNodeProvider(gatewayDef)));
        assertEquals("end", gatewayResult.signals().getFirst().targetNodeKey());
    }

    @Test
    /**
     * 方法说明：共享执行器必须从命令携带的编译定义读取网关、子流程和多实例配置，
     * 不能依赖构造时捕获的另一份流程定义配置。
     */
    void sharedExecutorsReadConfigurationFromEachCommandDefinition() {
        GatewayNodeExecutor gatewayExecutor = new GatewayNodeExecutor();
        CompiledDefinition gatewayDefinition = new CompiledDefinition(
                new ExecutionGraph(501L, 1, Map.of(
                        "route", ExecutionGraphNode.gateway("route", NodeType.EXCLUSIVE_GATEWAY))),
                "route",
                new RouteTable(Map.of("route", List.of(new Edge("gateway-target", null, null)))),
                JoinDependency.empty(), Set.of("route"), List.of());
        NodeExecutionResult gatewayResult = gatewayExecutor.execute(new NodeExecutionCommand(
                ExecutionToken.root(1L, "route"), NodeState.freshInit(1L, 1L, "route", 1),
                List.of(), Map.of(), gatewayDefinition, definitionNodeProvider(gatewayDefinition)));
        assertEquals("gateway-target", gatewayResult.signals().getFirst().targetNodeKey());

        SubProcessNodeExecutor subProcessExecutor = new SubProcessNodeExecutor(null);
        CompiledDefinition subProcessDefinition = new CompiledDefinition(
                new ExecutionGraph(502L, 1, Map.of(
                        "sub", ExecutionGraphNode.subProcess("sub", "sub-target"))),
                "sub", RouteTable.empty(), JoinDependency.empty(), Set.of("sub"), List.of());
        NodeExecutionResult subProcessResult = subProcessExecutor.execute(new NodeExecutionCommand(
                ExecutionToken.root(2L, "sub"), NodeState.freshInit(2L, 2L, "sub", 1),
                List.of(), Map.of(), subProcessDefinition, definitionNodeProvider(subProcessDefinition)));
        assertEquals("sub-target", subProcessResult.signals().getFirst().targetNodeKey());

        MultiInstanceNodeExecutor multiInstanceExecutor = new MultiInstanceNodeExecutor(List.of("stale-target"));
        CompiledDefinition multiInstanceDefinition = new CompiledDefinition(
                new ExecutionGraph(503L, 1, Map.of(
                        "multi", ExecutionGraphNode.multiInstance("multi", List.of("item-a", "item-b")))),
                "multi", RouteTable.empty(), JoinDependency.empty(), Set.of("multi"), List.of());
        NodeExecutionResult multiInstanceResult = multiInstanceExecutor.execute(new NodeExecutionCommand(
                ExecutionToken.root(3L, "multi"), NodeState.freshInit(3L, 3L, "multi", 1),
                List.of(), Map.of(), multiInstanceDefinition, definitionNodeProvider(multiInstanceDefinition)));
        assertEquals(List.of("item-a", "item-b"), multiInstanceResult.signals().getFirst().forkTargetNodeKeys());
    }

    @Test
    /** 方法说明：服务/脚本/定时节点在未注册处理器时 fail-closed，禁止静默当作网关推进。 */
    void automaticNodesFailClosedWhenNoHandlerRegistered() {
        ApprovalPlanner planner = new ApprovalPlanner(Map.of(SignStrategyType.COUNTERSIGN, new CountersignStrategy()));
        NodeExecutor approval = new ApprovalNodeExecutor(planner, new DefaultPlannedActionApplier(),
                key -> ExecutionGraphNode.approval(key, SignStrategyType.COUNTERSIGN, 1.0, 8, List.of()));
        DefinitionScopedNodeExecutorRouter router = new DefinitionScopedNodeExecutorRouter(
                approval, new StartNodeExecutor(key -> null), new EndNodeExecutor(), approval,
                new AutomaticNodeExecutor(Map.of()));
        Map<String, ExecutionGraphNode> nodes = Map.of(
                "service", new ExecutionGraphNode("service", NodeType.SERVICE_TASK, null,
                        1.0, 0, null, List.of(), List.of(), 0, null, null));
        ExecutionGraph graph = new ExecutionGraph(201L, 1, nodes);
        CompiledDefinition definition = new CompiledDefinition(
                graph, "service", RouteTable.empty(), JoinDependency.empty(),
                Set.of("service"), List.of("Normalize", "SemanticCheck", "GraphOptimize"));
        NodeState nodeState = NodeState.freshInit(1001L, 11L, "service", 1);

        IllegalStateException ex = org.junit.jupiter.api.Assertions.assertThrows(IllegalStateException.class,
                () -> router.execute(new NodeExecutionCommand(
                        ExecutionToken.root(9001L, "service"),
                        nodeState,
                        List.of(),
                        Map.of(),
                        definition,
                        definitionNodeProvider(definition))));
        org.junit.jupiter.api.Assertions.assertTrue(ex.getMessage().contains("No idempotent handler"),
                "期望自动节点未注册处理器时 fail-closed，实际异常=" + ex.getMessage());
    }
}
