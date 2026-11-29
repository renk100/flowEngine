/** 模块说明：验证 StartNodeExecutor 与 EndNodeExecutor 的节点调度行为。 */
package com.workflow.runtime.node;

import com.workflow.changeset.ChangeSet;
import com.workflow.common.enums.NodeStatus;
import com.workflow.definition.compiler.ExpressionParser;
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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class StartEndNodeExecutorTest {

    @Test
    /** 方法说明：验证起始节点按路由决策表发出 Move 信号。 */
    void startNodeExecutorEmitsMoveToFirstTransitionTarget() {
        ExecutionGraphNode nodeDef = ExecutionGraphNode.start("start", 8);
        CompiledDefinition definition = definitionWithEdges("start", List.of("leaderApprove"));
        StartNodeExecutor executor = new StartNodeExecutor(key -> nodeDef);

        ExecutionToken token = ExecutionToken.root(1001L, "start");
        NodeState state = NodeState.freshInit(100L, 1L, "start", 1);
        NodeExecutionCommand cmd = new NodeExecutionCommand(token, state, List.of(), Map.of(),
                definition, key -> definition.graph().node(key).orElseThrow());

        NodeExecutionResult result = executor.execute(cmd);

        assertEquals(1, result.signals().size());
        assertTrue(result.signals().getFirst().requiresScheduling());
        assertEquals("leaderApprove", result.signals().getFirst().targetNodeKey());
    }

    @Test
    /** 方法说明：验证 start 条件线命中时走条件目标（并行语义下单目标退化为 MOVE）。 */
    void startNodeExecutorRoutesByConditionalEdgeWhenFormFieldMatches() {
        ExecutionGraphNode nodeDef = ExecutionGraphNode.start("start", 8);
        CompiledDefinition definition = conditionalDefinition("start", "amount > 1000", "riskApproval");
        StartNodeExecutor executor = new StartNodeExecutor(key -> nodeDef);

        ExecutionToken token = ExecutionToken.root(1001L, "start");
        NodeState state = NodeState.freshInit(100L, 1L, "start", 1);
        // 实例启动表单字段 amount=2000 → 条件命中
        NodeExecutionCommand cmd = new NodeExecutionCommand(token, state, List.of(), Map.of("amount", 2000),
                definition, key -> definition.graph().node(key).orElseThrow());

        NodeExecutionResult result = executor.execute(cmd);

        assertEquals(1, result.signals().size());
        KernelSignal signal = result.signals().getFirst();
        assertEquals(KernelSignal.SignalType.MOVE, signal.type());
        assertEquals("riskApproval", signal.targetNodeKey());
    }

    @Test
    /** 方法说明：验证并行语义——多条条件线命中 + 无条件线存在时全部并行扇出（union 而非排他）。 */
    void startNodeExecutorForksAllMatchingConditionalsPlusUnconditional() {
        ExecutionGraphNode nodeDef = ExecutionGraphNode.start("start", 8);
        // 条件线 amount>1000 → riskApproval；条件线 category=IT → itApproval；无条件线 → normalApproval
        Map<String, List<Edge>> edges = new java.util.LinkedHashMap<>();
        edges.put("start", List.of(
                new Edge("riskApproval", null, ExpressionParser.compile("amount > 1000")),
                new Edge("itApproval", null, ExpressionParser.compile("category == 'IT'")),
                new Edge("normalApproval", null, null)));
        CompiledDefinition definition = new CompiledDefinition(
                new ExecutionGraph(1L, 1, Map.of("start", nodeDef)), "start",
                new RouteTable(edges), JoinDependency.empty(), Set.of("start"), List.of());
        StartNodeExecutor executor = new StartNodeExecutor(key -> nodeDef);

        ExecutionToken token = ExecutionToken.root(1001L, "start");
        NodeState state = NodeState.freshInit(100L, 1L, "start", 1);
        // amount=2000 命中条件1、category=IT 命中条件2、无条件线始终执行 → 三个出口并行
        NodeExecutionCommand cmd = new NodeExecutionCommand(token, state, List.of(),
                Map.of("amount", 2000, "category", "IT"),
                definition, key -> definition.graph().node(key).orElseThrow());

        NodeExecutionResult result = executor.execute(cmd);

        KernelSignal signal = result.signals().getFirst();
        assertEquals(KernelSignal.SignalType.FORK, signal.type(), "多条出口应并行扇出");
        assertEquals(List.of("riskApproval", "itApproval", "normalApproval"),
                signal.forkTargetNodeKeys());
    }

    @Test
    /** 方法说明：验证无条件线始终执行（不是条件未命中时的兜底）——条件命中时无条件线也并行走。 */
    void startNodeExecutorUnconditionalEdgeRunsTogetherWithMatchedConditional() {
        ExecutionGraphNode nodeDef = ExecutionGraphNode.start("start", 8);
        Map<String, List<Edge>> edges = new java.util.LinkedHashMap<>();
        edges.put("start", List.of(
                new Edge("riskApproval", null, ExpressionParser.compile("amount > 1000")),
                new Edge("normalApproval", null, null)));
        CompiledDefinition definition = new CompiledDefinition(
                new ExecutionGraph(1L, 1, Map.of("start", nodeDef)), "start",
                new RouteTable(edges), JoinDependency.empty(), Set.of("start"), List.of());
        StartNodeExecutor executor = new StartNodeExecutor(key -> nodeDef);

        ExecutionToken token = ExecutionToken.root(1001L, "start");
        NodeState state = NodeState.freshInit(100L, 1L, "start", 1);
        // 条件命中（amount=2000）→ 条件线 + 无条件线都要走
        NodeExecutionCommand cmd = new NodeExecutionCommand(token, state, List.of(),
                Map.of("amount", 2000), definition, key -> definition.graph().node(key).orElseThrow());

        NodeExecutionResult result = executor.execute(cmd);

        KernelSignal signal = result.signals().getFirst();
        assertEquals(KernelSignal.SignalType.FORK, signal.type());
        assertEquals(List.of("riskApproval", "normalApproval"), signal.forkTargetNodeKeys());
    }

    @Test
    /** 方法说明：验证条件未命中时无条件线仍走（并行语义下无条件线不是"仅兜底"）。 */
    void startNodeExecutorTakesUnconditionalEvenWhenConditionMisses() {
        ExecutionGraphNode nodeDef = ExecutionGraphNode.start("start", 8);
        Map<String, List<Edge>> edges = new java.util.LinkedHashMap<>();
        edges.put("start", List.of(
                new Edge("riskApproval", null, ExpressionParser.compile("amount > 1000")),
                new Edge("normalApproval", null, null)));
        CompiledDefinition definition = new CompiledDefinition(
                new ExecutionGraph(1L, 1, Map.of("start", nodeDef)), "start",
                new RouteTable(edges), JoinDependency.empty(), Set.of("start"), List.of());
        StartNodeExecutor executor = new StartNodeExecutor(key -> nodeDef);

        ExecutionToken token = ExecutionToken.root(1001L, "start");
        NodeState state = NodeState.freshInit(100L, 1L, "start", 1);
        // amount=100 → 条件未命中，但无条件线始终执行
        NodeExecutionCommand cmd = new NodeExecutionCommand(token, state, List.of(), Map.of("amount", 100),
                definition, key -> definition.graph().node(key).orElseThrow());

        NodeExecutionResult result = executor.execute(cmd);

        KernelSignal signal = result.signals().getFirst();
        assertEquals(KernelSignal.SignalType.MOVE, signal.type());
        assertEquals("normalApproval", signal.targetNodeKey());
    }

    @Test
    /** 方法说明：验证 start 仅配置条件线且全未命中、无无条件线时 fail-open 为 NONE（不崩溃）。 */
    void startNodeExecutorFailsOpenToNoneWhenNoConditionMatchesWithoutUnconditional() {
        ExecutionGraphNode nodeDef = ExecutionGraphNode.start("start", 8);
        CompiledDefinition definition = conditionalDefinition("start", "amount > 1000", "riskApproval");
        StartNodeExecutor executor = new StartNodeExecutor(key -> nodeDef);

        ExecutionToken token = ExecutionToken.root(1001L, "start");
        NodeState state = NodeState.freshInit(100L, 1L, "start", 1);
        NodeExecutionCommand cmd = new NodeExecutionCommand(token, state, List.of(), Map.of("amount", 100),
                definition, key -> definition.graph().node(key).orElseThrow());

        NodeExecutionResult result = executor.execute(cmd);

        assertEquals(KernelSignal.SignalType.NONE, result.signals().getFirst().type());
    }

    @Test
    /** 方法说明：验证起始节点多条无条件线时走真 fork 扇出。 */
    void startNodeExecutorFansOutViaForkWhenMultipleUnconditionalEdges() {
        ExecutionGraphNode nodeDef = ExecutionGraphNode.start("start", 8);
        CompiledDefinition definition = definitionWithEdges("start", List.of("branchA", "branchB"));
        StartNodeExecutor executor = new StartNodeExecutor(key -> nodeDef);

        ExecutionToken token = ExecutionToken.root(1001L, "start");
        NodeState state = NodeState.freshInit(100L, 1L, "start", 1);
        NodeExecutionCommand cmd = new NodeExecutionCommand(token, state, List.of(), Map.of(),
                definition, key -> definition.graph().node(key).orElseThrow());

        NodeExecutionResult result = executor.execute(cmd);

        assertEquals(1, result.signals().size());
        KernelSignal signal = result.signals().getFirst();
        assertEquals(KernelSignal.SignalType.FORK, signal.type());
        assertEquals(List.of("branchA", "branchB"), signal.forkTargetNodeKeys());
    }

    @Test
    /** 方法说明：验证起始节点无出线时返回 NONE 信号。 */
    void startNodeExecutorEmitsNoneWhenNoTransition() {
        ExecutionGraphNode nodeDef = ExecutionGraphNode.start("start", 8);
        CompiledDefinition definition = definitionWithEdges("start", List.of());
        StartNodeExecutor executor = new StartNodeExecutor(key -> nodeDef);

        ExecutionToken token = ExecutionToken.root(1001L, "start");
        NodeState state = NodeState.freshInit(100L, 1L, "start", 1);
        NodeExecutionCommand cmd = new NodeExecutionCommand(token, state, List.of(), Map.of(),
                definition, key -> definition.graph().node(key).orElseThrow());

        NodeExecutionResult result = executor.execute(cmd);

        assertEquals(1, result.signals().size());
        assertEquals(KernelSignal.SignalType.NONE, result.signals().getFirst().type());
    }

    @Test
    /** 方法说明：验证终止节点标记终态变更并返回 NONE 信号。 */
    void endNodeExecutorEmitsTerminalStatusAndNoScheduling() {
        EndNodeExecutor executor = new EndNodeExecutor(NodeStatus.VOIDED);

        ExecutionToken token = ExecutionToken.root(1001L, "end");
        NodeState state = NodeState.freshInit(100L, 1L, "end", 1);
        NodeExecutionCommand cmd = new NodeExecutionCommand(token, state, List.of(), Map.of());

        NodeExecutionResult result = executor.execute(cmd);

        ChangeSet changeSet = result.changeSet();
        assertNotNull(changeSet.getNodeStatusChange());
        assertEquals(NodeStatus.VOIDED, changeSet.getNodeStatusChange().newStatus());
        assertEquals(1, result.signals().size());
        assertEquals(KernelSignal.SignalType.NONE, result.signals().getFirst().type());
    }

    @Test
    /** 方法说明：默认 End 节点代表正常完成，而不是取消或作废。 */
    void defaultEndNodeUsesApprovedTerminalStatus() {
        EndNodeExecutor executor = new EndNodeExecutor();
        NodeState state = NodeState.freshInit(100L, 1L, "end", 1);
        NodeExecutionResult result = executor.execute(new NodeExecutionCommand(
                ExecutionToken.root(1001L, "end"), state, List.of(), Map.of()));

        assertEquals(NodeStatus.APPROVED, result.changeSet().getNodeStatusChange().newStatus());
    }

    /** 方法说明：构建指定节点多条无条件出线的编译制品。 */
    private static CompiledDefinition definitionWithEdges(String from, List<String> targets) {
        ExecutionGraphNode node = ExecutionGraphNode.start(from, 8);
        ExecutionGraph graph = new ExecutionGraph(1L, 1, Map.of(from, node));
        return new CompiledDefinition(graph, from,
                new RouteTable(Map.of(from, targets.stream()
                        .map(target -> new Edge(target, null, null))
                        .toList())),
                JoinDependency.empty(), Set.of(from), List.of());
    }

    /** 方法说明：构建 start 带一条条件线的编译制品（条件表达式编译为 ExpressionIR）。 */
    private static CompiledDefinition conditionalDefinition(String from, String condition, String target) {
        ExecutionGraphNode node = ExecutionGraphNode.start(from, 8);
        ExecutionGraph graph = new ExecutionGraph(1L, 1, Map.of(from, node));
        Edge edge = new Edge(target, null,
                com.workflow.definition.compiler.ExpressionParser.compile(condition));
        return new CompiledDefinition(graph, from, new RouteTable(Map.of(from, List.of(edge))),
                JoinDependency.empty(), Set.of(from), List.of());
    }
}
