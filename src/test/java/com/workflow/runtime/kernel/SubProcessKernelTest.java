/** 模块说明：验证 SubProcess 与 MultiInstance Node Executor 功能。 */
package com.workflow.runtime.kernel;

import com.workflow.runtime.model.ExecutionToken;
import com.workflow.runtime.node.MultiInstanceNodeExecutor;
import com.workflow.runtime.node.NodeExecutionCommand;
import com.workflow.runtime.node.NodeExecutionResult;
import com.workflow.runtime.state.NodeState;
import com.workflow.runtime.node.SubProcessNodeExecutor;
import com.workflow.runtime.node.EndNodeExecutor;
import com.workflow.runtime.node.NodeExecutorResolver;
import com.workflow.runtime.model.TokenState;
import com.workflow.definition.compiler.JsonDefinitionCompiler;
import com.workflow.definition.model.CompiledDefinition;
import com.workflow.definition.model.ExecutionGraph;
import com.workflow.definition.model.ExecutionGraphNode;
import com.workflow.definition.model.JoinDependency;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SubProcessKernelTest {

    @Test
    /** 方法说明：子流程节点执行器输出移动到子流程起始节点的调度信号。 */
    void subProcessNodeExecutorEmitsMoveToStartNodeSignal() {
        var executor = new SubProcessNodeExecutor("subStartNode");
        ExecutionToken root = ExecutionToken.root(1001L, "subProcessTask");
        NodeState state = NodeState.freshInit(100L, 1L, "subProcessTask", 1);
        NodeExecutionCommand cmd = new NodeExecutionCommand(root, state, List.of(), Map.of());

        NodeExecutionResult result = executor.execute(cmd);

        assertEquals(1, result.signals().size());
        assertEquals("subStartNode", result.signals().getFirst().targetNodeKey());
    }

    @Test
    /** 方法说明：共享子流程运行时从命令里的图节点读取起始 key，构造器占位值不得覆盖定义。 */
    void subProcessReadsStartKeyFromCompiledDefinition() {
        var executor = new SubProcessNodeExecutor("constructorPlaceholder");
        CompiledDefinition definition = new CompiledDefinition(
                new ExecutionGraph(1L, 1, Map.of(
                        "subProcessTask", ExecutionGraphNode.subProcess("subProcessTask", "fromDefinition"))),
                "subProcessTask", com.workflow.definition.model.RouteTable.empty(), JoinDependency.empty(),
                Set.of("subProcessTask"), List.of());
        NodeExecutionCommand cmd = new NodeExecutionCommand(
                ExecutionToken.root(1001L, "subProcessTask"),
                NodeState.freshInit(100L, 1L, "subProcessTask", 1),
                List.of(), Map.of(), definition, key -> definition.graph().node(key).orElseThrow());

        assertEquals("fromDefinition", executor.execute(cmd).signals().getFirst().targetNodeKey());
    }

    @Test
    /** 方法说明：多实例节点执行器为每个实例目标输出可调度的并行 Fork 信号。 */
    void multiInstanceNodeExecutorEmitsForkSignalForParallelTokens() {
        var executor = new MultiInstanceNodeExecutor(List.of("item1", "item2", "item3"));
        ExecutionToken root = ExecutionToken.root(1001L, "multiInstanceTask");
        NodeState state = NodeState.freshInit(100L, 1L, "multiInstanceTask", 1);
        NodeExecutionCommand cmd = new NodeExecutionCommand(root, state, List.of(), Map.of());

        NodeExecutionResult result = executor.execute(cmd);

        assertEquals(1, result.signals().size());
        assertTrue(result.signals().getFirst().requiresScheduling());
        assertEquals(3, result.signals().getFirst().forkTargetNodeKeys().size());
    }

    @Test
    /** 方法说明：子 Scope 到达 END 时必须标记 COMPLETED 并返回父 Scope 完成事件。 */
    void scopedTokenCompletesAtEndAndEmitsParentCompletion() {
        NodeExecutorResolver resolver = command ->
                "end".equals(command.token().currentNodeKey()) ? new EndNodeExecutor() : null;
        var kernel = new DefaultWorkflowKernel(
                new EndNodeExecutor(), resolver,
                new com.workflow.runtime.token.DefaultExecutionTokenManager(() -> 7001L),
                new JsonDefinitionCompiler().compileArtifacts(
                        "{\"processDefId\":1,\"version\":1,\"startNodeKey\":\"end\",\"nodes\":[{\"key\":\"end\",\"type\":\"END\"}]}"));
        ExecutionToken child = ExecutionToken.child(
                8001L, 7000L, "end", com.workflow.runtime.model.ScopeType.SUB_PROCESS);
        NodeExecutionCommand command = new NodeExecutionCommand(
                child, NodeState.freshInit(1L, 1L, "end", 1), List.of(), Map.of());

        KernelResult result = kernel.dispatch(command);

        assertEquals(TokenState.COMPLETED, result.token().tokenState());
        assertEquals(7000L, result.scopeCompletion().parentTokenId());
    }
}
