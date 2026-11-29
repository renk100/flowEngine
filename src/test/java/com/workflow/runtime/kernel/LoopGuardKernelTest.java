/** 模块说明：验证 Workflow Kernel 对编译制品 loopGuard 的运行时限次保护。 */
package com.workflow.runtime.kernel;

import com.workflow.changeset.ChangeSet;
import com.workflow.definition.compiler.JsonDefinitionCompiler;
import com.workflow.definition.model.CompiledDefinition;
import com.workflow.definition.model.ExecutionGraph;
import com.workflow.definition.model.ExecutionGraphNode;
import com.workflow.runtime.model.ExecutionToken;
import com.workflow.runtime.node.KernelSignal;
import com.workflow.runtime.node.NodeExecutionCommand;
import com.workflow.runtime.node.NodeExecutionResult;
import com.workflow.runtime.state.NodeState;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;

class LoopGuardKernelTest {
    @Test
    void stopsAutomaticCycleAfterCompiledLoopGuard() {
        String json = """
                {"processDefId":1,"version":1,"startNodeKey":"loop","nodes":[
                  {"key":"loop","type":"SERVICE_TASK","loopGuard":2,"edges":[{"target":"loop"}]}
                ]}
                """;
        CompiledDefinition definition = new JsonDefinitionCompiler().compileArtifacts(json);
        var loopingExecutor = (com.workflow.runtime.node.NodeExecutor) command ->
                new NodeExecutionResult(new ChangeSet(), List.of(KernelSignal.moveTo("loop", 1)));
        WorkflowKernel kernel = new DefaultWorkflowKernel(
                loopingExecutor,
                null,
                new com.workflow.runtime.token.DefaultExecutionTokenManager(() -> 8001L),
                definition);
        NodeExecutionCommand command = new NodeExecutionCommand(
                ExecutionToken.root(9001L, "loop", 1L, 1),
                NodeState.freshInit(1001L, 1L, "loop", 1), List.of(), Map.of(), definition, null);

        assertThrows(LoopGuardExceededException.class, () -> kernel.schedule(command));
    }

    @Test
    /** 方法说明：未声明 loopGuard（=0）的普通节点自动流转不应触发限次，且计数器被重置为 0。 */
    void zeroGuardNodesNeverTripLoopGuard() {
        // 手工构造一个 loopGuard=0 的执行图，模拟普通（无自环）节点；回到审批等待等场景不应误伤。
        ExecutionGraphNode node = new ExecutionGraphNode(
                "step", com.workflow.common.enums.NodeType.APPROVAL, null, 1.0,
                8, null, List.of(), List.of(), 0, null, null);
        CompiledDefinition definition = new CompiledDefinition(
                new ExecutionGraph(1L, 1, Map.of("step", node)),
                "step", com.workflow.definition.model.RouteTable.empty(),
                com.workflow.definition.model.JoinDependency.empty(), java.util.Set.of("step"), List.of());
        var alwaysMove = (com.workflow.runtime.node.NodeExecutor) command ->
                new NodeExecutionResult(new ChangeSet(), List.of(KernelSignal.moveTo("step", 8)));
        WorkflowKernel kernel = new DefaultWorkflowKernel(
                alwaysMove,
                null,
                new com.workflow.runtime.token.DefaultExecutionTokenManager(() -> 8002L),
                definition);
        NodeExecutionCommand command = new NodeExecutionCommand(
                ExecutionToken.root(9002L, "step", 1L, 1),
                NodeState.freshInit(1002L, 2L, "step", 1), List.of(), Map.of(), definition, null);

        assertDoesNotThrow(() -> kernel.schedule(command));
        // loopGuard=0 时每次经过都重置计数器，不会随实例生命周期累积导致 WF-2201
        assertEquals(0, kernel.schedule(command).token().loopCounter());
    }
}
