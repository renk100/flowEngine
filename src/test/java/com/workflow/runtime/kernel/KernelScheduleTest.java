/** 模块说明：验证 DefaultWorkflowKernel 的 schedule 自动流转链和 NodeExecutorResolver 路由。 */
package com.workflow.runtime.kernel;

import com.workflow.changeset.ChangeSet;
import com.workflow.runtime.token.DefaultExecutionTokenManager;
import com.workflow.runtime.model.ExecutionToken;
import com.workflow.runtime.node.KernelSignal;
import com.workflow.runtime.node.NodeExecutionCommand;
import com.workflow.runtime.node.NodeExecutionResult;
import com.workflow.runtime.node.NodeExecutor;
import com.workflow.runtime.node.NodeExecutorResolver;
import com.workflow.runtime.state.NodeState;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;

class KernelScheduleTest {

    @Test
    /** 方法说明：验证 schedule 按 chainDepth 自动流转 start -> gateway -> approve -> end 链路。 */
    void scheduleAutoFollowsMoveChainUntilDepthZero() {
        NodeExecutor startExecutor = cmd -> new NodeExecutionResult(
                new ChangeSet(),
                List.of(KernelSignal.moveTo("gateway", 2)));
        NodeExecutor gatewayExecutor = cmd -> new NodeExecutionResult(
                new ChangeSet(),
                List.of(KernelSignal.moveTo("approve", 1)));
        NodeExecutor approveExecutor = cmd -> new NodeExecutionResult(
                new ChangeSet(),
                List.of(KernelSignal.moveTo("end", 0)));

        NodeExecutorResolver resolver = command -> switch (command.token().currentNodeKey()) {
            case "start" -> startExecutor;
            case "gateway" -> gatewayExecutor;
            case "approve" -> approveExecutor;
            default -> null;
        };
        NodeExecutor fallback = cmd -> new NodeExecutionResult(
                new ChangeSet(), List.of(KernelSignal.none()));

        var executionTokenManager = new DefaultExecutionTokenManager(new AtomicLong(8000L)::incrementAndGet);
        var kernel = new DefaultWorkflowKernel(
                fallback, resolver, executionTokenManager, null);

        ExecutionToken root = ExecutionToken.root(1001L, "start");
        NodeState state = NodeState.freshInit(100L, 1L, "start", 1);
        NodeExecutionCommand command = new NodeExecutionCommand(root, state, List.of(), Map.of());

        KernelResult result = kernel.schedule(command);

        assertEquals("end", result.token().currentNodeKey());
    }

    @Test
    /** 方法说明：验证 schedule 遇到 NONE 信号时停止自动流转。 */
    void scheduleStopsWhenNodeEmitsNoneSignal() {
        NodeExecutor endExecutor = cmd -> new NodeExecutionResult(
                new ChangeSet(),
                List.of(KernelSignal.none()));

        var executionTokenManager = new DefaultExecutionTokenManager(new AtomicLong(8000L)::incrementAndGet);
        var kernel = new DefaultWorkflowKernel(endExecutor, null, executionTokenManager, null);

        ExecutionToken root = ExecutionToken.root(1001L, "end");
        NodeState state = NodeState.freshInit(100L, 1L, "end", 1);
        NodeExecutionCommand command = new NodeExecutionCommand(root, state, List.of(), Map.of());

        KernelResult result = kernel.schedule(command);

        assertEquals("end", result.token().currentNodeKey());
    }

    @Test
    /** 方法说明：验证 dispatch 通过 NodeExecutorResolver 路由到不同 NodeExecutor 执行。 */
    void dispatchWithResolverRoutesToCorrectNodeExecutor() {
        NodeExecutor approval = cmd -> new NodeExecutionResult(
                new ChangeSet(),
                List.of(KernelSignal.moveTo("finance")));
        NodeExecutor gateway = cmd -> new NodeExecutionResult(
                new ChangeSet(),
                List.of(KernelSignal.moveTo("archive")));

        NodeExecutorResolver resolver = command ->
                "gateway".equals(command.token().currentNodeKey()) ? gateway : null;

        var executionTokenManager = new DefaultExecutionTokenManager(new AtomicLong(8000L)::incrementAndGet);
        var kernel = new DefaultWorkflowKernel(approval, resolver, executionTokenManager, null);

        ExecutionToken execAtGateway = ExecutionToken.root(1001L, "gateway");
        NodeState state = NodeState.freshInit(100L, 1L, "gateway", 1);
        NodeExecutionCommand command = new NodeExecutionCommand(execAtGateway, state, List.of(), Map.of());

        KernelResult result = kernel.dispatch(command);
        assertEquals("archive", result.token().currentNodeKey());

        ExecutionToken execAtApprove = ExecutionToken.root(1002L, "approve");
        NodeState state2 = NodeState.freshInit(100L, 2L, "approve", 1);
        NodeExecutionCommand command2 = new NodeExecutionCommand(execAtApprove, state2, List.of(), Map.of());

        KernelResult result2 = kernel.dispatch(command2);
        assertEquals("finance", result2.token().currentNodeKey());
    }
}
