/** 模块说明：验证默认 Workflow Kernel 调度实现。 */
package com.workflow.runtime.kernel;

import com.workflow.changeset.ChangeSet;
import com.workflow.runtime.model.ExecutionToken;
import com.workflow.runtime.node.KernelSignal;
import com.workflow.runtime.node.NodeExecutionCommand;
import com.workflow.runtime.node.NodeExecutionResult;
import com.workflow.runtime.node.NodeExecutor;
import com.workflow.runtime.state.NodeState;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

class DefaultWorkflowKernelTest {

    @Test
    /** 方法说明：验证 Kernel 根据节点返回的 moveTo 信号推进 Token 当前节点。 */
    void dispatchMovesTokenWhenNodeExecutorEmitsMoveSignal() {
        ChangeSet changeSet = new ChangeSet();
        NodeExecutor nodeExecutor = command -> new NodeExecutionResult(
                changeSet,
                List.of(KernelSignal.moveTo("finance")));
        WorkflowKernel kernel = new DefaultWorkflowKernel(nodeExecutor);
        NodeExecutionCommand command = new NodeExecutionCommand(
                ExecutionToken.root(9001L, "approve"),
                NodeState.freshInit(1001L, 11L, "approve", 1),
                List.of(),
                Map.of());

        KernelResult result = kernel.dispatch(command);

        assertEquals("finance", result.token().currentNodeKey());
        assertEquals(changeSet, result.changeSet());
        assertEquals("finance", result.signals().getFirst().targetNodeKey());
    }

    @Test
    /** 方法说明：验证无调度信号时 Kernel 保持 Token 位置不变。 */
    void dispatchKeepsTokenWhenNodeExecutorEmitsNoSchedulingSignal() {
        NodeExecutor nodeExecutor = command -> new NodeExecutionResult(
                new ChangeSet(),
                List.of(KernelSignal.none()));
        WorkflowKernel kernel = new DefaultWorkflowKernel(nodeExecutor);
        NodeExecutionCommand command = new NodeExecutionCommand(
                ExecutionToken.root(9001L, "approve"),
                NodeState.freshInit(1001L, 11L, "approve", 1),
                List.of(),
                Map.of());

        KernelResult result = kernel.dispatch(command);

        assertEquals("approve", result.token().currentNodeKey());
    }
}
