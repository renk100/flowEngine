/** 模块说明：验证 Workflow Kernel 与 Node Executor 之间的调度契约。 */
package com.workflow.runtime.kernel;

import com.workflow.changeset.ChangeSet;
import com.workflow.runtime.model.ExecutionToken;
import com.workflow.runtime.node.KernelSignal;
import com.workflow.runtime.node.NodeExecutionCommand;
import com.workflow.runtime.state.NodeState;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

class WorkflowKernelContractTest {

    @Test
    /** 方法说明：验证 Kernel 可把节点执行结果提升为 Token 调度结果。 */
    void workflowKernelReturnsUpdatedTokenAndDurableChangeSet() {
        ExecutionToken token = ExecutionToken.root(9001L, "approve");
        NodeState nodeState = NodeState.freshInit(1001L, 11L, "approve", 1);
        NodeExecutionCommand command = new NodeExecutionCommand(
                token,
                nodeState,
                List.of(),
                Map.of("approved", true));
        ChangeSet changeSet = new ChangeSet();
        WorkflowKernel kernel = nodeCommand -> new KernelResult(
                nodeCommand.token().moveTo("finance"),
                changeSet,
                List.of(KernelSignal.moveTo("finance")));

        KernelResult result = kernel.dispatch(command);

        assertEquals("finance", result.token().currentNodeKey());
        assertEquals(changeSet, result.changeSet());
        assertEquals("finance", result.signals().getFirst().targetNodeKey());
    }
}
