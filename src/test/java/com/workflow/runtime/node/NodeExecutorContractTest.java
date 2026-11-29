/** 模块说明：验证 Node Executor 与 Kernel / Token 之间的窄接口。 */
package com.workflow.runtime.node;

import com.workflow.api.dto.Command;
import com.workflow.changeset.ChangeSet;
import com.workflow.common.enums.ActionType;
import com.workflow.runtime.model.ExecutionToken;
import com.workflow.runtime.state.NodeState;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class NodeExecutorContractTest {

    @Test
    /** 方法说明：验证节点执行命令携带 Token 和 NodeState，但不依赖 Workflow 实例层。 */
    void nodeExecutionCommandCarriesTokenAndNodeStateOnly() {
        ExecutionToken token = ExecutionToken.root(9001L, "approve");
        NodeState nodeState = NodeState.freshInit(1001L, 11L, "approve", 1);
        Command command = new Command();
        command.setCommandId("cmd-1");
        command.setInstanceId(1001L);
        command.setNodeId(11L);
        command.setAction(ActionType.APPROVE);

        NodeExecutionCommand nodeCommand = new NodeExecutionCommand(
                token,
                nodeState,
                List.of(command),
                Map.of("amount", 1200));

        assertEquals(9001L, nodeCommand.token().tokenId());
        assertEquals("approve", nodeCommand.nodeState().getNodeDefKey());
        assertEquals(1, nodeCommand.commands().size());
        assertEquals(1200, nodeCommand.variables().get("amount"));
    }

    @Test
    /** 方法说明：验证 Node Executor 输出 ChangeSet，并将跨节点调度意图交回 Kernel。 */
    void nodeExecutionResultSeparatesChangeSetFromKernelSignals() {
        ChangeSet changeSet = new ChangeSet();
        NodeExecutionResult result = new NodeExecutionResult(
                changeSet,
                List.of(KernelSignal.moveTo("finance")));

        assertEquals(changeSet, result.changeSet());
        assertEquals("finance", result.signals().getFirst().targetNodeKey());
        assertTrue(result.signals().getFirst().requiresScheduling());
    }
}
