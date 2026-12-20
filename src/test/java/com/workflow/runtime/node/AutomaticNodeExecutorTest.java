/** 模块说明：验证自动节点必须使用显式注册处理器并返回可持久化结果。 */
package com.workflow.runtime.node;

import com.workflow.changeset.ChangeSet;
import com.workflow.common.enums.NodeType;
import com.workflow.definition.model.ExecutionGraphNode;
import com.workflow.definition.model.ExecutionGraph;
import com.workflow.definition.model.CompiledDefinition;
import com.workflow.runtime.model.ExecutionToken;
import com.workflow.runtime.state.NodeState;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertNotNull;

class AutomaticNodeExecutorTest {
    @Test
    /** 方法说明：未注册 SERVICE_TASK 处理器时 fail-closed，禁止静默当作网关通过。 */
    void failsClosedWhenServiceHandlerMissing() {
        AutomaticNodeExecutor executor = new AutomaticNodeExecutor(Map.of());
        NodeExecutionCommand command = command(NodeType.SERVICE_TASK, "service");

        assertThrows(IllegalStateException.class, () -> executor.execute(command));
    }

    @Test
    /** 方法说明：显式处理器返回 ChangeSet 后，自动节点执行器原样交给 Kernel。 */
    void executesRegisteredHandler() {
        AutomaticNodeExecutor executor = new AutomaticNodeExecutor(Map.of(
                "service", command -> new NodeExecutionResult(new ChangeSet(), List.of(KernelSignal.none()))));

        assertNotNull(executor.execute(command(NodeType.SERVICE_TASK, "service")).changeSet());
    }

    /** 方法说明：构造指定类型与节点 key 的自动节点执行命令。 */
    private static NodeExecutionCommand command(NodeType type, String key) {
        ExecutionGraphNode node = new ExecutionGraphNode(key, type, null, 1.0, 1, null, List.of(), List.of(), 0, null, null);
        ExecutionGraph graph = new ExecutionGraph(1L, 1, Map.of(key, node));
        CompiledDefinition definition = new CompiledDefinition(graph, key, com.workflow.definition.model.RouteTable.empty(),
                null, Set.of(key), List.of());
        return new NodeExecutionCommand(ExecutionToken.root(9001L, key, 1L, 1),
                NodeState.freshInit(1001L, 1L, key, 1), List.of(), Map.of(), definition, null);
    }
}
