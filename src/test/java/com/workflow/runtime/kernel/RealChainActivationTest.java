/** 模块说明：真实组件装配验证——启动链路能自动激活审批节点并创建任务。 */
package com.workflow.runtime.kernel;

import com.workflow.changeset.ChangeSet;
import com.workflow.definition.compiler.JsonDefinitionCompiler;
import com.workflow.definition.model.CompiledDefinition;
import com.workflow.definition.registry.InMemoryProcessDefinitionRegistry;
import com.workflow.runtime.token.DefaultExecutionTokenManager;
import com.workflow.runtime.model.ExecutionToken;
import com.workflow.runtime.node.ApprovalNodeExecutor;
import com.workflow.runtime.node.DefinitionScopedNodeExecutorRouter;
import com.workflow.runtime.node.EndNodeExecutor;
import com.workflow.runtime.node.NodeExecutionCommand;
import com.workflow.runtime.node.StartNodeExecutor;
import com.workflow.runtime.applier.DefaultPlannedActionApplier;
import com.workflow.runtime.planner.ApprovalPlanner;
import com.workflow.runtime.planner.strategy.CountersignStrategy;
import com.workflow.runtime.planner.strategy.OrSignStrategy;
import com.workflow.runtime.planner.strategy.PercentageSignStrategy;
import com.workflow.runtime.state.NodeState;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RealChainActivationTest {

    private static final InMemoryProcessDefinitionRegistry REGISTRY = new InMemoryProcessDefinitionRegistry();

    /** 方法说明：编译注册流程定义并装配真实组件调度起始节点。 */
    private static KernelResult schedule(String json, long instanceId, Map<String, Object> variables) {
        CompiledDefinition definition = new JsonDefinitionCompiler().compileArtifacts(json);
        REGISTRY.registerJson(json);
        long defId = definition.graph().processDefId();
        int version = definition.graph().version();
        var nodeDefProvider = REGISTRY.getNodeDefinitionProvider(defId, version);

        ApprovalNodeExecutor approvalExecutor = new ApprovalNodeExecutor(
                new ApprovalPlanner(Map.of(
                        com.workflow.common.enums.SignStrategyType.COUNTERSIGN, new CountersignStrategy(),
                        com.workflow.common.enums.SignStrategyType.OR_SIGN, new OrSignStrategy(),
                        com.workflow.common.enums.SignStrategyType.PERCENTAGE, new PercentageSignStrategy(0.5))),
                new DefaultPlannedActionApplier(),
                nodeDefProvider,
                new AtomicLong(5000L)::incrementAndGet);

        DefinitionScopedNodeExecutorRouter router = new DefinitionScopedNodeExecutorRouter(
                approvalExecutor,
                new StartNodeExecutor(nodeDefProvider),
                new EndNodeExecutor(),
                approvalExecutor);

        DefaultWorkflowKernel kernel = new DefaultWorkflowKernel(
                router, null,
                new DefaultExecutionTokenManager(new AtomicLong(8000L)::incrementAndGet),
                definition);

        ExecutionToken root = ExecutionToken.root(9000L, definition.startNodeKey(), defId, version);
        NodeState state = NodeState.freshInit(instanceId, 77L, definition.startNodeKey(), 1);
        NodeExecutionCommand command = new NodeExecutionCommand(
                root, state, List.of(), variables, definition, nodeDefProvider);
        return kernel.schedule(command);
    }

    @Test
    /** 方法说明：start -> approve：自动流转后审批节点激活，按 assignees 创建任务。 */
    void startFlowsToApprovalAndCreatesTasks() {
        KernelResult result = schedule("""
                {"processDefId":111,"version":1,"startNodeKey":"start",
                 "nodes":[
                   {"key":"start","type":"START","edges":[{"target":"approve"}]},
                   {"key":"approve","type":"APPROVAL","strategy":"COUNTERSIGN","assignees":[101,102],
                    "edges":[{"target":"end"},{"target":"end","trigger":"REJECT"}]},
                   {"key":"end","type":"END"}
                 ]}
                """, 7111L, Map.of("amount", 12000));

        assertEquals("approve", result.token().currentNodeKey());
        assertTrue(result.changeSet().getNewTasks().size() >= 2,
                "start -> approve 应创建 assignees 对应任务，实际 newTasks="
                        + result.changeSet().getNewTasks().size());
    }

    @Test
    /** 方法说明：start -> exclusive gateway -> approve：网关透传后审批节点同样激活建任务。 */
    void startFlowsThroughExclusiveGatewayToApproval() {
        KernelResult result = schedule("""
                {"processDefId":222,"version":1,"startNodeKey":"start",
                 "nodes":[
                   {"key":"start","type":"START","edges":[{"target":"gw"}]},
                   {"key":"gw","type":"EXCLUSIVE_GATEWAY",
                    "edges":[{"target":"approve","condition":"amount > 0"}]},
                   {"key":"approve","type":"APPROVAL","strategy":"COUNTERSIGN","assignees":[101,102],
                    "edges":[{"target":"end"},{"target":"end","trigger":"REJECT"}]},
                   {"key":"end","type":"END"}
                 ]}
                """, 7222L, Map.of("amount", 12000));

        assertEquals("approve", result.token().currentNodeKey());
        assertTrue(result.changeSet().getNewTasks().size() >= 2,
                "网关后审批节点应创建任务，实际 newTasks=" + result.changeSet().getNewTasks().size());
    }

    @Test
    /** 方法说明：start -> parallel gateway -> approve1/approve2：两个并行分支的审批节点都激活建任务。 */
    void parallelGatewayBranchesEachActivateApproval() {
        KernelResult result = schedule("""
                {"processDefId":333,"version":1,"startNodeKey":"start",
                 "nodes":[
                   {"key":"start","type":"START","edges":[{"target":"gw"}]},
                   {"key":"gw","type":"PARALLEL_GATEWAY",
                    "edges":[{"target":"approve1","condition":"amount > 0"},
                             {"target":"approve2","condition":"amount > 0"}]},
                   {"key":"approve1","type":"APPROVAL","strategy":"COUNTERSIGN","assignees":[101,102],
                    "edges":[{"target":"end"},{"target":"end","trigger":"REJECT"}]},
                   {"key":"approve2","type":"APPROVAL","strategy":"OR_SIGN","assignees":[103,104],
                    "edges":[{"target":"end"},{"target":"end","trigger":"REJECT"}]},
                   {"key":"end","type":"END"}
                 ]}
                """, 7333L, Map.of("amount", 12000));

        assertTrue(result.changeSet().getNewTasks().size() >= 4,
                "两个并行审批分支应各创建 2 个任务，实际 newTasks="
                        + result.changeSet().getNewTasks().size());
        assertTrue(result.forkedTokens().size() >= 1,
                "并行分支应产生派生 Token，实际 forkedTokens="
                        + result.forkedTokens().size());
    }
}
