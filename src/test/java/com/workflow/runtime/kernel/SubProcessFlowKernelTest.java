/** 模块说明：验证设计器产出的子流程 DSL（SUBPROCESS + 子流程片段 + 父出线）能正确运行。 */
package com.workflow.runtime.kernel;

import com.workflow.api.dto.Command;
import com.workflow.changeset.ChangeSet;
import com.workflow.common.enums.ActionType;
import com.workflow.definition.compiler.JsonDefinitionCompiler;
import com.workflow.definition.model.CompiledDefinition;
import com.workflow.definition.registry.InMemoryProcessDefinitionRegistry;
import com.workflow.runtime.token.DefaultExecutionTokenManager;
import com.workflow.runtime.model.ExecutionToken;
import com.workflow.runtime.model.ScopeType;
import com.workflow.runtime.model.TokenState;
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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SubProcessFlowKernelTest {

    /** 与 index.html 设计器 buildDsl 输出一致的子流程 DSL：
     * 主流程 start → sub(子流程) → afterSub(审批) → end；
     * 子流程片段 spStart(审批) → spEnd(END)，sub.subProcessStartNodeKey=spStart。 */
    private static final String DESIGNER_DSL = """
            {"processDefId":555,"version":1,"startNodeKey":"start",
             "nodes":[
               {"key":"start","type":"START","edges":[{"target":"sub"}]},
               {"key":"sub","type":"SUBPROCESS","subProcessStartNodeKey":"spStart","edges":[{"target":"afterSub"}]},
               {"key":"afterSub","type":"APPROVAL","strategy":"COUNTERSIGN","assignees":[101,102],"edges":[{"target":"end"},{"target":"end","trigger":"REJECT"}]},
               {"key":"spStart","type":"APPROVAL","strategy":"OR_SIGN","assignees":[201],"edges":[{"target":"spEnd"},{"target":"spEnd","trigger":"REJECT"}]},
               {"key":"spEnd","type":"END"},
               {"key":"end","type":"END"}
             ]}
            """;

    private record Harness(WorkflowKernel kernel, CompiledDefinition definition,
                           com.workflow.runtime.node.NodeDefinitionProvider nodeDefProvider) {}

    /** 方法说明：编译设计器子流程 DSL 并装配包含审批/开始/结束执行器的 Kernel 测试支架。 */
    private static Harness harness() {
        CompiledDefinition definition = new JsonDefinitionCompiler().compileArtifacts(DESIGNER_DSL);
        InMemoryProcessDefinitionRegistry registry = new InMemoryProcessDefinitionRegistry();
        registry.registerJson(DESIGNER_DSL);
        long defId = definition.graph().processDefId();
        int version = definition.graph().version();
        var nodeDefProvider = registry.getNodeDefinitionProvider(defId, version);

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

        WorkflowKernel kernel = new DefaultWorkflowKernel(
                router, null,
                new DefaultExecutionTokenManager(new AtomicLong(8000L)::incrementAndGet),
                definition);
        return new Harness(kernel, definition, nodeDefProvider);
    }

    @Test
    /** 方法说明：主流程进入 SUBPROCESS 节点时派生子作用域 Token 并激活子流程起始审批节点。 */
    void subProcessSpawnsScopeAndActivatesFragmentStart() {
        Harness h = harness();
        ExecutionToken root = ExecutionToken.root(9000L, "start", 555L, 1);
        NodeState state = NodeState.freshInit(10001L, 77L, "start", 1);
        KernelResult result = h.kernel().schedule(new NodeExecutionCommand(
                root, state, List.of(), Map.of(), h.definition(), h.nodeDefProvider()));

        // 子 Token 停在子流程起始审批节点并为其处理人建任务
        assertEquals("spStart", result.token().currentNodeKey());
        assertEquals(ScopeType.SUB_PROCESS, result.token().scopeType());
        assertTrue(result.changeSet().getNewTasks().stream()
                        .anyMatch(task -> task.nodeId() == nodeIdFor(result.token().tokenId(), "spStart")),
                "子流程起始审批节点应创建任务，实际 newTasks=" + result.changeSet().getNewTasks());
        // 父 Token 停在 SUBPROCESS 节点等待子流程完成
        assertNotNull(result.parentToken());
        assertEquals("sub", result.parentToken().currentNodeKey());
    }

    @Test
    /** 方法说明：子流程审批完成后走到片段 END，子作用域 Token 标记 COMPLETED 并携带父完成事件。 */
    void subProcessCompletesAtFragmentEnd() {
        Harness h = harness();
        ExecutionToken root = ExecutionToken.root(9000L, "start", 555L, 1);
        NodeState state = NodeState.freshInit(10002L, 77L, "start", 1);
        KernelResult spawned = h.kernel().schedule(new NodeExecutionCommand(
                root, state, List.of(), Map.of(), h.definition(), h.nodeDefProvider()));

        long subTaskId = spawned.changeSet().getNewTasks().getFirst().id();
        Command approve = new Command();
        approve.setTaskId(subTaskId);
        approve.setAction(ActionType.APPROVE);
        NodeState spState = NodeState.freshInit(
                10002L, nodeIdFor(spawned.token().tokenId(), "spStart"), "spStart", 1);
        spState.registerTask(subTaskId);

        KernelResult result = h.kernel().schedule(new NodeExecutionCommand(
                spawned.token(), spState, List.of(approve), Map.of(),
                h.definition(), h.nodeDefProvider()));

        assertEquals("spEnd", result.token().currentNodeKey());
        assertEquals(TokenState.COMPLETED, result.token().tokenState());
        assertNotNull(result.scopeCompletion(), "子流程到达 END 必须产生父完成事件");
        assertEquals(root.tokenId(), result.scopeCompletion().parentTokenId());
        // 子流程片段的 END 只收口当前 scope，不能终止整个实例
        assertNull(result.changeSet().getInstanceStatusChange());
    }

    @Test
    /** 方法说明：ROOT 作用域到达 END 时显式把实例置 COMPLETED，且不生成 ScopeCompletion。 */
    void rootEndTerminatesInstance() {
        Harness h = harness();
        ExecutionToken root = ExecutionToken.root(9100L, "end", 555L, 1);
        NodeState state = NodeState.freshInit(10100L, 77L, "end", 1);

        KernelResult result = h.kernel().dispatch(new NodeExecutionCommand(
                root, state, List.of(), Map.of(), h.definition(), h.nodeDefProvider()));

        assertEquals(TokenState.COMPLETED, result.token().tokenState());
        assertNotNull(result.changeSet().getInstanceStatusChange());
        assertEquals("COMPLETED", result.changeSet().getInstanceStatusChange().newStatus());
        assertNull(result.scopeCompletion());
    }

    /** 与 Workflow Kernel nodeIdFor 相同的节点 ID 推导，用于断言任务归属。 */
    private static long nodeIdFor(long tokenId, String nodeKey) {
        long mixed = tokenId * 1_000_003L + nodeKey.hashCode();
        return mixed == Long.MIN_VALUE ? Long.MAX_VALUE : Math.abs(mixed);
    }
}
