/** 模块说明：验证自动节点执行器对低层 SPI、业务级 JavaTaskHandler（Bean / SPI / Class）、变量/审计/路由与编译校验的支持。 */
package com.workflow.runtime.node;

import com.workflow.changeset.ChangeSet;
import com.workflow.common.enums.AutomaticHandlerMode;
import com.workflow.common.enums.NodeType;
import com.workflow.definition.compiler.DefinitionCompileException;
import com.workflow.definition.compiler.JsonDefinitionCompiler;
import com.workflow.definition.model.AutomaticNodeConfig;
import com.workflow.definition.model.CompiledDefinition;
import com.workflow.definition.model.ExecutionGraph;
import com.workflow.definition.model.ExecutionGraphNode;
import com.workflow.runtime.model.ExecutionToken;
import com.workflow.runtime.state.NodeState;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AutomaticNodeExecutorTest {
    private final JsonDefinitionCompiler compiler = new JsonDefinitionCompiler();

    @Test
    /** 方法说明：未注册 SERVICE_TASK 处理器时 fail-closed，禁止静默当作网关通过。 */
    void failsClosedWhenServiceHandlerMissing() {
        AutomaticNodeExecutor executor = new AutomaticNodeExecutor(Map.of());
        NodeExecutionCommand command = command(NodeType.SERVICE_TASK, "service");

        assertThrows(IllegalStateException.class, () -> executor.execute(command));
    }

    @Test
    /** 方法说明：显式低层处理器返回 ChangeSet 后，自动节点执行器原样交给 Kernel（100% 向后兼容）。 */
    void executesRegisteredHandler() {
        AutomaticNodeExecutor executor = new AutomaticNodeExecutor(Map.of(
                "service", command -> new NodeExecutionResult(new ChangeSet(), List.of(KernelSignal.none()))));

        assertNotNull(executor.execute(command(NodeType.SERVICE_TASK, "service")).changeSet());
    }

    @Test
    /** 方法说明：JavaTaskHandler 写入输出变量、脱敏审计日志，并用最新变量帧求值条件出边推进流程。 */
    void executesJavaTaskHandlerWritesVariablesAuditAndEvaluatesConditionalEdge() {
        String json = """
                {
                  "processDefId": 9101, "version": 1, "startNodeKey": "start",
                  "nodes": [
                    { "key": "start", "type": "START", "edges": [{ "target": "calc" }] },
                    {
                      "key": "calc", "type": "SCRIPT",
                      "automatic": {
                        "mode": "BEAN",
                        "handler": "scoreBean",
                        "params": { "multiplier": 3 }
                      },
                      "edges": [
                        { "target": "high", "condition": "score >= 100" },
                        { "target": "low" }
                      ]
                    },
                    { "key": "high", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [100], "edges": [{ "target": "end" }] },
                    { "key": "low", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [101], "edges": [{ "target": "end" }] },
                    { "key": "end", "type": "END" }
                  ]
                }
                """;
        CompiledDefinition compiled = compiler.compileArtifacts(json);
        AutomaticHandlerRegistry registry = new AutomaticHandlerRegistry();
        registry.registerJavaTaskBean("scoreBean", ctx -> {
            int amount = ctx.variable("amount") instanceof Number n ? n.intValue() : 0;
            int mult = ctx.param("multiplier") instanceof Number n ? n.intValue() : 1;
            return JavaTaskResult.withVariables(
                    Map.of("score", amount * mult, "secretToken", "TOP-SECRET-999"),
                    "风控分计算完成");
        });
        AutomaticNodeExecutor executor = new AutomaticNodeExecutor(registry);

        NodeExecutionCommand cmd = new NodeExecutionCommand(
                ExecutionToken.root(9001L, "calc", 9101L, 1),
                NodeState.freshInit(1001L, 11L, "calc", 1),
                List.of(),
                Map.of("amount", 40),
                compiled,
                null);
        NodeExecutionResult res = executor.execute(cmd);

        assertEquals(1, res.signals().size());
        assertEquals(KernelSignal.SignalType.MOVE, res.signals().getFirst().type());
        assertEquals("high", res.signals().getFirst().targetNodeKey(), "应按新写入变量 score=120 命中条件边 high");
        assertEquals("120", res.changeSet().getFormVarChanges().get("score").newValue());
        assertEquals(1, res.changeSet().getAuditEntries().size());
        assertEquals("SCRIPT_EXEC", res.changeSet().getAuditEntries().getFirst().action());
        String opinion = res.changeSet().getAuditEntries().getFirst().opinion();
        assertTrue(opinion.contains("scoreBean"), "审计应记录处理器名: " + opinion);
        assertFalse(opinion.contains("TOP-SECRET-999"), "审计严禁泄露敏感变量明文: " + opinion);
    }

    @Test
    /** 方法说明：JavaTaskHandler 支持多出边 FORK、显式 nextNodeKey（含非法目标 fail-closed）与 wait=true 停留。 */
    void supportsForkNextNodeOverrideAndWaitSignals() {
        String json = """
                {
                  "processDefId": 9102, "version": 1, "startNodeKey": "start",
                  "nodes": [
                    { "key": "start", "type": "START", "edges": [{ "target": "svc" }] },
                    {
                      "key": "svc", "type": "SERVICE_TASK",
                      "automatic": { "mode": "SPI", "handler": "testSpiCalculator", "params": { "bonus": 20 } },
                      "edges": [{ "target": "b1" }, { "target": "b2" }]
                    },
                    { "key": "b1", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [100], "edges": [{ "target": "end" }] },
                    { "key": "b2", "type": "APPROVAL", "strategy": "OR_SIGN", "assignees": [101], "edges": [{ "target": "end" }] },
                    { "key": "end", "type": "END" }
                  ]
                }
                """;
        CompiledDefinition compiled = compiler.compileArtifacts(json);
        AutomaticHandlerRegistry spiRegistry = AutomaticHandlerRegistry.createWithDiscovery(
                Map.of(), Map.of(), List.of(), Thread.currentThread().getContextClassLoader());
        AutomaticNodeExecutor spiExecutor = new AutomaticNodeExecutor(spiRegistry);

        NodeExecutionCommand cmd = new NodeExecutionCommand(
                ExecutionToken.root(9002L, "svc", 9102L, 1),
                NodeState.freshInit(1002L, 12L, "svc", 1),
                List.of(),
                Map.of("base", 15),
                compiled,
                null);
        NodeExecutionResult forkResult = spiExecutor.execute(cmd);
        assertEquals(KernelSignal.SignalType.FORK, forkResult.signals().getFirst().type());
        assertEquals(List.of("b1", "b2"), forkResult.signals().getFirst().forkTargetNodeKeys());
        assertEquals("35", forkResult.changeSet().getFormVarChanges().get("spiResult").newValue());
        assertEquals("SERVICE_EXEC", forkResult.changeSet().getAuditEntries().getFirst().action());

        // wait=true 与非法 nextNodeKey 校验
        AutomaticHandlerRegistry customRegistry = new AutomaticHandlerRegistry();
        customRegistry.registerManualJavaTask("waiter", c -> JavaTaskResult.waiting(Map.of(), "等待外部回调"));
        customRegistry.registerManualJavaTask("badRoute", c -> JavaTaskResult.routeTo("notExists", Map.of(), null));
        AutomaticNodeExecutor customExecutor = new AutomaticNodeExecutor(customRegistry);

        ExecutionGraphNode waitNode = new ExecutionGraphNode("timer1", NodeType.TIMER, null, 1.0, 1,
                null, List.of(), List.of(), 0, null, null, null, null, null, null, List.of(),
                new AutomaticNodeConfig(AutomaticHandlerMode.AUTO, "waiter", Map.of()));
        CompiledDefinition waitDef = new CompiledDefinition(
                new ExecutionGraph(1L, 1, Map.of("timer1", waitNode)), "timer1",
                com.workflow.definition.model.RouteTable.empty(), null, Set.of("timer1"), List.of());
        NodeExecutionResult waitRes = customExecutor.execute(new NodeExecutionCommand(
                ExecutionToken.root(9003L, "timer1", 1L, 1),
                NodeState.freshInit(1003L, 13L, "timer1", 1), List.of(), Map.of(), waitDef, null));
        assertEquals(KernelSignal.SignalType.NONE, waitRes.signals().getFirst().type());
        assertEquals("TIMER_EXEC", waitRes.changeSet().getAuditEntries().getFirst().action());

        ExecutionGraphNode badNode = new ExecutionGraphNode("scriptBad", NodeType.SCRIPT, null, 1.0, 1,
                null, List.of(), List.of(), 0, null, null, null, null, null, null, List.of(),
                new AutomaticNodeConfig(AutomaticHandlerMode.AUTO, "badRoute", Map.of()));
        CompiledDefinition badDef = new CompiledDefinition(
                new ExecutionGraph(1L, 1, Map.of("scriptBad", badNode)), "scriptBad",
                com.workflow.definition.model.RouteTable.empty(), null, Set.of("scriptBad"), List.of());
        assertThrows(IllegalStateException.class, () -> customExecutor.execute(new NodeExecutionCommand(
                ExecutionToken.root(9004L, "scriptBad", 1L, 1),
                NodeState.freshInit(1004L, 14L, "scriptBad", 1), List.of(), Map.of(), badDef, null)));
    }

    @Test
    /** 方法说明：编译与语义校验阶段拒绝非法 automatic.mode、缺失 handler 及系统危险包前缀。 */
    void rejectsInvalidAutomaticConfigAtCompileTime() {
        String missingHandler = """
                {
                  "processDefId": 9103, "version": 1, "startNodeKey": "start",
                  "nodes": [
                    { "key": "start", "type": "START", "edges": [{ "target": "s1" }] },
                    { "key": "s1", "type": "SCRIPT", "automatic": { "mode": "BEAN" }, "edges": [{ "target": "end" }] },
                    { "key": "end", "type": "END" }
                  ]
                }
                """;
        assertThrows(DefinitionCompileException.class, () -> compiler.compile(missingHandler));

        String forbiddenClass = """
                {
                  "processDefId": 9104, "version": 1, "startNodeKey": "start",
                  "nodes": [
                    { "key": "start", "type": "START", "edges": [{ "target": "s1" }] },
                    { "key": "s1", "type": "SCRIPT", "automatic": { "mode": "CLASS", "handler": "java.lang.ProcessBuilder" }, "edges": [{ "target": "end" }] },
                    { "key": "end", "type": "END" }
                  ]
                }
                """;
        assertThrows(DefinitionCompileException.class, () -> compiler.compile(forbiddenClass));

        String badMode = """
                {
                  "processDefId": 9105, "version": 1, "startNodeKey": "start",
                  "nodes": [
                    { "key": "start", "type": "START", "edges": [{ "target": "s1" }] },
                    { "key": "s1", "type": "SCRIPT", "automatic": { "mode": "PYTHON", "handler": "x.py" }, "edges": [{ "target": "end" }] },
                    { "key": "end", "type": "END" }
                  ]
                }
                """;
        assertThrows(DefinitionCompileException.class, () -> compiler.compile(badMode));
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
