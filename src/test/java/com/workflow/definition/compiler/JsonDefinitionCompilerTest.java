/** 模块说明：验证 JSON DSL 编译器的节点解析和制品生成。 */
package com.workflow.definition.compiler;

import com.workflow.common.enums.NodeType;
import com.workflow.common.enums.RecallStrategy;
import com.workflow.common.enums.SignStrategyType;
import com.workflow.common.enums.TimeoutAction;
import com.workflow.definition.model.CompiledDefinition;
import com.workflow.definition.model.Edge;
import com.workflow.definition.model.ExecutionGraphNode;
import com.workflow.runtime.node.RouteTableReader;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class JsonDefinitionCompilerTest {

    /** 方法说明：验证 JSON 定义可编译为执行图并正确解析节点类型。 */
    @Test
    void compilesJsonDefinitionIntoExecutionGraph() {
        String json = """
                {
                  "processDefId": 100,
                  "version": 1,
                  "startNodeKey": "start",
                  "nodes": [
                    {"key":"start","type":"START","edges":[{"target":"end"}]},
                    {"key":"end","type":"END","edges":[]}
                  ]
                }
                """;

        var graph = new JsonDefinitionCompiler().compile(json);

        assertEquals(100L, graph.processDefId());
        assertEquals(NodeType.START, graph.node("start").orElseThrow().nodeType());
        assertEquals(NodeType.END, graph.node("end").orElseThrow().nodeType());
    }

    @Test
    /** 方法说明：start 节点允许仅配置条件线（按排他语义求值表单字段路由），编译期不拦截。 */
    void allowsStartNodeWithOnlyConditionalEdges() {
        String json = """
                {"processDefId":600,"version":1,"startNodeKey":"start","nodes":[
                  {"key":"start","type":"START","edges":[{"target":"riskApproval","condition":"amount > 1000"},
                                                          {"target":"normalApproval","condition":"amount <= 1000"}]},
                  {"key":"riskApproval","type":"APPROVAL","strategy":"OR_SIGN","edges":[{"target":"end"}]},
                  {"key":"normalApproval","type":"APPROVAL","strategy":"OR_SIGN","edges":[{"target":"end"}]},
                  {"key":"end","type":"END","edges":[]}
                ]}
                """;

        var compiled = new JsonDefinitionCompiler().compileArtifacts(json);
        assertEquals(2, compiled.routeTable().outgoing("start").size(), "start 的条件线应完整编译进路由表");
        assertTrue(compiled.routeTable().outgoing("start").stream()
                        .noneMatch(Edge::isUnconditional),
                "start 允许全部是条件线（默认线可缺省）");
    }

    /** 方法说明：验证未显式声明 loopGuard 时节点默认值为 0。 */
    @Test
    void loopGuardDefaultsToZeroUnlessExplicitlyDeclared() {
        String json = """
                {"processDefId":100,"version":1,"startNodeKey":"start","nodes":[
                  {"key":"start","type":"START","edges":[{"target":"approve"}]},
                  {"key":"approve","type":"APPROVAL","strategy":"COUNTERSIGN","edges":[{"target":"end"},{"target":"end","trigger":"REJECT"}]},
                  {"key":"end","type":"END","edges":[]}
                ]}
                """;

        var compiled = new JsonDefinitionCompiler().compileArtifacts(json);
        assertEquals(0, compiled.graph().node("start").orElseThrow().loopGuard());
        assertEquals(0, compiled.graph().node("end").orElseThrow().loopGuard());
    }

    /** 方法说明：验证显式声明的 loopGuard 在编译后保留。 */
    @Test
    void loopGuardPreservedWhenExplicitlyDeclared() {
        String json = """
                {"processDefId":100,"version":1,"startNodeKey":"start","nodes":[
                  {"key":"start","type":"START","edges":[{"target":"loop"}]},
                  {"key":"loop","type":"APPROVAL","strategy":"COUNTERSIGN","loopGuard":5,"edges":[{"target":"loop"},{"target":"end"}]},
                  {"key":"end","type":"END","edges":[]}
                ]}
                """;

        var compiled = new JsonDefinitionCompiler().compileArtifacts(json);
        assertEquals(5, compiled.graph().node("loop").orElseThrow().loopGuard());
    }

    /** 方法说明：验证子流程实例模式配置完整编译，包含完成条件、错误策略、回写变量及默认自动取消剩余子流程。 */
    @Test
    void compilesSubProcessInstanceModeConfig() {
        String json = """
                {"processDefId":500,"version":1,"startNodeKey":"start","nodes":[
                  {"key":"start","type":"START","edges":[{"target":"sub"}]},
                  {"key":"sub","type":"SUBPROCESS","subProcessKeys":["childA","childB"],"completionCondition":"M_OF_N","requiredCount":2,"onErrorPolicy":"CONTINUE","writebackVariables":["result"],"edges":[{"target":"end"}]},
                  {"key":"end","type":"END","edges":[]}
                ]}
                """;

        var compiled = new JsonDefinitionCompiler().compileArtifacts(json);
        var config = compiled.graph().node("sub").orElseThrow().subProcessConfig();

        assertEquals(List.of("childA", "childB"), config.keys());
        assertEquals(com.workflow.common.enums.SubProcessCompletionCondition.M_OF_N,
                config.completionCondition());
        assertEquals(2, config.requiredCount());
        assertEquals(com.workflow.common.enums.SubProcessErrorPolicy.CONTINUE, config.onErrorPolicy());
        assertEquals(List.of("result"), config.writebackVariables());
        assertEquals(true, config.cancelRemainingOnComplete(), "缺省应默认开启达标放行后自动取消剩余子流程");
    }

    /** 方法说明：验证显式关闭 cancelRemainingOnComplete 后配置正确保留为 false。 */
    @Test
    void compilesSubProcessCancelRemainingOnCompleteWhenDisabled() {
        String json = """
                {"processDefId":501,"version":1,"startNodeKey":"start","nodes":[
                  {"key":"start","type":"START","edges":[{"target":"sub"}]},
                  {"key":"sub","type":"SUBPROCESS","subProcessKeys":["childA","childB"],"completionCondition":"ANY","cancelRemainingOnComplete":false,"edges":[{"target":"end"}]},
                  {"key":"end","type":"END","edges":[]}
                ]}
                """;
        var compiled = new JsonDefinitionCompiler().compileArtifacts(json);
        var config = compiled.graph().node("sub").orElseThrow().subProcessConfig();
        assertEquals(false, config.cancelRemainingOnComplete());
    }

    /** 方法说明：验证子流程同时配置子流程 key 列表与子流程起始节点 key 两种模式时编译失败。 */
    @Test
    void rejectsSubProcessBothModesTogether() {
        String json = """
                {"processDefId":500,"version":1,"startNodeKey":"start","nodes":[
                  {"key":"start","type":"START","edges":[{"target":"sub"}]},
                  {"key":"sub","type":"SUBPROCESS","subProcessStartNodeKey":"frag","subProcessKeys":["x"],"edges":[{"target":"end"}]},
                  {"key":"frag","type":"APPROVAL","strategy":"OR_SIGN","edges":[{"target":"end"}]},
                  {"key":"end","type":"END","edges":[]}
                ]}
                """;

        assertThrows(DefinitionCompileException.class,
                () -> new JsonDefinitionCompiler().compileArtifacts(json));
    }

    /** 方法说明：验证子流程未知完成条件枚举时编译失败。 */
    @Test
    void rejectsUnknownCompletionCondition() {
        String json = """
                {"processDefId":500,"version":1,"startNodeKey":"start","nodes":[
                  {"key":"start","type":"START","edges":[{"target":"sub"}]},
                  {"key":"sub","type":"SUBPROCESS","subProcessKeys":["x"],"completionCondition":"NEVER","edges":[{"target":"end"}]},
                  {"key":"end","type":"END","edges":[]}
                ]}
                """;

        assertThrows(DefinitionCompileException.class, () -> new JsonDefinitionCompiler().compileArtifacts(json));
    }

    /** 方法说明：验证出线指向不存在的目标节点时编译失败。 */
    @Test
    void rejectsTransitionToUnknownNode() {
        String json = """
                {"processDefId":100,"version":1,"nodes":[
                  {"key":"start","type":"START","edges":[{"target":"missing"}]}
                ]}
                """;

        assertThrows(DefinitionCompileException.class, () -> new JsonDefinitionCompiler().compile(json));
    }

    /** 方法说明：验证存在静态环且无 loopGuard 的 JSON 定义编译失败。 */
    @Test
    void rejectsStaticCycles() {
        String json = """
                {"processDefId":100,"version":1,"nodes":[
                  {"key":"a","type":"APPROVAL","strategy":"COUNTERSIGN","edges":[{"target":"b"}]},
                  {"key":"b","type":"APPROVAL","strategy":"COUNTERSIGN","edges":[{"target":"a"}]}
                ]}
                """;

        assertThrows(DefinitionCompileException.class, () -> new JsonDefinitionCompiler().compile(json));
    }

    /** 方法说明：验证 JSON 定义可编译为流水线制品，生成路由表与图优化阶段结果。 */
    @Test
    void compilesJsonDefinitionIntoPipelineArtifacts() {
        String json = """
                {
                  "processDefId": 100,
                  "version": 1,
                  "startNodeKey": "gateway",
                  "nodes": [
                    {"key":"gateway","type":"EXCLUSIVE_GATEWAY","edges":[{"target":"end"},{"target":"reject","trigger":"REJECT"}]},
                    {"key":"end","type":"END","edges":[]},
                    {"key":"reject","type":"END","edges":[]}
                  ]
                }
                """;

        var compiled = new JsonDefinitionCompiler().compileArtifacts(json);

        assertEquals(NodeType.EXCLUSIVE_GATEWAY, compiled.graph().node("gateway").orElseThrow().nodeType());
        RouteTableReader.unconditionalTarget("gateway", compiled.routeTable());
        assertEquals("GraphOptimize", compiled.stageNames().getLast());
    }

    /** 方法说明：验证 Join 节点 drop_terminated 模式编译到 Join 依赖。 */
    @Test
    void compilesJoinNodeWithDropTerminatedMode() {
        String json = """
                {"processDefId":700,"version":1,"startNodeKey":"gw","nodes":[
                  {"key":"gw","type":"PARALLEL_GATEWAY","edges":[{"target":"p1"},{"target":"p2"}]},
                  {"key":"p1","type":"APPROVAL","strategy":"COUNTERSIGN","assignees":[0],"edges":[{"target":"join"}]},
                  {"key":"p2","type":"APPROVAL","strategy":"COUNTERSIGN","assignees":[0],"edges":[{"target":"join"}]},
                  {"key":"join","type":"JOIN_GATEWAY","joinMode":"drop_terminated","edges":[{"target":"end"}]},
                  {"key":"end","type":"END","edges":[]}
                ]}
                """;

        var compiled = new JsonDefinitionCompiler().compileArtifacts(json);

        var dep = compiled.joinDependencies().get("join");
        assertEquals(com.workflow.runtime.model.ForkGroupInfo.JoinMode.DROP_TERMINATED, dep.joinMode());
    }

    /** 方法说明：验证节点自定义路由策略名被解析保留，未配置节点保持空。 */
    @Test
    void compilesCustomRouteStrategyReferenceOnNode() {
        String json = """
                {"processDefId":800,"version":1,"startNodeKey":"gw","nodes":[
                  {"key":"gw","type":"INCLUSIVE_GATEWAY","routeStrategy":"myBossRule","edges":[{"target":"p1"}]},
                  {"key":"p1","type":"APPROVAL","strategy":"COUNTERSIGN","assignees":[0],"edges":[{"target":"end"}]},
                  {"key":"end","type":"END","edges":[]}
                ]}
                """;

        var compiled = new JsonDefinitionCompiler().compileArtifacts(json);

        // 定义级自定义路由策略名被解析到节点上；缺省节点不携带策略名（按 nodeType 回退内置策略）。
        assertEquals("myBossRule", compiled.graph().node("gw").orElseThrow().routeStrategy());
        assertEquals(null, compiled.graph().node("p1").orElseThrow().routeStrategy());
    }

    /** 方法说明：验证审批节点策略类型与比例阈值正确编译。 */
    @Test
    void compilesApprovalNodeWithStrategyAndThreshold() {
        String json = """
                {
                  "processDefId": 200,
                  "version": 1,
                  "startNodeKey": "leaderApprove",
                  "nodes": [
                    {"key":"leaderApprove","type":"APPROVAL","strategy":"PERCENTAGE","percentageThreshold":0.66,"edges":[{"target":"end"},{"target":"end","trigger":"REJECT"}]},
                    {"key":"end","type":"END","edges":[]}
                  ]
                }
                """;

        var compiled = new JsonDefinitionCompiler().compileArtifacts(json);

        var node = compiled.graph().node("leaderApprove").orElseThrow();
        assertEquals(NodeType.APPROVAL, node.nodeType());
        assertEquals(SignStrategyType.PERCENTAGE, node.signStrategyType());
        assertEquals(0.66, node.percentageThreshold());
    }

    /** 方法说明：验证审批节点超时策略的时长、动作与通知开关正确编译。 */
    @Test
    void compilesApprovalTimeoutPolicy() {
        String json = """
                {"processDefId":200,"version":1,"startNodeKey":"approve","nodes":[
                  {"key":"approve","type":"APPROVAL","strategy":"COUNTERSIGN","timeout":{"afterSeconds":3600,"action":"AUTO_REJECT","notify":true},"edges":[{"target":"end"},{"target":"reject","trigger":"REJECT"}]},
                  {"key":"end","type":"END","edges":[]},{"key":"reject","type":"END","edges":[]}
                ]}
                """;

        var node = new JsonDefinitionCompiler().compileArtifacts(json).graph().node("approve").orElseThrow();

        assertEquals(3600L, node.timeoutPolicy().afterSeconds());
        assertEquals(TimeoutAction.AUTO_REJECT, node.timeoutPolicy().action());
        assertTrue(node.timeoutPolicy().notifyEnabled());
    }

    /** 方法说明：验证子流程节点及子流程起始节点 key 正确编译。 */
    @Test
    void compilesSubProcessAndMultiInstanceNodes() {
        String json = """
                {
                  "processDefId": 300,
                  "version": 1,
                  "startNodeKey": "subProcess",
                  "nodes": [
                    {"key":"subProcess","type":"SUBPROCESS","subProcessStartNodeKey":"subStart","edges":[{"target":"end"}]},
                    {"key":"subStart","type":"APPROVAL","strategy":"COUNTERSIGN","edges":[{"target":"end"}]},
                    {"key":"end","type":"END","edges":[]}
                  ]
                }
                """;

        var compiled = new JsonDefinitionCompiler().compileArtifacts(json);

        var subNode = compiled.graph().node("subProcess").orElseThrow();
        assertEquals(NodeType.SUBPROCESS, subNode.nodeType());
        assertEquals("subStart", subNode.subProcessStartNodeKey());
    }

    /** 方法说明：验证多实例目标节点不存在时编译失败并提示目标缺失。 */
    @Test
    void rejectsMissingMultiInstanceTargetNode() {
        String json = """
                {
                  "processDefId": 301,
                  "version": 1,
                  "startNodeKey": "start",
                  "nodes": [
                    {"key":"start","type":"START","edges":[{"target":"mi"}]},
                    {"key":"mi","type":"MULTI_INSTANCE","multiInstanceTargets":["Process3"],"edges":[{"target":"end"}]},
                    {"key":"end","type":"END","edges":[]}
                  ]
                }
                """;

        DefinitionCompileException ex = assertThrows(DefinitionCompileException.class,
                () -> new JsonDefinitionCompiler().compileArtifacts(json));
        assertTrue(ex.getMessage().contains("multiInstance target node not found"));
    }

    /** 方法说明：验证子流程起始节点不存在时编译失败并提示起始节点缺失。 */
    @Test
    void rejectsMissingSubProcessStartNode() {
        String json = """
                {
                  "processDefId": 302,
                  "version": 1,
                  "startNodeKey": "start",
                  "nodes": [
                    {"key":"start","type":"START","edges":[{"target":"sub"}]},
                    {"key":"sub","type":"SUBPROCESS","subProcessStartNodeKey":"missingFrag","edges":[{"target":"end"}]},
                    {"key":"end","type":"END","edges":[]}
                  ]
                }
                """;

        DefinitionCompileException ex = assertThrows(DefinitionCompileException.class,
                () -> new JsonDefinitionCompiler().compileArtifacts(json));
        assertTrue(ex.getMessage().contains("subprocess start node not found"));
    }

    /** 方法说明：验证缺少 type 字段的旧版 JSON 节点按默认审批节点推断编译。 */
    @Test
    void compilesLegacyJsonWithoutTypeField() {
        String json = """
                {
                  "processDefId": 400,
                  "version": 1,
                  "startNodeKey": "start",
                  "nodes": [
                    {"key":"start","strategy":"COUNTERSIGN","edges":[{"target":"end"}]},
                    {"key":"end","type":"END","edges":[]}
                  ]
                }
                """;

        var compiled = new JsonDefinitionCompiler().compileArtifacts(json);

        assertEquals(NodeType.APPROVAL, compiled.graph().node("start").orElseThrow().nodeType());
        assertEquals(SignStrategyType.COUNTERSIGN, compiled.graph().node("start").orElseThrow().signStrategyType());
    }

    /** 方法说明：验证 recallStrategy 缺省为 SELF_ONLY、可解析 ALL_NODE_TASKS，未知取值编译失败。 */
    @Test
    void parsesRecallStrategyDefaultsToSelfOnlyAndRejectsUnknownValue() {
        String validJson = """
                {
                  "processDefId": 401,
                  "version": 1,
                  "startNodeKey": "start",
                  "nodes": [
                    {"key":"start","type":"START","edges":[{"target":"apDefault"}]},
                    {"key":"apDefault","type":"APPROVAL","strategy":"COUNTERSIGN","assignees":[101,102],"edges":[{"target":"apAll"}]},
                    {"key":"apAll","type":"APPROVAL","strategy":"PERCENTAGE","percentageThreshold":0.6,"recallStrategy":"all_node_tasks","assignees":[101,102],"edges":[{"target":"end"}]},
                    {"key":"end","type":"END","edges":[]}
                  ]
                }
                """;
        CompiledDefinition compiled = new JsonDefinitionCompiler().compileArtifacts(validJson);
        assertEquals(RecallStrategy.SELF_ONLY, compiled.graph().node("apDefault").orElseThrow().recallStrategy());
        assertEquals(RecallStrategy.ALL_NODE_TASKS, compiled.graph().node("apAll").orElseThrow().recallStrategy());

        String invalidJson = """
                {
                  "processDefId": 402,
                  "version": 1,
                  "startNodeKey": "start",
                  "nodes": [
                    {"key":"start","type":"START","edges":[{"target":"apBad"}]},
                    {"key":"apBad","type":"APPROVAL","strategy":"COUNTERSIGN","recallStrategy":"INVALID_MODE","assignees":[101],"edges":[{"target":"end"}]},
                    {"key":"end","type":"END","edges":[]}
                  ]
                }
                """;
        DefinitionCompileException ex = assertThrows(DefinitionCompileException.class,
                () -> new JsonDefinitionCompiler().compileArtifacts(invalidJson));
        assertTrue(ex.getMessage().contains("unknown recallStrategy"));
    }

    /** 方法说明：验证子流程节点 waitForCompletion 缺省为 true，显式配置 false 时正确编译为异步不阻塞模式。 */
    @Test
    void parsesSubProcessWaitForCompletionFlag() {
        String json = """
                {
                  "processDefId": 403,
                  "version": 1,
                  "startNodeKey": "start",
                  "nodes": [
                    {"key":"start","type":"START","edges":[{"target":"syncSub"}]},
                    {"key":"syncSub","type":"SUBPROCESS","subProcessKeys":["childA"],"edges":[{"target":"asyncSub"}]},
                    {"key":"asyncSub","type":"SUBPROCESS","subProcessKeys":["childB"],"waitForCompletion":false,"edges":[{"target":"end"}]},
                    {"key":"end","type":"END","edges":[]}
                  ]
                }
                """;
        CompiledDefinition compiled = new JsonDefinitionCompiler().compileArtifacts(json);
        assertTrue(compiled.graph().node("syncSub").orElseThrow().subProcessConfig().waitForCompletion());
        assertFalse(compiled.graph().node("asyncSub").orElseThrow().subProcessConfig().waitForCompletion());
    }
}