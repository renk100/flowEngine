/** 模块说明：验证下一代 Workflow Compiler 的多阶段流水线骨架。 */
package com.workflow.definition.compiler;

import com.workflow.common.enums.NodeType;
import com.workflow.common.enums.SignStrategyType;
import com.workflow.definition.compiler.ast.DefinitionAst;
import com.workflow.definition.compiler.pipeline.CompilerPipeline;
import com.workflow.definition.model.CompiledDefinition;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CompilerPipelineTest {

    /** 方法说明：验证 AST 经 Normalize/SemanticCheck/GraphOptimize 流水线产出不可变制品、能力表与 Join 依赖。 */
    @Test
    void compilesAstThroughNamedStagesIntoImmutableArtifacts() {
        DefinitionAst ast = new DefinitionAst(
                100L, 1, "start",
                List.of(
                        node("start", NodeType.START, "gateway"),
                        nodeWithEdges("gateway", NodeType.EXCLUSIVE_GATEWAY, List.of(
                                new DefinitionAst.EdgeAst("approve", null, null),
                                new DefinitionAst.EdgeAst("end", com.workflow.common.enums.EdgeTrigger.REJECT, null))),
                        node("approve", NodeType.APPROVAL, "end"),
                        node("end", NodeType.END)),
                true);

        var compiled = CompilerPipeline.defaultPipeline().compile(ast);

        assertEquals(List.of("Normalize", "SemanticCheck", "GraphOptimize"), compiled.stageNames());
        assertTrue(compiled.reachableNodeKeys().containsAll(List.of("start", "gateway", "approve", "end")));
        assertEquals(NodeType.EXCLUSIVE_GATEWAY, compiled.graph().node("gateway").orElseThrow().nodeType());
        assertTrue(compiled.capabilityTable().capabilitiesFor("approve").contains("APPROVAL"));
        assertTrue(compiled.joinDependency().dependencies().isEmpty());
        assertThrows(UnsupportedOperationException.class,
                () -> compiled.graph().nodes().put("late", compiled.graph().nodes().get("end")));
    }

    /** 方法说明：验证流水线拒绝无 loopGuard 保护的静态审批环。 */
    @Test
    void rejectsStaticCyclesInPipeline() {
        DefinitionAst ast = new DefinitionAst(
                100L, 1, "a",
                List.of(
                        node("a", NodeType.APPROVAL, "b"),
                        node("b", NodeType.APPROVAL, "a")),
                true);

        assertThrows(DefinitionCompileException.class,
                () -> CompilerPipeline.defaultPipeline().compile(ast));
    }

    /** 方法说明：验证 SUBPROCESS 节点缺少子流程起始节点 key 时编译失败。 */
    @Test
    void rejectsSubProcessWithoutStartNodeKey() {
        DefinitionAst ast = new DefinitionAst(
                100L, 1, "sub",
                List.of(
                        new DefinitionAst.NodeAst("sub", NodeType.SUBPROCESS, SignStrategyType.COUNTERSIGN, 1.0, 8,
                                List.of(new DefinitionAst.EdgeAst("end", null, null)),
                                null, List.of(), List.of(), 0, null, null),
                        node("end", NodeType.END)),
                true);

        assertThrows(DefinitionCompileException.class,
                () -> CompilerPipeline.defaultPipeline().compile(ast));
    }

    /** 方法说明：验证配置 loopGuard 后允许有限自环并保留循环保护次数。 */
    @Test
    void acceptsFiniteCycleWhenLoopGuardIsConfigured() {
        DefinitionAst ast = new DefinitionAst(1L, 1, "loop",
                List.of(
                        new DefinitionAst.NodeAst("loop", NodeType.SERVICE_TASK, SignStrategyType.COUNTERSIGN, 1.0, 8,
                                List.of(new DefinitionAst.EdgeAst("loop", null, null)),
                                null, List.of(), List.of(), 3, null, null),
                        node("end", NodeType.END)),
                true);

        CompiledDefinition compiled = CompilerPipeline.defaultPipeline().compile(ast);
        assertEquals(3, compiled.graph().nodes().get("loop").loopGuard());
    }

    /** 方法说明：验证条件分支指向不存在目标节点时编译失败。 */
    @Test
    void rejectsConditionBranchWithMissingTarget() {
        DefinitionAst ast = new DefinitionAst(1L, 1, "gateway",
                List.of(
                        nodeWithEdges("gateway", NodeType.EXCLUSIVE_GATEWAY, List.of(
                                new DefinitionAst.EdgeAst("missing", null, "amount > 100"))),
                        node("end", NodeType.END)),
                true);

        assertThrows(DefinitionCompileException.class,
                () -> CompilerPipeline.defaultPipeline().compile(ast));
    }

    /** 方法说明：验证条件自环未配置 loopGuard 时编译失败。 */
    @Test
    void rejectsConditionCycleWithoutLoopGuard() {
        DefinitionAst ast = new DefinitionAst(1L, 1, "gateway",
                List.of(
                        nodeWithEdges("gateway", NodeType.EXCLUSIVE_GATEWAY, List.of(
                                new DefinitionAst.EdgeAst("gateway", null, "count < 3")))),
                true);

        assertThrows(DefinitionCompileException.class,
                () -> CompilerPipeline.defaultPipeline().compile(ast));
    }

    /** 方法说明：验证并行网关分叉到 Join 的依赖配额只统计真实分支数，不因转换边膨胀。 */
    @Test
    void parallelGatewayTransitionEdgeDoesNotInflateJoinQuota() {
        DefinitionAst ast = new DefinitionAst(1L, 1, "start",
                List.of(
                        node("start", NodeType.START, "pg"),
                        node("pg", NodeType.PARALLEL_GATEWAY, "bA", "bB"),
                        node("bA", NodeType.APPROVAL, "join"),
                        node("bB", NodeType.APPROVAL, "join"),
                        node("join", NodeType.JOIN_GATEWAY, "end"),
                        node("end", NodeType.END)),
                true);

        var compiled = CompilerPipeline.defaultPipeline().compile(ast);
        var dependency = compiled.joinDependencies().get("join");
        assertNotNull(dependency, "join dependency must exist");
        assertEquals(2, dependency.requiredCount(),
                "parallel fork branches must contribute exactly two join arrivals");
    }

    /** 方法说明：构建带无条件出线的节点（出线按参数顺序）。 */
    private static DefinitionAst.NodeAst node(String key, NodeType type, String... targets) {
        return nodeWithEdges(key, type, Arrays.stream(targets)
                .map(target -> new DefinitionAst.EdgeAst(target, null, null))
                .toList());
    }

    /** 方法说明：构建带指定出线列表的节点（新 NodeAst 签名）。 */
    private static DefinitionAst.NodeAst nodeWithEdges(String key, NodeType type,
                                                       List<DefinitionAst.EdgeAst> edges) {
        return new DefinitionAst.NodeAst(key, type, SignStrategyType.COUNTERSIGN, 1.0, 8,
                edges, null, List.of(), List.of(), 0, null, null);
    }
}
