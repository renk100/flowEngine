/** 模块说明：编排 Workflow Compiler 的多阶段流水线。 */
package com.workflow.definition.compiler.pipeline;

import com.workflow.definition.compiler.ast.DefinitionAst;
import com.workflow.definition.model.CompiledDefinition;

/**
 * Workflow compiler pipeline entry point.
 *
 * 依赖说明：
 * - 当前默认流水线为 Normalize -> SemanticCheck -> GraphOptimize。
 * - 后续 Parse、Expression Compile 和 Capability Compile 可在该入口继续扩展。
 */
public class CompilerPipeline {
    private final NormalizeStage normalizeStage;
    private final SemanticCheckStage semanticCheckStage;
    private final GraphOptimizeStage graphOptimizeStage;

    /** 方法说明：注入编译阶段，便于单元测试替换或扩展阶段实现。 */
    public CompilerPipeline(
            NormalizeStage normalizeStage,
            SemanticCheckStage semanticCheckStage,
            GraphOptimizeStage graphOptimizeStage) {
        this.normalizeStage = normalizeStage;
        this.semanticCheckStage = semanticCheckStage;
        this.graphOptimizeStage = graphOptimizeStage;
    }

    /** 方法说明：创建默认三阶段 Compiler Pipeline。 */
    public static CompilerPipeline defaultPipeline() {
        return new CompilerPipeline(new NormalizeStage(), new SemanticCheckStage(), new GraphOptimizeStage());
    }

    /** 方法说明：按固定顺序执行编译阶段并返回不可变执行制品。 */
    public CompiledDefinition compile(DefinitionAst ast) {
        NormalizedDefinition normalized = normalizeStage.apply(ast);
        SemanticDefinition semantic = semanticCheckStage.apply(normalized);
        return graphOptimizeStage.apply(semantic);
    }
}
