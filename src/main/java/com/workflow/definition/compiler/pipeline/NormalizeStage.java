/** 模块说明：实现 Workflow Compiler 的 Normalize 阶段。 */
package com.workflow.definition.compiler.pipeline;

import com.workflow.definition.compiler.DefinitionCompileException;
import com.workflow.definition.compiler.ast.DefinitionAst;

/**
 * Normalizes parsed AST into a compiler document with an explicit start node.
 *
 * 依赖说明：
 * - 不访问外部系统。
 * - 仅做输入完整性和默认 start node 补齐。
 */
public class NormalizeStage implements CompilerStage<DefinitionAst, NormalizedDefinition> {

    /** 方法说明：返回当前编译阶段名称。 */
    @Override
    public String name() {
        return "Normalize";
    }

    /** 方法说明：校验基础定义结构，并补齐未显式声明的开始节点 key。 */
    @Override
    public NormalizedDefinition apply(DefinitionAst input) {
        if (input == null) {
            throw new DefinitionCompileException("definition ast is required");
        }
        if (input.nodes().isEmpty()) {
            throw new DefinitionCompileException("definition must contain nodes");
        }
        String startNodeKey = input.startNodeKey();
        if (startNodeKey == null || startNodeKey.isBlank()) {
            startNodeKey = input.nodes().getFirst().key();
        }
        return new NormalizedDefinition(input.processDefId(), input.version(), startNodeKey, input.nodes(),
                input.allowImplicitPassEnd(), input.transitionMode(), input.allowRecallAfterComplete(),
                input.variableMode(), input.declaredVariables(), input.variableDefaults(),
                input.formBinding());
    }
}
