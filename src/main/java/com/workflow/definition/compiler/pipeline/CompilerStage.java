/** 模块说明：定义 Workflow Compiler 单阶段处理契约。 */
package com.workflow.definition.compiler.pipeline;

/**
 * One compiler stage in the definition pipeline.
 *
 * 依赖说明：
 * - 泛型输入输出让 Parse、Normalize、Semantic 和 Optimize 可以独立演进。
 * - 当前阶段均为纯内存计算，不访问数据库或外部服务。
 */
public interface CompilerStage<I, O> {

    /** 方法说明：返回阶段名称，用于编译报告和测试断言。 */
    String name();

    /** 方法说明：执行单个编译阶段，返回下一阶段输入。 */
    O apply(I input);
}
