/** 模块说明：定义编译后的表达式中间表示，供运行时求值。 */
package com.workflow.definition.model;

import java.util.Map;
import java.util.Set;

/**
 * 编译期生成的表达式 IR（Intermediate Representation）。
 *
 * 依赖说明：
 * - Compiler 将表达式字符串（如 "amount > 10000"）解析为 ExpressionIR。
 * - 执行器拿到变量帧后调用 evaluate 求值，不需要重新解析字符串。
 * - 类似数据库 SQL 编译：解析一次，执行多次。
 */
@FunctionalInterface
public interface ExpressionIR {

    /** 方法说明：基于运行时变量帧求值表达式，拿当前流程变量跑一遍这条线上的条件。返回布尔结果 */
    boolean evaluate(Map<String, Object> variables);

    /** 方法说明：返回表达式引用的变量名集合（供运行图预测判断是否缺变量）。 */
    default Set<String> referencedVariables() {
        return Set.of();
    }

    /** 方法说明：返回表达式引用的完整变量路径集合（如 {@code customer.level}、{@code items.amount}）。 */
    default Set<String> referencedPaths() {
        return referencedVariables();
    }

    /** 方法说明：返回原始条件表达式文本（供运行图预测展示原因）。 */
    default String rawExpression() {
        return "";
    }
}
