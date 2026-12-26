/** 模块说明：编译后的通用值表达式 IR（服务于表单计算字段、算术与聚合表达式）。 */
package com.workflow.definition.model;

import java.util.Map;
import java.util.Set;

/**
 * 返回任意白名单标量/集合值（如 {@code BigDecimal}、{@code String}、{@code Boolean}、{@code List}、{@code null}）的编译期表达式。
 */
@FunctionalInterface
public interface ValueExpressionIR {

    /** 方法说明：基于变量帧求值，返回计算结果（数值统一为 BigDecimal，除零或缺失路径返回 null）。 */
    Object evaluateValue(Map<String, Object> variables);

    /** 方法说明：返回引用的根变量名集合。 */
    default Set<String> referencedVariables() {
        return Set.of();
    }

    /** 方法说明：返回引用的完整变量路径集合（如 {@code customer.level}、{@code items.amount}）。 */
    default Set<String> referencedPaths() {
        return referencedVariables();
    }

    /** 方法说明：返回原始表达式文本。 */
    default String rawExpression() {
        return "";
    }
}
