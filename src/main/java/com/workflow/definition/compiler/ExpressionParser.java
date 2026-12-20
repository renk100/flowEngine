/** 模块说明：实现简单的表达式解析器，将条件字符串编译为 ExpressionIR。 */
package com.workflow.definition.compiler;

import com.workflow.definition.model.ExpressionIR;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.Map;
import java.util.Set;
import java.util.function.IntPredicate;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * 简单表达式解析器，将条件字符串编译为可运行的 ExpressionIR。
 *
 * 依赖说明：
 * - 支持比较运算：>、>=、<、<=、==、!=
 * - 支持字符串字面量（单引号或双引号）
 * - 支持数字字面量
 * - 数值统一用 BigDecimal 比较，避免 double 在超大整数、高精度小数、Float 尾差上的精度丢失。
 * - 编译期一次性解析为 Lambda，运行时直接求值。
 * - 后续可替换为 ANTLR/Janino 等完整表达式引擎。
 */
public final class ExpressionParser {
    private static final Logger log = LoggerFactory.getLogger(ExpressionParser.class);

    /** 匹配：变量名 比较运算符 值 */
    private static final Pattern COMPARISON_PATTERN = Pattern.compile(
            "\\s*(\\w+)\\s*(>=|<=|==|!=|>|<)\\s*(.+?)\\s*");

    /** 方法说明：工具类禁止实例化。 */
    private ExpressionParser() {
    }

    /** 方法说明：将条件字符串编译为 ExpressionIR，编译失败时抛出异常。 */
    public static ExpressionIR compile(String expression) {
        if (expression == null || expression.isBlank()) {
            return variables -> true;
        }
        String trimmed = expression.trim();
        Matcher matcher = COMPARISON_PATTERN.matcher(trimmed);
        if (!matcher.matches()) {
            throw new DefinitionCompileException("无法解析表达式: " + expression);
        }
        String variableName = matcher.group(1);
        String operator = matcher.group(2);
        String rawValue = matcher.group(3);

        Object parsedValue = parseValue(rawValue);
        log.debug("表达式编译成功 expr={} variable={} operator={} value={}({})",
                trimmed, variableName, operator, rawValue, parsedValue.getClass().getSimpleName());

        return createIR(variableName, operator, parsedValue, trimmed);
    }

    /** 方法说明：解析字面量值，区分数字和字符串。
     *  数字用 BigDecimal 保留原始精度：若用 Double，9007199254740993 会在编译期
     *  就被截成 9007199254740992，运行时再精确也无法恢复。 */
    private static Object parseValue(String raw) {
        String literal = raw.trim();
        if (literal.startsWith("'") && literal.endsWith("'")) {
            return literal.substring(1, literal.length() - 1);
        }
        if (literal.startsWith("\"") && literal.endsWith("\"")) {
            return literal.substring(1, literal.length() - 1);
        }
        try {
            return new BigDecimal(literal);
        } catch (NumberFormatException e) {
            return literal;
        }
    }

    /** 方法说明：按运算符创建对应的 ExpressionIR（保留引用变量名与原始表达式供运行图预测）。
     *  数值比较统一走 BigDecimal.compareTo，避免 double 的精度丢失。 */
    private static ExpressionIR createIR(String varName, String operator, Object literal, String rawExpr) {
        ExpressionIR delegate = switch (operator) {
            case ">" -> numericComparison(varName, literal, rawExpr, cmp -> cmp > 0);
            case ">=" -> numericComparison(varName, literal, rawExpr, cmp -> cmp >= 0);
            case "<" -> numericComparison(varName, literal, rawExpr, cmp -> cmp < 0);
            case "<=" -> numericComparison(varName, literal, rawExpr, cmp -> cmp <= 0);
            case "==" -> variables -> {
                Object v = variables.get(varName);
                return v != null && valuesEqual(v, literal);
            };
            case "!=" -> variables -> {
                Object v = variables.get(varName);
                return v != null && !valuesEqual(v, literal);
            };
            default -> throw new DefinitionCompileException("不支持的运算符: " + operator + " in " + rawExpr);
        };
        return new CompiledExpression(Set.of(varName), rawExpr, delegate);
    }

    /** 携带元数据（引用变量名与原始表达式）的编译后表达式，支持预测阶段缺变量判定。 */
    private record CompiledExpression(Set<String> referencedVariables, String rawExpression,
                                      ExpressionIR delegate) implements ExpressionIR {
        /** 方法说明：委托底层表达式执行求值。 */
        @Override
        public boolean evaluate(Map<String, Object> variables) {
            return delegate.evaluate(variables);
        }
    }

    /** 方法说明：创建数值比较 IR。
     *  字面量在编译期转 BigDecimal（非法字面量直接编译失败）；变量缺失时返回 false。 */
    private static ExpressionIR numericComparison(String varName, Object literal, String rawExpr,
                                                  IntPredicate predicate) {
        BigDecimal expected;
        try {
            expected = toBigDecimal(literal);
        } catch (NumberFormatException e) {
            throw new DefinitionCompileException("数值比较要求数值字面量: " + rawExpr);
        }
        return variables -> {
            Object v = variables.get(varName);
            return v != null && predicate.test(toBigDecimal(v).compareTo(expected));
        };
    }

    /** 方法说明：把数值或数字字符串转成 BigDecimal，保留十进制精度。
     *  - Float 用 Float.toString，避免 0.1f 扩宽成 double 后变成 0.10000000149011612；
     *  - Double 用 BigDecimal.valueOf（内部 Double.toString），得到最短往返表示；
     *  - 整型/BigInteger 精确转换；其余 Number/字符串按 toString 解析。 */
    private static BigDecimal toBigDecimal(Object v) {
        if (v instanceof BigDecimal bd) {
            return bd;
        }
        if (v instanceof BigInteger bi) {
            return new BigDecimal(bi);
        }
        if (v instanceof Byte || v instanceof Short || v instanceof Integer || v instanceof Long) {
            return BigDecimal.valueOf(((Number) v).longValue());
        }
        if (v instanceof Float f) {
            return new BigDecimal(Float.toString(f));
        }
        if (v instanceof Double d) {
            return BigDecimal.valueOf(d);
        }
        return new BigDecimal(v.toString().trim());
    }

    /** 方法说明：等值比较时做数值强转，兼容流程变量以字符串落库（如 "10" == 10）的场景。
     *  数值转 BigDecimal 后用 compareTo 比较：既不丢精度，也忽略 1 与 1.00 的 scale 差异。 */
    private static boolean valuesEqual(Object v, Object literal) {
        if (v instanceof Number || literal instanceof Number) {
            try {
                return toBigDecimal(v).compareTo(toBigDecimal(literal)) == 0;
            } catch (NumberFormatException e) {
                return false;
            }
        }
        return v.equals(literal);
    }
}
