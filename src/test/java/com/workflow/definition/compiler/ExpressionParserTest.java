/** 模块说明：验证表达式解析器的数值/字符串等值比较强转行为。 */
package com.workflow.definition.compiler;

import com.workflow.definition.model.ExpressionIR;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ExpressionParserTest {

    @Test
    /** 方法说明：流程变量以字符串落库（"10"）时，== 数字字面量必须命中（修复自连线不生效）。 */
    void stringVariableEqualsNumericLiteral() {
        ExpressionIR ir = ExpressionParser.compile("amount == 10");
        assertTrue(ir.evaluate(Map.of("amount", "10")));
        assertFalse(ir.evaluate(Map.of("amount", "100")));
    }

    @Test
    /** 方法说明：!= 同样需要数值强转，避免字符串 "10" 被误判为不等于 10。 */
    void stringVariableNotEqualsNumericLiteral() {
        ExpressionIR ir = ExpressionParser.compile("amount != 10");
        assertFalse(ir.evaluate(Map.of("amount", "10")));
        assertTrue(ir.evaluate(Map.of("amount", "100")));
    }

    @Test
    /** 方法说明：字符串字面量与字符串变量比较仍走 equals。 */
    void stringLiteralEqualsStringVariable() {
        ExpressionIR ir = ExpressionParser.compile("riskLevel == 'HIGH'");
        assertTrue(ir.evaluate(Map.of("riskLevel", "HIGH")));
        assertFalse(ir.evaluate(Map.of("riskLevel", "LOW")));
    }

    @Test
    /** 方法说明：数值运算符（>,<）既有数值强转，不受影响。 */
    void numericComparisonCoercionStillWorks() {
        ExpressionIR ir = ExpressionParser.compile("amount > 10000");
        assertTrue(ir.evaluate(Map.of("amount", "20000")));
        assertFalse(ir.evaluate(Map.of("amount", "5000")));
    }

    @Test
    /** 方法说明：超过 double 安全整数范围（2^53）的 Long 必须按精确值比较，不能因舍入误判相等。 */
    void largeLongEqualityKeepsPrecision() {
        ExpressionIR ir = ExpressionParser.compile("id == 9007199254740992");
        assertFalse(ir.evaluate(Map.of("id", 9007199254740993L)));
        assertTrue(ir.evaluate(Map.of("id", 9007199254740992L)));
    }

    @Test
    /** 方法说明：超过 double 安全整数范围的 Long 大小比较必须精确。 */
    void largeLongComparisonKeepsPrecision() {
        ExpressionIR ir = ExpressionParser.compile("id > 9007199254740992");
        assertTrue(ir.evaluate(Map.of("id", 9007199254740993L)));
        assertFalse(ir.evaluate(Map.of("id", 9007199254740992L)));
    }

    @Test
    /** 方法说明：Float 0.1f 与字面量 0.1 在业务语义上应相等，不能因 float 扩宽 double 的尾差误判。 */
    void floatDecimalEqualsSameLiteral() {
        ExpressionIR ir = ExpressionParser.compile("price == 0.1");
        assertTrue(ir.evaluate(Map.of("price", 0.1f)));
    }

    @Test
    /** 方法说明：高精度 BigDecimal 按十进制精确比较，不能被 double 舍入后误判相等。 */
    void bigDecimalEqualityKeepsPrecision() {
        ExpressionIR ir = ExpressionParser.compile("rate == 0.10000000000000000001");
        assertFalse(ir.evaluate(Map.of("rate", new BigDecimal("0.10000000000000000002"))));
        assertTrue(ir.evaluate(Map.of("rate", new BigDecimal("0.10000000000000000001"))));
    }

    @Test
    /** 方法说明：数值比较的字面量必须是数字，非法定义应在编译期报错而不是运行时抛异常。 */
    void nonNumericLiteralForRelationalComparisonFailsAtCompileTime() {
        assertThrows(DefinitionCompileException.class,
                () -> ExpressionParser.compile("amount > HIGH"));
    }
}
