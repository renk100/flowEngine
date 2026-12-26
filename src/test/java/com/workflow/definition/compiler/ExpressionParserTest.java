/** 模块说明：验证表达式解析器的数值/字符串等值比较强转行为。 */
package com.workflow.definition.compiler;

import com.workflow.definition.model.ExpressionIR;
import com.workflow.definition.model.ValueExpressionIR;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ExpressionParserTest {

    @Test
    /** 方法说明：安全 FEEL 子集支持嵌套变量、括号、布尔逻辑和白名单集合函数。 */
    void evaluatesNestedBooleanAndCollectionExpression() {
        ExpressionIR ir = ExpressionParser.compile(
                "applicant.department == 'R&D' and (amount >= 1000 or contains(tags, 'urgent'))");

        assertTrue(ir.evaluate(Map.of(
                "applicant", Map.of("department", "R&D"),
                "amount", new BigDecimal("999"),
                "tags", List.of("urgent", "budget"))));
        assertTrue(ir.referencedVariables().containsAll(java.util.Set.of("applicant", "amount", "tags")));
    }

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

    @Test
    /** 方法说明：验证 in 运算符、列表字面量、not/! 以及布尔优先级（or < and < not）。 */
    void evaluatesInListNotAndBooleanPrecedence() {
        ExpressionIR inIr = ExpressionParser.compile("status in ['APPROVED', 'DONE'] and not (flagged == true)");
        assertTrue(inIr.evaluate(Map.of("status", "APPROVED", "flagged", false)));
        assertFalse(inIr.evaluate(Map.of("status", "APPROVED", "flagged", true)));
        assertFalse(inIr.evaluate(Map.of("status", "REJECTED", "flagged", false)));

        // or 优先级低于 and：true or false and false == true or (false and false) == true
        ExpressionIR precedence = ExpressionParser.compile("a == 1 or b == 1 and c == 1");
        assertTrue(precedence.evaluate(Map.of("a", 1, "b", 0, "c", 0)));
        assertFalse(precedence.evaluate(Map.of("a", 0, "b", 1, "c", 0)));
        assertTrue(precedence.evaluate(Map.of("a", 0, "b", 1, "c", 1)));

        // ! 与括号覆盖优先级
        ExpressionIR grouped = ExpressionParser.compile("!(a == 1 or b == 1) and c == 2");
        assertTrue(grouped.evaluate(Map.of("a", 0, "b", 0, "c", 2)));
        assertFalse(grouped.evaluate(Map.of("a", 1, "b", 0, "c", 2)));
    }

    @Test
    /** 方法说明：验证全部白名单函数（contains/startsWith/endsWith/isEmpty/size/exists）及参数个数校验。 */
    void evaluatesAllAllowListedFunctionsAndChecksArity() {
        assertTrue(ExpressionParser.compile("startsWith(code, 'PRJ-') and endsWith(code, '-CN')")
                .evaluate(Map.of("code", "PRJ-1001-CN")));
        assertTrue(ExpressionParser.compile("contains(meta, 'vip') and contains(title, '紧急')")
                .evaluate(Map.of("meta", Map.of("vip", true), "title", "紧急审批单")));
        assertTrue(ExpressionParser.compile("isEmpty(note) and isEmpty(items)")
                .evaluate(Map.of("note", "", "items", List.of())));
        assertTrue(ExpressionParser.compile("size(items) >= 2 and size(title) == 3")
                .evaluate(Map.of("items", List.of("a", "b"), "title", "abc")));
        assertTrue(ExpressionParser.compile("exists(user.name) and not exists(user.missing)")
                .evaluate(Map.of("user", Map.of("name", "alice"))));

        assertThrows(DefinitionCompileException.class, () -> ExpressionParser.compile("contains(tags)"));
        assertThrows(DefinitionCompileException.class, () -> ExpressionParser.compile("size(a, b)"));
    }

    @Test
    /** 方法说明：缺失路径、null 等值比较、转义字符串与空表达式恒真语义均保持确定性。 */
    void handlesNullMissingPathsEscapedStringsAndBlankExpression() {
        assertTrue(ExpressionParser.compile("").evaluate(Map.of()));
        assertTrue(ExpressionParser.compile("   ").evaluate(Map.of()));
        assertTrue(ExpressionParser.compile("a.b.c == null").evaluate(Map.of("a", Map.of())));
        assertFalse(ExpressionParser.compile("a.b.c != null").evaluate(Map.of()));
        assertFalse(ExpressionParser.compile("a.b.c > 0").evaluate(Map.of()));
        assertTrue(ExpressionParser.compile("msg == 'it\\'s ok'").evaluate(Map.of("msg", "it's ok")));
    }

    @Test
    /** 方法说明：非白名单函数调用与非法语法必须在编译期拒绝并携带 offset 偏移位置。 */
    void rejectsUnsafeFunctionsAndSyntaxErrorsWithOffset() {
        DefinitionCompileException unsafe = assertThrows(DefinitionCompileException.class,
                () -> ExpressionParser.compile("exec('id')"));
        assertTrue(unsafe.getMessage().contains("offset"), unsafe.getMessage());
        assertTrue(unsafe.getMessage().contains("not allow-listed"), unsafe.getMessage());

        DefinitionCompileException unterminated = assertThrows(DefinitionCompileException.class,
                () -> ExpressionParser.compile("name == 'unterminated"));
        assertTrue(unterminated.getMessage().contains("offset"), unterminated.getMessage());

        DefinitionCompileException badChar = assertThrows(DefinitionCompileException.class,
                () -> ExpressionParser.compile("a + b"));
        assertTrue(badChar.getMessage().contains("offset"), badChar.getMessage());
    }

    @Test
    /** 方法说明：验证精确 BigDecimal 算术、无空格减法、除零安全返回 null 与布尔比较组合。 */
    void evaluatesBigDecimalArithmeticAndHandlesDivisionByZero() {
        ValueExpressionIR expr = ExpressionParser.compileValue("10-5 + (price * qty) / divisor");
        Object value = expr.evaluateValue(Map.of(
                "price", new BigDecimal("19.95"),
                "qty", 3,
                "divisor", 2));
        assertEquals(0, new BigDecimal("34.925").compareTo((BigDecimal) value));

        // 除零与取模零均返回 null，不抛 ArithmeticException
        assertEquals(null, ExpressionParser.compileValue("10 / 0").evaluateValue(Map.of()));
        assertEquals(null, ExpressionParser.compileValue("10 % 0").evaluateValue(Map.of()));
        assertEquals(0, new BigDecimal("1").compareTo((BigDecimal) ExpressionParser.compileValue("10 % 3").evaluateValue(Map.of())));
        assertEquals(0, new BigDecimal("-12.5").compareTo((BigDecimal) ExpressionParser.compileValue("-12.5").evaluateValue(Map.of())));

        // 条件表达式允许算术比较，且记录完整嵌套路径
        ExpressionIR cond = ExpressionParser.compile("a + b > maxBudget and customer.level == 'VIP'");
        assertTrue(cond.evaluate(Map.of("a", 60, "b", 50, "maxBudget", 100, "customer", Map.of("level", "VIP"))));
        assertTrue(cond.referencedPaths().contains("customer.level"));
        assertTrue(cond.referencedVariables().contains("customer"));
    }

    @Test
    /** 方法说明：验证列表投影、元素级算术与 sum/count/avg/round/abs/min/max 聚合函数。 */
    void evaluatesListProjectionVectorArithmeticAndAggregates() {
        Map<String, Object> vars = Map.of(
                "items", List.of(
                        Map.of("price", new BigDecimal("100.5"), "qty", 2, "note", "a"),
                        Map.of("price", new BigDecimal("50"), "qty", 3, "note", "b")));
        Object total = ExpressionParser.compileValue("sum(items.price * items.qty)").evaluateValue(vars);
        assertEquals(0, new BigDecimal("351").compareTo((BigDecimal) total));

        Object cnt = ExpressionParser.compileValue("count(items.price)").evaluateValue(vars);
        assertEquals(2, cnt);

        Object avg = ExpressionParser.compileValue("avg(items.price)").evaluateValue(vars);
        assertEquals(0, new BigDecimal("75.25").compareTo((BigDecimal) avg));

        assertEquals(0, new BigDecimal("3.14").compareTo(
                (BigDecimal) ExpressionParser.compileValue("round(3.14159, 2)").evaluateValue(Map.of())));
        assertEquals(0, new BigDecimal("42").compareTo(
                (BigDecimal) ExpressionParser.compileValue("abs(-42)").evaluateValue(Map.of())));
        assertEquals(0, new BigDecimal("5").compareTo(
                (BigDecimal) ExpressionParser.compileValue("min(items.qty * 5, 5)").evaluateValue(vars)));
        assertEquals(0, new BigDecimal("15").compareTo(
                (BigDecimal) ExpressionParser.compileValue("max(items.qty * 5)").evaluateValue(vars)));

        ExpressionIR cond = ExpressionParser.compile("sum(items.price * items.qty) >= 350");
        assertTrue(cond.evaluate(vars));
        assertTrue(cond.referencedPaths().contains("items.price"));
        assertTrue(cond.referencedPaths().contains("items.qty"));
    }

    @Test
    /** 方法说明：验证过深括号嵌套在编译期被拒绝，防止栈溢出。 */
    void rejectsExcessiveNestingDepth() {
        String deep = "(".repeat(40) + "1" + ")".repeat(40);
        assertThrows(DefinitionCompileException.class, () -> ExpressionParser.compileValue(deep));
    }
}
