/** 模块说明：安全 FEEL 子集表达式的编译入口（支持布尔逻辑、精确 BigDecimal 算术、列表路径投影与聚合函数）。 */
package com.workflow.definition.compiler;

import com.workflow.definition.model.ExpressionIR;
import com.workflow.definition.model.ValueExpressionIR;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.RoundingMode;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * 编译安全的类 FEEL 条件表达式与通用计算表达式。
 *
 * <p>仅使用 JDK 标量、Map 和 Collection：没有脚本引擎、反射调用、赋值或循环。
 * 支持布尔逻辑、括号、嵌套/列表路径投影（{@code items.amount}）、BigDecimal 算术（{@code + - * / %}）、
 * 列表元素级运算（{@code sum(items.price * items.qty)}）、{@code in} 与白名单函数
 * （{@code contains/startsWith/endsWith/isEmpty/size/exists/abs/round/min/max/sum/count/avg}）。
 * 除零返回 {@code null}，不抛运行时算术异常。</p>
 */
public final class ExpressionParser {
    private static final Logger log = LoggerFactory.getLogger(ExpressionParser.class);
    private static final Pattern ALL_CAPS_IDENTIFIER = Pattern.compile("^[A-Z][A-Z0-9_]+$");

    private ExpressionParser() {
    }

    /** 方法说明：编译布尔条件表达式（空表达式沿用旧版恒真语义；顶层裸算术表达式拒绝编译）。 */
    public static ExpressionIR compile(String expression) {
        if (expression == null || expression.isBlank()) {
            return variables -> true;
        }
        Parser parser = new Parser(expression);
        ParsedNode root = parser.parseExpression();
        parser.expect(TokenType.EOF);
        // 保持历史安全契约：边条件顶层不能是裸算术运算（如 "a + b"），应写成比较表达式（如 "a + b > 10"）
        if (root.isArithmetic()) {
            throw parser.errorAt(0, "condition expression must evaluate to boolean, not bare arithmetic");
        }
        Set<String> references = Set.copyOf(parser.references);
        Set<String> paths = Set.copyOf(parser.paths);
        log.debug("安全条件表达式编译成功 expr={} referencedRoots={} paths={}", expression, references, paths);
        return new CompiledExpression(expression, references, paths, root.node());
    }

    /** 方法说明：编译通用值表达式（用于表单计算字段、算术预览与聚合计算）。 */
    public static ValueExpressionIR compileValue(String expression) {
        if (expression == null || expression.isBlank()) {
            return variables -> null;
        }
        Parser parser = new Parser(expression);
        ParsedNode root = parser.parseExpression();
        parser.expect(TokenType.EOF);
        Set<String> references = Set.copyOf(parser.references);
        Set<String> paths = Set.copyOf(parser.paths);
        log.debug("安全值表达式编译成功 expr={} referencedRoots={} paths={}", expression, references, paths);
        return new CompiledValueExpression(expression, references, paths, root.node());
    }

    /** 方法说明：携带元数据的不可变布尔条件编译制品。 */
    private record CompiledExpression(String raw, Set<String> references, Set<String> paths, ValueNode root)
            implements ExpressionIR {
        @Override
        public boolean evaluate(Map<String, Object> variables) {
            EvalBudget budget = new EvalBudget();
            return Values.bool(root.value(variables == null ? Map.of() : variables, budget));
        }

        @Override
        public Set<String> referencedVariables() {
            return references;
        }

        @Override
        public Set<String> referencedPaths() {
            return paths;
        }

        @Override
        public String rawExpression() {
            return raw;
        }
    }

    /** 方法说明：携带元数据的不可变值表达式编译制品。 */
    private record CompiledValueExpression(String raw, Set<String> references, Set<String> paths, ValueNode root)
            implements ValueExpressionIR {
        @Override
        public Object evaluateValue(Map<String, Object> variables) {
            EvalBudget budget = new EvalBudget();
            return root.value(variables == null ? Map.of() : variables, budget);
        }

        @Override
        public Set<String> referencedVariables() {
            return references;
        }

        @Override
        public Set<String> referencedPaths() {
            return paths;
        }

        @Override
        public String rawExpression() {
            return raw;
        }
    }

    /** 单次求值步数预算，防止异常构造导致 CPU 放大。 */
    private static final class EvalBudget {
        private static final int MAX_EVAL_STEPS = 10_000;
        private int steps;

        private void step() {
            if (++steps > MAX_EVAL_STEPS) {
                throw new IllegalStateException("expression evaluation exceeded step budget " + MAX_EVAL_STEPS);
            }
        }
    }

    @FunctionalInterface
    private interface ValueNode {
        Object value(Map<String, Object> variables, EvalBudget budget);
    }

    private record ParsedNode(ValueNode node, boolean isArithmetic, Token singleIdentifier) {
        static ParsedNode of(ValueNode node) {
            return new ParsedNode(node, false, null);
        }

        static ParsedNode arith(ValueNode node) {
            return new ParsedNode(node, true, null);
        }

        static ParsedNode ident(ValueNode node, Token token) {
            return new ParsedNode(node, false, token);
        }
    }

    /**
     * 递归下降解析器，优先级从低到高：
     * or → and → not → comparison → additive (+,-) → multiplicative (*,/,%) → unary (-,+,!) → primary。
     */
    private static final class Parser {
        private static final int MAX_TOKENS = 1_024;
        private static final int MAX_AST_DEPTH = 32;
        private final String source;
        private final Lexer lexer;
        private final Set<String> references = new LinkedHashSet<>();
        private final Set<String> paths = new LinkedHashSet<>();
        private Token current;
        private int tokenCount;
        private int depth;

        private Parser(String source) {
            this.source = source;
            this.lexer = new Lexer(source);
            advance();
        }

        private ParsedNode enter() {
            if (++depth > MAX_AST_DEPTH) {
                throw error("expression nesting exceeds max depth " + MAX_AST_DEPTH);
            }
            return null;
        }

        private void exit() {
            depth--;
        }

        private ParsedNode parseExpression() {
            return parseOr();
        }

        private ParsedNode parseOr() {
            ParsedNode node = parseAnd();
            while (match(TokenType.OR)) {
                ValueNode left = node.node();
                ValueNode right = parseAnd().node();
                node = ParsedNode.of((vars, budget) -> {
                    budget.step();
                    return Values.bool(left.value(vars, budget)) || Values.bool(right.value(vars, budget));
                });
            }
            return node;
        }

        private ParsedNode parseAnd() {
            ParsedNode node = parseNot();
            while (match(TokenType.AND)) {
                ValueNode left = node.node();
                ValueNode right = parseNot().node();
                node = ParsedNode.of((vars, budget) -> {
                    budget.step();
                    return Values.bool(left.value(vars, budget)) && Values.bool(right.value(vars, budget));
                });
            }
            return node;
        }

        private ParsedNode parseNot() {
            if (!match(TokenType.NOT)) {
                return parseComparison();
            }
            enter();
            try {
                ValueNode value = parseNot().node();
                return ParsedNode.of((vars, budget) -> {
                    budget.step();
                    return !Values.bool(value.value(vars, budget));
                });
            } finally {
                exit();
            }
        }

        private ParsedNode parseComparison() {
            ParsedNode leftParsed = parseAdditive();
            TokenType operator = current.type;
            if (!operator.comparison()) {
                return leftParsed;
            }
            advance();
            ParsedNode rightParsed = parseAdditive();
            // 兼容历史 DSL 防误写保护：关系比较右侧若为独立的纯大写标识符（如 amount > HIGH），
            // 在编译期拒绝以防把未加引号的字符串常量误当变量；小写/驼峰变量、路径及算术表达式正常放行。
            if ((operator == TokenType.GT || operator == TokenType.GE || operator == TokenType.LT || operator == TokenType.LE)
                    && rightParsed.singleIdentifier() != null
                    && ALL_CAPS_IDENTIFIER.matcher(rightParsed.singleIdentifier().text).matches()) {
                throw errorAt(rightParsed.singleIdentifier().position, "numeric comparison requires numeric literal");
            }
            ValueNode left = leftParsed.node();
            ValueNode right = rightParsed.node();
            return ParsedNode.of(switch (operator) {
                case EQ -> (vars, b) -> { b.step(); return Values.equals(left.value(vars, b), right.value(vars, b)); };
                case NE -> (vars, b) -> { b.step(); return !Values.equals(left.value(vars, b), right.value(vars, b)); };
                case GT -> (vars, b) -> { b.step(); return Values.greater(left.value(vars, b), right.value(vars, b)); };
                case GE -> (vars, b) -> { b.step(); return Values.greaterOrEqual(left.value(vars, b), right.value(vars, b)); };
                case LT -> (vars, b) -> { b.step(); return Values.less(left.value(vars, b), right.value(vars, b)); };
                case LE -> (vars, b) -> { b.step(); return Values.lessOrEqual(left.value(vars, b), right.value(vars, b)); };
                case IN -> (vars, b) -> { b.step(); return Values.contains(right.value(vars, b), left.value(vars, b)); };
                default -> throw error("unsupported comparison");
            });
        }

        private ParsedNode parseAdditive() {
            ParsedNode node = parseMultiplicative();
            while (current.type == TokenType.PLUS || current.type == TokenType.MINUS) {
                TokenType op = current.type;
                advance();
                ValueNode left = node.node();
                ValueNode right = parseMultiplicative().node();
                node = ParsedNode.arith((vars, b) -> {
                    b.step();
                    return Values.binaryArith(left.value(vars, b), right.value(vars, b), op, b);
                });
            }
            return node;
        }

        private ParsedNode parseMultiplicative() {
            ParsedNode node = parseUnary();
            while (current.type == TokenType.STAR || current.type == TokenType.SLASH || current.type == TokenType.PERCENT) {
                TokenType op = current.type;
                advance();
                ValueNode left = node.node();
                ValueNode right = parseUnary().node();
                node = ParsedNode.arith((vars, b) -> {
                    b.step();
                    return Values.binaryArith(left.value(vars, b), right.value(vars, b), op, b);
                });
            }
            return node;
        }

        private ParsedNode parseUnary() {
            if (match(TokenType.MINUS)) {
                enter();
                try {
                    if (current.type == TokenType.NUMBER) {
                        Token num = current;
                        advance();
                        BigDecimal negated = ((BigDecimal) num.value).negate();
                        return ParsedNode.of((ignored, b) -> negated);
                    }
                    ValueNode operand = parseUnary().node();
                    return ParsedNode.arith((vars, b) -> {
                        b.step();
                        return Values.negate(operand.value(vars, b), b);
                    });
                } finally {
                    exit();
                }
            }
            if (match(TokenType.PLUS)) {
                enter();
                try {
                    return parseUnary();
                } finally {
                    exit();
                }
            }
            if (match(TokenType.NOT)) {
                enter();
                try {
                    ValueNode operand = parseUnary().node();
                    return ParsedNode.of((vars, b) -> {
                        b.step();
                        return !Values.bool(operand.value(vars, b));
                    });
                } finally {
                    exit();
                }
            }
            return parsePrimary();
        }

        private ParsedNode parsePrimary() {
            Token token = current;
            if (match(TokenType.LPAREN)) {
                enter();
                try {
                    ParsedNode inner = parseExpression();
                    expect(TokenType.RPAREN);
                    return ParsedNode.of(inner.node());
                } finally {
                    exit();
                }
            }
            if (match(TokenType.LBRACKET)) {
                enter();
                try {
                    List<ValueNode> values = new ArrayList<>();
                    if (!match(TokenType.RBRACKET)) {
                        do {
                            values.add(parseExpression().node());
                        } while (match(TokenType.COMMA));
                        expect(TokenType.RBRACKET);
                    }
                    return ParsedNode.of((vars, b) -> {
                        b.step();
                        List<Object> evaluated = new ArrayList<>(values.size());
                        for (ValueNode v : values) {
                            evaluated.add(v.value(vars, b));
                        }
                        return evaluated;
                    });
                } finally {
                    exit();
                }
            }
            if (match(TokenType.NUMBER) || match(TokenType.STRING)) {
                return ParsedNode.of((ignored, b) -> token.value);
            }
            if (match(TokenType.TRUE)) {
                return ParsedNode.of((ignored, b) -> Boolean.TRUE);
            }
            if (match(TokenType.FALSE)) {
                return ParsedNode.of((ignored, b) -> Boolean.FALSE);
            }
            if (match(TokenType.NULL)) {
                return ParsedNode.of((ignored, b) -> null);
            }
            if (!match(TokenType.IDENTIFIER)) {
                throw error("expected value");
            }

            String name = token.text;
            if (match(TokenType.LPAREN)) {
                enter();
                try {
                    List<ValueNode> arguments = new ArrayList<>();
                    if (!match(TokenType.RPAREN)) {
                        do {
                            arguments.add(parseExpression().node());
                        } while (match(TokenType.COMMA));
                        expect(TokenType.RPAREN);
                    }
                    return ParsedNode.of(function(name, arguments, token.position));
                } finally {
                    exit();
                }
            }
            List<String> path = new ArrayList<>(List.of(name));
            while (match(TokenType.DOT)) {
                Token segment = current;
                expect(TokenType.IDENTIFIER);
                path.add(segment.text);
            }
            references.add(name);
            paths.add(String.join(".", path));
            List<String> immutablePath = List.copyOf(path);
            ValueNode node = (vars, b) -> {
                b.step();
                return Values.path(vars, immutablePath, b);
            };
            return path.size() == 1 ? ParsedNode.ident(node, token) : ParsedNode.of(node);
        }

        private ValueNode function(String name, List<ValueNode> arguments, int position) {
            return switch (name.toLowerCase(Locale.ROOT)) {
                case "contains" -> arity(name, arguments, 2, position,
                        (vars, b) -> Values.contains(arguments.get(0).value(vars, b), arguments.get(1).value(vars, b)));
                case "startswith" -> arity(name, arguments, 2, position,
                        (vars, b) -> Values.string(arguments.get(0).value(vars, b))
                                .startsWith(Values.string(arguments.get(1).value(vars, b))));
                case "endswith" -> arity(name, arguments, 2, position,
                        (vars, b) -> Values.string(arguments.get(0).value(vars, b))
                                .endsWith(Values.string(arguments.get(1).value(vars, b))));
                case "isempty" -> arity(name, arguments, 1, position,
                        (vars, b) -> Values.empty(arguments.getFirst().value(vars, b)));
                case "size" -> arity(name, arguments, 1, position,
                        (vars, b) -> Values.size(arguments.getFirst().value(vars, b)));
                case "exists" -> arity(name, arguments, 1, position,
                        (vars, b) -> arguments.getFirst().value(vars, b) != null);
                case "abs" -> arity(name, arguments, 1, position,
                        (vars, b) -> Values.abs(arguments.getFirst().value(vars, b)));
                case "round" -> arity(name, arguments, 2, position,
                        (vars, b) -> Values.round(arguments.get(0).value(vars, b), arguments.get(1).value(vars, b)));
                case "min" -> {
                    if (arguments.isEmpty()) {
                        throw errorAt(position, "min expects at least 1 argument");
                    }
                    yield (vars, b) -> Values.minMax(arguments, vars, b, false);
                }
                case "max" -> {
                    if (arguments.isEmpty()) {
                        throw errorAt(position, "max expects at least 1 argument");
                    }
                    yield (vars, b) -> Values.minMax(arguments, vars, b, true);
                }
                case "sum" -> arity(name, arguments, 1, position,
                        (vars, b) -> Values.sum(arguments.getFirst().value(vars, b), b));
                case "count" -> arity(name, arguments, 1, position,
                        (vars, b) -> Values.count(arguments.getFirst().value(vars, b)));
                case "avg" -> arity(name, arguments, 1, position,
                        (vars, b) -> Values.avg(arguments.getFirst().value(vars, b), b));
                default -> throw errorAt(position, "function is not allow-listed: " + name);
            };
        }

        private ValueNode arity(String name, List<ValueNode> values, int expected, int position, ValueNode node) {
            if (values.size() != expected) {
                throw errorAt(position, name + " expects " + expected + " argument(s)");
            }
            return node;
        }

        private boolean match(TokenType type) {
            if (current.type != type) {
                return false;
            }
            advance();
            return true;
        }

        private void expect(TokenType type) {
            if (!match(type)) {
                throw error("expected " + type);
            }
        }

        private void advance() {
            if (++tokenCount > MAX_TOKENS) {
                throw error("expression exceeds " + MAX_TOKENS + " tokens");
            }
            current = lexer.next();
        }

        private DefinitionCompileException error(String message) {
            return errorAt(current == null ? 0 : current.position, message);
        }

        private DefinitionCompileException errorAt(int position, String message) {
            return new DefinitionCompileException("无法解析表达式 at offset " + position + ": " + message + " in " + source);
        }
    }

    /** 只处理白名单数据类型的值操作，绝不通过 getter 或反射读取业务对象。 */
    private static final class Values {
        private static final int MAX_COLLECTION_ELEMENTS = 1_000;
        private static final int AVG_SCALE = 6;

        private static boolean bool(Object value) {
            return value instanceof Boolean result && result;
        }

        private static Object path(Map<String, Object> variables, List<String> path, EvalBudget budget) {
            Object result = variables.get(path.getFirst());
            for (int i = 1; i < path.size() && result != null; i++) {
                String segment = path.get(i);
                if (result instanceof Map<?, ?> map) {
                    result = map.get(segment);
                } else if (result instanceof Collection<?> collection) {
                    // 列表路径投影：items.amount -> [item0.amount, item1.amount, ...]
                    if (collection.size() > MAX_COLLECTION_ELEMENTS) {
                        throw new IllegalStateException("collection exceeds max elements " + MAX_COLLECTION_ELEMENTS);
                    }
                    List<Object> projected = new ArrayList<>(collection.size());
                    for (Object item : collection) {
                        budget.step();
                        if (item instanceof Map<?, ?> itemMap) {
                            projected.add(itemMap.get(segment));
                        } else {
                            projected.add(null);
                        }
                    }
                    result = projected;
                } else {
                    return null;
                }
            }
            return result;
        }

        private static Object negate(Object value, EvalBudget budget) {
            if (value == null) {
                return null;
            }
            if (value instanceof Collection<?> col) {
                checkSize(col);
                List<Object> res = new ArrayList<>(col.size());
                for (Object item : col) {
                    budget.step();
                    res.add(item == null ? null : tryDecimal(item));
                    if (res.getLast() instanceof BigDecimal bd) {
                        res.set(res.size() - 1, bd.negate());
                    }
                }
                return res;
            }
            BigDecimal bd = tryDecimal(value);
            return bd == null ? null : bd.negate();
        }

        private static Object binaryArith(Object left, Object right, TokenType op, EvalBudget budget) {
            if (left == null || right == null) {
                return null;
            }
            boolean leftList = left instanceof Collection<?>;
            boolean rightList = right instanceof Collection<?>;
            if (leftList || rightList) {
                List<?> lList = leftList ? asBoundedList((Collection<?>) left) : null;
                List<?> rList = rightList ? asBoundedList((Collection<?>) right) : null;
                if (lList != null && rList != null) {
                    int size = Math.min(lList.size(), rList.size());
                    if (lList.size() != rList.size()) {
                        return null;
                    }
                    List<Object> out = new ArrayList<>(size);
                    for (int i = 0; i < size; i++) {
                        budget.step();
                        out.add(scalarArith(lList.get(i), rList.get(i), op));
                    }
                    return out;
                }
                if (lList != null) {
                    List<Object> out = new ArrayList<>(lList.size());
                    for (Object item : lList) {
                        budget.step();
                        out.add(scalarArith(item, right, op));
                    }
                    return out;
                }
                List<Object> out = new ArrayList<>(rList.size());
                for (Object item : rList) {
                    budget.step();
                    out.add(scalarArith(left, item, op));
                }
                return out;
            }
            return scalarArith(left, right, op);
        }

        private static BigDecimal scalarArith(Object left, Object right, TokenType op) {
            BigDecimal l = tryDecimal(left);
            BigDecimal r = tryDecimal(right);
            if (l == null || r == null) {
                return null;
            }
            return switch (op) {
                case PLUS -> l.add(r);
                case MINUS -> l.subtract(r);
                case STAR -> l.multiply(r);
                case SLASH -> {
                    if (r.compareTo(BigDecimal.ZERO) == 0) {
                        yield null;
                    }
                    int scale = Math.max(Math.max(l.scale(), r.scale()) + 4, 8);
                    yield l.divide(r, scale, RoundingMode.HALF_UP).stripTrailingZeros();
                }
                case PERCENT -> r.compareTo(BigDecimal.ZERO) == 0 ? null : l.remainder(r);
                default -> null;
            };
        }

        private static BigDecimal abs(Object value) {
            BigDecimal bd = tryDecimal(value);
            return bd == null ? null : bd.abs();
        }

        private static BigDecimal round(Object value, Object scaleObj) {
            BigDecimal bd = tryDecimal(value);
            BigDecimal sc = tryDecimal(scaleObj);
            if (bd == null || sc == null) {
                return null;
            }
            int scale = Math.max(-10, Math.min(16, sc.intValue()));
            return bd.setScale(scale, RoundingMode.HALF_UP);
        }

        private static BigDecimal sum(Object value, EvalBudget budget) {
            if (value == null) {
                return BigDecimal.ZERO;
            }
            if (!(value instanceof Collection<?> col)) {
                BigDecimal single = tryDecimal(value);
                return single == null ? BigDecimal.ZERO : single;
            }
            checkSize(col);
            BigDecimal total = BigDecimal.ZERO;
            for (Object item : col) {
                budget.step();
                BigDecimal bd = tryDecimal(item);
                if (bd != null) {
                    total = total.add(bd);
                }
            }
            return total;
        }

        private static int count(Object value) {
            if (value == null) {
                return 0;
            }
            if (value instanceof Collection<?> col) {
                checkSize(col);
                int c = 0;
                for (Object item : col) {
                    if (item != null) {
                        c++;
                    }
                }
                return c;
            }
            return 1;
        }

        private static BigDecimal avg(Object value, EvalBudget budget) {
            if (!(value instanceof Collection<?> col) || col.isEmpty()) {
                return null;
            }
            checkSize(col);
            BigDecimal total = BigDecimal.ZERO;
            int n = 0;
            for (Object item : col) {
                budget.step();
                BigDecimal bd = tryDecimal(item);
                if (bd != null) {
                    total = total.add(bd);
                    n++;
                }
            }
            if (n == 0) {
                return null;
            }
            return total.divide(BigDecimal.valueOf(n), AVG_SCALE, RoundingMode.HALF_UP).stripTrailingZeros();
        }

        private static BigDecimal minMax(List<ValueNode> arguments, Map<String, Object> vars,
                                         EvalBudget budget, boolean pickMax) {
            List<?> items;
            if (arguments.size() == 1) {
                Object evaluated = arguments.getFirst().value(vars, budget);
                if (evaluated instanceof Collection<?> col) {
                    items = asBoundedList(col);
                } else {
                    items = evaluated == null ? List.of() : List.of(evaluated);
                }
            } else {
                List<Object> collected = new ArrayList<>(arguments.size());
                for (ValueNode arg : arguments) {
                    collected.add(arg.value(vars, budget));
                }
                items = collected;
            }
            BigDecimal best = null;
            for (Object item : items) {
                budget.step();
                BigDecimal bd = tryDecimal(item);
                if (bd == null) {
                    continue;
                }
                if (best == null || (pickMax ? bd.compareTo(best) > 0 : bd.compareTo(best) < 0)) {
                    best = bd;
                }
            }
            return best;
        }

        private static void checkSize(Collection<?> col) {
            if (col.size() > MAX_COLLECTION_ELEMENTS) {
                throw new IllegalStateException("collection exceeds max elements " + MAX_COLLECTION_ELEMENTS);
            }
        }

        private static List<?> asBoundedList(Collection<?> col) {
            checkSize(col);
            return col instanceof List<?> list ? list : new ArrayList<>(col);
        }

        private static boolean equals(Object left, Object right) {
            if (left == null || right == null) {
                return left == right;
            }
            try {
                if (left instanceof Number || right instanceof Number) {
                    return decimal(left).compareTo(decimal(right)) == 0;
                }
            } catch (NumberFormatException ignored) {
                return false;
            }
            return Objects.equals(left, right);
        }

        private static boolean greater(Object left, Object right) {
            return relation(left, right, value -> value > 0);
        }

        private static boolean greaterOrEqual(Object left, Object right) {
            return relation(left, right, value -> value >= 0);
        }

        private static boolean less(Object left, Object right) {
            return relation(left, right, value -> value < 0);
        }

        private static boolean lessOrEqual(Object left, Object right) {
            return relation(left, right, value -> value <= 0);
        }

        private static boolean relation(Object left, Object right, java.util.function.IntPredicate predicate) {
            if (left == null || right == null) {
                return false;
            }
            try {
                return predicate.test(decimal(left).compareTo(decimal(right)));
            } catch (NumberFormatException ignored) {
                return false;
            }
        }

        private static BigDecimal tryDecimal(Object value) {
            if (value == null) {
                return null;
            }
            try {
                return decimal(value);
            } catch (NumberFormatException ignored) {
                return null;
            }
        }

        private static BigDecimal decimal(Object value) {
            if (value instanceof BigDecimal decimal) return decimal;
            if (value instanceof BigInteger integer) return new BigDecimal(integer);
            if (value instanceof Byte || value instanceof Short || value instanceof Integer || value instanceof Long) {
                return BigDecimal.valueOf(((Number) value).longValue());
            }
            if (value instanceof Float floating) return new BigDecimal(Float.toString(floating));
            if (value instanceof Double floating) return BigDecimal.valueOf(floating);
            return new BigDecimal(value.toString().trim());
        }

        private static boolean contains(Object container, Object expected) {
            if (container instanceof Collection<?> collection) {
                return collection.stream().anyMatch(item -> equals(item, expected));
            }
            if (container instanceof Map<?, ?> map) {
                return map.containsKey(expected);
            }
            return container != null && expected != null && string(container).contains(string(expected));
        }

        private static String string(Object value) {
            return value == null ? "" : String.valueOf(value);
        }

        private static boolean empty(Object value) {
            return value == null || value instanceof CharSequence text && text.isEmpty()
                    || value instanceof Collection<?> collection && collection.isEmpty()
                    || value instanceof Map<?, ?> map && map.isEmpty();
        }

        private static int size(Object value) {
            if (value instanceof CharSequence text) return text.length();
            if (value instanceof Collection<?> collection) return collection.size();
            if (value instanceof Map<?, ?> map) return map.size();
            return 0;
        }
    }

    private enum TokenType {
        IDENTIFIER, NUMBER, STRING, TRUE, FALSE, NULL, AND, OR, NOT, IN,
        PLUS, MINUS, STAR, SLASH, PERCENT,
        EQ, NE, GT, GE, LT, LE, LPAREN, RPAREN, LBRACKET, RBRACKET, COMMA, DOT, EOF;

        private boolean comparison() {
            return this == EQ || this == NE || this == GT || this == GE || this == LT || this == LE || this == IN;
        }
    }

    private record Token(TokenType type, String text, Object value, int position) {
    }

    /** 极小 lexer：算术符独立切词（支持 10-5 无空格减法），拒绝脚本语法。 */
    private static final class Lexer {
        private final String source;
        private int index;

        private Lexer(String source) {
            this.source = source;
        }

        private Token next() {
            whitespace();
            int start = index;
            if (index >= source.length()) {
                return new Token(TokenType.EOF, "", null, index);
            }
            char ch = source.charAt(index++);
            return switch (ch) {
                case '(' -> token(TokenType.LPAREN, start);
                case ')' -> token(TokenType.RPAREN, start);
                case '[' -> token(TokenType.LBRACKET, start);
                case ']' -> token(TokenType.RBRACKET, start);
                case ',' -> token(TokenType.COMMA, start);
                case '.' -> token(TokenType.DOT, start);
                case '+' -> token(TokenType.PLUS, start);
                case '-' -> token(TokenType.MINUS, start);
                case '*' -> token(TokenType.STAR, start);
                case '/' -> token(TokenType.SLASH, start);
                case '%' -> token(TokenType.PERCENT, start);
                case '=' -> operator('=', TokenType.EQ, TokenType.EQ, start);
                case '!' -> operator('=', TokenType.NE, TokenType.NOT, start);
                case '>' -> operator('=', TokenType.GE, TokenType.GT, start);
                case '<' -> operator('=', TokenType.LE, TokenType.LT, start);
                case '&' -> pair('&', TokenType.AND, start);
                case '|' -> pair('|', TokenType.OR, start);
                case '\'', '"' -> string(ch, start);
                default -> value(ch, start);
            };
        }

        private Token value(char ch, int start) {
            if (Character.isDigit(ch)) {
                return number(start);
            }
            if (Character.isLetter(ch) || ch == '_') {
                return identifier(start);
            }
            throw invalid(start, "unexpected character '" + ch + "'");
        }

        private Token number(int start) {
            while (index < source.length() && (Character.isDigit(source.charAt(index)) || source.charAt(index) == '.')) {
                index++;
            }
            String text = source.substring(start, index);
            try {
                return new Token(TokenType.NUMBER, text, new BigDecimal(text), start);
            } catch (NumberFormatException ignored) {
                throw invalid(start, "invalid number");
            }
        }

        private Token identifier(int start) {
            while (index < source.length() && (Character.isLetterOrDigit(source.charAt(index)) || source.charAt(index) == '_')) {
                index++;
            }
            String text = source.substring(start, index);
            return switch (text.toLowerCase(Locale.ROOT)) {
                case "true" -> new Token(TokenType.TRUE, text, true, start);
                case "false" -> new Token(TokenType.FALSE, text, false, start);
                case "null" -> new Token(TokenType.NULL, text, null, start);
                case "and" -> token(TokenType.AND, start);
                case "or" -> token(TokenType.OR, start);
                case "not" -> token(TokenType.NOT, start);
                case "in" -> token(TokenType.IN, start);
                default -> new Token(TokenType.IDENTIFIER, text, text, start);
            };
        }

        private Token string(char quote, int start) {
            StringBuilder result = new StringBuilder();
            while (index < source.length()) {
                char ch = source.charAt(index++);
                if (ch == quote) {
                    return new Token(TokenType.STRING, result.toString(), result.toString(), start);
                }
                if (ch == '\\' && index < source.length()) {
                    result.append(source.charAt(index++));
                } else {
                    result.append(ch);
                }
            }
            throw invalid(start, "unterminated string");
        }

        private Token operator(char expected, TokenType paired, TokenType single, int start) {
            if (index < source.length() && source.charAt(index) == expected) {
                index++;
                return token(paired, start);
            }
            return token(single, start);
        }

        private Token pair(char expected, TokenType type, int start) {
            if (index >= source.length() || source.charAt(index++) != expected) {
                throw invalid(start, "expected '" + expected + "'");
            }
            return token(type, start);
        }

        private Token token(TokenType type, int start) {
            return new Token(type, source.substring(start, index), null, start);
        }

        private void whitespace() {
            while (index < source.length() && Character.isWhitespace(source.charAt(index))) {
                index++;
            }
        }

        private DefinitionCompileException invalid(int position, String message) {
            return new DefinitionCompileException("无法解析表达式 at offset " + position + ": " + message + " in " + source);
        }
    }
}
