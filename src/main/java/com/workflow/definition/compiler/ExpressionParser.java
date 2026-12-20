/** 模块说明：安全 FEEL 子集表达式的编译入口。 */
package com.workflow.definition.compiler;

import com.workflow.definition.model.ExpressionIR;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * 编译安全的类 FEEL 条件表达式。
 *
 * <p>仅使用 JDK 标量、Map 和 Collection：没有脚本引擎、反射调用、赋值或循环。支持布尔逻辑、
 * 括号、嵌套变量路径、比较、in、列表及固定白名单函数。表达式仅在部署期解析，运行期直接执行 AST。</p>
 */
public final class ExpressionParser {
    private static final Logger log = LoggerFactory.getLogger(ExpressionParser.class);

    private ExpressionParser() {
    }

    /** 方法说明：编译 DSL；空表达式沿用旧版恒真语义。 */
    public static ExpressionIR compile(String expression) {
        if (expression == null || expression.isBlank()) {
            return variables -> true;
        }
        Parser parser = new Parser(expression);
        ValueNode root = parser.parseExpression();
        parser.expect(TokenType.EOF);
        Set<String> references = Set.copyOf(parser.references);
        log.debug("安全表达式编译成功 expr={} referencedRoots={}", expression, references);
        return new CompiledExpression(expression, references, root);
    }

    /** 方法说明：携带表达式元数据的不可变编译制品。 */
    private record CompiledExpression(String raw, Set<String> references, ValueNode root) implements ExpressionIR {
        @Override public boolean evaluate(Map<String, Object> variables) {
            return Values.bool(root.value(variables == null ? Map.of() : variables));
        }
        @Override public Set<String> referencedVariables() { return references; }
        @Override public String rawExpression() { return raw; }
    }

    @FunctionalInterface
    private interface ValueNode { Object value(Map<String, Object> variables); }

    /** 递归下降解析器，优先级从低到高为 or、and、not、comparison、primary。 */
    private static final class Parser {
        private static final int MAX_TOKENS = 1_024;
        private final String source;
        private final Lexer lexer;
        private final Set<String> references = new LinkedHashSet<>();
        private Token current;
        private int tokenCount;

        private Parser(String source) {
            this.source = source;
            this.lexer = new Lexer(source);
            advance();
        }

        private ValueNode parseExpression() { return parseOr(); }

        private ValueNode parseOr() {
            ValueNode node = parseAnd();
            while (match(TokenType.OR)) {
                ValueNode left = node;
                ValueNode right = parseAnd();
                node = vars -> Values.bool(left.value(vars)) || Values.bool(right.value(vars));
            }
            return node;
        }

        private ValueNode parseAnd() {
            ValueNode node = parseNot();
            while (match(TokenType.AND)) {
                ValueNode left = node;
                ValueNode right = parseNot();
                node = vars -> Values.bool(left.value(vars)) && Values.bool(right.value(vars));
            }
            return node;
        }

        private ValueNode parseNot() {
            if (!match(TokenType.NOT)) return parseComparison();
            ValueNode value = parseNot();
            return vars -> !Values.bool(value.value(vars));
        }

        private ValueNode parseComparison() {
            ValueNode left = parsePrimary();
            TokenType operator = current.type;
            if (!operator.comparison()) return left;
            advance();
            Token rightStart = current;
            ValueNode right = parsePrimary();
            // 保持历史 DSL 契约：关系比较右侧必须是数值字面量，防止把未加引号的 HIGH
            // 误当变量后延迟到运行期才静默返回 false。复杂表达式仍可用函数/布尔组合完成分支判断。
            if ((operator == TokenType.GT || operator == TokenType.GE || operator == TokenType.LT || operator == TokenType.LE)
                    && rightStart.type == TokenType.IDENTIFIER) {
                throw errorAt(rightStart.position, "numeric comparison requires numeric literal");
            }
            return switch (operator) {
                case EQ -> vars -> Values.equals(left.value(vars), right.value(vars));
                case NE -> vars -> !Values.equals(left.value(vars), right.value(vars));
                case GT -> vars -> Values.greater(left.value(vars), right.value(vars));
                case GE -> vars -> Values.greaterOrEqual(left.value(vars), right.value(vars));
                case LT -> vars -> Values.less(left.value(vars), right.value(vars));
                case LE -> vars -> Values.lessOrEqual(left.value(vars), right.value(vars));
                case IN -> vars -> Values.contains(right.value(vars), left.value(vars));
                default -> throw error("unsupported comparison");
            };
        }

        private ValueNode parsePrimary() {
            Token token = current;
            if (match(TokenType.LPAREN)) {
                ValueNode node = parseExpression();
                expect(TokenType.RPAREN);
                return node;
            }
            if (match(TokenType.LBRACKET)) {
                List<ValueNode> values = new ArrayList<>();
                if (!match(TokenType.RBRACKET)) {
                    do values.add(parseExpression()); while (match(TokenType.COMMA));
                    expect(TokenType.RBRACKET);
                }
                return vars -> values.stream().map(value -> value.value(vars)).toList();
            }
            if (match(TokenType.NUMBER) || match(TokenType.STRING)) return ignored -> token.value;
            if (match(TokenType.TRUE)) return ignored -> Boolean.TRUE;
            if (match(TokenType.FALSE)) return ignored -> Boolean.FALSE;
            if (match(TokenType.NULL)) return ignored -> null;
            if (!match(TokenType.IDENTIFIER)) throw error("expected value");

            String name = token.text;
            if (match(TokenType.LPAREN)) {
                List<ValueNode> arguments = new ArrayList<>();
                if (!match(TokenType.RPAREN)) {
                    do arguments.add(parseExpression()); while (match(TokenType.COMMA));
                    expect(TokenType.RPAREN);
                }
                return function(name, arguments, token.position);
            }
            List<String> path = new ArrayList<>(List.of(name));
            while (match(TokenType.DOT)) {
                Token segment = current;
                expect(TokenType.IDENTIFIER);
                path.add(segment.text);
            }
            references.add(name);
            return vars -> Values.path(vars, path);
        }

        private ValueNode function(String name, List<ValueNode> arguments, int position) {
            return switch (name.toLowerCase(Locale.ROOT)) {
                case "contains" -> arity(name, arguments, 2, position,
                        vars -> Values.contains(arguments.get(0).value(vars), arguments.get(1).value(vars)));
                case "startswith" -> arity(name, arguments, 2, position,
                        vars -> Values.string(arguments.get(0).value(vars)).startsWith(Values.string(arguments.get(1).value(vars))));
                case "endswith" -> arity(name, arguments, 2, position,
                        vars -> Values.string(arguments.get(0).value(vars)).endsWith(Values.string(arguments.get(1).value(vars))));
                case "isempty" -> arity(name, arguments, 1, position, vars -> Values.empty(arguments.getFirst().value(vars)));
                case "size" -> arity(name, arguments, 1, position, vars -> Values.size(arguments.getFirst().value(vars)));
                case "exists" -> arity(name, arguments, 1, position, vars -> arguments.getFirst().value(vars) != null);
                default -> throw errorAt(position, "function is not allow-listed: " + name);
            };
        }

        private ValueNode arity(String name, List<ValueNode> values, int expected, int position, ValueNode node) {
            if (values.size() != expected) throw errorAt(position, name + " expects " + expected + " argument(s)");
            return node;
        }

        private boolean match(TokenType type) {
            if (current.type != type) return false;
            advance();
            return true;
        }
        private void expect(TokenType type) { if (!match(type)) throw error("expected " + type); }
        private void advance() {
            if (++tokenCount > MAX_TOKENS) throw error("expression exceeds " + MAX_TOKENS + " tokens");
            current = lexer.next();
        }
        private DefinitionCompileException error(String message) { return errorAt(current == null ? 0 : current.position, message); }
        private DefinitionCompileException errorAt(int position, String message) {
            return new DefinitionCompileException("无法解析表达式 at offset " + position + ": " + message + " in " + source);
        }
    }

    /** 只处理白名单数据类型的值操作，绝不通过 getter 或反射读取业务对象。 */
    private static final class Values {
        private static boolean bool(Object value) { return value instanceof Boolean result && result; }
        private static Object path(Map<String, Object> variables, List<String> path) {
            Object result = variables.get(path.getFirst());
            for (int i = 1; i < path.size() && result != null; i++) {
                if (!(result instanceof Map<?, ?> map)) return null;
                result = map.get(path.get(i));
            }
            return result;
        }
        private static boolean equals(Object left, Object right) {
            if (left == null || right == null) return left == right;
            try {
                if (left instanceof Number || right instanceof Number) return decimal(left).compareTo(decimal(right)) == 0;
            } catch (NumberFormatException ignored) { return false; }
            return Objects.equals(left, right);
        }
        private static boolean greater(Object left, Object right) { return relation(left, right, value -> value > 0); }
        private static boolean greaterOrEqual(Object left, Object right) { return relation(left, right, value -> value >= 0); }
        private static boolean less(Object left, Object right) { return relation(left, right, value -> value < 0); }
        private static boolean lessOrEqual(Object left, Object right) { return relation(left, right, value -> value <= 0); }
        private static boolean relation(Object left, Object right, java.util.function.IntPredicate predicate) {
            if (left == null || right == null) return false;
            try { return predicate.test(decimal(left).compareTo(decimal(right))); }
            catch (NumberFormatException ignored) { return false; }
        }
        private static BigDecimal decimal(Object value) {
            if (value instanceof BigDecimal decimal) return decimal;
            if (value instanceof BigInteger integer) return new BigDecimal(integer);
            if (value instanceof Byte || value instanceof Short || value instanceof Integer || value instanceof Long) return BigDecimal.valueOf(((Number) value).longValue());
            if (value instanceof Float floating) return new BigDecimal(Float.toString(floating));
            if (value instanceof Double floating) return BigDecimal.valueOf(floating);
            return new BigDecimal(value.toString().trim());
        }
        private static boolean contains(Object container, Object expected) {
            if (container instanceof Collection<?> collection) return collection.stream().anyMatch(item -> equals(item, expected));
            if (container instanceof Map<?, ?> map) return map.containsKey(expected);
            return container != null && expected != null && string(container).contains(string(expected));
        }
        private static String string(Object value) { return value == null ? "" : String.valueOf(value); }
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
        EQ, NE, GT, GE, LT, LE, LPAREN, RPAREN, LBRACKET, RBRACKET, COMMA, DOT, EOF;
        private boolean comparison() { return this == EQ || this == NE || this == GT || this == GE || this == LT || this == LE || this == IN; }
    }
    private record Token(TokenType type, String text, Object value, int position) { }

    /** 极小 lexer：字符串仅允许转义下一个字符，拒绝脚本语法。 */
    private static final class Lexer {
        private final String source;
        private int index;
        private Lexer(String source) { this.source = source; }
        private Token next() {
            whitespace();
            int start = index;
            if (index >= source.length()) return new Token(TokenType.EOF, "", null, index);
            char ch = source.charAt(index++);
            return switch (ch) {
                case '(' -> token(TokenType.LPAREN, start); case ')' -> token(TokenType.RPAREN, start);
                case '[' -> token(TokenType.LBRACKET, start); case ']' -> token(TokenType.RBRACKET, start);
                case ',' -> token(TokenType.COMMA, start); case '.' -> token(TokenType.DOT, start);
                case '=' -> operator('=', TokenType.EQ, TokenType.EQ, start);
                case '!' -> operator('=', TokenType.NE, TokenType.NOT, start);
                case '>' -> operator('=', TokenType.GE, TokenType.GT, start);
                case '<' -> operator('=', TokenType.LE, TokenType.LT, start);
                case '&' -> pair('&', TokenType.AND, start); case '|' -> pair('|', TokenType.OR, start);
                case '\'', '"' -> string(ch, start);
                default -> value(ch, start);
            };
        }
        private Token value(char ch, int start) {
            if (Character.isDigit(ch) || ch == '-' && index < source.length() && Character.isDigit(source.charAt(index))) {
                return number(start);
            }
            if (Character.isLetter(ch) || ch == '_') {
                return identifier(start);
            }
            throw invalid(start, "unexpected character '" + ch + "'");
        }
        private Token number(int start) {
            while (index < source.length() && (Character.isDigit(source.charAt(index)) || source.charAt(index) == '.')) index++;
            String text = source.substring(start, index);
            try { return new Token(TokenType.NUMBER, text, new BigDecimal(text), start); }
            catch (NumberFormatException ignored) { throw invalid(start, "invalid number"); }
        }
        private Token identifier(int start) {
            while (index < source.length() && (Character.isLetterOrDigit(source.charAt(index)) || source.charAt(index) == '_')) index++;
            String text = source.substring(start, index);
            return switch (text.toLowerCase(Locale.ROOT)) {
                case "true" -> new Token(TokenType.TRUE, text, true, start); case "false" -> new Token(TokenType.FALSE, text, false, start);
                case "null" -> new Token(TokenType.NULL, text, null, start); case "and" -> token(TokenType.AND, start);
                case "or" -> token(TokenType.OR, start); case "not" -> token(TokenType.NOT, start); case "in" -> token(TokenType.IN, start);
                default -> new Token(TokenType.IDENTIFIER, text, text, start);
            };
        }
        private Token string(char quote, int start) {
            StringBuilder result = new StringBuilder();
            while (index < source.length()) {
                char ch = source.charAt(index++);
                if (ch == quote) return new Token(TokenType.STRING, result.toString(), result.toString(), start);
                if (ch == '\\' && index < source.length()) result.append(source.charAt(index++)); else result.append(ch);
            }
            throw invalid(start, "unterminated string");
        }
        private Token operator(char expected, TokenType paired, TokenType single, int start) {
            if (index < source.length() && source.charAt(index) == expected) { index++; return token(paired, start); }
            return token(single, start);
        }
        private Token pair(char expected, TokenType type, int start) {
            if (index >= source.length() || source.charAt(index++) != expected) throw invalid(start, "expected '" + expected + "'");
            return token(type, start);
        }
        private Token token(TokenType type, int start) { return new Token(type, source.substring(start, index), null, start); }
        private void whitespace() { while (index < source.length() && Character.isWhitespace(source.charAt(index))) index++; }
        private DefinitionCompileException invalid(int position, String message) { return new DefinitionCompileException("无法解析表达式 at offset " + position + ": " + message + " in " + source); }
    }
}
