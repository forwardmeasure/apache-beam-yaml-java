package org.apache.beam.sdk.extensions.yaml.frontend.planning;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Pure-Java, safe, non-Turing-complete expression parser and evaluator for supported declarative
 * Beam YAML expressions (field references, literals, comparisons, boolean logic, and simple
 * arithmetic).
 *
 * <p>Deliberately avoids scripting engines, dynamic bytecode compilation, reflection, or {@code
 * Runtime.exec}. Any unsupported syntax is rejected at planning time with a precise message.
 */
public final class SimpleExpression {

  private SimpleExpression() {}

  public sealed interface Expr extends java.io.Serializable {
    Set<String> referencedFields();
  }

  public record FieldRef(String name) implements Expr {
    @Override
    public Set<String> referencedFields() {
      return Set.of(name);
    }
  }

  public record StringLit(String value) implements Expr {
    @Override
    public Set<String> referencedFields() {
      return Set.of();
    }
  }

  public record LongLit(long value) implements Expr {
    @Override
    public Set<String> referencedFields() {
      return Set.of();
    }
  }

  public record BoolLit(boolean value) implements Expr {
    @Override
    public Set<String> referencedFields() {
      return Set.of();
    }
  }

  public record NullLit() implements Expr {
    @Override
    public Set<String> referencedFields() {
      return Set.of();
    }
  }

  public record IsNull(Expr operand, boolean negated) implements Expr {
    @Override
    public Set<String> referencedFields() {
      return operand.referencedFields();
    }
  }

  public record UnaryNot(Expr operand) implements Expr {
    @Override
    public Set<String> referencedFields() {
      return operand.referencedFields();
    }
  }

  public record BinaryOp(String op, Expr left, Expr right) implements Expr {
    @Override
    public Set<String> referencedFields() {
      var set = new java.util.LinkedHashSet<>(left.referencedFields());
      set.addAll(right.referencedFields());
      return Set.copyOf(set);
    }
  }

  /** Parses a plain field reference identifier (supporting dots for nested paths later). */
  public static boolean isPlainFieldRef(String raw) {
    if (raw == null || raw.isBlank()) {
      return false;
    }
    for (int i = 0; i < raw.length(); i++) {
      char c = raw.charAt(i);
      boolean ok =
          (c >= 'a' && c <= 'z')
              || (c >= 'A' && c <= 'Z')
              || (c >= '0' && c <= '9')
              || c == '_'
              || c == '.';
      if (!ok) {
        return false;
      }
      if (i == 0 && (c >= '0' && c <= '9' || c == '.')) {
        return false;
      }
    }
    String lower = raw.toLowerCase(Locale.ROOT);
    return !lower.equals("true") && !lower.equals("false") && !lower.equals("null");
  }

  public static Expr parse(String source) {
    Objects.requireNonNull(source, "source");
    Parser p = new Parser(source);
    Expr expr = p.parseOr();
    p.skipWs();
    if (!p.isEnd()) {
      throw new IllegalArgumentException(
          "Unexpected token at position " + p.pos + " in expression: " + source);
    }
    return expr;
  }

  public static Object evaluate(Expr expr, Map<String, Object> row) {
    if (expr instanceof FieldRef f) {
      return row.get(f.name());
    }
    if (expr instanceof StringLit s) {
      return s.value();
    }
    if (expr instanceof LongLit l) {
      return l.value();
    }
    if (expr instanceof BoolLit b) {
      return b.value();
    }
    if (expr instanceof NullLit) {
      return null;
    }
    if (expr instanceof IsNull n) {
      Object v = evaluate(n.operand(), row);
      return n.negated() ? v != null : v == null;
    }
    if (expr instanceof UnaryNot u) {
      Object v = evaluate(u.operand(), row);
      if (!(v instanceof Boolean b)) {
        return false;
      }
      return !b;
    }
    if (expr instanceof BinaryOp b) {
      if (b.op().equals("&&")) {
        return asBool(evaluate(b.left(), row)) && asBool(evaluate(b.right(), row));
      }
      if (b.op().equals("||")) {
        return asBool(evaluate(b.left(), row)) || asBool(evaluate(b.right(), row));
      }
      Object lv = evaluate(b.left(), row);
      Object rv = evaluate(b.right(), row);
      return switch (b.op()) {
        case "==" -> Objects.equals(lv, rv);
        case "!=" -> !Objects.equals(lv, rv);
        case "<" -> compare(lv, rv) < 0;
        case "<=" -> compare(lv, rv) <= 0;
        case ">" -> compare(lv, rv) > 0;
        case ">=" -> compare(lv, rv) >= 0;
        case "+" -> asLong(lv) + asLong(rv);
        case "-" -> asLong(lv) - asLong(rv);
        case "*" -> asLong(lv) * asLong(rv);
        default -> throw new IllegalArgumentException("Unsupported operator: " + b.op());
      };
    }
    throw new IllegalStateException("Unexpected expr: " + expr);
  }

  private static boolean asBool(Object v) {
    return Boolean.TRUE.equals(v);
  }

  private static long asLong(Object v) {
    if (v instanceof Number n) {
      return n.longValue();
    }
    throw new IllegalArgumentException("Expected numeric operand, got: " + v);
  }

  @SuppressWarnings("unchecked")
  private static int compare(Object l, Object r) {
    if (l == null || r == null) {
      throw new IllegalArgumentException("Cannot order null values");
    }
    if (l instanceof Number ln && r instanceof Number rn) {
      return Long.compare(ln.longValue(), rn.longValue());
    }
    if (l instanceof Comparable lc && l.getClass().equals(r.getClass())) {
      return lc.compareTo(r);
    }
    throw new IllegalArgumentException("Incompatible operands for comparison: " + l + " and " + r);
  }

  private static final class Parser {
    private final String s;
    private int pos;

    Parser(String s) {
      this.s = s;
    }

    boolean isEnd() {
      return pos >= s.length();
    }

    void skipWs() {
      while (pos < s.length() && Character.isWhitespace(s.charAt(pos))) {
        pos++;
      }
    }

    boolean match(String tok) {
      skipWs();
      if (s.startsWith(tok, pos)) {
        pos += tok.length();
        return true;
      }
      return false;
    }

    boolean matchKeyword(String kw) {
      skipWs();
      int end = pos + kw.length();
      if (end <= s.length() && s.regionMatches(true, pos, kw, 0, kw.length())) {
        if (end == s.length() || !isIdentPart(s.charAt(end))) {
          pos = end;
          return true;
        }
      }
      return false;
    }

    private static boolean isIdentStart(char c) {
      return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_';
    }

    private static boolean isIdentPart(char c) {
      return isIdentStart(c) || (c >= '0' && c <= '9') || c == '.';
    }

    Expr parseOr() {
      Expr left = parseAnd();
      while (match("||") || matchKeyword("or")) {
        left = new BinaryOp("||", left, parseAnd());
      }
      return left;
    }

    Expr parseAnd() {
      Expr left = parseEquality();
      while (match("&&") || matchKeyword("and")) {
        left = new BinaryOp("&&", left, parseEquality());
      }
      return left;
    }

    Expr parseEquality() {
      Expr left = parseComparison();
      while (true) {
        if (match("==") || match("=")) {
          left = new BinaryOp("==", left, parseComparison());
        } else if (match("!=") || match("<>")) {
          left = new BinaryOp("!=", left, parseComparison());
        } else if (matchKeyword("is")) {
          boolean negated = matchKeyword("not");
          if (!matchKeyword("null")) {
            throw new IllegalArgumentException("Expected NULL after IS at position " + pos);
          }
          left = new IsNull(left, negated);
        } else {
          break;
        }
      }
      return left;
    }

    Expr parseComparison() {
      Expr left = parseAdditive();
      while (true) {
        if (match("<=")) {
          left = new BinaryOp("<=", left, parseAdditive());
        } else if (match(">=")) {
          left = new BinaryOp(">=", left, parseAdditive());
        } else if (match("<")) {
          left = new BinaryOp("<", left, parseAdditive());
        } else if (match(">")) {
          left = new BinaryOp(">", left, parseAdditive());
        } else {
          break;
        }
      }
      return left;
    }

    Expr parseAdditive() {
      Expr left = parseMultiplicative();
      while (true) {
        if (match("+")) {
          left = new BinaryOp("+", left, parseMultiplicative());
        } else if (match("-")) {
          left = new BinaryOp("-", left, parseMultiplicative());
        } else {
          break;
        }
      }
      return left;
    }

    Expr parseMultiplicative() {
      Expr left = parseUnary();
      while (match("*")) {
        left = new BinaryOp("*", left, parseUnary());
      }
      return left;
    }

    Expr parseUnary() {
      if (match("!") || matchKeyword("not")) {
        return new UnaryNot(parseUnary());
      }
      return parsePrimary();
    }

    Expr parsePrimary() {
      skipWs();
      if (isEnd()) {
        throw new IllegalArgumentException("Unexpected end of expression: " + s);
      }
      char c = s.charAt(pos);
      if (c == '(') {
        pos++;
        Expr inner = parseOr();
        if (!match(")")) {
          throw new IllegalArgumentException("Unclosed '(' in expression: " + s);
        }
        return inner;
      }
      if (c == '"' || c == '\'') {
        return new StringLit(parseString(c));
      }
      if ((c >= '0' && c <= '9')
          || (c == '-' && pos + 1 < s.length() && Character.isDigit(s.charAt(pos + 1)))) {
        int start = pos;
        if (c == '-') {
          pos++;
        }
        while (pos < s.length() && Character.isDigit(s.charAt(pos))) {
          pos++;
        }
        return new LongLit(Long.parseLong(s.substring(start, pos)));
      }
      if (isIdentStart(c)) {
        int start = pos;
        pos++;
        while (pos < s.length() && isIdentPart(s.charAt(pos))) {
          pos++;
        }
        String ident = s.substring(start, pos);
        if (ident.equalsIgnoreCase("true")) {
          return new BoolLit(true);
        }
        if (ident.equalsIgnoreCase("false")) {
          return new BoolLit(false);
        }
        if (ident.equalsIgnoreCase("null")) {
          return new NullLit();
        }
        return new FieldRef(ident);
      }
      throw new IllegalArgumentException(
          "Unsupported character '" + c + "' at position " + pos + " in: " + s);
    }

    private String parseString(char quote) {
      pos++; // skip opening quote
      StringBuilder sb = new StringBuilder();
      while (pos < s.length()) {
        char ch = s.charAt(pos++);
        if (ch == '\\' && pos < s.length()) {
          sb.append(s.charAt(pos++));
        } else if (ch == quote) {
          return sb.toString();
        } else {
          sb.append(ch);
        }
      }
      throw new IllegalArgumentException("Unterminated string literal in expression: " + s);
    }
  }

  public static List<String> validateReferencedFields(Expr expr, RowContract inputSchema) {
    List<String> missing = new ArrayList<>();
    for (String field : expr.referencedFields()) {
      if (inputSchema.field(field).isEmpty()) {
        missing.add(field);
      }
    }
    return missing;
  }
}
