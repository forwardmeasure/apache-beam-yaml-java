package org.apache.beam.sdk.extensions.yaml.frontend.sql;

import org.apache.beam.sdk.extensions.sql.impl.parser.impl.BeamSqlParserImpl;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.avatica.util.Casing;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.config.Lex;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.SqlDialect;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.SqlNode;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.parser.SqlParseException;
import org.apache.beam.vendor.calcite.v1_40_0.org.apache.calcite.sql.parser.SqlParser;

/**
 * Beam SQL's text as Calcite trees, read and written under the lexical rules Beam's {@code
 * SqlTransform} reads a query with: Calcite's Java rules (identifiers quoted with backticks, case
 * kept, case-sensitive) and Beam's own grammar.
 *
 * <p>A step that writes a query builds it as a tree of {@link SqlNode}s, every identifier one node,
 * and turns it into text only here, where {@code SqlTransform} needs text. Calcite quotes each
 * identifier and literal, so no name or value can change the query's shape.
 */
public final class BeamSqlText {

  /** How Beam reads a query: Beam's JdbcFactory connects with Lex.JAVA and Beam's parser. */
  private static final SqlParser.Config PARSER =
      SqlParser.config().withLex(Lex.JAVA).withParserFactory(BeamSqlParserImpl.FACTORY);

  /** The text Beam reads back as the same tree. */
  private static final SqlDialect DIALECT =
      new SqlDialect(
          SqlDialect.EMPTY_CONTEXT
              .withDatabaseProduct(SqlDialect.DatabaseProduct.CALCITE)
              .withIdentifierQuoteString(Lex.JAVA.quoting.string)
              .withIdentifierEscapedQuoteString(Lex.JAVA.quoting.string + Lex.JAVA.quoting.string)
              .withUnquotedCasing(Casing.UNCHANGED)
              .withQuotedCasing(Casing.UNCHANGED)
              .withCaseSensitive(true));

  private BeamSqlText() {}

  /** An expression as Beam reads it, such as a mapping's {@code where} or a value's {@code sql}. */
  public static SqlNode expression(String text) {
    try {
      return SqlParser.create(text, PARSER).parseExpression();
    } catch (SqlParseException e) {
      throw new IllegalArgumentException(
          "Not a Beam SQL expression: " + e.getMessage() + " in: " + text, e);
    }
  }

  /** A query as Beam reads it. */
  public static SqlNode query(String text) {
    try {
      return SqlParser.create(text, PARSER).parseQuery();
    } catch (SqlParseException e) {
      throw new IllegalArgumentException(
          "Not a Beam SQL query: " + e.getMessage() + " in: " + text, e);
    }
  }

  /** The text of {@code node}, which Beam reads back as the same tree. */
  public static String text(SqlNode node) {
    return node.toSqlString(DIALECT).getSql();
  }
}
