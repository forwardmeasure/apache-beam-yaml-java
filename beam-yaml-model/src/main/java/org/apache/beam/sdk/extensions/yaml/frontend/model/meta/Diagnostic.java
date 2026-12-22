package org.apache.beam.sdk.extensions.yaml.frontend.model.meta;

import java.util.Comparator;
import java.util.List;
import java.util.Objects;

/**
 * Structured, safe diagnostic produced during parsing, planning, binding, compilation, or testing.
 *
 * <p>Families: {@code YAML}, {@code GRAPH}, {@code TYPE}, {@code FEATURE}, {@code POLICY}, {@code
 * BIND}, {@code TEST}.
 */
public record Diagnostic(
    String code,
    DiagnosticSeverity severity,
    Origin origin,
    String message,
    String detail,
    List<Origin> related)
    implements java.io.Serializable {

  public static final Comparator<Diagnostic> CANONICAL_ORDER =
      Comparator.comparing((Diagnostic d) -> d.origin().sourceId().value())
          .thenComparingInt(d -> d.origin().span().startLine())
          .thenComparingInt(d -> d.origin().span().startColumn())
          .thenComparing(Diagnostic::code)
          .thenComparing(d -> d.origin().path());

  public Diagnostic {
    Objects.requireNonNull(code, "code");
    Objects.requireNonNull(severity, "severity");
    Objects.requireNonNull(origin, "origin");
    Objects.requireNonNull(message, "message");
    related = related == null ? List.of() : List.copyOf(related);
  }

  public static Diagnostic error(String code, Origin origin, String message) {
    return new Diagnostic(code, DiagnosticSeverity.ERROR, origin, message, null, List.of());
  }

  public static Diagnostic error(String code, Origin origin, String message, String detail) {
    return new Diagnostic(code, DiagnosticSeverity.ERROR, origin, message, detail, List.of());
  }

  public static Diagnostic error(
      String code, Origin origin, String message, String detail, List<Origin> related) {
    return new Diagnostic(code, DiagnosticSeverity.ERROR, origin, message, detail, related);
  }

  public static Diagnostic warning(String code, Origin origin, String message) {
    return new Diagnostic(code, DiagnosticSeverity.WARNING, origin, message, null, List.of());
  }

  public String family() {
    int idx = code.indexOf('_');
    return idx > 0 ? code.substring(0, idx) : code;
  }

  public boolean isError() {
    return severity == DiagnosticSeverity.ERROR;
  }

  public String format() {
    StringBuilder sb = new StringBuilder();
    sb.append(code)
        .append("  ")
        .append(origin.sourceId().value())
        .append("  ")
        .append(origin.span().format())
        .append("  ")
        .append(origin.path())
        .append('\n')
        .append(message);
    if (detail != null && !detail.isBlank()) {
      sb.append('\n').append(detail);
    }
    return sb.toString();
  }
}
