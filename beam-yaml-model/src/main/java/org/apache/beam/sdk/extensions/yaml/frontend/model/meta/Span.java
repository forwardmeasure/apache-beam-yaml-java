package org.apache.beam.sdk.extensions.yaml.frontend.model.meta;

/**
 * One-based start, exclusive end span within a source document.
 *
 * @param startLine 1-based inclusive start line
 * @param startColumn 1-based inclusive start column
 * @param endLine 1-based line of exclusive end position
 * @param endColumn 1-based exclusive end column
 */
public record Span(int startLine, int startColumn, int endLine, int endColumn)
    implements java.io.Serializable {

  public static final Span UNKNOWN = new Span(0, 0, 0, 0);

  public boolean isKnown() {
    return startLine > 0 && startColumn > 0;
  }

  public String format() {
    return isKnown() ? startLine + ":" + startColumn : "?:?";
  }
}
