package org.apache.beam.sdk.extensions.yaml.frontend.model.meta;

import java.util.Objects;

/** Location of a parsed construct or diagnostic in its source document. */
public record Origin(SourceId sourceId, Span span, String path) implements java.io.Serializable {
  public Origin {
    Objects.requireNonNull(sourceId, "sourceId");
    Objects.requireNonNull(span, "span");
    Objects.requireNonNull(path, "path");
  }

  public static Origin unknown(SourceId sourceId, String path) {
    return new Origin(sourceId, Span.UNKNOWN, path);
  }
}
