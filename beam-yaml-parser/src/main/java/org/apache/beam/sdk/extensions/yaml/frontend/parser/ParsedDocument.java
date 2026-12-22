package org.apache.beam.sdk.extensions.yaml.frontend.parser;

import java.util.Objects;
import org.apache.beam.sdk.extensions.yaml.frontend.model.Document;
import org.apache.beam.sdk.extensions.yaml.frontend.model.meta.SourceMap;

/** Pair of a typed generated {@link Document} and its separate {@link SourceMap}. */
public record ParsedDocument(Document document, SourceMap sourceMap)
    implements java.io.Serializable {
  public ParsedDocument {
    Objects.requireNonNull(document, "document");
    Objects.requireNonNull(sourceMap, "sourceMap");
  }
}
