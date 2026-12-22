package org.apache.beam.sdk.extensions.yaml.frontend.model.meta;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * Side-table mapping logical JSON-Pointer-like paths to their source {@link Span} and explicit key
 * presence information (distinguishing absent keys from explicit {@code null}).
 */
public final class SourceMap implements java.io.Serializable {
  private final SourceId sourceId;
  private final Map<String, Span> spans;
  private final Set<String> presentPaths;
  private final Set<String> explicitNullPaths;
  private final Set<String> quotedScalarPaths;

  public SourceMap(
      SourceId sourceId,
      Map<String, Span> spans,
      Set<String> presentPaths,
      Set<String> explicitNullPaths,
      Set<String> quotedScalarPaths) {
    this.sourceId = Objects.requireNonNull(sourceId, "sourceId");
    this.spans = Collections.unmodifiableMap(new LinkedHashMap<>(spans));
    this.presentPaths = Collections.unmodifiableSet(new LinkedHashSet<>(presentPaths));
    this.explicitNullPaths = Collections.unmodifiableSet(new LinkedHashSet<>(explicitNullPaths));
    this.quotedScalarPaths = Collections.unmodifiableSet(new LinkedHashSet<>(quotedScalarPaths));
  }

  public static SourceMap empty(SourceId sourceId) {
    return new SourceMap(sourceId, Map.of(), Set.of(), Set.of(), Set.of());
  }

  public SourceId sourceId() {
    return sourceId;
  }

  public Origin originOf(String path) {
    return new Origin(sourceId, spans.getOrDefault(path, Span.UNKNOWN), path);
  }

  public Optional<Span> spanOf(String path) {
    Span span = spans.get(path);
    return span == null || !span.isKnown() ? Optional.empty() : Optional.of(span);
  }

  public boolean isPresent(String path) {
    return presentPaths.contains(path);
  }

  public boolean isExplicitNull(String path) {
    return explicitNullPaths.contains(path);
  }

  public boolean isQuotedScalar(String path) {
    return quotedScalarPaths.contains(path);
  }

  public Map<String, Span> spans() {
    return spans;
  }
}
