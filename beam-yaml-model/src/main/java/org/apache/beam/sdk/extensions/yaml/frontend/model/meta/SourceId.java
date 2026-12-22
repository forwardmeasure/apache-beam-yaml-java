package org.apache.beam.sdk.extensions.yaml.frontend.model.meta;

import java.util.Objects;

/** Logical identifier for a YAML source or programmatic definition. */
public record SourceId(String value) implements java.io.Serializable {
  public SourceId {
    Objects.requireNonNull(value, "value");
    if (value.isBlank()) {
      throw new IllegalArgumentException("SourceId must not be blank");
    }
  }

  public static SourceId of(String value) {
    return new SourceId(value);
  }

  public static SourceId programmatic(String label) {
    return new SourceId("programmatic:" + Objects.requireNonNull(label, "label"));
  }

  @Override
  public String toString() {
    return value;
  }
}
