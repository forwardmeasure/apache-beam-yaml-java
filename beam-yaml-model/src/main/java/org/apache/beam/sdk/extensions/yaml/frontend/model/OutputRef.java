package org.apache.beam.sdk.extensions.yaml.frontend.model;

import java.util.Objects;

/**
 * Resolved reference to a transform output port.
 *
 * <p>Follows Beam YAML's last-dot output tag rule (e.g. {@code Split.rejected} -> transform {@code
 * Split}, output {@code rejected}). A null {@code output} represents the implicit sole/main output.
 */
public record OutputRef(String transform, String output) implements java.io.Serializable {
  /** The name of a transform's main output port, among the ports a binding returns. */
  public static final String MAIN = "main";

  public OutputRef {
    Objects.requireNonNull(transform, "transform");
    if (transform.isBlank()) {
      throw new IllegalArgumentException("transform must not be blank");
    }
    if (output != null && output.isBlank()) {
      throw new IllegalArgumentException("output tag must not be blank when present");
    }
  }

  public static OutputRef main(String transform) {
    return new OutputRef(transform, null);
  }

  public static OutputRef of(String transform, String output) {
    return new OutputRef(transform, output);
  }

  /** Parses {@code Transform} or {@code Transform.output} using last-dot splitting. */
  public static OutputRef parse(String raw) {
    Objects.requireNonNull(raw, "raw");
    int dot = raw.lastIndexOf('.');
    if (dot <= 0 || dot == raw.length() - 1) {
      return main(raw);
    }
    return new OutputRef(raw.substring(0, dot), raw.substring(dot + 1));
  }

  public boolean isMain() {
    return output == null;
  }

  public String format() {
    return output == null ? transform : transform + "." + output;
  }

  @Override
  public String toString() {
    return format();
  }
}
