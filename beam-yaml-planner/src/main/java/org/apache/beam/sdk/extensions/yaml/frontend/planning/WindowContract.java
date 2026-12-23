package org.apache.beam.sdk.extensions.yaml.frontend.planning;

import java.util.Objects;

/** Resolved windowing contract attached to a collection. */
public record WindowContract(
    String type, String size, String every, String gap, String allowedLateness)
    implements java.io.Serializable {

  public static final WindowContract GLOBAL = new WindowContract("global", null, null, null, "0s");

  public WindowContract {
    Objects.requireNonNull(type, "type");
  }
}
