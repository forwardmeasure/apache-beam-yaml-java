package org.apache.beam.sdk.extensions.yaml.frontend.planning;

import java.util.Objects;

/** Resolved contract describing one planned output collection. */
public record CollectionContract(RowContract schema, Boundedness boundedness, WindowContract window)
    implements java.io.Serializable {
  public CollectionContract {
    Objects.requireNonNull(schema, "schema");
    Objects.requireNonNull(boundedness, "boundedness");
    Objects.requireNonNull(window, "window");
  }
}
