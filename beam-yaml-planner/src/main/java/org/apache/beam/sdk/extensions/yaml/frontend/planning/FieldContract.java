package org.apache.beam.sdk.extensions.yaml.frontend.planning;

import java.util.Objects;

/** Ordered field specification within a {@link RowContract}. */
public record FieldContract(String name, FieldType type, boolean nullable, FieldType elementType)
    implements java.io.Serializable {

  public FieldContract {
    Objects.requireNonNull(name, "name");
    Objects.requireNonNull(type, "type");
  }

  public static FieldContract of(String name, FieldType type, boolean nullable) {
    return new FieldContract(name, type, nullable, null);
  }

  public static FieldContract array(String name, FieldType elementType, boolean nullable) {
    return new FieldContract(name, FieldType.ARRAY, nullable, Objects.requireNonNull(elementType));
  }
}
