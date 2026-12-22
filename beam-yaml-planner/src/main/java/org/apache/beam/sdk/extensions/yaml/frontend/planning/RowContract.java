package org.apache.beam.sdk.extensions.yaml.frontend.planning;

import java.util.List;
import java.util.Objects;
import java.util.Optional;

/** Ordered row schema representation in the planner (zero Beam dependency). */
public record RowContract(List<FieldContract> fields) implements java.io.Serializable {
  public RowContract {
    Objects.requireNonNull(fields, "fields");
    fields = List.copyOf(fields);
  }

  public static RowContract empty() {
    return new RowContract(List.of());
  }

  public List<String> fieldNames() {
    return fields.stream().map(FieldContract::name).toList();
  }

  public Optional<FieldContract> field(String name) {
    return fields.stream().filter(f -> f.name().equals(name)).findFirst();
  }
}
