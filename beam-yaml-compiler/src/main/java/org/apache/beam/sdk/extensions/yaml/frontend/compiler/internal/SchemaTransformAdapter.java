package org.apache.beam.sdk.extensions.yaml.frontend.compiler.internal;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.transforms.SchemaTransform;
import org.apache.beam.sdk.schemas.transforms.SchemaTransformProvider;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionRowTuple;
import org.apache.beam.sdk.values.Row;

/**
 * Isolates Apache Beam's {@code @Internal} {@link SchemaTransformProvider} and {@link
 * SchemaTransform} APIs inside {@code compiler.internal}.
 *
 * <p>Neither Beam type is exposed in any public frontend signature.
 */
public final class SchemaTransformAdapter {

  private final SchemaTransformProvider provider;
  private final String expectedIdentifier;

  public SchemaTransformAdapter(SchemaTransformProvider provider, String expectedIdentifier) {
    this.provider = Objects.requireNonNull(provider, "provider");
    this.expectedIdentifier = Objects.requireNonNull(expectedIdentifier, "expectedIdentifier");
    if (!expectedIdentifier.equals(provider.identifier())) {
      throw new IllegalArgumentException(
          "Provider identifier mismatch: expected \""
              + expectedIdentifier
              + "\" but got \""
              + provider.identifier()
              + "\"");
    }
  }

  public String identifier() {
    return expectedIdentifier;
  }

  public Schema configurationSchema() {
    return provider.configurationSchema();
  }

  public Map<String, PCollection<Row>> apply(
      Pipeline pipeline,
      String stableLabel,
      Row configurationRow,
      Map<String, PCollection<Row>> inputs) {
    Objects.requireNonNull(pipeline, "pipeline");
    Objects.requireNonNull(stableLabel, "stableLabel");
    Objects.requireNonNull(configurationRow, "configurationRow");

    if (!provider.configurationSchema().equals(configurationRow.getSchema())) {
      throw new IllegalArgumentException(
          "Configuration schema mismatch for provider \"" + expectedIdentifier + "\"");
    }

    SchemaTransform transform = provider.from(configurationRow);
    PCollectionRowTuple inputTuple = PCollectionRowTuple.empty(pipeline);
    for (Map.Entry<String, PCollection<Row>> entry : inputs.entrySet()) {
      inputTuple = inputTuple.and(entry.getKey(), entry.getValue());
    }
    PCollectionRowTuple outputs = inputTuple.apply(stableLabel, transform);
    Map<String, PCollection<Row>> result = new LinkedHashMap<>();
    for (Map.Entry<String, PCollection<Row>> entry : outputs.getAll().entrySet()) {
      result.put(entry.getKey(), entry.getValue());
    }
    return result;
  }
}
