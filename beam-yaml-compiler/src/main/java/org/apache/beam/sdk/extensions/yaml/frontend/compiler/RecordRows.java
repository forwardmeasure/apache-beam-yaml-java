package org.apache.beam.sdk.extensions.yaml.frontend.compiler;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.RecordContracts;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.values.Row;

/**
 * Rows of a Java model: the Beam schema of its row contract ({@link RecordContracts}), and its
 * values as rows of that schema and back.
 *
 * <p>So a step's output is declared once, by its model, never as field names typed again.
 */
public final class RecordRows {

  private static final ObjectMapper JSON =
      JsonMapper.builder().disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES).build();
  private static final Map<Class<?>, Schema> SCHEMAS = new ConcurrentHashMap<>();

  private RecordRows() {}

  /**
   * The Beam schema of {@code type}.
   *
   * @throws IllegalArgumentException when a member has a type with no Beam field type
   */
  public static Schema schema(Class<?> type) {
    return SCHEMAS.computeIfAbsent(type, t -> SchemaConverter.toBeamSchema(RecordContracts.of(t)));
  }

  /** {@code model} as a row of its type's schema. */
  public static Row row(Object model) {
    Schema schema = schema(model.getClass());
    JsonNode tree = JSON.valueToTree(model);
    return SchemaConverter.jsonToRow(tree, SchemaConverter.fromBeamSchema(schema), schema);
  }

  /**
   * The {@code type} a row holds: the row's fields read as the model's members; a field the model
   * does not have is ignored.
   *
   * @throws IllegalArgumentException when the row is not one of {@code type}
   */
  public static <T> T read(Row row, Class<T> type) {
    try {
      return JSON.treeToValue(RowsAsJson.toJson(row), type);
    } catch (JsonProcessingException notOfType) {
      throw new IllegalArgumentException(
          "Not a " + type.getSimpleName() + ": " + notOfType.getOriginalMessage(), notOfType);
    }
  }
}
