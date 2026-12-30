package org.apache.beam.sdk.extensions.yaml.frontend.compiler;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.math.BigDecimal;
import java.util.Base64;
import java.util.Map;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.values.Row;

/**
 * Writes a Beam {@link Row} as JSON without losing anything: nested rows, arrays and maps keep
 * their shape, decimals keep their exact digits, nulls stay null, instants are ISO-8601 text, bytes
 * are Base64, and a floating-point value JSON cannot hold (NaN or an infinity) is written as its
 * Java text.
 */
public final class RowsAsJson {

  private static final ObjectMapper JSON = new ObjectMapper();
  private static final JsonNodeFactory NODES = JsonNodeFactory.withExactBigDecimals(true);

  private RowsAsJson() {}

  /** The row as a JSON object. */
  public static ObjectNode toJson(Row row) {
    ObjectNode out = NODES.objectNode();
    Schema schema = row.getSchema();
    for (int i = 0; i < schema.getFieldCount(); i++) {
      Schema.Field field = schema.getField(i);
      out.set(field.getName(), value(row.getValue(i), field.getType()));
    }
    return out;
  }

  /** The row as JSON text. */
  public static String toJsonText(Row row) {
    try {
      return JSON.writeValueAsString(toJson(row));
    } catch (com.fasterxml.jackson.core.JsonProcessingException ex) {
      throw new IllegalStateException("A row could not be written as JSON", ex);
    }
  }

  /** One value of type {@code type} as JSON. */
  public static JsonNode value(Object value, Schema.FieldType type) {
    if (value == null) {
      return NODES.nullNode();
    }
    return switch (type.getTypeName()) {
      case STRING -> NODES.textNode((String) value);
      case BOOLEAN -> NODES.booleanNode((Boolean) value);
      case BYTE -> NODES.numberNode((Byte) value);
      case INT16 -> NODES.numberNode((Short) value);
      case INT32 -> NODES.numberNode((Integer) value);
      case INT64 -> NODES.numberNode((Long) value);
      case FLOAT -> {
        float f = (Float) value;
        yield Float.isFinite(f)
            ? NODES.numberNode(new BigDecimal(Float.toString(f)))
            : NODES.textNode(Float.toString(f));
      }
      case DOUBLE -> {
        double d = (Double) value;
        yield Double.isFinite(d)
            ? NODES.numberNode(new BigDecimal(Double.toString(d)))
            : NODES.textNode(Double.toString(d));
      }
      case DECIMAL -> NODES.numberNode((BigDecimal) value);
      case DATETIME -> NODES.textNode(value.toString());
      case BYTES -> NODES.textNode(Base64.getEncoder().encodeToString((byte[]) value));
      case ARRAY, ITERABLE -> {
        ArrayNode array = NODES.arrayNode();
        for (Object item : (Iterable<?>) value) {
          array.add(value(item, type.getCollectionElementType()));
        }
        yield array;
      }
      case MAP -> {
        ObjectNode object = NODES.objectNode();
        for (Map.Entry<?, ?> e : ((Map<?, ?>) value).entrySet()) {
          object.set(String.valueOf(e.getKey()), value(e.getValue(), type.getMapValueType()));
        }
        yield object;
      }
      case ROW -> toJson((Row) value);
      case LOGICAL_TYPE -> NODES.textNode(value.toString());
    };
  }
}
