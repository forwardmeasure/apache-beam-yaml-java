package org.apache.beam.sdk.extensions.yaml.frontend.compiler;

import com.fasterxml.jackson.databind.JsonNode;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.FieldContract;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.FieldType;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.RowContract;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.values.Row;

/**
 * Single conversion table between planner {@link RowContract}, YAML/JSON scalar values, and Apache
 * Beam {@link Schema} / {@link Row}.
 */
public final class SchemaConverter {

  private SchemaConverter() {}

  public static Schema toBeamSchema(RowContract contract) {
    Schema.Builder builder = Schema.builder();
    for (FieldContract fc : contract.fields()) {
      Schema.FieldType beamType = toBeamFieldType(fc);
      builder.addField(fc.name(), fc.nullable() ? beamType.withNullable(true) : beamType);
    }
    return builder.build();
  }

  public static Schema.FieldType toBeamFieldType(FieldContract fc) {
    return switch (fc.type()) {
      case STRING -> Schema.FieldType.STRING;
      case BOOLEAN -> Schema.FieldType.BOOLEAN;
      case INT64 -> Schema.FieldType.INT64;
      case DECIMAL -> Schema.FieldType.DECIMAL;
      case TIMESTAMP -> Schema.FieldType.DATETIME;
      case BYTES -> Schema.FieldType.BYTES;
      case ARRAY -> Schema.FieldType.array(toBeamScalarType(fc.elementType()));
      case ROW -> throw new IllegalArgumentException("Nested ROW conversion requires sub-schema");
    };
  }

  private static Schema.FieldType toBeamScalarType(FieldType type) {
    return switch (type) {
      case STRING -> Schema.FieldType.STRING;
      case BOOLEAN -> Schema.FieldType.BOOLEAN;
      case INT64 -> Schema.FieldType.INT64;
      case DECIMAL -> Schema.FieldType.DECIMAL;
      case TIMESTAMP -> Schema.FieldType.DATETIME;
      case BYTES -> Schema.FieldType.BYTES;
      default -> throw new IllegalArgumentException("Unsupported array element type: " + type);
    };
  }

  public static Row jsonToRow(JsonNode node, RowContract contract, Schema beamSchema) {
    Row.Builder builder = Row.withSchema(beamSchema);
    for (FieldContract fc : contract.fields()) {
      JsonNode val = node.get(fc.name());
      if (val == null || val.isNull()) {
        if (!fc.nullable()) {
          throw new IllegalArgumentException(
              "Null value for non-nullable field \"" + fc.name() + "\"");
        }
        builder.addValue(null);
      } else {
        builder.addValue(convertJsonValue(val, fc));
      }
    }
    return builder.build();
  }

  public static Object convertJsonValue(JsonNode val, FieldContract fc) {
    return switch (fc.type()) {
      case STRING -> {
        if (!val.isTextual()) {
          throw new IllegalArgumentException("Expected string for field \"" + fc.name() + "\"");
        }
        yield val.asText();
      }
      case BOOLEAN -> {
        if (!val.isBoolean()) {
          throw new IllegalArgumentException("Expected boolean for field \"" + fc.name() + "\"");
        }
        yield val.booleanValue();
      }
      case INT64 -> {
        if (!val.isIntegralNumber()) {
          throw new IllegalArgumentException("Expected int64 for field \"" + fc.name() + "\"");
        }
        yield val.longValue();
      }
      case DECIMAL -> {
        if (!val.isNumber()) {
          throw new IllegalArgumentException("Expected decimal for field \"" + fc.name() + "\"");
        }
        yield val.decimalValue();
      }
      case TIMESTAMP ->
          org.joda.time.Instant.ofEpochMilli(Instant.parse(val.asText()).toEpochMilli());
      case BYTES -> val.asText().getBytes(java.nio.charset.StandardCharsets.UTF_8);
      case ARRAY -> {
        if (!val.isArray()) {
          throw new IllegalArgumentException("Expected array for field \"" + fc.name() + "\"");
        }
        List<Object> list = new ArrayList<>(val.size());
        FieldContract elem = FieldContract.of(fc.name() + "[]", fc.elementType(), false);
        for (JsonNode item : val) {
          list.add(convertJsonValue(item, elem));
        }
        yield list;
      }
      case ROW ->
          throw new IllegalArgumentException("Nested ROW not supported in scalar conversion");
    };
  }

  public static RowContract fromBeamSchema(Schema schema) {
    List<FieldContract> fields = new ArrayList<>(schema.getFieldCount());
    for (Schema.Field f : schema.getFields()) {
      boolean nullable = Boolean.TRUE.equals(f.getType().getNullable());
      fields.add(fromBeamField(f.getName(), f.getType(), nullable));
    }
    return new RowContract(fields);
  }

  private static FieldContract fromBeamField(String name, Schema.FieldType ft, boolean nullable) {
    return switch (ft.getTypeName()) {
      case STRING -> FieldContract.of(name, FieldType.STRING, nullable);
      case BOOLEAN -> FieldContract.of(name, FieldType.BOOLEAN, nullable);
      case INT64, INT32 -> FieldContract.of(name, FieldType.INT64, nullable);
      case DECIMAL -> FieldContract.of(name, FieldType.DECIMAL, nullable);
      case DATETIME -> FieldContract.of(name, FieldType.TIMESTAMP, nullable);
      case BYTES -> FieldContract.of(name, FieldType.BYTES, nullable);
      case ARRAY ->
          FieldContract.array(
              name,
              fromBeamField(name + "[]", ft.getCollectionElementType(), false).type(),
              nullable);
      default ->
          throw new IllegalArgumentException("Unsupported Beam schema type: " + ft.getTypeName());
    };
  }
}
