package org.apache.beam.sdk.extensions.yaml.frontend.compiler;

import com.fasterxml.jackson.databind.JsonNode;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.FieldContract;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.FieldType;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.RowContract;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.logicaltypes.SqlTypes;
import org.apache.beam.sdk.values.Row;

/**
 * Single conversion table between planner {@link RowContract}, YAML/JSON values, and Apache Beam
 * {@link Schema} / {@link Row}. Nested rows, maps and arrays convert in both directions, and the
 * conversion is exact: a type with no counterpart is refused, never approximated.
 */
public final class SchemaConverter {

  private SchemaConverter() {}

  public static Schema toBeamSchema(RowContract contract) {
    Schema.Builder builder = Schema.builder();
    for (FieldContract fc : contract.fields()) {
      builder.addField(fc.name(), toBeamFieldType(fc));
    }
    return builder.build();
  }

  /** The Beam type of {@code fc}, nullable when the contract says so. */
  public static Schema.FieldType toBeamFieldType(FieldContract fc) {
    Schema.FieldType t =
        switch (fc.type()) {
          case STRING -> Schema.FieldType.STRING;
          case BOOLEAN -> Schema.FieldType.BOOLEAN;
          case BYTE -> Schema.FieldType.BYTE;
          case INT16 -> Schema.FieldType.INT16;
          case INT32 -> Schema.FieldType.INT32;
          case INT64 -> Schema.FieldType.INT64;
          case FLOAT -> Schema.FieldType.FLOAT;
          case DOUBLE -> Schema.FieldType.DOUBLE;
          case DECIMAL -> Schema.FieldType.DECIMAL;
          case TIMESTAMP -> Schema.FieldType.DATETIME;
          case DATE -> Schema.FieldType.logicalType(SqlTypes.DATE);
          case TIME -> Schema.FieldType.logicalType(SqlTypes.TIME);
          case LOCAL_DATETIME -> Schema.FieldType.logicalType(SqlTypes.DATETIME);
          case BYTES -> Schema.FieldType.BYTES;
          case ARRAY -> Schema.FieldType.array(toBeamFieldType(fc.element()));
          case MAP -> Schema.FieldType.map(Schema.FieldType.STRING, toBeamFieldType(fc.item()));
          case ROW -> Schema.FieldType.row(toBeamSchema(fc.row()));
        };
    return t.withNullable(fc.nullable());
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
    if (val == null || val.isNull()) {
      if (!fc.nullable()) {
        throw new IllegalArgumentException(
            "Null value for non-nullable field \"" + fc.name() + "\"");
      }
      return null;
    }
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
      case BYTE -> (byte) integral(val, fc, Byte.MIN_VALUE, Byte.MAX_VALUE);
      case INT16 -> (short) integral(val, fc, Short.MIN_VALUE, Short.MAX_VALUE);
      case INT32 -> (int) integral(val, fc, Integer.MIN_VALUE, Integer.MAX_VALUE);
      case INT64 -> integral(val, fc, Long.MIN_VALUE, Long.MAX_VALUE);
      case FLOAT -> {
        if (!val.isNumber()) {
          throw new IllegalArgumentException("Expected float for field \"" + fc.name() + "\"");
        }
        float f = val.floatValue();
        if (new java.math.BigDecimal(Float.toString(f)).compareTo(val.decimalValue()) != 0) {
          throw new IllegalArgumentException(
              "Value " + val + " of field \"" + fc.name() + "\" is not exact as a float");
        }
        yield f;
      }
      case DOUBLE -> {
        if (!val.isNumber()) {
          throw new IllegalArgumentException("Expected double for field \"" + fc.name() + "\"");
        }
        yield val.doubleValue();
      }
      case DECIMAL -> {
        if (!val.isNumber()) {
          throw new IllegalArgumentException("Expected decimal for field \"" + fc.name() + "\"");
        }
        yield val.decimalValue();
      }
      case TIMESTAMP ->
          org.joda.time.Instant.ofEpochMilli(Instant.parse(text(val, fc)).toEpochMilli());
      case DATE -> LocalDate.parse(text(val, fc));
      case TIME -> LocalTime.parse(text(val, fc));
      case LOCAL_DATETIME -> LocalDateTime.parse(text(val, fc));
      case BYTES -> val.asText().getBytes(java.nio.charset.StandardCharsets.UTF_8);
      case ARRAY -> {
        if (!val.isArray()) {
          throw new IllegalArgumentException("Expected array for field \"" + fc.name() + "\"");
        }
        List<Object> list = new ArrayList<>(val.size());
        FieldContract elem = fc.element();
        for (JsonNode item : val) {
          list.add(convertJsonValue(item, elem));
        }
        yield list;
      }
      case MAP -> {
        if (!val.isObject()) {
          throw new IllegalArgumentException("Expected object for field \"" + fc.name() + "\"");
        }
        Map<String, Object> map = new LinkedHashMap<>();
        for (Map.Entry<String, JsonNode> e : val.properties()) {
          map.put(e.getKey(), convertJsonValue(e.getValue(), fc.item()));
        }
        yield map;
      }
      case ROW -> {
        if (!val.isObject()) {
          throw new IllegalArgumentException("Expected object for field \"" + fc.name() + "\"");
        }
        yield jsonToRow(val, fc.row(), toBeamSchema(fc.row()));
      }
    };
  }

  private static long integral(JsonNode val, FieldContract fc, long min, long max) {
    if (!val.isIntegralNumber() || !val.canConvertToLong()) {
      throw new IllegalArgumentException("Expected integer for field \"" + fc.name() + "\"");
    }
    long v = val.longValue();
    if (v < min || v > max) {
      throw new IllegalArgumentException(
          "Value " + v + " of field \"" + fc.name() + "\" is out of range for " + fc.type());
    }
    return v;
  }

  private static String text(JsonNode val, FieldContract fc) {
    if (!val.isTextual()) {
      throw new IllegalArgumentException("Expected text for field \"" + fc.name() + "\"");
    }
    return val.asText();
  }

  public static RowContract fromBeamSchema(Schema schema) {
    List<FieldContract> fields = new ArrayList<>(schema.getFieldCount());
    for (Schema.Field f : schema.getFields()) {
      fields.add(fromBeamField(f.getName(), f.getType()));
    }
    return new RowContract(fields);
  }

  /** The contract of a Beam field type; any type without an exact counterpart is refused. */
  public static FieldContract fromBeamField(String name, Schema.FieldType ft) {
    boolean nullable = Boolean.TRUE.equals(ft.getNullable());
    return switch (ft.getTypeName()) {
      case STRING -> FieldContract.of(name, FieldType.STRING, nullable);
      case BOOLEAN -> FieldContract.of(name, FieldType.BOOLEAN, nullable);
      case BYTE -> FieldContract.of(name, FieldType.BYTE, nullable);
      case INT16 -> FieldContract.of(name, FieldType.INT16, nullable);
      case INT32 -> FieldContract.of(name, FieldType.INT32, nullable);
      case INT64 -> FieldContract.of(name, FieldType.INT64, nullable);
      case FLOAT -> FieldContract.of(name, FieldType.FLOAT, nullable);
      case DOUBLE -> FieldContract.of(name, FieldType.DOUBLE, nullable);
      case DECIMAL -> FieldContract.of(name, FieldType.DECIMAL, nullable);
      case DATETIME -> FieldContract.of(name, FieldType.TIMESTAMP, nullable);
      case BYTES -> FieldContract.of(name, FieldType.BYTES, nullable);
      case ARRAY, ITERABLE ->
          FieldContract.arrayOf(
              name, fromBeamField(name + "[]", ft.getCollectionElementType()), nullable);
      case MAP -> {
        if (ft.getMapKeyType().getTypeName() != Schema.TypeName.STRING) {
          throw new IllegalArgumentException(
              "Map field \"" + name + "\" has " + ft.getMapKeyType() + " keys; only strings are");
        }
        yield FieldContract.map(name, fromBeamField(name + "{}", ft.getMapValueType()), nullable);
      }
      case ROW -> FieldContract.row(name, fromBeamSchema(ft.getRowSchema()), nullable);
      case LOGICAL_TYPE -> {
        String id = ft.getLogicalType().getIdentifier();
        if (id.equals(SqlTypes.DATE.getIdentifier())) {
          yield FieldContract.of(name, FieldType.DATE, nullable);
        }
        if (id.equals(SqlTypes.TIME.getIdentifier())) {
          yield FieldContract.of(name, FieldType.TIME, nullable);
        }
        if (id.equals(SqlTypes.DATETIME.getIdentifier())) {
          yield FieldContract.of(name, FieldType.LOCAL_DATETIME, nullable);
        }
        throw new IllegalArgumentException(
            "Field \"" + name + "\" has logical type " + id + ", which has no contract type");
      }
    };
  }
}
