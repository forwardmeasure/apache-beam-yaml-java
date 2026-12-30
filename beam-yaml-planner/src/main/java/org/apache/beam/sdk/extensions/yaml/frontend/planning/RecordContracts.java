package org.apache.beam.sdk.extensions.yaml.frontend.planning;

import com.fasterxml.jackson.databind.BeanDescription;
import com.fasterxml.jackson.databind.JavaType;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.introspect.BeanPropertyDefinition;
import com.fasterxml.jackson.databind.json.JsonMapper;
import java.lang.reflect.RecordComponent;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * The row contract of a Java model: a Jackson-annotated record or bean. A field is named as the
 * model's JSON member; it may be null unless the member is required ({@code @JsonProperty(required
 * = true)}) or primitive; a record's fields are in the order of its components; a list is an array,
 * a map with text keys a map, a nested record a row.
 *
 * <p>So a step's output is declared once, by its model, and never as field names typed again.
 */
public final class RecordContracts {

  private static final ObjectMapper JSON = JsonMapper.builder().build();
  private static final Map<Class<?>, RowContract> CONTRACTS = new ConcurrentHashMap<>();

  private RecordContracts() {}

  /**
   * The row contract of {@code type}.
   *
   * @throws IllegalArgumentException when a member has a type no row field can hold
   */
  public static RowContract of(Class<?> type) {
    RowContract known = CONTRACTS.get(type);
    if (known != null) return known;
    RowContract derived = derive(type);
    CONTRACTS.putIfAbsent(type, derived);
    return derived;
  }

  private static RowContract derive(Class<?> type) {
    JavaType javaType = JSON.constructType(type);
    BeanDescription description = JSON.getSerializationConfig().introspect(javaType);
    List<BeanPropertyDefinition> properties = new ArrayList<>(description.findProperties());
    if (type.isRecord()) {
      List<String> order = new ArrayList<>();
      for (RecordComponent c : type.getRecordComponents()) order.add(c.getName());
      properties.sort(Comparator.comparingInt(p -> order.indexOf(p.getInternalName())));
    }
    List<FieldContract> fields = new ArrayList<>();
    for (BeanPropertyDefinition p : properties) {
      JavaType t = p.getPrimaryType();
      boolean nullable = !(p.isRequired() || t.isPrimitive());
      fields.add(field(p.getName(), t, nullable, type.getSimpleName() + "." + p.getName()));
    }
    return new RowContract(fields);
  }

  private static FieldContract field(String name, JavaType t, boolean nullable, String member) {
    Class<?> raw = t.getRawClass();
    if (Collection.class.isAssignableFrom(raw)) {
      return FieldContract.arrayOf(
          name, field(name, t.getContentType(), false, member + "[]"), nullable);
    }
    if (Map.class.isAssignableFrom(raw)) {
      if (t.getKeyType().getRawClass() != String.class) {
        throw new IllegalArgumentException(member + ": a map's keys must be text");
      }
      return FieldContract.map(
          name, field(name, t.getContentType(), true, member + "{}"), nullable);
    }
    if (raw.isRecord()) return FieldContract.row(name, of(raw), nullable);
    return FieldContract.of(name, scalar(raw, member), nullable);
  }

  private static FieldType scalar(Class<?> raw, String member) {
    if (raw == String.class || raw.isEnum()) return FieldType.STRING;
    if (raw == Integer.class || raw == int.class) return FieldType.INT32;
    if (raw == Long.class || raw == long.class) return FieldType.INT64;
    if (raw == Boolean.class || raw == boolean.class) return FieldType.BOOLEAN;
    if (raw == Double.class || raw == double.class) return FieldType.DOUBLE;
    if (raw == Float.class || raw == float.class) return FieldType.FLOAT;
    if (raw == BigDecimal.class) return FieldType.DECIMAL;
    if (raw == byte[].class) return FieldType.BYTES;
    throw new IllegalArgumentException(
        member + ": " + raw.getName() + " has no field type a row can hold");
  }
}
