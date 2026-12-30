package org.apache.beam.sdk.extensions.yaml.frontend.planning;

import java.util.Objects;

/**
 * Ordered field specification within a {@link RowContract}.
 *
 * <p>Nested types are described in full:
 *
 * <ul>
 *   <li>{@link FieldType#ARRAY}: {@code elementType} is the element's type; {@code item} describes
 *       the element when it is itself nested (a row, a map or an array), and is null for scalars.
 *   <li>{@link FieldType#MAP}: keys are strings; {@code item} describes the value.
 *   <li>{@link FieldType#ROW}: {@code row} is the nested row's contract.
 * </ul>
 */
public record FieldContract(
    String name,
    FieldType type,
    boolean nullable,
    FieldType elementType,
    FieldContract item,
    RowContract row)
    implements java.io.Serializable {

  public FieldContract {
    Objects.requireNonNull(name, "name");
    Objects.requireNonNull(type, "type");
    switch (type) {
      case ARRAY -> {
        if (elementType == null) {
          throw new IllegalArgumentException("Array field '" + name + "' needs an element type");
        }
        if (item != null && item.type() != elementType) {
          throw new IllegalArgumentException(
              "Array field '" + name + "' element is " + item.type() + ", not " + elementType);
        }
        if (item == null && isNested(elementType)) {
          throw new IllegalArgumentException(
              "Array field '" + name + "' of " + elementType + " must describe its element");
        }
      }
      case MAP -> {
        if (item == null) {
          throw new IllegalArgumentException("Map field '" + name + "' must describe its value");
        }
      }
      case ROW -> {
        if (row == null) {
          throw new IllegalArgumentException("Row field '" + name + "' must give its row contract");
        }
      }
      default -> {
        if (elementType != null || item != null || row != null) {
          throw new IllegalArgumentException(
              "Scalar field '" + name + "' cannot have element, item or row details");
        }
      }
    }
  }

  /** A scalar field, or an array of scalars when {@code elementType} is given. */
  public FieldContract(String name, FieldType type, boolean nullable, FieldType elementType) {
    this(name, type, nullable, elementType, null, null);
  }

  public static FieldContract of(String name, FieldType type, boolean nullable) {
    return new FieldContract(name, type, nullable, null);
  }

  public static FieldContract array(String name, FieldType elementType, boolean nullable) {
    return new FieldContract(name, FieldType.ARRAY, nullable, Objects.requireNonNull(elementType));
  }

  /** An array whose element is described by {@code item} (its name is not used). */
  public static FieldContract arrayOf(String name, FieldContract item, boolean nullable) {
    Objects.requireNonNull(item, "item");
    return new FieldContract(
        name, FieldType.ARRAY, nullable, item.type(), isNested(item.type()) ? item : null, null);
  }

  /** A map from strings to values described by {@code value} (its name is not used). */
  public static FieldContract map(String name, FieldContract value, boolean nullable) {
    return new FieldContract(
        name, FieldType.MAP, nullable, null, Objects.requireNonNull(value, "value"), null);
  }

  /** A nested row. */
  public static FieldContract row(String name, RowContract row, boolean nullable) {
    return new FieldContract(
        name, FieldType.ROW, nullable, null, null, Objects.requireNonNull(row, "row"));
  }

  /** The same field under another name. */
  public FieldContract withName(String newName) {
    return new FieldContract(newName, type, nullable, elementType, item, row);
  }

  /** The same field, nullable or not. */
  public FieldContract withNullable(boolean isNullable) {
    return new FieldContract(name, type, isNullable, elementType, item, row);
  }

  /** Describes an array's element, a scalar element included. */
  public FieldContract element() {
    if (type != FieldType.ARRAY) {
      throw new IllegalStateException("Field '" + name + "' is not an array");
    }
    return item != null ? item : of(name + "[]", elementType, false);
  }

  private static boolean isNested(FieldType t) {
    return t == FieldType.ARRAY || t == FieldType.MAP || t == FieldType.ROW;
  }
}
