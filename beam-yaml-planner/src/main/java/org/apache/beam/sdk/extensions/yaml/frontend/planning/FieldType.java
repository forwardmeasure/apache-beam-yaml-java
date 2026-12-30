package org.apache.beam.sdk.extensions.yaml.frontend.planning;

/** Logical scalar and composite field types shared across planner, compiler, CLI, and tests. */
public enum FieldType {
  STRING,
  BOOLEAN,
  BYTE,
  INT16,
  INT32,
  INT64,
  FLOAT,
  DOUBLE,
  DECIMAL,
  /** An instant (Beam's {@code DATETIME}). */
  TIMESTAMP,
  /** A calendar date without a time zone (Beam SQL's {@code DATE}). */
  DATE,
  /** A time of day without a time zone (Beam SQL's {@code TIME}). */
  TIME,
  /** A date and time without a time zone (Beam SQL's {@code TIMESTAMP WITHOUT TIME ZONE}). */
  LOCAL_DATETIME,
  BYTES,
  ARRAY,
  MAP,
  ROW
}
