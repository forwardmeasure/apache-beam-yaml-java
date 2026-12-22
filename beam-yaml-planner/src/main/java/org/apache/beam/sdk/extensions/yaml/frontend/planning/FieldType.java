package org.apache.beam.sdk.extensions.yaml.frontend.planning;

/** Logical scalar and composite field types shared across planner, compiler, CLI, and tests. */
public enum FieldType {
  STRING,
  BOOLEAN,
  INT64,
  DECIMAL,
  TIMESTAMP,
  BYTES,
  ARRAY,
  ROW
}
