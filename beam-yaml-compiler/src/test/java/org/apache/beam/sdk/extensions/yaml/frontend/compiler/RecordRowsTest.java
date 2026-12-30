package org.apache.beam.sdk.extensions.yaml.frontend.compiler;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.List;
import java.util.Map;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.Schema.FieldType;
import org.apache.beam.sdk.values.Row;
import org.junit.jupiter.api.Test;

class RecordRowsTest {

  record Part(@JsonProperty(value = "part_name", required = true) String partName) {}

  record Whole(
      @JsonProperty(value = "whole_id", required = true) String wholeId,
      @JsonProperty("count") Long count,
      @JsonProperty("tags") List<String> tags,
      @JsonProperty("labels") Map<String, String> labels,
      @JsonProperty("part") Part part,
      @JsonProperty("parts") List<Part> parts) {}

  record Unrowable(@JsonProperty("when") java.time.Instant when) {}

  @Test
  void aRecordsSchemaIsItsMembersInOrder() {
    Schema s = RecordRows.schema(Whole.class);
    assertEquals(
        List.of("whole_id", "count", "tags", "labels", "part", "parts"), s.getFieldNames());
    assertFalse(s.getField(0).getType().getNullable(), "a required member");
    assertTrue(s.getField(1).getType().getNullable());
    assertEquals(FieldType.INT64.withNullable(true), s.getField(1).getType());
    assertEquals(
        FieldType.row(RecordRows.schema(Part.class)).withNullable(true), s.getField(4).getType());
  }

  @Test
  void aModelIsItsRowAndBack() {
    Whole w =
        new Whole(
            "w1",
            3L,
            List.of("a", "b"),
            Map.of("k", "v"),
            new Part("p"),
            List.of(new Part("q"), new Part("r")));
    Row row = RecordRows.row(w);
    assertEquals("w1", row.getString(0));
    assertEquals("q", row.getArray(5).stream().map(p -> ((Row) p).getString(0)).findFirst().get());
    assertEquals(w, RecordRows.read(row, Whole.class));
    Whole empty = new Whole("w2", null, null, null, null, null);
    assertEquals(empty, RecordRows.read(RecordRows.row(empty), Whole.class));
  }

  @Test
  void aMemberWithNoFieldTypeIsRefusedNamingIt() {
    IllegalArgumentException ex =
        assertThrows(IllegalArgumentException.class, () -> RecordRows.schema(Unrowable.class));
    assertTrue(ex.getMessage().contains("Unrowable.when"), ex.getMessage());
  }
}
