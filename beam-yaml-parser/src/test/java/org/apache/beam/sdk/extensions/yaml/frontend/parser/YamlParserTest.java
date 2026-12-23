package org.apache.beam.sdk.extensions.yaml.frontend.parser;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import java.nio.file.Path;
import org.apache.beam.sdk.extensions.yaml.frontend.model.meta.Outcome;
import org.junit.jupiter.api.Test;

class YamlParserTest {

  private final YamlParser parser = new YamlParser();
  private final YamlEmitter emitter = new YamlEmitter();

  @Test
  void parsesAndRoundTripsRenameExamplePreservingQuotedIdsAndFieldOrder() {
    Path example = Path.of("../examples/rename.yaml");
    ParsedDocument first = parser.parse(Source.path(example)).orThrow();

    assertEquals(2, first.document().pipeline().transforms().size());
    JsonNode firstRow =
        first.document().pipeline().transforms().get(0).config().get("elements").get(0);
    assertTrue(firstRow.get("customer_id").isTextual(), "Quoted \"001\" must remain a string");
    assertEquals("001", firstRow.get("customer_id").asText());
    assertTrue(
        first
            .sourceMap()
            .isQuotedScalar("$.pipeline.transforms[0].config.elements[0].customer_id"));
    assertTrue(first.sourceMap().spanOf("$.pipeline.transforms[0].name").isPresent());

    String emitted = emitter.emit(first.document()).orThrow();
    ParsedDocument second = parser.parse(Source.text(emitted, "roundtrip.yaml")).orThrow();
    assertEquals(first.document(), second.document());
  }

  @Test
  void rejectsDuplicateKeys() {
    String yaml =
        """
        pipeline:
          transforms:
            - type: Create
              type: MapToFields
        """;
    Outcome<ParsedDocument> outcome = parser.parse(Source.text(yaml, "dup.yaml"));
    assertTrue(outcome.isFailure());
    assertTrue(outcome.errors().stream().anyMatch(d -> d.code().equals("YAML_008")));
  }

  @Test
  void rejectsCustomUnsafeTags() {
    String yaml =
        """
        pipeline:
          transforms:
            - type: !!javax.script.ScriptEngineManager {}
        """;
    Outcome<ParsedDocument> outcome = parser.parse(Source.text(yaml, "tag.yaml"));
    assertTrue(outcome.isFailure());
    assertTrue(outcome.errors().stream().anyMatch(d -> d.code().equals("POLICY_006")));
  }

  @Test
  void rejectsAnchorsAliasesAndMergeKeys() {
    String yaml =
        """
        pipeline:
          transforms:
            - &base
              type: Create
              config:
                elements: []
            - *base
        """;
    Outcome<ParsedDocument> outcome = parser.parse(Source.text(yaml, "alias.yaml"));
    assertTrue(outcome.isFailure());
    assertTrue(outcome.errors().stream().anyMatch(d -> d.code().equals("POLICY_004")));
  }

  @Test
  void rejectsExcessiveNestingAndByteBudgets() {
    YamlParser tiny = new YamlParser(new InputPolicy(32, 4, 20, false, false, false, false, true));
    Outcome<ParsedDocument> tooBig =
        tiny.parse(
            Source.text(
                "pipeline:\n"
                    + "  transforms:\n"
                    + "    - type: Create\n"
                    + "      name: VeryLongNameExceedingLimit",
                "big.yaml"));
    assertTrue(tooBig.isFailure());
    assertEquals("POLICY_001", tooBig.errors().get(0).code());
  }

  @Test
  void treatsYaml11AmbiguousScalarsAsStringsUnderYaml12WithWarnings() {
    String yaml =
        """
        pipeline:
          transforms:
            - type: Create
              name: Scalars
              config:
                elements:
                  - {flag: yes, code: 010, day: 2026-01-01}
        """;
    Outcome<ParsedDocument> outcome = parser.parse(Source.text(yaml, "yaml12.yaml"));
    assertTrue(outcome.isSuccess(), () -> outcome.diagnostics().toString());
    JsonNode row =
        outcome
            .value()
            .orElseThrow()
            .document()
            .pipeline()
            .transforms()
            .get(0)
            .config()
            .get("elements")
            .get(0);
    assertTrue(row.get("flag").isTextual());
    assertEquals("yes", row.get("flag").asText());
    assertEquals(10L, row.get("code").longValue());
    assertTrue(row.get("day").isTextual());
    assertFalse(outcome.warnings().isEmpty());
  }

  @Test
  void distinguishesExplicitNullFromAbsentField() {
    String yaml =
        """
        pipeline:
          transforms:
            - type: Create
              name: Customers
              config:
                elements:
                  - {a: null, b: ""}
        """;
    ParsedDocument doc = parser.parse(Source.text(yaml, "nulls.yaml")).orThrow();
    String base = "$.pipeline.transforms[0].config.elements[0]";
    assertTrue(doc.sourceMap().isExplicitNull(base + ".a"));
    assertFalse(doc.sourceMap().isExplicitNull(base + ".b"));
    assertFalse(doc.sourceMap().isPresent(base + ".c"));
  }
}
