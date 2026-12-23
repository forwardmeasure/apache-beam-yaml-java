package org.apache.beam.sdk.extensions.yaml.frontend.parser;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import org.apache.beam.sdk.extensions.yaml.frontend.model.meta.Outcome;
import org.junit.jupiter.api.Test;

/** Additional negative parser tests covering invalid UTF-8, merge keys, depth, and node budgets. */
class YamlParserNegativeTest {

  private final YamlParser strict = new YamlParser();

  @Test
  void rejectsInvalidUtf8ByteSequence() {
    byte[] bad = new byte[] {(byte) 0xFF, (byte) 0xFE, (byte) 0xFD};
    Outcome<ParsedDocument> out = strict.parse(Source.bytes(bad, "bad-utf8.yaml"));
    assertTrue(out.isFailure());
    assertEquals("YAML_002", out.errors().get(0).code());
  }

  @Test
  void rejectsEmptyDocument() {
    Outcome<ParsedDocument> out = strict.parse(Source.text("   \n# comment only\n", "empty.yaml"));
    assertTrue(out.isFailure());
    assertEquals("YAML_003", out.errors().get(0).code());
  }

  @Test
  void rejectsNonMappingRoot() {
    Outcome<ParsedDocument> out = strict.parse(Source.text("- a\n- b\n", "list-root.yaml"));
    assertTrue(out.isFailure());
    assertEquals("YAML_005", out.errors().get(0).code());
  }

  @Test
  void rejectsUnknownTopLevelKeyAndMissingPipeline() {
    Outcome<ParsedDocument> out = strict.parse(Source.text("unknown_root: 1\n", "no-pipe.yaml"));
    assertTrue(out.isFailure());
    assertTrue(out.errors().stream().anyMatch(d -> d.code().equals("YAML_010")));
    assertTrue(out.errors().stream().anyMatch(d -> d.code().equals("YAML_011")));
  }

  @Test
  void rejectsExcessiveNestingDepth() {
    YamlParser shallow =
        new YamlParser(new InputPolicy(65_536, 5, 10_000, false, false, false, false, true));
    String yaml = "pipeline:\n  options:\n    a: {b: {c: {d: {e: {f: 1}}}}}\n";
    Outcome<ParsedDocument> out = shallow.parse(Source.text(yaml, "deep.yaml"));
    assertTrue(out.isFailure());
    assertTrue(out.errors().stream().anyMatch(d -> d.code().equals("POLICY_003")));
  }

  @Test
  void rejectsExceedingNodeCountBudget() {
    YamlParser smallNodes =
        new YamlParser(new InputPolicy(65_536, 64, 10, false, false, false, false, true));
    StringBuilder sb =
        new StringBuilder(
            "pipeline:\n  transforms:\n    - type: Create\n      config:\n        elements:\n");
    for (int i = 0; i < 15; i++) {
      sb.append("          - {k: \"").append(i).append("\"}\n");
    }
    Outcome<ParsedDocument> out =
        smallNodes.parse(
            Source.bytes(sb.toString().getBytes(StandardCharsets.UTF_8), "many-nodes.yaml"));
    assertTrue(out.isFailure());
    assertTrue(out.errors().stream().anyMatch(d -> d.code().equals("POLICY_002")));
  }

  @Test
  void rejectsMergeKeys() {
    String yaml =
        """
        pipeline:
          transforms:
            - type: Create
              config:
                <<: {elements: []}
        """;
    Outcome<ParsedDocument> out = strict.parse(Source.text(yaml, "merge.yaml"));
    assertTrue(out.isFailure());
    assertTrue(out.errors().stream().anyMatch(d -> d.code().equals("POLICY_005")));
  }

  @Test
  void rejectsMultipleDocumentsInStream() {
    String yaml =
        """
        pipeline:
          transforms:
            - type: Create
              config:
                elements:
                  - {a: "1"}
        ---
        pipeline:
          transforms:
            - type: Create
              config:
                elements:
                  - {a: "2"}
        """;
    Outcome<ParsedDocument> out = strict.parse(Source.text(yaml, "multi.yaml"));
    assertTrue(out.isFailure());
    assertTrue(
        out.errors().stream()
            .anyMatch(d -> d.code().equals("YAML_006") || d.code().equals("YAML_004")));
  }
}
