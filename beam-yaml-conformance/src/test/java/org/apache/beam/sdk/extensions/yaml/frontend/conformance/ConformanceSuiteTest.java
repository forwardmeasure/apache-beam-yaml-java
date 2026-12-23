package org.apache.beam.sdk.extensions.yaml.frontend.conformance;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.beam.sdk.extensions.yaml.frontend.BeamYaml;
import org.apache.beam.sdk.extensions.yaml.frontend.model.Document;
import org.apache.beam.sdk.extensions.yaml.frontend.model.InputSpec;
import org.apache.beam.sdk.extensions.yaml.frontend.model.PipelineSpec;
import org.apache.beam.sdk.extensions.yaml.frontend.model.TransformSpec;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.ExecutionPlan;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.PipelinePlanner;
import org.junit.jupiter.api.Test;

/**
 * Conformance checks: no upstream YamlTransform on classpath, deterministic digest under
 * reordering, compatibility ledger validation, and 1,000-node scale budget.
 */
class ConformanceSuiteTest {

  private static final ObjectMapper JSON =
      org.apache.beam.sdk.extensions.yaml.frontend.model.BeamJson.mapper();

  @Test
  void upstreamYamlTransformIsAbsentFromClasspath() {
    assertThrows(
        ClassNotFoundException.class,
        () -> Class.forName("org.apache.beam.sdk.extensions.yaml.YamlTransform"));
  }

  @Test
  void compatibilityLedgerExistsAndUsesValidStatuses() throws IOException {
    Path ledger = Path.of("../compatibility/2.78.0/ledger.json");
    assertTrue(Files.exists(ledger), "Expected compatibility ledger at " + ledger);
    var root = JSON.readTree(ledger.toFile());
    assertEquals("2.78.0", root.path("beamVersion").asText());
    var entries = root.path("entries");
    assertTrue(entries.isArray() && entries.size() >= 10);
    var allowed =
        java.util.Set.of(
            "verified",
            "known divergence",
            "known upstream issue",
            "unsupported by design",
            "unverified",
            "blocked by environment",
            "failed");
    for (var entry : entries) {
      String status = entry.path("status").asText();
      assertTrue(allowed.contains(status), "Invalid ledger status: " + status);
    }
  }

  @Test
  void plannerHandlesThousandNodeChainWithinBudget() {
    ObjectNode createCfg = JSON.createObjectNode();
    createCfg.putArray("elements").addObject().put("id", "001");
    ObjectNode mapCfg = JSON.createObjectNode();
    mapCfg.putObject("fields").put("id", "id");

    List<TransformSpec> list = new ArrayList<>(1_000);
    list.add(
        new TransformSpec(
            "Create", "N0", null, null, null, null, null, createCfg, List.of(), List.of(), null,
            null, null));
    for (int i = 1; i < 1_000; i++) {
      list.add(
          new TransformSpec(
              "MapToFields",
              "N" + i,
              new InputSpec("N" + (i - 1), List.of(), Map.of()),
              null,
              null,
              null,
              null,
              mapCfg,
              List.of(),
              List.of(),
              null,
              null,
              null));
    }
    Document doc =
        new Document(
            new PipelineSpec("composite", null, null, list, List.of(), null, null),
            List.of(),
            null,
            List.of());

    long startMs = System.currentTimeMillis();
    ExecutionPlan plan = new PipelinePlanner().plan(doc).orThrow();
    long elapsedMs = System.currentTimeMillis() - startMs;
    assertEquals(1_000, plan.nodes().size());
    assertTrue(elapsedMs < 5_000, "1,000-node plan took too long: " + elapsedMs + "ms");
  }

  @Test
  void independentDefinitionOrderDoesNotChangePlannedSchema() {
    BeamYaml yaml = BeamYaml.standard();
    String a =
        """
        pipeline:
          transforms:
            - type: Create
              name: S
              config:
                elements:
                  - {customer_id: "001", country: "GB"}
            - type: MapToFields
              name: P
              input: S
              config:
                fields:
                  id: customer_id
                  jurisdiction: country
        """;
    String b =
        """
        pipeline:
          transforms:
            - type: MapToFields
              name: P
              input: S
              config:
                fields:
                  id: customer_id
                  jurisdiction: country
            - type: Create
              name: S
              config:
                elements:
                  - {customer_id: "001", country: "GB"}
        """;
    ExecutionPlan p1 =
        yaml.plan(
                yaml.parse(
                        org.apache.beam.sdk.extensions.yaml.frontend.parser.Source.text(
                            a, "a.yaml"))
                    .orThrow())
            .orThrow();
    ExecutionPlan p2 =
        yaml.plan(
                yaml.parse(
                        org.apache.beam.sdk.extensions.yaml.frontend.parser.Source.text(
                            b, "b.yaml"))
                    .orThrow())
            .orThrow();
    assertEquals(p1.digest(), p2.digest());
  }
}
