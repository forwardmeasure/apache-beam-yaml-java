package org.apache.beam.sdk.extensions.yaml.frontend.conformance;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import org.apache.beam.sdk.extensions.yaml.frontend.BeamYaml;
import org.apache.beam.sdk.extensions.yaml.frontend.model.OutputRef;
import org.apache.beam.sdk.extensions.yaml.frontend.model.meta.Outcome;
import org.apache.beam.sdk.extensions.yaml.frontend.parser.ParsedDocument;
import org.apache.beam.sdk.extensions.yaml.frontend.parser.Source;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.CollectionContract;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.ExecutionPlan;
import org.apache.beam.sdk.extensions.yaml.frontend.testing.TestSuiteReport;
import org.apache.beam.sdk.extensions.yaml.frontend.testing.YamlTestKit;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.junit.jupiter.api.Test;

/**
 * Runs every cross-implementation differential fixture listed in {@code
 * /differential/manifest.json}, verifying schema field order, logical types, multiset results, and
 * exact rejection diagnostic codes without invoking Python.
 */
class DifferentialFixturesTest {

  private static final ObjectMapper JSON =
      org.apache.beam.sdk.extensions.yaml.frontend.model.BeamJson.mapper();

  @Test
  void allManifestDifferentialFixturesMatchExpectedOutcome() throws IOException {
    JsonNode manifest = JSON.readTree(readResource("/differential/manifest.json"));
    assertEquals("2.78.0", manifest.path("upstreamBeamVersion").asText());
    JsonNode fixtures = manifest.path("fixtures");
    assertTrue(fixtures.isArray() && fixtures.size() >= 12);

    BeamYaml yaml = BeamYaml.standard();
    YamlTestKit testKit = new YamlTestKit(yaml);

    int passed = 0;
    int rejected = 0;
    for (JsonNode fixture : fixtures) {
      String id = fixture.path("id").asText();
      String file = fixture.path("file").asText();
      String expectedOutcome = fixture.path("expectedOutcome").asText();
      String content = readResource("/differential/" + file);

      ParsedDocument doc = yaml.parse(Source.text(content, file)).orThrow();
      Outcome<ExecutionPlan> planOutcome = yaml.plan(doc);

      if ("reject".equals(expectedOutcome)) {
        assertTrue(planOutcome.isFailure(), id + " (" + file + ") should have failed planning");
        String expectedCode = fixture.path("expectedErrorCode").asText();
        assertTrue(
            planOutcome.errors().stream().anyMatch(d -> expectedCode.equals(d.code())),
            id + " expected error " + expectedCode + " but got: " + planOutcome.errors());
        rejected++;
      } else {
        assertTrue(
            planOutcome.isSuccess(),
            id + " (" + file + ") failed planning: " + planOutcome.diagnostics());
        ExecutionPlan plan = planOutcome.value().orElseThrow();
        OutputRef outRef = OutputRef.parse(fixture.path("expectedOutput").asText());
        CollectionContract contract =
            plan.outputContract(outRef)
                .orElseThrow(() -> new AssertionError(id + " missing output " + outRef.format()));

        List<String> expectedFields = toStringList(fixture.path("expectedFields"));
        List<String> expectedTypes = toStringList(fixture.path("expectedTypes"));
        assertEquals(expectedFields, contract.schema().fieldNames(), id + " field order mismatch");
        List<String> actualTypes =
            contract.schema().fields().stream().map(f -> f.type().name()).toList();
        assertEquals(expectedTypes, actualTypes, id + " field type mismatch");

        TestSuiteReport report = testKit.run(doc, PipelineOptionsFactory.create());
        assertTrue(
            report.allPassed(), id + " (" + file + ") failed execution: " + report.results());
        passed++;
      }
    }
    assertEquals(10, passed);
    assertEquals(2, rejected);
  }

  private static String readResource(String path) throws IOException {
    try (InputStream in = DifferentialFixturesTest.class.getResourceAsStream(path)) {
      if (in == null) {
        throw new IllegalStateException("Missing classpath resource: " + path);
      }
      return new String(in.readAllBytes(), StandardCharsets.UTF_8);
    }
  }

  private static List<String> toStringList(JsonNode arrayNode) {
    List<String> list = new ArrayList<>();
    arrayNode.forEach(n -> list.add(n.asText()));
    return list;
  }
}
