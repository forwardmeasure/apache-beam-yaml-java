package org.apache.beam.sdk.extensions.yaml.frontend.testing;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import org.apache.beam.sdk.extensions.yaml.frontend.BeamYaml;
import org.apache.beam.sdk.extensions.yaml.frontend.model.meta.Outcome;
import org.apache.beam.sdk.extensions.yaml.frontend.parser.ParsedDocument;
import org.apache.beam.sdk.extensions.yaml.frontend.parser.Source;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.ExecutionPlan;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.junit.jupiter.api.Test;

/**
 * End-to-end verification of Section 3 (`examples/rename.yaml`) plus all five required negative
 * mutations.
 */
class RenameContractTest {

  private final BeamYaml yaml = BeamYaml.standard();
  private final YamlTestKit testKit = new YamlTestKit(yaml);

  @Test
  void section3ExamplePassesEndToEnd() {
    ParsedDocument doc = yaml.parse(Source.path(Path.of("../examples/rename.yaml"))).orThrow();
    TestSuiteReport report = testKit.run(doc, PipelineOptionsFactory.create());
    assertTrue(report.allPassed(), () -> report.results().toString());
    assertEquals(1, report.passedCount());
  }

  @Test
  void mutation1_missingFieldRejectedDuringPlanning() {
    String mutated =
        """
        pipeline:
          transforms:
            - type: Create
              name: Customers
              config:
                elements:
                  - {customer_id: "001", country: "GB"}
            - type: MapToFields
              name: Project
              input: Customers
              config:
                fields:
                  id: customer_number
                  jurisdiction: country
        """;
    ParsedDocument doc = yaml.parse(Source.text(mutated, "m1.yaml")).orThrow();
    Outcome<ExecutionPlan> out = yaml.plan(doc);
    assertTrue(out.isFailure());
    assertEquals("TYPE_004", out.errors().get(0).code());
    assertTrue(out.errors().get(0).detail().contains("customer_id"));
    assertTrue(out.errors().get(0).detail().contains("country"));
  }

  @Test
  void mutation2_unknownInputRejectedWithSpanAndScope() {
    String mutated =
        """
        pipeline:
          transforms:
            - type: Create
              name: Customers
              config:
                elements:
                  - {customer_id: "001", country: "GB"}
            - type: MapToFields
              name: Project
              input: Missing
              config:
                fields:
                  id: customer_id
        """;
    ParsedDocument doc = yaml.parse(Source.text(mutated, "m2.yaml")).orThrow();
    Outcome<ExecutionPlan> out = yaml.plan(doc);
    assertTrue(out.isFailure());
    assertEquals("GRAPH_001", out.errors().get(0).code());
    assertTrue(out.errors().get(0).origin().span().isKnown());
    assertTrue(out.errors().get(0).detail().contains("Customers"));
  }

  @Test
  void mutation3_ambiguousTypeReferenceRejected() {
    String mutated =
        """
        pipeline:
          transforms:
            - type: Create
              name: C1
              config:
                elements:
                  - {customer_id: "001", country: "GB"}
            - type: Create
              name: C2
              config:
                elements:
                  - {customer_id: "002", country: "CA"}
            - type: MapToFields
              name: Project
              input: Create
              config:
                fields:
                  id: customer_id
        """;
    ParsedDocument doc = yaml.parse(Source.text(mutated, "m3.yaml")).orThrow();
    Outcome<ExecutionPlan> out = yaml.plan(doc);
    assertTrue(out.isFailure());
    assertEquals("GRAPH_002", out.errors().get(0).code());
    assertTrue(out.errors().get(0).detail().contains("C1"));
    assertTrue(out.errors().get(0).detail().contains("C2"));
  }

  @Test
  void mutation4_pythonLanguageRejectedBeforeSubmission() {
    String mutated =
        """
        pipeline:
          transforms:
            - type: Create
              name: Customers
              config:
                elements:
                  - {customer_id: "001", country: "GB"}
            - type: MapToFields
              name: Project
              input: Customers
              config:
                language: python
                fields:
                  id: customer_id
        """;
    ParsedDocument doc = yaml.parse(Source.text(mutated, "m4.yaml")).orThrow();
    Outcome<ExecutionPlan> out = yaml.plan(doc);
    assertTrue(out.isFailure());
    assertEquals("FEATURE_002", out.errors().get(0).code());
  }

  @Test
  void mutation5_missingDuplicateInExpectedOutputFailsTest() {
    String mutated =
        """
        pipeline:
          transforms:
            - type: Create
              name: Customers
              config:
                elements:
                  - {customer_id: "001", country: "GB"}
                  - {customer_id: "002", country: "CA"}
                  - {customer_id: "002", country: "CA"}
            - type: MapToFields
              name: Project
              input: Customers
              config:
                fields:
                  id: customer_id
                  jurisdiction: country
        tests:
          - name: MissingDuplicate
            expected_outputs:
              - name: Project
                elements:
                  - {id: "001", jurisdiction: "GB"}
                  - {id: "002", jurisdiction: "CA"}
        """;
    ParsedDocument doc = yaml.parse(Source.text(mutated, "m5.yaml")).orThrow();
    TestSuiteReport report = testKit.run(doc, PipelineOptionsFactory.create());
    assertFalse(report.allPassed());
    assertEquals(1, report.failedCount());
    assertTrue(report.results().get(0).diagnostics().get(0).message().contains("002"));
  }

  @Test
  void mockInputsFragmentTestRunsOnlyTargetTransform() {
    String yamlDoc =
        """
        pipeline:
          transforms:
            - type: Create
              name: Customers
              config:
                elements:
                  - {customer_id: "999", country: "ZZ"}
            - type: MapToFields
              name: Project
              input: Customers
              config:
                fields:
                  id: customer_id
                  jurisdiction: country
        tests:
          - name: FragmentOnly
            mock_inputs:
              - name: Project
                elements:
                  - {customer_id: "042", country: "US"}
            expected_outputs:
              - name: Project
                elements:
                  - {id: "042", jurisdiction: "US"}
        """;
    ParsedDocument doc = yaml.parse(Source.text(yamlDoc, "fragment.yaml")).orThrow();
    TestSuiteReport report = testKit.run(doc, PipelineOptionsFactory.create());
    assertTrue(report.allPassed(), () -> report.results().toString());
  }
}
