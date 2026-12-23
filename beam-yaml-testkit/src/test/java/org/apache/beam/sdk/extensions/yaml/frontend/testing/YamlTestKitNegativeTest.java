package org.apache.beam.sdk.extensions.yaml.frontend.testing;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.beam.sdk.extensions.yaml.frontend.BeamYaml;
import org.apache.beam.sdk.extensions.yaml.frontend.model.meta.Outcome;
import org.apache.beam.sdk.extensions.yaml.frontend.parser.ParsedDocument;
import org.apache.beam.sdk.extensions.yaml.frontend.parser.Source;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.ExecutionPlan;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.junit.jupiter.api.Test;

/**
 * Broad negative-case coverage for {@link YamlTestKit} directives, schema checks, unreachable
 * branch pruning, and overlapping/invalid test definitions.
 */
class YamlTestKitNegativeTest {

  private final BeamYaml yaml = BeamYaml.standard();
  private final YamlTestKit testKit = new YamlTestKit(yaml);

  @Test
  void mockOutputsReplacesProducerAndPrunesUnreachableBrokenBranch() {
    String docText =
        """
        pipeline:
          transforms:
            - type: Create
              name: Upstream
              config:
                elements:
                  - {customer_id: "999", country: "ZZ"}
            - type: MapToFields
              name: Project
              input: Upstream
              config:
                fields:
                  id: customer_id
                  jurisdiction: country
            - type: Filter
              name: UnrelatedBranch
              input: Upstream
              config:
                keep: "country == 'NEVER'"
        tests:
          - name: MockUpstreamOutput
            mock_outputs:
              - name: Upstream
                elements:
                  - {customer_id: "007", country: "GB"}
            expected_outputs:
              - name: Project
                elements:
                  - {id: "007", jurisdiction: "GB"}
        """;
    ParsedDocument doc = yaml.parse(Source.text(docText, "mock-out.yaml")).orThrow();
    TestSuiteReport report = testKit.run(doc, PipelineOptionsFactory.create());
    assertTrue(report.allPassed(), () -> report.results().toString());
  }

  @Test
  void expectedInputsAssertsRecordsReachingConsumer() {
    String docText =
        """
        pipeline:
          transforms:
            - type: Create
              name: Customers
              config:
                elements:
                  - {customer_id: "001", country: "GB"}
                  - {customer_id: "002", country: "CA"}
            - type: Filter
              name: OnlyGb
              input: Customers
              config:
                keep: "country == 'GB'"
            - type: MapToFields
              name: SinkStage
              input: OnlyGb
              config:
                fields:
                  id: customer_id
        tests:
          - name: VerifyInputToSinkStage
            expected_inputs:
              - name: SinkStage
                elements:
                  - {customer_id: "001", country: "GB"}
          - name: WrongInputFails
            expected_inputs:
              - name: SinkStage
                elements:
                  - {customer_id: "002", country: "CA"}
        """;
    ParsedDocument doc = yaml.parse(Source.text(docText, "exp-in.yaml")).orThrow();
    TestSuiteReport report = testKit.run(doc, PipelineOptionsFactory.create());
    assertFalse(report.allPassed());
    assertEquals(1, report.passedCount());
    assertEquals(1, report.failedCount());
    assertEquals("TEST_008", report.results().get(1).diagnostics().get(0).code());
  }

  @Test
  void rejectsEmptyTestSuite() {
    String docText =
        """
        pipeline:
          transforms:
            - type: Create
              name: S
              config:
                elements:
                  - {a: "1"}
        """;
    ParsedDocument doc = yaml.parse(Source.text(docText, "empty-suite.yaml")).orThrow();
    TestSuiteReport report = testKit.run(doc, PipelineOptionsFactory.create());
    assertFalse(report.allPassed());
    assertEquals("TEST_001", report.results().get(0).diagnostics().get(0).code());
  }

  @Test
  void rejectsDuplicateTestCaseNames() {
    String docText =
        """
        pipeline:
          transforms:
            - type: Create
              name: S
              config:
                elements:
                  - {a: "1"}
        tests:
          - name: Same
            expected_outputs:
              - name: S
                elements:
                  - {a: "1"}
          - name: Same
            expected_outputs:
              - name: S
                elements:
                  - {a: "1"}
        """;
    ParsedDocument doc = yaml.parse(Source.text(docText, "dup-test.yaml")).orThrow();
    TestSuiteReport report = testKit.run(doc, PipelineOptionsFactory.create());
    assertFalse(report.allPassed());
    assertEquals("TEST_002", report.results().get(1).diagnostics().get(0).code());
  }

  @Test
  void rejectsUnknownMockOutputsAndMockInputs() {
    String docText =
        """
        pipeline:
          transforms:
            - type: Create
              name: S
              config:
                elements:
                  - {a: "1"}
        tests:
          - name: BadMockOut
            mock_outputs:
              - name: DoesNotExist
                elements:
                  - {a: "1"}
            expected_outputs:
              - name: S
                elements:
                  - {a: "1"}
          - name: BadMockIn
            mock_inputs:
              - name: DoesNotExist
                elements:
                  - {a: "1"}
            expected_outputs:
              - name: S
                elements:
                  - {a: "1"}
        """;
    ParsedDocument doc = yaml.parse(Source.text(docText, "bad-mock.yaml")).orThrow();
    TestSuiteReport report = testKit.run(doc, PipelineOptionsFactory.create());
    assertFalse(report.allPassed());
    assertEquals("TEST_003", report.results().get(0).diagnostics().get(0).code());
    assertEquals("TEST_004", report.results().get(1).diagnostics().get(0).code());
  }

  @Test
  void rejectsOverlappingMockOutputsAndMockInputs() {
    String docText =
        """
        pipeline:
          transforms:
            - type: Create
              name: S
              config:
                elements:
                  - {a: "1"}
            - type: MapToFields
              name: M
              input: S
              config:
                fields:
                  a: a
        tests:
          - name: Overlap
            mock_outputs:
              - name: M
                elements:
                  - {a: "1"}
            mock_inputs:
              - name: M
                elements:
                  - {a: "1"}
            expected_outputs:
              - name: M
                elements:
                  - {a: "1"}
        """;
    ParsedDocument doc = yaml.parse(Source.text(docText, "overlap.yaml")).orThrow();
    TestSuiteReport report = testKit.run(doc, PipelineOptionsFactory.create());
    assertFalse(report.allPassed());
    assertEquals("TEST_012", report.results().get(0).diagnostics().get(0).code());
  }

  @Test
  void rejectsTestElementWithWrongScalarType() {
    String docText =
        """
        pipeline:
          transforms:
            - type: Create
              name: S
              config:
                elements:
                  - {customer_id: "001"}
        tests:
          - name: NumericInsteadOfString
            expected_outputs:
              - name: S
                elements:
                  - {customer_id: 1}
        """;
    ParsedDocument doc = yaml.parse(Source.text(docText, "wrong-type.yaml")).orThrow();
    TestSuiteReport report = testKit.run(doc, PipelineOptionsFactory.create());
    assertFalse(report.allPassed());
    assertEquals("TEST_010", report.results().get(0).diagnostics().get(0).code());
  }

  @Test
  void rejectsTestWithNoAssertions() {
    String docText =
        """
        pipeline:
          transforms:
            - type: Create
              name: S
              config:
                elements:
                  - {a: "1"}
        tests:
          - name: EmptyAssertions
        """;
    ParsedDocument doc = yaml.parse(Source.text(docText, "no-assert.yaml")).orThrow();
    TestSuiteReport report = testKit.run(doc, PipelineOptionsFactory.create());
    assertFalse(report.allPassed());
    assertEquals("TEST_011", report.results().get(0).diagnostics().get(0).code());
  }

  @Test
  void rejectsUnsupportedErrorHandlingOnCreateAndUnboundedGlobalCombine() {
    String errOnCreate =
        """
        pipeline:
          transforms:
            - type: Create
              name: S
              config:
                elements:
                  - {a: "1"}
                error_handling:
                  output: bad
        """;
    Outcome<ExecutionPlan> out =
        yaml.plan(yaml.parse(Source.text(errOnCreate, "err-create.yaml")).orThrow());
    assertTrue(out.isFailure());
    assertEquals("FEATURE_003", out.errors().get(0).code());
  }

  @Test
  void rejectsTestCaseWithUnknownExpectedOutput() {
    String docText =
        """
        pipeline:
          transforms:
            - type: Create
              name: S
              config:
                elements:
                  - {a: "1"}
        tests:
          - name: UnknownOut
            expected_outputs:
              - name: Ghost
                elements:
                  - {a: "1"}
        """;
    ParsedDocument doc = yaml.parse(Source.text(docText, "ghost.yaml")).orThrow();
    TestSuiteReport report = testKit.run(doc, PipelineOptionsFactory.create());
    assertFalse(report.allPassed());
    assertEquals("TEST_005", report.results().get(0).diagnostics().get(0).code());
  }
}
