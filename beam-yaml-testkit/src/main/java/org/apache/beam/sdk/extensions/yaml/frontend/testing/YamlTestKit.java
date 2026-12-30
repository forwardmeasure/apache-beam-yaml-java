package org.apache.beam.sdk.extensions.yaml.frontend.testing;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.extensions.yaml.frontend.BeamYaml;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.CompiledPipeline;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.SchemaConverter;
import org.apache.beam.sdk.extensions.yaml.frontend.model.Document;
import org.apache.beam.sdk.extensions.yaml.frontend.model.OutputRef;
import org.apache.beam.sdk.extensions.yaml.frontend.model.TestCase;
import org.apache.beam.sdk.extensions.yaml.frontend.model.TestElementsSpec;
import org.apache.beam.sdk.extensions.yaml.frontend.model.meta.Diagnostic;
import org.apache.beam.sdk.extensions.yaml.frontend.model.meta.Origin;
import org.apache.beam.sdk.extensions.yaml.frontend.model.meta.Outcome;
import org.apache.beam.sdk.extensions.yaml.frontend.model.meta.SourceId;
import org.apache.beam.sdk.extensions.yaml.frontend.parser.ParsedDocument;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.CollectionContract;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.ExecutionPlan;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.PlannedEdge;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.PlannedNode;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.RowContract;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.Row;

/**
 * Pure-Java declarative test runner for Beam YAML test suites.
 *
 * <p>Builds a fresh Apache Beam {@link Pipeline} per test case, applies {@code mock_outputs} /
 * {@code mock_inputs} replacements, validates schemas explicitly against {@code
 * PCollection.getSchema()}, and attaches {@link PAssert#that(PCollection)} multiset checks
 * preserving multiplicity.
 */
public final class YamlTestKit {

  private final BeamYaml yaml;

  public YamlTestKit(BeamYaml yaml) {
    this.yaml = Objects.requireNonNull(yaml, "yaml");
  }

  public TestSuiteReport run(ParsedDocument parsedDocument, PipelineOptions options) {
    return run(parsedDocument, parsedDocument.document().tests(), options);
  }

  public TestSuiteReport run(
      ParsedDocument parsedDocument, List<TestCase> suite, PipelineOptions options) {
    Outcome<ExecutionPlan> planOutcome = yaml.plan(parsedDocument);
    if (planOutcome.isFailure()) {
      return new TestSuiteReport(
          List.of(new TestSuiteReport.TestCaseResult("<plan>", false, planOutcome.diagnostics())));
    }
    return runSuite(planOutcome.value().orElseThrow(), suite, options);
  }

  public TestSuiteReport run(Document document, List<TestCase> suite, PipelineOptions options) {
    Outcome<ExecutionPlan> planOutcome = yaml.plan(document);
    if (planOutcome.isFailure()) {
      return new TestSuiteReport(
          List.of(new TestSuiteReport.TestCaseResult("<plan>", false, planOutcome.diagnostics())));
    }
    return runSuite(planOutcome.value().orElseThrow(), suite, options);
  }

  private TestSuiteReport runSuite(
      ExecutionPlan plan, List<TestCase> suite, PipelineOptions options) {
    if (suite == null || suite.isEmpty()) {
      Diagnostic d =
          Diagnostic.error(
              "TEST_001",
              Origin.unknown(SourceId.programmatic("test-suite"), "$.tests"),
              "Test suite contains zero test cases");
      return new TestSuiteReport(
          List.of(new TestSuiteReport.TestCaseResult("<suite>", false, List.of(d))));
    }

    Set<String> seenNames = new LinkedHashSet<>();
    List<TestSuiteReport.TestCaseResult> results = new ArrayList<>();
    for (TestCase testCase : suite) {
      String name = testCase.name() == null ? "<unnamed>" : testCase.name();
      if (!seenNames.add(name)) {
        Diagnostic dup =
            Diagnostic.error(
                "TEST_002",
                Origin.unknown(SourceId.programmatic("test-suite"), name),
                "Duplicate test case name \"" + name + "\"");
        results.add(new TestSuiteReport.TestCaseResult(name, false, List.of(dup)));
        continue;
      }
      results.add(runSingle(plan, testCase, name, options));
    }
    return new TestSuiteReport(results);
  }

  private TestSuiteReport.TestCaseResult runSingle(
      ExecutionPlan plan, TestCase tc, String name, PipelineOptions options) {
    List<Diagnostic> diagnostics = new ArrayList<>();
    Pipeline pipeline = Pipeline.create(options);

    Map<OutputRef, PCollection<Row>> mockOutputs = new LinkedHashMap<>();
    Map<String, PCollection<Row>> mockInputs = new LinkedHashMap<>();

    // Build mocked producer outputs
    for (TestElementsSpec spec : tc.mockOutputs()) {
      OutputRef ref = OutputRef.parse(spec.name());
      CollectionContract contract = plan.outputContract(ref).orElse(null);
      if (contract == null) {
        diagnostics.add(
            testError(
                name,
                "TEST_003",
                "mock_outputs references unknown output \"" + spec.name() + "\""));
        return new TestSuiteReport.TestCaseResult(name, false, diagnostics);
      }
      Schema schema = SchemaConverter.toBeamSchema(contract.schema());
      List<Row> rows =
          convertElements(spec.elements(), contract.schema(), schema, name, diagnostics);
      if (rows == null) {
        return new TestSuiteReport.TestCaseResult(name, false, diagnostics);
      }
      PCollection<Row> mocked =
          pipeline.apply("MockOutput/" + ref.format(), Create.of(rows).withRowSchema(schema));
      mockOutputs.put(ref, mocked);
    }

    // Build mocked consumer inputs
    for (TestElementsSpec spec : tc.mockInputs()) {
      PlannedNode target = plan.node(spec.name()).orElse(null);
      if (target == null || target.inputs().isEmpty()) {
        diagnostics.add(
            testError(
                name,
                "TEST_004",
                "mock_inputs references unknown or sourceless node \"" + spec.name() + "\""));
        return new TestSuiteReport.TestCaseResult(name, false, diagnostics);
      }
      CollectionContract inContract =
          plan.outputContract(target.inputs().get(0).source()).orElse(null);
      if (inContract == null) {
        diagnostics.add(
            testError(
                name,
                "TEST_004",
                "Cannot determine input schema for mocked node \"" + spec.name() + "\""));
        return new TestSuiteReport.TestCaseResult(name, false, diagnostics);
      }
      Schema schema = SchemaConverter.toBeamSchema(inContract.schema());
      List<Row> rows =
          convertElements(spec.elements(), inContract.schema(), schema, name, diagnostics);
      if (rows == null) {
        return new TestSuiteReport.TestCaseResult(name, false, diagnostics);
      }
      PCollection<Row> mocked =
          pipeline.apply("MockInput/" + target.nodeId(), Create.of(rows).withRowSchema(schema));
      mockInputs.put(target.nodeId(), mocked);
    }

    // Compile graph with replacements directly on this test's fresh Pipeline
    Set<String> targetNodes = new LinkedHashSet<>();
    for (TestElementsSpec spec : tc.expectedOutputs()) {
      OutputRef ref = OutputRef.parse(spec.name());
      if (plan.node(ref.transform()).isEmpty()) {
        diagnostics.add(
            testError(
                name,
                "TEST_005",
                "expected_outputs references unknown output \"" + spec.name() + "\""));
        return new TestSuiteReport.TestCaseResult(name, false, diagnostics);
      }
      targetNodes.add(ref.transform());
    }
    for (TestElementsSpec spec : tc.expectedInputs()) {
      PlannedNode consumer = plan.node(spec.name()).orElse(null);
      if (consumer == null || consumer.inputs().size() != 1) {
        diagnostics.add(
            testError(
                name,
                "TEST_006",
                "expected_inputs requires a single-input transform \"" + spec.name() + "\""));
        return new TestSuiteReport.TestCaseResult(name, false, diagnostics);
      }
      targetNodes.add(consumer.inputs().get(0).source().transform());
    }
    if (targetNodes.isEmpty()) {
      diagnostics.add(
          testError(
              name, "TEST_011", "Test case declares neither expected_outputs nor expected_inputs"));
      return new TestSuiteReport.TestCaseResult(name, false, diagnostics);
    }

    // Reject overlapping mock_outputs / mock_inputs on the same transform
    for (TestElementsSpec mo : tc.mockOutputs()) {
      OutputRef ref = OutputRef.parse(mo.name());
      if (mockInputs.containsKey(ref.transform())) {
        diagnostics.add(
            testError(
                name,
                "TEST_012",
                "Overlapping mock_outputs and mock_inputs on \"" + ref.transform() + "\""));
        return new TestSuiteReport.TestCaseResult(name, false, diagnostics);
      }
    }

    // Trace backwards from assertion targets to mock boundaries so unreachable branches never
    // execute
    Set<String> requiredNodes =
        computeRequiredNodes(plan, targetNodes, mockOutputs.keySet(), mockInputs.keySet());

    Outcome<CompiledPipeline> compiledOutcome =
        compileOntoPipeline(plan, pipeline, mockOutputs, mockInputs, requiredNodes);
    if (compiledOutcome.isFailure()) {
      return new TestSuiteReport.TestCaseResult(name, false, compiledOutcome.diagnostics());
    }
    CompiledPipeline compiled = compiledOutcome.value().orElseThrow();

    // Attach expected_outputs assertions (schema check + PAssert multiset equality)
    for (TestElementsSpec spec : tc.expectedOutputs()) {
      OutputRef ref = OutputRef.parse(spec.name());
      CollectionContract contract = plan.outputContract(ref).orElse(null);
      Outcome<PCollection<Row>> pcOutcome = compiled.rows(ref);
      if (contract == null || pcOutcome.isFailure()) {
        diagnostics.add(
            testError(
                name,
                "TEST_005",
                "expected_outputs references unknown output \"" + spec.name() + "\""));
        return new TestSuiteReport.TestCaseResult(name, false, diagnostics);
      }
      PCollection<Row> actual = pcOutcome.value().orElseThrow();
      Schema expectedSchema = SchemaConverter.toBeamSchema(contract.schema());
      if (!verifySchema(actual.getSchema(), expectedSchema, name, spec.name(), diagnostics)) {
        return new TestSuiteReport.TestCaseResult(name, false, diagnostics);
      }
      List<Row> expectedRows =
          convertElements(spec.elements(), contract.schema(), expectedSchema, name, diagnostics);
      if (expectedRows == null) {
        return new TestSuiteReport.TestCaseResult(name, false, diagnostics);
      }
      PAssert.that(actual).containsInAnyOrder(expectedRows);
    }

    // Attach expected_inputs assertions (assert what reaches the named consumer)
    for (TestElementsSpec spec : tc.expectedInputs()) {
      PlannedNode consumer = plan.node(spec.name()).orElse(null);
      if (consumer == null || consumer.inputs().size() != 1) {
        diagnostics.add(
            testError(
                name,
                "TEST_006",
                "expected_inputs requires a single-input transform \"" + spec.name() + "\""));
        return new TestSuiteReport.TestCaseResult(name, false, diagnostics);
      }
      OutputRef producerRef = consumer.inputs().get(0).source();
      CollectionContract contract = plan.outputContract(producerRef).orElse(null);
      Outcome<PCollection<Row>> pcOutcome = compiled.rows(producerRef);
      if (contract == null || pcOutcome.isFailure()) {
        diagnostics.add(
            testError(
                name,
                "TEST_006",
                "Missing upstream collection for expected_inputs \"" + spec.name() + "\""));
        return new TestSuiteReport.TestCaseResult(name, false, diagnostics);
      }
      PCollection<Row> actual = pcOutcome.value().orElseThrow();
      Schema expectedSchema = SchemaConverter.toBeamSchema(contract.schema());
      if (!verifySchema(actual.getSchema(), expectedSchema, name, spec.name(), diagnostics)) {
        return new TestSuiteReport.TestCaseResult(name, false, diagnostics);
      }
      List<Row> expectedRows =
          convertElements(spec.elements(), contract.schema(), expectedSchema, name, diagnostics);
      if (expectedRows == null) {
        return new TestSuiteReport.TestCaseResult(name, false, diagnostics);
      }
      PAssert.that(actual).containsInAnyOrder(expectedRows);
    }

    try {
      PipelineResult.State state = pipeline.run().waitUntilFinish();
      if (state != PipelineResult.State.DONE) {
        diagnostics.add(testError(name, "TEST_007", "Test pipeline finished in state " + state));
        return new TestSuiteReport.TestCaseResult(name, false, diagnostics);
      }
      return new TestSuiteReport.TestCaseResult(name, true, List.of());
    } catch (RuntimeException | AssertionError ex) {
      String msg = ex.getCause() != null ? ex.getCause().getMessage() : ex.getMessage();
      diagnostics.add(testError(name, "TEST_008", "Assertion failed: " + msg));
      return new TestSuiteReport.TestCaseResult(name, false, diagnostics);
    }
  }

  private static Set<String> computeRequiredNodes(
      ExecutionPlan plan,
      Set<String> targetNodes,
      Set<OutputRef> mockedOutputs,
      Set<String> mockedInputs) {
    Set<String> required = new LinkedHashSet<>();
    java.util.ArrayDeque<String> stack = new java.util.ArrayDeque<>(targetNodes);
    while (!stack.isEmpty()) {
      String id = stack.pop();
      if (!required.add(id)) {
        continue;
      }
      PlannedNode node = plan.node(id).orElse(null);
      if (node == null) {
        continue;
      }
      boolean allOutputsMocked =
          !node.outputs().isEmpty()
              && node.outputs().keySet().stream()
                  .allMatch(
                      port ->
                          mockedOutputs.contains(
                              OutputRef.MAIN.equals(port)
                                  ? OutputRef.main(node.nodeId())
                                  : OutputRef.of(node.nodeId(), port)));
      if (allOutputsMocked || mockedInputs.contains(id)) {
        continue;
      }
      for (PlannedEdge edge : node.inputs()) {
        String upstreamId = edge.source().transform();
        OutputRef upstreamRef = edge.source();
        boolean upstreamMocked =
            mockedOutputs.contains(upstreamRef)
                || (upstreamRef.isMain()
                    && mockedOutputs.contains(OutputRef.of(upstreamId, OutputRef.MAIN)));
        if (!upstreamMocked) {
          stack.push(upstreamId);
        }
      }
    }
    return required;
  }

  private Outcome<CompiledPipeline> compileOntoPipeline(
      ExecutionPlan plan,
      Pipeline pipeline,
      Map<OutputRef, PCollection<Row>> mockOutputs,
      Map<String, PCollection<Row>> mockInputs,
      Set<String> requiredNodes) {

    Map<OutputRef, PCollection<Row>> produced = new LinkedHashMap<>(mockOutputs);
    var bindings = yaml.compiler().bindings();

    for (PlannedNode node : plan.nodes()) {
      if (!requiredNodes.contains(node.nodeId())) {
        continue;
      }
      boolean allMocked =
          !node.outputs().isEmpty()
              && node.outputs().keySet().stream()
                  .allMatch(
                      port ->
                          produced.containsKey(
                              OutputRef.MAIN.equals(port)
                                  ? OutputRef.main(node.nodeId())
                                  : OutputRef.of(node.nodeId(), port)));
      if (allMocked) {
        continue;
      }
      var binding = bindings.get(node.type());
      if (binding == null) {
        return Outcome.failure(
            Diagnostic.error(
                "BIND_001", node.origin(), "No binding registered for \"" + node.type() + "\""));
      }
      Map<String, PCollection<Row>> nodeInputs = new LinkedHashMap<>();
      if (mockInputs.containsKey(node.nodeId())) {
        nodeInputs.put("input", mockInputs.get(node.nodeId()));
      } else {
        for (PlannedEdge edge : node.inputs()) {
          PCollection<Row> pc = produced.get(edge.source());
          if (pc == null && edge.source().isMain()) {
            pc = produced.get(OutputRef.of(edge.source().transform(), OutputRef.MAIN));
          }
          if (pc == null) {
            return Outcome.failure(
                Diagnostic.error(
                    "BIND_003", node.origin(), "Missing input \"" + edge.source().format() + "\""));
          }
          nodeInputs.put(edge.inputPort(), pc);
        }
      }
      Map<String, PCollection<Row>> out = binding.apply(pipeline, node, nodeInputs);
      out.forEach(
          (port, pc) ->
              produced.put(
                  OutputRef.MAIN.equals(port)
                      ? OutputRef.main(node.nodeId())
                      : OutputRef.of(node.nodeId(), port),
                  pc));
    }
    return Outcome.success(new CompiledPipeline(plan, pipeline, produced));
  }

  private static boolean verifySchema(
      Schema actual,
      Schema expected,
      String testName,
      String target,
      List<Diagnostic> diagnostics) {
    if (!actual.getFieldNames().equals(expected.getFieldNames())) {
      diagnostics.add(
          testError(
              testName,
              "TEST_009",
              "Schema field mismatch on \""
                  + target
                  + "\": expected "
                  + expected.getFieldNames()
                  + " but got "
                  + actual.getFieldNames()));
      return false;
    }
    for (int i = 0; i < expected.getFieldCount(); i++) {
      Schema.Field ef = expected.getField(i);
      Schema.Field af = actual.getField(i);
      if (!ef.getType().getTypeName().equals(af.getType().getTypeName())) {
        diagnostics.add(
            testError(
                testName,
                "TEST_009",
                "Field type mismatch for \""
                    + ef.getName()
                    + "\" on \""
                    + target
                    + "\": expected "
                    + ef.getType().getTypeName()
                    + " but got "
                    + af.getType().getTypeName()));
        return false;
      }
    }
    return true;
  }

  private static List<Row> convertElements(
      List<JsonNode> elements,
      RowContract contract,
      Schema schema,
      String testName,
      List<Diagnostic> diagnostics) {
    List<Row> rows = new ArrayList<>(elements.size());
    for (int i = 0; i < elements.size(); i++) {
      try {
        rows.add(SchemaConverter.jsonToRow(elements.get(i), contract, schema));
      } catch (RuntimeException ex) {
        diagnostics.add(
            testError(
                testName,
                "TEST_010",
                "Invalid test element at index " + i + ": " + ex.getMessage()));
        return null;
      }
    }
    return rows;
  }

  private static Diagnostic testError(String testName, String code, String message) {
    return Diagnostic.error(
        code, Origin.unknown(SourceId.programmatic("test:" + testName), "$"), message);
  }
}
