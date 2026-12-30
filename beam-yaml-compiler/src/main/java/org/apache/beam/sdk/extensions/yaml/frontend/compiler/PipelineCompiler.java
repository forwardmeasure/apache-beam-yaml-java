package org.apache.beam.sdk.extensions.yaml.frontend.compiler;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.extensions.yaml.frontend.model.OutputRef;
import org.apache.beam.sdk.extensions.yaml.frontend.model.meta.Diagnostic;
import org.apache.beam.sdk.extensions.yaml.frontend.model.meta.Outcome;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.CollectionContract;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.ExecutionPlan;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.PlannedEdge;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.PlannedNode;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.Row;

/**
 * Lowers an immutable {@link ExecutionPlan} into a fresh Apache Beam Java {@link Pipeline}.
 *
 * <p>Never submits a job. If compilation fails partway through, the partially built pipeline is
 * discarded and the unchanged {@link ExecutionPlan} may be compiled again.
 */
public final class PipelineCompiler {

  private final Map<String, NodeBinding> bindings;

  public PipelineCompiler() {
    this(CoreBindings.standard());
  }

  public PipelineCompiler(Map<String, NodeBinding> bindings) {
    this.bindings = Collections.unmodifiableMap(new LinkedHashMap<>(bindings));
  }

  public Map<String, NodeBinding> bindings() {
    return bindings;
  }

  public Outcome<CompiledPipeline> compile(ExecutionPlan plan, PipelineOptions options) {
    return compile(plan, options, Map.of(), Map.of());
  }

  /**
   * Compiles a plan with optional test replacement hooks ({@code mockOutputs} replace a producer
   * output before calling the node binding; {@code mockInputs} inject input collections directly).
   */
  public Outcome<CompiledPipeline> compile(
      ExecutionPlan plan,
      PipelineOptions options,
      Map<OutputRef, PCollection<Row>> mockOutputs,
      Map<String, PCollection<Row>> mockInputs) {

    Objects.requireNonNull(plan, "plan");
    Objects.requireNonNull(options, "options");

    Pipeline pipeline = Pipeline.create(options);
    Map<OutputRef, PCollection<Row>> produced = new LinkedHashMap<>(mockOutputs);
    List<Diagnostic> diagnostics = new ArrayList<>();

    for (PlannedNode node : plan.nodes()) {
      // If every output of this node is mocked, skip executing it completely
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

      NodeBinding binding = bindings.get(node.type());
      if (binding == null) {
        diagnostics.add(
            Diagnostic.error(
                "BIND_001",
                node.origin(),
                "No runtime binding registered for transform type \"" + node.type() + "\""));
        return Outcome.failure(diagnostics);
      }

      if (!binding.descriptor().bindingId().equals(node.bindingId())
          || !binding.descriptor().version().equals(node.bindingVersion())) {
        diagnostics.add(
            Diagnostic.error(
                "BIND_002",
                node.origin(),
                "Binding mismatch for \""
                    + node.nodeId()
                    + "\": plan expects "
                    + node.bindingId()
                    + "@"
                    + node.bindingVersion()
                    + " but compiler has "
                    + binding.descriptor().bindingId()
                    + "@"
                    + binding.descriptor().version()));
        return Outcome.failure(diagnostics);
      }

      Map<String, PCollection<Row>> nodeInputs = new LinkedHashMap<>();
      if (mockInputs.containsKey(node.nodeId())) {
        nodeInputs.put("input", mockInputs.get(node.nodeId()));
      } else {
        for (PlannedEdge edge : node.inputs()) {
          PCollection<Row> pc = resolveProduced(produced, edge.source());
          if (pc == null) {
            diagnostics.add(
                Diagnostic.error(
                    "BIND_003",
                    node.origin(),
                    "Missing compiled input collection \""
                        + edge.source().format()
                        + "\" for node \""
                        + node.nodeId()
                        + "\""));
            return Outcome.failure(diagnostics);
          }
          nodeInputs.put(edge.inputPort(), pc);
        }
      }

      Map<String, PCollection<Row>> nodeOutputs;
      try {
        nodeOutputs = binding.apply(pipeline, node, nodeInputs);
      } catch (RuntimeException ex) {
        diagnostics.add(
            Diagnostic.error(
                "BIND_005",
                node.origin(),
                "Failed to compile transform \""
                    + node.nodeId()
                    + "\" ("
                    + node.type()
                    + "): "
                    + ex.getMessage()));
        return Outcome.failure(diagnostics);
      }

      // Verify declared output contracts against actual SDK collections
      for (Map.Entry<String, CollectionContract> expectedEntry : node.outputs().entrySet()) {
        String port = expectedEntry.getKey();
        PCollection<Row> actual = nodeOutputs.get(port);
        if (actual == null) {
          diagnostics.add(
              Diagnostic.error(
                  "BIND_006",
                  node.origin(),
                  "Binding \""
                      + binding.descriptor().bindingId()
                      + "\" did not produce expected output port \""
                      + port
                      + "\""));
          return Outcome.failure(diagnostics);
        }
        Schema expectedSchema = SchemaConverter.toBeamSchema(expectedEntry.getValue().schema());
        if (!actual.getSchema().getFieldNames().equals(expectedSchema.getFieldNames())) {
          diagnostics.add(
              Diagnostic.error(
                  "BIND_007",
                  node.origin(),
                  "Compiled schema mismatch on \"" + node.nodeId() + "." + port + "\"",
                  "Expected fields "
                      + expectedSchema.getFieldNames()
                      + " but SDK produced "
                      + actual.getSchema().getFieldNames()));
          return Outcome.failure(diagnostics);
        }
        OutputRef ref =
            OutputRef.MAIN.equals(port)
                ? OutputRef.main(node.nodeId())
                : OutputRef.of(node.nodeId(), port);
        produced.put(ref, actual);
      }
    }

    return Outcome.success(new CompiledPipeline(plan, pipeline, produced));
  }

  private static PCollection<Row> resolveProduced(
      Map<OutputRef, PCollection<Row>> produced, OutputRef ref) {
    PCollection<Row> direct = produced.get(ref);
    if (direct != null) {
      return direct;
    }
    if (ref.isMain()) {
      return produced.get(OutputRef.of(ref.transform(), OutputRef.MAIN));
    }
    return null;
  }
}
