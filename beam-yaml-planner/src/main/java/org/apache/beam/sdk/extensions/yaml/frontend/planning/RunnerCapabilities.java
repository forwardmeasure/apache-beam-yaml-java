package org.apache.beam.sdk.extensions.yaml.frontend.planning;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import org.apache.beam.sdk.extensions.yaml.frontend.model.meta.Diagnostic;
import org.apache.beam.sdk.extensions.yaml.frontend.model.meta.Outcome;

/**
 * Pure-Java runner capability validator for {@link ExecutionPlan}s targeting Apache Beam 2.78.0
 * runners.
 *
 * <p>Validations never silently downgrade a pipeline or rewrite runner modes; unsupported
 * combinations return structured {@link Diagnostic} errors under the {@code RUNNER} family ({@code
 * RUNNER_001}, {@code RUNNER_002}).
 */
public final class RunnerCapabilities {

  private RunnerCapabilities() {}

  /**
   * Validates that {@code plan} is compatible with {@code runner}.
   *
   * @return immutable list of {@link Diagnostic} errors (empty when compatible), sorted in
   *     canonical diagnostic order
   */
  public static List<Diagnostic> validate(BeamRunner runner, ExecutionPlan plan) {
    Objects.requireNonNull(runner, "runner");
    Objects.requireNonNull(plan, "plan");

    List<Diagnostic> diagnostics = new ArrayList<>();
    for (PlannedNode node : plan.nodes()) {
      for (Map.Entry<String, CollectionContract> entry : node.outputs().entrySet()) {
        String outputName = entry.getKey();
        Boundedness boundedness = entry.getValue().boundedness();
        if (boundedness == Boundedness.UNBOUNDED && !runner.supportsUnbounded()) {
          diagnostics.add(
              Diagnostic.error(
                  "RUNNER_001",
                  node.origin(),
                  "Runner '"
                      + runner.runnerSimpleName()
                      + "' does not support UNBOUNDED output '"
                      + outputName
                      + "' from node '"
                      + node.nodeId()
                      + "' ("
                      + node.type()
                      + ").",
                  "SparkRunner is verified for BOUNDED batch pipelines only. For ReadFromKafka,"
                      + " specify 'bounded_to_latest_offsets: true' or explicit exclusive"
                      + " 'stop_offsets', or target FlinkRunner for unbounded streaming."));
        } else if (boundedness == Boundedness.BOUNDED && !runner.supportsBounded()) {
          diagnostics.add(
              Diagnostic.error(
                  "RUNNER_002",
                  node.origin(),
                  "Runner '"
                      + runner.runnerSimpleName()
                      + "' does not support BOUNDED output '"
                      + outputName
                      + "' from node '"
                      + node.nodeId()
                      + "' ("
                      + node.type()
                      + ")."));
        }
      }
    }
    return diagnostics.stream().sorted(Diagnostic.CANONICAL_ORDER).toList();
  }

  /** Returns {@code true} if {@link #validate(BeamRunner, ExecutionPlan)} produces no errors. */
  public static boolean supports(BeamRunner runner, ExecutionPlan plan) {
    return validate(runner, plan).isEmpty();
  }

  /**
   * Returns {@link Outcome#success(Object)} carrying {@code plan} if compatible, or {@link
   * Outcome#failure(List)} with all structured {@code RUNNER_*} diagnostics.
   */
  public static Outcome<ExecutionPlan> requireCompatible(BeamRunner runner, ExecutionPlan plan) {
    List<Diagnostic> diagnostics = validate(runner, plan);
    return diagnostics.isEmpty() ? Outcome.success(plan) : Outcome.failure(diagnostics);
  }
}
