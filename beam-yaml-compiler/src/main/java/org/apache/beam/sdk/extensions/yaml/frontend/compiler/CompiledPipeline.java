package org.apache.beam.sdk.extensions.yaml.frontend.compiler;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.extensions.yaml.frontend.model.OutputRef;
import org.apache.beam.sdk.extensions.yaml.frontend.model.meta.Diagnostic;
import org.apache.beam.sdk.extensions.yaml.frontend.model.meta.Origin;
import org.apache.beam.sdk.extensions.yaml.frontend.model.meta.Outcome;
import org.apache.beam.sdk.extensions.yaml.frontend.model.meta.SourceId;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.ExecutionPlan;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.Row;

/**
 * Ephemeral compiled Apache Beam Java {@link Pipeline} built from an immutable {@link
 * ExecutionPlan}.
 *
 * <p>Callers must explicitly invoke {@code compiled.pipeline().run()}. Never cache or share a live
 * {@code CompiledPipeline} across submissions.
 */
public final class CompiledPipeline {
  private final ExecutionPlan plan;
  private final Pipeline pipeline;
  private final Map<OutputRef, PCollection<Row>> outputs;

  public CompiledPipeline(
      ExecutionPlan plan, Pipeline pipeline, Map<OutputRef, PCollection<Row>> outputs) {
    this.plan = Objects.requireNonNull(plan, "plan");
    this.pipeline = Objects.requireNonNull(pipeline, "pipeline");
    this.outputs = Collections.unmodifiableMap(new LinkedHashMap<>(outputs));
  }

  public ExecutionPlan plan() {
    return plan;
  }

  public Pipeline pipeline() {
    return pipeline;
  }

  public Map<OutputRef, PCollection<Row>> outputs() {
    return outputs;
  }

  public Outcome<PCollection<Row>> rows(OutputRef ref) {
    Objects.requireNonNull(ref, "ref");
    PCollection<Row> direct = outputs.get(ref);
    if (direct != null) {
      return Outcome.success(direct);
    }
    if (ref.isMain()) {
      PCollection<Row> main = outputs.get(OutputRef.of(ref.transform(), OutputRef.MAIN));
      if (main != null) {
        return Outcome.success(main);
      }
    }
    return Outcome.failure(
        Diagnostic.error(
            "BIND_004",
            Origin.unknown(SourceId.programmatic("compiled-pipeline"), ref.format()),
            "Output \"" + ref.format() + "\" is not exposed by the compiled pipeline",
            "Available outputs: "
                + outputs.keySet().stream().map(OutputRef::format).sorted().toList()));
  }
}
