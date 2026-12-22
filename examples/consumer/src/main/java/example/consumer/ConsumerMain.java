package example.consumer;

import java.nio.file.Path;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.extensions.yaml.frontend.BeamYaml;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.CompiledPipeline;
import org.apache.beam.sdk.extensions.yaml.frontend.model.OutputRef;
import org.apache.beam.sdk.extensions.yaml.frontend.parser.ParsedDocument;
import org.apache.beam.sdk.extensions.yaml.frontend.parser.Source;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.ExecutionPlan;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.Row;

/** Minimal standalone consumer importing only {@code beam-yaml-bom} + {@code beam-yaml-java}. */
public final class ConsumerMain {
  public static void main(String[] args) {
    BeamYaml yaml = BeamYaml.standard();
    ParsedDocument document = yaml.parse(Source.path(Path.of(args[0]))).orThrow();
    ExecutionPlan plan = yaml.plan(document).orThrow();
    CompiledPipeline compiled = yaml.compile(plan, PipelineOptionsFactory.create()).orThrow();
    PCollection<Row> projected = compiled.rows(OutputRef.main("Project")).orThrow();
    System.out.println("Compiled schema: " + projected.getSchema().getFieldNames());
    PipelineResult.State state = compiled.pipeline().run().waitUntilFinish();
    if (state != PipelineResult.State.DONE) {
      throw new IllegalStateException("Unexpected pipeline state: " + state);
    }
  }
}
