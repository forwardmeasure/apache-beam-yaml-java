package org.apache.beam.sdk.extensions.yaml.frontend;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.CompiledPipeline;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.CoreBindings;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.NodeBinding;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.PipelineCompiler;
import org.apache.beam.sdk.extensions.yaml.frontend.model.Document;
import org.apache.beam.sdk.extensions.yaml.frontend.model.meta.Outcome;
import org.apache.beam.sdk.extensions.yaml.frontend.parser.InputPolicy;
import org.apache.beam.sdk.extensions.yaml.frontend.parser.ParsedDocument;
import org.apache.beam.sdk.extensions.yaml.frontend.parser.Source;
import org.apache.beam.sdk.extensions.yaml.frontend.parser.YamlEmitter;
import org.apache.beam.sdk.extensions.yaml.frontend.parser.YamlParser;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.BindingCatalogue;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.ExecutionPlan;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.PipelinePlanner;
import org.apache.beam.sdk.options.PipelineOptions;

/**
 * Primary public entry point for the standalone pure-Java Apache Beam YAML frontend.
 *
 * <p>Immutable and thread-safe. Each call to {@link #compile(ExecutionPlan, PipelineOptions)}
 * creates a fresh Apache Beam {@code Pipeline}; never caches live pipelines or credentials.
 */
public final class BeamYaml {

  private final YamlParser parser;
  private final YamlEmitter emitter;
  private final PipelinePlanner planner;
  private final PipelineCompiler compiler;

  private BeamYaml(
      InputPolicy inputPolicy,
      String profile,
      Map<String, NodeBinding> bindings) {
    this.parser = new YamlParser(inputPolicy);
    this.emitter = new YamlEmitter();
    Map<String, org.apache.beam.sdk.extensions.yaml.frontend.planning.BindingDescriptor> descriptors =
        new LinkedHashMap<>();
    bindings.forEach((k, v) -> descriptors.put(k, v.descriptor()));
    this.planner = new PipelinePlanner(new BindingCatalogue(profile, descriptors));
    this.compiler = new PipelineCompiler(bindings);
  }

  public static BeamYaml standard() {
    return builder().withStandardBindings().build();
  }

  public static Builder builder() {
    return new Builder();
  }

  public Outcome<ParsedDocument> parse(Source source) {
    return parser.parse(source);
  }

  public Outcome<String> emit(Document document) {
    return emitter.emit(document);
  }

  public Outcome<ExecutionPlan> plan(ParsedDocument parsedDocument) {
    Objects.requireNonNull(parsedDocument, "parsedDocument");
    return planner.plan(parsedDocument.document(), parsedDocument.sourceMap());
  }

  public Outcome<ExecutionPlan> plan(Document document) {
    return planner.plan(document);
  }

  public Outcome<CompiledPipeline> compile(ExecutionPlan plan, PipelineOptions options) {
    return compiler.compile(plan, options);
  }

  public BindingCatalogue catalogue() {
    return planner.catalogue();
  }

  public PipelineCompiler compiler() {
    return compiler;
  }

  public static final class Builder {
    private InputPolicy inputPolicy = InputPolicy.strict();
    private String profile = "beam-yaml-java-2.78.0-v1";
    private final Map<String, NodeBinding> bindings = new LinkedHashMap<>();

    public Builder inputPolicy(InputPolicy inputPolicy) {
      this.inputPolicy = Objects.requireNonNull(inputPolicy, "inputPolicy");
      return this;
    }

    public Builder profile(String profile) {
      this.profile = Objects.requireNonNull(profile, "profile");
      return this;
    }

    public Builder withStandardBindings() {
      CoreBindings.standard().values().forEach(this::register);
      return this;
    }

    public Builder register(NodeBinding binding) {
      Objects.requireNonNull(binding, "binding");
      String yamlType = binding.descriptor().yamlType();
      if (bindings.containsKey(yamlType)) {
        throw new IllegalArgumentException(
            "Duplicate binding registration for YAML type: " + yamlType);
      }
      bindings.put(yamlType, binding);
      return this;
    }

    public BeamYaml build() {
      return new BeamYaml(inputPolicy, profile, bindings);
    }
  }
}
