package org.apache.beam.sdk.extensions.yaml.frontend.io.files;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.CompiledPipeline;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.CoreBindings;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.NodeBinding;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.PipelineCompiler;
import org.apache.beam.sdk.extensions.yaml.frontend.model.Document;
import org.apache.beam.sdk.extensions.yaml.frontend.model.meta.Outcome;
import org.apache.beam.sdk.extensions.yaml.frontend.parser.YamlParser;
import org.apache.beam.sdk.extensions.yaml.frontend.parser.Source;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.BindingCatalogue;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.ExecutionPlan;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.PipelinePlanner;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class FileBindingsTest {

  @TempDir Path tempDir;

  @Test
  void readsFiltersAndWritesCsvEndToEndAndEnforcesPathAllowlist() throws IOException {
    Path input = tempDir.resolve("customers.csv");
    Files.writeString(input, "001,GB\n002,CA\n002,CA\n003,US\n");
    Path outputPrefix = tempDir.resolve("out/result");

    String yaml = """
        pipeline:
          transforms:
            - type: ReadFromText
              name: ReadCsv
              config:
                path: "%s"
                format: csv
                schema:
                  customer_id: STRING
                  country: STRING
            - type: Filter
              name: KeepGbCa
              input: ReadCsv
              config:
                keep: "country == 'GB' || country == 'CA'"
            - type: MapToFields
              name: Project
              input: KeepGbCa
              config:
                fields:
                  id: customer_id
                  jurisdiction: country
            - type: WriteToText
              name: WriteCsv
              input: Project
              config:
                path: "%s"
                format: csv
                file_name_suffix: .csv
                num_shards: 1
        """.formatted(input, outputPrefix);

    Document doc = new YamlParser().parse(Source.text(yaml, "files.yaml")).orThrow().document();
    java.util.Map<String, NodeBinding> bindings = new java.util.LinkedHashMap<>(CoreBindings.standard());
    bindings.putAll(FileBindings.all(tempDir));
    BindingCatalogue cat = BindingCatalogue.standard();
    for (NodeBinding nb : FileBindings.all(tempDir).values()) {
      cat = cat.with(nb.descriptor());
    }

    ExecutionPlan plan = new PipelinePlanner(cat).plan(doc).orThrow();
    CompiledPipeline compiled =
        new PipelineCompiler(bindings).compile(plan, PipelineOptionsFactory.create()).orThrow();
    assertEquals(PipelineResult.State.DONE, compiled.pipeline().run().waitUntilFinish());

    Path written = tempDir.resolve("out/result-00000-of-00001.csv");
    assertTrue(Files.exists(written));
    List<String> lines = Files.readAllLines(written).stream().sorted().toList();
    assertEquals(List.of("001,GB", "002,CA", "002,CA"), lines);

    // Verify traversal outside allowlist is rejected
    Path escaped = tempDir.resolve("../evil.csv");
    String badYaml = """
        pipeline:
          transforms:
            - type: ReadFromText
              name: BadRead
              config:
                path: "%s"
        """.formatted(escaped);
    Document badDoc = new YamlParser().parse(Source.text(badYaml, "bad.yaml")).orThrow().document();
    ExecutionPlan badPlan = new PipelinePlanner(cat).plan(badDoc).orThrow();
    Outcome<CompiledPipeline> badCompiled =
        new PipelineCompiler(bindings).compile(badPlan, PipelineOptionsFactory.create());
    assertTrue(badCompiled.isFailure());
    assertTrue(badCompiled.errors().get(0).message().contains("escapes allowed root"));
  }
}
