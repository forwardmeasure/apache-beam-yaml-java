package org.apache.beam.sdk.extensions.yaml.frontend.sql;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.extensions.sql.BeamSqlUdf;
import org.apache.beam.sdk.extensions.sql.meta.provider.UdfUdafProvider;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.CompiledPipeline;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.CoreBindings;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.NodeBinding;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.PipelineCompiler;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.RowsAsJson;
import org.apache.beam.sdk.extensions.yaml.frontend.model.OutputRef;
import org.apache.beam.sdk.extensions.yaml.frontend.model.meta.Diagnostic;
import org.apache.beam.sdk.extensions.yaml.frontend.model.meta.Outcome;
import org.apache.beam.sdk.extensions.yaml.frontend.parser.Source;
import org.apache.beam.sdk.extensions.yaml.frontend.parser.YamlParser;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.BindingCatalogue;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.ExecutionPlan;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.FieldContract;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.FieldType;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.PipelinePlanner;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.PlannedNode;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.RowContract;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.TypeDescriptors;
import org.junit.jupiter.api.Test;

/** The Sql step: planned, compiled and run on the direct runner. Data is synthetic. */
class SqlBindingsTest {

  /** Splits a list on a separator, keeping every non-blank part. */
  public static final class SplitValues implements BeamSqlUdf {
    public static List<String> eval(String value, String separator) {
      return SqlConformanceCases.SplitList.eval(value, separator);
    }
  }

  /** Converted and unconverted parts, as the design's functions return them. */
  public static final class Countries implements BeamSqlUdf {
    public static Map<String, List<String>> eval(String value) {
      return SqlConformanceCases.CountriesMap.eval(value);
    }
  }

  /** Throws on a negative count: an unexpected failure, which must reach the error output. */
  public static final class StrictCount implements BeamSqlUdf {
    public static Long eval(String value) {
      return SqlConformanceCases.StrictCount.eval(value);
    }
  }

  private static final class TestPack implements UdfUdafProvider {
    @Override
    public Map<String, Class<? extends BeamSqlUdf>> getBeamSqlUdfs() {
      Map<String, Class<? extends BeamSqlUdf>> out = new LinkedHashMap<>();
      out.put("split_values", SplitValues.class);
      out.put("countries_of", Countries.class);
      out.put("strict_count", StrictCount.class);
      return out;
    }
  }

  private static final FunctionPacks PACKS =
      FunctionPacks.none().with("test.core@1", new TestPack());

  private static final String PIPELINE =
      """
      pipeline:
        transforms:
          - type: Create
            name: People
            config:
              elements:
                - {uid: "1", aliases: "Al; Bo", citizenship: "France;Atlantis", n: "3"}
                - {uid: "2", aliases: "", citizenship: "Germany", n: "-1"}
                - {uid: "3", aliases: "Cy", citizenship: "", n: "7"}
          - type: Sql
            name: ToDocuments
            input: {people: People}
            config:
              functions: [test.core@1]
              query: |
                SELECT people.uid AS uid,
                       split_values(people.aliases, ';') AS aliases,
                       countries_of(people.citizenship) AS nationality,
                       strict_count(people.n) AS n
                FROM people
              error_handling: {output: failed}
      """;

  private static BindingCatalogue catalogue() {
    return SqlBindings.register(BindingCatalogue.standard(), PACKS);
  }

  private static ExecutionPlan plan(String yaml) {
    var doc = new YamlParser().parse(Source.text(yaml, "sql-test.yaml")).orThrow().document();
    return new PipelinePlanner(catalogue()).plan(doc).orThrow();
  }

  @Test
  void thePlanKnowsTheQuerysColumnsBeforeAnythingRuns() {
    ExecutionPlan plan = plan(PIPELINE);
    PlannedNode sql =
        plan.nodes().stream().filter(n -> n.type().equals("Sql")).findFirst().orElseThrow();
    RowContract main = sql.outputs().get("main").schema();
    assertEquals(List.of("uid", "aliases", "nationality", "n"), main.fieldNames());
    FieldContract aliases = main.field("aliases").orElseThrow();
    assertEquals(FieldType.ARRAY, aliases.type());
    assertEquals(FieldType.STRING, aliases.elementType());
    FieldContract nationality = main.field("nationality").orElseThrow();
    assertEquals(FieldType.MAP, nationality.type());
    assertEquals(FieldType.ARRAY, nationality.item().type());
    assertEquals(
        List.of("failed_record", "error_message"),
        sql.outputs().get("failed").schema().fieldNames());
  }

  @Test
  void rowsAreConvertedAndAFailingRowReachesTheErrorOutput() {
    ExecutionPlan plan = plan(PIPELINE);
    Map<String, NodeBinding> bindings = new LinkedHashMap<>(CoreBindings.standard());
    bindings.put(SqlBindings.YAML_TYPE, SqlBindings.binding(PACKS));
    CompiledPipeline compiled =
        new PipelineCompiler(bindings).compile(plan, PipelineOptionsFactory.create()).orThrow();
    Pipeline p = compiled.pipeline();
    PCollection<Row> docs = compiled.outputs().get(OutputRef.main("ToDocuments"));
    PCollection<Row> failed = compiled.outputs().get(OutputRef.of("ToDocuments", "failed"));

    PAssert.that(
            docs.apply(
                "DocText", MapElements.into(TypeDescriptors.strings()).via(RowsAsJson::toJsonText)))
        .satisfies(
            rows -> {
              List<String> sorted = new ArrayList<>();
              rows.forEach(sorted::add);
              sorted.sort(Comparator.naturalOrder());
              assertEquals(2, sorted.size(), () -> "documents: " + sorted);
              assertEquals(
                  "{\"uid\":\"1\",\"aliases\":[\"Al\",\"Bo\"],"
                      + "\"nationality\":{\"codes\":[\"FR\"],\"unresolved\":[\"Atlantis\"]},"
                      + "\"n\":3}",
                  sorted.get(0));
              assertEquals(
                  "{\"uid\":\"3\",\"aliases\":[\"Cy\"],"
                      + "\"nationality\":{\"codes\":[],\"unresolved\":[]},\"n\":7}",
                  sorted.get(1));
              return null;
            });
    PAssert.that(
            failed.apply(
                "FailedText",
                MapElements.into(TypeDescriptors.strings())
                    .via(r -> r.getString("failed_record") + " | " + r.getString("error_message"))))
        .satisfies(
            rows -> {
              List<String> all = new ArrayList<>();
              rows.forEach(all::add);
              assertEquals(1, all.size(), () -> "failed: " + all);
              assertTrue(all.get(0).contains("\"uid\":\"2\""), all.get(0));
              assertTrue(all.get(0).contains("negative_count"), all.get(0));
              return null;
            });
    p.run().waitUntilFinish();
  }

  @Test
  void aQueryThatDoesNotPlanIsRefusedWithItsReason() {
    String broken = PIPELINE.replace("people.aliases", "people.no_such_column");
    var doc = new YamlParser().parse(Source.text(broken, "broken.yaml")).orThrow().document();
    Outcome<ExecutionPlan> outcome = new PipelinePlanner(catalogue()).plan(doc);
    assertTrue(outcome.isFailure(), "a broken query must not plan");
    String messages =
        outcome.diagnostics().stream().map(Diagnostic::message).reduce("", (a, b) -> a + b);
    assertTrue(
        messages.contains("NO_SUCH_COLUMN") || messages.contains("no_such_column"), messages);
  }

  @Test
  void anUnknownPackOrConfigKeyIsRefused() {
    String unknownPack = PIPELINE.replace("[test.core@1]", "[test.core@2]");
    var doc = new YamlParser().parse(Source.text(unknownPack, "pack.yaml")).orThrow().document();
    Outcome<ExecutionPlan> outcome = new PipelinePlanner(catalogue()).plan(doc);
    assertTrue(outcome.isFailure());
    assertTrue(
        outcome.diagnostics().get(0).message().contains("test.core@2"),
        outcome.diagnostics().get(0).message());

    String unknownKey = PIPELINE.replace("functions:", "functionz:");
    var doc2 = new YamlParser().parse(Source.text(unknownKey, "key.yaml")).orThrow().document();
    Outcome<ExecutionPlan> outcome2 = new PipelinePlanner(catalogue()).plan(doc2);
    assertTrue(outcome2.isFailure());
    assertTrue(
        outcome2.diagnostics().get(0).message().contains("functionz"),
        outcome2.diagnostics().get(0).message());
  }
}
