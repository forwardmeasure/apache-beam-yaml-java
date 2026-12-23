package org.apache.beam.sdk.extensions.yaml.frontend.compiler;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.List;
import java.util.Map;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.internal.SchemaTransformAdapter;
import org.apache.beam.sdk.extensions.yaml.frontend.model.Document;
import org.apache.beam.sdk.extensions.yaml.frontend.model.InputSpec;
import org.apache.beam.sdk.extensions.yaml.frontend.model.OutputRef;
import org.apache.beam.sdk.extensions.yaml.frontend.model.PipelineSpec;
import org.apache.beam.sdk.extensions.yaml.frontend.model.TransformSpec;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.ExecutionPlan;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.PipelinePlanner;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.transforms.SchemaTransform;
import org.apache.beam.sdk.schemas.transforms.SchemaTransformProvider;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.testing.TestStream;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionRowTuple;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.TimestampedValue;
import org.joda.time.Duration;
import org.joda.time.Instant;
import org.junit.jupiter.api.Test;

/**
 * Verifies finite operators (Filter, Partition, Explode, Combine, Join), SchemaTransformAdapter
 * isolation, and deterministic Section 10 streaming watermark behavior using Beam {@link
 * TestStream} (zero wall-clock sleeps, zero Mockito).
 */
class OperatorsAndStreamingTest {

  private static final ObjectMapper JSON =
      org.apache.beam.sdk.extensions.yaml.frontend.model.BeamJson.mapper();
  private final PipelinePlanner planner = new PipelinePlanner();
  private final PipelineCompiler compiler = new PipelineCompiler();

  @Test
  void executesFilterExplodeCombineAndFlatten() {
    ObjectNode createCfg = JSON.createObjectNode();
    ArrayNode elems = createCfg.putArray("elements");
    ObjectNode r1 = elems.addObject().put("country", "GB").put("amount", 10);
    r1.putArray("tags").add("a").add("b");
    ObjectNode r2 = elems.addObject().put("country", "GB").put("amount", 20);
    r2.putArray("tags").add("b");
    ObjectNode r3 = elems.addObject().put("country", "US").put("amount", 5);
    r3.putArray("tags").add("c");

    TransformSpec src = tx("Create", "Orders", null, createCfg);

    ObjectNode filterCfg = JSON.createObjectNode().put("keep", "country == 'GB' && amount >= 10");
    TransformSpec flt = tx("Filter", "GbOrders", single("Orders"), filterCfg);

    ObjectNode expCfg = JSON.createObjectNode();
    expCfg.putArray("fields").add("tags");
    TransformSpec exp = tx("Explode", "ByTag", single("GbOrders"), expCfg);

    ObjectNode cmbCfg = JSON.createObjectNode();
    cmbCfg.putArray("group_by").add("country");
    cmbCfg.putObject("combine").putObject("total").put("fn", "sum").put("value", "amount");
    cmbCfg.path("combine").withObject("/rows").put("fn", "count");
    TransformSpec cmb = tx("Combine", "Totals", single("GbOrders"), cmbCfg);

    Document doc =
        new Document(
            new PipelineSpec(
                "composite", null, null, List.of(src, flt, exp, cmb), List.of(), null, null),
            List.of(),
            null,
            List.of());
    ExecutionPlan plan = planner.plan(doc).orThrow();
    CompiledPipeline compiled = compiler.compile(plan, PipelineOptionsFactory.create()).orThrow();

    PCollection<Row> totals = compiled.rows(OutputRef.main("Totals")).orThrow();
    Schema totalsSchema =
        Schema.builder()
            .addStringField("country")
            .addInt64Field("total")
            .addInt64Field("rows")
            .build();
    PAssert.that(totals)
        .containsInAnyOrder(Row.withSchema(totalsSchema).addValues("GB", 30L, 2L).build());

    PCollection<Row> exploded = compiled.rows(OutputRef.main("ByTag")).orThrow();
    Schema expSchema =
        Schema.builder()
            .addStringField("country")
            .addInt64Field("amount")
            .addStringField("tags")
            .build();
    PAssert.that(exploded)
        .containsInAnyOrder(
            Row.withSchema(expSchema).addValues("GB", 10L, "a").build(),
            Row.withSchema(expSchema).addValues("GB", 10L, "b").build(),
            Row.withSchema(expSchema).addValues("GB", 20L, "b").build());

    assertEquals(PipelineResult.State.DONE, compiled.pipeline().run().waitUntilFinish());
  }

  @Test
  void executesBoundedEquijoinPreservingOneToManyCardinality() {
    ObjectNode leftCfg = JSON.createObjectNode();
    leftCfg.putArray("elements").addObject().put("cid", "1").put("name", "Alice");
    ObjectNode rightCfg = JSON.createObjectNode();
    ArrayNode orders = rightCfg.putArray("elements");
    orders.addObject().put("cid", "1").put("oid", "o1");
    orders.addObject().put("cid", "1").put("oid", "o2");

    ObjectNode joinCfg = JSON.createObjectNode().put("type", "inner");
    joinCfg.putArray("equalities").addObject().put("left", "cid").put("right", "cid");

    Document doc =
        new Document(
            new PipelineSpec(
                "composite",
                null,
                null,
                List.of(
                    tx("Create", "Customers", null, leftCfg),
                    tx("Create", "Orders", null, rightCfg),
                    tx(
                        "Join",
                        "Joined",
                        new InputSpec(
                            null, List.of(), Map.of("left", "Customers", "right", "Orders")),
                        joinCfg)),
                List.of(),
                null,
                null),
            List.of(),
            null,
            List.of());

    ExecutionPlan plan = planner.plan(doc).orThrow();
    CompiledPipeline compiled = compiler.compile(plan, PipelineOptionsFactory.create()).orThrow();
    PCollection<Row> joined = compiled.rows(OutputRef.main("Joined")).orThrow();
    Schema outSchema = joined.getSchema();
    PAssert.that(joined)
        .containsInAnyOrder(
            Row.withSchema(outSchema)
                .withFieldValues(
                    Map.of(
                        "left_cid", "1", "left_name", "Alice", "right_cid", "1", "right_oid", "o1"))
                .build(),
            Row.withSchema(outSchema)
                .withFieldValues(
                    Map.of(
                        "left_cid", "1", "left_name", "Alice", "right_cid", "1", "right_oid", "o2"))
                .build());
    assertEquals(PipelineResult.State.DONE, compiled.pipeline().run().waitUntilFinish());
  }

  @Test
  void section10_deterministicEventTimeAndLateDataWithTestStream() {
    // UTC event times and fixed 1-hour windows:
    // B at 09:01, A at 10:00, B at 09:59 while watermark stays < 10:00 -> B's [09:00,10:00) window
    // has count 2.
    Schema eventSchema = Schema.builder().addStringField("key").addStringField("ts").build();

    Instant base = Instant.parse("2026-12-22T09:00:00Z");
    Row b0901 = Row.withSchema(eventSchema).addValues("B", "2026-12-22T09:01:00Z").build();
    Row a1000 = Row.withSchema(eventSchema).addValues("A", "2026-12-22T10:00:00Z").build();
    Row b0959 = Row.withSchema(eventSchema).addValues("B", "2026-12-22T09:59:00Z").build();

    // Case 1: watermark stays below 10:00 until both B events arrive
    Pipeline p1 = Pipeline.create();
    TestStream<Row> stream1 =
        TestStream.create(org.apache.beam.sdk.schemas.SchemaCoder.of(eventSchema))
            .addElements(TimestampedValue.of(b0901, base.plus(Duration.standardMinutes(1))))
            .addElements(TimestampedValue.of(a1000, base.plus(Duration.standardMinutes(60))))
            .advanceWatermarkTo(base.plus(Duration.standardMinutes(59)))
            .addElements(TimestampedValue.of(b0959, base.plus(Duration.standardMinutes(59))))
            .advanceWatermarkToInfinity();

    ObjectNode winCfg = JSON.createObjectNode();
    winCfg
        .putObject("windowing")
        .put("type", "fixed")
        .put("size", "1h")
        .put("allowed_lateness", "0s");
    ObjectNode cmbCfg = JSON.createObjectNode();
    cmbCfg.putArray("group_by").add("key");
    cmbCfg.putObject("combine").putObject("cnt").put("fn", "count");

    var winNode =
        planner
            .plan(
                new Document(
                    new PipelineSpec(
                        "composite",
                        null,
                        null,
                        List.of(
                            tx(
                                "Create",
                                "Src",
                                null,
                                JSON.createObjectNode()
                                    .set(
                                        "elements",
                                        JSON.createArrayNode()
                                            .add(
                                                JSON.createObjectNode()
                                                    .put("key", "B")
                                                    .put("ts", "x")))),
                            tx("WindowInto", "Win", single("Src"), winCfg),
                            tx("Combine", "CountByKey", single("Win"), cmbCfg)),
                        List.of(),
                        null,
                        null),
                    List.of(),
                    null,
                    List.of()))
            .orThrow();

    PCollection<Row> events1 = p1.apply("Stream1", stream1).setRowSchema(eventSchema);
    var wOut1 =
        CoreBindings.windowInto()
            .apply(p1, winNode.node("Win").orElseThrow(), Map.of("input", events1))
            .get("main");
    var cOut1 =
        CoreBindings.combine()
            .apply(p1, winNode.node("CountByKey").orElseThrow(), Map.of("input", wOut1))
            .get("main");
    Schema countSchema = Schema.builder().addStringField("key").addInt64Field("cnt").build();
    PAssert.that(cOut1)
        .containsInAnyOrder(
            Row.withSchema(countSchema).addValues("B", 2L).build(),
            Row.withSchema(countSchema).addValues("A", 1L).build());
    assertEquals(PipelineResult.State.DONE, p1.run().waitUntilFinish());

    // Case 2: watermark advances past 10:00 before 09:59 arrives -> 09:59 is dropped
    // (allowed_lateness=0s)
    Pipeline p2 = Pipeline.create();
    TestStream<Row> stream2 =
        TestStream.create(org.apache.beam.sdk.schemas.SchemaCoder.of(eventSchema))
            .addElements(TimestampedValue.of(b0901, base.plus(Duration.standardMinutes(1))))
            .addElements(TimestampedValue.of(a1000, base.plus(Duration.standardMinutes(60))))
            .advanceWatermarkTo(base.plus(Duration.standardMinutes(61)))
            .addElements(TimestampedValue.of(b0959, base.plus(Duration.standardMinutes(59))))
            .advanceWatermarkToInfinity();

    PCollection<Row> events2 = p2.apply("Stream2", stream2).setRowSchema(eventSchema);
    var wOut2 =
        CoreBindings.windowInto()
            .apply(p2, winNode.node("Win").orElseThrow(), Map.of("input", events2))
            .get("main");
    var cOut2 =
        CoreBindings.combine()
            .apply(p2, winNode.node("CountByKey").orElseThrow(), Map.of("input", wOut2))
            .get("main");
    PAssert.that(cOut2)
        .containsInAnyOrder(
            Row.withSchema(countSchema).addValues("B", 1L).build(),
            Row.withSchema(countSchema).addValues("A", 1L).build());
    assertEquals(PipelineResult.State.DONE, p2.run().waitUntilFinish());
  }

  private static final class AppendSuffixDoFn extends DoFn<Row, Row> {
    private final String suffix;
    private final Schema rowSchema;

    AppendSuffixDoFn(String suffix, Schema rowSchema) {
      this.suffix = suffix;
      this.rowSchema = rowSchema;
    }

    @ProcessElement
    public void process(@Element Row r, OutputReceiver<Row> rec) {
      rec.output(Row.withSchema(rowSchema).addValue(r.getString("val") + suffix).build());
    }
  }

  @Test
  void isolatesSchemaTransformProviderBehindAdapter() {
    Schema cfgSchema = Schema.builder().addStringField("suffix").build();
    Schema rowSchema = Schema.builder().addStringField("val").build();
    SchemaTransformProvider fakeProvider =
        new SchemaTransformProvider() {
          @Override
          public String identifier() {
            return "test:append-suffix:v1";
          }

          @Override
          public Schema configurationSchema() {
            return cfgSchema;
          }

          @Override
          public SchemaTransform from(Row configuration) {
            String suffix = configuration.getString("suffix");
            return new SchemaTransform() {
              @Override
              public PCollectionRowTuple expand(PCollectionRowTuple input) {
                PCollection<Row> out =
                    input
                        .get("input")
                        .apply(ParDo.of(new AppendSuffixDoFn(suffix, rowSchema)))
                        .setRowSchema(rowSchema);
                return PCollectionRowTuple.of("output", out);
              }
            };
          }
        };

    SchemaTransformAdapter adapter =
        new SchemaTransformAdapter(fakeProvider, "test:append-suffix:v1");
    Pipeline p = Pipeline.create();
    PCollection<Row> in =
        p.apply(
            Create.of(Row.withSchema(rowSchema).addValue("hi").build()).withRowSchema(rowSchema));
    Row cfgRow = Row.withSchema(cfgSchema).addValue("!").build();
    Map<String, PCollection<Row>> out = adapter.apply(p, "Suffix", cfgRow, Map.of("input", in));
    PAssert.that(out.get("output"))
        .containsInAnyOrder(Row.withSchema(rowSchema).addValue("hi!").build());
    assertEquals(PipelineResult.State.DONE, p.run().waitUntilFinish());
    assertTrue(adapter.identifier().equals("test:append-suffix:v1"));
  }

  @Test
  void executesAssignTimestampsIntoFixedWindowsAndPartition() {
    ObjectNode createCfg = JSON.createObjectNode();
    ArrayNode elems = createCfg.putArray("elements");
    elems.addObject().put("region", "GB").put("ts", "2026-12-22T09:10:00Z");
    elems.addObject().put("region", "GB").put("ts", "2026-12-22T09:40:00Z");
    elems.addObject().put("region", "CA").put("ts", "2026-12-22T10:15:00Z");

    ObjectNode tsCfg = JSON.createObjectNode().put("timestamp", "ts");
    ObjectNode winCfg = JSON.createObjectNode();
    winCfg.putObject("windowing").put("type", "fixed").put("size", "1h");
    ObjectNode cmbCfg = JSON.createObjectNode();
    cmbCfg.putArray("group_by").add("region");
    cmbCfg.putObject("combine").putObject("cnt").put("fn", "count");

    ObjectNode partCfg = JSON.createObjectNode().put("by", "region");
    partCfg.putArray("outputs").add("GB");
    partCfg.put("unknown_output", "other");

    Document doc =
        new Document(
            new PipelineSpec(
                "composite",
                null,
                null,
                List.of(
                    tx("Create", "Raw", null, createCfg),
                    tx("AssignTimestamps", "Stamped", single("Raw"), tsCfg),
                    tx("WindowInto", "Win", single("Stamped"), winCfg),
                    tx("Combine", "Counts", single("Win"), cmbCfg),
                    tx("Partition", "ByRegion", single("Raw"), partCfg)),
                List.of(),
                null,
                null),
            List.of(),
            null,
            List.of());

    ExecutionPlan plan = planner.plan(doc).orThrow();
    CompiledPipeline compiled = compiler.compile(plan, PipelineOptionsFactory.create()).orThrow();

    Schema countSchema = Schema.builder().addStringField("region").addInt64Field("cnt").build();
    PAssert.that(compiled.rows(OutputRef.main("Counts")).orThrow())
        .containsInAnyOrder(
            Row.withSchema(countSchema).addValues("GB", 2L).build(),
            Row.withSchema(countSchema).addValues("CA", 1L).build());

    Schema rawSchema = Schema.builder().addStringField("region").addStringField("ts").build();
    PAssert.that(compiled.rows(OutputRef.of("ByRegion", "GB")).orThrow())
        .containsInAnyOrder(
            Row.withSchema(rawSchema).addValues("GB", "2026-12-22T09:10:00Z").build(),
            Row.withSchema(rawSchema).addValues("GB", "2026-12-22T09:40:00Z").build());
    PAssert.that(compiled.rows(OutputRef.of("ByRegion", "other")).orThrow())
        .containsInAnyOrder(
            Row.withSchema(rawSchema).addValues("CA", "2026-12-22T10:15:00Z").build());

    assertEquals(PipelineResult.State.DONE, compiled.pipeline().run().waitUntilFinish());
  }

  private static InputSpec single(String ref) {
    return new InputSpec(ref, List.of(), Map.of());
  }

  private static TransformSpec tx(String type, String name, InputSpec input, ObjectNode config) {
    return new TransformSpec(
        type, name, input, null, null, null, null, config, List.of(), List.of(), null, null, null);
  }
}
