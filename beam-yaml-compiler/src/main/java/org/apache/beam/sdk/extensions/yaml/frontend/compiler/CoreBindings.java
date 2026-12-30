package org.apache.beam.sdk.extensions.yaml.frontend.compiler;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.extensions.yaml.frontend.model.OutputRef;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.BindingDescriptor;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.CollectionContract;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.FieldContract;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.PlannedNode;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.SimpleExpression;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.WindowContract;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.transforms.Select;
import org.apache.beam.sdk.transforms.Combine;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.Flatten;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.SerializableFunction;
import org.apache.beam.sdk.transforms.WithKeys;
import org.apache.beam.sdk.transforms.WithTimestamps;
import org.apache.beam.sdk.transforms.join.CoGbkResult;
import org.apache.beam.sdk.transforms.join.CoGroupByKey;
import org.apache.beam.sdk.transforms.join.KeyedPCollectionTuple;
import org.apache.beam.sdk.transforms.windowing.FixedWindows;
import org.apache.beam.sdk.transforms.windowing.GlobalWindows;
import org.apache.beam.sdk.transforms.windowing.Sessions;
import org.apache.beam.sdk.transforms.windowing.SlidingWindows;
import org.apache.beam.sdk.transforms.windowing.Window;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionList;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.TupleTag;
import org.apache.beam.sdk.values.TupleTagList;
import org.joda.time.Duration;
import org.joda.time.Instant;

/**
 * Pure-Java standard bindings backed directly by Apache Beam Java SDK transforms ({@code Create},
 * {@code Select}, {@code Flatten}, {@code ParDo}, {@code Combine}, {@code CoGroupByKey}, {@code
 * WithTimestamps}, {@code Window}).
 */
public final class CoreBindings {

  private CoreBindings() {}

  public static Map<String, NodeBinding> standard() {
    Map<String, NodeBinding> map = new LinkedHashMap<>();
    add(map, create());
    add(map, mapToFields());
    add(map, flatten());
    add(map, filter());
    add(map, partition());
    add(map, explode());
    add(map, combine());
    add(map, join());
    add(map, assignTimestamps());
    add(map, windowInto());
    return map;
  }

  private static void add(Map<String, NodeBinding> map, NodeBinding binding) {
    map.put(binding.descriptor().yamlType(), binding);
  }

  public static NodeBinding create() {
    BindingDescriptor desc =
        new BindingDescriptor(
            "Create", "beam-yaml.core.create", "1.0.0", true, false, false, "sdk");
    return new NodeBinding() {
      @Override
      public BindingDescriptor descriptor() {
        return desc;
      }

      @Override
      public Map<String, PCollection<Row>> apply(
          Pipeline pipeline, PlannedNode node, Map<String, PCollection<Row>> inputs) {
        CollectionContract out = node.outputs().get(OutputRef.MAIN);
        Schema schema = SchemaConverter.toBeamSchema(out.schema());
        List<Row> rows = new ArrayList<>();
        for (JsonNode elem : node.config().path("elements")) {
          rows.add(SchemaConverter.jsonToRow(elem, out.schema(), schema));
        }
        PCollection<Row> pc =
            pipeline.apply(
                node.beamLabel(),
                org.apache.beam.sdk.transforms.Create.of(rows).withRowSchema(schema));
        return Map.of(OutputRef.MAIN, pc);
      }
    };
  }

  public static NodeBinding mapToFields() {
    BindingDescriptor desc =
        new BindingDescriptor(
            "MapToFields", "beam-yaml.core.map-to-fields", "1.0.0", false, false, true, "sdk");
    return new NodeBinding() {
      @Override
      public BindingDescriptor descriptor() {
        return desc;
      }

      @Override
      public Map<String, PCollection<Row>> apply(
          Pipeline pipeline, PlannedNode node, Map<String, PCollection<Row>> inputs) {
        PCollection<Row> in = inputs.values().iterator().next();
        JsonNode fieldsNode = node.config().path("fields");
        boolean append = node.config().path("append").asBoolean(false);
        Select.Fields<Row> select = Select.create();
        if (append) {
          CollectionContract out = node.outputs().get(OutputRef.MAIN);
          List<String> renamedTargets = new ArrayList<>();
          fieldsNode.properties().forEach(e -> renamedTargets.add(e.getKey()));
          for (FieldContract fc : out.schema().fields()) {
            if (renamedTargets.contains(fc.name())) {
              String src = fieldsNode.get(fc.name()).asText();
              select = select.withFieldNameAs(src, fc.name());
            } else {
              select = select.withFieldNameAs(fc.name(), fc.name());
            }
          }
        } else {
          Iterator<Map.Entry<String, JsonNode>> it = fieldsNode.properties().iterator();
          while (it.hasNext()) {
            Map.Entry<String, JsonNode> e = it.next();
            select = select.withFieldNameAs(e.getValue().asText(), e.getKey());
          }
        }
        PCollection<Row> projected = in.apply(node.beamLabel(), select);
        return Map.of(OutputRef.MAIN, projected);
      }
    };
  }

  public static NodeBinding flatten() {
    BindingDescriptor desc =
        new BindingDescriptor(
            "Flatten", "beam-yaml.core.flatten", "1.0.0", false, false, false, "sdk");
    return new NodeBinding() {
      @Override
      public BindingDescriptor descriptor() {
        return desc;
      }

      @Override
      public Map<String, PCollection<Row>> apply(
          Pipeline pipeline, PlannedNode node, Map<String, PCollection<Row>> inputs) {
        List<PCollection<Row>> list = new ArrayList<>(inputs.values());
        Schema schema = list.get(0).getSchema();
        PCollection<Row> flat =
            PCollectionList.of(list)
                .apply(node.beamLabel(), Flatten.pCollections())
                .setRowSchema(schema);
        return Map.of(OutputRef.MAIN, flat);
      }
    };
  }

  public static NodeBinding filter() {
    BindingDescriptor desc =
        new BindingDescriptor(
            "Filter", "beam-yaml.core.filter", "1.0.0", false, false, true, "sdk");
    return new NodeBinding() {
      @Override
      public BindingDescriptor descriptor() {
        return desc;
      }

      @Override
      public Map<String, PCollection<Row>> apply(
          Pipeline pipeline, PlannedNode node, Map<String, PCollection<Row>> inputs) {
        PCollection<Row> in = inputs.values().iterator().next();
        String exprText = node.config().path("keep").asText();
        SimpleExpression.Expr expr = SimpleExpression.parse(exprText);
        String errPort = node.declaredErrorOutput();
        if (errPort == null) {
          PCollection<Row> filtered =
              in.apply(node.beamLabel(), ParDo.of(new FilterDoFn(expr)))
                  .setRowSchema(in.getSchema());
          return Map.of(OutputRef.MAIN, filtered);
        }
        Schema errSchema = SchemaConverter.toBeamSchema(node.outputs().get(errPort).schema());
        TupleTag<Row> mainTag = new TupleTag<>() {};
        TupleTag<Row> errTag = new TupleTag<>() {};
        PCollectionTuple tuple =
            in.apply(
                node.beamLabel(),
                ParDo.of(new SafeFilterDoFn(expr, mainTag, errTag, errSchema))
                    .withOutputTags(mainTag, TupleTagList.of(errTag)));
        Map<String, PCollection<Row>> out = new LinkedHashMap<>();
        out.put(OutputRef.MAIN, tuple.get(mainTag).setRowSchema(in.getSchema()));
        out.put(errPort, tuple.get(errTag).setRowSchema(errSchema));
        return out;
      }
    };
  }

  public static NodeBinding partition() {
    BindingDescriptor desc =
        new BindingDescriptor(
            "Partition", "beam-yaml.core.partition", "1.0.0", false, false, false, "sdk");
    return new NodeBinding() {
      @Override
      public BindingDescriptor descriptor() {
        return desc;
      }

      @Override
      public Map<String, PCollection<Row>> apply(
          Pipeline pipeline, PlannedNode node, Map<String, PCollection<Row>> inputs) {
        PCollection<Row> in = inputs.values().iterator().next();
        String by = node.config().path("by").asText();
        List<String> names = new ArrayList<>();
        node.config().path("outputs").forEach(o -> names.add(o.asText()));
        String unknown =
            node.config().has("unknown_output")
                ? node.config().get("unknown_output").asText()
                : null;

        Map<String, TupleTag<Row>> tags = new LinkedHashMap<>();
        TupleTag<Row> firstTag = null;
        List<TupleTag<?>> rest = new ArrayList<>();
        for (String name : names) {
          TupleTag<Row> tag = new TupleTag<>(name);
          tags.put(name, tag);
          if (firstTag == null) {
            firstTag = tag;
          } else {
            rest.add(tag);
          }
        }
        TupleTag<Row> unknownTag = null;
        if (unknown != null) {
          unknownTag = new TupleTag<>(unknown);
          tags.put(unknown, unknownTag);
          rest.add(unknownTag);
        }

        PCollectionTuple tuple =
            in.apply(
                node.beamLabel(),
                ParDo.of(new PartitionDoFn(by, tags, unknownTag))
                    .withOutputTags(firstTag, TupleTagList.of(rest)));

        Map<String, PCollection<Row>> out = new LinkedHashMap<>();
        for (Map.Entry<String, TupleTag<Row>> e : tags.entrySet()) {
          out.put(e.getKey(), tuple.get(e.getValue()).setRowSchema(in.getSchema()));
        }
        return out;
      }
    };
  }

  public static NodeBinding explode() {
    BindingDescriptor desc =
        new BindingDescriptor(
            "Explode", "beam-yaml.core.explode", "1.0.0", false, false, false, "sdk");
    return new NodeBinding() {
      @Override
      public BindingDescriptor descriptor() {
        return desc;
      }

      @Override
      public Map<String, PCollection<Row>> apply(
          Pipeline pipeline, PlannedNode node, Map<String, PCollection<Row>> inputs) {
        PCollection<Row> in = inputs.values().iterator().next();
        List<String> explodeFields = new ArrayList<>();
        node.config().path("fields").forEach(f -> explodeFields.add(f.asText()));
        Schema outSchema =
            SchemaConverter.toBeamSchema(node.outputs().get(OutputRef.MAIN).schema());
        PCollection<Row> exploded =
            in.apply(node.beamLabel(), ParDo.of(new ExplodeDoFn(explodeFields, outSchema)))
                .setRowSchema(outSchema);
        return Map.of(OutputRef.MAIN, exploded);
      }
    };
  }

  public static NodeBinding combine() {
    BindingDescriptor desc =
        new BindingDescriptor(
            "Combine", "beam-yaml.core.combine", "1.0.0", false, false, false, "sdk");
    return new NodeBinding() {
      @Override
      public BindingDescriptor descriptor() {
        return desc;
      }

      @Override
      public Map<String, PCollection<Row>> apply(
          Pipeline pipeline, PlannedNode node, Map<String, PCollection<Row>> inputs) {
        PCollection<Row> in = inputs.values().iterator().next();
        List<String> groupBy = new ArrayList<>();
        node.config().path("group_by").forEach(g -> groupBy.add(g.asText()));
        List<CombineAgg> aggs = new ArrayList<>();
        node.config()
            .path("combine")
            .properties()
            .forEach(
                e -> {
                  JsonNode spec = e.getValue();
                  String fn = spec.isObject() ? spec.path("fn").asText("") : spec.asText("");
                  String valField = spec.isObject() ? spec.path("value").asText("") : "";
                  aggs.add(new CombineAgg(e.getKey(), fn.toLowerCase(), valField));
                });
        Schema outSchema =
            SchemaConverter.toBeamSchema(node.outputs().get(OutputRef.MAIN).schema());
        Schema keySchema =
            Schema.builder()
                .addFields(groupBy.stream().map(in.getSchema()::getField).toList())
                .build();

        PCollection<Row> result =
            in.apply(
                    node.beamLabel() + "/KeyBy",
                    WithKeys.of(
                        (SerializableFunction<Row, Row>) r -> extractKeyRow(r, groupBy, keySchema)))
                .setCoder(
                    org.apache.beam.sdk.coders.KvCoder.of(
                        org.apache.beam.sdk.schemas.SchemaCoder.of(keySchema), in.getCoder()))
                .apply(node.beamLabel() + "/Combine", Combine.perKey(new MultiAggCombineFn(aggs)))
                .apply(
                    node.beamLabel() + "/ToRow",
                    ParDo.of(new CombineOutputDoFn(groupBy, aggs, outSchema)))
                .setRowSchema(outSchema);
        return Map.of(OutputRef.MAIN, result);
      }
    };
  }

  public static NodeBinding join() {
    BindingDescriptor desc =
        new BindingDescriptor("Join", "beam-yaml.core.join", "1.0.0", false, false, false, "sdk");
    return new NodeBinding() {
      @Override
      public BindingDescriptor descriptor() {
        return desc;
      }

      @Override
      public Map<String, PCollection<Row>> apply(
          Pipeline pipeline, PlannedNode node, Map<String, PCollection<Row>> inputs) {
        Iterator<Map.Entry<String, PCollection<Row>>> it = inputs.entrySet().iterator();
        Map.Entry<String, PCollection<Row>> leftEntry = it.next();
        Map.Entry<String, PCollection<Row>> rightEntry = it.next();
        String leftPort = leftEntry.getKey();
        String rightPort = rightEntry.getKey();
        PCollection<Row> left = leftEntry.getValue();
        PCollection<Row> right = rightEntry.getValue();

        JsonNode eq = node.config().path("equalities").get(0);
        String leftKey = eq.get(leftPort).asText();
        String rightKey = eq.get(rightPort).asText();
        String joinType = node.config().path("type").asText("inner").toLowerCase();
        Schema outSchema =
            SchemaConverter.toBeamSchema(node.outputs().get(OutputRef.MAIN).schema());

        TupleTag<Row> leftTag = new TupleTag<>(leftPort);
        TupleTag<Row> rightTag = new TupleTag<>(rightPort);
        PCollection<KV<String, Row>> keyedLeft =
            left.apply(
                    node.beamLabel() + "/KeyLeft",
                    WithKeys.of(
                        (SerializableFunction<Row, String>)
                            r -> {
                              Object v = r.getValue(leftKey);
                              return v == null ? "" : v.toString();
                            }))
                .setCoder(
                    org.apache.beam.sdk.coders.KvCoder.of(
                        org.apache.beam.sdk.coders.StringUtf8Coder.of(), left.getCoder()));
        PCollection<KV<String, Row>> keyedRight =
            right
                .apply(
                    node.beamLabel() + "/KeyRight",
                    WithKeys.of(
                        (SerializableFunction<Row, String>)
                            r -> {
                              Object v = r.getValue(rightKey);
                              return v == null ? "" : v.toString();
                            }))
                .setCoder(
                    org.apache.beam.sdk.coders.KvCoder.of(
                        org.apache.beam.sdk.coders.StringUtf8Coder.of(), right.getCoder()));

        PCollection<KV<String, CoGbkResult>> joined =
            KeyedPCollectionTuple.of(leftTag, keyedLeft)
                .and(rightTag, keyedRight)
                .apply(node.beamLabel() + "/CoGroupByKey", CoGroupByKey.create());

        PCollection<Row> rows =
            joined
                .apply(
                    node.beamLabel() + "/Emit",
                    ParDo.of(
                        new JoinEmitDoFn(
                            leftTag, rightTag, leftPort, rightPort, joinType, outSchema)))
                .setRowSchema(outSchema);
        return Map.of(OutputRef.MAIN, rows);
      }
    };
  }

  public static NodeBinding assignTimestamps() {
    BindingDescriptor desc =
        new BindingDescriptor(
            "AssignTimestamps",
            "beam-yaml.core.assign-timestamps",
            "1.0.0",
            false,
            false,
            true,
            "sdk");
    return new NodeBinding() {
      @Override
      public BindingDescriptor descriptor() {
        return desc;
      }

      @Override
      public Map<String, PCollection<Row>> apply(
          Pipeline pipeline, PlannedNode node, Map<String, PCollection<Row>> inputs) {
        PCollection<Row> in = inputs.values().iterator().next();
        String tsField = node.config().path("timestamp").asText();
        PCollection<Row> stamped =
            in.apply(
                node.beamLabel(),
                WithTimestamps.of(
                    (SerializableFunction<Row, Instant>)
                        row -> extractInstant(row.getValue(tsField))));
        return Map.of(OutputRef.MAIN, stamped);
      }
    };
  }

  public static NodeBinding windowInto() {
    BindingDescriptor desc =
        new BindingDescriptor(
            "WindowInto", "beam-yaml.core.window-into", "1.0.0", false, false, false, "sdk");
    return new NodeBinding() {
      @Override
      public BindingDescriptor descriptor() {
        return desc;
      }

      @Override
      public Map<String, PCollection<Row>> apply(
          Pipeline pipeline, PlannedNode node, Map<String, PCollection<Row>> inputs) {
        PCollection<Row> in = inputs.values().iterator().next();
        WindowContract w = node.outputs().get(OutputRef.MAIN).window();
        Duration allowedLateness = parseDuration(w.allowedLateness());
        Window<Row> window =
            switch (w.type()) {
              case "fixed" ->
                  Window.<Row>into(FixedWindows.of(parseDuration(w.size())))
                      .withAllowedLateness(allowedLateness)
                      .discardingFiredPanes();
              case "sliding" ->
                  Window.<Row>into(
                          SlidingWindows.of(parseDuration(w.size()))
                              .every(parseDuration(w.every())))
                      .withAllowedLateness(allowedLateness)
                      .discardingFiredPanes();
              case "sessions" ->
                  Window.<Row>into(Sessions.withGapDuration(parseDuration(w.gap())))
                      .withAllowedLateness(allowedLateness)
                      .discardingFiredPanes();
              default -> Window.into(new GlobalWindows());
            };
        return Map.of(OutputRef.MAIN, in.apply(node.beamLabel(), window));
      }
    };
  }

  public static Duration parseDuration(String raw) {
    if (raw == null || raw.isBlank()) {
      return Duration.ZERO;
    }
    String s = raw.trim().toLowerCase();
    if (s.endsWith("ms")) {
      return Duration.millis(Long.parseLong(s.substring(0, s.length() - 2)));
    }
    if (s.endsWith("s")) {
      return Duration.standardSeconds(Long.parseLong(s.substring(0, s.length() - 1)));
    }
    if (s.endsWith("m")) {
      return Duration.standardMinutes(Long.parseLong(s.substring(0, s.length() - 1)));
    }
    if (s.endsWith("h")) {
      return Duration.standardHours(Long.parseLong(s.substring(0, s.length() - 1)));
    }
    if (s.endsWith("d")) {
      return Duration.standardDays(Long.parseLong(s.substring(0, s.length() - 1)));
    }
    return Duration.standardSeconds(Long.parseLong(s));
  }

  private static Instant extractInstant(Object value) {
    if (value instanceof Instant i) {
      return i;
    }
    if (value instanceof org.joda.time.ReadableInstant ri) {
      return ri.toInstant();
    }
    if (value instanceof Number n) {
      return Instant.ofEpochMilli(n.longValue());
    }
    return Instant.ofEpochMilli(java.time.Instant.parse(String.valueOf(value)).toEpochMilli());
  }

  private static Row extractKeyRow(Row row, List<String> groupBy, Schema keySchema) {
    Row.Builder b = Row.withSchema(keySchema);
    for (String g : groupBy) {
      b.addValue(row.getValue(g));
    }
    return b.build();
  }

  private static Map<String, Object> rowToMap(Row row) {
    Map<String, Object> map = new HashMap<>();
    for (Schema.Field f : row.getSchema().getFields()) {
      map.put(f.getName(), row.getValue(f.getName()));
    }
    return map;
  }

  private static final class FilterDoFn extends DoFn<Row, Row> {
    private final SimpleExpression.Expr expr;

    FilterDoFn(SimpleExpression.Expr expr) {
      this.expr = expr;
    }

    @ProcessElement
    public void process(@Element Row row, OutputReceiver<Row> out) {
      if (Boolean.TRUE.equals(SimpleExpression.evaluate(expr, rowToMap(row)))) {
        out.output(row);
      }
    }
  }

  private static final class SafeFilterDoFn extends DoFn<Row, Row> {
    private final SimpleExpression.Expr expr;
    private final TupleTag<Row> mainTag;
    private final TupleTag<Row> errTag;
    private final Schema errSchema;

    SafeFilterDoFn(
        SimpleExpression.Expr expr, TupleTag<Row> mainTag, TupleTag<Row> errTag, Schema errSchema) {
      this.expr = expr;
      this.mainTag = mainTag;
      this.errTag = errTag;
      this.errSchema = errSchema;
    }

    @ProcessElement
    public void process(@Element Row row, MultiOutputReceiver out) {
      try {
        if (Boolean.TRUE.equals(SimpleExpression.evaluate(expr, rowToMap(row)))) {
          out.get(mainTag).output(row);
        }
      } catch (RuntimeException ex) {
        out.get(errTag)
            .output(Row.withSchema(errSchema).addValues(row.toString(), ex.getMessage()).build());
      }
    }
  }

  private static final class PartitionDoFn extends DoFn<Row, Row> {
    private final String byField;
    private final Map<String, TupleTag<Row>> tags;
    private final TupleTag<Row> unknownTag;

    PartitionDoFn(String byField, Map<String, TupleTag<Row>> tags, TupleTag<Row> unknownTag) {
      this.byField = byField;
      this.tags = tags;
      this.unknownTag = unknownTag;
    }

    @ProcessElement
    public void process(@Element Row row, MultiOutputReceiver out) {
      Object keyObj = row.getValue(byField);
      String key = keyObj == null ? "" : keyObj.toString();
      TupleTag<Row> target = tags.get(key);
      if (target != null) {
        out.get(target).output(row);
      } else if (unknownTag != null) {
        out.get(unknownTag).output(row);
      } else {
        throw new IllegalArgumentException("Unexpected partition value: " + key);
      }
    }
  }

  private static final class ExplodeDoFn extends DoFn<Row, Row> {
    private final List<String> explodeFields;
    private final Schema outSchema;

    ExplodeDoFn(List<String> explodeFields, Schema outSchema) {
      this.explodeFields = explodeFields;
      this.outSchema = outSchema;
    }

    @ProcessElement
    public void process(@Element Row row, OutputReceiver<Row> out) {
      String firstField = explodeFields.get(0);
      java.util.Collection<?> values = row.getArray(firstField);
      if (values == null || values.isEmpty()) {
        return;
      }
      for (Object item : values) {
        Row.Builder b = Row.withSchema(outSchema);
        for (Schema.Field f : outSchema.getFields()) {
          if (f.getName().equals(firstField)) {
            b.addValue(item);
          } else {
            b.addValue(row.getValue(f.getName()));
          }
        }
        out.output(b.build());
      }
    }
  }

  private record CombineAgg(String outputName, String fn, String valueField)
      implements Serializable {}

  private static final class MultiAggCombineFn extends Combine.CombineFn<Row, long[], long[]> {
    private final List<CombineAgg> aggs;

    MultiAggCombineFn(List<CombineAgg> aggs) {
      this.aggs = aggs;
    }

    @Override
    public long[] createAccumulator() {
      return new long[aggs.size()];
    }

    @Override
    public long[] addInput(long[] acc, Row input) {
      for (int i = 0; i < aggs.size(); i++) {
        CombineAgg agg = aggs.get(i);
        if ("count".equals(agg.fn())) {
          acc[i] += 1L;
        } else if ("sum".equals(agg.fn())) {
          Object v = input.getValue(agg.valueField());
          if (v instanceof Number n) {
            acc[i] += n.longValue();
          }
        }
      }
      return acc;
    }

    @Override
    public long[] mergeAccumulators(Iterable<long[]> accumulators) {
      long[] merged = createAccumulator();
      for (long[] acc : accumulators) {
        for (int i = 0; i < merged.length; i++) {
          merged[i] += acc[i];
        }
      }
      return merged;
    }

    @Override
    public long[] extractOutput(long[] acc) {
      return acc.clone();
    }
  }

  private static final class CombineOutputDoFn extends DoFn<KV<Row, long[]>, Row> {
    private final List<String> groupBy;
    private final List<CombineAgg> aggs;
    private final Schema outSchema;

    CombineOutputDoFn(List<String> groupBy, List<CombineAgg> aggs, Schema outSchema) {
      this.groupBy = groupBy;
      this.aggs = aggs;
      this.outSchema = outSchema;
    }

    @ProcessElement
    public void process(@Element KV<Row, long[]> kv, OutputReceiver<Row> out) {
      Row.Builder b = Row.withSchema(outSchema);
      for (String g : groupBy) {
        b.addValue(kv.getKey().getValue(g));
      }
      long[] acc = kv.getValue();
      for (int i = 0; i < aggs.size(); i++) {
        b.addValue(acc[i]);
      }
      out.output(b.build());
    }
  }

  private static final class JoinEmitDoFn extends DoFn<KV<String, CoGbkResult>, Row> {
    private final TupleTag<Row> leftTag;
    private final TupleTag<Row> rightTag;
    private final String leftPort;
    private final String rightPort;
    private final String joinType;
    private final Schema outSchema;

    JoinEmitDoFn(
        TupleTag<Row> leftTag,
        TupleTag<Row> rightTag,
        String leftPort,
        String rightPort,
        String joinType,
        Schema outSchema) {
      this.leftTag = leftTag;
      this.rightTag = rightTag;
      this.leftPort = leftPort;
      this.rightPort = rightPort;
      this.joinType = joinType;
      this.outSchema = outSchema;
    }

    @ProcessElement
    public void process(@Element KV<String, CoGbkResult> kv, OutputReceiver<Row> out) {
      Iterable<Row> lefts = kv.getValue().getAll(leftTag);
      Iterable<Row> rights = kv.getValue().getAll(rightTag);
      for (Row l : lefts) {
        for (Row r : rights) {
          Row.FieldValueBuilder b = Row.withSchema(outSchema).withFieldValues(new HashMap<>());
          for (Schema.Field f : l.getSchema().getFields()) {
            b = b.withFieldValue(leftPort + "_" + f.getName(), l.getValue(f.getName()));
          }
          for (Schema.Field f : r.getSchema().getFields()) {
            b = b.withFieldValue(rightPort + "_" + f.getName(), r.getValue(f.getName()));
          }
          out.output(b.build());
        }
      }
    }
  }
}
