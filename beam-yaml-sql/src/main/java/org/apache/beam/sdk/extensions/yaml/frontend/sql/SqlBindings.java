package org.apache.beam.sdk.extensions.yaml.frontend.sql;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.coders.RowCoder;
import org.apache.beam.sdk.extensions.sql.BeamSqlUdf;
import org.apache.beam.sdk.extensions.sql.SqlTransform;
import org.apache.beam.sdk.extensions.sql.impl.rel.BeamSqlRelUtils;
import org.apache.beam.sdk.extensions.sql.meta.provider.UdfUdafProvider;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.NodeBinding;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.RecordRows;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.RowsAsJson;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.SchemaConverter;
import org.apache.beam.sdk.extensions.yaml.frontend.model.OutputRef;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.BindingCatalogue;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.BindingDescriptor;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.Boundedness;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.CollectionContract;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.ErrorRow;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.OutputInference;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.PlannedNode;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.RowContract;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.transforms.Combine;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.Flatten;
import org.apache.beam.sdk.transforms.PTransform;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.SerializableFunction;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.PCollectionList;
import org.apache.beam.sdk.values.PCollectionTuple;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.TupleTag;

/**
 * The {@code Sql} transform: a Beam SQL (Calcite) query over the step's inputs, with named
 * functions from {@link FunctionPacks}.
 *
 * <pre>{@code
 * - type: Sql
 *   name: ToDocuments
 *   input: {wc: ReadWorldCheck}      # each input is a table, by its name
 *   config:
 *     functions: [fdp.core@1]        # packs whose functions the query may call
 *     query: SELECT wc.UID AS uid, split_values(wc.ALIASES, ';') AS aliases FROM wc
 *     error_handling: {output: failed}
 * }</pre>
 *
 * <ul>
 *   <li>A single unnamed input is the table {@code PCOLLECTION}, as in Beam's {@link SqlTransform}.
 *   <li>The output's fields are those Calcite gives the query. The planner learns them by planning
 *       the query over empty inputs of the declared input schemas, so a query that does not plan is
 *       refused before anything runs.
 *   <li>A row whose function throws goes to the error output, when one is declared, as {@code
 *       failed_record} (the row the failing calculation read, as lossless JSON) and {@code
 *       error_message}. Without an error output, such a row fails the run. Functions that refuse a
 *       value return the refusal as data; an exception is an unexpected failure.
 *   <li>Beam's own table providers are not loaded ({@code withAutoLoading(false)}).
 * </ul>
 */
public final class SqlBindings {

  public static final String YAML_TYPE = "Sql";

  public static final BindingDescriptor DESCRIPTOR =
      new BindingDescriptor(YAML_TYPE, "beam-yaml.sql", "1.0.0", false, false, true, "sdk");

  /** The error output's schema: the same as every other error output in a plan. */
  /** The output of the rows whose function threw, when errors are asked for. */
  public static final String ERRORS = "errors";

  public static final Schema ERROR_SCHEMA = RecordRows.schema(ErrorRow.class);

  private static final RowContract ERROR_CONTRACT = ErrorRow.contract();

  private static final Set<String> CONFIG_KEYS = Set.of("query", "functions", "error_handling");

  private SqlBindings() {}

  /** Adds {@code Sql}, with its output inference, to a planning catalogue. */
  public static BindingCatalogue register(BindingCatalogue catalogue, FunctionPacks packs) {
    return catalogue.with(DESCRIPTOR, inference(packs));
  }

  /** Works out a {@code Sql} step's outputs by planning its query over empty inputs. */
  public static OutputInference inference(FunctionPacks packs) {
    return context -> {
      Config config = Config.of(context.config(), packs);
      if (context.inputs().isEmpty()) {
        throw new IllegalArgumentException("Sql needs at least one input");
      }
      Pipeline scratch = Pipeline.create(PipelineOptionsFactory.create());
      Map<String, PCollection<Row>> empty = new LinkedHashMap<>();
      Boundedness boundedness = Boundedness.BOUNDED;
      for (Map.Entry<String, CollectionContract> e : context.inputs().entrySet()) {
        Schema schema = SchemaConverter.toBeamSchema(e.getValue().schema());
        empty.put(
            e.getKey(),
            scratch
                .apply("Empty_" + e.getKey(), Create.empty(RowCoder.of(schema)))
                .setRowSchema(schema));
        if (e.getValue().boundedness() == Boundedness.UNBOUNDED) {
          boundedness = Boundedness.UNBOUNDED;
        }
      }
      Schema out;
      try {
        out = query(empty, "Query", config.transform(null)).getSchema();
      } catch (RuntimeException ex) {
        throw new IllegalArgumentException("the query does not plan: " + rootMessage(ex), ex);
      }
      CollectionContract first = context.inputs().values().iterator().next();
      Map<String, CollectionContract> outputs = new LinkedHashMap<>();
      outputs.put(
          OutputRef.MAIN,
          new CollectionContract(SchemaConverter.fromBeamSchema(out), boundedness, first.window()));
      if (context.errorOutput() != null) {
        outputs.put(
            context.errorOutput(),
            new CollectionContract(ERROR_CONTRACT, boundedness, first.window()));
      }
      return outputs;
    };
  }

  /** The runtime binding. */
  public static NodeBinding binding(FunctionPacks packs) {
    return new NodeBinding() {
      @Override
      public BindingDescriptor descriptor() {
        return DESCRIPTOR;
      }

      @Override
      public Map<String, PCollection<Row>> apply(
          Pipeline pipeline, PlannedNode node, Map<String, PCollection<Row>> inputs) {
        Config config = Config.of(node.config(), packs);
        ErrorCollector errors = node.declaredErrorOutput() == null ? null : new ErrorCollector();
        PCollection<Row> out = query(inputs, node.beamLabel(), config.transform(errors));
        Map<String, PCollection<Row>> outputs = new LinkedHashMap<>();
        outputs.put(OutputRef.MAIN, out);
        if (errors != null) {
          outputs.put(node.declaredErrorOutput(), errors.flatten(pipeline, node.beamLabel()));
        }
        return outputs;
      }
    };
  }

  /**
   * The schema of {@code query}'s result over inputs of the given schemas, with the named packs'
   * functions: what the planner records for a generated query. A query that does not plan is
   * refused with Calcite's reason.
   */
  public static Schema outputSchema(
      String query, FunctionPacks packs, List<String> functions, Map<String, Schema> inputs) {
    Config config = new Config(query, packs.select(functions));
    Pipeline scratch = Pipeline.create(PipelineOptionsFactory.create());
    Map<String, PCollection<Row>> empty = new LinkedHashMap<>();
    for (Map.Entry<String, Schema> e : inputs.entrySet()) {
      empty.put(
          e.getKey(),
          scratch
              .apply("Empty_" + e.getKey(), Create.empty(RowCoder.of(e.getValue())))
              .setRowSchema(e.getValue()));
    }
    try {
      return query(empty, "Query", config.transform(null)).getSchema();
    } catch (RuntimeException ex) {
      throw new IllegalArgumentException("the query does not plan: " + rootMessage(ex), ex);
    }
  }

  /**
   * Applies {@code query} to {@code inputs} with the named packs' functions. Returns {@code
   * "main"}, and {@code "errors"} (rows whose function threw, in {@link #ERROR_SCHEMA}) when {@code
   * withErrors} is set.
   */
  public static Map<String, PCollection<Row>> apply(
      Pipeline pipeline,
      String label,
      String query,
      FunctionPacks packs,
      List<String> functions,
      Map<String, PCollection<Row>> inputs,
      boolean withErrors) {
    Config config = new Config(query, packs.select(functions));
    ErrorCollector errors = withErrors ? new ErrorCollector() : null;
    Map<String, PCollection<Row>> out = new LinkedHashMap<>();
    out.put(OutputRef.MAIN, query(inputs, label, config.transform(errors)));
    if (errors != null) out.put(ERRORS, errors.flatten(pipeline, label));
    return out;
  }

  /**
   * Applies the query to the inputs: a single unnamed input is the table {@code PCOLLECTION}; named
   * inputs are tables by their names.
   */
  private static PCollection<Row> query(
      Map<String, PCollection<Row>> inputs, String label, SqlTransform sql) {
    if (inputs.size() == 1 && inputs.containsKey("input")) {
      return inputs.get("input").apply(label, sql);
    }
    PCollectionTuple tuple = null;
    for (Map.Entry<String, PCollection<Row>> e : inputs.entrySet()) {
      TupleTag<Row> tag = new TupleTag<>(e.getKey());
      tuple = tuple == null ? PCollectionTuple.of(tag, e.getValue()) : tuple.and(tag, e.getValue());
    }
    if (tuple == null) {
      throw new IllegalArgumentException("Sql needs at least one input");
    }
    return tuple.apply(label, sql);
  }

  private static String rootMessage(Throwable t) {
    Throwable cause = t;
    while (cause.getCause() != null && cause.getCause() != cause) cause = cause.getCause();
    String message = cause.getMessage() == null ? cause.toString() : cause.getMessage();
    return t == cause ? message : t.getMessage() + " (cause: " + message + ")";
  }

  /** A step's validated configuration. */
  private record Config(String query, List<UdfUdafProvider> packs) {

    static Config of(JsonNode node, FunctionPacks available) {
      if (node == null || !node.isObject()) {
        throw new IllegalArgumentException("Sql needs a config with a query");
      }
      for (String key : (Iterable<String>) node::fieldNames) {
        if (!CONFIG_KEYS.contains(key)) {
          throw new IllegalArgumentException(
              "unknown config key '" + key + "'; Sql takes " + CONFIG_KEYS);
        }
      }
      JsonNode query = node.path("query");
      if (!query.isTextual() || query.asText().isBlank()) {
        throw new IllegalArgumentException("config.query must be the SQL text");
      }
      List<String> names = new ArrayList<>();
      JsonNode functions = node.path("functions");
      if (!functions.isMissingNode()) {
        if (!functions.isArray()) {
          throw new IllegalArgumentException("config.functions must be a list of packs");
        }
        for (JsonNode f : functions) {
          if (!f.isTextual()) {
            throw new IllegalArgumentException("config.functions must name packs as text");
          }
          names.add(f.asText());
        }
      }
      return new Config(query.asText(), available.select(names));
    }

    SqlTransform transform(ErrorCollector errors) {
      SqlTransform sql = SqlTransform.query(query).withAutoLoading(false);
      Set<String> names = new HashSet<>();
      for (UdfUdafProvider pack : packs) {
        for (Map.Entry<String, Class<? extends BeamSqlUdf>> e : pack.getBeamSqlUdfs().entrySet()) {
          claim(names, e.getKey());
          sql = sql.registerUdf(e.getKey(), e.getValue());
        }
        for (Map.Entry<String, SerializableFunction<?, ?>> e :
            pack.getSerializableFunctionUdfs().entrySet()) {
          claim(names, e.getKey());
          sql = sql.registerUdf(e.getKey(), e.getValue());
        }
        for (Map.Entry<String, Combine.CombineFn> e : pack.getUdafs().entrySet()) {
          claim(names, e.getKey());
          sql = sql.registerUdaf(e.getKey(), e.getValue());
        }
      }
      return errors == null ? sql : sql.withErrorsTransformer(errors);
    }

    private static void claim(Set<String> names, String name) {
      if (!names.add(name.toLowerCase(java.util.Locale.ROOT))) {
        throw new IllegalArgumentException(
            "function '" + name + "' is defined by more than one of the step's packs");
      }
    }
  }

  /**
   * Beam applies the errors transformer once for each calculation in the query plan, each with its
   * own row schema. This one turns each into the common error schema and keeps the results, so the
   * step has one error output.
   */
  private static final class ErrorCollector extends PTransform<PCollection<Row>, PCollection<Row>> {
    private static final long serialVersionUID = 1L;

    private final transient List<PCollection<Row>> collected = new ArrayList<>();

    @Override
    public PCollection<Row> expand(PCollection<Row> failed) {
      PCollection<Row> out =
          failed.apply("ToErrorRows", ParDo.of(new ToErrorRow())).setRowSchema(ERROR_SCHEMA);
      collected.add(out);
      return out;
    }

    PCollection<Row> flatten(Pipeline pipeline, String label) {
      if (collected.isEmpty()) {
        return pipeline
            .apply(label + "/NoErrors", Create.empty(RowCoder.of(ERROR_SCHEMA)))
            .setRowSchema(ERROR_SCHEMA);
      }
      if (collected.size() == 1) {
        return collected.get(0);
      }
      return PCollectionList.of(collected)
          .apply(label + "/Errors", Flatten.pCollections())
          .setRowSchema(ERROR_SCHEMA);
    }
  }

  private static final class ToErrorRow extends DoFn<Row, Row> {
    private static final long serialVersionUID = 1L;

    @ProcessElement
    public void process(@Element Row failed, OutputReceiver<Row> out) {
      Row row = failed.getRow(BeamSqlRelUtils.ROW);
      String error = failed.getString(BeamSqlRelUtils.ERROR);
      out.output(
          RecordRows.row(
              new ErrorRow(
                  row == null ? "null" : RowsAsJson.toJsonText(row),
                  error == null ? "(no message)" : error)));
    }
  }
}
