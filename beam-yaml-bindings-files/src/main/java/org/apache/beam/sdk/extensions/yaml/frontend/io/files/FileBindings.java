package org.apache.beam.sdk.extensions.yaml.frontend.io.files;

import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.NodeBinding;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.SchemaConverter;
import org.apache.beam.sdk.extensions.yaml.frontend.model.OutputRef;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.BindingDescriptor;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.PlannedNode;
import org.apache.beam.sdk.io.TextIO;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.MapElements;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.transforms.SimpleFunction;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.Row;
import org.apache.beam.sdk.values.TypeDescriptors;

/**
 * Pure-Java bindings for {@code ReadFromText} and {@code WriteToText} using Apache Beam {@link
 * TextIO}.
 *
 * <p>Enforces an optional host-supplied allowed directory prefix to prevent path traversal outside
 * approved directories.
 */
public final class FileBindings {

  private FileBindings() {}

  public static Map<String, NodeBinding> all() {
    return all(null);
  }

  public static Map<String, NodeBinding> all(Path allowedRoot) {
    Map<String, NodeBinding> map = new LinkedHashMap<>();
    NodeBinding read = readFromText(allowedRoot);
    NodeBinding write = writeToText(allowedRoot);
    map.put(read.descriptor().yamlType(), read);
    map.put(write.descriptor().yamlType(), write);
    return map;
  }

  public static NodeBinding readFromText(Path allowedRoot) {
    BindingDescriptor desc =
        new BindingDescriptor(
            "ReadFromText", "beam-yaml.files.read-text", "1.0.0", true, false, false, "sdk");
    return new NodeBinding() {
      @Override
      public BindingDescriptor descriptor() {
        return desc;
      }

      @Override
      public Map<String, PCollection<Row>> apply(
          Pipeline pipeline, PlannedNode node, Map<String, PCollection<Row>> inputs) {
        String rawPath = node.config().path("path").asText();
        validatePath(rawPath, allowedRoot);
        String format = node.config().path("format").asText("text").toLowerCase();
        String delimiter = node.config().path("delimiter").asText(",");
        Schema outSchema =
            SchemaConverter.toBeamSchema(node.outputs().get(OutputRef.MAIN).schema());

        PCollection<String> lines =
            pipeline.apply(node.beamLabel() + "/Read", TextIO.read().from(rawPath));
        PCollection<Row> rows;
        if ("csv".equals(format)) {
          rows =
              lines
                  .apply(
                      node.beamLabel() + "/ParseCsv",
                      ParDo.of(new CsvToRowDoFn(outSchema, delimiter)))
                  .setRowSchema(outSchema);
        } else {
          rows =
              lines
                  .apply(
                      node.beamLabel() + "/WrapLine",
                      MapElements.via(
                          new SimpleFunction<String, Row>() {
                            @Override
                            public Row apply(String line) {
                              return Row.withSchema(outSchema).addValue(line).build();
                            }
                          }))
                  .setRowSchema(outSchema);
        }
        return Map.of(OutputRef.MAIN, rows);
      }
    };
  }

  public static NodeBinding writeToText(Path allowedRoot) {
    BindingDescriptor desc =
        new BindingDescriptor(
            "WriteToText", "beam-yaml.files.write-text", "1.0.0", false, true, false, "sdk");
    return new NodeBinding() {
      @Override
      public BindingDescriptor descriptor() {
        return desc;
      }

      @Override
      public Map<String, PCollection<Row>> apply(
          Pipeline pipeline, PlannedNode node, Map<String, PCollection<Row>> inputs) {
        String rawPath = node.config().path("path").asText();
        validatePath(rawPath, allowedRoot);
        String suffix = node.config().path("file_name_suffix").asText("");
        int shards = node.config().path("num_shards").asInt(0);
        String format = node.config().path("format").asText("csv").toLowerCase();
        PCollection<Row> in = inputs.values().iterator().next();

        PCollection<String> formatted =
            in.apply(
                node.beamLabel() + "/Format",
                MapElements.into(TypeDescriptors.strings()).via(row -> formatRow(row, format)));

        TextIO.Write write = TextIO.write().to(rawPath);
        if (!suffix.isEmpty()) {
          write = write.withSuffix(suffix);
        }
        if (shards > 0) {
          write = write.withNumShards(shards);
        }
        formatted.apply(node.beamLabel() + "/Write", write);
        return Map.of();
      }
    };
  }

  private static String formatRow(Row row, String format) {
    if ("text".equals(format) && row.getFieldCount() == 1) {
      Object v = row.getValue(0);
      return v == null ? "" : v.toString();
    }
    StringBuilder sb = new StringBuilder();
    for (int i = 0; i < row.getFieldCount(); i++) {
      if (i > 0) {
        sb.append(',');
      }
      Object v = row.getValue(i);
      sb.append(v == null ? "" : v.toString());
    }
    return sb.toString();
  }

  private static void validatePath(String rawPath, Path allowedRoot) {
    if (allowedRoot == null) {
      return;
    }
    if (rawPath.contains("://")) {
      throw new SecurityException("URL schemes are not permitted by file allowlist: " + rawPath);
    }
    Path normalizedRoot = allowedRoot.toAbsolutePath().normalize();
    Path normalizedTarget = Path.of(rawPath).toAbsolutePath().normalize();
    if (!normalizedTarget.startsWith(normalizedRoot)) {
      throw new SecurityException(
          "Path \"" + rawPath + "\" escapes allowed root \"" + normalizedRoot + "\"");
    }
  }

  private static final class CsvToRowDoFn extends DoFn<String, Row> {
    private final Schema schema;
    private final String delimiter;

    CsvToRowDoFn(Schema schema, String delimiter) {
      this.schema = Objects.requireNonNull(schema, "schema");
      this.delimiter = delimiter;
    }

    @ProcessElement
    public void process(@Element String line, OutputReceiver<Row> out) {
      String[] parts = line.split(java.util.regex.Pattern.quote(delimiter), -1);
      if (parts.length != schema.getFieldCount()) {
        throw new IllegalArgumentException(
            "CSV line has " + parts.length + " columns, expected " + schema.getFieldCount());
      }
      Row.Builder b = Row.withSchema(schema);
      for (int i = 0; i < parts.length; i++) {
        Schema.Field f = schema.getField(i);
        b.addValue(parseScalar(parts[i], f.getType().getTypeName()));
      }
      out.output(b.build());
    }

    private static Object parseScalar(String raw, Schema.TypeName type) {
      return switch (type) {
        case STRING -> raw;
        case INT64 -> Long.parseLong(raw.trim());
        case BOOLEAN -> Boolean.parseBoolean(raw.trim());
        case DECIMAL -> new java.math.BigDecimal(raw.trim());
        default -> raw;
      };
    }
  }
}
