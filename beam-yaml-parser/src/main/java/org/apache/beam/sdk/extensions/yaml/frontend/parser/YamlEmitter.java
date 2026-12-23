package org.apache.beam.sdk.extensions.yaml.frontend.parser;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.beam.sdk.extensions.yaml.frontend.model.Document;
import org.apache.beam.sdk.extensions.yaml.frontend.model.InputSpec;
import org.apache.beam.sdk.extensions.yaml.frontend.model.OutputSpec;
import org.apache.beam.sdk.extensions.yaml.frontend.model.PipelineSpec;
import org.apache.beam.sdk.extensions.yaml.frontend.model.ProviderEntry;
import org.apache.beam.sdk.extensions.yaml.frontend.model.TestCase;
import org.apache.beam.sdk.extensions.yaml.frontend.model.TestElementsSpec;
import org.apache.beam.sdk.extensions.yaml.frontend.model.TransformSpec;
import org.apache.beam.sdk.extensions.yaml.frontend.model.WindowingSpec;
import org.apache.beam.sdk.extensions.yaml.frontend.model.meta.Outcome;
import org.snakeyaml.engine.v2.api.Dump;
import org.snakeyaml.engine.v2.api.DumpSettings;
import org.snakeyaml.engine.v2.common.FlowStyle;
import org.snakeyaml.engine.v2.common.ScalarStyle;
import org.snakeyaml.engine.v2.nodes.Tag;
import org.snakeyaml.engine.v2.representer.StandardRepresenter;

/**
 * Emits a typed {@link Document} back to YAML 1.2 preserving field order, string quoting (for IDs
 * like {@code "001"}), and semantic round-trip equivalence.
 */
public final class YamlEmitter {

  private final Dump dump;

  public YamlEmitter() {
    DumpSettings settings =
        DumpSettings.builder()
            .setDefaultFlowStyle(FlowStyle.BLOCK)
            .setIndent(2)
            .setIndicatorIndent(0)
            .build();
    StandardRepresenter representer =
        new StandardRepresenter(settings) {
          {
            this.representers.put(
                String.class,
                data -> {
                  String text = (String) data;
                  boolean looksNumericOrBool =
                      text.isEmpty()
                          || text.matches("^[+-]?[0-9]+(\\.[0-9]+)?([eE][+-]?[0-9]+)?$")
                          || text.equalsIgnoreCase("true")
                          || text.equalsIgnoreCase("false")
                          || text.equalsIgnoreCase("null")
                          || text.equals("~");
                  return representScalar(
                      Tag.STR,
                      text,
                      looksNumericOrBool ? ScalarStyle.DOUBLE_QUOTED : ScalarStyle.PLAIN);
                });
          }
        };
    this.dump = new Dump(settings, representer);
  }

  public Outcome<String> emit(Document document) {
    Map<String, Object> root = new LinkedHashMap<>();
    root.put("pipeline", toPipelineMap(document.pipeline()));
    if (!document.providers().isEmpty()) {
      List<Object> provs = new ArrayList<>();
      for (ProviderEntry p : document.providers()) {
        provs.add(toProviderMap(p));
      }
      root.put("providers", provs);
    }
    if (document.options() != null && !document.options().isNull()) {
      root.put("options", toJavaValue(document.options()));
    }
    if (!document.tests().isEmpty()) {
      List<Object> tests = new ArrayList<>();
      for (TestCase t : document.tests()) {
        tests.add(toTestMap(t));
      }
      root.put("tests", tests);
    }
    return Outcome.success(dump.dumpToString(root));
  }

  private Map<String, Object> toPipelineMap(PipelineSpec p) {
    Map<String, Object> m = new LinkedHashMap<>();
    putIfNotNull(m, "type", p.type());
    putIfNotNull(m, "windowing", p.windowing() == null ? null : toWindowingMap(p.windowing()));
    putIfNotNull(m, "resource_hints", toJavaValueOrNull(p.resourceHints()));
    if (!p.transforms().isEmpty()) {
      m.put("transforms", p.transforms().stream().map(this::toTransformMap).toList());
    }
    if (!p.extraTransforms().isEmpty()) {
      m.put("extra_transforms", p.extraTransforms().stream().map(this::toTransformMap).toList());
    }
    putIfNotNull(m, "source", p.source() == null ? null : toTransformMap(p.source()));
    putIfNotNull(m, "sink", p.sink() == null ? null : toTransformMap(p.sink()));
    return m;
  }

  private Map<String, Object> toTransformMap(TransformSpec t) {
    Map<String, Object> m = new LinkedHashMap<>();
    putIfNotNull(m, "type", t.type());
    putIfNotNull(m, "name", t.name());
    putIfNotNull(m, "input", t.input() == null ? null : toInputValue(t.input()));
    putIfNotNull(m, "output", t.output() == null ? null : toOutputValue(t.output()));
    putIfNotNull(m, "output_schema", toJavaValueOrNull(t.outputSchema()));
    putIfNotNull(m, "windowing", t.windowing() == null ? null : toWindowingMap(t.windowing()));
    putIfNotNull(m, "resource_hints", toJavaValueOrNull(t.resourceHints()));
    putIfNotNull(m, "config", toJavaValueOrNull(t.config()));
    if (!t.transforms().isEmpty()) {
      m.put("transforms", t.transforms().stream().map(this::toTransformMap).toList());
    }
    if (!t.extraTransforms().isEmpty()) {
      m.put("extra_transforms", t.extraTransforms().stream().map(this::toTransformMap).toList());
    }
    putIfNotNull(m, "source", t.source() == null ? null : toTransformMap(t.source()));
    putIfNotNull(m, "sink", t.sink() == null ? null : toTransformMap(t.sink()));
    if (t.others() != null) {
      t.others().forEach((k, v) -> m.put(k, toJavaValue(v)));
    }
    return m;
  }

  private Object toInputValue(InputSpec input) {
    if (input.single() != null) {
      return input.single();
    }
    if (!input._list().isEmpty()) {
      return new ArrayList<>(input._list());
    }
    if (!input.named().isEmpty()) {
      return new LinkedHashMap<>(input.named());
    }
    return null;
  }

  private Object toOutputValue(OutputSpec output) {
    if (output.single() != null) {
      return output.single();
    }
    if (!output.named().isEmpty()) {
      return new LinkedHashMap<>(output.named());
    }
    return null;
  }

  private Map<String, Object> toWindowingMap(WindowingSpec w) {
    Map<String, Object> m = new LinkedHashMap<>();
    putIfNotNull(m, "type", w.type());
    putIfNotNull(m, "size", w.size());
    putIfNotNull(m, "every", w.every());
    putIfNotNull(m, "gap", w.gap());
    putIfNotNull(m, "allowed_lateness", w.allowedLateness());
    return m;
  }

  private Map<String, Object> toProviderMap(ProviderEntry p) {
    Map<String, Object> m = new LinkedHashMap<>();
    putIfNotNull(m, "include", p.include());
    putIfNotNull(m, "type", p.type());
    if (!p.transforms().isEmpty()) {
      m.put("transforms", new LinkedHashMap<>(p.transforms()));
    }
    putIfNotNull(m, "config", toJavaValueOrNull(p.config()));
    return m;
  }

  private Map<String, Object> toTestMap(TestCase t) {
    Map<String, Object> m = new LinkedHashMap<>();
    putIfNotNull(m, "name", t.name());
    if (!t.mockInputs().isEmpty()) {
      m.put("mock_inputs", t.mockInputs().stream().map(this::toTestElementsMap).toList());
    }
    if (!t.mockOutputs().isEmpty()) {
      m.put("mock_outputs", t.mockOutputs().stream().map(this::toTestElementsMap).toList());
    }
    if (!t.expectedInputs().isEmpty()) {
      m.put("expected_inputs", t.expectedInputs().stream().map(this::toTestElementsMap).toList());
    }
    if (!t.expectedOutputs().isEmpty()) {
      m.put("expected_outputs", t.expectedOutputs().stream().map(this::toTestElementsMap).toList());
    }
    if (!t.allowedSources().isEmpty()) {
      m.put("allowed_sources", new ArrayList<>(t.allowedSources()));
    }
    return m;
  }

  private Map<String, Object> toTestElementsMap(TestElementsSpec s) {
    Map<String, Object> m = new LinkedHashMap<>();
    putIfNotNull(m, "name", s.name());
    m.put("elements", s.elements().stream().map(this::toJavaValue).toList());
    return m;
  }

  private Object toJavaValueOrNull(JsonNode node) {
    return node == null ? null : toJavaValue(node);
  }

  private Object toJavaValue(JsonNode node) {
    if (node == null || node.isNull()) {
      return null;
    }
    if (node.isTextual()) {
      return node.asText();
    }
    if (node.isBoolean()) {
      return node.booleanValue();
    }
    if (node.isIntegralNumber()) {
      return node.canConvertToLong() ? node.longValue() : node.bigIntegerValue();
    }
    if (node.isFloatingPointNumber()) {
      return node.decimalValue();
    }
    if (node.isArray()) {
      List<Object> list = new ArrayList<>(node.size());
      for (JsonNode item : node) {
        list.add(toJavaValue(item));
      }
      return list;
    }
    if (node.isObject()) {
      Map<String, Object> map = new LinkedHashMap<>();
      Iterator<Map.Entry<String, JsonNode>> it = node.properties().iterator();
      while (it.hasNext()) {
        Map.Entry<String, JsonNode> e = it.next();
        map.put(e.getKey(), toJavaValue(e.getValue()));
      }
      return map;
    }
    return node.asText();
  }

  private static void putIfNotNull(Map<String, Object> map, String key, Object value) {
    if (value != null) {
      map.put(key, value);
    }
  }
}
