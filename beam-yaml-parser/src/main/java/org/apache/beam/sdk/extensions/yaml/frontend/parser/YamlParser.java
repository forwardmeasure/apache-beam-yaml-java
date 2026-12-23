package org.apache.beam.sdk.extensions.yaml.frontend.parser;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.NullNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.io.InputStream;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.regex.Pattern;
import org.apache.beam.sdk.extensions.yaml.frontend.model.Document;
import org.apache.beam.sdk.extensions.yaml.frontend.model.InputSpec;
import org.apache.beam.sdk.extensions.yaml.frontend.model.OutputSpec;
import org.apache.beam.sdk.extensions.yaml.frontend.model.PipelineSpec;
import org.apache.beam.sdk.extensions.yaml.frontend.model.ProviderEntry;
import org.apache.beam.sdk.extensions.yaml.frontend.model.TestCase;
import org.apache.beam.sdk.extensions.yaml.frontend.model.TestElementsSpec;
import org.apache.beam.sdk.extensions.yaml.frontend.model.TransformSpec;
import org.apache.beam.sdk.extensions.yaml.frontend.model.WindowingSpec;
import org.apache.beam.sdk.extensions.yaml.frontend.model.meta.Diagnostic;
import org.apache.beam.sdk.extensions.yaml.frontend.model.meta.Origin;
import org.apache.beam.sdk.extensions.yaml.frontend.model.meta.Outcome;
import org.apache.beam.sdk.extensions.yaml.frontend.model.meta.SourceId;
import org.apache.beam.sdk.extensions.yaml.frontend.model.meta.SourceMap;
import org.apache.beam.sdk.extensions.yaml.frontend.model.meta.Span;
import org.snakeyaml.engine.v2.api.LoadSettings;
import org.snakeyaml.engine.v2.common.ScalarStyle;
import org.snakeyaml.engine.v2.composer.Composer;
import org.snakeyaml.engine.v2.exceptions.Mark;
import org.snakeyaml.engine.v2.exceptions.YamlEngineException;
import org.snakeyaml.engine.v2.nodes.AnchorNode;
import org.snakeyaml.engine.v2.nodes.MappingNode;
import org.snakeyaml.engine.v2.nodes.Node;
import org.snakeyaml.engine.v2.nodes.NodeTuple;
import org.snakeyaml.engine.v2.nodes.ScalarNode;
import org.snakeyaml.engine.v2.nodes.SequenceNode;
import org.snakeyaml.engine.v2.nodes.Tag;
import org.snakeyaml.engine.v2.parser.ParserImpl;
import org.snakeyaml.engine.v2.scanner.StreamReader;

/**
 * Pure-Java YAML 1.2 Core Schema decoder producing a typed {@link ParsedDocument}.
 *
 * <p>Decodes directly through SnakeYAML Engine's node layer so every duplicate key, unsafe tag,
 * alias/merge key, resource limit, scalar quote style, and source {@link Span} is checked before
 * constructing domain objects. Never enables arbitrary Java object instantiation.
 */
public final class YamlParser {

  private static final ObjectMapper JSON =
      org.apache.beam.sdk.extensions.yaml.frontend.model.BeamJson.mapper();
  private static final JsonNodeFactory NF = JsonNodeFactory.instance;

  private static final Set<String> YAML_11_BOOL_WORDS = Set.of("y", "n", "yes", "no", "on", "off");
  private static final Pattern LEADING_ZERO_INT = Pattern.compile("^[+-]?0[0-9]+$");
  private static final Pattern ISO_DATE_LIKE =
      Pattern.compile("^\\d{4}-\\d{2}-\\d{2}([Tt ]\\d{2}:\\d{2}:\\d{2}.*)?$");
  private static final Pattern HEX_INT = Pattern.compile("^0x[0-9a-fA-F]+$");
  private static final Pattern OCT_INT = Pattern.compile("^0o[0-7]+$");
  private static final Pattern DEC_INT = Pattern.compile("^[+-]?[0-9]+$");
  private static final Pattern FLOAT_PATTERN =
      Pattern.compile(
          "^[+-]?([0-9]+\\.[0-9]*|\\.[0-9]+)([eE][+-]?[0-9]+)?$|^[+-]?[0-9]+[eE][+-]?[0-9]+$");

  private static final Set<String> STANDARD_SCALAR_TAGS =
      Set.of(
          Tag.STR.getValue(),
          Tag.BOOL.getValue(),
          Tag.INT.getValue(),
          Tag.FLOAT.getValue(),
          Tag.NULL.getValue());

  private static final Set<String> KNOWN_ROOT_KEYS =
      Set.of("pipeline", "providers", "options", "tests");
  private static final Set<String> KNOWN_PIPELINE_KEYS =
      Set.of(
          "type",
          "windowing",
          "resource_hints",
          "transforms",
          "extra_transforms",
          "source",
          "sink");
  private static final Set<String> KNOWN_TRANSFORM_KEYS =
      Set.of(
          "type",
          "name",
          "input",
          "output",
          "output_schema",
          "windowing",
          "resource_hints",
          "config",
          "transforms",
          "extra_transforms",
          "source",
          "sink");

  private final InputPolicy policy;

  public YamlParser() {
    this(InputPolicy.strict());
  }

  public YamlParser(InputPolicy policy) {
    this.policy = policy;
  }

  public Outcome<ParsedDocument> parse(Source source) {
    SourceId sourceId = source.id();
    byte[] bytes;
    try {
      bytes = readBytesBounded(source);
    } catch (BudgetExceededException e) {
      return Outcome.failure(
          Diagnostic.error("POLICY_001", Origin.unknown(sourceId, "$"), e.getMessage()));
    } catch (IOException e) {
      return Outcome.failure(
          Diagnostic.error(
              "YAML_001",
              Origin.unknown(sourceId, "$"),
              "Failed to read YAML source: " + e.getMessage()));
    }

    if (bytes.length > policy.maxBytes()) {
      return Outcome.failure(
          Diagnostic.error(
              "POLICY_001",
              Origin.unknown(sourceId, "$"),
              "YAML document exceeds maxBytes budget ("
                  + bytes.length
                  + " > "
                  + policy.maxBytes()
                  + ")"));
    }

    String text;
    try {
      text =
          StandardCharsets.UTF_8
              .newDecoder()
              .onMalformedInput(CodingErrorAction.REPORT)
              .onUnmappableCharacter(CodingErrorAction.REPORT)
              .decode(ByteBuffer.wrap(bytes))
              .toString();
    } catch (CharacterCodingException e) {
      return Outcome.failure(
          Diagnostic.error(
              "YAML_002",
              Origin.unknown(sourceId, "$"),
              "Input is not valid UTF-8: " + e.getMessage()));
    }

    LoadSettings settings =
        LoadSettings.builder()
            .setLabel(sourceId.value())
            .setAllowDuplicateKeys(policy.allowDuplicateKeys())
            .setMaxAliasesForCollections(policy.allowAliases() ? 50 : 0)
            .build();

    List<Diagnostic> diagnostics = new ArrayList<>();
    Map<String, Span> spans = new LinkedHashMap<>();
    Set<String> present = new LinkedHashSet<>();
    Set<String> explicitNulls = new LinkedHashSet<>();
    Set<String> quoted = new LinkedHashSet<>();

    Node root;
    try {
      StreamReader reader = new StreamReader(settings, text);
      ParserImpl parser = new ParserImpl(settings, reader);
      Composer composer = new Composer(settings, parser);
      Optional<Node> first = composer.getSingleNode();
      if (first.isEmpty()) {
        return Outcome.failure(
            Diagnostic.error("YAML_003", Origin.unknown(sourceId, "$"), "YAML document is empty"));
      }
      root = first.get();
    } catch (YamlEngineException e) {
      String msg = e.getMessage() == null ? "Malformed YAML" : e.getMessage();
      String lower = msg.toLowerCase(Locale.ROOT);
      String code =
          lower.contains("multiple documents")
              ? "YAML_006"
              : (lower.contains("alias") || lower.contains("anchor")) ? "POLICY_004" : "YAML_004";
      return Outcome.failure(Diagnostic.error(code, Origin.unknown(sourceId, "$"), msg));
    }

    ParseContext ctx =
        new ParseContext(sourceId, policy, diagnostics, spans, present, explicitNulls, quoted);
    JsonNode jsonRoot = ctx.convertNode(root, "$", 0);

    if (diagnostics.stream().anyMatch(Diagnostic::isError)) {
      return Outcome.failure(diagnostics);
    }

    if (!(jsonRoot instanceof ObjectNode rootObj)) {
      return Outcome.failure(
          Diagnostic.error(
              "YAML_005",
              new Origin(sourceId, spanOf(root), "$"),
              "Top-level YAML document must be a mapping"));
    }

    Document document = bindDocument(rootObj, ctx);
    if (diagnostics.stream().anyMatch(Diagnostic::isError)) {
      return Outcome.failure(diagnostics);
    }

    SourceMap sourceMap = new SourceMap(sourceId, spans, present, explicitNulls, quoted);
    return Outcome.success(new ParsedDocument(document, sourceMap), diagnostics);
  }

  private byte[] readBytesBounded(Source source) throws IOException {
    if (source instanceof Source.TextSource t) {
      return t.utf8Bytes();
    }
    if (source instanceof Source.BytesSource b) {
      return b.content();
    }
    if (source instanceof Source.PathSource p) {
      try (InputStream in = Files.newInputStream(p.path())) {
        return readUpTo(in, policy.maxBytes());
      }
    }
    throw new IllegalStateException("Unexpected source: " + source);
  }

  private static byte[] readUpTo(InputStream in, int maxBytes) throws IOException {
    byte[] buf = in.readNBytes(maxBytes + 1);
    if (buf.length > maxBytes) {
      throw new BudgetExceededException(
          "YAML document exceeds maxBytes budget (>" + maxBytes + " bytes)");
    }
    return buf;
  }

  private Document bindDocument(ObjectNode root, ParseContext ctx) {
    // Reject unknown root keys
    for (Map.Entry<String, JsonNode> entry : root.properties()) {
      String key = entry.getKey();
      if (!KNOWN_ROOT_KEYS.contains(key)) {
        ctx.error(
            "YAML_010",
            "$." + key,
            "Unknown top-level property \""
                + key
                + "\" (allowed: pipeline, providers, options, tests)");
      }
    }

    if (!root.has("pipeline") || !root.get("pipeline").isObject()) {
      ctx.error("YAML_011", "$.pipeline", "Document must declare a \"pipeline\" mapping");
      return null;
    }

    PipelineSpec pipeline = bindPipeline((ObjectNode) root.get("pipeline"), "$.pipeline", ctx);

    List<ProviderEntry> providers = new ArrayList<>();
    if (root.has("providers")) {
      JsonNode provNode = root.get("providers");
      if (!provNode.isArray()) {
        ctx.error("YAML_012", "$.providers", "\"providers\" must be a list");
      } else {
        for (int i = 0; i < provNode.size(); i++) {
          JsonNode item = provNode.get(i);
          String pPath = "$.providers[" + i + "]";
          if (!item.isObject()) {
            ctx.error("YAML_012", pPath, "Provider entry must be a mapping");
          } else {
            providers.add(bindProvider((ObjectNode) item));
          }
        }
      }
    }

    JsonNode options = root.has("options") ? root.get("options") : null;
    if (options != null && !options.isObject() && !options.isNull()) {
      ctx.error("YAML_012", "$.options", "\"options\" must be a mapping");
    }

    List<TestCase> tests = new ArrayList<>();
    if (root.has("tests")) {
      JsonNode testsNode = root.get("tests");
      if (!testsNode.isArray()) {
        ctx.error("YAML_012", "$.tests", "\"tests\" must be a list");
      } else {
        for (int i = 0; i < testsNode.size(); i++) {
          JsonNode item = testsNode.get(i);
          String tPath = "$.tests[" + i + "]";
          if (!item.isObject()) {
            ctx.error("YAML_012", tPath, "Test entry must be a mapping");
          } else {
            tests.add(bindTestCase((ObjectNode) item, tPath, ctx));
          }
        }
      }
    }

    return new Document(pipeline, providers, options, tests);
  }

  private PipelineSpec bindPipeline(ObjectNode node, String path, ParseContext ctx) {
    for (Map.Entry<String, JsonNode> entry : node.properties()) {
      String key = entry.getKey();
      if (!KNOWN_PIPELINE_KEYS.contains(key)) {
        ctx.error("YAML_013", path + "." + key, "Unknown pipeline property \"" + key + "\"");
      }
    }
    String type = textOrNull(node, "type", path, ctx);
    if (type != null && !type.equals("composite") && !type.equals("chain")) {
      ctx.error(
          "YAML_014",
          path + ".type",
          "Invalid pipeline type \"" + type + "\" (expected \"composite\" or \"chain\")");
    }
    WindowingSpec windowing =
        node.has("windowing") && node.get("windowing").isObject()
            ? bindWindowing((ObjectNode) node.get("windowing"), path + ".windowing", ctx)
            : null;
    JsonNode resourceHints = node.get("resource_hints");
    List<TransformSpec> transforms = bindTransformList(node, "transforms", path, ctx);
    List<TransformSpec> extraTransforms = bindTransformList(node, "extra_transforms", path, ctx);
    TransformSpec source =
        node.has("source") && node.get("source").isObject()
            ? bindTransform((ObjectNode) node.get("source"), path + ".source", ctx)
            : null;
    TransformSpec sink =
        node.has("sink") && node.get("sink").isObject()
            ? bindTransform((ObjectNode) node.get("sink"), path + ".sink", ctx)
            : null;

    if (transforms.isEmpty() && (source == null || sink == null)) {
      ctx.error(
          "YAML_015",
          path,
          "Pipeline must declare either \"transforms\" or both \"source\" and \"sink\"");
    }

    return new PipelineSpec(
        type, windowing, resourceHints, transforms, extraTransforms, source, sink);
  }

  private List<TransformSpec> bindTransformList(
      ObjectNode parent, String key, String path, ParseContext ctx) {
    List<TransformSpec> result = new ArrayList<>();
    if (!parent.has(key) || parent.get(key).isNull()) {
      return result;
    }
    JsonNode arr = parent.get(key);
    String fieldPath = path + "." + key;
    if (!arr.isArray()) {
      ctx.error("YAML_016", fieldPath, "\"" + key + "\" must be a list of transforms");
      return result;
    }
    for (int i = 0; i < arr.size(); i++) {
      JsonNode item = arr.get(i);
      String itemPath = fieldPath + "[" + i + "]";
      if (!item.isObject()) {
        ctx.error("YAML_016", itemPath, "Transform entry must be a mapping");
      } else {
        result.add(bindTransform((ObjectNode) item, itemPath, ctx));
      }
    }
    return result;
  }

  private TransformSpec bindTransform(ObjectNode node, String path, ParseContext ctx) {
    String type = textOrNull(node, "type", path, ctx);
    if (type == null || type.isBlank()) {
      ctx.error("YAML_017", path + ".type", "Transform must declare a non-empty string \"type\"");
    }
    String name = textOrNull(node, "name", path, ctx);
    InputSpec input = node.has("input") ? bindInput(node.get("input"), path + ".input", ctx) : null;
    OutputSpec output =
        node.has("output") ? bindOutput(node.get("output"), path + ".output", ctx) : null;
    JsonNode outputSchema = node.get("output_schema");
    WindowingSpec windowing =
        node.has("windowing") && node.get("windowing").isObject()
            ? bindWindowing((ObjectNode) node.get("windowing"), path + ".windowing", ctx)
            : null;
    JsonNode resourceHints = node.get("resource_hints");
    JsonNode config = node.get("config");
    List<TransformSpec> transforms = bindTransformList(node, "transforms", path, ctx);
    List<TransformSpec> extraTransforms = bindTransformList(node, "extra_transforms", path, ctx);
    TransformSpec source =
        node.has("source") && node.get("source").isObject()
            ? bindTransform((ObjectNode) node.get("source"), path + ".source", ctx)
            : null;
    TransformSpec sink =
        node.has("sink") && node.get("sink").isObject()
            ? bindTransform((ObjectNode) node.get("sink"), path + ".sink", ctx)
            : null;

    Map<String, JsonNode> others = new LinkedHashMap<>();
    Iterator<Map.Entry<String, JsonNode>> it = node.properties().iterator();
    while (it.hasNext()) {
      Map.Entry<String, JsonNode> entry = it.next();
      if (!KNOWN_TRANSFORM_KEYS.contains(entry.getKey())) {
        others.put(entry.getKey(), entry.getValue());
      }
    }

    return new TransformSpec(
        type,
        name,
        input,
        output,
        outputSchema,
        windowing,
        resourceHints,
        config,
        transforms,
        extraTransforms,
        source,
        sink,
        others.isEmpty() ? null : others);
  }

  private InputSpec bindInput(JsonNode node, String path, ParseContext ctx) {
    if (node.isTextual()) {
      return new InputSpec(node.asText(), List.of(), Map.of());
    }
    if (node.isArray()) {
      List<String> list = new ArrayList<>();
      for (int i = 0; i < node.size(); i++) {
        JsonNode item = node.get(i);
        if (!item.isTextual()) {
          ctx.error(
              "YAML_018", path + "[" + i + "]", "Input list entry must be a string reference");
        } else {
          list.add(item.asText());
        }
      }
      return new InputSpec(null, list, Map.of());
    }
    if (node.isObject()) {
      Map<String, String> named = new LinkedHashMap<>();
      Iterator<Map.Entry<String, JsonNode>> it = node.properties().iterator();
      while (it.hasNext()) {
        Map.Entry<String, JsonNode> e = it.next();
        if (!e.getValue().isTextual()) {
          ctx.error("YAML_018", path + "." + e.getKey(), "Named input reference must be a string");
        } else {
          named.put(e.getKey(), e.getValue().asText());
        }
      }
      return new InputSpec(null, List.of(), named);
    }
    if (node.isNull()) {
      return null;
    }
    ctx.error("YAML_018", path, "\"input\" must be a string, list of strings, or named mapping");
    return null;
  }

  private OutputSpec bindOutput(JsonNode node, String path, ParseContext ctx) {
    if (node.isTextual()) {
      return new OutputSpec(node.asText(), Map.of());
    }
    if (node.isObject()) {
      Map<String, String> named = new LinkedHashMap<>();
      Iterator<Map.Entry<String, JsonNode>> it = node.properties().iterator();
      while (it.hasNext()) {
        Map.Entry<String, JsonNode> e = it.next();
        if (!e.getValue().isTextual()) {
          ctx.error(
              "YAML_019", path + "." + e.getKey(), "Named output declaration must be a string");
        } else {
          named.put(e.getKey(), e.getValue().asText());
        }
      }
      return new OutputSpec(null, named);
    }
    if (node.isNull()) {
      return null;
    }
    ctx.error("YAML_019", path, "\"output\" must be a string or mapping");
    return null;
  }

  private WindowingSpec bindWindowing(ObjectNode node, String path, ParseContext ctx) {
    return new WindowingSpec(
        textOrNull(node, "type", path, ctx),
        textOrNull(node, "size", path, ctx),
        textOrNull(node, "every", path, ctx),
        textOrNull(node, "gap", path, ctx),
        textOrNull(node, "allowed_lateness", path, ctx));
  }

  private ProviderEntry bindProvider(ObjectNode node) {
    String include =
        node.has("include") && node.get("include").isTextual()
            ? node.get("include").asText()
            : null;
    String type =
        node.has("type") && node.get("type").isTextual() ? node.get("type").asText() : null;
    Map<String, String> transforms = new LinkedHashMap<>();
    if (node.has("transforms") && node.get("transforms").isObject()) {
      node.get("transforms")
          .properties()
          .forEach(e -> transforms.put(e.getKey(), e.getValue().asText()));
    }
    JsonNode config = node.get("config");
    return new ProviderEntry(include, type, transforms, config);
  }

  private TestCase bindTestCase(ObjectNode node, String path, ParseContext ctx) {
    String name = textOrNull(node, "name", path, ctx);
    List<TestElementsSpec> mockInputs = bindTestElementsList(node, "mock_inputs", path, ctx);
    List<TestElementsSpec> mockOutputs = bindTestElementsList(node, "mock_outputs", path, ctx);
    List<TestElementsSpec> expectedInputs =
        bindTestElementsList(node, "expected_inputs", path, ctx);
    List<TestElementsSpec> expectedOutputs =
        bindTestElementsList(node, "expected_outputs", path, ctx);
    List<String> allowedSources = new ArrayList<>();
    if (node.has("allowed_sources") && node.get("allowed_sources").isArray()) {
      node.get("allowed_sources").forEach(n -> allowedSources.add(n.asText()));
    }
    return new TestCase(
        name, mockInputs, mockOutputs, expectedInputs, expectedOutputs, allowedSources);
  }

  private List<TestElementsSpec> bindTestElementsList(
      ObjectNode parent, String key, String path, ParseContext ctx) {
    List<TestElementsSpec> result = new ArrayList<>();
    if (!parent.has(key) || parent.get(key).isNull()) {
      return result;
    }
    JsonNode arr = parent.get(key);
    String fieldPath = path + "." + key;
    if (!arr.isArray()) {
      ctx.error("YAML_020", fieldPath, "\"" + key + "\" must be a list");
      return result;
    }
    for (int i = 0; i < arr.size(); i++) {
      JsonNode item = arr.get(i);
      String itemPath = fieldPath + "[" + i + "]";
      if (!item.isObject()) {
        ctx.error("YAML_020", itemPath, "Test elements entry must be a mapping");
        continue;
      }
      ObjectNode obj = (ObjectNode) item;
      String name = textOrNull(obj, "name", itemPath, ctx);
      List<JsonNode> elements = new ArrayList<>();
      if (obj.has("elements") && obj.get("elements").isArray()) {
        obj.get("elements").forEach(elements::add);
      }
      result.add(new TestElementsSpec(name, elements));
    }
    return result;
  }

  private static String textOrNull(
      ObjectNode node, String key, String parentPath, ParseContext ctx) {
    if (!node.has(key) || node.get(key).isNull()) {
      return null;
    }
    JsonNode val = node.get(key);
    if (!val.isTextual()) {
      ctx.error("YAML_021", parentPath + "." + key, "Property \"" + key + "\" must be a string");
      return null;
    }
    return val.asText();
  }

  private static Span spanOf(Node node) {
    if (node == null) {
      return Span.UNKNOWN;
    }
    Optional<Mark> start = node.getStartMark();
    Optional<Mark> end = node.getEndMark();
    if (start.isEmpty()) {
      return Span.UNKNOWN;
    }
    Mark s = start.get();
    Mark e = end.orElse(s);
    return new Span(s.getLine() + 1, s.getColumn() + 1, e.getLine() + 1, e.getColumn() + 1);
  }

  private static final class ParseContext {
    final SourceId sourceId;
    final InputPolicy policy;
    final List<Diagnostic> diagnostics;
    final Map<String, Span> spans;
    final Set<String> present;
    final Set<String> explicitNulls;
    final Set<String> quoted;
    int nodeCount;

    ParseContext(
        SourceId sourceId,
        InputPolicy policy,
        List<Diagnostic> diagnostics,
        Map<String, Span> spans,
        Set<String> present,
        Set<String> explicitNulls,
        Set<String> quoted) {
      this.sourceId = sourceId;
      this.policy = policy;
      this.diagnostics = diagnostics;
      this.spans = spans;
      this.present = present;
      this.explicitNulls = explicitNulls;
      this.quoted = quoted;
    }

    void error(String code, String path, String message) {
      diagnostics.add(
          Diagnostic.error(
              code, new Origin(sourceId, spans.getOrDefault(path, Span.UNKNOWN), path), message));
    }

    void warn(String code, String path, Span span, String message) {
      diagnostics.add(Diagnostic.warning(code, new Origin(sourceId, span, path), message));
    }

    JsonNode convertNode(Node node, String path, int depth) {
      if (node == null) {
        return NullNode.instance;
      }
      nodeCount++;
      if (nodeCount > policy.maxNodes()) {
        error(
            "POLICY_002",
            path,
            "YAML document exceeds maxNodes budget (" + policy.maxNodes() + ")");
        return NullNode.instance;
      }
      if (depth > policy.maxDepth()) {
        error(
            "POLICY_003",
            path,
            "YAML document exceeds maxDepth budget (" + policy.maxDepth() + ")");
        return NullNode.instance;
      }

      Span span = spanOf(node);
      spans.put(path, span);
      present.add(path);

      if (node instanceof AnchorNode) {
        if (!policy.allowAliases()) {
          diagnostics.add(
              Diagnostic.error(
                  "POLICY_004",
                  new Origin(sourceId, span, path),
                  "YAML aliases and anchors are disallowed by the input policy"));
          return NullNode.instance;
        }
        return convertNode(((AnchorNode) node).getRealNode(), path, depth + 1);
      }

      if (node.getAnchor().isPresent() && !policy.allowAliases()) {
        diagnostics.add(
            Diagnostic.error(
                "POLICY_004",
                new Origin(sourceId, span, path),
                "YAML anchors are disallowed by the input policy"));
        return NullNode.instance;
      }

      if (node instanceof ScalarNode scalar) {
        return convertScalar(scalar, path, span);
      }
      if (node instanceof SequenceNode seq) {
        checkTag(seq.getTag(), path, span, Tag.SEQ.getValue());
        ArrayNode arr = NF.arrayNode(seq.getValue().size());
        for (int i = 0; i < seq.getValue().size(); i++) {
          arr.add(convertNode(seq.getValue().get(i), path + "[" + i + "]", depth + 1));
        }
        return arr;
      }
      if (node instanceof MappingNode map) {
        checkTag(map.getTag(), path, span, Tag.MAP.getValue());
        ObjectNode obj = NF.objectNode();
        Set<String> seenKeys = new LinkedHashSet<>();
        for (NodeTuple tuple : map.getValue()) {
          Node keyNode = tuple.getKeyNode();
          if (keyNode instanceof ScalarNode kScalar
              && (Tag.MERGE.equals(kScalar.getTag())
                  || ("<<".equals(kScalar.getValue())
                      && kScalar.getScalarStyle() == ScalarStyle.PLAIN))
              && !policy.allowAliases()) {
            diagnostics.add(
                Diagnostic.error(
                    "POLICY_005",
                    new Origin(sourceId, spanOf(keyNode), path),
                    "YAML merge keys (<<) are disallowed by the input policy"));
            continue;
          }
          if (!(keyNode instanceof ScalarNode keyScalar)) {
            diagnostics.add(
                Diagnostic.error(
                    "YAML_007",
                    new Origin(sourceId, spanOf(keyNode), path),
                    "Mapping keys must be scalar strings"));
            continue;
          }
          String key = keyScalar.getValue();
          String childPath = path + "." + key;
          if (!policy.allowDuplicateKeys() && !seenKeys.add(key)) {
            diagnostics.add(
                Diagnostic.error(
                    "YAML_008",
                    new Origin(sourceId, spanOf(keyScalar), childPath),
                    "Duplicate mapping key \"" + key + "\""));
            continue;
          }
          if (policy.warnYaml11AmbiguousScalars()
              && keyScalar.getScalarStyle() == ScalarStyle.PLAIN
              && YAML_11_BOOL_WORDS.contains(key.toLowerCase(Locale.ROOT))) {
            warn(
                "YAML_090",
                childPath,
                spanOf(keyScalar),
                "Unquoted key \""
                    + key
                    + "\" is treated as a string under YAML 1.2 (PyYAML/YAML 1.1 treats it as"
                    + " boolean)");
          }
          JsonNode value = convertNode(tuple.getValueNode(), childPath, depth + 1);
          obj.set(key, value);
        }
        return obj;
      }
      diagnostics.add(
          Diagnostic.error(
              "YAML_009",
              new Origin(sourceId, span, path),
              "Unsupported YAML node kind: " + node.getNodeType()));
      return NullNode.instance;
    }

    private void checkTag(Tag tag, String path, Span span, String expected) {
      if (tag != null && !tag.getValue().equals(expected) && !policy.allowCustomTags()) {
        diagnostics.add(
            Diagnostic.error(
                "POLICY_006",
                new Origin(sourceId, span, path),
                "Custom or unsafe YAML tag \"" + tag.getValue() + "\" is disallowed"));
      }
    }

    private JsonNode convertScalar(ScalarNode scalar, String path, Span span) {
      Tag tag = scalar.getTag();
      if (tag != null
          && !STANDARD_SCALAR_TAGS.contains(tag.getValue())
          && !policy.allowCustomTags()) {
        diagnostics.add(
            Diagnostic.error(
                "POLICY_006",
                new Origin(sourceId, span, path),
                "Custom or unsafe YAML tag \"" + tag.getValue() + "\" is disallowed"));
        return NullNode.instance;
      }

      String raw = scalar.getValue();
      ScalarStyle style = scalar.getScalarStyle();
      boolean isQuoted = style == ScalarStyle.DOUBLE_QUOTED || style == ScalarStyle.SINGLE_QUOTED;
      if (isQuoted) {
        quoted.add(path);
        return NF.textNode(raw);
      }

      if (Tag.STR.equals(tag) && style != ScalarStyle.PLAIN) {
        return NF.textNode(raw);
      }

      // YAML 1.2 Core Schema resolution for plain scalars
      if (raw.isEmpty()
          || "null".equals(raw)
          || "Null".equals(raw)
          || "NULL".equals(raw)
          || "~".equals(raw)) {
        explicitNulls.add(path);
        return NullNode.instance;
      }
      if ("true".equals(raw) || "True".equals(raw) || "TRUE".equals(raw)) {
        return NF.booleanNode(true);
      }
      if ("false".equals(raw) || "False".equals(raw) || "FALSE".equals(raw)) {
        return NF.booleanNode(false);
      }

      if (policy.warnYaml11AmbiguousScalars() && style == ScalarStyle.PLAIN) {
        if (YAML_11_BOOL_WORDS.contains(raw.toLowerCase(Locale.ROOT))) {
          warn(
              "YAML_090",
              path,
              span,
              "Unquoted scalar \""
                  + raw
                  + "\" is a string in YAML 1.2 Core Schema (differs from PyYAML/YAML 1.1"
                  + " boolean)");
        } else if (LEADING_ZERO_INT.matcher(raw).matches()) {
          warn(
              "YAML_091",
              path,
              span,
              "Unquoted leading-zero integer \""
                  + raw
                  + "\" is base-10 in YAML 1.2 (quote it if it is an identifier)");
        } else if (ISO_DATE_LIKE.matcher(raw).matches()) {
          warn(
              "YAML_092",
              path,
              span,
              "Unquoted date-like scalar \""
                  + raw
                  + "\" is preserved as a string in YAML 1.2 Core Schema");
        }
      }

      if (HEX_INT.matcher(raw).matches()) {
        return numberNode(new BigInteger(raw.substring(2), 16));
      }
      if (OCT_INT.matcher(raw).matches()) {
        return numberNode(new BigInteger(raw.substring(2), 8));
      }
      if (DEC_INT.matcher(raw).matches()) {
        return numberNode(new BigInteger(raw));
      }
      if (FLOAT_PATTERN.matcher(raw).matches()) {
        return NF.numberNode(new BigDecimal(raw));
      }
      return NF.textNode(raw);
    }

    private static JsonNode numberNode(BigInteger value) {
      if (value.compareTo(BigInteger.valueOf(Long.MIN_VALUE)) >= 0
          && value.compareTo(BigInteger.valueOf(Long.MAX_VALUE)) <= 0) {
        return NF.numberNode(value.longValue());
      }
      return NF.numberNode(value);
    }
  }

  private static final class BudgetExceededException extends RuntimeException {
    BudgetExceededException(String message) {
      super(message);
    }
  }
}
