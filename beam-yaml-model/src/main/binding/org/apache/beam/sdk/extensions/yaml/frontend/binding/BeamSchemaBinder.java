package org.apache.beam.sdk.extensions.yaml.frontend.binding;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.TreeSet;
import org.snakeyaml.engine.v2.api.Load;
import org.snakeyaml.engine.v2.api.LoadSettings;

/**
 * Pure-Java build-time schema adapter.
 *
 * <p>Reads the pinned upstream {@code pipeline.schema.yaml}, verifies its SHA-256 against
 * {@code provenance.properties}, merges reviewed supplements, and writes two derived build artifacts
 * strictly under {@code target/} (never checked into source control):
 *
 * <ol>
 *   <li>{@code beam-yaml-dialect.schema.json}: the authoritative merged Draft-07 JSON Schema.
 *   <li>{@code beam-yaml-binding.openapi.json}: an OpenAPI 3.0.3 specification suitable for
 *       {@code openapi-generator-maven-plugin} with {@code modelsAsRecords=true}.
 * </ol>
 */
public final class BeamSchemaBinder {

  private static final ObjectMapper JSON =
      new ObjectMapper().enable(SerializationFeature.INDENT_OUTPUT);

  private static final Set<String> SYNTHETIC_KEYS = Set.of("__line__", "__uuid__");

  private BeamSchemaBinder() {}

  public static void main(String[] args) throws IOException {
    if (args.length != 5) {
      throw new IllegalArgumentException(
          "Usage: BeamSchemaBinder <upstreamSchema> <provenanceFile> <supplementsSchema> "
              + "<dialectOutput> <bindingOutput>");
    }
    Path upstreamPath = Path.of(args[0]);
    Path provenancePath = Path.of(args[1]);
    Path supplementsPath = Path.of(args[2]);
    Path dialectOut = Path.of(args[3]);
    Path bindingOut = Path.of(args[4]);

    verifyChecksum(upstreamPath, provenancePath);

    ObjectNode upstream = loadYamlAsJson(upstreamPath);
    ObjectNode supplements = loadYamlAsJson(supplementsPath);

    ObjectNode dialect = mergeDialect(upstream, supplements);
    ObjectNode binding = buildOpenApiBinding(dialect);

    Files.createDirectories(dialectOut.getParent());
    Files.createDirectories(bindingOut.getParent());
    Files.writeString(dialectOut, JSON.writeValueAsString(dialect) + "\n", StandardCharsets.UTF_8);
    Files.writeString(bindingOut, JSON.writeValueAsString(binding) + "\n", StandardCharsets.UTF_8);
  }

  private static void verifyChecksum(Path schemaFile, Path provenanceFile) throws IOException {
    Properties props = new Properties();
    try (var in = Files.newBufferedReader(provenanceFile, StandardCharsets.UTF_8)) {
      props.load(in);
    }
    String expected = props.getProperty("sha256");
    if (expected == null || expected.isBlank()) {
      throw new IllegalStateException("Missing sha256 in " + provenanceFile);
    }
    String actual = sha256(Files.readAllBytes(schemaFile));
    if (!expected.equalsIgnoreCase(actual)) {
      throw new IllegalStateException(
          "Checksum mismatch for " + schemaFile + ": expected " + expected + ", got " + actual);
    }
  }

  private static String sha256(byte[] data) {
    try {
      return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(data));
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException(e);
    }
  }

  private static ObjectNode loadYamlAsJson(Path path) throws IOException {
    LoadSettings settings = LoadSettings.builder().setLabel(path.toString()).build();
    Object loaded = new Load(settings).loadFromString(Files.readString(path, StandardCharsets.UTF_8));
    JsonNode node = JSON.valueToTree(loaded);
    if (!(node instanceof ObjectNode obj)) {
      throw new IllegalStateException("Expected YAML mapping at root of " + path);
    }
    return obj;
  }

  private static ObjectNode mergeDialect(ObjectNode upstream, ObjectNode supplements) {
    ObjectNode dialect = upstream.deepCopy();
    ObjectNode defs = (ObjectNode) dialect.get("$defs");

    // Apply documented upstream fix: testElementsSpec.properties.elements.item -> items
    if (supplements.path("fixes").path("testElementsSpec_elements_items").asBoolean(false)) {
      ObjectNode elements = (ObjectNode) defs.at("/testElementsSpec/properties/elements");
      if (elements.has("item") && !elements.has("items")) {
        JsonNode itemSchema = elements.remove("item");
        elements.set("items", itemSchema);
      }
    }

    // Merge supplement $defs (allowing explicit replacement only for empty TODO stubs like windowing)
    ObjectNode supDefs = (ObjectNode) supplements.path("$defs");
    Iterator<Map.Entry<String, JsonNode>> it = supDefs.properties().iterator();
    while (it.hasNext()) {
      Map.Entry<String, JsonNode> entry = it.next();
      String name = entry.getKey();
      JsonNode existing = defs.get(name);
      if (existing != null && !existing.isEmpty()) {
        throw new IllegalStateException(
            "Supplement must not override non-empty upstream definition: " + name);
      }
      defs.set(name, entry.getValue().deepCopy());
    }
    return dialect;
  }

  private static ObjectNode buildOpenApiBinding(ObjectNode dialect) {
    ObjectNode defs = (ObjectNode) dialect.get("$defs");
    ObjectNode schemas = JSON.createObjectNode();

    // Root Document model
    ObjectNode docProps = JSON.createObjectNode();
    docProps.set("pipeline", refSchema("PipelineSpec"));
    docProps.set("providers", arraySchema(refSchema("ProviderEntry")));
    docProps.set("options", freeObjectSchema("Pipeline runner/application options."));
    docProps.set("tests", arraySchema(refSchema("TestCase")));
    ObjectNode doc = objectSchema("Root Apache Beam YAML document.", docProps, List.of("pipeline"));
    schemas.set("Document", doc);

    // PipelineSpec model (top-level pipeline: block)
    ObjectNode pipeProps = JSON.createObjectNode();
    pipeProps.set("type", stringSchema("Pipeline graph type: composite or chain."));
    pipeProps.set("windowing", refSchema("WindowingSpec"));
    pipeProps.set("resource_hints", freeObjectSchema("Pipeline-level resource hints."));
    pipeProps.set("transforms", arraySchema(refSchema("TransformSpec")));
    pipeProps.set("extra_transforms", arraySchema(refSchema("TransformSpec")));
    pipeProps.set("source", refSchema("TransformSpec"));
    pipeProps.set("sink", refSchema("TransformSpec"));
    schemas.set("PipelineSpec", objectSchema("Top-level pipeline definition.", pipeProps, List.of()));

    // TransformSpec model (regular, chain, or composite transform)
    ObjectNode txProps = JSON.createObjectNode();
    txProps.set("type", stringSchema("Transform type identifier."));
    txProps.set("name", stringSchema("Optional unique transform name in scope."));
    txProps.set("input", refSchema("InputSpec"));
    txProps.set("output", refSchema("OutputSpec"));
    txProps.set("output_schema", freeObjectSchema("Optional declared output schema."));
    txProps.set("windowing", refSchema("WindowingSpec"));
    txProps.set("resource_hints", freeObjectSchema("Transform-level resource hints."));
    txProps.set("config", freeObjectSchema("Raw transform configuration mapping."));
    txProps.set("transforms", arraySchema(refSchema("TransformSpec")));
    txProps.set("extra_transforms", arraySchema(refSchema("TransformSpec")));
    txProps.set("source", refSchema("TransformSpec"));
    txProps.set("sink", refSchema("TransformSpec"));
    txProps.set("others", anySetterMapSchema("Additional properties preserved for round-trip fidelity."));
    schemas.set(
        "TransformSpec",
        objectSchema("Transform declaration (atomic, chain, or composite).", txProps, List.of("type")));

    // InputSpec model: union of single ref string, ordered list (flatten), or named map (join)
    ObjectNode inputProps = JSON.createObjectNode();
    inputProps.set("single", stringSchema("Single input reference (transform or transform.output)."));
    inputProps.set("list", arraySchema(stringSchema("Input reference.")));
    inputProps.set("named", stringMapSchema("Named input map (port -> reference)."));
    schemas.set("InputSpec", objectSchema("Transform input reference union.", inputProps, List.of()));

    // OutputSpec model: union of single string or named map
    ObjectNode outputProps = JSON.createObjectNode();
    outputProps.set("single", stringSchema("Single output tag name."));
    outputProps.set("named", stringMapSchema("Named output tags mapping."));
    schemas.set("OutputSpec", objectSchema("Transform output declaration union.", outputProps, List.of()));

    // ProviderEntry model: covers both provider and providerInclude
    ObjectNode provProps = JSON.createObjectNode();
    provProps.set("include", stringSchema("Include path for external provider definition."));
    provProps.set("type", stringSchema("Provider type."));
    provProps.set("transforms", stringMapSchema("Mapping of exposed transform name to provider ID."));
    provProps.set("config", freeObjectSchema("Provider configuration mapping."));
    schemas.set("ProviderEntry", objectSchema("Provider or provider include entry.", provProps, List.of()));

    // TestCase & TestElementsSpec
    ObjectNode testElProps = JSON.createObjectNode();
    testElProps.set("name", stringSchema("Target transform or transform.output name."));
    testElProps.set("elements", arraySchema(freeObjectSchema("Row element mapping.")));
    schemas.set("TestElementsSpec", objectSchema("Expected or mocked elements specification.", testElProps, List.of()));

    ObjectNode testProps = JSON.createObjectNode();
    testProps.set("name", stringSchema("Test case name."));
    testProps.set("mock_inputs", arraySchema(refSchema("TestElementsSpec")));
    testProps.set("mock_outputs", arraySchema(refSchema("TestElementsSpec")));
    testProps.set("expected_inputs", arraySchema(refSchema("TestElementsSpec")));
    testProps.set("expected_outputs", arraySchema(refSchema("TestElementsSpec")));
    testProps.set("allowed_sources", arraySchema(stringSchema("Approved source transform name.")));
    schemas.set("TestCase", objectSchema("Declarative YAML test case.", testProps, List.of()));

    // Convert every supplemental $def directly (windowing + transform configs)
    Map<String, String> defNameMap = new LinkedHashMap<>();
    defNameMap.put("windowing", "WindowingSpec");
    Iterator<Map.Entry<String, JsonNode>> defIt = defs.properties().iterator();
    Set<String> coreUpstreamDefs =
        Set.of(
            "transformBase",
            "nestedTransform",
            "implicitInputOutputs",
            "transform",
            "resource_hints",
            "provider",
            "providerInclude",
            "providerOrProviderInclude",
            "testElementsSpec",
            "testSpec");
    while (defIt.hasNext()) {
      Map.Entry<String, JsonNode> entry = defIt.next();
      String key = entry.getKey();
      if (coreUpstreamDefs.contains(key)) {
        continue;
      }
      String modelName = defNameMap.getOrDefault(key, upperFirst(key));
      schemas.set(modelName, convertSchemaNode(entry.getValue(), defNameMap));
    }

    // Wrap OpenAPI 3.0.3 envelope with deterministic sorted component keys
    ObjectNode sortedSchemas = JSON.createObjectNode();
    TreeSet<String> keys = new TreeSet<>();
    schemas.properties().forEach(e -> keys.add(e.getKey()));
    for (String k : keys) {
      sortedSchemas.set(k, schemas.get(k));
    }

    ObjectNode root = JSON.createObjectNode();
    root.put("openapi", "3.0.3");
    ObjectNode info = JSON.createObjectNode();
    info.put("title", "Apache Beam YAML Definition Model (Binding Form)");
    info.put("version", "2.78.0");
    root.set("info", info);
    root.set("paths", JSON.createObjectNode());
    ObjectNode components = JSON.createObjectNode();
    components.set("schemas", sortedSchemas);
    root.set("components", components);
    return root;
  }

  private static JsonNode convertSchemaNode(JsonNode node, Map<String, String> defNameMap) {
    if (!node.isObject()) {
      return node.deepCopy();
    }
    ObjectNode src = (ObjectNode) node;
    if (src.has("$ref")) {
      String raw = src.get("$ref").asText();
      String name = raw.substring("#/$defs/".length());
      String target = defNameMap.getOrDefault(name, upperFirst(name));
      return refSchema(target);
    }
    ObjectNode out = JSON.createObjectNode();
    if (src.has("description")) {
      out.set("description", src.get("description"));
    }
    String type = src.path("type").asText("");
    if ("object".equals(type) || src.has("properties")) {
      out.put("type", "object");
      ObjectNode outProps = JSON.createObjectNode();
      JsonNode props = src.path("properties");
      if (props.isObject()) {
        Iterator<Map.Entry<String, JsonNode>> it = props.properties().iterator();
        while (it.hasNext()) {
          Map.Entry<String, JsonNode> e = it.next();
          if (SYNTHETIC_KEYS.contains(e.getKey())) {
            continue;
          }
          outProps.set(e.getKey(), convertSchemaNode(e.getValue(), defNameMap));
        }
      }
      if (!outProps.isEmpty()) {
        out.set("properties", outProps);
        if (src.has("required") && src.get("required").isArray()) {
          out.set("required", src.get("required").deepCopy());
        }
        out.put("additionalProperties", false);
      } else {
        // Pure map or free-form object -> JsonNode via typeMappings
        JsonNode ap = src.get("additionalProperties");
        if (ap != null && ap.isObject()) {
          out.set("additionalProperties", convertSchemaNode(ap, defNameMap));
        } else if (ap != null && ap.isBoolean() && ap.asBoolean()) {
          out.set("additionalProperties", JSON.createObjectNode());
        }
      }
      return out;
    }
    if ("array".equals(type)) {
      out.put("type", "array");
      out.set("items", convertSchemaNode(src.path("items"), defNameMap));
      return out;
    }
    if ("integer".equals(type)) {
      out.put("type", "integer");
      out.put("format", "int64");
      return out;
    }
    if (!type.isEmpty()) {
      out.put("type", type);
      return out;
    }
    // Free-form schema (e.g., `additionalProperties: true` property value) -> JsonNode
    return JSON.createObjectNode();
  }

  private static ObjectNode objectSchema(
      String description, ObjectNode properties, List<String> required) {
    ObjectNode node = JSON.createObjectNode();
    node.put("type", "object");
    node.put("description", description);
    node.set("properties", properties);
    if (!required.isEmpty()) {
      ArrayNode req = JSON.createArrayNode();
      required.forEach(req::add);
      node.set("required", req);
    }
    node.put("additionalProperties", false);
    return node;
  }

  private static ObjectNode refSchema(String name) {
    return JSON.createObjectNode().put("$ref", "#/components/schemas/" + name);
  }

  private static ObjectNode arraySchema(JsonNode items) {
    ObjectNode arr = JSON.createObjectNode();
    arr.put("type", "array");
    arr.set("items", items);
    return arr;
  }

  private static ObjectNode stringSchema(String description) {
    return JSON.createObjectNode().put("type", "string").put("description", description);
  }

  private static ObjectNode freeObjectSchema(String description) {
    return JSON.createObjectNode()
        .put("type", "object")
        .put("description", description)
        .put("x-java-type", "com.fasterxml.jackson.databind.JsonNode");
  }

  private static ObjectNode stringMapSchema(String description) {
    ObjectNode map = JSON.createObjectNode();
    map.put("type", "object");
    map.put("description", description);
    map.set("additionalProperties", JSON.createObjectNode().put("type", "string"));
    return map;
  }

  private static ObjectNode anySetterMapSchema(String description) {
    return JSON.createObjectNode()
        .put("type", "object")
        .put("description", description)
        .put("x-java-type", "java.util.Map<String, com.fasterxml.jackson.databind.JsonNode>")
        .put(
            "x-java-field-annotation",
            "@com.fasterxml.jackson.annotation.JsonAnySetter"
                + " @com.fasterxml.jackson.annotation.JsonAnyGetter");
  }

  private static String upperFirst(String s) {
    if (s.isEmpty()) {
      return s;
    }
    return Character.toUpperCase(s.charAt(0)) + s.substring(1);
  }
}
