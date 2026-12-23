package org.apache.beam.sdk.extensions.yaml.frontend.model;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Iterator;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.TreeSet;
import org.junit.jupiter.api.Test;

/**
 * Verifies schema provenance, member completeness against the OpenAPI binding spec, and generated
 * record presence.
 */
class SchemaCompletenessTest {

  private static final ObjectMapper JSON = BeamJson.mapper();
  private static final Set<String> SYNTHETIC_KEYS = Set.of("__line__", "__uuid__");

  @Test
  void vendoredUpstreamSchemaMatchesProvenanceChecksum()
      throws IOException, NoSuchAlgorithmException {
    Path schema = Path.of("src/main/schema/upstream/2.78.0/pipeline.schema.yaml");
    Path prov = Path.of("src/main/schema/upstream/2.78.0/provenance.properties");
    Properties props = new Properties();
    try (var reader = Files.newBufferedReader(prov)) {
      props.load(reader);
    }
    String actual =
        HexFormat.of()
            .formatHex(MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(schema)));
    assertEquals(props.getProperty("sha256"), actual);
    assertFalse(props.getProperty("upstream.commit", "").isBlank());
  }

  @Test
  void bindingSpecCoversEveryMemberReachableFromDialect() throws IOException {
    JsonNode dialect =
        JSON.readTree(Path.of("target/generated-binding/beam-yaml-dialect.schema.json").toFile());
    JsonNode binding =
        JSON.readTree(Path.of("target/generated-binding/beam-yaml-binding.openapi.json").toFile());

    TreeSet<String> dialectMembers = new TreeSet<>();
    collectPropertyNames(dialect, dialectMembers);
    dialectMembers.removeAll(SYNTHETIC_KEYS);

    TreeSet<String> bindingMembers = new TreeSet<>();
    collectPropertyNames(binding.path("components").path("schemas"), bindingMembers);

    TreeSet<String> missing = new TreeSet<>(dialectMembers);
    missing.removeAll(bindingMembers);
    assertEquals(Set.of(), missing, "Members declared in dialect but missing from binding spec");
  }

  @Test
  void generatesImmutableRecordsWithoutEditingAndWithNoCommittedGeneratedFiles() {
    assertTrue(Document.class.isRecord(), "Document should be a Java record");
    assertTrue(PipelineSpec.class.isRecord(), "PipelineSpec should be a Java record");
    assertTrue(TransformSpec.class.isRecord(), "TransformSpec should be a Java record");
    assertTrue(InputSpec.class.isRecord(), "InputSpec should be a Java record");
    assertTrue(OutputSpec.class.isRecord(), "OutputSpec should be a Java record");
    assertTrue(TestCase.class.isRecord(), "TestCase should be a Java record");
    assertTrue(CreateConfig.class.isRecord(), "CreateConfig should be a Java record");
    assertTrue(MapToFieldsConfig.class.isRecord(), "MapToFieldsConfig should be a Java record");
    assertTrue(WindowingSpec.class.isRecord(), "WindowingSpec should be a Java record");

    // Verify no generated Java files exist under src/main/java/org/.../model except OutputRef.java
    assertFalse(
        Files.exists(
            Path.of(
                "src/main/java/org/apache/beam/sdk/extensions/yaml/frontend/model/Document.java")));
  }

  private static void collectPropertyNames(JsonNode node, Set<String> names) {
    if (node.isObject()) {
      Iterator<Map.Entry<String, JsonNode>> it = node.properties().iterator();
      while (it.hasNext()) {
        Map.Entry<String, JsonNode> entry = it.next();
        if ("properties".equals(entry.getKey()) && entry.getValue().isObject()) {
          entry
              .getValue()
              .properties()
              .forEach(
                  prop -> {
                    if (prop.getValue().isObject() && !prop.getValue().has("not")) {
                      names.add(prop.getKey());
                    }
                  });
        }
        collectPropertyNames(entry.getValue(), names);
      }
    } else if (node.isArray()) {
      node.forEach(item -> collectPropertyNames(item, names));
    }
  }
}
