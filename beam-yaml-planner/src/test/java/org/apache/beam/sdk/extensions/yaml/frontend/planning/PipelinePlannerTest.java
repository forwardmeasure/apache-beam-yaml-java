package org.apache.beam.sdk.extensions.yaml.frontend.planning;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.List;
import java.util.Map;
import org.apache.beam.sdk.extensions.yaml.frontend.model.Document;
import org.apache.beam.sdk.extensions.yaml.frontend.model.InputSpec;
import org.apache.beam.sdk.extensions.yaml.frontend.model.OutputRef;
import org.apache.beam.sdk.extensions.yaml.frontend.model.PipelineSpec;
import org.apache.beam.sdk.extensions.yaml.frontend.model.TransformSpec;
import org.apache.beam.sdk.extensions.yaml.frontend.model.meta.Outcome;
import org.junit.jupiter.api.Test;

class PipelinePlannerTest {

  private static final ObjectMapper JSON =
      org.apache.beam.sdk.extensions.yaml.frontend.model.BeamJson.mapper();
  private final PipelinePlanner planner = new PipelinePlanner();

  @Test
  void plansRenameDocumentAndInfersBoundedOrderedStringSchema() {
    Document doc = renameDoc("customer_id", "Customers", null);
    ExecutionPlan plan = planner.plan(doc).orThrow();

    assertEquals(2, plan.nodes().size());
    CollectionContract contract = plan.outputContract(OutputRef.main("Project")).orElseThrow();
    assertEquals(Boundedness.BOUNDED, contract.boundedness());
    assertEquals(List.of("id", "jurisdiction"), contract.schema().fieldNames());
    assertEquals(FieldType.STRING, contract.schema().field("id").orElseThrow().type());
    assertEquals(FieldType.STRING, contract.schema().field("jurisdiction").orElseThrow().type());
    assertEquals(plan.digest(), planner.plan(doc).orThrow().digest());
  }

  @Test
  void rejectsMissingFieldAndListsAvailableFields() {
    Outcome<ExecutionPlan> out = planner.plan(renameDoc("customer_number", "Customers", null));
    assertTrue(out.isFailure());
    String msg = out.errors().get(0).format();
    assertEquals("TYPE_004", out.errors().get(0).code());
    assertTrue(msg.contains("customer_id") && msg.contains("country"));
  }

  @Test
  void rejectsUnknownInput() {
    Outcome<ExecutionPlan> out = planner.plan(renameDoc("customer_id", "Missing", null));
    assertTrue(out.isFailure());
    assertEquals("GRAPH_001", out.errors().get(0).code());
  }

  @Test
  void rejectsAmbiguousTypeReference() {
    ObjectNode createCfg = JSON.createObjectNode();
    createCfg.putArray("elements").addObject().put("customer_id", "001").put("country", "GB");
    TransformSpec c1 = tx("Create", "C1", null, createCfg);
    TransformSpec c2 = tx("Create", "C2", null, createCfg);
    ObjectNode mapCfg = JSON.createObjectNode();
    mapCfg.putObject("fields").put("id", "customer_id");
    TransformSpec proj =
        tx("MapToFields", "Project", new InputSpec("Create", List.of(), Map.of()), mapCfg);
    Document doc =
        new Document(
            new PipelineSpec("composite", null, null, List.of(c1, c2, proj), List.of(), null, null),
            List.of(),
            null,
            List.of());

    Outcome<ExecutionPlan> out = planner.plan(doc);
    assertTrue(out.isFailure());
    assertEquals("GRAPH_002", out.errors().get(0).code());
    assertTrue(
        out.errors().get(0).detail().contains("C1") && out.errors().get(0).detail().contains("C2"));
  }

  @Test
  void rejectsPythonLanguageWithoutFallback() {
    Outcome<ExecutionPlan> out = planner.plan(renameDoc("customer_id", "Customers", "python"));
    assertTrue(out.isFailure());
    assertEquals("FEATURE_002", out.errors().get(0).code());
  }

  @Test
  void reportsFullDependencyCycle() {
    ObjectNode cfg = JSON.createObjectNode();
    cfg.putObject("fields").put("a", "a");
    TransformSpec a = tx("MapToFields", "A", new InputSpec("B", List.of(), Map.of()), cfg);
    TransformSpec b = tx("MapToFields", "B", new InputSpec("A", List.of(), Map.of()), cfg);
    Document doc =
        new Document(
            new PipelineSpec("composite", null, null, List.of(a, b), List.of(), null, null),
            List.of(),
            null,
            List.of());

    Outcome<ExecutionPlan> out = planner.plan(doc);
    assertTrue(out.isFailure());
    assertEquals("GRAPH_003", out.errors().get(0).code());
    assertTrue(out.errors().get(0).message().contains("A -> B -> A"));
  }

  @Test
  void chainAndExplicitGraphsProduceMatchingContracts() {
    ObjectNode createCfg = JSON.createObjectNode();
    createCfg.putArray("elements").addObject().put("customer_id", "001").put("country", "GB");
    ObjectNode mapCfg = JSON.createObjectNode();
    mapCfg.putObject("fields").put("id", "customer_id").put("jurisdiction", "country");

    TransformSpec src = tx("Create", "Customers", null, createCfg);
    TransformSpec proj = tx("MapToFields", "Project", null, mapCfg);
    Document chainDoc =
        new Document(
            new PipelineSpec("chain", null, null, List.of(src, proj), List.of(), null, null),
            List.of(),
            null,
            List.of());

    ExecutionPlan chainPlan = planner.plan(chainDoc).orThrow();
    ExecutionPlan explicitPlan =
        planner.plan(renameDoc("customer_id", "Customers", null)).orThrow();

    assertEquals(
        explicitPlan.outputContract(OutputRef.main("Project")),
        chainPlan.outputContract(OutputRef.main("Project")));
  }

  @Test
  void insertsImplicitFlattenForListInputAndSupportsForwardReferences() {
    ObjectNode createCfg = JSON.createObjectNode();
    createCfg.putArray("elements").addObject().put("id", "1");
    ObjectNode mapCfg = JSON.createObjectNode();
    mapCfg.putObject("fields").put("id", "id");

    // Place Project BEFORE its inputs to verify forward reference resolution
    TransformSpec proj =
        tx("MapToFields", "Project", new InputSpec(null, List.of("C1", "C2"), Map.of()), mapCfg);
    TransformSpec c1 = tx("Create", "C1", null, createCfg);
    TransformSpec c2 = tx("Create", "C2", null, createCfg);
    Document doc =
        new Document(
            new PipelineSpec("composite", null, null, List.of(proj, c1, c2), List.of(), null, null),
            List.of(),
            null,
            List.of());

    ExecutionPlan plan = planner.plan(doc).orThrow();
    assertEquals(4, plan.nodes().size()); // C1, C2, implicit Flatten, Project
    assertTrue(plan.nodes().stream().anyMatch(n -> n.type().equals("Flatten")));
  }

  private static Document renameDoc(String srcField, String inputRef, String language) {
    ObjectNode createCfg = JSON.createObjectNode();
    ArrayNode elems = createCfg.putArray("elements");
    elems.addObject().put("customer_id", "001").put("country", "GB");
    elems.addObject().put("customer_id", "002").put("country", "CA");

    ObjectNode mapCfg = JSON.createObjectNode();
    if (language != null) {
      mapCfg.put("language", language);
    }
    mapCfg.putObject("fields").put("id", srcField).put("jurisdiction", "country");

    TransformSpec customers = tx("Create", "Customers", null, createCfg);
    TransformSpec project =
        tx("MapToFields", "Project", new InputSpec(inputRef, List.of(), Map.of()), mapCfg);
    return new Document(
        new PipelineSpec(
            "composite", null, null, List.of(customers, project), List.of(), null, null),
        List.of(),
        null,
        List.of());
  }

  private static TransformSpec tx(String type, String name, InputSpec input, ObjectNode config) {
    return new TransformSpec(
        type, name, input, null, null, null, null, config, List.of(), List.of(), null, null, null);
  }
}
