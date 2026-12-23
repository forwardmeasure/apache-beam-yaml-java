package org.apache.beam.sdk.extensions.yaml.frontend.conformance;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Random;
import org.apache.beam.sdk.extensions.yaml.frontend.model.Document;
import org.apache.beam.sdk.extensions.yaml.frontend.model.InputSpec;
import org.apache.beam.sdk.extensions.yaml.frontend.model.OutputRef;
import org.apache.beam.sdk.extensions.yaml.frontend.model.PipelineSpec;
import org.apache.beam.sdk.extensions.yaml.frontend.model.TransformSpec;
import org.apache.beam.sdk.extensions.yaml.frontend.model.meta.Outcome;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.ExecutionPlan;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.PipelinePlanner;
import org.junit.jupiter.api.Test;

/**
 * Seeded property-based DAG tests and 10,000-node scale benchmarks (chain, wide fan-out, and
 * repeated diamond shapes) proving linear-time planning and zero repeated expansion of shared
 * subgraphs.
 */
class PropertyAndScaleTest {

  private static final ObjectMapper JSON =
      org.apache.beam.sdk.extensions.yaml.frontend.model.BeamJson.mapper();
  private final PipelinePlanner planner = new PipelinePlanner();

  @Test
  void seededAcyclicGraphsPlanDeterministicallyAndInjectedCyclesFail() {
    Random rng = new Random(20261222L);
    ObjectNode createCfg = JSON.createObjectNode();
    createCfg.putArray("elements").addObject().put("id", "001").put("v", 1);
    ObjectNode mapCfg = JSON.createObjectNode();
    mapCfg.putObject("fields").put("id", "id").put("v", "v");

    for (int trial = 0; trial < 25; trial++) {
      int n = 10 + rng.nextInt(30);
      List<TransformSpec> nodes = new ArrayList<>(n);
      nodes.add(tx("Create", "N0", null, createCfg));
      for (int i = 1; i < n; i++) {
        // Connect to 1 or 2 strictly earlier nodes to guarantee a DAG
        int p1 = rng.nextInt(i);
        if (rng.nextBoolean() && i >= 2) {
          int p2 = rng.nextInt(i);
          if (p2 != p1) {
            nodes.add(
                tx(
                    "MapToFields",
                    "N" + i,
                    new InputSpec(null, List.of("N" + p1, "N" + p2), Map.of()),
                    mapCfg));
            continue;
          }
        }
        nodes.add(tx("MapToFields", "N" + i, single("N" + p1), mapCfg));
      }

      // Shuffle declaration order: topological sort & schema must remain invariant
      List<TransformSpec> shuffled = new ArrayList<>(nodes);
      Collections.shuffle(shuffled, rng);

      ExecutionPlan pA = planner.plan(docOf(nodes)).orThrow();
      ExecutionPlan pB = planner.plan(docOf(shuffled)).orThrow();

      assertEquals(
          pA.digest(),
          pB.digest(),
          "Trial " + trial + " digest must not depend on declaration order");
      assertEquals(
          pA.outputContract(OutputRef.main("N" + (n - 1))),
          pB.outputContract(OutputRef.main("N" + (n - 1))));

      // Inject a guaranteed cycle: N{last} -> N{targetIdx} -> N{last}
      List<TransformSpec> cyclic = new ArrayList<>(nodes);
      int targetIdx = 1 + rng.nextInt(n - 2);
      cyclic.set(targetIdx, tx("MapToFields", "N" + targetIdx, single("N" + (n - 1)), mapCfg));
      cyclic.set(n - 1, tx("MapToFields", "N" + (n - 1), single("N" + targetIdx), mapCfg));
      Outcome<ExecutionPlan> cyclicOutcome = planner.plan(docOf(cyclic));
      assertTrue(
          cyclicOutcome.isFailure(), "Trial " + trial + " injected cycle must fail planning");
      assertEquals("GRAPH_003", cyclicOutcome.errors().get(0).code());
    }
  }

  @Test
  void tenThousandNodeChainPlansWithoutStackOverflowWithinBudget() {
    int count = 10_000;
    ObjectNode createCfg = JSON.createObjectNode();
    createCfg.putArray("elements").addObject().put("id", "001");
    ObjectNode mapCfg = JSON.createObjectNode();
    mapCfg.putObject("fields").put("id", "id");

    List<TransformSpec> nodes = new ArrayList<>(count);
    nodes.add(tx("Create", "N0", null, createCfg));
    for (int i = 1; i < count; i++) {
      nodes.add(tx("MapToFields", "N" + i, single("N" + (i - 1)), mapCfg));
    }

    long startMs = System.currentTimeMillis();
    ExecutionPlan plan = planner.plan(docOf(nodes)).orThrow();
    long elapsedMs = System.currentTimeMillis() - startMs;

    assertEquals(count, plan.nodes().size());
    assertTrue(elapsedMs < 15_000, "10,000-node chain exceeded budget: " + elapsedMs + "ms");
  }

  @Test
  void tenThousandNodeWideFanOutSharesSingleUpstreamWithoutReExpansion() {
    int fanOut = 9_999;
    ObjectNode createCfg = JSON.createObjectNode();
    createCfg.putArray("elements").addObject().put("id", "001");
    ObjectNode mapCfg = JSON.createObjectNode();
    mapCfg.putObject("fields").put("id", "id");

    List<TransformSpec> nodes = new ArrayList<>(fanOut + 1);
    nodes.add(tx("Create", "Root", null, createCfg));
    for (int i = 0; i < fanOut; i++) {
      nodes.add(tx("MapToFields", "Leaf" + i, single("Root"), mapCfg));
    }

    long startMs = System.currentTimeMillis();
    ExecutionPlan plan = planner.plan(docOf(nodes)).orThrow();
    long elapsedMs = System.currentTimeMillis() - startMs;

    assertEquals(fanOut + 1, plan.nodes().size());
    assertEquals(1L, plan.nodes().stream().filter(n -> n.nodeId().equals("Root")).count());
    assertTrue(elapsedMs < 15_000, "10,000-node fan-out exceeded budget: " + elapsedMs + "ms");
  }

  @Test
  void repeatedDiamondsAvoidExponentialExpansion() {
    // 500 chained diamonds (2^500 paths if naively expanded, but only ~2,000 nodes when shared!)
    int layers = 500;
    ObjectNode createCfg = JSON.createObjectNode();
    createCfg.putArray("elements").addObject().put("id", "001");
    ObjectNode mapCfg = JSON.createObjectNode();
    mapCfg.putObject("fields").put("id", "id");

    List<TransformSpec> nodes = new ArrayList<>(layers * 3 + 1);
    nodes.add(tx("Create", "J0", null, createCfg));
    for (int i = 1; i <= layers; i++) {
      String prev = "J" + (i - 1);
      nodes.add(tx("MapToFields", "L" + i, single(prev), mapCfg));
      nodes.add(tx("MapToFields", "R" + i, single(prev), mapCfg));
      nodes.add(
          tx("Flatten", "J" + i, new InputSpec(null, List.of("L" + i, "R" + i), Map.of()), null));
    }

    long startMs = System.currentTimeMillis();
    ExecutionPlan plan = planner.plan(docOf(nodes)).orThrow();
    long elapsedMs = System.currentTimeMillis() - startMs;

    assertEquals(layers * 3 + 1, plan.nodes().size());
    assertTrue(elapsedMs < 10_000, "500-layer diamond graph exceeded budget: " + elapsedMs + "ms");
  }

  private static InputSpec single(String ref) {
    return new InputSpec(ref, List.of(), Map.of());
  }

  private static TransformSpec tx(String type, String name, InputSpec input, ObjectNode config) {
    return new TransformSpec(
        type, name, input, null, null, null, null, config, List.of(), List.of(), null, null, null);
  }

  private static Document docOf(List<TransformSpec> nodes) {
    return new Document(
        new PipelineSpec("composite", null, null, nodes, List.of(), null, null),
        List.of(),
        null,
        List.of());
  }
}
