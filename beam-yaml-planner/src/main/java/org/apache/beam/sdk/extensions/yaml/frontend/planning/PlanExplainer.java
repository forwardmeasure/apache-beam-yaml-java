package org.apache.beam.sdk.extensions.yaml.frontend.planning;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.util.Map;
import org.apache.beam.sdk.extensions.yaml.frontend.model.OutputRef;

/** Renders an {@link ExecutionPlan} as human-readable text or structured JSON. */
public final class PlanExplainer {

  private static final ObjectMapper JSON =
      new ObjectMapper().enable(SerializationFeature.INDENT_OUTPUT);

  private PlanExplainer() {}

  public static String toText(ExecutionPlan plan) {
    StringBuilder sb = new StringBuilder();
    sb.append("Plan digest: ").append(plan.digest()).append('\n');
    sb.append("Profile: ").append(plan.compatibilityProfile()).append('\n');
    sb.append("Nodes (").append(plan.nodes().size()).append("):\n");
    for (PlannedNode node : plan.nodes()) {
      sb.append("  - ").append(node.nodeId())
          .append(" [").append(node.type())
          .append(" -> ").append(node.bindingId()).append('@').append(node.bindingVersion()).append("]\n");
      if (!node.inputs().isEmpty()) {
        sb.append("      inputs: ");
        sb.append(
            node.inputs().stream()
                .map(e -> e.inputPort() + "=" + e.source().format())
                .reduce((a, b) -> a + ", " + b)
                .orElse(""));
        sb.append('\n');
      }
      for (Map.Entry<String, CollectionContract> out : node.outputs().entrySet()) {
        sb.append("      output[").append(out.getKey()).append("]: ")
            .append(out.getValue().boundedness())
            .append(" window=").append(out.getValue().window().type())
            .append(" schema=").append(formatSchema(out.getValue().schema()))
            .append('\n');
      }
    }
    return sb.toString();
  }

  public static String toJson(ExecutionPlan plan) {
    ObjectNode root = JSON.createObjectNode();
    root.put("profile", plan.compatibilityProfile());
    root.put("digest", plan.digest());
    ArrayNode nodes = root.putArray("nodes");
    for (PlannedNode node : plan.nodes()) {
      ObjectNode n = nodes.addObject();
      n.put("id", node.nodeId());
      n.put("type", node.type());
      n.put("bindingId", node.bindingId());
      n.put("bindingVersion", node.bindingVersion());
      n.put("beamLabel", node.beamLabel());
      n.put("scope", node.scopePath());
      n.put("sink", node.sink());
      ObjectNode window = n.putObject("windowing");
      window.put("type", node.windowing().type());
      if (node.windowing().size() != null) {
        window.put("size", node.windowing().size());
      }
      if (node.windowing().every() != null) {
        window.put("every", node.windowing().every());
      }
      if (node.windowing().gap() != null) {
        window.put("gap", node.windowing().gap());
      }
      ArrayNode inputs = n.putArray("inputs");
      for (PlannedEdge e : node.inputs()) {
        ObjectNode ie = inputs.addObject();
        ie.put("port", e.inputPort());
        ie.put("source", e.source().format());
      }
      ObjectNode outputs = n.putObject("outputs");
      for (Map.Entry<String, CollectionContract> out : node.outputs().entrySet()) {
        ObjectNode oc = outputs.putObject(out.getKey());
        oc.put("boundedness", out.getValue().boundedness().name());
        ArrayNode fields = oc.putArray("fields");
        for (FieldContract fc : out.getValue().schema().fields()) {
          ObjectNode f = fields.addObject();
          f.put("name", fc.name());
          f.put("type", fc.type().name());
          f.put("nullable", fc.nullable());
        }
      }
    }
    try {
      return JSON.writeValueAsString(root);
    } catch (IOException e) {
      throw new IllegalStateException(e);
    }
  }

  private static String formatSchema(RowContract schema) {
    return schema.fields().stream()
        .map(f -> f.name() + ":" + f.type() + (f.nullable() ? "?" : ""))
        .reduce((a, b) -> a + ", " + b)
        .map(s -> "{" + s + "}")
        .orElse("{}");
  }
}
