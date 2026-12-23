package org.apache.beam.sdk.extensions.yaml.frontend.planning;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import org.apache.beam.sdk.extensions.yaml.frontend.model.OutputRef;
import org.apache.beam.sdk.extensions.yaml.frontend.model.meta.Origin;

/** Single resolved, validated node in an {@link ExecutionPlan}. */
public record PlannedNode(
    String nodeId,
    String declaredName,
    String type,
    String bindingId,
    String bindingVersion,
    String beamLabel,
    String scopePath,
    JsonNode config,
    WindowContract windowing,
    List<PlannedEdge> inputs,
    Map<String, CollectionContract> outputs,
    String declaredErrorOutput,
    boolean sink,
    Origin origin)
    implements java.io.Serializable {

  public PlannedNode {
    Objects.requireNonNull(nodeId, "nodeId");
    Objects.requireNonNull(type, "type");
    Objects.requireNonNull(bindingId, "bindingId");
    Objects.requireNonNull(bindingVersion, "bindingVersion");
    Objects.requireNonNull(beamLabel, "beamLabel");
    Objects.requireNonNull(scopePath, "scopePath");
    Objects.requireNonNull(windowing, "windowing");
    Objects.requireNonNull(origin, "origin");
    inputs = inputs == null ? List.of() : List.copyOf(inputs);
    outputs =
        outputs == null
            ? Map.of()
            : java.util.Collections.unmodifiableMap(new LinkedHashMap<>(outputs));
  }

  public OutputRef mainOutputRef() {
    return OutputRef.main(nodeId);
  }
}
