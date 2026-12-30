package org.apache.beam.sdk.extensions.yaml.frontend.planning;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import org.apache.beam.sdk.extensions.yaml.frontend.model.OutputRef;

/**
 * Immutable, thread-safe, validated execution plan independent of any live Beam {@code Pipeline}.
 */
public final class ExecutionPlan implements java.io.Serializable {
  private final String compatibilityProfile;
  private final String digest;
  private final List<PlannedNode> nodesInTopologicalOrder;
  private final Map<String, PlannedNode> nodesById;
  private final Map<OutputRef, CollectionContract> outputs;

  public ExecutionPlan(
      String compatibilityProfile,
      String digest,
      List<PlannedNode> nodesInTopologicalOrder,
      Map<OutputRef, CollectionContract> outputs) {
    this.compatibilityProfile =
        Objects.requireNonNull(compatibilityProfile, "compatibilityProfile");
    this.digest = Objects.requireNonNull(digest, "digest");
    this.nodesInTopologicalOrder = List.copyOf(nodesInTopologicalOrder);
    Map<String, PlannedNode> byId = new LinkedHashMap<>();
    for (PlannedNode n : this.nodesInTopologicalOrder) {
      byId.put(n.nodeId(), n);
    }
    this.nodesById = Collections.unmodifiableMap(byId);
    this.outputs = Collections.unmodifiableMap(new LinkedHashMap<>(outputs));
  }

  public String compatibilityProfile() {
    return compatibilityProfile;
  }

  public String digest() {
    return digest;
  }

  public List<PlannedNode> nodes() {
    return nodesInTopologicalOrder;
  }

  public Optional<PlannedNode> node(String nodeId) {
    return Optional.ofNullable(nodesById.get(nodeId));
  }

  public Map<OutputRef, CollectionContract> outputs() {
    return outputs;
  }

  public Optional<CollectionContract> outputContract(OutputRef ref) {
    CollectionContract direct = outputs.get(ref);
    if (direct != null) {
      return Optional.of(direct);
    }
    if (ref.isMain()) {
      return Optional.ofNullable(outputs.get(OutputRef.of(ref.transform(), OutputRef.MAIN)));
    }
    return Optional.empty();
  }
}
