package org.apache.beam.sdk.extensions.yaml.frontend.planning;

import java.util.Objects;
import org.apache.beam.sdk.extensions.yaml.frontend.model.OutputRef;

/** Resolved directed edge from a producer output port to a consumer input port. */
public record PlannedEdge(String consumerNodeId, String inputPort, OutputRef source)
    implements java.io.Serializable {
  public PlannedEdge {
    Objects.requireNonNull(consumerNodeId, "consumerNodeId");
    Objects.requireNonNull(inputPort, "inputPort");
    Objects.requireNonNull(source, "source");
  }
}
