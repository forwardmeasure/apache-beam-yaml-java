package org.apache.beam.sdk.extensions.yaml.frontend.planning;

import java.util.Objects;

/** Static capability descriptor describing a supported YAML transform binding for planning. */
public record BindingDescriptor(
    String yamlType,
    String bindingId,
    String version,
    boolean source,
    boolean sink,
    boolean supportsErrorOutput,
    String implementationKind) {

  public BindingDescriptor {
    Objects.requireNonNull(yamlType, "yamlType");
    Objects.requireNonNull(bindingId, "bindingId");
    Objects.requireNonNull(version, "version");
    Objects.requireNonNull(implementationKind, "implementationKind");
  }
}
