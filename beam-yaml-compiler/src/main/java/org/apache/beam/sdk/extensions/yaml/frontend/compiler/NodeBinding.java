package org.apache.beam.sdk.extensions.yaml.frontend.compiler;

import java.util.Map;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.BindingDescriptor;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.PlannedNode;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.Row;

/**
 * Functional interface implemented by built-in and optional connector bindings (files, Kafka,
 * custom host transforms).
 *
 * <p>No classpath scanning or custom {@code ClassLoader} isolation is used; bindings are
 * registered explicitly through {@code BeamYaml.builder()}.
 */
public interface NodeBinding {

  BindingDescriptor descriptor();

  /**
   * Lowers a single planned node onto the given fresh {@link Pipeline} and returns its output port
   * collections keyed by port name ({@code "main"} for sole/default output).
   */
  Map<String, PCollection<Row>> apply(
      Pipeline pipeline, PlannedNode node, Map<String, PCollection<Row>> inputs);
}
