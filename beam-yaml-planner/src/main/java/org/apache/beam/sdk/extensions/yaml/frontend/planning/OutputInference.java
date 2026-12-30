package org.apache.beam.sdk.extensions.yaml.frontend.planning;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.Map;
import java.util.Objects;

/**
 * Says what a binding's outputs are, for a binding whose outputs depend on its configuration in a
 * way the planner cannot know: a reader whose rows are described by a layout document, or a query
 * whose result columns only the query engine can work out.
 *
 * <p>Registered with its binding through {@link BindingCatalogue#with(BindingDescriptor,
 * OutputInference)}. The planner calls it once per node, after the node's inputs are planned. The
 * outputs it returns are the node's contract: the compiler checks the collections the binding
 * builds against them.
 */
@FunctionalInterface
public interface OutputInference {

  /**
   * Returns every output port's contract, keyed by port name ({@code "main"} for the main output,
   * and the declared {@code error_handling.output} name for the error output).
   *
   * @throws RuntimeException when the node cannot be planned (an invalid configuration, a document
   *     whose digest does not match, an address the tenant may not use); its message becomes the
   *     plan's diagnostic.
   */
  Map<String, CollectionContract> infer(Context context);

  /**
   * What the planner knows about the node.
   *
   * @param nodeId the node's id in the plan
   * @param config the node's {@code config}, never null
   * @param inputs the contract of each input, keyed by input port ({@code "input"} for a single
   *     input, or the names of a named input map)
   * @param windowing the node's declared windowing
   * @param errorOutput the declared {@code error_handling.output} port, or null
   */
  record Context(
      String nodeId,
      JsonNode config,
      Map<String, CollectionContract> inputs,
      WindowContract windowing,
      String errorOutput) {
    public Context {
      Objects.requireNonNull(nodeId, "nodeId");
      Objects.requireNonNull(config, "config");
      inputs = Map.copyOf(inputs);
      Objects.requireNonNull(windowing, "windowing");
    }
  }
}
