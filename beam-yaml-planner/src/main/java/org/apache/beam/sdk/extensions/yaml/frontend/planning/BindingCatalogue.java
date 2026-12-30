package org.apache.beam.sdk.extensions.yaml.frontend.planning;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/** Immutable catalogue of approved transform bindings (zero classpath scanning). */
public final class BindingCatalogue {

  private final String profile;
  private final Map<String, BindingDescriptor> byYamlType;
  private final Map<String, OutputInference> inferences;

  public BindingCatalogue(String profile, Map<String, BindingDescriptor> byYamlType) {
    this(profile, byYamlType, Map.of());
  }

  public BindingCatalogue(
      String profile,
      Map<String, BindingDescriptor> byYamlType,
      Map<String, OutputInference> inferences) {
    this.profile = Objects.requireNonNull(profile, "profile");
    this.byYamlType = Collections.unmodifiableMap(new LinkedHashMap<>(byYamlType));
    for (String type : inferences.keySet()) {
      if (!this.byYamlType.containsKey(type)) {
        throw new IllegalArgumentException("Output inference for unregistered YAML type: " + type);
      }
    }
    this.inferences = Collections.unmodifiableMap(new LinkedHashMap<>(inferences));
  }

  public static BindingCatalogue standard() {
    Map<String, BindingDescriptor> map = new LinkedHashMap<>();
    register(
        map,
        new BindingDescriptor(
            "Create", "beam-yaml.core.create", "1.0.0", true, false, false, "sdk"));
    register(
        map,
        new BindingDescriptor(
            "MapToFields", "beam-yaml.core.map-to-fields", "1.0.0", false, false, true, "sdk"));
    register(
        map,
        new BindingDescriptor(
            "Flatten", "beam-yaml.core.flatten", "1.0.0", false, false, false, "sdk"));
    register(
        map,
        new BindingDescriptor(
            "Filter", "beam-yaml.core.filter", "1.0.0", false, false, true, "sdk"));
    register(
        map,
        new BindingDescriptor(
            "Partition", "beam-yaml.core.partition", "1.0.0", false, false, false, "sdk"));
    register(
        map,
        new BindingDescriptor(
            "Explode", "beam-yaml.core.explode", "1.0.0", false, false, false, "sdk"));
    register(
        map,
        new BindingDescriptor(
            "Combine", "beam-yaml.core.combine", "1.0.0", false, false, false, "sdk"));
    register(
        map,
        new BindingDescriptor("Join", "beam-yaml.core.join", "1.0.0", false, false, false, "sdk"));
    register(
        map,
        new BindingDescriptor(
            "AssignTimestamps",
            "beam-yaml.core.assign-timestamps",
            "1.0.0",
            false,
            false,
            true,
            "sdk"));
    register(
        map,
        new BindingDescriptor(
            "WindowInto", "beam-yaml.core.window-into", "1.0.0", false, false, false, "sdk"));
    return new BindingCatalogue("beam-yaml-java-2.78.0-v1", map);
  }

  public BindingCatalogue with(BindingDescriptor descriptor) {
    Objects.requireNonNull(descriptor, "descriptor");
    if (byYamlType.containsKey(descriptor.yamlType())) {
      throw new IllegalArgumentException(
          "Duplicate binding registration for YAML type: " + descriptor.yamlType());
    }
    Map<String, BindingDescriptor> copy = new LinkedHashMap<>(byYamlType);
    copy.put(descriptor.yamlType(), descriptor);
    return new BindingCatalogue(profile, copy, inferences);
  }

  /**
   * Adds a binding whose outputs the planner learns from {@code inference} instead of its own
   * rules.
   */
  public BindingCatalogue with(BindingDescriptor descriptor, OutputInference inference) {
    Objects.requireNonNull(inference, "inference");
    BindingCatalogue added = with(descriptor);
    Map<String, OutputInference> copy = new LinkedHashMap<>(inferences);
    copy.put(descriptor.yamlType(), inference);
    return new BindingCatalogue(profile, added.byYamlType, copy);
  }

  private static void register(Map<String, BindingDescriptor> map, BindingDescriptor descriptor) {
    if (map.put(descriptor.yamlType(), descriptor) != null) {
      throw new IllegalArgumentException("Duplicate binding: " + descriptor.yamlType());
    }
  }

  public String profile() {
    return profile;
  }

  public Optional<BindingDescriptor> find(String yamlType) {
    return Optional.ofNullable(byYamlType.get(yamlType));
  }

  /** The output inference registered for {@code yamlType}, if any. */
  public Optional<OutputInference> inference(String yamlType) {
    return Optional.ofNullable(inferences.get(yamlType));
  }

  public Set<String> supportedTypes() {
    return byYamlType.keySet();
  }

  public Map<String, BindingDescriptor> descriptors() {
    return byYamlType;
  }
}
