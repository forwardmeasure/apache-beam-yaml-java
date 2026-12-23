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

  public BindingCatalogue(String profile, Map<String, BindingDescriptor> byYamlType) {
    this.profile = Objects.requireNonNull(profile, "profile");
    this.byYamlType = Collections.unmodifiableMap(new LinkedHashMap<>(byYamlType));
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
    return new BindingCatalogue(profile, copy);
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

  public Set<String> supportedTypes() {
    return byYamlType.keySet();
  }

  public Map<String, BindingDescriptor> descriptors() {
    return byYamlType;
  }
}
