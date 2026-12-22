package org.apache.beam.sdk.extensions.yaml.frontend.parser;

/**
 * Resource and safety policy applied while decoding an untrusted YAML document.
 *
 * <p>The default strict profile uses YAML 1.2 Core Schema, rejects duplicate keys, arbitrary tags,
 * aliases, merge keys, and multi-document streams, and enforces bounded size, depth, and node
 * budgets.
 */
public record InputPolicy(
    int maxBytes,
    int maxDepth,
    int maxNodes,
    boolean allowAliases,
    boolean allowDuplicateKeys,
    boolean allowCustomTags,
    boolean allowMultipleDocuments,
    boolean warnYaml11AmbiguousScalars) {

  public static InputPolicy strict() {
    return new InputPolicy(
        4 * 1024 * 1024, // 4 MiB
        64,
        100_000,
        false,
        false,
        false,
        false,
        true);
  }
}
