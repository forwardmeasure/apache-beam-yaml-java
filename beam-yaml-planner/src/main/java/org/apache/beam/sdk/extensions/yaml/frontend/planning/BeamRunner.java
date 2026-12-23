package org.apache.beam.sdk.extensions.yaml.frontend.planning;

import java.util.Locale;
import java.util.Objects;
import java.util.Optional;

/**
 * Apache Beam 2.78.0 runners supported or tracked by {@code apache-beam-yaml-java}.
 *
 * <p>Retired runners (Samza, Twister2, Nemo, Gearpump) are intentionally excluded. Verification
 * status reflects actual integration test evidence in this repository and never overstates live
 * coverage.
 */
public enum BeamRunner {
  DIRECT(
      "DirectRunner",
      "org.apache.beam.runners.direct.DirectRunner",
      true,
      true,
      VerificationStatus.VERIFIED_IT,
      "Local/test runner; not intended for production clusters."),
  FLINK(
      "FlinkRunner",
      "org.apache.beam.runners.flink.FlinkRunner",
      true,
      true,
      VerificationStatus.VERIFIED_IT,
      "Verified on Apache Flink 2.2.1 (batch and streaming modes)."),
  SPARK(
      "SparkRunner",
      "org.apache.beam.runners.spark.SparkRunner",
      true,
      false,
      VerificationStatus.VERIFIED_IT,
      "Classic Apache Spark 4.2.1 batch runner only; offset-bounded ReadFromKafka uses"
          + " BoundedSource. SparkStructuredStreamingRunner has an upstream Beam 2.78.0"
          + " Combine.perKey Catalyst bug."),
  DATAFLOW(
      "DataflowRunner",
      "org.apache.beam.runners.dataflow.DataflowRunner",
      true,
      true,
      VerificationStatus.MODEL_CHECKED_ONLY,
      "Planned/model-checked only; no live GCP Dataflow integration test in this repository."),
  HAZELCAST_JET(
      "JetRunner",
      "org.apache.beam.runners.jet.JetRunner",
      true,
      true,
      VerificationStatus.MODEL_CHECKED_ONLY,
      "Planned/model-checked only; no live Hazelcast Jet integration test in this repository."),
  PRISM(
      "PrismRunner",
      "org.apache.beam.runners.prism.PrismRunner",
      true,
      true,
      VerificationStatus.MODEL_CHECKED_ONLY,
      "Portable local runner; planned/model-checked only with no live integration test in this"
          + " repository.");

  /** Verification status of a runner within this repository. */
  public enum VerificationStatus {
    /** Exercised against a live runner (embedded or containerized) in this repository's ITs. */
    VERIFIED_IT,
    /** Capability contract modeled only; no live integration test yet in this repository. */
    MODEL_CHECKED_ONLY,
    /** Known incompatible / unsupported. */
    UNSUPPORTED
  }

  private final String simpleName;
  private final String className;
  private final boolean supportsBounded;
  private final boolean supportsUnbounded;
  private final VerificationStatus verificationStatus;
  private final String notes;

  BeamRunner(
      String simpleName,
      String className,
      boolean supportsBounded,
      boolean supportsUnbounded,
      VerificationStatus verificationStatus,
      String notes) {
    this.simpleName = simpleName;
    this.className = className;
    this.supportsBounded = supportsBounded;
    this.supportsUnbounded = supportsUnbounded;
    this.verificationStatus = verificationStatus;
    this.notes = notes;
  }

  /** Beam runner simple class name (e.g. {@code FlinkRunner}). */
  public String runnerSimpleName() {
    return simpleName;
  }

  /** Fully qualified Beam runner class name. */
  public String runnerClassName() {
    return className;
  }

  /** Whether this runner supports {@link Boundedness#BOUNDED} pipelines in this contract. */
  public boolean supportsBounded() {
    return supportsBounded;
  }

  /** Whether this runner supports {@link Boundedness#UNBOUNDED} pipelines in this contract. */
  public boolean supportsUnbounded() {
    return supportsUnbounded;
  }

  /** Integration test verification status in this repository. */
  public VerificationStatus verificationStatus() {
    return verificationStatus;
  }

  /** Concise verified caveats or scope notes for this runner. */
  public String notes() {
    return notes;
  }

  /**
   * Parses a runner alias ({@code direct}, {@code flink}, {@code spark}, {@code dataflow}, {@code
   * jet}, {@code hazelcast-jet}, {@code hazelcast_jet}, {@code prism}), enum name, simple class
   * name, or fully qualified class name.
   */
  public static Optional<BeamRunner> parse(String raw) {
    if (raw == null || raw.isBlank()) {
      return Optional.empty();
    }
    String normalized = raw.trim();
    String lower = normalized.toLowerCase(Locale.ROOT).replace('-', '_');
    return switch (lower) {
      case "direct", "directrunner" -> Optional.of(DIRECT);
      case "flink", "flinkrunner" -> Optional.of(FLINK);
      case "spark", "sparkrunner" -> Optional.of(SPARK);
      case "dataflow", "dataflowrunner" -> Optional.of(DATAFLOW);
      case "jet", "jetrunner", "hazelcast_jet", "hazelcastjet" -> Optional.of(HAZELCAST_JET);
      case "prism", "prismrunner" -> Optional.of(PRISM);
      default -> {
        for (BeamRunner runner : values()) {
          if (runner.className.equalsIgnoreCase(normalized)) {
            yield Optional.of(runner);
          }
        }
        yield Optional.empty();
      }
    };
  }

  /**
   * Parses a runner name strictly, throwing {@link IllegalArgumentException} for unknown runners.
   */
  public static BeamRunner require(String raw) {
    Objects.requireNonNull(raw, "runner");
    return parse(raw)
        .orElseThrow(
            () ->
                new IllegalArgumentException(
                    "Unsupported or unknown Beam 2.78.0 runner '"
                        + raw
                        + "'. Expected one of: direct, flink, spark, dataflow, hazelcast-jet,"
                        + " prism."));
  }
}
