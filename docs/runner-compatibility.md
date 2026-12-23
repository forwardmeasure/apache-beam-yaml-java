# Runner Compatibility Matrix (Apache Beam `2.78.0`)

This document records the **verified** runner matrix for `apache-beam-yaml-java` (`0.1.0-SNAPSHOT`, Apache Beam `2.78.0`, `kafka-clients 3.9.0`). Retired runners (`Samza`, `Twister2`, `Nemo`, `Gearpump`) are excluded from `BeamRunner`.

Programmatic validation is exposed via `org.apache.beam.sdk.extensions.yaml.frontend.planning.BeamRunner` and `RunnerCapabilities.validate(BeamRunner, ExecutionPlan)` (plus `validate --runner <name>` in `beam-yaml-cli`).

## Summary Matrix

| `BeamRunner` | Beam Runner Class | Bounded | Unbounded | Status | Test Class / Evidence | Verified Caveats |
|---|---|---|---|---|---|---|
| `DIRECT` | `DirectRunner` | Yes | Yes | `VERIFIED_IT` | `KafkaBindingsIT` (8/8), `BeamYamlCliTest` (1/1) | Local/test runner only; not intended for production clusters. |
| `FLINK` | `FlinkRunner` | Yes | Yes | `VERIFIED_IT` | `FlinkRunnerIT` (9/9, default streaming and `streaming=false` / `checkpointingInterval=-1`); opt-in `FlinkClusterContainerIT` (`-DflinkClusterIT=true`, 3 tests) | Offset-bounded `ReadFromKafka` passed out of the box with `d0d2700` AND passes with `KafkaBoundedOffsetSource` (`IsBounded.BOUNDED`). |
| `SPARK` | `SparkRunner` | Yes | **No** | `VERIFIED_IT` | `SparkRunnerIT` (7/7, `local[2]`, `streaming=false`); opt-in `SparkClusterContainerIT` (`-DsparkClusterIT=true`, 2 tests) | Classic Spark `4.2.1` batch only. `RUNNER_001` rejects `UNBOUNDED` plans. Required `KafkaBoundedOffsetSource` because Beam `2.78.0`'s `KafkaIO.readSourceDescriptors()` keeps `withBounded()` package-private and throws `IllegalStateException: Not expected to directly translate splittable DoFn, should have been overridden: ReadFromKafkaDoFn$Unbounded` on classic `SparkRunner`. |
| `DATAFLOW` | `DataflowRunner` | Yes | Yes | `MODEL_CHECKED_ONLY` | `RunnerCapabilitiesTest` (3/3) | Contract modeled only; no live GCP Dataflow integration test in this repository. |
| `HAZELCAST_JET` | `JetRunner` | Yes | Yes | `MODEL_CHECKED_ONLY` | `RunnerCapabilitiesTest` (3/3) | Contract modeled only; no live Hazelcast Jet integration test in this repository. |
| `PRISM` | `PrismRunner` | Yes | Yes | `MODEL_CHECKED_ONLY` | `RunnerCapabilitiesTest` (3/3) | Portable local runner; contract modeled only with no live integration test in this repository. |

### Secondary Runner Note: `SparkStructuredStreamingRunner`

- `SparkStructuredStreamingRunnerIT` passes `4/4` for stateless Kafka and empty-topic pipelines on Spark `4.2.1`.
- It is **not** modeled as a general production runner in `BeamRunner` because Apache Beam `2.78.0` + Spark `4.2.1` has an upstream Catalyst codegen bug on `Combine.perKey` (`CoderHelpers.fromByteArray(InternalRow, Coder)`), guarded by a regression test in `SparkStructuredStreamingRunnerIT`.

## Deterministic Offset-Bounded `ReadFromKafka` Finding

| Commit / Implementation | `DirectRunner` | `FlinkRunner` (`2.2.1`) | Classic `SparkRunner` (`4.2.1`) |
|---|---|---|---|
| `d0d2700` (`KafkaIO.readSourceDescriptors()`, package-private `withBounded()`) | Passed (8/8) | Passed out of the box (9/9, streaming default & `streaming=false`) | **Failed (3/3 errors):** `IllegalStateException: Not expected to directly translate splittable DoFn... ReadFromKafkaDoFn$Unbounded` |
| Current (`KafkaBoundedOffsetSource`, true `BoundedSource` / `IsBounded.BOUNDED`) | Passed (8/8) | Passed (9/9) | **Passed (7/7)** |

`KafkaBoundedOffsetSource` splits one range per Kafka partition `[startOffset, stopOffset)` where `stopOffset` is **exclusive**, terminates strictly on `record.offset() >= stopOffset` or `consumer.position(tp) >= stopOffset` (including compacted gaps and `read_committed` control markers), never commits offsets, uses no wall-clock cutoffs, and never logs `consumer_config_updates` values.
