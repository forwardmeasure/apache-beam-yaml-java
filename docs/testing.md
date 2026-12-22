# Testing Strategy & Correctness Evaluation

`apache-beam-yaml-java` uses **zero Mockito** (enforced by `maven-enforcer-plugin`) and **zero Python** during builds or tests.

## Five Verification Layers

1. **Schema & model integrity (`beam-yaml-model`):**
   - `SchemaCompletenessTest` verifies the vendored `pipeline.schema.yaml` SHA-256 against `provenance.properties`, checks that every reachable dialect member exists in the adapted OpenAPI binding spec, and confirms generated types are immutable Java records under `target/` only.
2. **Parser & planner contracts (`beam-yaml-parser`, `beam-yaml-planner`):**
   - `YamlParserTest` & `YamlParserNegativeTest`: YAML 1.2 Core Schema fidelity, quoted ID preservation, duplicate keys, custom tags, anchors/aliases, merge keys, invalid UTF-8, empty/non-mapping roots, multi-doc rejection, byte/depth/node budgets, and null-vs-absent tracking.
   - `PipelinePlannerTest`: schema inference, missing fields with available list, unknown inputs with spans, type ambiguity, cycle path reporting, chains, implicit `Flatten`, and Python/expression rejection before submission.
3. **Differential fixtures & control equivalence (`beam-yaml-conformance`, `beam-yaml-testkit`, `beam-yaml-java`):**
   - `ControlPipelineTest`: compares against a hand-built Apache Beam Java SDK control pipeline (including deliberate duplicate-multiplicity failure).
   - `DifferentialFixturesTest`: executes 12 manifest-tracked fixtures under `beam-yaml-conformance/src/test/resources/differential/` covering `MapToFields`, `chain`, `Filter`, implicit `Flatten`, `Explode`, `Combine`, bounded equijoin, `Partition`, duplicate source aliases, nested scoped chains, and Python/expression rejections.
   - `RenameContractTest` & `YamlTestKitNegativeTest`: verify Section 3 (`examples/rename.yaml`), all 5 mutations, `mock_outputs` with unreachable-branch pruning, `mock_inputs`, `expected_inputs`, empty suites, duplicate names, overlapping mocks, wrong scalar types, and missing outputs.
4. **Property-based & scale tests (`beam-yaml-conformance`):**
   - `PropertyAndScaleTest`: 25 seeded random DAGs verifying declaration-order-invariant SHA-256 digests and cycle-injection rejection, plus **10,000-node chain**, **10,000-node wide fan-out**, and **500-layer repeated diamond** (avoiding exponential naive expansion) tests.
5. **Two-tier Testcontainers + Flink / Spark integration (`beam-yaml-bindings-kafka`, `beam-yaml-flink-it`, `beam-yaml-spark-it`):**
   - **Tier 1 (default CI):** Embedded Apache Flink 2.2 `[local]` MiniCluster and Spark 4.2 `local[2]` (with `spark-connect-shims_2.13` excluded so real Spark `4.2.1` classes load instead of Connect stubs) + real `apache/kafka-native:3.8.0` via Testcontainers 2.0.5 (Docker 29+ compatible) with Awaitility polling.
     - `KafkaBindingsIT`: write, read+filter+project, and two-topic round-trip.
     - `FlinkRunnerIT`: `examples/rename.yaml` and end-to-end **Kafka → Flink 2.2 → Kafka**.
     - `SparkRunnerIT`: `examples/rename.yaml` and end-to-end **Kafka → Spark 4.2 → Kafka** (`SparkRunner`).
     - `SparkStructuredStreamingRunnerIT`: `examples/rename.yaml` and end-to-end **Kafka → Spark Structured Streaming 4.2 → Kafka** (`SparkStructuredStreamingRunner`, with standard Spark 4 `--add-opens` flags for JDK 25 Kryo).
   - **Tier 2 (opt-in full cluster):** `FlinkClusterContainerIT` (`-DflinkClusterIT=true`) starts containerized Flink 2.2 (`flink:2.2.1-java21`) JobManager + TaskManager + Kafka on a shared Docker `Network` with internal DNS aliases (`kafka:9092`, `jobmanager`) to verify REST readiness, TaskManager registration, and Docker network wiring. Note: it does not yet submit a Beam YAML job into the remote JobManager.

## Commands

```bash
# Default full verification (all unit, differential, property, 10k-node scale, and Tier 1 Testcontainers ITs)
./mvnw -B -ntp clean verify

# Opt-in Tier 2 full containerized Flink 2.2 cluster IT
./mvnw -B -ntp -pl :beam-yaml-flink-it -DflinkClusterIT=true verify
```
