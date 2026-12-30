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
     - `KafkaBindingsIT`: write, read+filter+project, two-topic round-trip, `BIND_005` blank config rejection, multi-partition `bounded_to_latest_offsets`, post-snapshot `stop_offsets`/`start_offsets` isolation, empty topic / mixed empty partition handling, and validation hygiene (`8/8`).
     - `FlinkRunnerIT`: `examples/rename.yaml`, stateless Kafka → Flink 2.2 → Kafka, stateful **Kafka → `Combine(count)` → Kafka**, empty-topic `max_read_time`, zero-match filter, multi-partition `bounded_to_latest_offsets` (streaming default and `streaming=false` / `checkpointingInterval=-1`), explicit `stop_offsets` isolation, and empty/mixed-empty bounded Kafka topics (`9/9`).
     - `SparkRunnerIT`: `examples/rename.yaml`, stateless Kafka → Spark 4.2 → Kafka, stateful **Kafka → `Combine(count)` → Kafka**, zero-match filter, multi-partition `bounded_to_latest_offsets`, explicit `stop_offsets` isolation, and empty/mixed-empty bounded Kafka topics (`7/7`).
     - `SparkStructuredStreamingRunnerIT`: `examples/rename.yaml`, stateless Kafka → Spark Structured Streaming 4.2 → Kafka, empty-topic `max_read_time` clean termination, and a regression guard documenting the upstream Beam `2.78.0` + Spark `4.2.1` Catalyst `StaticInvoke` bug on `Combine.perKey` (`CoderHelpers.fromByteArray(InternalRow, Coder)`) (`4/4`).
     - **SQL conformance (`beam-yaml-sql`):** `SqlConformanceCases` (17 cases, shared through the module's test jar) runs on the direct runner (`DirectRunnerSqlConformanceTest`), Flink 2.2 (`FlinkSqlConformanceIT`), and classic Spark 4.2 (`SparkSqlConformanceIT`).
       - Supported: quoted column names with spaces and slashes, scalar functions, null arguments, functions returning arrays, maps, and arrays of maps, `CROSS JOIN UNNEST`, aggregate functions with `GROUP BY`, `ROW_NUMBER() OVER`, inner and left joins, `UNION ALL`, the row constructor, and error output.
       - Beam 2.78.0's Calcite dialect lacks three things; a guard case for each fails once Beam adds it: functions returning a Java class, row types in `CAST`, and `ARRAY_AGG`.
     - See [runner-compatibility.md](runner-compatibility.md) for the full Beam `2.78.0` runner capability matrix and `KafkaBoundedOffsetSource` verification details.
   - **Tier 2 (opt-in full containerized clusters):**
     - `FlinkClusterContainerIT` (`-DflinkClusterIT=true`, `3/3`): starts containerized Flink 2.2 (`flink:2.2.1-java21`) JobManager + TaskManager + Kafka on a shared Docker `Network` (`kafka:19092`, `jobmanager`), verifies REST `/overview`, **submits a real remote Beam YAML `ReadFromKafka → Filter → Combine(count) → MapToFields → WriteToKafka` job** executing inside the TaskManager, and verifies **TaskManager stop/replacement failover recovery** followed by a second remote job.
     - `SparkClusterContainerIT` (`-DsparkClusterIT=true`, `2/2`): starts containerized Spark `4.2.1` (`apache/spark:4.2.1`) Master + Worker + Kafka on a shared Docker `Network`, verifies Master `/json/` worker registration (`aliveworkers: 1`, `cores: 2`), and verifies worker stop/restart re-registration.

## Commands

```bash
# Default full verification (all unit, differential, property, 10k-node scale, and Tier 1 Testcontainers ITs)
./mvnw -B -ntp clean verify

# Opt-in Tier 2 full containerized Flink 2.2 cluster IT (remote job submission + TaskManager failover)
./mvnw -B -ntp -pl :beam-yaml-flink-it -DflinkClusterIT=true verify

# Opt-in Tier 2 full containerized Spark 4.2.1 cluster IT (Master + Worker + restart recovery)
./mvnw -B -ntp -pl :beam-yaml-spark-it -DsparkClusterIT=true verify
```
