# apache-beam-yaml-java

An independent, **100% pure-Java** frontend and compiler for a versioned subset of [Apache Beam YAML](https://beam.apache.org/documentation/sdks/yaml/).

- Parses and emits YAML 1.2 Core Schema with strict security budgets and source spans (no Python, no `YamlTransform`, no expansion service).
- Generates immutable, serializable Java definition records during Maven's `generate-sources` phase using a pure-Java schema binder + local Mustache templates + OpenAPI Generator (`jaxrs-spec`, `modelsAsRecords=true`). Nothing generated is checked into git.
- Compiles validated `ExecutionPlan` graphs directly onto Apache Beam Java SDK transforms (`Create`, `Select`, `Flatten`, `ParDo`, `Combine`, `CoGroupByKey`, `WithTimestamps`, `Window`, `TextIO`, `KafkaIO`).
- Tests run with JUnit Jupiter, Beam `TestStream`, and **Testcontainers** against real services (zero Mockito, enforced by Maven Enforcer).

> [!NOTE]
> This is an independent open-source project under Apache-2.0. It is not affiliated with or endorsed by the Apache Software Foundation.

## Five-Minute Quickstart

```bash
# 1. Build and run unit + integration tests across all 14 reactor projects (JDK 17+ / Maven 3.9+)
./mvnw -B -ntp clean verify

# 2. Refresh pinned upstream Beam schema when upgrading versions (normal builds are offline)
./scripts/bootstrap-beam-schema.sh 2.78.0

# 3. Validate, explain, or test examples/rename.yaml via CLI
java -cp "beam-yaml-cli/target/beam-yaml-cli-0.1.0-SNAPSHOT.jar:beam-yaml-cli/target/dist/lib/*" \
  org.apache.beam.sdk.extensions.yaml.frontend.cli.BeamYamlCli validate examples/rename.yaml
java -cp "beam-yaml-cli/target/beam-yaml-cli-0.1.0-SNAPSHOT.jar:beam-yaml-cli/target/dist/lib/*" \
  org.apache.beam.sdk.extensions.yaml.frontend.cli.BeamYamlCli explain examples/rename.yaml --format json
java -cp "beam-yaml-cli/target/beam-yaml-cli-0.1.0-SNAPSHOT.jar:beam-yaml-cli/target/dist/lib/*" \
  org.apache.beam.sdk.extensions.yaml.frontend.cli.BeamYamlCli test examples/rename.yaml
```

## Modules

| Module | Responsibility |
|---|---|
| `beam-yaml-parent` (root) | Single source of truth for all dependency/plugin versions and Enforcer rules |
| `beam-yaml-bom` | Consumer Bill of Materials |
| `beam-yaml-model` | Schema-generated Java records (`target/`) + `.model.meta` (`SourceId`, `Span`, `Diagnostic`, `Outcome<T>`) |
| `beam-yaml-parser` | YAML 1.2 Core Schema decoder & emitter with security budgets (no Beam dependency) |
| `beam-yaml-planner` | Graph normalization, scoping, cycles, chains, implicit `Flatten`, schema/window inference (no Beam dependency) |
| `beam-yaml-compiler` | Lowers `ExecutionPlan` to Beam SDK transforms; isolates `@Internal` `SchemaTransformProvider` in `compiler.internal` |
| `beam-yaml-java` | Public `BeamYaml` entry point & standard pure-Java bindings |
| `beam-yaml-bindings-files` | Optional `ReadFromText` / `WriteToText` via `TextIO` with path allowlist |
| `beam-yaml-bindings-kafka` | Optional `ReadFromKafka` / `WriteToKafka` via `KafkaIO` (Testcontainers Kafka IT) |
| `beam-yaml-testkit` | Declarative YAML test runner (`mock_inputs`, `mock_outputs`, `expected_inputs`, `expected_outputs`) |
| `beam-yaml-cli` | Standalone CLI (`validate`, `explain`, `providers`, `test`, `run`, `version`) |
| `beam-yaml-conformance` | Purity proof, compatibility ledger validation, differential fixtures, property-based & 10,000-node scale tests |
| `beam-yaml-flink-it` | Integration tests on Apache Beam's classic Java Flink 2.2 runner (Flink 2.2.1) |
| `beam-yaml-spark-it` | Integration tests on Apache Beam's Spark 4 runner (Apache Spark 4.2.1) |

## Documentation

- Architecture & design: [docs/standalone-java-beam-yaml-design.md](docs/standalone-java-beam-yaml-design.md)
- Work breakdown & live status: [docs/status.md](docs/status.md)
- Compatibility ledger (`2.78.0`): [compatibility/2.78.0/ledger.json](compatibility/2.78.0/ledger.json)
- Isolated external consumer example: [examples/consumer/pom.xml](examples/consumer/pom.xml)
