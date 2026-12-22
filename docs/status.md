# Work Breakdown Structure & Delivery Status

**Repository:** `apache-beam-yaml-java`  
**Time zone:** `EST (UTC-05:00)`  
**Design source of truth:** [standalone-java-beam-yaml-design.md](standalone-java-beam-yaml-design.md)  
**Testing policy:** JUnit Jupiter + Surefire + Failsafe + **Testcontainers** for real-service integration tests (Kafka, Flink 2.2, Spark 4.2) + Maven Invoker external consumer tests. **No Mockito** (banned via `maven-enforcer-plugin`).  
**Last updated:** `2026-12-22 13:59 EST`

> [!NOTE]
> Live status board for tracking progress across PRs 01–09. All timestamps are in `EST (UTC-05:00)`. ETAs are updated after each completed milestone based on measured build and test timings.

## Dependency Graph (Gantt-Style Critical Path)

```mermaid
flowchart LR
  P0["WBS 00: WBS & Policy Updates"] --> P1["PR 01: Reactor, Wrapper, BOM & Control Pipeline"]
  P1 --> P2["PR 02: Schemas, Codegen, Model, Parser & Minimal Planner"]
  P2 --> P3["PR 03: Compiler, Facade, TestKit, CLI & External Consumer"]
  P3 --> P4["PR 04: Conformance Ledger & Offline JVM Proof"]
  P3 --> P5["PR 05: Graphs, Composites, Flatten & Provider Adapter"]
  P5 --> P6["PR 06: File Bindings & Finite Operators"]
  P6 --> P7["PR 07: Event Time, Windows & Streaming Tests"]
  P7 --> P8["PR 08: Kafka & Flink Testcontainers ITs"]
  P4 --> P9["PR 09: Release Verification & Final Docs"]
  P8 --> P9
```

## Timeline Overview

```text
Work Package                          | Order / Span        | Status
--------------------------------------+---------------------+-----------
WBS 00  Status board & policy updates | [==]                | DONE
PR 01   Reactor, BOM, control pipe    |   [===]             | DONE
PR 02   Schemas, codegen, parser      |      [=====]        | DONE
PR 03   Compiler, CLI, consumer       |           [====]    | DONE
PR 04   Conformance & JVM-only proof  |               [===] | DONE
PR 05   Graphs, composites, providers |               [====]| DONE
PR 06   File bindings & finite ops    |                   [====] DONE
PR 07   Streaming & event-time tests  |                       [====] DONE
PR 08   Kafka & Flink Testcontainers  |                           [=====] DONE
PR 09   Release checks & docs         |                                [===] DONE
```

## Work Breakdown Structure Status Table

| WBS | PR | Work Package | Modules / Deliverables | Depends On | Status | Start (EST) | Finish (EST) | ETA | Last Passing Command | Artifact / Output | Blockers / Notes |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 0.1 | — | WBS status board & testing policy | `docs/status.md`, Testcontainers + no-Mockito policy in design doc | — | `DONE` | 2026-12-22 12:44 | 2026-12-22 12:45 | 2026-12-22 | Host probe: Maven 3.9.9, JDK 25, Docker 29.10.2 | `docs/status.md` | `forwardmeasure-platform` manifesto not mounted in sandbox; Testcontainers + no-Mockito enforced directly |
| 1.1 | PR 01 | Root reactor, Maven Wrapper & BOM | `pom.xml` (`beam-yaml-parent`), `mvnw`, `beam-yaml-bom`, Enforcer rules (no Mockito, no `beam-sdks-java-extensions-yaml`, no versions in non-root POMs), `NOTICE`, `beam-yaml-java` control test | 0.1 | `DONE` | 2026-12-22 12:45 | 2026-12-22 12:53 | 2026-12-22 | `./mvnw -B -ntp clean verify` (2.28s, 3/3 tests pass) | `beam-yaml-java-0.1.0-SNAPSHOT.jar`, `pipeline.schema.yaml` vendored | Verified `Select.<Row>create().withFieldNameAs(...)` preserves order & supports duplicate source projection |
| 2.1 | PR 02 | Schema bootstrap & pinned inputs | `scripts/bootstrap-beam-schema.sh` (curl/wget/python3), `beam-yaml-model/src/main/schema/upstream/2.78.0/pipeline.schema.yaml`, SHA-256 lock, `supplements/2.78.0/` | 1.1 | `DONE` | 2026-12-22 12:53 | 2026-12-22 13:01 | 2026-12-22 | `./scripts/bootstrap-beam-schema.sh 2.78.0` | Pinned schema + supplements | SHA-256 `cd9349a5...`; caught upstream typo `item:` → `items:` on `testElementsSpec.elements` |
| 2.2 | PR 02 | Java schema adapter & local Mustache templates | `beam-yaml-model/src/main/binding/`, `beam-yaml-model/src/main/openapi-generator/jaxrs-spec/` (repo-owned, zero ForwardMeasure refs), `openapi-generator-maven-plugin` (`modelsAsRecords=true`) | 2.1 | `DONE` | 2026-12-22 12:53 | 2026-12-22 13:01 | 2026-12-22 | `./mvnw -B -ntp clean verify` (4.565s) | Generated records in `target/` (55 compiled files) | Nothing generated checked into git |
| 2.3 | PR 02 | Model metadata, YAML 1.2 parser & minimal planner | `.model.meta`, `beam-yaml-parser` (SnakeYAML Engine, YAML 1.2 Core Schema, strict security budgets), `beam-yaml-planner`, dialect/coverage/round-trip tests | 2.2 | `DONE` | 2026-12-22 12:55 | 2026-12-22 13:01 | 2026-12-22 | `./mvnw -B -ntp clean verify` (model 3/3, parser 7/7, planner 8/8, facade 3/3) | `beam-yaml-model`, `beam-yaml-parser`, `beam-yaml-planner` | YAML 1.2 quoting round-trip, aliases, tags, cycles, chains & implicit flatten verified |
| 3.1 | PR 03 | Compiler & public `BeamYaml` facade | `beam-yaml-compiler` (`Create`, `MapToFields`, `Flatten`, `Filter`, `Partition`, `Explode`, `Combine`, `Join`, `AssignTimestamps`, `WindowInto`, `SchemaTransformAdapter`), `beam-yaml-java` (`BeamYaml`) | 2.3 | `DONE` | 2026-12-22 13:01 | 2026-12-22 13:05 | 2026-12-22 | `./mvnw -B -ntp clean verify` (4/4 compiler, 3/3 control) | `beam-yaml-compiler`, `beam-yaml-java` | `SchemaTransformProvider` isolated in `compiler.internal` |
| 3.2 | PR 03 | TestKit, CLI & isolated external consumer | `beam-yaml-testkit` (schema + `PAssert` multiset checks + fragment mocks), `beam-yaml-cli` (Direct Runner), `examples/consumer/` | 3.1 | `DONE` | 2026-12-22 13:01 | 2026-12-22 13:13 | 2026-12-22 | CLI + `examples/consumer/pom.xml` (`[id, jurisdiction]`) | `beam-yaml-testkit`, `beam-yaml-cli`, consumer example | `examples/rename.yaml` + all 5 mutations + packaged CLI pass |
| 4.1 | PR 04 | Conformance ledger & offline JVM proof | `beam-yaml-conformance`, `compatibility/2.78.0/ledger.json`, 12 differential fixtures, 25 seeded property DAGs, 10k-node scale tests (chain/fan-out/500-diamond) | 3.2 | `DONE` | 2026-12-22 13:05 | 2026-12-22 13:29 | 2026-12-22 | `ConformanceSuiteTest` (4/4), `DifferentialFixturesTest` (1/1, 12 fixtures), `PropertyAndScaleTest` (4/4) | `compatibility/2.78.0/ledger.json`, `differential/` | Fixed Kahn tie-breaking + `Map.copyOf` order bugs caught by these tests |
| 5.1 | PR 05 | Full graph semantics & provider adapter | Chains, composites, scoping, forward refs, cycle paths, named outputs, fan-out, implicit/explicit `Flatten`, `explain --format json`, `SchemaTransformAdapter` | 3.2 | `DONE` | 2026-12-22 13:01 | 2026-12-22 13:29 | 2026-12-22 | `PipelinePlannerTest` (8/8), `OperatorsAndStreamingTest` (5/5) | Planner + `compiler.internal` adapter | Zero Mockito; canonical lexicographic topological sort & digest |
| 6.1 | PR 06 | File bindings & finite operators | `beam-yaml-bindings-files` (`TextIO` CSV/text + path allowlist), `Filter`, `Partition`, `Explode`, `Combine`, bounded equijoin | 5.1 | `DONE` | 2026-12-22 13:02 | 2026-12-22 13:05 | 2026-12-22 | `FileBindingsTest` (1/1), `OperatorsAndStreamingTest` (4/4) | `beam-yaml-bindings-files` | Path traversal outside `allowedRoot` rejected |
| 7.1 | PR 07 | Streaming semantics & event-time tests | `AssignTimestamps`, fixed/sliding/session `WindowInto`, keyed `Combine`, late data, `TestStream` deterministic watermark suite (Section 10) | 6.1 | `DONE` | 2026-12-22 13:02 | 2026-12-22 13:05 | 2026-12-22 | `OperatorsAndStreamingTest.section10_*` (pass) | Deterministic streaming suite | Zero wall-clock sleeps |
| 8.1 | PR 08 | Kafka bindings & Testcontainers Kafka IT | `beam-yaml-bindings-kafka` (`KafkaIO` + `max_read_time` + `BIND_005` blank config guard), Testcontainers `apache/kafka-native:3.8.0` | 7.1 | `DONE` | 2026-12-22 13:05 | 2026-12-22 13:53 | 2026-12-22 | `KafkaBindingsIT` (4/4, 0 skipped, 6.287s) | `beam-yaml-bindings-kafka` | Verified write, read+filter+project, two-topic round-trip, and `BIND_005` validation |
| 8.2 | PR 08 | Flink 2.2 runner & remote cluster ITs | `beam-yaml-flink-it`, `beam-runners-flink-2.2` (`FlinkRunner`, Flink `2.2.1`): `FlinkRunnerIT` (stateless, stateful `Combine`, `max_read_time`, zero-match) + `FlinkClusterContainerIT` (`flink:2.2.1-java21` remote job submission & TaskManager failover) | 8.1 | `DONE` | 2026-12-22 13:05 | 2026-12-22 13:57 | 2026-12-22 | `beam-yaml-flink-it -DflinkClusterIT=true`: **8/8** (`01:28 min`) | `beam-yaml-flink-it` | Real remote Kafka→Filter→Combine→Kafka job & TaskManager restart recovery verified on Docker network |
| 8.3 | PR 08 | Spark 4.2 classic, Structured Streaming & cluster ITs | `beam-yaml-spark-it`, `beam-runners-spark-4` (`SparkRunner` + `SparkStructuredStreamingRunner`, Spark `4.2.1`): stateful `Combine`, `max_read_time`, zero-match, regression guard + `SparkClusterContainerIT` (`apache/spark:4.2.1` Master+Worker+restart) | 8.1 | `DONE` | 2026-12-22 13:35 | 2026-12-22 13:59 | 2026-12-22 | `beam-yaml-spark-it -DsparkClusterIT=true`: **10/10** (`35.803s`) | `beam-yaml-spark-it` | Caught real upstream Beam `2.78.0` + Spark `4.2.1` Catalyst `Combine.perKey` bug on Structured Streaming (guarded in test & ledger) |
| 9.1 | PR 09 | Release verification & complete docs | `README.md`, `docs/binding-guide.md`, `docs/security.md`, `docs/testing.md`, `docs/status.md`, `compatibility/2.78.0/ledger.json`, `NOTICE` | 4.1, 8.2, 8.3 | `DONE` | 2026-12-22 13:06 | 2026-12-22 13:43 | 2026-12-22 | `./mvnw -B -ntp clean verify` (14/14 projects, `41.022s`, 69/69 executed tests pass, 1 opt-in cluster IT skipped) | Release-ready checkout | Tier 2 containerized Flink 2.2 cluster IT enabled via `-DflinkClusterIT=true` |

## Environment Baseline (Checked 2026-12-22 12:44 EST)

| Check | Status | Details |
|---|---|---|
| JDK | OK | OpenJDK `25.0.5.1` (Eclipse Adoptium on host, compiling artifacts with `--release 17`) |
| Maven | OK | Apache Maven `3.9.9` at `/opt/apache/apache-maven-3.9.9` (host) |
| Bootstrap tools | OK | `curl`, `wget`, `python3` all present |
| Docker / Testcontainers | OK | Docker `29.10.2` running on host (usable for Testcontainers ITs) |
| Beam `2.78.0` in `~/.m2` | Not cached yet | Needs Maven Central resolution once network is allowed |
| Pre-cached deps in `~/.m2` | Partial | `openapi-generator-maven-plugin` `7.25.0`/`7.26.0`, `testcontainers-bom` `1.21.4`/`2.0.5`, `jackson-databind` `2.22.3`, `snakeyaml` `2.6` |
