# A Standalone Java Implementation of Beam YAML

**Architecture Decision and Implementation Handover**

**Status** Ready for implementation in an independent open-source repository. The approved direction is a pure Java parser and compiler, a generated definition model, reuse of Beam's providers and runners, and a Beam-compatible package layout. Implementation and compatibility results are pending.

**Audience** The repository owner, implementing agent and reviewers

### Reading Guide

- **Repository owner** — [Decision](#1-the-decision), [module boundaries](#4-maven-architecture-and-java-packages), [delivery plan](#14-delivery-plan-for-the-new-repository) and [acceptance](#16-final-acceptance-and-handover).
- **Implementing agent** — [First steps](#2-what-the-implementing-agent-should-do-first), [first fixture](#3-the-first-executable-contract), [API](#5-public-api-and-lifecycle), [model](#6-generated-model-and-definition-semantics), [compiler](#7-compilation-algorithm) and [providers](#8-providers-and-the-java-sdk-boundary).
- **Reviewer** — [Language coverage](#9-language-coverage-and-delivery-boundaries), [streaming](#10-finite-and-continuous-execution), [trust boundaries](#11-trust-diagnostics-and-operations), [CLI](#12-command-line-and-embedding), [test evidence](#13-conformance-testing-and-release-evidence) and [packaging](#15-build-packaging-and-release-contract).

## 1. The Decision

Build a Java library that takes an ordinary Beam YAML document and produces an executable Apache Beam Java `Pipeline`. A caller should be able to inspect a definition, diagnose a bad connection and see the schema at each output without running the pipeline. When the caller chooses to run it, the same validated definition must support finite inputs and continuous streams.

**Replace Beam's Java `YamlTransform` completely.** [Apache Beam documents](https://beam.apache.org/releases/javadoc/current/org/apache/beam/sdk/extensions/yaml/YamlTransform.html) that this class delegates parsing and expansion to Python. The new implementation owns those operations and produces a standard Java pipeline that an application can submit to an existing Beam runner. Use the Apache Beam Java SDK directly to construct the graph. Retain Beam's data model, transforms, coders, windowing and execution interfaces.

The owner created the repository as `apache-beam-yaml-java`. Publish under the repository owner's verified Maven group ID. Section 4 specifies the Java package hierarchy. This document is the design source of truth for the independent repository (promote or link it as `docs/design.md` when ready). The project must build and run in a clean checkout with no sibling repositories, company Maven parent, private registry, platform BOM, platform credentials, Google account or Kubernetes cluster.

### What “100% Pure Java” Means

| Boundary | Acceptance condition |
|---|---|
| Definition to pipeline | Implement parsing, validation, expansion, schema resolution, binding and graph construction in Java. Use JVM libraries for YAML decoding and the Java SDK for Beam. |
| Runtime | No Beam YAML extension, Python interpreter, Python SDK, embedded interpreter, foreign language harness, JNI bridge for evaluation, Python subprocess or local or remote expansion service. No sidecar, dynamic package installation or downloading an implementation on demand. |
| Builds and tests | Maven and the JDK suffice for the normal build, CLI, unit tests and conformance suite. No Python installation, virtual environment, Python container, network service or private test fixture is needed. A cold Maven build may download pinned dependencies. |
| Execution | The default distribution targets the Java Direct Runner. Other runners are separately selected by an application. A remote Flink installation has its own infrastructure and dependency inventory. Its presence can never be a prerequisite for compiling a definition. |
| Compatibility | A document requiring a Python function or a provider with no Java implementation receives a precise diagnostic before submission. It must never silently acquire a second runtime or run with altered semantics. |
| Independence | No FDS or ForwardMeasure dependency, package, template, identity type, logger, environment variable or custom connector in the library. Any Java application can embed it. |

The deliverable is a Java implementation of a **versioned, published subset of the upstream language**. The Java-only guarantee applies to every supported capability. Claiming that every Beam YAML document runs unchanged would be misleading. For example, the language can contain arbitrary Python. Preserve the distinction between implementation purity and language coverage throughout the README, CLI and release notes.

### Who Does What

| Owner | Responsibilities |
|---|---|
| This library | Generate definition classes, parse and emit YAML, check contracts, resolve bindings, compile to a Java pipeline, run declarative tests and explain incompatibilities. |
| Apache Beam Java SDK | Pipeline and collection types, existing providers and SDK transforms, schemas, coders, windows, triggers, state, timers and runner integration. |
| Selected runner | Scheduling, parallelism, execution, checkpoints and recovery according to its configuration and capabilities. |
| Embedding application | Authentication, authorisation, source approval, credential resolution, job admission, submission, cancellation, audit, business acceptance and idempotent delivery. |

For example, a bank can run a complete customer file through a set of mappings, then apply those mappings to subsequent change events. The library must bind the same field meanings in both pipelines. The bank still decides which file constitutes an approved edition and when subscribers may see it.

## 2. What the Implementing Agent Should Do First

1. Work only in the new repository once the owner supplies it. Record the coordinates, package layout from section 4, Java baseline, Beam version and supported subset in a short architecture decision. Keep the library independent even if FDS is the first consumer.
2. Reproduce the example in section 3 using Beam's Java `Create` and `Select` transforms in a hand-built pipeline. Then implement the shortest route from the YAML document to that same observable result. This separates Beam setup failures from compiler failures.
3. Deliver a Maven-built vertical slice with a negative case, a reusable test fixture and an external consumer test. Prove that it runs in a JDK-only environment before adding optional connector bindings.
4. Extend this foundation in the order in section 14. Keep each change small enough to review and make each claimed capability visible in the conformance report.
5. Do not modify FDS, its deployment, its public API or its build. A later FDS adoption decision is independent of the library's release.

### Baseline to Verify

- Start with Java 17 bytecode and Maven Wrapper using a pinned Maven 3.9.x patch release. Run the library build on JDK 17, 21 and 25. Use the same Java 17 release target for shipped artifacts. The [Beam Java compatibility table](https://beam.apache.org/documentation/sdks/java/) supports this choice. Keep runner verification separate.
- Proposed reference version **Apache Beam 2.78.0**. Pin the Java SDK, test runner, reference source tag `v2.78.0`, its resolved commit and all fixture digests together. Check [the Apache release list](https://beam.apache.org/get-started/downloads/) and artifact resolution before coding. If a necessary artifact is unavailable, document a consistent replacement pin and regenerate the baseline. Never mix unrecorded versions.
- Evaluate SnakeYAML Engine as a Java event/node reader. Resolve and pin a maintained release before the first commit. Verify duplicate-key handling, scalar spelling, tag access, source marks, size limits and alias controls with tests. Bind nodes to generated definition classes. Never enable arbitrary Java object construction.
- Use JUnit Jupiter for library tests, Maven Surefire for unit tests, Failsafe for integration tests, **Testcontainers** (`org.testcontainers:testcontainers-bom`) for deep integration tests against real services (Kafka, Flink, etc.), and Maven Invoker for the separate consumer build. **No Mockito** (ban `org.mockito:*` via Maven Enforcer across the reactor); use real implementations, in-memory fakes/test doubles, Beam `TestStream`, and Testcontainers instead. Resolve Beam's assertion dependencies explicitly in test modules. Keep framework-specific test utilities off the production classpath.
- Use the Java Direct Runner for the first closed-loop integration. Verify the [classic Java Flink runner](https://beam.apache.org/documentation/runners/flink/) against Flink 2.2 (`org.apache.beam:beam-runners-flink-2.2`, dropping Flink 1.20) and the Spark 4 runner (`org.apache.beam:beam-runners-spark-4`) against Spark 4.2. Treat version, JDK and connector compatibility as acceptance criteria.

## 3. The First Executable Contract

Use this small file as `examples/rename.yaml`. It is a proposed acceptance fixture using [field projection and renaming](https://beam.apache.org/documentation/sdks/yaml-udf/) and [declarative assertions](https://beam.apache.org/documentation/sdks/yaml-testing/). Verify it against the chosen reference before labelling it a compatibility result.

```yaml
pipeline:
  transforms:
    - type: Create
      name: Customers
      config:
        elements:
          - {customer_id: "001", country: "GB"}
          - {customer_id: "002", country: "CA"}
          - {customer_id: "002", country: "CA"}
    - type: MapToFields
      name: Project
      input: Customers
      config:
        fields:
          id: customer_id
          jurisdiction: country
tests:
  - name: PreserveIdsAndDuplicates
    expected_outputs:
      - name: Project
        elements:
          - {id: "001", jurisdiction: "GB"}
          - {id: "002", jurisdiction: "CA"}
          - {id: "002", jurisdiction: "CA"}
```

The planner must report a bounded output with fields `id` and `jurisdiction` in that order. Both values are strings. The test must see three rows, including both copies of customer 002, in any order. A broken implementation that converts identifiers to numbers or compares sets will fail. The programmatic API must expose the output even when the document defines no sink. Normal execution never runs embedded tests automatically.

| Change in the example | Required behaviour |
|---|---|
| Replace `customer_id` in the mapping with `customer_number` | Reject during planning. Point to the field expression and list the two available fields. |
| Replace `Customers` in the input with `Missing` | Report an unknown input. Show its source span and the scope searched. |
| Add another `Create` with a different name and refer to `Create` by type | Report ambiguity and list both candidates. Explicit names still work. |
| Declare `language: python` on the mapping | Report an unsupported language before constructing a job. No interpreter lookup or fallback. |
| Remove one expected copy of customer 002 | The pipeline is valid. The test fails and reports a difference in multiplicity. |

## 4. Maven Architecture and Java Packages

### Java Namespace and Publication

Use **`org.apache.beam.sdk.extensions.yaml.frontend`** as the Java package root. Apache Beam already has an [`org.apache.beam.sdk.extensions.yaml` package](https://beam.apache.org/releases/javadoc/current/org/apache/beam/sdk/extensions/yaml/package-summary.html) containing its existing `YamlTransform`. Reserve the distinct child package for this implementation. Do not write classes directly into Beam's existing package, declare a second `YamlTransform`, use package-private Beam internals, or overlay upstream classes. Every concrete Java package belongs to exactly one production JAR.

Keep three decisions separate.

| Decision | Convention |
|---|---|
| Java source layout | Use the SDK extensions hierarchy above and the exact module suffixes below. Mirror the package tree under `src/main/java` and `src/test/java`. Generated packages live under the build output directory. |
| Maven coordinates | Use one independently verified group ID for this entire project, for example `io.github.<owner>` if verified for that account. Use `org.apache.beam` as the group ID only for upstream dependencies. Maven Central [checks namespace ownership](https://central.sonatype.org/register/namespace/). A package declaration grants no publishing rights. |
| Public identity | Describe the project as an independent Java implementation for Apache Beam YAML. Identify the actual maintainers. Publish no ASF-branded binaries, endorsement claims or ASF release numbers. Confirm the public name and licence before publication. |

For the independent project, use the agreed Maven reactor. Apache Beam [uses Gradle upstream](https://github.com/apache/beam/blob/master/CONTRIBUTING.md). Keep all production Java independent of Maven APIs. An upstream proposal can reuse the package tree and tests with Beam's build conventions. Discuss the package name and compatibility scope with the Beam community before submitting a contribution. Apache acceptance is a separate decision.

### Reactor and Dependency Direction

Build a Java frontend. Use Beam's existing providers, Java SDK transforms and runners. The compiler owns the translation from YAML to those APIs. Introduce optional bindings only when a dependency or a specific capability warrants a separate module. Do not build another provider discovery framework, connector library or execution engine.

The artifact prefix is `beam-yaml-`. In the package column, a leading dot appends to `org.apache.beam.sdk.extensions.yaml.frontend`. The dependencies column lists direct project dependencies. Declare upstream APIs directly in any module that uses them. The first two rows are POMs.

| Module | Depends On | Java Package | Responsibility |
|---|---|---|---|
| `parent` | — | — | Root reactor, build plugins, version lock, reproducible builds and quality checks. |
| `bom` | — | — | Align the independent project's public artifacts for consumers. |
| `model` | — | `.model`, `.model.config`, `.model.meta` | Generate definition and configuration types from schemas. Keep source locations and diagnostics in the separate metadata package. No Beam or YAML parser runtime dependency; Jackson annotations/tree types (e.g. `JsonNode`) are allowed for generated record bindings and untyped author subtrees. |
| `parser` | `model` | `.parser` | Decode and emit YAML, retain source locations, bind generated types and report structural errors. No provider or runner dependency. |
| `planner` | `model` | `.planning` | Normalise the graph, resolve ports, infer contracts and construct an immutable plan from explicit capability descriptors. No Beam runtime dependency. |
| `compiler` | `model`, `planner` | `.compiler`, `.compiler.internal` | Lower planned nodes to Beam Java SDK transforms. Isolate the adapter for Beam's internal provider API. No runner or connector implementation. |
| `java` | `model`, `parser`, `planner`, `compiler` | Root package | Publish the `BeamYaml` entry point and assemble the standard, explicitly supported bindings. |
| `bindings-files` | `model`, `planner`, `compiler` | `.io.files` | Optional file-format bindings to Beam IOs and providers. Keep format-specific dependencies separate. |
| `bindings-kafka` | `model`, `planner`, `compiler` | `.io.kafka` | Optional Kafka schema-transform and KafkaIO bindings. No new Kafka client implementation. |
| `testkit` | `java`, `model`, `planner`, `compiler` | `.testing` | Declarative assertions, mock boundaries and reusable Java fixtures. Test dependency for consumers. |
| `cli` | `java`, `testkit`, `bindings-files` | `.cli` | Local commands and Direct Runner distribution. |
| `conformance` | `java`, `testkit` (plus optional `bindings-files`, `bindings-kafka` as their milestones land) | `.conformance` | Internal test project for reference fixtures, binding equivalence, generation drift and coverage reports. |
| `flink-it` | `java`, `testkit`, `bindings-files`, `bindings-kafka` | `.it.flink` | Optional test project for the existing Beam Flink runner, restoration and packaging checks. |

The root manages versions directly in `<dependencyManagement>` and `<pluginManagement>`. Its child BOM lists public artifacts explicitly. **Do not specify version numbers in non-root POMs** for managed dependencies or plugins (use `${revision}` or equivalent parent-managed versioning for reactor modules, and import `beam-yaml-bom` in external consumers so they also omit artifact versions). Never import a child BOM into the parent that builds it. Publish the parent, BOM and libraries together. Add optional module dependencies only as their first working bindings land. Install the CLI separately. Keep conformance and runner integration tests out of the published library dependency graph. This mirrors the clean neutral-contract + separate-bindings pattern (analogous to generating framework-agnostic contracts and implementing runtime bindings separately), while remaining completely independent of any external platform repository or parent POM.

### Source Layout and API Conventions

```text
beam-yaml-java/src/main/java/org/apache/beam/sdk/extensions/yaml/frontend/BeamYaml.java
beam-yaml-model/target/generated-sources/beam-yaml/org/apache/beam/sdk/extensions/yaml/frontend/model/Document.java
beam-yaml-parser/src/main/java/org/apache/beam/sdk/extensions/yaml/frontend/parser/YamlParser.java
beam-yaml-planner/src/main/java/org/apache/beam/sdk/extensions/yaml/frontend/planning/ExecutionPlan.java
beam-yaml-compiler/src/main/java/org/apache/beam/sdk/extensions/yaml/frontend/compiler/PipelineCompiler.java
beam-yaml-compiler/src/main/java/org/apache/beam/sdk/extensions/yaml/frontend/compiler/internal/SchemaTransformAdapter.java
beam-yaml-bindings-kafka/src/main/java/org/apache/beam/sdk/extensions/yaml/frontend/io/kafka/KafkaBindings.java
beam-yaml-testkit/src/main/java/org/apache/beam/sdk/extensions/yaml/frontend/testing/YamlTestKit.java
```

- Add a `package-info.java` for each exported package, documented immutable contracts and explicit nullability. Follow Beam's [PTransform style guide](https://beam.apache.org/contribute/ptransform-style-guide/) for any composite transforms. Use descriptive transform labels and conventional `PTransform` and `expand` signatures where applicable.
- Keep Beam SDK objects at the compilation boundary. No Beam class in a generated definition, no parser package in Apache Beam core and no exposure of `@Internal` types from a public method. Give each JAR a distinct automatic module name. Test the actual dependency tree for duplicate classes and split packages on every Beam upgrade, including a check against the upstream YAML extension in isolation. Block release on a collision.
- Keep ordinary library JARs unshaded. Package the CLI with a launch script and pinned `lib/` directory. Preserve service metadata. Include a CI test of the packaged classpath. Never bundle the upstream YAML extension, a Flink cluster or credentials.
- Keep `examples/consumer/` outside the reactor. Its public POM imports the BOM and uses `beam-yaml-java` plus an explicit runner. Copy it outside the repository and run against locally installed artifacts. Also build a parser-only consumer without the SDK, and add optional IO bindings explicitly to the runner examples.

**Scope rule.** Reuse the Java SDK instead of publishing a parallel provider framework. A connector binding specifies how YAML fields map to Beam's Java classes and what the outputs mean. The Apache Beam dependency supplies the implementation. Section 8 defines the evidence needed for an exception.

## 5. Public API and Lifecycle

The signatures below are proposed API contracts. They illustrate intended use and are not claims about existing artifacts. Keep type names stable across the examples, implementation and CLI.

```java
BeamYaml yaml = BeamYaml.standard();
Source source = Source.path(Path.of("examples/rename.yaml"));
ParsedDocument document = yaml.parse(source).orThrow();
ExecutionPlan plan = yaml.plan(document).orThrow();

PipelineOptions options = PipelineOptionsFactory.create();
CompiledPipeline compiled = yaml.compile(plan, options).orThrow();
PCollection<Row> projected = compiled.rows(OutputRef.main("Project"));

// An application may attach its own transforms or assertions here.
PipelineResult result = compiled.pipeline().run();
```

In the illustrative API, `Pipeline`, `PipelineOptions`, `PipelineOptionsFactory`, `PipelineResult`, `PCollection` and `Row` come from the Beam Java SDK. All other public types in the example belong to this project. Import `org.apache.beam.sdk.extensions.yaml.frontend.BeamYaml` as the entry point. Do not import Beam's `YamlTransform`.

The user supplies a runner dependency and options. Calling `run()` is an explicit action. A pipeline with no sink has no durable business effect. Tests attach their assertions before execution.

| Entry Point | Contract |
|---|---|
| `BeamYaml.standard()` | Immutable, reusable engine with the explicitly registered built-ins. No classpath scanning or connector discovery by default. |
| `BeamYaml.builder()` | Configure trusted bindings, feature profile, input policy, approved resources and target capabilities. Reject duplicate registrations before consuming a document. |
| `parse(Source)` | Accept UTF-8 text, bytes or a caller-selected local file. Return `Outcome<ParsedDocument>`. Keep origins separate from generated fields. A caller-owned stream remains open. The path overload closes its own reader. |
| `emit(Document)` | Return `Outcome<String>` using the same generated definition contract. No provider lookup or plan expansion. |
| `plan(ParsedDocument)`, `plan(Document)` | Resolve the document into `Outcome<ExecutionPlan>`. This is the authoritative validation step. Render diagnostics and output contracts without contacting sources. |
| `compile(ExecutionPlan, PipelineOptions)` | Verify plan and catalogue agreement, create a fresh Beam graph, bind in topological order and return `Outcome<CompiledPipeline>`. Never submit a job. |
| `CompiledPipeline.pipeline()`, `rows(OutputRef)` | Expose the SDK pipeline and named row collections. `rows(OutputRef)` returns `Outcome<PCollection<Row>>` so error handling matches `parse`, `emit`, `plan` and `compile` (callers may use `.orThrow()`). A sink has no data output unless advertised. Reject unknown, ambiguous or non-row outputs with a typed diagnostic. |
| `YamlTestKit.run(parsedDocument, suite, options)`, `run(document, suite, options)` | Build a fresh graph per test. Apply test replacements, attach assertions, execute with the chosen test runner and return a structured report. Prefer the `ParsedDocument` overload so diagnostics retain `SourceMap` spans. |
| `Outcome<T>` | Success contains a non-null result and possible warnings. Failure contains one or more errors and no partial result. `orThrow()` raises a typed exception preserving all safe diagnostics. |

Use instance-level registration. No mutable global registry or implicit environment configuration. A parsed document and plan may be shared between threads. Each compilation owns a new SDK graph and private binding state. Never cache a live `Pipeline`, a `PCollection`, options carrying credentials or worker contexts. If compilation fails partway through, discard the graph. A caller must be able to reuse the unchanged plan for another compilation.

Support a programmatic path into the same model. A Java client should be able to build a typed `Document` and invoke `plan` without serialising to YAML first. Both input paths receive the same validation. Maintain one canonical compiler.

## 6. Generated Model and Definition Semantics

**Generate the complete supported YAML definition model during Maven's `generate-sources` phase.** The project owns handwritten compiler structures and diagnostics. It does not maintain a second handwritten Java representation of any YAML construct covered by a schema.

### Generation Inputs and Reproducibility

1. Vendor the exact [pipeline schema](https://github.com/apache/beam/blob/master/sdks/python/apache_beam/yaml/pipeline.schema.yaml) from the pinned Beam tag into `beam-yaml-model/src/main/schema/upstream/<version>/`. Apache Beam does **not** publish `pipeline.schema.yaml` as a Maven artifact; it ships only in the source distribution and Python wheel. As a narrow exception to the offline/no-Python rule, a bootstrap script used when pinning or upgrading a Beam version may fetch the file from the immutable GitHub tag commit using whichever host tool is available (`curl`, `wget`, `python`, etc.) and verify its SHA-256. Normal Maven builds (`./mvnw verify`) read only the vendored copy offline and never hit GitHub or invoke Python. Record the resolved commit, source path, SHA-256, licence and provenance. Never fetch a moving branch during a build.
2. Beam's [versioned loader](https://beam.apache.org/releases/pydoc/2.78.0/_modules/apache_beam/yaml/yaml_transform.html) conditionally incorporates `transforms.schema.yaml` for per-transform validation. Inspection of the Apache Beam `2.78.0` source distribution and Linux CPython 3.11 wheel confirmed that **both** contain `pipeline.schema.yaml` and **neither** contains `transforms.schema.yaml`. Never invoke the Python schema generator from Maven, CI or normal builds.
3. Because `transforms.schema.yaml` is not distributed with Beam `2.78.0`, supply version-controlled supplemental transform schemas under `src/main/schema/supplements/<version>/`. Record the reference behaviour, test IDs and rationale for each supplement, including transform configuration, test and window shapes. Keep the authoritative JSON Schema for validation distinct from a provider's Java configuration schema. A build fixture compares the latter with `configurationSchema()` in compiler tests. No provider dependency may enter the model build.
4. Generate the typed definition model using the established **schema-adaptation + OpenAPI Generator (`jaxrs-spec`, `modelsAsRecords=true`) + custom Mustache templates** pattern rather than building a custom Java code generator from scratch:
   - Write a small **Java** build-time schema adapter (no Python) that transforms the pinned JSON Schema (`pipeline.schema.yaml` + supplements) into an OpenAPI 3.0.3 binding specification (`components.schemas`) emitted under `target/` (not checked in), rewriting `#/$defs/` to `#/components/schemas/`. The original JSON Schema stays the authoritative validity judge.
   - Run `openapi-generator-maven-plugin` (`jaxrs-spec`, `modelsAsRecords=true`, `generateApis=false`, `generateSupportingFiles=false`, `generateModels=true`, `hideGenerationTimestamp=true`, `openApiNullable=false`, `disallowAdditionalPropertiesIfNotPresent=true`, `useBeanValidation=false`). Map free-form `object`/`AnyType` properties to `com.fasterxml.jackson.databind.JsonNode` (or a dedicated sealed tree if `jackson-databind` is later removed).
   - Maintain independent, repo-owned Mustache templates under `beam-yaml-model/src/main/openapi-generator/jaxrs-spec/` (outside `src/main/resources/` so build-time templates stay out of the published JAR) for immutable `Serializable` Java records, `sealed interface` discriminated unions (`@JsonTypeInfo`/`@JsonSubTypes`), nested enums, defensive `List.copyOf`/`Map.copyOf`/`Set.copyOf` compact constructors, and an intentionally empty `additional_properties.mustache` partial (avoiding OpenAPI Generator's bug when generating non-Map models with `additionalProperties`). Do not include the unused mutable-POJO branch or depend on any ForwardMeasure artifact, template or utility class. Keep the Java schema adapter under `src/main/binding/` (or a build-only helper) so it stays off the runtime classpath as well.
   - Handle generator edge cases explicitly: use vendor-extension hooks (`x-java-type`, `x-java-behaviour`, `x-java-check`, `x-java-omit`, `x-java-enum`, `x-java-sealed`) instead of editing generated files; use `<nameMappings>` for `Object` method collisions (e.g. `wait`); handle undiscriminated unions deliberately (text-or-object `textForm` vs. merged object with `x-java-check`); and do **not** emit `default: []` / `default: {}` where absent must be distinguished from explicit empty. Because plain nullable record components conflate absent and explicit `null`, preserve key-presence metadata alongside the parsed document (or via explicit presence tracking on affected records) where null vs. absence matters.
5. Generate into `target/generated-sources/beam-yaml` (and emit the adapted OpenAPI binding specification under `target/` as well — **never check in generated code or intermediate generated binding files**) and register the source root with Maven. Use pinned local schema resolution, fixed encoding and deterministic file order. Never edit generated output. Generate twice from clean directories and compare the file manifest and bytes. A stale checksum, unresolved reference, changed provider configuration or loss of a union alternative must fail the corresponding test.
6. Run three schema/model verification tests: (a) the dialect schema equals the pinned upstream schema plus reviewed supplements with zero unexpected drift, (b) every member name reachable from the dialect root has a corresponding place in the binding specification, and (c) parse → emit → parse tests comparing the typed definition, ordered fields, tagged outputs, nullability, test cases and scalar values. Preserve unknown transform configurations as safe typed values (`JsonNode` / `others` via `@JsonAnySetter`/`@JsonAnyGetter`) for inspection and re-emission. Execution still requires an approved binding. Comments and original whitespace are outside the semantic round-trip guarantee.

### Ownership of Types

| Type | Owner | Meaning |
|---|---|---|
| `Document`, `TransformSpec`, `TestCase` | Generated model | Root pipeline, nested definitions, explicit and implicit declarations, and declarative tests. No proprietary mandatory keys. |
| `InputSpec`, `OutputRef`, `ConfigValue` | Generated model | Reference unions, scalar and collection shapes. Distinguish named input maps from ordered input lists, absent values from explicit empties and quoted identifiers from numbers. |
| Transform configuration records | Generated model | One typed YAML configuration per supported variant. Reuse existing Java provider types or Beam `Row` at the binding boundary. Avoid handwritten mirrors of either contract. |
| `SourceId`, `Span`, `Origin`, `SourceMap`, `Diagnostic`, `Outcome<T>` | Handwritten metadata | One-based start, exclusive end, logical source paths, related locations, structured errors and outcomes. Never inject tracking fields into the user's document. |
| `ParsedDocument` | Parser | Pair a generated `Document` with a source map. The facade passes the two parts separately to the planner. Programmatic definitions use logical paths. |
| `CollectionContract`, `PlannedNode`, `ExecutionPlan` | Planner | Resolved edges, ordered row schemas, boundedness, windowing, keys, stable labels, binding IDs and versions, generated configuration, graph digest and origin. No SDK graph, connector or live provider. |
| `CompiledPipeline` | Compiler | A fresh Apache Beam Java graph and its resolved exports. Never serialise these as a YAML definition. |

Use immutable records, sealed alternatives and defensive copies. Names in this document are target public names for the generator. Provide factory conveniences such as `OutputRef.main(...)` either through generator template extensions (e.g. `x-java-behaviour`) or on a companion utility class (e.g. `OutputRefs.main(...)`). Avoid editing generated files to add helpers. YAML syntax and validation belong to the parser. Binding-specific checks occur during planning. A parser-only application can inspect and round-trip a graph even if it has no implementation for a named transform.

### Field Types and Determinism

- Define one conversion table from YAML scalars through provider configuration and the planner's logical schema to Beam `Schema`, `Row` and coders. Share it with test fixtures and CLI inspection. Start with string, boolean and signed 64-bit integer. Add decimals, timestamps, nested rows, arrays, bytes and nulls only with explicit conversion and compatibility tests.
- For the first `Create` implementation require nonempty, homogeneous row mappings with unambiguous types. Validate every row. Preserve the first row's field order and bind subsequent rows by name. Reject incompatible rows with their locations. Treat mixed, all-null or empty inputs as unsupported until their semantics are verified.
- Do not silently convert a quoted identifier into a number, an unknown field into null, or a decimal into a floating-point approximation. Distinguish a missing field, an explicit null and an empty string. **Default YAML scalar profile:** use YAML 1.2 Core Schema (SnakeYAML Engine's default) rather than PyYAML's YAML 1.1 rules, avoiding silent coercion of unquoted words like `yes`/`no`/`on`/`off` to booleans, octal leading-zero integers, and implicit bare timestamps. Document any divergence from upstream Beam YAML fixtures that rely on YAML 1.1 semantics in `compatibility/<beam-version>/`, and emit clear diagnostics when YAML 1.1-ambiguous unquoted scalars appear in typed positions.
- Derive stable node paths and Beam transform labels from scope and declared names, with deterministic disambiguation for repeated unnamed types. Keep the output field order and the order of meaningful lists. Canonicalise only mappings whose order is immaterial. A plan digest includes provider versions, schema, resolved edges, window rules and compatibility profile. Keep source locations, transient IDs, raw secrets and comments out of it. Never use an opaque plan digest as a runner state migration guarantee.

## 7. Compilation Algorithm

The [pinned Beam YAML implementation](https://beam.apache.org/releases/pydoc/2.78.0/_modules/apache_beam/yaml/yaml_transform.html) is the primary behavioural reference for scope resolution, expansion, window placement and error handling. Record any intentional deviations in the compatibility ledger. The following stages describe the Java implementation.

| Stage | Work | Reject Before Continuing |
|---|---|---|
| 1. Read | Decode one UTF-8 document with location marks. Apply the input policy before constructing domain objects. | Malformed YAML, duplicate keys, unsafe tags, unsupported multiple documents or exhausted resource budget. |
| 2. Bind | Bind the root, graph forms, tests and provider-neutral configuration. Check known required and unknown properties by scope. | Missing pipeline, invalid input forms, incompatible declarations and unsupported options. |
| 3. Expand | Lower supported source and sink shorthand, chains, nested composites and implicit flattening into named nodes and ports. Preserve origins. | Conflicting explicit and inferred wiring or an unsupported shorthand. |
| 4. Resolve | Build symbol tables per scope before following references. Resolve forward references, composite exports and named output tags. | Unknown names, illegal scope crossings, duplicate exports, ambiguous shorthand and cycles. |
| 5. Select bindings | Use the immutable catalogue and feature profile to select an approved Java binding for each generated configuration. Never instantiate a provider here. | Unknown binding, version mismatch, unsupported expression language or invalid configuration. |
| 6. Infer | In deterministic topological order, infer collection contracts, validate field access, align input schemas and propagate window settings. | Missing fields, invalid conversions, incompatible flatten/join inputs, unusable grouping keys or unsupported window semantics. |
| 7. Check | Validate all declared nodes, including disconnected branches. Check required error routing, approved resources and target capabilities. | Unconsumed declared error output, unavailable runner feature or rejected resource. |
| 8. Lower | Apply registered Java transforms once per node to a fresh SDK pipeline. Verify actual output names, boundedness, coders and schemas against the plan. | Provider contract violation, unresolved export or incompatible SDK graph. |
| 9. Submit | Return the graph to its owner. The CLI executes only an explicit `run` or `test` request. | A failed validation or compilation can never be submitted. |

### Graph Rules That Need Dedicated Tests

1. **Reference identity.** The reference indexes both names and types. If `Create` could name two transforms, report both. An explicit name can also collide with a type. Preserve the candidates until the reference is resolved. A type-only lookup must never select whichever provider or node was visited first.
2. **Outputs.** Resolve `Split.rejected` by the last dot under the pinned rules. A sole output is implicit. A transform with a main and declared error output can resolve its main output under the upstream exception. Otherwise require the output name. Model error collections as real graph edges.
3. **Multiple inputs.** A list that implies flattening has different semantics from a map of named inputs to a join. Insert a typed flatten node only where the reference does. Keep join inputs distinct. Preserve fan-out by reusing the original `PCollection` for each downstream branch.
4. **Scoping.** A nested chain consumes its declared input and exports its declared results. Reject references that bypass the composite interface. Report a whole dependency cycle, including the closing reference. Include tests for self-reference, sibling chains with identical local names and valid forward references.
5. **Deterministic expansion.** Normalisation must terminate and produce the same plan for equivalent shorthand and explicit forms. Track generated nodes back to the YAML that caused them. Build adjacency indexes and use a stable topological sort. Graph traversal should take work proportional to nodes and edges, apart from deterministic sorting and provider checks. Never expand a shared upstream branch once per path.

## 8. Providers and the Java SDK Boundary

### Reuse Policy

Apache Beam supplies Java transforms, many providers and execution runners. Our library connects a YAML definition to these facilities. It must decide how a particular YAML operation maps to Java, including its configuration, ports, schemas and errors. Beam's catalogue of Java classes is evidence of available building blocks. It does not establish identical YAML semantics for every configuration.

| Concept | Example | Responsibility |
|---|---|---|
| YAML transform type | `MapToFields` | The operation selected by the author. |
| Binding | Plain field rename → `Select` | This project's translation of a supported configuration to a specific Beam implementation. |
| Java provider | `KafkaReadSchemaTransformProvider` | A Beam factory that turns a typed configuration row into a schema transform. |
| Java SDK transform | `Select`, `Flatten`, `Combine` | A Beam operation applied to the graph. It can be used directly without a provider. |
| Runner | Direct Runner or Flink Runner | Executes the entire pipeline. The embedding application selects it. |

The parser never loads providers. The planner uses versioned, static descriptions of supported variants. The compiler resolves each approved binding only when the graph is built. The host selects a runner independently. That separation allows a diagram editor to inspect a definition on a JVM without installing connector libraries or launching a job.

### Binding Selection

For each new variant, record the Java implementation, pinned artifact, configuration mapping, required input and output contracts, limits, security review and test IDs. Prefer a matching Java provider or public SDK transform that already has the required semantics. Prefer the public API if two choices are equivalent. Compose existing transforms where necessary. Only implement new processing logic after recording a failing equivalence fixture and the specific gap in both alternatives. A missing implementation produces an unsupported-feature diagnostic. Never dispatch to Python as a fallback.

| YAML Operation | Existing Beam Candidates | Check Before Enabling |
|---|---|---|
| `Create` | Java `Create` and schema-aware `Row` | Preserve typed values, the declared field order, multiplicity and row coder. |
| `MapToFields` | [`Select.Fields.withFieldNameAs`](https://beam.apache.org/releases/javadoc/current/org/apache/beam/sdk/schemas/transforms/Select.Fields.html) for plain field renames. [`JavaMapToFieldsTransformProvider`](https://beam.apache.org/releases/javadoc/current/org/apache/beam/sdk/schemas/transforms/providers/JavaMapToFieldsTransformProvider.html) for separately reviewed variants. | The first example uses only projection and renaming. No evaluation of input strings as code. Verify duplicate source-field projection (e.g. `a: customer_id, b: customer_id`), output field order preservation, and nested/dotted path edge cases in the control pipeline before committing solely to `Select`. |
| `Flatten`, `Explode`, `Filter` | `Flatten`, `FlattenTransformProvider`, `JavaExplodeTransformProvider`, `JavaFilterTransformProvider` | Prove schema alignment, null and cardinality semantics. Reject variants needing dynamic code compilation. Flatten concatenates inputs and retains duplicate rows. |
| `Combine`, `WindowInto`, `AssignTimestamps` | Java `Combine`, `Count`, `Sum`, `Window` and `WithTimestamps` | Check group keys, timestamp units, boundaries, panes, lateness and empty inputs. |
| File sources and destinations | `FileReadSchemaTransformProvider`, `FileWriteSchemaTransformProvider`, Java `TextIO` and format-specific Beam IOs | Verify format, encoding, generated fields, splitting, file naming and permitted paths. |
| `ReadFromKafka`, `WriteToKafka` | [`KafkaReadSchemaTransformProvider`](https://beam.apache.org/releases/javadoc/current/org/apache/beam/sdk/io/kafka/KafkaReadSchemaTransformProvider.html), `KafkaWriteSchemaTransformProvider`, Java `KafkaIO` | Check metadata, wire format, timestamps, offset controls and error ports. Require the optional dependency only for Kafka. |
| Later connector candidates | Beam JDBC, Debezium and Iceberg providers | Evaluate only against a concrete request and its fixtures. No blanket enablement based on class availability. |

### Isolating Beam's Internal APIs

The SDK marks [`SchemaTransformProvider`](https://beam.apache.org/releases/javadoc/current/org/apache/beam/sdk/schemas/transforms/SchemaTransformProvider.html) and [`SchemaTransform`](https://beam.apache.org/releases/javadoc/current/org/apache/beam/sdk/schemas/transforms/SchemaTransform.html) as internal. Keep their use in `compiler.internal` behind a small Java adapter. Neither type should appear in the public frontend API. Keep the compiler free of compile-time imports from optional connectors. An optional binding supplies metadata, the expected provider identifier, and an explicit typed factory registered through `BeamYaml.builder()` (no classpath scanning or custom `ClassLoader` isolation required). Verify the registered identity before use. Never let an input document choose an implementation class, download code or expand its own classpath.

1. Resolve the single approved implementation. Detect missing dependencies, collisions and incompatible versions. Do not resolve ambiguity by iteration order.
2. Compare the provider's `identifier()` and `configurationSchema()` with the recorded descriptor. Map the generated YAML configuration into a typed Beam `Row` using the provider's own schema. Validate names, types, defaults, nullability, nested fields and collection ordering. Reject unmapped properties. Avoid a JSON intermediate.
3. Apply the provider with its actual port names. Check `inputCollectionNames()` and `outputCollectionNames()` where specified. Capture dynamic outputs explicitly. The provider's configuration schema describes parameters. Validate the collection schemas separately.
4. Build the input [`PCollectionRowTuple`](https://beam.apache.org/releases/javadoc/current/org/apache/beam/sdk/values/PCollectionRowTuple.html), using an empty tuple attached to the current pipeline for a source where appropriate. Apply the transform once. Map returned tags into the plan's output references. A sink may have no data output.
5. Compare all resulting output schemas, tags, coders and boundedness with the plan. Fail compilation on disagreement. Never keep a partially built pipeline for submission.

Within the adapter the essential operation is small. The caller has already resolved the approved provider and prepared the validated configuration and inputs.

```java
SchemaTransform transform = provider.from(configurationRow);
PCollectionRowTuple outputs = inputs.apply(stableLabel, transform);
```

For direct Java SDK bindings the compiler instead calls the SDK with typed arguments. Never wrap all transforms in custom providers just to make these two binding paths look alike. Keep user-defined providers optional. Test each supported binding against an equivalent hand-built SDK pipeline, including declared outputs, failure paths, worker serialisation and duplicate handling.

### Runner Ownership

| Existing Runner | Project Use | Required Proof |
|---|---|---|
| [Java Direct Runner](https://beam.apache.org/documentation/runners/direct/) | Local fixtures, CLI and normal CI | JVM-only packaged run with no expansion service. |
| [Classic Flink Runner](https://beam.apache.org/documentation/runners/flink/) | First distributed target for batch and streaming | Pinned Java, Beam, connector and Flink versions, checkpoints and recovery tests. |
| [Spark Runner](https://beam.apache.org/documentation/runners/spark/) | Candidate for a later compatibility profile | Identify the precise runner flavour. Its Structured Streaming variant has different coverage from the legacy runner. |
| [Dataflow Runner](https://beam.apache.org/documentation/runners/dataflow/) | Optional, selected by a consumer | Verify only if requested in a separately authorised environment. |

Add no runner implementation to this project. An executable graph on the Direct Runner proves nothing about recovery or connector support on another runner. Publish results by tested combination using the [Beam capability matrix](https://beam.apache.org/documentation/runners/capability-matrix/) as a starting point.

## 9. Language Coverage and Delivery Boundaries

Derive the inventory from the pinned release of the [Beam YAML transform catalogue](https://beam.apache.org/releases/yamldoc/current/). The published index changes over time. Maintain a versioned row for each transform **and configuration variant**. A passing rename test does not imply that arbitrary expressions in `MapToFields` work.

| Milestone | Required Capabilities | Evidence Before Claiming Support |
|---|---|---|
| M1 · First slice | Named transforms, explicit single inputs, `Create` with homogeneous rows, `MapToFields` projection and rename, exposed output and `expected_outputs`. | Section 3 succeeds through library and CLI. All five mutations behave as specified. |
| M2 · Reusable graphs | `chain`, source and sink shorthand, scoped composites, named and list inputs, named outputs, fan-out, explicit and implicit `Flatten`. | Equivalent explicit and shorthand graphs agree. Ambiguity, cycles, scope leaks, broken ports and incompatible schemas fail before submission. |
| M3 · Finite data | Approved variants of `Filter`, `Partition`, `Explode`, `Combine` for count and sum, bounded equijoins, error routing, file reads and writes. | Prove field types, duplicate preservation, null handling, one-to-many joins, quarantined rows and complete file output. Declare precisely which expression forms work. |
| M4 · Streaming semantics | `AssignTimestamps`, fixed `WindowInto` and equivalent window shorthand, keyed `Combine`, then sliding and session windows where verified. | Deterministic tests of time boundaries, merging, late data and multiple outputs. No dependence on wall-clock sleeps. |
| M5 · Live runner | Optional `ReadFromKafka` and `WriteToKafka` bindings, bounded file pipeline and continuous job on the classic Flink runner. | Test actual Java artifacts, resume, replay, rescaling and controlled shutdown. Publish the exact runner and connector matrix. |
| Subsequent proposals | SQL, more connectors, richer expressions, additional joins, external provider descriptions and template tooling. | Separate design, dependency review, compatibility tests and an explicit decision about support. |

Pure Java is a constraint on future work as well. Python UDFs, `PyTransform`, arbitrary scripts, inline Java compilation, Jinja rendering, remote expansion, automatic package installation and untrusted provider downloads are outside the initial supported profile. Reject them explicitly. Do not reinterpret a Python expression as Java or invent an alternative language under an upstream language name. If a feature requires upstream behaviour we cannot reproduce, record the gap and leave it unsupported.

### Semantics That Must Be Specified Per Transform

- **Projection and filtering.** Keep null propagation, field references, output order, append/drop behaviour and error policy explicit. A string in a field-reference position is resolved against the input schema. Never execute it as code.
- **Combine and joins.** Type-check keys, equality, aggregation, overflow, missing values, empty inputs and output names. Preserve the cardinality of duplicate matches. Verify that the selected Java combiner is safe for parallel partial aggregation. A bounded join is distinct from a streaming join that would retain unbounded state.
- **Files.** Document encoding, newline handling, field names, glob behaviour, compression and sharding for each format. Require an explicit schema or an approved, pinned schema supplied by the caller when inference would otherwise require reading a live source at planning time. Record a narrower profile in the ledger. Use Beam file transforms and runner splitting.
- **Messaging.** Validate key/value encoding, schema, metadata, timestamp policy, offset policy, consumer isolation and invalid record handling. Use [Beam KafkaIO](https://beam.apache.org/releases/javadoc/current/org/apache/beam/sdk/io/kafka/KafkaIO.html) through the optional provider. Fail an unsupported format before contact with a broker. Never interpret a replay as permission to overwrite a newer business result.
- **Errors.** Only implement error outputs for operators that declare the corresponding shape. Account for good and failed records separately. A failed source or unavailable destination is a job error unless the exact provider contract defines otherwise. Do not turn infrastructure failures into rejected business rows.

## 10. Finite and Continuous Execution

Use the same graph model in both modes. Each source declares boundedness. Propagate it through binding contracts and check the resulting SDK collections. A runner flag alone cannot turn an open-ended source into a reproducible snapshot.

| Question | Finite Import | Continuous Pipeline |
|---|---|---|
| Input boundary | Explicit files, immutable edition or recorded finite range. | Open-ended source with a declared timestamp and progress policy. |
| Completion | All input is processed, the runner reaches its successful terminal state and the host verifies the required writes. | Remains active until drained, cancelled or failed. A quiet interval does not signify completion. |
| Aggregation | Global grouping can be meaningful over a finite collection. | Reject unsupported global grouping with an unbounded input and default trigger. Validate window, trigger and retention semantics before launch. |
| Recovery | Rerun the same approved inputs and reconcile writes. | Restore supported runner state and offsets. Test late arrivals and replay after restoration. |
| Results | Compare typed output multisets, rejected rows and publication receipts. | Compare output by window, key, pane where observable, event time and update semantics. |

Use Beam's native event-time model as documented in the [programming guide](https://beam.apache.org/documentation/programming-guide/). Resolve timestamp units and time zones explicitly. Differentiate assigning timestamps from generating watermarks. A record timestamp does not dictate how a runner must advance progress for idle partitions. Document source-specific assumptions and test them on each supported runner.

Keep state partitionable by deterministic business keys. Let Beam and its runner handle grouping, partition exchange, windows, timers and state lifecycle. Do not add a single global writer, an all-keys scan per record, forced single-partition shuffle, driver-side materialisation of all input, or a scheduler inside the library. A genuinely global aggregation must be identifiable in an explanation of the plan.

**Streaming acceptance scenario.** Use UTC event times and fixed one-hour windows. Send B at 09:01, A at 10:00 and B at 09:59. Keep the watermark below 10:00 until those events have arrived, then advance past the window end. With a final count per window and zero allowed lateness, B's first window must contain two records. In a second case advance past the boundary before the 09:59 arrival and verify the declared late-data behaviour. Include an event exactly at 10:00 in the following window. Advance the watermark to infinity to finish the test. This isolates arrival order from explicit progress and catches implementations that close every key when one record carries a later timestamp.

**Delivery guarantees.** Neither successful graph construction nor runner checkpointing proves that an external HTTP destination or database has applied an update once. Describe every sink's acknowledged boundary, retry behaviour and duplicate risk. The host supplies the business operation identity and reconciliation rules. Never promise exactly-once delivery based solely on a runner setting.

## 11. Trust, Diagnostics and Operations

Treat every definition, including a test suite, as untrusted input. Running a definition may grant access to data. Parsing one must not grant that access. Apply the [OWASP deserialisation guidance](https://cheatsheetseries.owasp.org/cheatsheets/Deserialization_Cheat_Sheet.html) and the following project rules.

| Surface | Required Behaviour |
|---|---|
| Input | Consume data nodes only. Reject duplicate keys, arbitrary tags, recursive structures, aliases and merge keys in the first profile. Apply configurable byte, nesting, node and expansion budgets while reading. Report the exhausted budget. Never truncate a valid graph silently. |
| Resource access | The host supplies an immutable allowlist of connectors, resource identifiers, paths and endpoints. Validate resolved targets, including file traversal and symlinks. Deny remote includes, unexpected URL schemes and arbitrary class loading. |
| Code | No dynamic compilation, scripting, template execution, package installation, `Runtime.exec`, process-based providers, network expansion or executable configuration. Reject unknown options instead of passing them through to a runner. |
| Execution | Pin runner selection, classpath and application options outside YAML. Require explicit permission for writes. Put real effects behind test doubles unless a specific integration suite grants access to isolated resources. |
| Secrets | Accept opaque handles through approved host bindings. Never embed secrets in the document, serialised worker functions, plan explanation, command line, digest input, fixture or exception message. Resolve credentials at the appropriate execution boundary. |
| Diagnostics | No source rows or configuration dumps in normal logs. Sanitise third-party errors. Emit counts, phase durations, safe node IDs and stable error codes. Detailed plan output is explicitly requested and redacted. |

Proposed diagnostic families are `YAML` for decoding, `GRAPH` for wiring, `TYPE` for schemas, `FEATURE` for language coverage, `POLICY` for denied behaviour, `BIND` for implementation faults and `TEST` for assertions. Preserve the user's original field location after expansion. Suppress diagnostics caused solely by an earlier missing input. Sort by source, position and code. A machine-readable report uses the same typed diagnostics as the human renderer.

```text
TYPE_004  examples/rename.yaml  15:15  Project.config.fields.id
Field "customer_number" is unavailable from Customers.
Available fields are customer_id and country.
```

## 12. Command Line and Embedding

The following commands describe the proposed distribution. They will become executable as the listed milestones land. The CLI delegates to the same library APIs used by an embedded client.

```bash
beam-yaml validate examples/rename.yaml
beam-yaml explain examples/rename.yaml --format json
beam-yaml providers
beam-yaml test examples/rename.yaml
beam-yaml test examples/rename.yaml --suite examples/rename-tests.yaml
beam-yaml run examples/rename.yaml --runner direct
beam-yaml version
```

- `validate` parses and plans. `explain` shows the resolved graph, ports, schemas, providers, boundedness, windows and outstanding runtime requirements. Neither constructs jobs, opens connectors or samples data.
- `test` runs the selected cases. Zero selected cases is an explicit failure for a requested suite. `run` ignores tests, submits once and reports the runner's observable state. A submitted job is distinct from a completed job. A finite local run waits for terminal state and fails on cancellation or failure.
- Print requested output to standard output. Send operational logs to standard error. Proposed process codes are 0 for success, 2 for usage, 3 for definition errors, 4 for unsupported or denied capabilities, 5 for assertion failures, 6 for runner or I/O failures and 7 for internal defects. On interruption, request cancellation where supported and report whether it was confirmed.
- The CLI never installs runners. The Java application controls runner dependencies and job ownership. The [Direct Runner](https://beam.apache.org/documentation/runners/direct/) is for correctness checks with data that fits in memory. Never derive production capacity from its throughput.

## 13. Conformance, Testing and Release Evidence

### Reference Material

There are three distinct sources of evidence. [Beam YAML testing](https://beam.apache.org/documentation/sdks/yaml-testing/) defines an author-facing test format. The [reference package](https://github.com/apache/beam/tree/master/sdks/python/apache_beam/yaml) also contains implementation-specific unit tests and YAML integration fixtures under `tests` and `extended_tests`. The [Java SDK](https://beam.apache.org/releases/javadoc/current/org/apache/beam/sdk/testing/TestStream.html) provides a deterministic way to exercise event-time behaviour. Treat these as inputs to our own compatibility suite. There is no assumption that Apache publishes a complete, independent certification kit.

Pin all imported material to an immutable commit. For each fixture, record the source path, licence, original digest, upstream release, local changes, expected status, evidence for that expectation and the feature it covers. Keep unmodified fixtures distinct from independently authored equivalents. Review redistributed files under the [Apache License](https://www.apache.org/licenses/LICENSE-2.0) and preserve applicable notices. Check [ASF naming guidance](https://www.apache.org/foundation/marks/faq/) before publishing a public project name. Never suggest ASF certification.

### No Python in the Test Path

Build the suite entirely in Java. Check in small, reviewed input and expected-output fixtures as data. Use upstream assertions, published examples and independently calculated expected results. A separately supplied reference transcript may strengthen evidence if its provenance is verified. The repository must never execute upstream Python, retrieve live expected results during a build, or regenerate its own passing expectations from the implementation being tested.

Where an upstream test exists only in Python, restate its behaviour in Java or as a declarative fixture, retaining provenance. Treat a translated case as a translated case. If an expected result is unknown, mark it unverified. Require review of any changed expectation, even on a Beam upgrade.

### Test Kit Semantics

| Directive | Boundary |
|---|---|
| `mock_outputs` | Replace the specified output. The mocked producer does not execute for that branch. |
| `mock_inputs` | Supply the input to the named transform and execute that transform. |
| `expected_inputs` | Assert what reaches the named consumer. Do not execute that consumer for the assertion. |
| `expected_outputs` | Execute the named transform and assert its selected output. |

Create a test-specific graph by tracing backwards from assertions to replacement boundaries. Remove unreachable branches before binding connectors. Plan the retained graph, validate replacement schemas and fail on overlapping or inconsistent directives. Never execute a hidden side effect on an unasserted branch. For multiple outputs, identify the port explicitly. Handle shared branches once. An external test file can supplement embedded tests. Reject duplicate test names. A test requesting an external source needs explicit permission from both the suite and the host. The initial hermetic suite permits only `Create` and in-memory mocks.

Attach [`PAssert`](https://beam.apache.org/releases/javadoc/current/org/apache/beam/sdk/testing/PAssert.html) assertions before launching the graph. Because `PAssert.that(...).containsInAnyOrder(...)` validates element multisets rather than schemas, `testkit` must separately assert schema field names, order, types and nullability against `PCollection.getSchema()`. Require explicit ordering only where guaranteed. Use typed comparisons for decimal precision, UTC timestamps and nested values. Compare window and pane properties separately where the assertion requires them. Include a deliberate failure for every assertion mechanism so that an empty comparison or a pruned test cannot appear successful.

### Verification Matrix

| Suite | Evidence Required |
|---|---|
| Parser | UTF-8, quoted strings, numeric bounds, duplicate keys, tag rejection, aliases, malformed documents, source positions and resource budgets. |
| Planner | Forward references, unknown and ambiguous references, cycle paths, output tags, flatten versus named input, nested scopes, field inference, unsupported variants and disconnected errors. |
| Provider reuse | Compare each YAML variant with a hand-built Beam control. Verify provider role, ID, version, configuration schema, port names, declared and actual output schemas, key coders, serialisation, collisions and missing dependencies. |
| Semantic regression | Row multiset equality, duplicate identifiers, nulls, rejected rows, aggregation, join cardinality, branching, errors, window assignment and event-time advancement. |
| Property tests | Generate seeded acyclic graphs, then introduce a cycle or invalid port. Reorder independent definitions, change comments and expand shorthand. Verify deterministic semantics and shared-branch reuse. |
| Performance | Generate 100, 1,000 and 10,000-node graphs in chain, wide fan-out and repeated diamond shapes. Measure parse time, planning time, expansion size and heap independently. Run with explicit test budgets. Fail on repeated expansion of shared subgraphs or stack overflow. |
| JVM-only proof | Verify the dependency graph, forbidden classes, isolated CLI and external consumer. Run the packaged distribution from a minimal, offline JDK environment with no Python interpreter, Python libraries, Docker socket or reachable expansion service. Include a test that calls the compiled output directly through the JVM, without a shell launcher. Include a negative fixture requiring Python and check that no process or connection is attempted. |
| Actual runner | Run bounded and unbounded fixtures through the selected Java Flink runner in a separate integration job. Test restart after a checkpoint, worker loss, duplicate replay, idle input, out-of-order events, sink throttling, partition scaling and cancellation. Preserve failure logs and bound every wait. |

### Compatibility Ledger

Keep `compatibility/<beam-version>/` under version control. Include the source lock, inventory, fixture manifests and a machine-readable coverage report generated by Java. One row identifies a feature variant, reference case, expected behaviour, provider, runner, test ID, status and rationale. For example, `MapToFields/rename` and `MapToFields/python-expression` have different statuses.

Use **verified**, **known divergence**, **unsupported by design**, **unverified**, **blocked by environment** and **failed**. Publish totals by category against the entire inventoried scope. A successful test of explicit rejection demonstrates the guard and earns no compatibility credit for the rejected feature. Exclude nothing silently. Fail CI on a regression in a verified case, a new unexplained divergence, a stale reference or an empty required suite. A skipped live test cannot certify a runner.

For upgrades, resolve the new upstream tag, diff the transform inventory and reference semantics, rerun existing cases and classify new ones before changing the default profile. Keep results for the previous release available. Distinguish the library's semantic version, the supported YAML reference version and the tested runner versions.

## 14. Delivery Plan for the New Repository

All work below is pending. The recommended sequence is serial. Each pull request should deliver runnable evidence. The module table describes the final dependencies. Introduce each optional dependency with the PR that first uses it. In particular, the CLI uses standard bindings in PR 03 and adds file bindings in PR 06. The owner creates the GitHub repository. The implementing agent can make the other proposed engineering decisions within this design and record any deviations. Do not publish binaries or represent the project as an Apache project without an explicit release decision.

| PR | Owner's Review Point | Modules and Work | Exit Evidence |
|---|---|---|---|
| 01 | Can the project stand alone? | Root, Maven Wrapper, BOM, licensing and notices, version lock, package and collision checks, CI and hand-built Java control pipeline. | Clean JDK-only build, dependency report and passing positive and failing negative control. |
| 02 | Can a user load a real definition? | `model`, `parser` and minimal `planner`. Bootstrap/pin `pipeline.schema.yaml`, add supplemental transform schemas, implement the Java schema adapter and `openapi-generator-maven-plugin` record templates, generate the model, parse and emit the section 3 fixture, resolve basic ports and infer projected fields. | Reproducible generation, dialect-diff and member-coverage tests, semantic round trip, parser-only client with no Beam dependency and precise validation errors. |
| 03 | Does YAML actually execute? | `compiler`, `java`, minimal `testkit`, `cli` and external consumer. Bind to Beam `Create` and `Select`. | Section 3 matches the hand-built SDK result from a clean external project and packaged CLI, including a deliberate test failure. This is the first end-to-end checkpoint. |
| 04 | Can the results be trusted? | `conformance`, source lock, fixture provenance, test fragment semantics, dependency rules and offline proof. | Coverage ledger and determination of each first-slice feature's actual compatibility. |
| 05 | Can it express real graphs? | Scope resolution, chains, composites, named outputs, flattening, fan-out, explanation and versioned adapter to existing Java providers. | Graph mutations, one actual Beam provider path, registry collisions, schema drift, deterministic output and scale tests. |
| 06 | Can it process a complete file? | `bindings-files`, bounded operators, branching, joins, aggregation, explicit error paths and output reconciliation. | A self-contained file example with accepted and rejected rows, duplicated keys and a known result. |
| 07 | Are streaming answers correct? | Event time, fixed windows, keyed aggregation, deterministic stream fixtures and compatibility checks for late data. | Section 10 scenario passes, including the contrasting watermark order and boundary case. |
| 08 | Can it run on a real distributed engine? | `bindings-kafka`, `flink-it`, version matrix, recovery and throughput fixtures. | Reproducible isolated runner report with correctness, throughput, latency, resource use and restart evidence. |
| 09 | Is the release reproducible? | Package verification, API compatibility report, dependency inventory, usage documentation and signed-off capability matrix. | An independent reviewer can build, run, identify unsupported inputs and reproduce the reports without any platform checkout. |

### Scope and Estimate Discipline

After PR 01, record dependency-resolution and build times. After PR 03, estimate remaining work from measured implementation effort and the inventory of variants, separating core code, fixture authoring and runner verification. Avoid estimating every transform as equivalent. Field renaming, windowed joins and recovery testing have very different costs. Maintain `docs/status.md` with owner, start time, expected finish, actual finish, last passing command, artifact path and blocker for each PR. State the time zone. A missed checkpoint should show the reason and next action.

If time is constrained, finish PRs 01–04 and prepare a preview with the exact supported subset. Do not declare streaming support from a bounded demonstration. Keep the full scope visible through PR 09.

## 15. Build, Packaging and Release Contract

Proposed repository layout follows the module table. Use the full artifact name for each module directory. The root POM acts as `beam-yaml-parent`.

```text
apache-beam-yaml-java/
  pom.xml
  mvnw
  mvnw.cmd
  .mvn/wrapper/
  beam-yaml-bom/
  beam-yaml-model/
    src/main/schema/upstream/
    src/main/schema/supplements/
    src/main/binding/
    src/main/openapi-generator/jaxrs-spec/
  beam-yaml-parser/
  beam-yaml-planner/
  beam-yaml-compiler/
  beam-yaml-java/
  beam-yaml-bindings-files/
  beam-yaml-bindings-kafka/
  beam-yaml-testkit/
  beam-yaml-cli/
  beam-yaml-conformance/
  beam-yaml-flink-it/
  compatibility/
  examples/consumer/
  docs/
  .github/workflows/
```

The following checks are the contract the implementing agent should provide. They are proposed commands for the future repository, not checks already run.

```bash
./mvnw -B -ntp clean verify
./mvnw -B -ntp -pl :beam-yaml-conformance -am verify
./mvnw -B -ntp -Pconsumer-it clean install
./mvnw -B -ntp -Pflink-it verify
```

1. **Default verification** runs parser, planner, compiler, provider, test-kit, CLI and selected conformance fixtures on the Direct Runner. Keep normal builds free of live network dependencies after Maven resolution. Enforce reproducible timestamps, plugin versions, bytecode target, no cycles and no forbidden transitive dependencies.
2. **Consumer verification** installs to a job-specific local repository and runs an isolated consumer with public dependencies. Repeat offline after preparing the Maven cache. Verify that the BOM selects the documented artifacts and that choosing a runner is left to the application. Check the parser-only classpath separately. Test Maven dependency coordinates for this check, since the new Java classes deliberately share the upstream package prefix. Compile examples with the intended Java package names, and fail if artifacts use the upstream publication group or introduce split packages.
3. **Distribution verification** inspects dependency trees and packaged classes, including shaded content. Ban `beam-sdks-java-extensions-yaml`, references to `org.apache.beam.sdk.extensions.yaml.YamlTransform`, interpreter bridges and runtime expansion clients in our execution path. Some Beam artifacts may contain unrelated cross-language support. Inventory that code separately, enforce reachability checks on our bindings and run the isolated proof. Do not excuse an actual dependency on expansion.
4. **Runner verification** uses separately provisioned or **Testcontainers-managed**, disposable Java services (no Mockito mocks of brokers, runners, or IOs). Pass addresses and resource restrictions through the test environment or container lifecycle. The `flink-it` profile must fail clearly if Docker or its declared prerequisites are missing. Set job deadlines, collect diagnostics, cancel only test-owned jobs and release only test-owned resources. Record broker, runtime, JVM, checkpoint storage and configuration versions. Never use a production destination.
5. **Release evidence** includes a source revision, checksums, SBOM, licence and notice review, Javadoc, executable examples, CLI archive, compatibility report, dependency report, actual CI commands and a list of cases still unsupported. Choose a versioning and signing policy before publication. Repository licence is Apache-2.0 (`LICENSE`).

### Independent Open-Source Release

- Include `LICENSE`, applicable `NOTICE` material, `CONTRIBUTING.md`, `SECURITY.md`, a code of conduct, a changelog and a compatibility table. Use accurate ownership statements for original work. Preserve attribution for reused code, schemas and fixtures. Never add an ASF licensing header to original code merely because the package name resembles upstream.
- Document a short path from checkout to the first fixture and the precise boundary between the independent library and the Apache Beam project. Describe how to report a compatibility discrepancy with a minimal, sanitised example. Include a private reporting channel for security issues before public release.
- Review new bindings against the [Beam transform style](https://beam.apache.org/contribute/ptransform-style-guide/) and [Beam testing guidance](https://beam.apache.org/contribute/testing/). Ask for a reproducing YAML fixture, equivalent SDK pipeline, dependency changes, and supported-version evidence in the pull request template.
- Keep release automation independent of the upstream repository. Before proposing upstream adoption, follow the [Apache Beam contribution process](https://beam.apache.org/contribute/), share the conformance results and discuss whether the frontend should reside under the existing Java YAML extension or in its own module. The build remains usable on its own regardless of that discussion.

### Documentation Required in the New Repository

| Document | Reader's Question |
|---|---|
| `README.md` | What can I run in five minutes, which versions work, and what will be rejected? |
| `docs/design.md` | How does the Java implementation work and where do its responsibilities end? |
| `docs/compatibility.md` | Which Beam YAML features, provider configurations and runner combinations are verified? |
| `docs/binding-guide.md` | How do I bind an existing Beam provider or SDK transform, check a capability gap and test a new mapping? |
| `docs/testing.md` | How do I reproduce an expected result, add a regression case or refresh the reference inventory? |
| `docs/security.md` | What operations can a definition request, what is denied, and what must the host enforce? |
| `docs/status.md` | Which PR is active, what has passed, what remains and when is the next checkpoint? |

## 16. Final Acceptance and Handover

An independent reviewer should receive a clean checkout, a JDK and the documented Maven bootstrap. They should be able to run the section 3 example, change one field, see a precise error, test a fragment, process a finite file and inspect a streaming plan. They must be able to run the deterministic watermark tests without a broker. With the separately documented runner environment they should also reproduce a continuous job, restore it after interruption and verify results at the destination.

The release is ready when the public support matrix agrees with the tests, every supported path works without Python, the ordinary consumer application can select its runner and no code depends on the original platform. If a required capability is still unverified, state the limitation and keep its milestone open.

**The boundary with FDS is one-way.** If FDS later chooses this library, its own adapter can build a typed document or pass compatible Beam YAML to the public facade. It can register approved application bindings under its own control. No FDS change, business-specific transform or adoption commitment belongs in this repository.
