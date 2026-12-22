# Pure-Java Binding Guide

Every binding translates a YAML transform variant to an existing Apache Beam Java SDK transform or `SchemaTransformProvider` without introducing a second runtime.

## Adding a New Binding

1. Add the supplemental JSON Schema under `beam-yaml-model/src/main/schema/supplements/<beam-version>/beam-yaml-supplements.yaml`.
2. Add planner schema/boundedness/window inference rules in `PipelinePlanner`.
3. Implement `NodeBinding` in `beam-yaml-compiler` (core) or an optional binding module (`beam-yaml-bindings-*`).
4. For Beam `@Internal` `SchemaTransformProvider` implementations, wrap them with `org.apache.beam.sdk.extensions.yaml.frontend.compiler.internal.SchemaTransformAdapter`. Never expose `SchemaTransformProvider` or `SchemaTransform` from a public method.
5. Register the binding explicitly via `BeamYaml.builder().register(...)` — never use classpath scanning or dynamic class loading.
6. Add a real execution test (Direct Runner, `TestStream` for event time, or Testcontainers for external brokers/runners; **no Mockito**).
7. Record the verified status in `compatibility/<beam-version>/ledger.json`.
