# Security Model & Host Responsibilities

Every YAML definition (including test suites) is treated as **untrusted input**.

## Controls Enforced by This Library

- **Parser (`beam-yaml-parser`):** Strict `InputPolicy` uses YAML 1.2 Core Schema, enforces byte/depth/node budgets, and rejects duplicate keys, anchors, aliases, merge keys (`<<`), custom tags, and multi-document streams before domain objects are constructed.
- **Planner (`beam-yaml-planner`):** Rejects Python and unknown languages (`FEATURE_002`), arbitrary expressions (`FEATURE_004`), and unsupported transform types (`FEATURE_001`) before graph compilation.
- **Expressions (`SimpleExpression`):** Non-Turing-complete AST supporting field refs, literals, boolean logic, comparisons, and integer `+`/`-`/`*` only. Zero scripting engines, zero bytecode generation, zero `Runtime.exec`.
- **Files (`FileBindings`):** Optional `allowedRoot` prefix check blocks URL schemes and `..` path traversal outside the host-approved directory.
- **Dependencies (`pom.xml`):** Maven Enforcer bans `org.apache.beam:beam-sdks-java-extensions-yaml`, `org.mockito:*`, and `com.forwardmeasure.*:*` transitively across the reactor.
- **Secrets:** Never embed credentials in YAML definitions, plan digests, or diagnostics.

## Controls Enforced by the Embedding Application

- Authentication, authorization, credential resolution, approved source/destination allowlists, job admission, cancellation, audit logging, and idempotent sink delivery semantics.
