package org.apache.beam.sdk.extensions.yaml.frontend.cli;

import java.io.PrintStream;
import java.nio.file.Path;
import java.util.List;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.extensions.yaml.frontend.BeamYaml;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.CompiledPipeline;
import org.apache.beam.sdk.extensions.yaml.frontend.io.files.FileBindings;
import org.apache.beam.sdk.extensions.yaml.frontend.model.TestCase;
import org.apache.beam.sdk.extensions.yaml.frontend.model.meta.Diagnostic;
import org.apache.beam.sdk.extensions.yaml.frontend.model.meta.Outcome;
import org.apache.beam.sdk.extensions.yaml.frontend.parser.ParsedDocument;
import org.apache.beam.sdk.extensions.yaml.frontend.parser.Source;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.BeamRunner;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.BindingDescriptor;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.ExecutionPlan;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.PlanExplainer;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.RunnerCapabilities;
import org.apache.beam.sdk.extensions.yaml.frontend.testing.TestSuiteReport;
import org.apache.beam.sdk.extensions.yaml.frontend.testing.YamlTestKit;
import org.apache.beam.sdk.options.PipelineOptionsFactory;

/**
 * Command-line interface for {@code apache-beam-yaml-java}.
 *
 * <p>Exit codes: {@code 0} success, {@code 2} usage, {@code 3} definition errors, {@code 4}
 * unsupported/denied capabilities, {@code 5} test assertion failures, {@code 6} runner/I/O errors,
 * {@code 7} internal defects.
 */
public final class BeamYamlCli {

  public static final int EXIT_OK = 0;
  public static final int EXIT_USAGE = 2;
  public static final int EXIT_DEFINITION = 3;
  public static final int EXIT_UNSUPPORTED = 4;
  public static final int EXIT_ASSERTION = 5;
  public static final int EXIT_RUNTIME = 6;
  public static final int EXIT_INTERNAL = 7;

  private BeamYamlCli() {}

  public static void main(String[] args) {
    System.exit(run(args, System.out, System.err));
  }

  public static int run(String[] args, PrintStream out, PrintStream err) {
    if (args.length == 0) {
      printUsage(err);
      return EXIT_USAGE;
    }

    BeamYaml.Builder builder = BeamYaml.builder().withStandardBindings();
    FileBindings.all().values().forEach(builder::register);
    BeamYaml yaml = builder.build();

    String cmd = args[0];
    try {
      return switch (cmd) {
        case "version" -> {
          out.println(
              "apache-beam-yaml-java 0.1.0-SNAPSHOT (profile="
                  + yaml.catalogue().profile()
                  + ", beam=2.78.0, pure-java)");
          yield EXIT_OK;
        }
        case "providers" -> {
          for (BindingDescriptor d : yaml.catalogue().descriptors().values()) {
            out.println(
                d.yamlType()
                    + "\t"
                    + d.bindingId()
                    + "@"
                    + d.version()
                    + "\t("
                    + d.implementationKind()
                    + ")");
          }
          yield EXIT_OK;
        }
        case "validate" -> {
          if (args.length < 2) {
            err.println(
                "Usage: beam-yaml validate <file.yaml> [--runner"
                    + " direct|flink|spark|dataflow|hazelcast-jet|prism]");
            yield EXIT_USAGE;
          }
          BeamRunner runner = parseOptionalRunner(args, 2, err);
          if (args.length >= 3 && runner == null) {
            yield EXIT_USAGE;
          }
          yield validate(yaml, Path.of(args[1]), runner, out, err);
        }
        case "explain" -> {
          if (args.length < 2) {
            err.println("Usage: beam-yaml explain <file.yaml> [--format json|text]");
            yield EXIT_USAGE;
          }
          boolean json =
              args.length >= 4 && "--format".equals(args[2]) && "json".equalsIgnoreCase(args[3]);
          yield explain(yaml, Path.of(args[1]), json, out, err);
        }
        case "test" -> {
          if (args.length < 2) {
            err.println("Usage: beam-yaml test <file.yaml>");
            yield EXIT_USAGE;
          }
          yield test(yaml, Path.of(args[1]), out, err);
        }
        case "run" -> {
          if (args.length < 2) {
            err.println("Usage: beam-yaml run <file.yaml> [--runner direct]");
            yield EXIT_USAGE;
          }
          BeamRunner runner = parseOptionalRunner(args, 2, err);
          if (args.length >= 3 && runner == null) {
            yield EXIT_USAGE;
          }
          if (runner != null && runner != BeamRunner.DIRECT) {
            err.println(
                "CLI 'run' executes locally on DirectRunner only; use 'validate --runner "
                    + runner.runnerSimpleName()
                    + "' to check compatibility or submit programmatically with "
                    + runner.runnerClassName());
            yield EXIT_UNSUPPORTED;
          }
          yield execute(
              yaml, Path.of(args[1]), runner == null ? BeamRunner.DIRECT : runner, out, err);
        }
        default -> {
          err.println("Unknown command: " + cmd);
          printUsage(err);
          yield EXIT_USAGE;
        }
      };
    } catch (RuntimeException ex) {
      err.println("Internal error: " + ex.getMessage());
      return EXIT_INTERNAL;
    }
  }

  private static BeamRunner parseOptionalRunner(String[] args, int flagIndex, PrintStream err) {
    if (args.length <= flagIndex) {
      return null;
    }
    if (!"--runner".equals(args[flagIndex]) || args.length <= flagIndex + 1) {
      err.println("Invalid arguments; expected --runner <name>");
      return null;
    }
    return BeamRunner.parse(args[flagIndex + 1])
        .orElseGet(
            () -> {
              err.println("Unknown or unsupported runner: " + args[flagIndex + 1]);
              return null;
            });
  }

  private static int validate(
      BeamYaml yaml, Path file, BeamRunner runner, PrintStream out, PrintStream err) {
    Outcome<ParsedDocument> parsed = yaml.parse(Source.path(file));
    if (parsed.isFailure()) {
      return printFailure(parsed.diagnostics(), err);
    }
    Outcome<ExecutionPlan> planned = yaml.plan(parsed.value().orElseThrow());
    if (planned.isFailure()) {
      return printFailure(planned.diagnostics(), err);
    }
    ExecutionPlan plan = planned.value().orElseThrow();
    if (runner != null) {
      Outcome<ExecutionPlan> compat = RunnerCapabilities.requireCompatible(runner, plan);
      if (compat.isFailure()) {
        return printFailure(compat.diagnostics(), err);
      }
      out.println(
          "VALID " + file + " digest=" + plan.digest() + " runner=" + runner.runnerSimpleName());
      return EXIT_OK;
    }
    out.println("VALID " + file + " digest=" + plan.digest());
    return EXIT_OK;
  }

  private static int explain(
      BeamYaml yaml, Path file, boolean json, PrintStream out, PrintStream err) {
    Outcome<ParsedDocument> parsed = yaml.parse(Source.path(file));
    if (parsed.isFailure()) {
      return printFailure(parsed.diagnostics(), err);
    }
    Outcome<ExecutionPlan> planned = yaml.plan(parsed.value().orElseThrow());
    if (planned.isFailure()) {
      return printFailure(planned.diagnostics(), err);
    }
    ExecutionPlan plan = planned.value().orElseThrow();
    out.println(json ? PlanExplainer.toJson(plan) : PlanExplainer.toText(plan));
    return EXIT_OK;
  }

  private static int test(BeamYaml yaml, Path file, PrintStream out, PrintStream err) {
    Outcome<ParsedDocument> parsed = yaml.parse(Source.path(file));
    if (parsed.isFailure()) {
      return printFailure(parsed.diagnostics(), err);
    }
    ParsedDocument doc = parsed.value().orElseThrow();
    List<TestCase> suite = doc.document().tests();
    if (suite.isEmpty()) {
      err.println("TEST_001  No tests found in " + file);
      return EXIT_ASSERTION;
    }
    TestSuiteReport report = new YamlTestKit(yaml).run(doc, suite, PipelineOptionsFactory.create());
    for (TestSuiteReport.TestCaseResult r : report.results()) {
      if (r.passed()) {
        out.println("PASS  " + r.name());
      } else {
        out.println("FAIL  " + r.name());
        r.diagnostics().forEach(d -> err.println(d.format()));
      }
    }
    out.println(
        "Summary: " + report.passedCount() + " passed, " + report.failedCount() + " failed");
    return report.allPassed() ? EXIT_OK : EXIT_ASSERTION;
  }

  private static int execute(
      BeamYaml yaml, Path file, BeamRunner runner, PrintStream out, PrintStream err) {
    Outcome<ParsedDocument> parsed = yaml.parse(Source.path(file));
    if (parsed.isFailure()) {
      return printFailure(parsed.diagnostics(), err);
    }
    Outcome<ExecutionPlan> planned = yaml.plan(parsed.value().orElseThrow());
    if (planned.isFailure()) {
      return printFailure(planned.diagnostics(), err);
    }
    ExecutionPlan plan = planned.value().orElseThrow();
    Outcome<ExecutionPlan> compat = RunnerCapabilities.requireCompatible(runner, plan);
    if (compat.isFailure()) {
      return printFailure(compat.diagnostics(), err);
    }
    Outcome<CompiledPipeline> compiled = yaml.compile(plan, PipelineOptionsFactory.create());
    if (compiled.isFailure()) {
      return printFailure(compiled.diagnostics(), err);
    }
    try {
      PipelineResult.State state =
          compiled.value().orElseThrow().pipeline().run().waitUntilFinish();
      out.println("STATE " + state);
      return state == PipelineResult.State.DONE ? EXIT_OK : EXIT_RUNTIME;
    } catch (RuntimeException ex) {
      err.println("Runner error: " + ex.getMessage());
      return EXIT_RUNTIME;
    }
  }

  private static int printFailure(List<Diagnostic> diagnostics, PrintStream err) {
    boolean unsupportedOrDenied = false;
    for (Diagnostic d : diagnostics) {
      err.println(d.format());
      if ("FEATURE".equals(d.family())
          || "POLICY".equals(d.family())
          || "RUNNER".equals(d.family())) {
        unsupportedOrDenied = true;
      }
    }
    return unsupportedOrDenied ? EXIT_UNSUPPORTED : EXIT_DEFINITION;
  }

  private static void printUsage(PrintStream err) {
    err.println("Usage: beam-yaml <validate|explain|providers|test|run|version> [args]");
  }
}
