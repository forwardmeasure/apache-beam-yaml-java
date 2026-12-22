package org.apache.beam.sdk.extensions.yaml.frontend.testing;

import java.util.List;
import org.apache.beam.sdk.extensions.yaml.frontend.model.meta.Diagnostic;

/** Result of executing a declarative YAML test suite via {@link YamlTestKit}. */
public record TestSuiteReport(List<TestCaseResult> results) {
  public TestSuiteReport {
    results = List.copyOf(results);
  }

  public boolean allPassed() {
    return !results.isEmpty() && results.stream().allMatch(TestCaseResult::passed);
  }

  public long passedCount() {
    return results.stream().filter(TestCaseResult::passed).count();
  }

  public long failedCount() {
    return results.stream().filter(r -> !r.passed()).count();
  }

  public record TestCaseResult(String name, boolean passed, List<Diagnostic> diagnostics) {
    public TestCaseResult {
      diagnostics = List.copyOf(diagnostics);
    }
  }
}
