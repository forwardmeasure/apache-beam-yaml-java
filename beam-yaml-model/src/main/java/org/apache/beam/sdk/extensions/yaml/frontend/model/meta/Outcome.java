package org.apache.beam.sdk.extensions.yaml.frontend.model.meta;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * Immutable result container.
 *
 * <p>Success carries a non-null value and optional warnings. Failure carries one or more error
 * diagnostics and no partial value.
 */
public final class Outcome<T> {
  private final T value;
  private final List<Diagnostic> diagnostics;

  private Outcome(T value, List<Diagnostic> diagnostics) {
    this.value = value;
    this.diagnostics = List.copyOf(diagnostics);
  }

  public static <T> Outcome<T> success(T value) {
    return new Outcome<>(Objects.requireNonNull(value, "value"), List.of());
  }

  public static <T> Outcome<T> success(T value, List<Diagnostic> warnings) {
    Objects.requireNonNull(value, "value");
    if (warnings.stream().anyMatch(Diagnostic::isError)) {
      throw new IllegalArgumentException("Success outcome cannot contain error diagnostics");
    }
    return new Outcome<>(value, sorted(warnings));
  }

  public static <T> Outcome<T> failure(List<Diagnostic> diagnostics) {
    if (diagnostics == null || diagnostics.stream().noneMatch(Diagnostic::isError)) {
      throw new IllegalArgumentException("Failure outcome requires at least one error diagnostic");
    }
    return new Outcome<>(null, sorted(diagnostics));
  }

  public static <T> Outcome<T> failure(Diagnostic error) {
    Objects.requireNonNull(error, "error");
    if (!error.isError()) {
      throw new IllegalArgumentException("Failure outcome requires an ERROR diagnostic");
    }
    return new Outcome<>(null, List.of(error));
  }

  public boolean isSuccess() {
    return value != null;
  }

  public boolean isFailure() {
    return value == null;
  }

  public Optional<T> value() {
    return Optional.ofNullable(value);
  }

  public List<Diagnostic> diagnostics() {
    return diagnostics;
  }

  public List<Diagnostic> errors() {
    return diagnostics.stream().filter(Diagnostic::isError).toList();
  }

  public List<Diagnostic> warnings() {
    return diagnostics.stream().filter(d -> !d.isError()).toList();
  }

  public <U> Outcome<U> map(Function<? super T, ? extends U> mapper) {
    if (isFailure()) {
      return new Outcome<>(null, diagnostics);
    }
    return Outcome.success(mapper.apply(value), diagnostics);
  }

  public T orThrow() {
    if (isSuccess()) {
      return value;
    }
    throw new BeamYamlException(diagnostics);
  }

  private static List<Diagnostic> sorted(List<Diagnostic> input) {
    return input.stream().sorted(Diagnostic.CANONICAL_ORDER).toList();
  }

  /** Runtime exception carrying all safe diagnostics from a failed {@link Outcome}. */
  public static final class BeamYamlException extends RuntimeException {
    private final List<Diagnostic> diagnostics;

    public BeamYamlException(List<Diagnostic> diagnostics) {
      super(
          diagnostics.stream()
              .map(Diagnostic::format)
              .collect(Collectors.joining("\n\n")));
      this.diagnostics = List.copyOf(diagnostics);
    }

    public List<Diagnostic> diagnostics() {
      return diagnostics;
    }
  }
}
