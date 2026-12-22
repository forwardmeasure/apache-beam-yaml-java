package org.apache.beam.sdk.extensions.yaml.frontend.parser;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Objects;
import org.apache.beam.sdk.extensions.yaml.frontend.model.meta.SourceId;

/** Input source passed to {@link YamlParser}. */
public sealed interface Source
    permits Source.TextSource, Source.BytesSource, Source.PathSource {

  SourceId id();

  static Source text(String content) {
    return text(content, "<string>");
  }

  static Source text(String content, String label) {
    return new TextSource(
        SourceId.of(Objects.requireNonNull(label, "label")),
        Objects.requireNonNull(content, "content"));
  }

  static Source bytes(byte[] content, String label) {
    return new BytesSource(
        SourceId.of(Objects.requireNonNull(label, "label")),
        Objects.requireNonNull(content, "content").clone());
  }

  static Source path(Path path) {
    Objects.requireNonNull(path, "path");
    return new PathSource(SourceId.of(path.toString()), path);
  }

  record TextSource(SourceId id, String content) implements Source {
    public byte[] utf8Bytes() {
      return content.getBytes(StandardCharsets.UTF_8);
    }
  }

  record BytesSource(SourceId id, byte[] content) implements Source {
    public BytesSource {
      content = content.clone();
    }

    @Override
    public byte[] content() {
      return content.clone();
    }
  }

  record PathSource(SourceId id, Path path) implements Source {}
}
