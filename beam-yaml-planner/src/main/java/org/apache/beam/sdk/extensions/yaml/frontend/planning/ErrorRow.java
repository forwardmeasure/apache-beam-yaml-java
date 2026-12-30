package org.apache.beam.sdk.extensions.yaml.frontend.planning;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.Objects;

/**
 * A row of a transform's error output, the same for every error output in a plan: the row the
 * transform failed on, as lossless JSON, and what failed. Its contract is {@link
 * RecordContracts#of}{@code (ErrorRow.class)}.
 */
public record ErrorRow(
    @JsonProperty(value = "failed_record", required = true) String failedRecord,
    @JsonProperty(value = "error_message", required = true) String errorMessage)
    implements java.io.Serializable {

  public ErrorRow {
    Objects.requireNonNull(failedRecord, "failed_record");
    Objects.requireNonNull(errorMessage, "error_message");
  }

  /** The error output's row contract. */
  public static RowContract contract() {
    return RecordContracts.of(ErrorRow.class);
  }
}
