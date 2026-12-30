package org.apache.beam.sdk.extensions.yaml.frontend.sql;

import org.apache.beam.runners.direct.DirectRunner;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;

/** The SQL conformance cases on Beam's direct runner. */
class DirectRunnerSqlConformanceTest extends SqlConformanceCases {

  @Override
  protected PipelineOptions newOptions() {
    PipelineOptions options = PipelineOptionsFactory.create();
    options.setRunner(DirectRunner.class);
    return options;
  }

  @Override
  protected String runnerName() {
    return "direct";
  }
}
