package org.apache.beam.sdk.extensions.yaml.frontend.it.flink;

import org.apache.beam.runners.flink.FlinkPipelineOptions;
import org.apache.beam.runners.flink.FlinkRunner;
import org.apache.beam.sdk.extensions.yaml.frontend.sql.SqlConformanceCases;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;

/** The SQL conformance cases on Beam's Flink 2.2 runner (embedded MiniCluster, batch). */
class FlinkSqlConformanceIT extends SqlConformanceCases {

  @Override
  protected PipelineOptions newOptions() {
    FlinkPipelineOptions options = PipelineOptionsFactory.as(FlinkPipelineOptions.class);
    options.setRunner(FlinkRunner.class);
    options.setFlinkMaster("[local]");
    options.setParallelism(2);
    return options;
  }

  @Override
  protected String runnerName() {
    return "flink";
  }
}
