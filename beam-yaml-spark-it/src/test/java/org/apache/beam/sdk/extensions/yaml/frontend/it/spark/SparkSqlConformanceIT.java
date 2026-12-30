package org.apache.beam.sdk.extensions.yaml.frontend.it.spark;

import org.apache.beam.runners.spark.SparkPipelineOptions;
import org.apache.beam.runners.spark.SparkRunner;
import org.apache.beam.sdk.extensions.yaml.frontend.sql.SqlConformanceCases;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.PipelineOptionsFactory;

/**
 * The SQL conformance cases on Beam's classic Spark 4.2 runner ({@code local[2]}), the runner FDP's
 * Spark runtime uses.
 */
class SparkSqlConformanceIT extends SqlConformanceCases {

  @Override
  protected PipelineOptions newOptions() {
    SparkPipelineOptions options = PipelineOptionsFactory.as(SparkPipelineOptions.class);
    options.setRunner(SparkRunner.class);
    options.setSparkMaster("local[2]");
    return options;
  }

  @Override
  protected String runnerName() {
    return "spark";
  }
}
