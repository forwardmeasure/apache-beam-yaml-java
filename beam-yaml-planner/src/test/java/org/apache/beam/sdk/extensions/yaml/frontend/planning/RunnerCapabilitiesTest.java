package org.apache.beam.sdk.extensions.yaml.frontend.planning;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import java.util.List;
import java.util.Map;
import org.apache.beam.sdk.extensions.yaml.frontend.model.OutputRef;
import org.apache.beam.sdk.extensions.yaml.frontend.model.meta.Diagnostic;
import org.apache.beam.sdk.extensions.yaml.frontend.model.meta.Origin;
import org.apache.beam.sdk.extensions.yaml.frontend.model.meta.Outcome;
import org.apache.beam.sdk.extensions.yaml.frontend.model.meta.SourceId;
import org.junit.jupiter.api.Test;

class RunnerCapabilitiesTest {

  @Test
  void enumeratesBeam278RunnersWithAccurateVerificationStatus() {
    assertEquals(6, BeamRunner.values().length);
    assertEquals(BeamRunner.VerificationStatus.VERIFIED_IT, BeamRunner.DIRECT.verificationStatus());
    assertEquals(BeamRunner.VerificationStatus.VERIFIED_IT, BeamRunner.FLINK.verificationStatus());
    assertEquals(BeamRunner.VerificationStatus.VERIFIED_IT, BeamRunner.SPARK.verificationStatus());
    assertEquals(
        BeamRunner.VerificationStatus.MODEL_CHECKED_ONLY, BeamRunner.DATAFLOW.verificationStatus());
    assertEquals(
        BeamRunner.VerificationStatus.MODEL_CHECKED_ONLY,
        BeamRunner.HAZELCAST_JET.verificationStatus());
    assertEquals(
        BeamRunner.VerificationStatus.MODEL_CHECKED_ONLY, BeamRunner.PRISM.verificationStatus());

    assertTrue(BeamRunner.DIRECT.supportsUnbounded());
    assertTrue(BeamRunner.FLINK.supportsUnbounded());
    assertFalse(BeamRunner.SPARK.supportsUnbounded());
    assertTrue(BeamRunner.SPARK.supportsBounded());
  }

  @Test
  void parsesRunnerAliasesAndRejectsRetiredOrUnknownRunners() {
    assertEquals(BeamRunner.DIRECT, BeamRunner.require("direct"));
    assertEquals(BeamRunner.FLINK, BeamRunner.require("FlinkRunner"));
    assertEquals(BeamRunner.SPARK, BeamRunner.require("org.apache.beam.runners.spark.SparkRunner"));
    assertEquals(BeamRunner.DATAFLOW, BeamRunner.require("dataflow"));
    assertEquals(BeamRunner.HAZELCAST_JET, BeamRunner.require("hazelcast-jet"));
    assertEquals(BeamRunner.HAZELCAST_JET, BeamRunner.require("JetRunner"));
    assertEquals(BeamRunner.PRISM, BeamRunner.require("prism"));

    assertTrue(BeamRunner.parse("samza").isEmpty());
    assertTrue(BeamRunner.parse("twister2").isEmpty());
    assertTrue(BeamRunner.parse("nemo").isEmpty());
    assertTrue(BeamRunner.parse("gearpump").isEmpty());
    assertThrows(IllegalArgumentException.class, () -> BeamRunner.require("samza"));
  }

  @Test
  void rejectsUnboundedKafkaOnSparkButAllowsBoundedKafkaAndFlink() {
    ExecutionPlan unboundedPlan = singleNodeKafkaPlan(Boundedness.UNBOUNDED);

    List<Diagnostic> sparkErrors = RunnerCapabilities.validate(BeamRunner.SPARK, unboundedPlan);
    assertEquals(1, sparkErrors.size());
    assertEquals("RUNNER_001", sparkErrors.get(0).code());
    assertEquals("RUNNER", sparkErrors.get(0).family());
    assertTrue(sparkErrors.get(0).message().contains("SparkRunner"));
    assertFalse(RunnerCapabilities.supports(BeamRunner.SPARK, unboundedPlan));
    assertTrue(RunnerCapabilities.requireCompatible(BeamRunner.SPARK, unboundedPlan).isFailure());

    assertTrue(RunnerCapabilities.supports(BeamRunner.FLINK, unboundedPlan));
    assertTrue(RunnerCapabilities.supports(BeamRunner.DIRECT, unboundedPlan));

    ExecutionPlan boundedPlan = singleNodeKafkaPlan(Boundedness.BOUNDED);

    assertTrue(RunnerCapabilities.supports(BeamRunner.SPARK, boundedPlan));
    assertTrue(RunnerCapabilities.supports(BeamRunner.FLINK, boundedPlan));
    assertTrue(RunnerCapabilities.supports(BeamRunner.DATAFLOW, boundedPlan));
    assertTrue(RunnerCapabilities.supports(BeamRunner.HAZELCAST_JET, boundedPlan));
    assertTrue(RunnerCapabilities.supports(BeamRunner.PRISM, boundedPlan));

    Outcome<ExecutionPlan> ok = RunnerCapabilities.requireCompatible(BeamRunner.SPARK, boundedPlan);
    assertTrue(ok.isSuccess());
    assertEquals(boundedPlan, ok.orThrow());
  }

  private static ExecutionPlan singleNodeKafkaPlan(Boundedness boundedness) {
    RowContract schema =
        new RowContract(
            List.of(
                FieldContract.of("key", FieldType.STRING, true),
                FieldContract.of("value", FieldType.STRING, false)));
    CollectionContract contract =
        new CollectionContract(schema, boundedness, WindowContract.GLOBAL);
    PlannedNode node =
        new PlannedNode(
            "Ingest",
            "Ingest",
            "ReadFromKafka",
            "beam-yaml.kafka.read",
            "1.0.0",
            "Ingest",
            "",
            JsonNodeFactory.instance.objectNode(),
            WindowContract.GLOBAL,
            List.of(),
            Map.of("main", contract),
            null,
            false,
            Origin.unknown(new SourceId("runner-cap.yaml"), "pipeline.transforms[0]"));
    return new ExecutionPlan(
        "2.78.0", "sha256:test", List.of(node), Map.of(OutputRef.main("Ingest"), contract));
  }
}
