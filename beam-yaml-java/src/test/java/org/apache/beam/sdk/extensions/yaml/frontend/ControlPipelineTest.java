package org.apache.beam.sdk.extensions.yaml.frontend;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.schemas.transforms.Select;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.Row;
import org.junit.jupiter.api.Test;

/**
 * Hand-built Apache Beam Java SDK control pipeline reproducing section 3 of the design document.
 *
 * <p>Separates Beam SDK setup and {@code Select.Fields} semantics from YAML compiler behavior.
 */
class ControlPipelineTest {

  private static final Schema INPUT_SCHEMA =
      Schema.builder()
          .addStringField("customer_id")
          .addStringField("country")
          .build();

  private static final Schema EXPECTED_OUTPUT_SCHEMA =
      Schema.builder()
          .addStringField("id")
          .addStringField("jurisdiction")
          .build();

  @Test
  void projectsAndRenamesPreservingStringsFieldOrderAndDuplicates() {
    Pipeline pipeline = Pipeline.create();
    PCollection<Row> customers =
        pipeline.apply(
            "Customers",
            Create.of(
                    Row.withSchema(INPUT_SCHEMA).addValues("001", "GB").build(),
                    Row.withSchema(INPUT_SCHEMA).addValues("002", "CA").build(),
                    Row.withSchema(INPUT_SCHEMA).addValues("002", "CA").build())
                .withRowSchema(INPUT_SCHEMA));

    PCollection<Row> projected =
        customers.apply(
            "Project",
            Select.<Row>create()
                .withFieldNameAs("customer_id", "id")
                .withFieldNameAs("country", "jurisdiction"));

    assertEquals(PCollection.IsBounded.BOUNDED, projected.isBounded());
    assertEquals(EXPECTED_OUTPUT_SCHEMA, projected.getSchema());
    assertEquals(List.of("id", "jurisdiction"), projected.getSchema().getFieldNames());

    PAssert.that(projected)
        .containsInAnyOrder(
            Row.withSchema(EXPECTED_OUTPUT_SCHEMA).addValues("001", "GB").build(),
            Row.withSchema(EXPECTED_OUTPUT_SCHEMA).addValues("002", "CA").build(),
            Row.withSchema(EXPECTED_OUTPUT_SCHEMA).addValues("002", "CA").build());

    PipelineResult.State state = pipeline.run().waitUntilFinish();
    assertEquals(PipelineResult.State.DONE, state);
  }

  @Test
  void negativeControlFailsWhenDuplicateMultiplicityDiffers() {
    Pipeline pipeline = Pipeline.create();
    PCollection<Row> customers =
        pipeline.apply(
            "Customers",
            Create.of(
                    Row.withSchema(INPUT_SCHEMA).addValues("001", "GB").build(),
                    Row.withSchema(INPUT_SCHEMA).addValues("002", "CA").build(),
                    Row.withSchema(INPUT_SCHEMA).addValues("002", "CA").build())
                .withRowSchema(INPUT_SCHEMA));

    PCollection<Row> projected =
        customers.apply(
            "Project",
            Select.<Row>create()
                .withFieldNameAs("customer_id", "id")
                .withFieldNameAs("country", "jurisdiction"));

    // Deliberately drop one expected copy of customer "002" to prove PAssert checks multiplicity.
    PAssert.that(projected)
        .containsInAnyOrder(
            Row.withSchema(EXPECTED_OUTPUT_SCHEMA).addValues("001", "GB").build(),
            Row.withSchema(EXPECTED_OUTPUT_SCHEMA).addValues("002", "CA").build());

    Pipeline.PipelineExecutionException error =
        assertThrows(
            Pipeline.PipelineExecutionException.class, () -> pipeline.run().waitUntilFinish());
    assertTrue(
        error.getCause() instanceof AssertionError,
        "Expected AssertionError cause, got: " + error.getCause());
    assertTrue(
        error.getCause().getMessage() != null && error.getCause().getMessage().contains("002"),
        "Expected failure message to mention missing duplicate customer 002");
  }

  @Test
  void verifiesSelectBehaviorOnDuplicateSourceFieldProjection() {
    // Probes whether Select.Fields allows aliasing the same source field twice.
    Pipeline pipeline = Pipeline.create();
    PCollection<Row> customers =
        pipeline.apply(
            "Customers",
            Create.of(Row.withSchema(INPUT_SCHEMA).addValues("001", "GB").build())
                .withRowSchema(INPUT_SCHEMA));

    try {
      PCollection<Row> projected =
          customers.apply(
              "ProjectDuplicateSource",
              Select.<Row>create()
                  .withFieldNameAs("customer_id", "id")
                  .withFieldNameAs("customer_id", "raw_id"));
      assertEquals(List.of("id", "raw_id"), projected.getSchema().getFieldNames());
      PAssert.that(projected)
          .containsInAnyOrder(
              Row.withSchema(
                      Schema.builder().addStringField("id").addStringField("raw_id").build())
                  .addValues("001", "001")
                  .build());
      assertEquals(PipelineResult.State.DONE, pipeline.run().waitUntilFinish());
    } catch (RuntimeException ex) {
      throw ex;
    }
  }
}
