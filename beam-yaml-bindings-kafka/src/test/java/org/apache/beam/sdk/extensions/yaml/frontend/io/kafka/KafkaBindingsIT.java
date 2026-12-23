package org.apache.beam.sdk.extensions.yaml.frontend.io.kafka;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.CompiledPipeline;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.CoreBindings;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.NodeBinding;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.PipelineCompiler;
import org.apache.beam.sdk.extensions.yaml.frontend.model.Document;
import org.apache.beam.sdk.extensions.yaml.frontend.model.OutputRef;
import org.apache.beam.sdk.extensions.yaml.frontend.model.meta.Outcome;
import org.apache.beam.sdk.extensions.yaml.frontend.parser.Source;
import org.apache.beam.sdk.extensions.yaml.frontend.parser.YamlParser;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.BindingCatalogue;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.Boundedness;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.ExecutionPlan;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.PipelinePlanner;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.Row;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

/**
 * Deep integration tests running compiled pure-Java Beam YAML pipelines against a real Apache Kafka
 * container via Testcontainers (zero Mockito).
 *
 * <p>Covers:
 *
 * <ol>
 *   <li>{@code Create -> WriteToKafka} verified by an independent {@link KafkaConsumer}
 *   <li>{@code ReadFromKafka -> Filter -> MapToFields} verified by {@link PAssert} multiset
 *       equality (preserving duplicate keys and string IDs)
 *   <li>Full broker round-trip: {@code ReadFromKafka -> Filter -> MapToFields -> WriteToKafka}
 *       across two distinct topics
 * </ol>
 */
@Testcontainers(disabledWithoutDocker = true)
class KafkaBindingsIT {

  @Container static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka-native:3.8.0");

  @Test
  void writesAndVerifiesRealMessagesInTestcontainersKafka() {
    String topic = "beam-yaml-write-" + UUID.randomUUID();
    String bootstrap = KAFKA.getBootstrapServers();

    String yaml =
        """
        pipeline:
          transforms:
            - type: Create
              name: Events
              config:
                elements:
                  - {key: "001", value: "GB"}
                  - {key: "002", value: "CA"}
                  - {key: "002", value: "CA"}
            - type: WriteToKafka
              name: Sink
              input: Events
              config:
                bootstrap_servers: "%s"
                topic: "%s"
        """
            .formatted(bootstrap, topic);

    CompiledPipeline compiled = compileYaml(yaml);
    assertEquals(PipelineResult.State.DONE, compiled.pipeline().run().waitUntilFinish());

    List<String> received = drainTopic(bootstrap, topic, 3, Duration.ofSeconds(15));
    assertEquals(List.of("001=GB", "002=CA", "002=CA"), received.stream().sorted().toList());
  }

  @Test
  void readsFiltersAndProjectsFromTestcontainersKafkaPreservingDuplicates()
      throws ExecutionException, InterruptedException {
    String topic = "beam-yaml-read-" + UUID.randomUUID();
    String bootstrap = KAFKA.getBootstrapServers();

    seedTopic(
        bootstrap,
        topic,
        List.of(
            Map.entry("001", "GB"),
            Map.entry("002", "CA"),
            Map.entry("002", "CA"),
            Map.entry("003", "US")));

    String yaml =
        """
        pipeline:
          transforms:
            - type: ReadFromKafka
              name: Ingest
              config:
                bootstrap_servers: "%s"
                topic: "%s"
                auto_offset_reset: earliest
                max_num_records: 4
            - type: Filter
              name: OnlyGbCa
              input: Ingest
              config:
                keep: "value == 'GB' || value == 'CA'"
            - type: MapToFields
              name: Project
              input: OnlyGbCa
              config:
                fields:
                  id: key
                  jurisdiction: value
        """
            .formatted(bootstrap, topic);

    CompiledPipeline compiled = compileYaml(yaml);
    PCollection<Row> projected = compiled.rows(OutputRef.main("Project")).orThrow();
    Schema expectedSchema =
        Schema.builder().addStringField("id").addStringField("jurisdiction").build();
    assertEquals(expectedSchema.getFieldNames(), projected.getSchema().getFieldNames());

    PAssert.that(projected)
        .containsInAnyOrder(
            Row.withSchema(expectedSchema).addValues("001", "GB").build(),
            Row.withSchema(expectedSchema).addValues("002", "CA").build(),
            Row.withSchema(expectedSchema).addValues("002", "CA").build());

    assertEquals(PipelineResult.State.DONE, compiled.pipeline().run().waitUntilFinish());
  }

  @Test
  void transformsBetweenTwoRealKafkaTopicsEndToEnd()
      throws ExecutionException, InterruptedException {
    String inTopic = "beam-yaml-rt-in-" + UUID.randomUUID();
    String outTopic = "beam-yaml-rt-out-" + UUID.randomUUID();
    String bootstrap = KAFKA.getBootstrapServers();

    seedTopic(
        bootstrap,
        inTopic,
        List.of(
            Map.entry("010", "GB"),
            Map.entry("020", "FR"),
            Map.entry("030", "CA"),
            Map.entry("030", "CA")));

    String yaml =
        """
        pipeline:
          transforms:
            - type: ReadFromKafka
              name: Source
              config:
                bootstrap_servers: "%s"
                topic: "%s"
                auto_offset_reset: earliest
                max_num_records: 4
            - type: Filter
              name: KeepCommonwealth
              input: Source
              config:
                keep: "value == 'GB' || value == 'CA'"
            - type: WriteToKafka
              name: Sink
              input: KeepCommonwealth
              config:
                bootstrap_servers: "%s"
                topic: "%s"
        """
            .formatted(bootstrap, inTopic, bootstrap, outTopic);

    CompiledPipeline compiled = compileYaml(yaml);
    assertEquals(PipelineResult.State.DONE, compiled.pipeline().run().waitUntilFinish());

    List<String> received = drainTopic(bootstrap, outTopic, 3, Duration.ofSeconds(15));
    assertEquals(List.of("010=GB", "030=CA", "030=CA"), received.stream().sorted().toList());
    assertTrue(received.stream().noneMatch(s -> s.startsWith("020=")));
  }

  @Test
  void rejectsBlankBootstrapServersOrTopicBeforePipelineSubmission() {
    String missingBootstrap =
        """
        pipeline:
          transforms:
            - type: ReadFromKafka
              name: Ingest
              config:
                bootstrap_servers: "   "
                topic: "t1"
        """;
    var e1 =
        org.junit.jupiter.api.Assertions.assertThrows(
            org.apache.beam.sdk.extensions.yaml.frontend.model.meta.Outcome.BeamYamlException.class,
            () -> compileYaml(missingBootstrap));
    assertTrue(e1.getMessage().contains("BIND_005"), e1.getMessage());

    String missingTopic =
        """
        pipeline:
          transforms:
            - type: ReadFromKafka
              name: Ingest
              config:
                bootstrap_servers: "localhost:9092"
                topic: ""
            - type: WriteToKafka
              name: Sink
              input: Ingest
              config:
                bootstrap_servers: "localhost:9092"
                topic: ""
        """;
    var e2 =
        org.junit.jupiter.api.Assertions.assertThrows(
            org.apache.beam.sdk.extensions.yaml.frontend.model.meta.Outcome.BeamYamlException.class,
            () -> compileYaml(missingTopic));
    assertTrue(e2.getMessage().contains("BIND_005"), e2.getMessage());
  }

  @Test
  void readsMultiPartitionSnapshotWithBoundedToLatestOffsets()
      throws ExecutionException, InterruptedException {
    String topic = "beam-yaml-bounded-latest-" + UUID.randomUUID();
    String bootstrap = KAFKA.getBootstrapServers();
    createTopic(bootstrap, topic, 3);

    seedPartitionedTopic(
        bootstrap,
        topic,
        List.of(
            new PartitionedRecord(0, "p0-0", "GB"),
            new PartitionedRecord(0, "p0-1", "CA"),
            new PartitionedRecord(1, "p1-0", "US"),
            new PartitionedRecord(1, "p1-1", "FR"),
            new PartitionedRecord(2, "p2-0", "DE"),
            new PartitionedRecord(2, "p2-1", "JP")));

    String yaml =
        """
        pipeline:
          transforms:
            - type: ReadFromKafka
              name: Ingest
              config:
                bootstrap_servers: "%s"
                topic: "%s"
                auto_offset_reset: earliest
                bounded_to_latest_offsets: true
        """
            .formatted(bootstrap, topic);

    ExecutionPlan plan = planYaml(yaml);
    assertEquals(
        Boundedness.BOUNDED, plan.node("Ingest").orElseThrow().outputs().get("main").boundedness());

    CompiledPipeline compiled = compilePlan(plan);
    PCollection<Row> rows = compiled.rows(OutputRef.main("Ingest")).orThrow();
    Schema expectedSchema = rows.getSchema();

    PAssert.that(rows)
        .containsInAnyOrder(
            Row.withSchema(expectedSchema).addValues("p0-0", "GB").build(),
            Row.withSchema(expectedSchema).addValues("p0-1", "CA").build(),
            Row.withSchema(expectedSchema).addValues("p1-0", "US").build(),
            Row.withSchema(expectedSchema).addValues("p1-1", "FR").build(),
            Row.withSchema(expectedSchema).addValues("p2-0", "DE").build(),
            Row.withSchema(expectedSchema).addValues("p2-1", "JP").build());

    assertEquals(PipelineResult.State.DONE, compiled.pipeline().run().waitUntilFinish());
  }

  @Test
  void isolatesPostSnapshotRecordsUsingExplicitStopOffsetsAndOptionalStartOffsets()
      throws ExecutionException, InterruptedException {
    String topic = "beam-yaml-stop-offsets-" + UUID.randomUUID();
    String bootstrap = KAFKA.getBootstrapServers();
    createTopic(bootstrap, topic, 3);

    Map<Integer, Long> stopOffsets =
        seedPartitionedTopic(
            bootstrap,
            topic,
            List.of(
                new PartitionedRecord(0, "p0-0", "keep-0"),
                new PartitionedRecord(0, "p0-1", "keep-1"),
                new PartitionedRecord(1, "p1-0", "keep-2"),
                new PartitionedRecord(2, "p2-0", "skip-before-start"),
                new PartitionedRecord(2, "p2-1", "keep-3")));

    // Produce post-snapshot records after capturing exclusive stopOffsets high-watermarks
    seedPartitionedTopic(
        bootstrap,
        topic,
        List.of(
            new PartitionedRecord(0, "p0-late", "drop-0"),
            new PartitionedRecord(1, "p1-late", "drop-1"),
            new PartitionedRecord(2, "p2-late", "drop-2")));

    String yaml =
        """
        pipeline:
          transforms:
            - type: ReadFromKafka
              name: Ingest
              config:
                bootstrap_servers: "%s"
                topic: "%s"
                start_offsets:
                  "2": 1
                stop_offsets:
                  "0": %d
                  "1": %d
                  "2": %d
        """
            .formatted(
                bootstrap, topic, stopOffsets.get(0), stopOffsets.get(1), stopOffsets.get(2));

    ExecutionPlan plan = planYaml(yaml);
    assertEquals(
        Boundedness.BOUNDED, plan.node("Ingest").orElseThrow().outputs().get("main").boundedness());

    CompiledPipeline compiled = compilePlan(plan);
    PCollection<Row> rows = compiled.rows(OutputRef.main("Ingest")).orThrow();
    Schema expectedSchema = rows.getSchema();

    PAssert.that(rows)
        .containsInAnyOrder(
            Row.withSchema(expectedSchema).addValues("p0-0", "keep-0").build(),
            Row.withSchema(expectedSchema).addValues("p0-1", "keep-1").build(),
            Row.withSchema(expectedSchema).addValues("p1-0", "keep-2").build(),
            Row.withSchema(expectedSchema).addValues("p2-1", "keep-3").build());

    assertEquals(PipelineResult.State.DONE, compiled.pipeline().run().waitUntilFinish());
  }

  @Test
  void handlesEmptyTopicEmptyPartitionAndLatestSnapshotCleanly()
      throws ExecutionException, InterruptedException {
    String bootstrap = KAFKA.getBootstrapServers();

    // 1. Completely empty 3-partition topic
    String emptyTopic = "beam-yaml-empty-" + UUID.randomUUID();
    createTopic(bootstrap, emptyTopic, 3);
    String emptyYaml =
        """
        pipeline:
          transforms:
            - type: ReadFromKafka
              name: Ingest
              config:
                bootstrap_servers: "%s"
                topic: "%s"
                bounded_to_latest_offsets: true
        """
            .formatted(bootstrap, emptyTopic);

    CompiledPipeline emptyCompiled = compileYaml(emptyYaml);
    PCollection<Row> emptyRows = emptyCompiled.rows(OutputRef.main("Ingest")).orThrow();
    assertEquals(List.of("key", "value"), emptyRows.getSchema().getFieldNames());
    PAssert.that(emptyRows).empty();
    assertEquals(PipelineResult.State.DONE, emptyCompiled.pipeline().run().waitUntilFinish());

    // 2. Multi-partition topic with partition 1 empty, partitions 0 & 2 populated
    String partialTopic = "beam-yaml-partial-" + UUID.randomUUID();
    createTopic(bootstrap, partialTopic, 3);
    seedPartitionedTopic(
        bootstrap,
        partialTopic,
        List.of(
            new PartitionedRecord(0, "p0-0", "alpha"), new PartitionedRecord(2, "p2-0", "omega")));

    String partialYaml =
        """
        pipeline:
          transforms:
            - type: ReadFromKafka
              name: Ingest
              config:
                bootstrap_servers: "%s"
                topic: "%s"
                auto_offset_reset: earliest
                bounded_to_latest_offsets: true
        """
            .formatted(bootstrap, partialTopic);

    CompiledPipeline partialCompiled = compileYaml(partialYaml);
    PCollection<Row> partialRows = partialCompiled.rows(OutputRef.main("Ingest")).orThrow();
    Schema schema = partialRows.getSchema();
    PAssert.that(partialRows)
        .containsInAnyOrder(
            Row.withSchema(schema).addValues("p0-0", "alpha").build(),
            Row.withSchema(schema).addValues("p2-0", "omega").build());
    assertEquals(PipelineResult.State.DONE, partialCompiled.pipeline().run().waitUntilFinish());

    // 3. auto_offset_reset: latest with bounded_to_latest_offsets: true yields empty bounded output
    String latestYaml =
        """
        pipeline:
          transforms:
            - type: ReadFromKafka
              name: Ingest
              config:
                bootstrap_servers: "%s"
                topic: "%s"
                auto_offset_reset: latest
                bounded_to_latest_offsets: true
        """
            .formatted(bootstrap, partialTopic);

    CompiledPipeline latestCompiled = compileYaml(latestYaml);
    PAssert.that(latestCompiled.rows(OutputRef.main("Ingest")).orThrow()).empty();
    assertEquals(PipelineResult.State.DONE, latestCompiled.pipeline().run().waitUntilFinish());
  }

  @Test
  void rejectsInvalidBoundedOffsetConfigurationsWithoutLeakingConsumerSecrets()
      throws ExecutionException, InterruptedException {
    String bootstrap = KAFKA.getBootstrapServers();
    String topic = "beam-yaml-invalid-offsets-" + UUID.randomUUID();
    createTopic(bootstrap, topic, 2);
    String secretSentinel = "super-secret-sasl-token-999";

    String bothModes =
        """
        pipeline:
          transforms:
            - type: ReadFromKafka
              name: Ingest
              config:
                bootstrap_servers: "%s"
                topic: "%s"
                bounded_to_latest_offsets: true
                stop_offsets:
                  "0": 1
                  "1": 1
                consumer_config_updates:
                  sasl.jaas.config: "%s"
        """
            .formatted(bootstrap, topic, secretSentinel);
    assertInvalidConfig(bothModes, "bounded_to_latest_offsets", secretSentinel);

    String negativeOffset =
        """
        pipeline:
          transforms:
            - type: ReadFromKafka
              name: Ingest
              config:
                bootstrap_servers: "%s"
                topic: "%s"
                stop_offsets:
                  "0": -1
                  "1": 0
        """
            .formatted(bootstrap, topic);
    assertInvalidConfig(negativeOffset, ">= 0", secretSentinel);

    String nonIntegerKey =
        """
        pipeline:
          transforms:
            - type: ReadFromKafka
              name: Ingest
              config:
                bootstrap_servers: "%s"
                topic: "%s"
                stop_offsets:
                  "abc": 1
        """
            .formatted(bootstrap, topic);
    assertInvalidConfig(nonIntegerKey, "partition key", secretSentinel);

    String startWithoutStop =
        """
        pipeline:
          transforms:
            - type: ReadFromKafka
              name: Ingest
              config:
                bootstrap_servers: "%s"
                topic: "%s"
                start_offsets:
                  "0": 0
        """
            .formatted(bootstrap, topic);
    assertInvalidConfig(startWithoutStop, "requires 'stop_offsets'", secretSentinel);

    String missingPartition =
        """
        pipeline:
          transforms:
            - type: ReadFromKafka
              name: Ingest
              config:
                bootstrap_servers: "%s"
                topic: "%s"
                stop_offsets:
                  "0": 1
                consumer_config_updates:
                  sasl.jaas.config: "%s"
        """
            .formatted(bootstrap, topic, secretSentinel);
    assertInvalidConfig(missingPartition, "missing partition", secretSentinel);

    String unknownPartition =
        """
        pipeline:
          transforms:
            - type: ReadFromKafka
              name: Ingest
              config:
                bootstrap_servers: "%s"
                topic: "%s"
                stop_offsets:
                  "0": 1
                  "1": 1
                  "5": 1
        """
            .formatted(bootstrap, topic);
    assertInvalidConfig(unknownPartition, "unknown partition", secretSentinel);

    String startExceedsStop =
        """
        pipeline:
          transforms:
            - type: ReadFromKafka
              name: Ingest
              config:
                bootstrap_servers: "%s"
                topic: "%s"
                start_offsets:
                  "0": 5
                stop_offsets:
                  "0": 2
                  "1": 0
        """
            .formatted(bootstrap, topic);
    assertInvalidConfig(startExceedsStop, "exceeds exclusive stop offset", secretSentinel);
  }

  private static void assertInvalidConfig(
      String yaml, String expectedFragment, String secretSentinel) {
    Outcome.BeamYamlException ex =
        assertThrows(Outcome.BeamYamlException.class, () -> compileYaml(yaml));
    assertTrue(ex.getMessage().contains("BIND_005"), ex.getMessage());
    assertTrue(ex.getMessage().contains(expectedFragment), ex.getMessage());
    assertFalse(ex.getMessage().contains(secretSentinel), "Exception leaked consumer config value");
  }

  private static ExecutionPlan planYaml(String yaml) {
    Document doc = new YamlParser().parse(Source.text(yaml, "kafka-it.yaml")).orThrow().document();
    BindingCatalogue cat = BindingCatalogue.standard();
    for (NodeBinding nb : KafkaBindings.all().values()) {
      cat = cat.with(nb.descriptor());
    }
    return new PipelinePlanner(cat).plan(doc).orThrow();
  }

  private static CompiledPipeline compilePlan(ExecutionPlan plan) {
    Map<String, NodeBinding> bindings = new LinkedHashMap<>(CoreBindings.standard());
    bindings.putAll(KafkaBindings.all());
    return new PipelineCompiler(bindings).compile(plan, PipelineOptionsFactory.create()).orThrow();
  }

  private static CompiledPipeline compileYaml(String yaml) {
    return compilePlan(planYaml(yaml));
  }

  private record PartitionedRecord(int partition, String key, String value) {}

  private static void createTopic(String bootstrap, String topic, int partitions)
      throws ExecutionException, InterruptedException {
    Properties props = new Properties();
    props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
    try (AdminClient admin = AdminClient.create(props)) {
      admin.createTopics(List.of(new NewTopic(topic, partitions, (short) 1))).all().get();
    }
  }

  private static Map<Integer, Long> seedPartitionedTopic(
      String bootstrap, String topic, List<PartitionedRecord> records)
      throws ExecutionException, InterruptedException {
    Properties props = new Properties();
    props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
    props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
    props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
    props.put(ProducerConfig.ACKS_CONFIG, "all");
    Map<Integer, Long> exclusiveEndOffsets = new HashMap<>();
    try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
      for (PartitionedRecord rec : records) {
        RecordMetadata meta =
            producer
                .send(new ProducerRecord<>(topic, rec.partition(), rec.key(), rec.value()))
                .get();
        exclusiveEndOffsets.merge(meta.partition(), meta.offset() + 1L, Math::max);
      }
      producer.flush();
    }
    return exclusiveEndOffsets;
  }

  private static void seedTopic(
      String bootstrap, String topic, List<Map.Entry<String, String>> records)
      throws ExecutionException, InterruptedException {
    Properties props = new Properties();
    props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
    props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
    props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
    props.put(ProducerConfig.ACKS_CONFIG, "all");
    try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
      for (Map.Entry<String, String> entry : records) {
        producer.send(new ProducerRecord<>(topic, entry.getKey(), entry.getValue())).get();
      }
      producer.flush();
    }
  }

  private static List<String> drainTopic(
      String bootstrap, String topic, int expectedCount, Duration timeout) {
    Properties props = new Properties();
    props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
    props.put(ConsumerConfig.GROUP_ID_CONFIG, "verify-" + UUID.randomUUID());
    props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
    props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
    props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

    List<String> received = new ArrayList<>();
    try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
      consumer.subscribe(List.of(topic));
      await()
          .atMost(timeout)
          .pollInterval(Duration.ofMillis(200))
          .untilAsserted(
              () -> {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(200));
                records.forEach(r -> received.add(r.key() + "=" + r.value()));
                assertEquals(expectedCount, received.size());
              });
    }
    return received;
  }
}
