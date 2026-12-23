package org.apache.beam.sdk.extensions.yaml.frontend.io.kafka;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.ArrayList;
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
import org.apache.beam.sdk.extensions.yaml.frontend.parser.Source;
import org.apache.beam.sdk.extensions.yaml.frontend.parser.YamlParser;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.BindingCatalogue;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.ExecutionPlan;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.PipelinePlanner;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.testing.PAssert;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.Row;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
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

  private static CompiledPipeline compileYaml(String yaml) {
    Document doc = new YamlParser().parse(Source.text(yaml, "kafka-it.yaml")).orThrow().document();
    Map<String, NodeBinding> bindings = new LinkedHashMap<>(CoreBindings.standard());
    bindings.putAll(KafkaBindings.all());
    BindingCatalogue cat = BindingCatalogue.standard();
    for (NodeBinding nb : KafkaBindings.all().values()) {
      cat = cat.with(nb.descriptor());
    }
    ExecutionPlan plan = new PipelinePlanner(cat).plan(doc).orThrow();
    return new PipelineCompiler(bindings).compile(plan, PipelineOptionsFactory.create()).orThrow();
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
