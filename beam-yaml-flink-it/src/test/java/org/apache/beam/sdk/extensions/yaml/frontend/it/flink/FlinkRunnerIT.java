package org.apache.beam.sdk.extensions.yaml.frontend.it.flink;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import org.apache.beam.runners.flink.FlinkPipelineOptions;
import org.apache.beam.runners.flink.FlinkRunner;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.extensions.yaml.frontend.BeamYaml;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.CompiledPipeline;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.CoreBindings;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.NodeBinding;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.PipelineCompiler;
import org.apache.beam.sdk.extensions.yaml.frontend.io.kafka.KafkaBindings;
import org.apache.beam.sdk.extensions.yaml.frontend.model.Document;
import org.apache.beam.sdk.extensions.yaml.frontend.parser.ParsedDocument;
import org.apache.beam.sdk.extensions.yaml.frontend.parser.Source;
import org.apache.beam.sdk.extensions.yaml.frontend.parser.YamlParser;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.BindingCatalogue;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.ExecutionPlan;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.PipelinePlanner;
import org.apache.beam.sdk.extensions.yaml.frontend.testing.TestSuiteReport;
import org.apache.beam.sdk.extensions.yaml.frontend.testing.YamlTestKit;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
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
 * Tier 1 integration suite: embedded Apache Flink 2.2 {@code [local]} MiniCluster + real
 * Testcontainers Kafka broker with Awaitility polling (fast feedback, zero Mockito).
 */
@Testcontainers(disabledWithoutDocker = true)
class FlinkRunnerIT {

  @Container static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka-native:3.8.0");

  @Test
  void executesRenameContractOnFlink22Runner() {
    BeamYaml yaml = BeamYaml.standard();
    ParsedDocument doc = yaml.parse(Source.path(Path.of("../examples/rename.yaml"))).orThrow();

    FlinkPipelineOptions options = localFlinkOptions();
    TestSuiteReport report = new YamlTestKit(yaml).run(doc, options);
    assertTrue(report.allPassed(), () -> report.results().toString());
    assertEquals(1, report.passedCount());
  }

  @Test
  void executesKafkaToKafkaYamlPipelineOnFlink22WithTestcontainersAndAwaitility()
      throws ExecutionException, InterruptedException {
    String inTopic = "flink-in-" + UUID.randomUUID();
    String outTopic = "flink-out-" + UUID.randomUUID();
    String bootstrap = KAFKA.getBootstrapServers();

    Properties pProps = new Properties();
    pProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
    pProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
    pProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
    try (KafkaProducer<String, String> producer = new KafkaProducer<>(pProps)) {
      producer.send(new ProducerRecord<>(inTopic, "001", "GB")).get();
      producer.send(new ProducerRecord<>(inTopic, "002", "CA")).get();
      producer.send(new ProducerRecord<>(inTopic, "002", "CA")).get();
      producer.send(new ProducerRecord<>(inTopic, "003", "DE")).get();
      producer.flush();
    }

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
              name: KeepGbCa
              input: Ingest
              config:
                keep: "value == 'GB' || value == 'CA'"
            - type: WriteToKafka
              name: Publish
              input: KeepGbCa
              config:
                bootstrap_servers: "%s"
                topic: "%s"
        """
            .formatted(bootstrap, inTopic, bootstrap, outTopic);

    Document doc =
        new YamlParser().parse(Source.text(yaml, "flink-kafka.yaml")).orThrow().document();
    Map<String, NodeBinding> bindings = new LinkedHashMap<>(CoreBindings.standard());
    bindings.putAll(KafkaBindings.all());
    BindingCatalogue cat = BindingCatalogue.standard();
    for (NodeBinding nb : KafkaBindings.all().values()) {
      cat = cat.with(nb.descriptor());
    }

    ExecutionPlan plan = new PipelinePlanner(cat).plan(doc).orThrow();
    CompiledPipeline compiled =
        new PipelineCompiler(bindings).compile(plan, localFlinkOptions()).orThrow();
    assertEquals(PipelineResult.State.DONE, compiled.pipeline().run().waitUntilFinish());

    Properties cProps = new Properties();
    cProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
    cProps.put(ConsumerConfig.GROUP_ID_CONFIG, "flink-verify-" + UUID.randomUUID());
    cProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
    cProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
    cProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

    List<String> received = new ArrayList<>();
    try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(cProps)) {
      consumer.subscribe(List.of(outTopic));
      await()
          .atMost(Duration.ofSeconds(20))
          .pollInterval(Duration.ofMillis(250))
          .untilAsserted(
              () -> {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(200));
                records.forEach(r -> received.add(r.key() + "=" + r.value()));
                assertEquals(
                    List.of("001=GB", "002=CA", "002=CA"), received.stream().sorted().toList());
              });
    }
  }

  @Test
  void executesStatefulCombineCountKafkaPipelineOnFlink22()
      throws ExecutionException, InterruptedException {
    String inTopic = "flink-agg-in-" + UUID.randomUUID();
    String outTopic = "flink-agg-out-" + UUID.randomUUID();
    String bootstrap = KAFKA.getBootstrapServers();
    produce(
        bootstrap,
        inTopic,
        List.of(
            Map.entry("001", "GB"),
            Map.entry("002", "CA"),
            Map.entry("003", "GB"),
            Map.entry("004", "DE"),
            Map.entry("005", "CA")));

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
                max_num_records: 5
            - type: Combine
              name: CountByCountry
              input: Ingest
              config:
                group_by: [value]
                combine:
                  total:
                    fn: count
                    value: value
            - type: MapToFields
              name: FormatKv
              input: CountByCountry
              config:
                fields:
                  key: value
                  value: total
            - type: WriteToKafka
              name: Publish
              input: FormatKv
              config:
                bootstrap_servers: "%s"
                topic: "%s"
        """
            .formatted(bootstrap, inTopic, bootstrap, outTopic);

    assertEquals(
        PipelineResult.State.DONE,
        compileWithKafka(yaml, "flink-agg.yaml").pipeline().run().waitUntilFinish());
    assertKafkaRecords(bootstrap, outTopic, List.of("CA=2", "DE=1", "GB=2"));
  }

  @Test
  void terminatesCleanlyOnEmptyKafkaTopicWithMaxReadTimeOnFlink22()
      throws ExecutionException, InterruptedException {
    String inTopic = "flink-empty-" + UUID.randomUUID();
    String outTopic = "flink-empty-out-" + UUID.randomUUID();
    String bootstrap = KAFKA.getBootstrapServers();
    createEmptyTopic(bootstrap, inTopic);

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
                max_read_time: "3s"
            - type: WriteToKafka
              name: Publish
              input: Ingest
              config:
                bootstrap_servers: "%s"
                topic: "%s"
        """
            .formatted(bootstrap, inTopic, bootstrap, outTopic);

    assertEquals(
        PipelineResult.State.DONE,
        compileWithKafka(yaml, "flink-empty.yaml").pipeline().run().waitUntilFinish());
  }

  @Test
  void completesCleanlyWhenFilterMatchesZeroKafkaRecordsOnFlink22()
      throws ExecutionException, InterruptedException {
    String inTopic = "flink-nomatch-" + UUID.randomUUID();
    String outTopic = "flink-nomatch-out-" + UUID.randomUUID();
    String bootstrap = KAFKA.getBootstrapServers();
    produce(bootstrap, inTopic, List.of(Map.entry("001", "FR"), Map.entry("002", "JP")));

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
                max_num_records: 2
            - type: Filter
              name: KeepNone
              input: Ingest
              config:
                keep: "value == 'ZZ'"
            - type: WriteToKafka
              name: Publish
              input: KeepNone
              config:
                bootstrap_servers: "%s"
                topic: "%s"
        """
            .formatted(bootstrap, inTopic, bootstrap, outTopic);

    assertEquals(
        PipelineResult.State.DONE,
        compileWithKafka(yaml, "flink-nomatch.yaml").pipeline().run().waitUntilFinish());
    Properties cProps = consumerProps(bootstrap);
    try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(cProps)) {
      consumer.subscribe(List.of(outTopic));
      ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(750));
      assertEquals(0, records.count());
    }
  }

  private static CompiledPipeline compileWithKafka(String yaml, String name) {
    Document doc = new YamlParser().parse(Source.text(yaml, name)).orThrow().document();
    Map<String, NodeBinding> bindings = new LinkedHashMap<>(CoreBindings.standard());
    bindings.putAll(KafkaBindings.all());
    BindingCatalogue cat = BindingCatalogue.standard();
    for (NodeBinding nb : KafkaBindings.all().values()) {
      cat = cat.with(nb.descriptor());
    }
    ExecutionPlan plan = new PipelinePlanner(cat).plan(doc).orThrow();
    return new PipelineCompiler(bindings).compile(plan, localFlinkOptions()).orThrow();
  }

  private static void createEmptyTopic(String bootstrap, String topic)
      throws ExecutionException, InterruptedException {
    Properties props = new Properties();
    props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
    try (AdminClient admin = AdminClient.create(props)) {
      admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1))).all().get();
    }
  }

  private static void produce(
      String bootstrap, String topic, List<Map.Entry<String, String>> entries)
      throws ExecutionException, InterruptedException {
    Properties pProps = new Properties();
    pProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
    pProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
    pProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
    try (KafkaProducer<String, String> producer = new KafkaProducer<>(pProps)) {
      for (Map.Entry<String, String> e : entries) {
        producer.send(new ProducerRecord<>(topic, e.getKey(), e.getValue())).get();
      }
      producer.flush();
    }
  }

  private static Properties consumerProps(String bootstrap) {
    Properties cProps = new Properties();
    cProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
    cProps.put(ConsumerConfig.GROUP_ID_CONFIG, "flink-verify-" + UUID.randomUUID());
    cProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
    cProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
    cProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
    return cProps;
  }

  private static void assertKafkaRecords(
      String bootstrap, String topic, List<String> expectedSorted) {
    List<String> received = new ArrayList<>();
    try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerProps(bootstrap))) {
      consumer.subscribe(List.of(topic));
      await()
          .atMost(Duration.ofSeconds(20))
          .pollInterval(Duration.ofMillis(250))
          .untilAsserted(
              () -> {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(200));
                records.forEach(r -> received.add(r.key() + "=" + r.value()));
                assertEquals(expectedSorted, received.stream().sorted().toList());
              });
    }
  }

  private static FlinkPipelineOptions localFlinkOptions() {
    FlinkPipelineOptions options = PipelineOptionsFactory.as(FlinkPipelineOptions.class);
    options.setRunner(FlinkRunner.class);
    options.setFlinkMaster("[local]");
    options.setParallelism(2);
    return options;
  }
}
