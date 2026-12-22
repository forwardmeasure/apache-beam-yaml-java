package org.apache.beam.sdk.extensions.yaml.frontend.it.spark;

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
import org.apache.beam.runners.spark.structuredstreaming.SparkStructuredStreamingPipelineOptions;
import org.apache.beam.runners.spark.structuredstreaming.SparkStructuredStreamingRunner;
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
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

/**
 * Integration tests executing compiled pure-Java Beam YAML pipelines on Apache Beam's
 * {@link SparkStructuredStreamingRunner} backed by Apache Spark 4.2.1 (JDK 25 native) and
 * Testcontainers Kafka with Awaitility polling (zero Mockito).
 */
@Testcontainers(disabledWithoutDocker = true)
class SparkStructuredStreamingRunnerIT {

  @Container
  static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka-native:3.8.0");

  @TempDir Path checkpointDir;

  @Test
  void executesRenameContractOnSparkStructuredStreaming42() {
    BeamYaml yaml = BeamYaml.standard();
    ParsedDocument doc = yaml.parse(Source.path(Path.of("../examples/rename.yaml"))).orThrow();

    SparkStructuredStreamingPipelineOptions options = localOptions(checkpointDir.resolve("rename"));
    TestSuiteReport report = new YamlTestKit(yaml).run(doc, options);
    assertTrue(report.allPassed(), () -> report.results().toString());
    assertEquals(1, report.passedCount());
  }

  @Test
  void executesKafkaToKafkaYamlPipelineOnSparkStructuredStreaming42WithTestcontainers()
      throws ExecutionException, InterruptedException {
    String inTopic = "sss-in-" + UUID.randomUUID();
    String outTopic = "sss-out-" + UUID.randomUUID();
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

    String yaml = """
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
        """.formatted(bootstrap, inTopic, bootstrap, outTopic);

    Document doc =
        new YamlParser().parse(Source.text(yaml, "spark-sss-kafka.yaml")).orThrow().document();
    Map<String, NodeBinding> bindings = new LinkedHashMap<>(CoreBindings.standard());
    bindings.putAll(KafkaBindings.all());
    BindingCatalogue cat = BindingCatalogue.standard();
    for (NodeBinding nb : KafkaBindings.all().values()) {
      cat = cat.with(nb.descriptor());
    }

    ExecutionPlan plan = new PipelinePlanner(cat).plan(doc).orThrow();
    CompiledPipeline compiled =
        new PipelineCompiler(bindings)
            .compile(plan, localOptions(checkpointDir.resolve("kafka")))
            .orThrow();
    assertEquals(PipelineResult.State.DONE, compiled.pipeline().run().waitUntilFinish());

    Properties cProps = new Properties();
    cProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
    cProps.put(ConsumerConfig.GROUP_ID_CONFIG, "sss-verify-" + UUID.randomUUID());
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
                    List.of("001=GB", "002=CA", "002=CA"),
                    received.stream().sorted().toList());
              });
    }
  }

  private static SparkStructuredStreamingPipelineOptions localOptions(Path checkpoint) {
    SparkStructuredStreamingPipelineOptions options =
        PipelineOptionsFactory.as(SparkStructuredStreamingPipelineOptions.class);
    options.setRunner(SparkStructuredStreamingRunner.class);
    options.setSparkMaster("local[2]");
    options.setCheckpointDir(checkpoint.toAbsolutePath().toString());
    options.setTestMode(true);
    return options;
  }
}
