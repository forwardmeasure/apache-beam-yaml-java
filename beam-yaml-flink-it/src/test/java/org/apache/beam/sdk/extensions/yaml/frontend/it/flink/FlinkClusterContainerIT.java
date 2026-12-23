package org.apache.beam.sdk.extensions.yaml.frontend.it.flink;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import org.apache.beam.runners.flink.FlinkPipelineOptions;
import org.apache.beam.runners.flink.FlinkRunner;
import org.apache.beam.sdk.PipelineResult;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.CompiledPipeline;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.CoreBindings;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.NodeBinding;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.PipelineCompiler;
import org.apache.beam.sdk.extensions.yaml.frontend.io.kafka.KafkaBindings;
import org.apache.beam.sdk.extensions.yaml.frontend.model.Document;
import org.apache.beam.sdk.extensions.yaml.frontend.parser.Source;
import org.apache.beam.sdk.extensions.yaml.frontend.parser.YamlParser;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.BindingCatalogue;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.ExecutionPlan;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.PipelinePlanner;
import org.apache.beam.sdk.options.PipelineOptionsFactory;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

/**
 * Tier 2 integration suite: full containerized Apache Flink 2.2 cluster (JobManager + TaskManager +
 * Kafka on a shared Docker {@link Network} with internal DNS aliases).
 *
 * <p>Opt-in via {@code -DflinkClusterIT=true} so normal CI stays fast. Covers:
 *
 * <ol>
 *   <li>REST readiness &amp; TaskManager slot registration
 *   <li>Real remote Beam YAML job submission ({@code ReadFromKafka -> Filter -> Combine ->
 *       MapToFields -> WriteToKafka}) executing inside the TaskManager over {@code kafka:19092}
 *   <li>TaskManager failover (stop + replacement start) followed by successful job execution on the
 *       recovered cluster
 * </ol>
 */
@Testcontainers(disabledWithoutDocker = true)
@org.junit.jupiter.api.condition.EnabledIfSystemProperty(named = "flinkClusterIT", matches = "true")
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class FlinkClusterContainerIT {

  private static final String INTERNAL_KAFKA = "kafka:19092";
  private static final Network NETWORK = Network.newNetwork();

  @Container
  static final KafkaContainer KAFKA =
      new KafkaContainer("apache/kafka-native:3.8.0")
          .withNetwork(NETWORK)
          .withNetworkAliases("kafka")
          .withListener(INTERNAL_KAFKA);

  @Container
  static final GenericContainer<?> JOB_MANAGER =
      new GenericContainer<>("flink:2.2.1-java21")
          .withNetwork(NETWORK)
          .withNetworkAliases("jobmanager")
          .withCommand("jobmanager")
          .withEnv(
              "FLINK_PROPERTIES",
              "jobmanager.rpc.address: jobmanager\n"
                  + "rest.port: 8081\n"
                  + "parallelism.default: 2\n"
                  + "heartbeat.interval: 1000\n"
                  + "heartbeat.timeout: 5000\n"
                  + "classloader.resolve-order: parent-first\n")
          .withExposedPorts(8081)
          .waitingFor(Wait.forHttp("/overview").forPort(8081).forStatusCode(200));

  @Container static final GenericContainer<?> TASK_MANAGER = newTaskManager();

  @Test
  @Order(1)
  void containerizedFlinkClusterRegistersTaskManagerAndReachesOverview() {
    waitForOverview("\"taskmanagers\":1", "\"slots-total\":2");
  }

  @Test
  @Order(2)
  void submitsStatefulKafkaYamlPipelineToContainerizedFlink22Cluster()
      throws ExecutionException, InterruptedException {
    String inTopic = "flink-cluster-in-" + UUID.randomUUID();
    String outTopic = "flink-cluster-out-" + UUID.randomUUID();
    String hostBootstrap = KAFKA.getBootstrapServers();

    seedTopic(
        hostBootstrap,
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
            - type: Filter
              name: KeepGbCa
              input: Ingest
              config:
                keep: "value == 'GB' || value == 'CA'"
            - type: Combine
              name: CountByCountry
              input: KeepGbCa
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
            .formatted(INTERNAL_KAFKA, inTopic, INTERNAL_KAFKA, outTopic);

    runRemoteJob(yaml, "flink-cluster-agg.yaml");
    assertKafkaRecords(hostBootstrap, outTopic, List.of("CA=2", "GB=2"));
  }

  @Test
  @Order(3)
  void recoversAfterTaskManagerRestartAndExecutesJobOnCluster()
      throws ExecutionException, InterruptedException {
    TASK_MANAGER.stop();
    waitForOverview("\"taskmanagers\":0", "\"slots-total\":0");

    try (GenericContainer<?> replacement = newTaskManager()) {
      replacement.start();
      waitForOverview("\"taskmanagers\":1", "\"slots-total\":2");

      String inTopic = "flink-recovery-in-" + UUID.randomUUID();
      String outTopic = "flink-recovery-out-" + UUID.randomUUID();
      String hostBootstrap = KAFKA.getBootstrapServers();
      seedTopic(hostBootstrap, inTopic, List.of(Map.entry("010", "GB"), Map.entry("020", "CA")));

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
              - type: WriteToKafka
                name: Publish
                input: Ingest
                config:
                  bootstrap_servers: "%s"
                  topic: "%s"
          """
              .formatted(INTERNAL_KAFKA, inTopic, INTERNAL_KAFKA, outTopic);

      runRemoteJob(yaml, "flink-cluster-recovery.yaml");
      assertKafkaRecords(hostBootstrap, outTopic, List.of("010=GB", "020=CA"));
    }
  }

  private static GenericContainer<?> newTaskManager() {
    return new GenericContainer<>("flink:2.2.1-java21")
        .withNetwork(NETWORK)
        .dependsOn(JOB_MANAGER)
        .withCommand("taskmanager")
        .withEnv(
            "FLINK_PROPERTIES",
            "jobmanager.rpc.address: jobmanager\n"
                + "taskmanager.numberOfTaskSlots: 2\n"
                + "heartbeat.interval: 1000\n"
                + "heartbeat.timeout: 5000\n"
                + "classloader.resolve-order: parent-first\n");
  }

  private static void runRemoteJob(String yaml, String sourceName) {
    Document doc = new YamlParser().parse(Source.text(yaml, sourceName)).orThrow().document();
    Map<String, NodeBinding> bindings = new LinkedHashMap<>(CoreBindings.standard());
    bindings.putAll(KafkaBindings.all());
    BindingCatalogue cat = BindingCatalogue.standard();
    for (NodeBinding nb : KafkaBindings.all().values()) {
      cat = cat.with(nb.descriptor());
    }

    FlinkPipelineOptions options = PipelineOptionsFactory.as(FlinkPipelineOptions.class);
    options.setRunner(FlinkRunner.class);
    options.setFlinkMaster(JOB_MANAGER.getHost() + ":" + JOB_MANAGER.getMappedPort(8081));
    options.setParallelism(2);
    options.setFilesToStage(stageableJars());

    ExecutionPlan plan = new PipelinePlanner(cat).plan(doc).orThrow();
    CompiledPipeline compiled = new PipelineCompiler(bindings).compile(plan, options).orThrow();
    assertEquals(PipelineResult.State.DONE, compiled.pipeline().run().waitUntilFinish());
  }

  private static List<String> stageableJars() {
    String cp = System.getProperty("java.class.path", "");
    return Arrays.stream(cp.split(File.pathSeparator))
        .map(Path::of)
        .filter(p -> p.toFile().isFile() && p.toString().endsWith(".jar"))
        .filter(
            p -> {
              String name = p.getFileName().toString().toLowerCase();
              return !name.startsWith("flink-")
                  && !name.startsWith("junit-")
                  && !name.startsWith("testcontainers-")
                  && !name.startsWith("docker-java-")
                  && !name.startsWith("slf4j-")
                  && !name.startsWith("log4j-")
                  && !name.startsWith("hamcrest-")
                  && !name.startsWith("awaitility-")
                  && !name.startsWith("surefire-")
                  && !name.startsWith("opentest4j-")
                  && !name.startsWith("apiguardian-");
            })
        .map(Path::toAbsolutePath)
        .map(Path::toString)
        .toList();
  }

  private static void waitForOverview(String... expectedSubstrings) {
    String baseUrl = "http://" + JOB_MANAGER.getHost() + ":" + JOB_MANAGER.getMappedPort(8081);
    HttpClient client = HttpClient.newHttpClient();
    await()
        .atMost(Duration.ofSeconds(30))
        .pollInterval(Duration.ofMillis(500))
        .untilAsserted(
            () -> {
              HttpResponse<String> resp =
                  client.send(
                      HttpRequest.newBuilder(URI.create(baseUrl + "/overview")).GET().build(),
                      HttpResponse.BodyHandlers.ofString());
              assertEquals(200, resp.statusCode());
              for (String sub : expectedSubstrings) {
                assertTrue(
                    resp.body().contains(sub),
                    "Expected " + sub + " in /overview response: " + resp.body());
              }
            });
  }

  private static void seedTopic(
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

  private static void assertKafkaRecords(
      String bootstrap, String topic, List<String> expectedSorted) {
    Properties cProps = new Properties();
    cProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
    cProps.put(ConsumerConfig.GROUP_ID_CONFIG, "flink-cluster-verify-" + UUID.randomUUID());
    cProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
    cProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
    cProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

    List<String> received = new ArrayList<>();
    try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(cProps)) {
      consumer.subscribe(List.of(topic));
      await()
          .atMost(Duration.ofSeconds(30))
          .pollInterval(Duration.ofMillis(250))
          .untilAsserted(
              () -> {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(200));
                records.forEach(r -> received.add(r.key() + "=" + r.value()));
                assertEquals(expectedSorted, received.stream().sorted().toList());
              });
    }
  }
}
