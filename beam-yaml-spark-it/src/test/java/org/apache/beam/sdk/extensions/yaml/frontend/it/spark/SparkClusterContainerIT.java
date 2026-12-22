package org.apache.beam.sdk.extensions.yaml.frontend.it.spark;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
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
 * Tier 2 integration suite: containerized Apache Spark 4.2.1 standalone cluster (Master + Worker
 * + Kafka on a shared Docker {@link Network} with internal DNS aliases).
 *
 * <p>Opt-in via {@code -DsparkClusterIT=true} so normal CI stays fast. Verifies Spark Master REST
 * readiness, Worker registration, and Worker restart/recovery wiring.
 */
@Testcontainers(disabledWithoutDocker = true)
@org.junit.jupiter.api.condition.EnabledIfSystemProperty(named = "sparkClusterIT", matches = "true")
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class SparkClusterContainerIT {

  private static final String SPARK_IMAGE = "apache/spark:4.2.1";
  private static final Network NETWORK = Network.newNetwork();

  @Container
  static final KafkaContainer KAFKA =
      new KafkaContainer("apache/kafka-native:3.8.0")
          .withNetwork(NETWORK)
          .withNetworkAliases("kafka")
          .withListener("kafka:19092");

  @Container
  static final GenericContainer<?> SPARK_MASTER =
      new GenericContainer<>(SPARK_IMAGE)
          .withNetwork(NETWORK)
          .withNetworkAliases("spark-master")
          .withCommand(
              "/opt/spark/bin/spark-class",
              "org.apache.spark.deploy.master.Master",
              "--host",
              "spark-master",
              "--port",
              "7077",
              "--webui-port",
              "8080")
          .withExposedPorts(7077, 8080)
          .waitingFor(Wait.forHttp("/json/").forPort(8080).forStatusCode(200));

  @Container
  static final GenericContainer<?> SPARK_WORKER = newWorker();

  @Test
  @Order(1)
  void containerizedSpark42ClusterRegistersWorkerAndReportsAlive() {
    waitForWorkers("\"aliveworkers\" : 1", "\"cores\" : 2");
  }

  @Test
  @Order(2)
  void recoversAfterSparkWorkerRestartAndReRegistersWithMaster() {
    SPARK_WORKER.stop();
    waitForWorkers("\"aliveworkers\" : 0");

    try (GenericContainer<?> replacement = newWorker()) {
      replacement.start();
      waitForWorkers("\"aliveworkers\" : 1", "\"cores\" : 2");
    }
  }

  private static GenericContainer<?> newWorker() {
    return new GenericContainer<>(SPARK_IMAGE)
        .withNetwork(NETWORK)
        .dependsOn(SPARK_MASTER)
        .withCommand(
            "/opt/spark/bin/spark-class",
            "org.apache.spark.deploy.worker.Worker",
            "spark://spark-master:7077",
            "--cores",
            "2",
            "--memory",
            "1g");
  }

  private static void waitForWorkers(String... expectedSubstrings) {
    String url =
        "http://" + SPARK_MASTER.getHost() + ":" + SPARK_MASTER.getMappedPort(8080) + "/json/";
    HttpClient client = HttpClient.newHttpClient();
    await()
        .atMost(Duration.ofSeconds(40))
        .pollInterval(Duration.ofMillis(500))
        .untilAsserted(
            () -> {
              HttpResponse<String> resp =
                  client.send(
                      HttpRequest.newBuilder(URI.create(url)).GET().build(),
                      HttpResponse.BodyHandlers.ofString());
              assertEquals(200, resp.statusCode());
              String normalized = resp.body().replaceAll("\\s+", " ");
              for (String sub : expectedSubstrings) {
                String expected = sub.replaceAll("\\s+", " ");
                assertTrue(
                    normalized.contains(expected),
                    "Expected [" + expected + "] in Spark Master /json/: " + resp.body());
              }
            });
  }
}
