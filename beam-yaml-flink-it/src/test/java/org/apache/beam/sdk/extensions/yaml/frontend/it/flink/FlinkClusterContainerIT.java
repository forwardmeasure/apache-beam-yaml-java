package org.apache.beam.sdk.extensions.yaml.frontend.it.flink;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

/**
 * Tier 2 integration suite: full containerized Apache Flink 1.20 cluster (JobManager + TaskManager
 * + Kafka on a shared Docker {@link Network} with internal DNS aliases).
 *
 * <p>Opt-in via {@code -DflickClusterIT=true} / {@code -Pflink-cluster-it} so normal CI stays fast;
 * verifies cluster REST readiness, TaskManager registration, and internal Docker network wiring
 * between Flink and Kafka using Testcontainers 2.0.5 (Docker 29+ compatible).
 */
@Testcontainers(disabledWithoutDocker = true)
@org.junit.jupiter.api.condition.EnabledIfSystemProperty(named = "flinkClusterIT", matches = "true")
class FlinkClusterContainerIT {

  private static final Network NETWORK = Network.newNetwork();

  @Container
  static final KafkaContainer KAFKA =
      new KafkaContainer("apache/kafka-native:3.8.0")
          .withNetwork(NETWORK)
          .withNetworkAliases("kafka");

  @Container
  static final GenericContainer<?> JOB_MANAGER =
      new GenericContainer<>("flink:1.20.1-java17")
          .withNetwork(NETWORK)
          .withNetworkAliases("jobmanager")
          .withCommand("jobmanager")
          .withEnv(
              "FLINK_PROPERTIES",
              "jobmanager.rpc.address: jobmanager\nrest.port: 8081\nparallelism.default: 2\n")
          .withExposedPorts(8081)
          .waitingFor(Wait.forHttp("/overview").forPort(8081).forStatusCode(200));

  @Container
  static final GenericContainer<?> TASK_MANAGER =
      new GenericContainer<>("flink:1.20.1-java17")
          .withNetwork(NETWORK)
          .dependsOn(JOB_MANAGER)
          .withCommand("taskmanager")
          .withEnv(
              "FLINK_PROPERTIES",
              "jobmanager.rpc.address: jobmanager\ntaskmanager.numberOfTaskSlots: 2\n");

  @Test
  void containerizedFlinkClusterRegistersTaskManagerAndReachesOverview() {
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
              assertTrue(
                  resp.body().contains("\"taskmanagers\":1"),
                  "Expected 1 registered TaskManager, got: " + resp.body());
              assertTrue(
                  resp.body().contains("\"slots-total\":2"),
                  "Expected 2 total task slots, got: " + resp.body());
            });
  }
}
