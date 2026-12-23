package org.apache.beam.sdk.extensions.yaml.frontend.io.kafka;

import com.fasterxml.jackson.databind.JsonNode;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.regex.Pattern;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.coders.RowCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.CoreBindings;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.NodeBinding;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.SchemaConverter;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.BindingDescriptor;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.PlannedNode;
import org.apache.beam.sdk.io.kafka.KafkaIO;
import org.apache.beam.sdk.io.kafka.KafkaRecord;
import org.apache.beam.sdk.io.kafka.KafkaSourceDescriptor;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.transforms.Create;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.Row;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

/**
 * Pure-Java bindings for {@code ReadFromKafka} and {@code WriteToKafka} backed directly by Apache
 * Beam {@link KafkaIO}.
 *
 * <p>Requires {@code beam-yaml-bindings-kafka} on the classpath only when Kafka transforms are
 * used. No custom Kafka client implementation is introduced.
 *
 * <p>In addition to the default unbounded / {@code max_num_records} / {@code max_read_time} modes
 * on {@link KafkaIO.Read}, {@code ReadFromKafka} supports deterministic offset-bounded reading via
 * {@link KafkaIO#readSourceDescriptors()} and {@link KafkaSourceDescriptor} (where {@code
 * stopReadOffset} is <strong>exclusive</strong> — only records with offset {@code < stopOffset} are
 * emitted):
 *
 * <ul>
 *   <li>{@code bounded_to_latest_offsets: true} — snapshots topic partitions, beginning offsets
 *       (respecting {@code auto_offset_reset: earliest | latest}), and end offsets (respecting
 *       {@code isolation.level} in {@code consumer_config_updates}) at compile/snapshot time.
 *   <li>{@code stop_offsets} (map of partition id string to non-negative exclusive end offset,
 *       covering every partition of the topic) with optional {@code start_offsets} (defaulting to
 *       each partition's beginning offset).
 * </ul>
 *
 * <p>{@code bounded_to_latest_offsets: true} and {@code stop_offsets} are mutually exclusive. If
 * every partition has {@code startOffset == stopOffset}, an empty bounded {@link PCollection} of
 * {@link Row} with the output schema is emitted and the pipeline terminates cleanly.
 *
 * <p>Values in {@code consumer_config_updates} are never logged or included in exception messages.
 */
public final class KafkaBindings {

  private static final Pattern PARTITION_KEY = Pattern.compile("^(0|[1-9][0-9]*)$");
  private static final Duration METADATA_TIMEOUT = Duration.ofSeconds(30);

  private KafkaBindings() {}

  public static Map<String, NodeBinding> all() {
    Map<String, NodeBinding> map = new LinkedHashMap<>();
    NodeBinding read = readFromKafka();
    NodeBinding write = writeToKafka();
    map.put(read.descriptor().yamlType(), read);
    map.put(write.descriptor().yamlType(), write);
    return map;
  }

  public static NodeBinding readFromKafka() {
    BindingDescriptor desc =
        new BindingDescriptor(
            "ReadFromKafka", "beam-yaml.kafka.read", "1.0.0", true, false, true, "sdk");
    return new NodeBinding() {
      @Override
      public BindingDescriptor descriptor() {
        return desc;
      }

      @Override
      public Map<String, PCollection<Row>> apply(
          Pipeline pipeline, PlannedNode node, Map<String, PCollection<Row>> inputs) {
        JsonNode cfg = node.config();
        String bootstrap = cfg.path("bootstrap_servers").asText("");
        String topic = cfg.path("topic").asText("");
        if (bootstrap.isBlank() || topic.isBlank()) {
          throw new IllegalArgumentException(
              "ReadFromKafka requires non-blank 'bootstrap_servers' and 'topic' at "
                  + node.nodeId());
        }
        String autoOffset = cfg.path("auto_offset_reset").asText("earliest");

        Map<String, Object> consumerUpdates = new HashMap<>();
        consumerUpdates.put("auto.offset.reset", autoOffset);
        if (cfg.has("consumer_config_updates") && cfg.get("consumer_config_updates").isObject()) {
          Iterator<Map.Entry<String, JsonNode>> it =
              cfg.get("consumer_config_updates").properties().iterator();
          while (it.hasNext()) {
            Map.Entry<String, JsonNode> e = it.next();
            consumerUpdates.put(e.getKey(), e.getValue().asText());
          }
        }

        boolean boundedToLatest = parseBoundedToLatest(cfg, node.nodeId());
        Map<Integer, Long> stopOffsets = parseOffsetMap(cfg, "stop_offsets", node.nodeId());
        Map<Integer, Long> startOffsets = parseOffsetMap(cfg, "start_offsets", node.nodeId());

        if (boundedToLatest && stopOffsets != null) {
          throw new IllegalArgumentException(
              "ReadFromKafka cannot combine 'bounded_to_latest_offsets: true' with 'stop_offsets'"
                  + " at "
                  + node.nodeId());
        }
        if (startOffsets != null && stopOffsets == null) {
          throw new IllegalArgumentException(
              "ReadFromKafka 'start_offsets' requires 'stop_offsets' at " + node.nodeId());
        }

        boolean offsetBounded = boundedToLatest || stopOffsets != null;
        boolean hasMaxNumRecords =
            cfg.has("max_num_records") && !cfg.get("max_num_records").isNull();
        boolean hasMaxReadTime =
            cfg.has("max_read_time") && !cfg.get("max_read_time").asText("").isBlank();
        if (offsetBounded && (hasMaxNumRecords || hasMaxReadTime)) {
          throw new IllegalArgumentException(
              "ReadFromKafka cannot combine offset-bounded mode ('bounded_to_latest_offsets' or"
                  + " 'stop_offsets') with 'max_num_records' or 'max_read_time' at "
                  + node.nodeId());
        }

        Schema outSchema = SchemaConverter.toBeamSchema(node.outputs().get("main").schema());
        if (offsetBounded) {
          String effectiveAutoOffset =
              String.valueOf(consumerUpdates.getOrDefault("auto.offset.reset", autoOffset))
                  .toLowerCase(Locale.ROOT);
          if (boundedToLatest
              && !"earliest".equals(effectiveAutoOffset)
              && !"latest".equals(effectiveAutoOffset)) {
            throw new IllegalArgumentException(
                "ReadFromKafka 'auto_offset_reset' must be 'earliest' or 'latest' when"
                    + " 'bounded_to_latest_offsets: true' at "
                    + node.nodeId());
          }
          List<KafkaSourceDescriptor> descriptors =
              buildBoundedDescriptors(
                  bootstrap,
                  topic,
                  consumerUpdates,
                  boundedToLatest,
                  effectiveAutoOffset,
                  startOffsets,
                  stopOffsets,
                  node.nodeId());
          if (descriptors.isEmpty()) {
            PCollection<Row> empty =
                pipeline
                    .apply(node.beamLabel() + "/Empty", Create.empty(RowCoder.of(outSchema)))
                    .setRowSchema(outSchema);
            return Map.of("main", empty);
          }
          KafkaIO.ReadSourceDescriptors<String, String> readDescriptors =
              KafkaIO.<String, String>readSourceDescriptors()
                  .withBootstrapServers(bootstrap)
                  .withKeyDeserializer(StringDeserializer.class)
                  .withValueDeserializer(StringDeserializer.class)
                  .withConsumerConfigUpdates(consumerUpdates);
          PCollection<Row> rows =
              pipeline
                  .apply(node.beamLabel() + "/SourceDescriptors", Create.of(descriptors))
                  .apply(node.beamLabel() + "/KafkaRead", readDescriptors)
                  .apply(node.beamLabel() + "/ToRow", ParDo.of(new KafkaRecordToRowDoFn(outSchema)))
                  .setRowSchema(outSchema);
          return Map.of("main", rows);
        }

        KafkaIO.Read<String, String> read =
            KafkaIO.<String, String>read()
                .withBootstrapServers(bootstrap)
                .withTopic(topic)
                .withKeyDeserializer(StringDeserializer.class)
                .withValueDeserializer(StringDeserializer.class)
                .withConsumerConfigUpdates(consumerUpdates);

        if (cfg.has("max_num_records") && cfg.get("max_num_records").canConvertToLong()) {
          read = read.withMaxNumRecords(cfg.get("max_num_records").longValue());
        }
        if (hasMaxReadTime) {
          read =
              read.withMaxReadTime(CoreBindings.parseDuration(cfg.get("max_read_time").asText()));
        }

        PCollection<Row> rows =
            pipeline
                .apply(node.beamLabel() + "/KafkaRead", read.withoutMetadata())
                .apply(node.beamLabel() + "/ToRow", ParDo.of(new KvToRowDoFn(outSchema)))
                .setRowSchema(outSchema);
        return Map.of("main", rows);
      }
    };
  }

  public static NodeBinding writeToKafka() {
    BindingDescriptor desc =
        new BindingDescriptor(
            "WriteToKafka", "beam-yaml.kafka.write", "1.0.0", false, true, true, "sdk");
    return new NodeBinding() {
      @Override
      public BindingDescriptor descriptor() {
        return desc;
      }

      @Override
      public Map<String, PCollection<Row>> apply(
          Pipeline pipeline, PlannedNode node, Map<String, PCollection<Row>> inputs) {
        JsonNode cfg = node.config();
        String bootstrap = cfg.path("bootstrap_servers").asText("");
        String topic = cfg.path("topic").asText("");
        if (bootstrap.isBlank() || topic.isBlank()) {
          throw new IllegalArgumentException(
              "WriteToKafka requires non-blank 'bootstrap_servers' and 'topic' at "
                  + node.nodeId());
        }
        PCollection<Row> in = inputs.values().iterator().next();

        PCollection<KV<String, String>> kvs =
            in.apply(node.beamLabel() + "/ToKV", ParDo.of(new RowToKvDoFn()))
                .setCoder(KvCoder.of(StringUtf8Coder.of(), StringUtf8Coder.of()));

        kvs.apply(
            node.beamLabel() + "/KafkaWrite",
            KafkaIO.<String, String>write()
                .withBootstrapServers(bootstrap)
                .withTopic(topic)
                .withKeySerializer(StringSerializer.class)
                .withValueSerializer(StringSerializer.class));
        return Map.of();
      }
    };
  }

  private static boolean parseBoundedToLatest(JsonNode cfg, String nodeId) {
    if (!cfg.has("bounded_to_latest_offsets") || cfg.get("bounded_to_latest_offsets").isNull()) {
      return false;
    }
    JsonNode flag = cfg.get("bounded_to_latest_offsets");
    if (!flag.isBoolean()) {
      throw new IllegalArgumentException(
          "ReadFromKafka 'bounded_to_latest_offsets' must be a boolean at " + nodeId);
    }
    return flag.booleanValue();
  }

  private static Map<Integer, Long> parseOffsetMap(JsonNode cfg, String fieldName, String nodeId) {
    if (!cfg.has(fieldName) || cfg.get(fieldName).isNull()) {
      return null;
    }
    JsonNode mapNode = cfg.get(fieldName);
    if (!mapNode.isObject()) {
      throw new IllegalArgumentException(
          "ReadFromKafka '"
              + fieldName
              + "' must be an object mapping partition id strings to non-negative offsets at "
              + nodeId);
    }
    if (mapNode.isEmpty()) {
      throw new IllegalArgumentException(
          "ReadFromKafka '" + fieldName + "' must not be empty at " + nodeId);
    }
    Map<Integer, Long> parsed = new TreeMap<>();
    Iterator<Map.Entry<String, JsonNode>> it = mapNode.properties().iterator();
    while (it.hasNext()) {
      Map.Entry<String, JsonNode> entry = it.next();
      String key = entry.getKey();
      if (!PARTITION_KEY.matcher(key).matches()) {
        throw new IllegalArgumentException(
            "ReadFromKafka '"
                + fieldName
                + "' contains invalid non-integer or negative partition key '"
                + key
                + "' at "
                + nodeId);
      }
      int partition;
      try {
        partition = Integer.parseInt(key);
      } catch (NumberFormatException e) {
        throw new IllegalArgumentException(
            "ReadFromKafka '"
                + fieldName
                + "' partition key '"
                + key
                + "' overflows int32 at "
                + nodeId,
            e);
      }
      JsonNode value = entry.getValue();
      if (!value.isIntegralNumber() || !value.canConvertToLong()) {
        throw new IllegalArgumentException(
            "ReadFromKafka '"
                + fieldName
                + "' offset for partition '"
                + partition
                + "' must be an integer offset at "
                + nodeId);
      }
      long offset = value.longValue();
      if (offset < 0L) {
        throw new IllegalArgumentException(
            "ReadFromKafka '"
                + fieldName
                + "' offset for partition '"
                + partition
                + "' must be >= 0 (got "
                + offset
                + "; note 'stop_offsets' values are exclusive) at "
                + nodeId);
      }
      parsed.put(partition, offset);
    }
    return parsed;
  }

  private static List<KafkaSourceDescriptor> buildBoundedDescriptors(
      String bootstrap,
      String topic,
      Map<String, Object> consumerUpdates,
      boolean boundedToLatest,
      String effectiveAutoOffset,
      Map<Integer, Long> startOffsets,
      Map<Integer, Long> stopOffsets,
      String nodeId) {
    List<String> bootstrapServers =
        Arrays.stream(bootstrap.split(",")).map(String::trim).filter(s -> !s.isEmpty()).toList();

    Properties props = new Properties();
    consumerUpdates.forEach(props::put);
    props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
    props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
    props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
    props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
    props.remove(ConsumerConfig.GROUP_ID_CONFIG);

    List<TopicPartition> partitions = new ArrayList<>();
    Set<Integer> topicPartitionIds = new TreeSet<>();
    Map<TopicPartition, Long> resolvedStarts = new HashMap<>();
    Map<TopicPartition, Long> resolvedStops = new HashMap<>();

    try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
      List<PartitionInfo> partitionInfos = consumer.partitionsFor(topic, METADATA_TIMEOUT);
      if (partitionInfos == null || partitionInfos.isEmpty()) {
        throw new IllegalArgumentException(
            "ReadFromKafka found no partitions for topic '" + topic + "' at " + nodeId);
      }
      partitionInfos.stream()
          .sorted(Comparator.comparingInt(PartitionInfo::partition))
          .forEach(
              info -> {
                partitions.add(new TopicPartition(topic, info.partition()));
                topicPartitionIds.add(info.partition());
              });

      if (boundedToLatest) {
        Map<TopicPartition, Long> endOffsets = consumer.endOffsets(partitions, METADATA_TIMEOUT);
        Map<TopicPartition, Long> beginOffsets =
            "latest".equals(effectiveAutoOffset)
                ? endOffsets
                : consumer.beginningOffsets(partitions, METADATA_TIMEOUT);
        for (TopicPartition tp : partitions) {
          resolvedStarts.put(tp, beginOffsets.getOrDefault(tp, 0L));
          resolvedStops.put(tp, endOffsets.getOrDefault(tp, 0L));
        }
      } else {
        validateStopOffsetPartitions(topic, topicPartitionIds, stopOffsets, nodeId);
        if (startOffsets != null) {
          Set<Integer> unknownStarts = new TreeSet<>(startOffsets.keySet());
          unknownStarts.removeAll(topicPartitionIds);
          if (!unknownStarts.isEmpty()) {
            throw new IllegalArgumentException(
                "ReadFromKafka 'start_offsets' references unknown partition(s) "
                    + unknownStarts
                    + " for topic '"
                    + topic
                    + "' at "
                    + nodeId);
          }
        }
        List<TopicPartition> missingStartPartitions = new ArrayList<>();
        for (TopicPartition tp : partitions) {
          if (startOffsets == null || !startOffsets.containsKey(tp.partition())) {
            missingStartPartitions.add(tp);
          }
        }
        Map<TopicPartition, Long> beginOffsets =
            missingStartPartitions.isEmpty()
                ? Map.of()
                : consumer.beginningOffsets(missingStartPartitions, METADATA_TIMEOUT);
        for (TopicPartition tp : partitions) {
          long start =
              startOffsets != null && startOffsets.containsKey(tp.partition())
                  ? startOffsets.get(tp.partition())
                  : beginOffsets.getOrDefault(tp, 0L);
          resolvedStarts.put(tp, start);
          resolvedStops.put(tp, stopOffsets.get(tp.partition()));
        }
      }
    }

    List<KafkaSourceDescriptor> descriptors = new ArrayList<>();
    for (TopicPartition tp : partitions) {
      long start = resolvedStarts.get(tp);
      long stop = resolvedStops.get(tp);
      if (start > stop) {
        throw new IllegalArgumentException(
            "ReadFromKafka start offset ("
                + start
                + ") exceeds exclusive stop offset ("
                + stop
                + ") for topic '"
                + topic
                + "' partition "
                + tp.partition()
                + " at "
                + nodeId);
      }
      if (start < stop) {
        descriptors.add(KafkaSourceDescriptor.of(tp, start, null, stop, null, bootstrapServers));
      }
    }
    return descriptors;
  }

  private static void validateStopOffsetPartitions(
      String topic, Set<Integer> topicPartitionIds, Map<Integer, Long> stopOffsets, String nodeId) {
    Set<Integer> unknown = new TreeSet<>(stopOffsets.keySet());
    unknown.removeAll(topicPartitionIds);
    if (!unknown.isEmpty()) {
      throw new IllegalArgumentException(
          "ReadFromKafka 'stop_offsets' (exclusive end offsets) references unknown partition(s) "
              + unknown
              + " for topic '"
              + topic
              + "' at "
              + nodeId);
    }
    Set<Integer> missing = new TreeSet<>(topicPartitionIds);
    missing.removeAll(stopOffsets.keySet());
    if (!missing.isEmpty()) {
      throw new IllegalArgumentException(
          "ReadFromKafka 'stop_offsets' (exclusive end offsets) is missing partition(s) "
              + missing
              + " for topic '"
              + topic
              + "' at "
              + nodeId);
    }
  }

  private static final class KafkaRecordToRowDoFn extends DoFn<KafkaRecord<String, String>, Row> {
    private final Schema outSchema;

    KafkaRecordToRowDoFn(Schema outSchema) {
      this.outSchema = outSchema;
    }

    @ProcessElement
    public void process(@Element KafkaRecord<String, String> record, OutputReceiver<Row> out) {
      KV<String, String> kv = record.getKV();
      out.output(Row.withSchema(outSchema).addValues(kv.getKey(), kv.getValue()).build());
    }
  }

  private static final class KvToRowDoFn extends DoFn<KV<String, String>, Row> {
    private final Schema outSchema;

    KvToRowDoFn(Schema outSchema) {
      this.outSchema = outSchema;
    }

    @ProcessElement
    public void process(@Element KV<String, String> kv, OutputReceiver<Row> out) {
      out.output(Row.withSchema(outSchema).addValues(kv.getKey(), kv.getValue()).build());
    }
  }

  private static final class RowToKvDoFn extends DoFn<Row, KV<String, String>> {
    @ProcessElement
    public void process(@Element Row row, OutputReceiver<KV<String, String>> out) {
      Object keyObj = row.getSchema().hasField("key") ? row.getValue("key") : null;
      Object valObj = row.getSchema().hasField("value") ? row.getValue("value") : null;
      String key = keyObj == null ? "" : keyObj.toString();
      String val = valObj == null ? row.toString() : valObj.toString();
      out.output(KV.of(key, val));
    }
  }
}
