package org.apache.beam.sdk.extensions.yaml.frontend.io.kafka;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.beam.sdk.Pipeline;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.NodeBinding;
import org.apache.beam.sdk.extensions.yaml.frontend.compiler.SchemaConverter;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.BindingDescriptor;
import org.apache.beam.sdk.extensions.yaml.frontend.planning.PlannedNode;
import org.apache.beam.sdk.io.kafka.KafkaIO;
import org.apache.beam.sdk.schemas.Schema;
import org.apache.beam.sdk.transforms.DoFn;
import org.apache.beam.sdk.transforms.ParDo;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.PCollection;
import org.apache.beam.sdk.values.Row;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

/**
 * Pure-Java bindings for {@code ReadFromKafka} and {@code WriteToKafka} backed directly by Apache
 * Beam {@link KafkaIO}.
 *
 * <p>Requires {@code beam-yaml-bindings-kafka} on the classpath only when Kafka transforms are
 * used. No custom Kafka client implementation is introduced.
 */
public final class KafkaBindings {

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
        if (cfg.has("max_read_time") && !cfg.get("max_read_time").asText("").isBlank()) {
          read =
              read.withMaxReadTime(
                  org.apache.beam.sdk.extensions.yaml.frontend.compiler.CoreBindings.parseDuration(
                      cfg.get("max_read_time").asText()));
        }

        Schema outSchema = SchemaConverter.toBeamSchema(node.outputs().get("main").schema());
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
