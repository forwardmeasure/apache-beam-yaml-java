package org.apache.beam.sdk.extensions.yaml.frontend.io.kafka;

import java.io.IOException;
import java.io.Serializable;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Properties;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.coders.KvCoder;
import org.apache.beam.sdk.coders.NullableCoder;
import org.apache.beam.sdk.coders.StringUtf8Coder;
import org.apache.beam.sdk.io.BoundedSource;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.values.KV;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.joda.time.Instant;

/**
 * Pure-Java {@link BoundedSource} for deterministic offset-bounded Kafka reads backed directly by
 * {@link KafkaConsumer}.
 *
 * <p>Unlike {@code KafkaIO.readSourceDescriptors()} in Apache Beam 2.78.0 (whose {@code
 * withBounded()} is package-private, forcing {@code ReadFromKafkaDoFn$Unbounded} and breaking
 * classic {@code SparkRunner}), this source reports {@code IsBounded.BOUNDED} to every Beam runner:
 * {@code DirectRunner}, {@code FlinkRunner} (both batch and streaming modes), classic {@code
 * SparkRunner}, and {@code SparkStructuredStreamingRunner}.
 *
 * <p>For each partition range {@code [startOffset, stopOffset)}, {@code stopOffset} is
 * <strong>exclusive</strong>: only records with {@code startOffset <= offset < stopOffset} are
 * emitted. Termination is strictly offset-driven ({@code record.offset() >= stopOffset} or {@code
 * consumer.position(tp) >= stopOffset}, which also advances past compacted gaps and aborted
 * transaction control markers under {@code isolation.level=read_committed}). No wall-clock cutoffs
 * are used, no offsets are committed, and {@code consumer_config_updates} values are never logged
 * or included in exception messages.
 */
final class KafkaBoundedOffsetSource extends BoundedSource<KV<String, String>> {

  private static final long serialVersionUID = 1L;
  private static final long ESTIMATED_BYTES_PER_RECORD = 256L;
  private static final Duration POLL_INTERVAL = Duration.ofMillis(200);
  private static final KvCoder<String, String> OUTPUT_CODER =
      KvCoder.of(NullableCoder.of(StringUtf8Coder.of()), NullableCoder.of(StringUtf8Coder.of()));

  record PartitionRange(int partition, long startOffset, long stopOffset) implements Serializable {
    PartitionRange {
      if (partition < 0) {
        throw new IllegalArgumentException("Kafka partition must be >= 0: " + partition);
      }
      if (startOffset < 0L) {
        throw new IllegalArgumentException("Kafka startOffset must be >= 0: " + startOffset);
      }
      if (stopOffset < startOffset) {
        throw new IllegalArgumentException(
            "Kafka startOffset ("
                + startOffset
                + ") exceeds exclusive stopOffset ("
                + stopOffset
                + ") for partition "
                + partition);
      }
    }

    long length() {
      return stopOffset - startOffset;
    }
  }

  private final String bootstrapServers;
  private final String topic;
  private final ArrayList<PartitionRange> ranges;
  private final LinkedHashMap<String, String> consumerUpdates;

  KafkaBoundedOffsetSource(
      String bootstrapServers,
      String topic,
      List<PartitionRange> ranges,
      Map<String, String> consumerUpdates) {
    this.bootstrapServers = Objects.requireNonNull(bootstrapServers, "bootstrapServers");
    this.topic = Objects.requireNonNull(topic, "topic");
    this.ranges = new ArrayList<>(Objects.requireNonNull(ranges, "ranges"));
    this.consumerUpdates = new LinkedHashMap<>(Objects.requireNonNull(consumerUpdates, "updates"));
  }

  @Override
  public List<? extends BoundedSource<KV<String, String>>> split(
      long desiredBundleSizeBytes, PipelineOptions options) {
    if (ranges.size() <= 1) {
      return List.of(this);
    }
    List<KafkaBoundedOffsetSource> splits = new ArrayList<>(ranges.size());
    for (PartitionRange range : ranges) {
      splits.add(
          new KafkaBoundedOffsetSource(bootstrapServers, topic, List.of(range), consumerUpdates));
    }
    return splits;
  }

  @Override
  public long getEstimatedSizeBytes(PipelineOptions options) {
    long totalRecords = 0L;
    for (PartitionRange range : ranges) {
      totalRecords += range.length();
    }
    return Math.multiplyExact(
        Math.min(totalRecords, Long.MAX_VALUE / ESTIMATED_BYTES_PER_RECORD),
        ESTIMATED_BYTES_PER_RECORD);
  }

  @Override
  public BoundedReader<KV<String, String>> createReader(PipelineOptions options) {
    return new OffsetRangeReader(this);
  }

  @Override
  public Coder<KV<String, String>> getOutputCoder() {
    return OUTPUT_CODER;
  }

  @Override
  public void validate() {
    if (bootstrapServers.isBlank() || topic.isBlank()) {
      throw new IllegalArgumentException(
          "KafkaBoundedOffsetSource requires non-blank bootstrapServers and topic");
    }
  }

  private Properties buildConsumerProperties() {
    Properties props = new Properties();
    consumerUpdates.forEach(props::put);
    props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
    props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
    props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
    props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
    props.remove(ConsumerConfig.GROUP_ID_CONFIG);
    return props;
  }

  private static final class OffsetRangeReader extends BoundedReader<KV<String, String>> {
    private final KafkaBoundedOffsetSource source;
    private KafkaConsumer<String, String> consumer;
    private int rangeIndex = -1;
    private TopicPartition currentPartition;
    private PartitionRange currentRange;
    private Iterator<ConsumerRecord<String, String>> buffer = Collections.emptyIterator();
    private KV<String, String> current;
    private Instant currentTimestamp = Instant.EPOCH;
    private long consumedTotal;
    private final long totalLength;
    private boolean started;

    OffsetRangeReader(KafkaBoundedOffsetSource source) {
      this.source = source;
      long sum = 0L;
      for (PartitionRange r : source.ranges) {
        sum += r.length();
      }
      this.totalLength = sum;
    }

    @Override
    public BoundedSource<KV<String, String>> getCurrentSource() {
      return source;
    }

    @Override
    public boolean start() throws IOException {
      if (source.ranges.isEmpty() || totalLength == 0L) {
        return false;
      }
      consumer = new KafkaConsumer<>(source.buildConsumerProperties());
      started = true;
      return advance();
    }

    @Override
    public boolean advance() throws IOException {
      if (!started) {
        return false;
      }
      try {
        while (true) {
          while (buffer.hasNext()) {
            ConsumerRecord<String, String> record = buffer.next();
            if (record.offset() >= currentRange.stopOffset()) {
              // Reached exclusive stop offset for this partition; move to next range
              buffer = Collections.emptyIterator();
              currentRange = null;
              break;
            }
            current = KV.of(record.key(), record.value());
            currentTimestamp =
                record.timestamp() >= 0L ? new Instant(record.timestamp()) : Instant.EPOCH;
            consumedTotal++;
            return true;
          }

          if (currentRange == null) {
            if (!moveToNextRange()) {
              current = null;
              return false;
            }
            continue;
          }

          // Check position before polling so compacted gaps / read_committed control records
          // terminate cleanly once Kafka's consumer position reaches the exclusive stopOffset.
          if (consumer.position(currentPartition) >= currentRange.stopOffset()) {
            currentRange = null;
            continue;
          }

          ConsumerRecords<String, String> polled = consumer.poll(POLL_INTERVAL);
          buffer = polled.records(currentPartition).iterator();
        }
      } catch (RuntimeException ex) {
        throw new IOException(
            "Failed reading bounded offsets from Kafka topic '"
                + source.topic
                + "'"
                + (currentPartition == null ? "" : " partition " + currentPartition.partition()),
            ex);
      }
    }

    private boolean moveToNextRange() {
      while (++rangeIndex < source.ranges.size()) {
        PartitionRange candidate = source.ranges.get(rangeIndex);
        if (candidate.startOffset() >= candidate.stopOffset()) {
          continue;
        }
        currentRange = candidate;
        currentPartition = new TopicPartition(source.topic, candidate.partition());
        consumer.assign(List.of(currentPartition));
        consumer.seek(currentPartition, candidate.startOffset());
        buffer = Collections.emptyIterator();
        return true;
      }
      currentRange = null;
      currentPartition = null;
      return false;
    }

    @Override
    public KV<String, String> getCurrent() {
      if (current == null) {
        throw new NoSuchElementException("No current Kafka record");
      }
      return current;
    }

    @Override
    public Instant getCurrentTimestamp() {
      return currentTimestamp;
    }

    @Override
    public Double getFractionConsumed() {
      if (totalLength == 0L) {
        return 1.0;
      }
      return Math.min(1.0, consumedTotal / (double) totalLength);
    }

    @Override
    public void close() {
      started = false;
      if (consumer != null) {
        try {
          consumer.close();
        } finally {
          consumer = null;
        }
      }
    }
  }
}
