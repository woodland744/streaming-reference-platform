package dc.srp.job;

import java.time.Duration;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.RestartStrategyOptions;
import java.util.HashMap;
import java.util.Map;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.KafkaSourceBuilder;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The booking ingestion job (U7, F1, KTD6, KTD7): Kafka source with per-partition event time,
 * the ledger sink in its own chain, and provisional windows with a durable late route.
 */
public final class BookingJob {
  private static final Logger LOG = LoggerFactory.getLogger(BookingJob.class);

  private BookingJob() {}

  private static Map<TopicPartition, Long> partitions(JobConfig config, String spec) {
    Map<TopicPartition, Long> out = new HashMap<>();
    JobConfig.offsets(spec).forEach((p, o) -> out.put(new TopicPartition(config.topic, p), o));
    return out;
  }

  public static void main(String[] args) throws Exception {
    JobConfig config = JobConfig.parse(args);
    LOG.info("booking job configuration: {}", config.describe());

    Configuration conf = new Configuration();
    // Bounded restarts (KTD50): an outage of a few minutes recovers, but a record that fails
    // every time (a statement timeout, 57014, is not transient) fails the job visibly after 30
    // failures in 10 minutes instead of restarting forever.
    conf.set(RestartStrategyOptions.RESTART_STRATEGY, "failure-rate");
    conf.set(RestartStrategyOptions.RESTART_STRATEGY_FAILURE_RATE_MAX_FAILURES_PER_INTERVAL, 30);
    conf.set(RestartStrategyOptions.RESTART_STRATEGY_FAILURE_RATE_FAILURE_RATE_INTERVAL, Duration.ofMinutes(10));
    conf.set(RestartStrategyOptions.RESTART_STRATEGY_FAILURE_RATE_DELAY, Duration.ofSeconds(10));
    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment(conf);
    env.setParallelism(1);
    env.enableCheckpointing(config.checkpointIntervalMs);

    KafkaSourceBuilder<ValidatedEvent> builder = KafkaSource.<ValidatedEvent>builder()
        .setBootstrapServers(config.bootstrap)
        .setTopics(config.topic)
        .setGroupId(config.groupId)
        .setDeserializer(new ValidatingDeserializer());
    if (config.replayId != null) {
      // Replay (R11, KTD48): exactly the recorded range, then the job finishes.
      builder.setStartingOffsets(OffsetsInitializer.offsets(partitions(config, config.startOffsets)))
          .setBounded(OffsetsInitializer.offsets(partitions(config, config.stopOffsets)));
    } else {
      builder.setStartingOffsets(OffsetsInitializer.committedOffsets(OffsetResetStrategy.EARLIEST));
    }
    KafkaSource<ValidatedEvent> source = builder.build();
    WatermarkStrategy<ValidatedEvent> watermarks = WatermarkStrategy
        .<ValidatedEvent>forBoundedOutOfOrderness(Duration.ofMillis(config.watermarkDelayMs))
        .withTimestampAssigner((e, kafkaTimestamp) -> e.eventTimeMillis)
        .withIdleness(Duration.ofMillis(config.idleTimeoutMs));
    DataStream<ValidatedEvent> events = env.fromSource(source, watermarks, "booking-events").uid("booking-events");

    // A blocked sink shows as backpressure on the source task, not inside one chained task.
    events.sinkTo(new LedgerSink(config)).name("ledger-sink").uid("ledger-sink").disableChaining();
    if (config.replayId != null) {
      // A replay re-applies the ledger only; provisional windows and the late route are not
      // replayed, because late classification depends on read order (KTD36).
      env.execute("booking-replay " + config.replayId);
      return;
    }

    SingleOutputStreamOperator<WindowCount> windows =
        ActivityWindows.apply(events.filter(ValidatedEvent::accepted).name("contract-accepted"), config);
    windows.sinkTo(new WindowSink(config)).name("window-sink").uid("window-sink");
    windows.getSideOutput(ActivityWindows.LATE).sinkTo(new LateRouteSink(config)).name("late-route-sink")
        .uid("late-route-sink");

    env.execute("booking-ingestion " + config.topic);
  }
}
