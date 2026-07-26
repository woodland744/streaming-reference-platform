package dc.srp.job;

import java.time.Duration;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The booking ingestion job (U7, F1, KTD6, KTD7): Kafka source with per-partition event time,
 * the ledger sink in its own chain, and provisional windows with a durable late route.
 */
public final class BookingJob {
  private static final Logger LOG = LoggerFactory.getLogger(BookingJob.class);

  private BookingJob() {}

  public static void main(String[] args) throws Exception {
    JobConfig config = JobConfig.parse(args);
    LOG.info("booking job configuration: {}", config.describe());

    Configuration conf = new Configuration();
    conf.set(RestartStrategyOptions.RESTART_STRATEGY, "fixed-delay");
    conf.set(RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_ATTEMPTS, Integer.MAX_VALUE);
    conf.set(RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_DELAY, Duration.ofSeconds(5));
    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment(conf);
    env.setParallelism(1);
    env.enableCheckpointing(config.checkpointIntervalMs);

    KafkaSource<ValidatedEvent> source = KafkaSource.<ValidatedEvent>builder()
        .setBootstrapServers(config.bootstrap)
        .setTopics(config.topic)
        .setGroupId(config.groupId)
        .setStartingOffsets(OffsetsInitializer.committedOffsets(OffsetResetStrategy.EARLIEST))
        .setDeserializer(new ValidatingDeserializer())
        .build();
    WatermarkStrategy<ValidatedEvent> watermarks = WatermarkStrategy
        .<ValidatedEvent>forBoundedOutOfOrderness(Duration.ofMillis(config.watermarkDelayMs))
        .withTimestampAssigner((e, kafkaTimestamp) -> e.eventTimeMillis)
        .withIdleness(Duration.ofMillis(config.idleTimeoutMs));
    DataStream<ValidatedEvent> events = env.fromSource(source, watermarks, "booking-events").uid("booking-events");

    // A blocked sink shows as backpressure on the source task, not inside one chained task.
    events.sinkTo(new LedgerSink(config)).name("ledger-sink").uid("ledger-sink").disableChaining();

    SingleOutputStreamOperator<WindowCount> windows =
        ActivityWindows.apply(events.filter(ValidatedEvent::accepted).name("contract-accepted"), config);
    windows.sinkTo(new WindowSink(config)).name("window-sink").uid("window-sink");
    windows.getSideOutput(ActivityWindows.LATE).sinkTo(new LateRouteSink(config)).name("late-route-sink")
        .uid("late-route-sink");

    env.execute("booking-ingestion " + config.topic);
  }
}
