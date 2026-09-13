package dc.srp.job;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.common.eventtime.WatermarkGenerator;
import org.apache.flink.api.common.eventtime.WatermarkOutput;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/**
 * MiniCluster test of the window step (U7): an event 20 s late updates its window, one beyond
 * window end plus 30 s of allowed lateness goes to the late output. The watermark generator
 * emits after every event (max event time - 10 s - 1 ms), so the result is deterministic.
 */
class ActivityWindowsTest {
  private static final long BASE = Instant.parse("2026-06-01T00:00:00Z").toEpochMilli();
  private static final long DELAY = 10_000;

  static ValidatedEvent event(String id, long seconds) {
    return eventAtMillis(id, seconds * 1000);
  }

  static ValidatedEvent eventAtMillis(String id, long millis) {
    ValidatedEvent e = new ValidatedEvent();
    e.eventId = id;
    e.bookingId = "B-" + id;
    e.eventType = "booking_created";
    e.envelopeHash = "0".repeat(64);
    e.eventTimeMillis = BASE + millis;
    return e;
  }

  static final class PerEventWatermarks implements WatermarkGenerator<ValidatedEvent> {
    private long max = Long.MIN_VALUE;

    @Override
    public void onEvent(ValidatedEvent e, long timestamp, WatermarkOutput output) {
      max = Math.max(max, timestamp);
      output.emitWatermark(new Watermark(max - DELAY - 1));
    }

    @Override
    public void onPeriodicEmit(WatermarkOutput output) {
      // watermarks follow each event instead
    }
  }

  /** Runs the window step over the events in order and returns its outputs, sorted. */
  static List<String> run(List<ValidatedEvent> input) throws Exception {
    JobConfig config = JobConfig.parse(new String[] {"--topic", "t", "--group", "g", "--jdbc-url", "jdbc:none"});
    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.setParallelism(1);
    DataStream<ValidatedEvent> events = env
        .fromData(input, org.apache.flink.api.common.typeinfo.TypeInformation.of(ValidatedEvent.class))
        .assignTimestampsAndWatermarks(WatermarkStrategy.<ValidatedEvent>forGenerator(ctx -> new PerEventWatermarks())
            .withTimestampAssigner((e, ts) -> e.eventTimeMillis));
    SingleOutputStreamOperator<WindowCount> windows = ActivityWindows.apply(events, config);
    DataStream<String> out = windows.map(w -> "W " + (w.windowStartMillis - BASE) / 1000 + "s=" + w.eventCount)
        .union(windows.getSideOutput(ActivityWindows.LATE).map(e -> "L " + e.eventId));
    List<String> results = new ArrayList<>();
    out.executeAndCollect().forEachRemaining(results::add);
    results.sort(null);
    return results;
  }

  /**
   * The lateness boundary. Window [0, 60 s) ends at maxTimestamp 59.999 s; with 30 s of allowed
   * lateness an element is late when the watermark is at or past 89.999 s. Event x at 100.000 s
   * moves the watermark to exactly 89.999 s (100 000 - 10 000 - 1 ms); at 99.999 s it moves it to
   * 1 ms below. Event d at 20 s then arrives. Each case runs with and without an earlier event a
   * in the same window, so the window has and has not already fired.
   */
  @ParameterizedTest(name = "x at {0} ms, with a first: {1}")
  @CsvSource(delimiter = ';', value = {
      "100000; true;  L d, W 0s=1, W 60s=1",
      "100000; false; L d, W 60s=1",
      "99999;  true;  W 0s=1, W 0s=2, W 60s=1",
      "99999;  false; W 0s=1, W 60s=1"})
  void latenessBoundaryIsWatermarkEqualToMaxTimestampPlusLateness(long xMillis, boolean withA, String expected)
      throws Exception {
    List<ValidatedEvent> input = new ArrayList<>();
    if (withA) {
      input.add(event("a", 5));
    }
    input.add(eventAtMillis("x", xMillis));
    input.add(event("d", 20));
    assertEquals(List.of(expected.split(", ")), run(input));
  }

  @Test
  void lateWithinAllowedLatenessRefiresAndBeyondItGoesToTheLateOutput() throws Exception {
    List<String> results = run(List.of(event("a", 5), event("b", 40), event("x", 75), event("f", 50),
        event("c", 120), event("d", 20)));
    // x at 75 s moves the watermark to 64.999 s: window [0, 60) fires with a and b. f at 50 s is
    // 15 s behind, within its window's lateness (59.999 + 30 > 64.999), and re-fires it with 3.
    // c at 120 s moves the watermark to 109.999 s: [60, 120) fires with x, and d at 20 s is beyond
    // 59.999 + 30, so it goes to the late output. End of input fires [120, 180) with c.
    assertEquals(List.of("L d", "W 0s=2", "W 0s=3", "W 120s=1", "W 60s=1"), results);
  }
}
