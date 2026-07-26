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

/**
 * MiniCluster test of the window step (U7): an event 20 s late updates its window, one beyond
 * window end plus 30 s of allowed lateness goes to the late output. The watermark generator
 * emits after every event (max event time - 10 s - 1 ms), so the result is deterministic.
 */
class ActivityWindowsTest {
  private static final long BASE = Instant.parse("2026-06-01T00:00:00Z").toEpochMilli();
  private static final long DELAY = 10_000;

  static ValidatedEvent event(String id, long seconds) {
    ValidatedEvent e = new ValidatedEvent();
    e.eventId = id;
    e.bookingId = "B-" + id;
    e.eventType = "booking_created";
    e.envelopeHash = "0".repeat(64);
    e.eventTimeMillis = BASE + seconds * 1000;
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

  @Test
  void lateWithinAllowedLatenessRefiresAndBeyondItGoesToTheLateOutput() throws Exception {
    JobConfig config = JobConfig.parse(new String[] {"--topic", "t", "--group", "g", "--jdbc-url", "jdbc:none"});
    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.setParallelism(1);
    DataStream<ValidatedEvent> events = env
        .fromData(List.of(event("a", 5), event("b", 40), event("x", 75), event("f", 50), event("c", 120),
            event("d", 20)), org.apache.flink.api.common.typeinfo.TypeInformation.of(ValidatedEvent.class))
        .assignTimestampsAndWatermarks(WatermarkStrategy.<ValidatedEvent>forGenerator(ctx -> new PerEventWatermarks())
            .withTimestampAssigner((e, ts) -> e.eventTimeMillis));
    SingleOutputStreamOperator<WindowCount> windows = ActivityWindows.apply(events, config);
    DataStream<String> out = windows.map(w -> "W " + (w.windowStartMillis - BASE) / 1000 + "s=" + w.eventCount)
        .union(windows.getSideOutput(ActivityWindows.LATE).map(e -> "L " + e.eventId));
    List<String> results = new ArrayList<>();
    out.executeAndCollect().forEachRemaining(results::add);
    results.sort(null);
    // x at 75 s moves the watermark to 64.999 s: window [0, 60) fires with a and b. f at 50 s is
    // 15 s behind, within its window's lateness (59.999 + 30 > 64.999), and re-fires it with 3.
    // c at 120 s moves the watermark to 109.999 s: [60, 120) fires with x, and d at 20 s is beyond
    // 59.999 + 30, so it goes to the late output. End of input fires [120, 180) with c.
    assertEquals(List.of("L d", "W 0s=2", "W 0s=3", "W 120s=1", "W 60s=1"), results);
  }
}
