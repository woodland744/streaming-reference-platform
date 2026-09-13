package dc.srp.job;

import java.time.Duration;
import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

/**
 * One-minute event-time activity windows per event type, with allowed lateness (R9, KTD6).
 * An element whose window's last timestamp plus the allowed lateness is at or before the
 * watermark goes to the late side output (R10, KTD36); a later element within the lateness
 * re-fires its window with the updated count. Window results are provisional.
 */
public final class ActivityWindows {
  public static final OutputTag<ValidatedEvent> LATE =
      new OutputTag<>("late", TypeInformation.of(ValidatedEvent.class));

  private ActivityWindows() {}

  /** Returns the window counts; the late events are its side output LATE. */
  public static SingleOutputStreamOperator<WindowCount> apply(DataStream<ValidatedEvent> accepted, JobConfig config) {
    return accepted
        .keyBy(e -> e.eventType)
        .window(TumblingEventTimeWindows.of(Duration.ofMillis(config.windowSizeMs)))
        .allowedLateness(Duration.ofMillis(config.allowedLatenessMs))
        .sideOutputLateData(LATE)
        .aggregate(new Count(), new Emit())
        .name("activity-windows");
  }

  static final class Count implements AggregateFunction<ValidatedEvent, Long, Long> {
    private static final long serialVersionUID = 1L;

    @Override
    public Long createAccumulator() {
      return 0L;
    }

    @Override
    public Long add(ValidatedEvent value, Long acc) {
      return acc + 1;
    }

    @Override
    public Long getResult(Long acc) {
      return acc;
    }

    @Override
    public Long merge(Long a, Long b) {
      return a + b;
    }
  }

  static final class Emit extends ProcessWindowFunction<Long, WindowCount, String, TimeWindow> {
    private static final long serialVersionUID = 1L;

    @Override
    public void process(String key, Context context, Iterable<Long> counts, Collector<WindowCount> out) {
      TimeWindow w = context.window();
      out.collect(new WindowCount(w.getStart(), w.getEnd(), key, counts.iterator().next()));
    }
  }
}
