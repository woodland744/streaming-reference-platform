package dc.srp.job;

import java.io.IOException;
import java.sql.PreparedStatement;
import java.sql.Timestamp;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;

/** Upserts provisional window counts by (window_start, window_key) (KTD6). */
public class WindowSink implements Sink<WindowCount> {
  private static final long serialVersionUID = 1L;
  private static final String UPSERT =
      "INSERT INTO ingest.window_provisional (window_start, window_end, window_key, event_count) VALUES (?, ?, ?, ?) "
      + "ON CONFLICT (window_start, window_key) DO UPDATE SET event_count = excluded.event_count, "
      + "window_end = excluded.window_end, updated_at = clock_timestamp()";
  private final JobConfig config;

  public WindowSink(JobConfig config) {
    this.config = config;
  }

  @Override
  public SinkWriter<WindowCount> createWriter(WriterInitContext context) {
    JdbcWriter jdbc = new JdbcWriter(config, ms -> { });
    return new SinkWriter<>() {
      @Override
      public void write(WindowCount w, Context ctx) throws IOException {
        jdbc.inTransaction(c -> {
          try (PreparedStatement st = c.prepareStatement(UPSERT)) {
            st.setTimestamp(1, new Timestamp(w.windowStartMillis));
            st.setTimestamp(2, new Timestamp(w.windowEndMillis));
            st.setString(3, w.windowKey);
            st.setLong(4, w.eventCount);
            st.executeUpdate();
          }
        });
      }

      @Override
      public void flush(boolean endOfInput) {
        // every write has already committed
      }

      @Override
      public void close() {
        jdbc.close();
      }
    };
  }
}
