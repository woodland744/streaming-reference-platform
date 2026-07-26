package dc.srp.job;

import java.io.IOException;
import java.sql.PreparedStatement;
import java.sql.Timestamp;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;

/** Inserts events beyond allowed lateness into the durable late route, once per event (R10). */
public class LateRouteSink implements Sink<ValidatedEvent> {
  private static final long serialVersionUID = 1L;
  private static final String INSERT =
      "INSERT INTO ingest.late_route (event_id, envelope_hash, booking_id, event_time, window_start) "
      + "VALUES (?, ?, ?, ?, ?) ON CONFLICT (event_id, envelope_hash) DO NOTHING";
  private final JobConfig config;

  public LateRouteSink(JobConfig config) {
    this.config = config;
  }

  @Override
  public SinkWriter<ValidatedEvent> createWriter(WriterInitContext context) {
    JdbcWriter jdbc = new JdbcWriter(config, ms -> { });
    long size = config.windowSizeMs;
    return new SinkWriter<>() {
      @Override
      public void write(ValidatedEvent e, Context ctx) throws IOException {
        jdbc.inTransaction(c -> {
          try (PreparedStatement st = c.prepareStatement(INSERT)) {
            st.setString(1, e.eventId);
            st.setString(2, e.envelopeHash);
            st.setString(3, e.bookingId);
            st.setTimestamp(4, new Timestamp(e.eventTimeMillis));
            st.setTimestamp(5, new Timestamp(e.eventTimeMillis - Math.floorMod(e.eventTimeMillis, size)));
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
