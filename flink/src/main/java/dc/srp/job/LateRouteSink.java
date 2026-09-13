package dc.srp.job;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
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
    long size = config.windowSizeMs;
    return new JdbcSinkWriter<>(new JdbcWriter(config, ms -> { })) {
      @Override
      void write(ValidatedEvent e, Connection c) throws SQLException {
        try (PreparedStatement st = c.prepareStatement(INSERT)) {
          st.setString(1, e.eventId);
          st.setString(2, e.envelopeHash);
          st.setString(3, e.bookingId);
          st.setTimestamp(4, new Timestamp(e.eventTimeMillis));
          st.setTimestamp(5, new Timestamp(e.eventTimeMillis - Math.floorMod(e.eventTimeMillis, size)));
          st.executeUpdate();
        }
      }
    };
  }
}
