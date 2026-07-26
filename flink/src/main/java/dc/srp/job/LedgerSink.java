package dc.srp.job;

import java.io.IOException;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;
import org.apache.flink.metrics.Counter;

/**
 * The ledger sink (KTD3, KTD6): one database transaction per event through ingest.apply_event
 * or ingest.reject_contract. Each write commits before the next, so flush() before a checkpoint
 * has nothing pending; at-least-once delivery is safe because the function is idempotent.
 */
public class LedgerSink implements Sink<ValidatedEvent> {
  private static final long serialVersionUID = 1L;
  private final JobConfig config;

  public LedgerSink(JobConfig config) {
    this.config = config;
  }

  @Override
  public SinkWriter<ValidatedEvent> createWriter(WriterInitContext context) {
    Counter retries = context.metricGroup().counter("ledgerRetries");
    Counter applied = context.metricGroup().counter("ledgerWrites");
    return new Writer(new JdbcWriter(config, ms -> retries.inc()), applied);
  }

  static final class Writer implements SinkWriter<ValidatedEvent> {
    private static final String APPLY =
        "SELECT outcome FROM ingest.apply_event(?, ?, ?, ?::jsonb, 'stream', ?, ?)";
    private static final String REJECT =
        "SELECT outcome FROM ingest.reject_contract(?, ?, 'stream', ?, ?)";
    private final JdbcWriter jdbc;
    private final Counter writes;

    Writer(JdbcWriter jdbc, Counter writes) {
      this.jdbc = jdbc;
      this.writes = writes;
    }

    @Override
    public void write(ValidatedEvent e, Context context) throws IOException {
      jdbc.inTransaction(c -> {
        try (PreparedStatement st = c.prepareStatement(e.accepted() ? APPLY : REJECT)) {
          int i = 1;
          st.setBytes(i++, e.payload);
          if (e.accepted()) {
            st.setString(i++, e.envelopeHash);
            st.setString(i++, e.businessHash);
            st.setString(i++, e.eventJson);
          } else {
            st.setString(i++, e.reason);
          }
          st.setInt(i++, e.partition);
          st.setLong(i, e.offset);
          try (ResultSet rs = st.executeQuery()) {
            rs.next();
          }
        }
      });
      writes.inc();
    }

    @Override
    public void flush(boolean endOfInput) {
      // every write has already committed
    }

    @Override
    public void close() {
      jdbc.close();
    }
  }
}
