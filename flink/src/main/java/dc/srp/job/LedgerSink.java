package dc.srp.job;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.List;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;
import org.apache.flink.metrics.Counter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The ledger sink (KTD3, KTD6): one database transaction per event through ingest.apply_event
 * or ingest.reject_contract; at-least-once delivery is safe because the function is idempotent.
 */
public class LedgerSink implements Sink<ValidatedEvent> {
  private static final long serialVersionUID = 1L;
  private static final Logger LOG = LoggerFactory.getLogger(LedgerSink.class);
  private final JobConfig config;

  public LedgerSink(JobConfig config) {
    this.config = config;
  }

  @Override
  public SinkWriter<ValidatedEvent> createWriter(WriterInitContext context) {
    Counter retries = context.metricGroup().counter("ledgerRetries");
    Counter applied = context.metricGroup().counter("ledgerWrites");
    String jobId = context.getJobInfo().getJobId().toHexString();
    int attempt = context.getTaskInfo().getAttemptNumber();
    // Every attempt row names the job and task attempt that made it (KTD48); both are plain
    // hex and an integer, so they are safe to inline.
    List<String> session = List.of("SELECT set_config('srp.job_id', '" + jobId + "', false)",
        "SELECT set_config('srp.job_attempt', '" + attempt + "', false)");
    JdbcWriter jdbc = new JdbcWriter(config, ms -> retries.inc(), session);
    long haltAfter = attempt == 0 ? config.faultHaltAfterCommits : 0;
    return new Writer(jdbc, applied, haltAfter, jobId, attempt);
  }

  static final class Writer extends JdbcSinkWriter<ValidatedEvent> {
    private static final String APPLY =
        "SELECT outcome FROM ingest.apply_event(?, ?, ?, ?::jsonb, 'stream', ?, ?)";
    private static final String REJECT =
        "SELECT outcome FROM ingest.reject_contract(?, ?, 'stream', ?, ?)";
    private final Counter writes;
    private final JdbcWriter jdbc;
    private final long haltAfter;
    private final String jobId;
    private final int attempt;
    private long commits;

    Writer(JdbcWriter jdbc, Counter writes, long haltAfter, String jobId, int attempt) {
      super(jdbc);
      this.jdbc = jdbc;
      this.writes = writes;
      this.haltAfter = haltAfter;
      this.jobId = jobId;
      this.attempt = attempt;
    }

    @Override
    void write(ValidatedEvent e, Connection c) throws SQLException {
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
    }

    @Override
    public void write(ValidatedEvent e, Context context) throws java.io.IOException {
      super.write(e, context);
      writes.inc();
      if (haltAfter > 0 && ++commits == haltAfter) {
        haltAfterCommit(e);
      }
    }

    /**
     * Fault injection (U8, AE5): record the fault, then halt the TaskManager JVM at once, after
     * this commit and before any later checkpoint. Only task attempt 0 halts, so the restarted
     * attempt runs to completion and re-applies the uncheckpointed events.
     */
    private void haltAfterCommit(ValidatedEvent e) throws java.io.IOException {
      jdbc.inTransaction(c -> {
        try (PreparedStatement st = c.prepareStatement("INSERT INTO ingest.fault_log (fault, job_id, job_attempt, "
            + "commits, kafka_partition, kafka_offset) VALUES ('halt_after_commits', ?, ?, ?, ?, ?)")) {
          st.setString(1, jobId);
          st.setInt(2, attempt);
          st.setLong(3, commits);
          st.setInt(4, e.partition);
          st.setLong(5, e.offset);
          st.executeUpdate();
        }
      });
      LOG.warn("fault injection: halting the TaskManager after {} commits (partition {} offset {})", commits,
          e.partition, e.offset);
      Runtime.getRuntime().halt(70);
    }
  }
}
