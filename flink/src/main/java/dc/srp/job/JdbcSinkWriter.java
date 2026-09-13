package dc.srp.job;

import java.io.IOException;
import java.sql.Connection;
import java.sql.SQLException;
import org.apache.flink.api.connector.sink2.SinkWriter;

/**
 * A sink writer that commits one transaction per element through {@link JdbcWriter}. Each write
 * has committed before the next starts, so there is never anything to flush before a checkpoint.
 */
abstract class JdbcSinkWriter<T> implements SinkWriter<T> {
  private final JdbcWriter jdbc;

  JdbcSinkWriter(JdbcWriter jdbc) {
    this.jdbc = jdbc;
  }

  /** Runs the element's statements on the transaction's connection. */
  abstract void write(T element, Connection connection) throws SQLException;

  @Override
  public void write(T element, Context context) throws IOException {
    jdbc.inTransaction(c -> write(element, c));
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
