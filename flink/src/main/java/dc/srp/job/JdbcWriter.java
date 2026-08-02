package dc.srp.job;

import java.io.IOException;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.Properties;
import java.util.function.LongConsumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A JDBC connection with the KTD6/KTD10 retry rule: SQLSTATE classes 08 (connection), 40001,
 * 40P01 and 57P0x are transient and retried with bounded exponential backoff, reconnecting
 * after a connection error; anything else, or exhausting the attempts, fails the task.
 */
final class JdbcWriter implements AutoCloseable {
  private static final Logger LOG = LoggerFactory.getLogger(JdbcWriter.class);
  static final int MAX_ATTEMPTS = 8;
  static final long BASE_BACKOFF_MS = 100;
  static final long MAX_BACKOFF_MS = 5000;

  /** pgjdbc timeouts (seconds): no socket read waits longer than the role's statement timeout plus margin. */
  static final String SOCKET_TIMEOUT_S = "60";
  static final String CONNECT_TIMEOUT_S = "10";

  interface Work {
    void run(Connection connection) throws SQLException;
  }

  interface Connector {
    Connection open() throws SQLException;
  }

  interface Sleeper {
    void sleep(long millis) throws InterruptedException;
  }

  private final Connector connector;
  private final LongConsumer onRetry;
  private final Sleeper sleeper;
  private Connection connection;

  JdbcWriter(JobConfig config, LongConsumer onRetry) {
    this(config, onRetry, java.util.List.of());
  }

  /** sessionSetup runs on every new connection, before any work (KTD48: job id and attempt). */
  JdbcWriter(JobConfig config, LongConsumer onRetry, java.util.List<String> sessionSetup) {
    this(() -> {
      Properties props = new Properties();
      props.setProperty("user", config.jdbcUser);
      props.setProperty("password", config.jdbcPassword);
      props.setProperty("socketTimeout", SOCKET_TIMEOUT_S);
      props.setProperty("connectTimeout", CONNECT_TIMEOUT_S);
      props.setProperty("tcpKeepAlive", "true");
      Connection c = DriverManager.getConnection(config.jdbcUrl, props);
      try (java.sql.Statement st = c.createStatement()) {
        for (String statement : sessionSetup) {
          st.execute(statement);
        }
      }
      return c;
    }, onRetry, Thread::sleep);
  }

  JdbcWriter(Connector connector, LongConsumer onRetry, Sleeper sleeper) {
    this.connector = connector;
    this.onRetry = onRetry;
    this.sleeper = sleeper;
  }

  static boolean transientState(String sqlState) {
    return sqlState != null && (sqlState.startsWith("08") || sqlState.equals("40001")
        || sqlState.equals("40P01") || sqlState.startsWith("57P0"));
  }

  /** Connection errors (08) and server shutdowns (57P0x) leave the connection unusable. */
  static boolean reconnects(String sqlState) {
    return sqlState.startsWith("08") || sqlState.startsWith("57P0");
  }

  static long backoffMs(int attempt) {
    return Math.min(MAX_BACKOFF_MS, BASE_BACKOFF_MS << Math.min(attempt, 20));
  }

  /** Runs work in one transaction, retrying transient failures; returns the attempts used. */
  int inTransaction(Work work) throws IOException {
    for (int attempt = 0; ; attempt++) {
      try {
        Connection c = connection();
        try {
          work.run(c);
          c.commit();
          return attempt + 1;
        } catch (SQLException e) {
          rollbackQuietly(c);
          throw e;
        }
      } catch (SQLException e) {
        if (!transientState(e.getSQLState()) || attempt + 1 >= MAX_ATTEMPTS) {
          throw new IOException("database write failed after " + (attempt + 1) + " attempt(s), SQLSTATE "
              + e.getSQLState(), e);
        }
        if (reconnects(e.getSQLState())) {
          closeQuietly();
        }
        long sleep = backoffMs(attempt);
        LOG.warn("transient database error (SQLSTATE {}), retry {} in {} ms", e.getSQLState(), attempt + 1, sleep);
        onRetry.accept(sleep);
        try {
          sleeper.sleep(sleep);
        } catch (InterruptedException ie) {
          Thread.currentThread().interrupt();
          throw new IOException("interrupted while retrying", ie);
        }
      }
    }
  }

  private Connection connection() throws SQLException {
    if (connection == null || connection.isClosed()) {
      connection = connector.open();
      connection.setAutoCommit(false);
    }
    return connection;
  }

  private static void rollbackQuietly(Connection c) {
    try {
      c.rollback();
    } catch (SQLException ignored) {
      // the connection is broken; the retry reconnects
    }
  }

  private void closeQuietly() {
    try {
      if (connection != null) {
        connection.close();
      }
    } catch (SQLException ignored) {
      // closing a broken connection
    } finally {
      connection = null;
    }
  }

  @Override
  public void close() {
    closeQuietly();
  }
}
