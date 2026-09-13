package dc.srp.job;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

/** The KTD6/KTD10 retry classification and its bounded backoff. */
class JdbcWriterTest {

  @Test
  void transientSqlStatesAreRetriedAndOthersFailAtOnce() {
    for (String state : new String[] {"08000", "08006", "08001", "40001", "40P01", "57P01", "57P03"}) {
      assertTrue(JdbcWriter.transientState(state), state);
    }
    for (String state : new String[] {"23505", "42501", "P0001", "22P02", "40002", "57014", null}) {
      assertFalse(JdbcWriter.transientState(state), String.valueOf(state));
    }
  }

  @Test
  void backoffDoublesAndIsCapped() {
    assertEquals(100, JdbcWriter.backoffMs(0));
    assertEquals(200, JdbcWriter.backoffMs(1));
    assertEquals(3200, JdbcWriter.backoffMs(5));
    assertEquals(JdbcWriter.MAX_BACKOFF_MS, JdbcWriter.backoffMs(7));
    assertEquals(JdbcWriter.MAX_BACKOFF_MS, JdbcWriter.backoffMs(60));
  }

  /** A java.sql.Connection proxy that records commits, rollbacks and closes. */
  static final class FakeConnection {
    int commits;
    int rollbacks;
    boolean closed;

    java.sql.Connection proxy() {
      return (java.sql.Connection) java.lang.reflect.Proxy.newProxyInstance(
          getClass().getClassLoader(), new Class<?>[] {java.sql.Connection.class}, (p, m, args) -> {
            switch (m.getName()) {
              case "commit" -> commits++;
              case "rollback" -> rollbacks++;
              case "close" -> closed = true;
              case "isClosed" -> {
                return closed;
              }
              default -> { }
            }
            return null;
          });
    }
  }

  static java.sql.SQLException sqlState(String state) {
    return new java.sql.SQLException("injected", state);
  }

  @Test
  void transientFailuresRollBackRetryWithBackoffAndThenCommit() throws Exception {
    FakeConnection fake = new FakeConnection();
    java.util.List<Long> slept = new java.util.ArrayList<>();
    java.util.List<Long> retried = new java.util.ArrayList<>();
    int[] calls = {0};
    JdbcWriter w = new JdbcWriter(fake::proxy, retried::add, slept::add);
    int attempts = w.inTransaction(c -> {
      if (++calls[0] <= 2) {
        throw sqlState(calls[0] == 1 ? "40001" : "40P01");
      }
    });
    assertEquals(3, attempts);
    assertEquals(java.util.List.of(100L, 200L), slept);
    assertEquals(slept, retried);
    assertEquals(2, fake.rollbacks);
    assertEquals(1, fake.commits);
  }

  @Test
  void serverShutdownReconnects() throws Exception {
    java.util.List<FakeConnection> opened = new java.util.ArrayList<>();
    int[] calls = {0};
    JdbcWriter w = new JdbcWriter(() -> {
      FakeConnection f = new FakeConnection();
      opened.add(f);
      return f.proxy();
    }, ms -> { }, ms -> { });
    w.inTransaction(c -> {
      if (++calls[0] == 1) {
        throw sqlState("57P01");
      }
    });
    assertEquals(2, opened.size(), "57P01 (admin shutdown) opens a new connection");
    assertTrue(opened.get(0).closed);
  }

  @Test
  void connectionErrorsReconnect() throws Exception {
    java.util.List<FakeConnection> opened = new java.util.ArrayList<>();
    int[] calls = {0};
    JdbcWriter w = new JdbcWriter(() -> {
      FakeConnection f = new FakeConnection();
      opened.add(f);
      return f.proxy();
    }, ms -> { }, ms -> { });
    w.inTransaction(c -> {
      if (++calls[0] == 1) {
        throw sqlState("08006");
      }
    });
    assertEquals(2, opened.size(), "a class 08 error opens a new connection");
    assertTrue(opened.get(0).closed);
    assertEquals(1, opened.get(1).commits);
  }

  @Test
  void nonTransientFailsAtOnceAndExhaustionFailsAfterMaxAttempts() {
    FakeConnection fake = new FakeConnection();
    int[] calls = {0};
    JdbcWriter w = new JdbcWriter(fake::proxy, ms -> { }, ms -> { });
    java.io.IOException e = org.junit.jupiter.api.Assertions.assertThrows(java.io.IOException.class,
        () -> w.inTransaction(c -> {
          calls[0]++;
          throw sqlState("23505");
        }));
    assertEquals(1, calls[0]);
    assertTrue(e.getMessage().contains("1 attempt(s), SQLSTATE 23505"), e.getMessage());

    calls[0] = 0;
    e = org.junit.jupiter.api.Assertions.assertThrows(java.io.IOException.class, () -> w.inTransaction(c -> {
      calls[0]++;
      throw sqlState("57P01");
    }));
    assertEquals(JdbcWriter.MAX_ATTEMPTS, calls[0]);
    assertTrue(e.getMessage().contains(JdbcWriter.MAX_ATTEMPTS + " attempt(s)"), e.getMessage());
  }
}
