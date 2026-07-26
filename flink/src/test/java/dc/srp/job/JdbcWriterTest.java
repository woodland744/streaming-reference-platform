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
}
