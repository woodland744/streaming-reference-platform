package dc.srp.job;

/** One firing of a provisional one-minute window: events of one type in [start, end). */
public class WindowCount {
  public long windowStartMillis;
  public long windowEndMillis;
  public String windowKey;
  public long eventCount;

  public WindowCount() {}

  public WindowCount(long windowStartMillis, long windowEndMillis, String windowKey, long eventCount) {
    this.windowStartMillis = windowStartMillis;
    this.windowEndMillis = windowEndMillis;
    this.windowKey = windowKey;
    this.eventCount = eventCount;
  }

  @Override
  public String toString() {
    return windowKey + "@" + windowStartMillis + "=" + eventCount;
  }
}
