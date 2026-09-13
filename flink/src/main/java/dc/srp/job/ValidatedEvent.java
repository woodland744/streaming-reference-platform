package dc.srp.job;

/**
 * One Kafka record after contract validation. A Flink POJO: public fields and a no-argument
 * constructor. reason is null when the contract accepted the event; eventTimeMillis is
 * Long.MIN_VALUE for rejected records, which never reach the windows.
 */
public class ValidatedEvent {
  public byte[] payload;
  public int partition;
  public long offset;
  public String reason;
  public String eventJson;
  public String envelopeHash;
  public String businessHash;
  public String eventId;
  public String bookingId;
  public String eventType;
  public long eventTimeMillis = Long.MIN_VALUE;

  public ValidatedEvent() {}

  public boolean accepted() {
    return reason == null;
  }
}
