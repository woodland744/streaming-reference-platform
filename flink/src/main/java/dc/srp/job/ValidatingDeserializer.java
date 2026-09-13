package dc.srp.job;

import dc.srp.contract.Canonical;
import dc.srp.contract.ContractValidator;
import java.time.Instant;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;

/**
 * Validates each record against the contract while it is read, so the source can assign event
 * time per partition (KTD6). Every record is emitted, valid or not: invalid ones become
 * rejections in the ledger sink, never dropped.
 */
public class ValidatingDeserializer implements KafkaRecordDeserializationSchema<ValidatedEvent> {
  private static final long serialVersionUID = 1L;

  @Override
  public void deserialize(ConsumerRecord<byte[], byte[]> record, Collector<ValidatedEvent> out) {
    ValidatedEvent e = new ValidatedEvent();
    e.payload = record.value() == null ? new byte[0] : record.value();
    e.partition = record.partition();
    e.offset = record.offset();
    ContractValidator.Outcome outcome = ContractValidator.validate(e.payload);
    e.reason = outcome.reason();
    if (outcome.reason() == null) {
      e.eventJson = Canonical.serialize(outcome.event());
      e.envelopeHash = outcome.envelopeHash();
      e.businessHash = outcome.businessHash();
      e.eventId = (String) outcome.event().get("event_id");
      e.bookingId = (String) outcome.event().get("booking_id");
      e.eventType = (String) outcome.event().get("event_type");
      e.eventTimeMillis = Instant.parse((String) outcome.event().get("event_time")).toEpochMilli();
    }
    out.collect(e);
  }

  @Override
  public TypeInformation<ValidatedEvent> getProducedType() {
    return TypeInformation.of(ValidatedEvent.class);
  }
}
