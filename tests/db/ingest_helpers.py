"""Apply envelopes through the database function the way the loader and the sink do."""

import json

from producer import canonical, contract

BASE = {
    "event_type": "booking_created", "event_time": "2026-01-10T09:00:00.000000Z",
    "emitted_at": "2026-01-10T09:00:01.000000Z", "schema_version": 1,
    "booked_at": "2026-01-10T09:00:00.000000Z", "customer_id": "C1", "property_id": "P1",
    "status": "confirmed", "amount_minor": 1000, "currency": "EUR",
}
TYPE_STATUS = {"booking_created": "confirmed", "booking_updated": "confirmed",
               "booking_cancelled": "cancelled", "booking_deleted": "deleted"}


def envelope(event_id, booking_id, version, event_type="booking_updated", **changes):
    event = {**BASE, "event_id": event_id, "booking_id": booking_id, "booking_version": version,
             "event_type": event_type, "status": TYPE_STATUS[event_type], **changes}
    return canonical.canonical_bytes(event)


def apply(conn, raw, source="loader"):
    """One transaction per event, as the sink and the loader do. Returns (outcome, reason, collided)."""
    outcome = contract.validate(raw)
    with conn.transaction():
        if outcome.reason:
            return conn.execute("SELECT * FROM ingest.reject_contract(%s, %s, %s)",
                                (raw, outcome.reason, source)).fetchone()
        return conn.execute("SELECT * FROM ingest.apply_event(%s, %s, %s, %s::jsonb, %s)",
                            (raw, outcome.envelope_hash, outcome.business_hash,
                             json.dumps(outcome.event), source)).fetchone()


def state(conn, booking_id):
    return conn.execute("SELECT booking_version, status, amount_minor, event_id FROM ingest.booking_current "
                        "WHERE booking_id = %s", (booking_id,)).fetchone()


def counts(conn):
    return conn.execute("SELECT (SELECT count(*) FROM ingest.ledger), (SELECT count(*) FROM ingest.rejection), "
                        "(SELECT count(*) FROM ingest.booking_current), (SELECT count(*) FROM ingest.ingest_attempt)"
                        ).fetchone()
