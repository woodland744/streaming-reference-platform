"""ingest.apply_event and ingest.reject_contract (U5): the plan's ingestion decision."""

import json
import threading
import time

import psycopg
import pytest

from producer import contract

from ingest_helpers import apply, counts, envelope, state


def test_ae1_older_revision_stays_in_the_ledger_only(db):
    with db.connect("loader") as conn, db.connect() as su:
        assert apply(conn, envelope("e3", "B", 3, amount_minor=3000)) == ("applied", None, None)
        assert apply(conn, envelope("e2", "B", 2, amount_minor=2000)) == ("ledger_only", None, None)
        assert state(su, "B") == (3, "confirmed", 3000, "e3")
        assert counts(su)[:3] == (2, 0, 1)


def test_ae2_event_id_reused_with_other_content_is_rejected_and_the_original_kept(db):
    with db.connect("loader") as conn, db.connect() as su:
        apply(conn, envelope("e1", "B", 1, event_type="booking_created", amount_minor=1000))
        other = envelope("e1", "B", 1, event_type="booking_created", amount_minor=1100)
        assert apply(conn, other) == ("rejected", "event_id_conflict", "e1")
        assert state(su, "B") == (1, "confirmed", 1000, "e1")
    with db.connect() as su:
        row = su.execute("SELECT reason, collided_event_id, payload FROM ingest.rejection").fetchone()
        assert row == ("event_id_conflict", "e1", other)


def test_ae3_tombstone_rejects_a_greater_revision_and_keeps_an_older_one_ledger_only(db):
    with db.connect("loader") as conn, db.connect() as su:
        apply(conn, envelope("e1", "B", 1, event_type="booking_created"))
        assert apply(conn, envelope("e4", "B", 4, event_type="booking_deleted")) == ("applied", None, None)
        assert apply(conn, envelope("e5", "B", 5)) == ("rejected", "restore_after_delete", "e4")
        assert apply(conn, envelope("e2", "B", 2)) == ("ledger_only", None, None)
        assert state(su, "B") == (4, "deleted", 1000, "e4")


def test_ae11_a_greater_confirmed_revision_uncancels(db):
    with db.connect("loader") as conn, db.connect() as su:
        apply(conn, envelope("e2", "B", 2, event_type="booking_cancelled"))
        assert apply(conn, envelope("e3", "B", 3, amount_minor=3000)) == ("applied", None, None)
        assert apply(conn, envelope("e1", "B", 1, event_type="booking_created")) == ("ledger_only", None, None)
        assert state(su, "B") == (3, "confirmed", 3000, "e3")


def test_same_revision_same_business_content_new_event_id_is_revision_duplicate(db):
    with db.connect("loader") as conn, db.connect() as su:
        apply(conn, envelope("e2", "B", 2))
        dup = envelope("e2b", "B", 2, emitted_at="2026-01-10T10:00:00.000000Z")
        assert apply(conn, dup) == ("rejected", "revision_duplicate", "e2")
        assert apply(conn, envelope("e2c", "B", 2, amount_minor=9)) == ("rejected", "revision_conflict", "e2")
    with db.connect() as su:
        rows = su.execute("SELECT identity, reason, collided_event_id FROM ingest.rejection ORDER BY identity").fetchall()
        assert rows == [("e2b", "revision_duplicate", "e2"), ("e2c", "revision_conflict", "e2")]


def test_contract_rejection_identity_is_the_raw_sha256(db):
    raw = b'{"event_id":"x",'
    with db.connect("loader") as conn, db.connect() as su:
        assert apply(conn, raw) == ("rejected", "invalid_contract", None)
        assert apply(conn, raw) == ("noop_rejected", "invalid_contract", None)
    with db.connect() as su:
        assert su.execute("SELECT identity = encode(sha256(payload), 'hex'), payload FROM ingest.rejection").fetchall() \
            == [(True, raw)]


def test_reapplying_every_input_changes_nothing_and_logs_one_attempt_per_call(db):
    inputs = [envelope("e1", "B", 1, event_type="booking_created"),
              envelope("e1", "B", 1, event_type="booking_created", amount_minor=7),
              envelope("e3", "B", 3), envelope("e2", "B", 2),
              envelope("e4", "B", 4, event_type="booking_deleted"), envelope("e5", "B", 5),
              envelope("e3b", "B", 3, amount_minor=1), b"not json"]
    with db.connect("loader") as conn, db.connect() as su:
        first = [apply(conn, raw) for raw in inputs]
        before = counts(su)
        snapshot = su.execute("SELECT * FROM ingest.digests()").fetchone()
        second = [apply(conn, raw) for raw in inputs]
        after = counts(su)
    assert [o for o, _, _ in second] == ["noop_retry", "noop_rejected", "noop_retry", "noop_retry", "noop_retry",
                                         "noop_rejected", "noop_rejected", "noop_rejected"]
    assert [o for o, _, _ in first].count("rejected") == 4
    assert after[:3] == before[:3]
    assert after[3] == before[3] + len(inputs)
    with db.connect() as su:
        assert su.execute("SELECT * FROM ingest.digests()").fetchone() == snapshot


def test_concurrent_revisions_of_one_booking_serialise_and_the_greater_wins(db):
    """A holder takes the booking's advisory lock; both appliers must wait behind it, then run
    one after the other. Forced interleaving, not a race."""
    with db.connect("loader") as conn, db.connect() as su:
        apply(conn, envelope("e1", "B", 1, event_type="booking_created"))
    results, errors = {}, []

    def worker(ref, raw):
        try:
            with db.connect("loader") as c:
                results[ref] = apply(c, raw)
        except Exception as exc:  # surfaced below with diagnostics
            errors.append((ref, exc))

    with db.connect(autocommit=False) as holder:
        holder.execute("SELECT pg_advisory_xact_lock(hashtextextended('srp.booking:' || 'B', 0))")
        threads = [threading.Thread(target=worker, args=("v3", envelope("e3", "B", 3, amount_minor=3000))),
                   threading.Thread(target=worker, args=("v2", envelope("e2", "B", 2, amount_minor=2000)))]
        for t in threads:
            t.start()
        with db.connect(autocommit=True) as watcher:
            deadline = time.monotonic() + 10
            waiting = 0
            while time.monotonic() < deadline:
                waiting = watcher.execute(
                    "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND NOT granted "
                    "AND database = (SELECT oid FROM pg_database WHERE datname = current_database())").fetchone()[0]
                if waiting == 2:
                    break
                time.sleep(0.05)
        assert waiting == 2, f"expected both appliers to wait on the holder, saw {waiting}; results {results}"
        assert results == {}, "nothing may apply while the holder has the lock"
        holder.rollback()
    for t in threads:
        t.join(10)
    assert not errors, errors
    assert results == {"v3": ("applied", None, None), "v2": ("ledger_only", None, None)} \
        or results == {"v2": ("applied", None, None), "v3": ("applied", None, None)}
    with db.connect() as su:
        assert su.execute("SELECT booking_version, amount_minor FROM ingest.booking_current").fetchone() == (3, 3000)
        assert su.execute("SELECT count(*) FROM ingest.ledger").fetchone() == (3,)


def test_hashes_that_do_not_belong_to_the_event_are_refused(db):
    raw = envelope("e1", "B", 1, event_type="booking_created")
    outcome = contract.validate(raw)
    with db.connect("loader") as conn, db.connect() as su:
        for envelope_hash, business_hash in (("0" * 64, outcome.business_hash), (outcome.envelope_hash, "0" * 64)):
            with pytest.raises(psycopg.errors.DataException, match="hash does not match"):
                conn.execute("SELECT * FROM ingest.apply_event(%s, %s, %s, %s::jsonb, 'loader')",
                             (raw, envelope_hash, business_hash, json.dumps(outcome.event)))
        assert counts(su) == (0, 0, 0, 0)


def test_event_id_reused_on_another_booking_is_rejected(db):
    with db.connect("loader") as conn, db.connect() as su:
        apply(conn, envelope("e1", "B", 1, event_type="booking_created"))
        assert apply(conn, envelope("e1", "OTHER", 1, event_type="booking_created")) == \
            ("rejected", "event_id_conflict", "e1")
        assert state(su, "OTHER") is None
        assert state(su, "B") == (1, "confirmed", 1000, "e1")


def test_concurrent_applications_of_one_event_id_serialise_behind_its_lock(db):
    """A holder takes the event_id's advisory lock; two different payloads for that event_id
    (on different bookings) must both wait, then exactly one is accepted and the other is an
    event_id_conflict against it."""
    results, errors = {}, []

    def worker(ref, raw):
        try:
            with db.connect("loader") as c:
                results[ref] = apply(c, raw)
        except Exception as exc:
            errors.append((ref, exc))

    with db.connect(autocommit=False) as holder:
        holder.execute("SELECT pg_advisory_xact_lock(hashtextextended('srp.event:' || 'e1', 0))")
        threads = [threading.Thread(target=worker, args=("b1", envelope("e1", "B1", 1, event_type="booking_created"))),
                   threading.Thread(target=worker, args=("b2", envelope("e1", "B2", 1, event_type="booking_created")))]
        for t in threads:
            t.start()
        with db.connect() as watcher:
            deadline, waiting = time.monotonic() + 10, 0
            while time.monotonic() < deadline:
                waiting = watcher.execute(
                    "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND NOT granted "
                    "AND database = (SELECT oid FROM pg_database WHERE datname = current_database())").fetchone()[0]
                if waiting == 2:
                    break
                time.sleep(0.05)
        assert waiting == 2, f"expected both appliers to wait on the holder, saw {waiting}; results {results}"
        assert results == {}
        holder.rollback()
    for t in threads:
        t.join(10)
    assert not errors, errors
    assert sorted(results.values()) == [("applied", None, None), ("rejected", "event_id_conflict", "e1")], results
    with db.connect() as su:
        assert su.execute("SELECT count(*) FROM ingest.ledger").fetchone() == (1,)


def test_attempts_record_the_job_and_task_attempt_from_the_session(db):
    with db.connect("ingest_writer") as sink, db.connect("loader") as loader, db.connect() as su:
        sink.execute("SELECT set_config('srp.job_id', 'abc123', false), set_config('srp.job_attempt', '2', false)")
        apply(sink, envelope("e1", "B", 1, event_type="booking_created"), source="stream")
        apply(loader, envelope("e2", "B", 2))
        rows = su.execute("SELECT identity, source, job_id, job_attempt FROM ingest.ingest_attempt ORDER BY attempt_id").fetchall()
    assert rows == [("e1", "stream", "abc123", 2), ("e2", "loader", None, None)]
