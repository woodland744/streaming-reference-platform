"""Run manifests (KTD9, KTD51): ops.seal_manifest captures every input in one snapshot, only
inside REPEATABLE READ, with a hash over the sorted lists; manifests are append-only."""

import hashlib

import psycopg
import pytest

from ingest_helpers import apply, envelope

MANIFESTS = ["ops.manifest_ledger", "ops.manifest_dimension", "ops.manifest_fee"]


def add_inputs(db, fee_id="F1"):
    with db.connect("loader") as conn:
        apply(conn, envelope(f"e-{fee_id}", f"B-{fee_id}", 1, event_type="booking_created"))
        conn.execute("INSERT INTO source.dimension_revision (dimension_name, natural_key, revision, valid_from, "
                     "recorded_at, attributes, content_hash) VALUES ('customer', %s, 1, now(), now(), jsonb_build_object('segment', 'leisure'), %s)",
                     (fee_id, "1" * 64))
        conn.execute("INSERT INTO source.fee_entry (fee_entry_id, booking_id, property_id, entry_type, fee_minor, "
                     "currency, effective_at, content_hash) VALUES (%s, 'B', 'P1', 'earned', 1, 'EUR', now(), %s)",
                     (fee_id, "2" * 64))


def seal(conn, run_id, isolation="REPEATABLE READ"):
    with conn.transaction():
        conn.execute(f"SET TRANSACTION ISOLATION LEVEL {isolation}")
        return conn.execute("SELECT ops.seal_manifest(%s, 'fixture')", (run_id,)).fetchone()[0]


def expected_hash(su, chunk=10000):
    """The v2 manifest hash (KTD75, migration 0018), recomputed independently: each part is the
    newline-joined SHA-256 digests of consecutive chunks of its sorted lines."""
    def part(rows):
        lines = [r for (r,) in rows]
        return "\n".join(hashlib.sha256("\n".join(lines[i:i + chunk]).encode()).hexdigest()
                         for i in range(0, len(lines), chunk))

    ledger = su.execute("SELECT event_id || '|' || envelope_hash FROM ingest.ledger ORDER BY event_id").fetchall()
    dims = su.execute("SELECT load_seq || '|' || content_hash FROM source.dimension_revision ORDER BY load_seq").fetchall()
    fees = su.execute("SELECT load_seq || '|' || content_hash FROM source.fee_entry ORDER BY load_seq").fetchall()
    text = "\n".join([part(ledger), "--", part(dims), "--", part(fees)])
    return hashlib.sha256(text.encode()).hexdigest()


def test_seal_captures_every_input_and_hashes_the_sorted_lists(db):
    add_inputs(db)
    with db.connect("warehouse_runner") as wh, db.connect() as su:
        first = seal(wh, "run-1")
        assert first == expected_hash(su)
        assert su.execute("SELECT ledger_rows, dimension_rows, fee_rows FROM ops.run WHERE run_id = 'run-1'") \
            .fetchone() == (1, 1, 1)
        add_inputs(db, "F2")
        second = seal(wh, "run-2")
        assert second == expected_hash(su) and second != first
        counts = [su.execute(f"SELECT count(*) FILTER (WHERE run_id = 'run-1'), count(*) FILTER (WHERE run_id = 'run-2') "
                             f"FROM {t}").fetchone() for t in MANIFESTS]
        assert counts == [(1, 2)] * 3


def test_empty_input_lists_hash_as_empty_parts(db):
    """An empty list is an empty element, so the hash always has three parts and the independent
    recomputation agrees for empty inputs too."""
    with db.connect("warehouse_runner") as wh, db.connect() as su:
        empty = seal(wh, "run-empty")
        assert empty == expected_hash(su) == hashlib.sha256(b"\n--\n\n--\n").hexdigest()
        with db.connect("loader") as conn:
            apply(conn, envelope("e-only", "B-only", 1, event_type="booking_created"))
        ledger_only = seal(wh, "run-ledger-only")
        assert ledger_only == expected_hash(su) and ledger_only != empty


def test_seal_needs_one_snapshot(db):
    with db.connect("warehouse_runner") as wh:
        with pytest.raises(psycopg.errors.InvalidTransactionState, match="REPEATABLE READ or SERIALIZABLE"):
            wh.execute("SELECT ops.seal_manifest('run-1', 'fixture')")
        assert wh.execute("SELECT count(*) FROM ops.run").fetchone()[0] == 0
        seal(wh, "run-serializable", "SERIALIZABLE")
        assert wh.execute("SELECT run_id FROM ops.run").fetchall() == [("run-serializable",)]


def test_a_bad_run_id_is_refused_without_echoing_it(db):
    canary = "zz-canary-" + chr(0x2028)
    with db.connect("warehouse_runner") as wh:
        with pytest.raises(psycopg.errors.CheckViolation) as raised:
            seal(wh, canary)
        assert "canary" not in str(raised.value) and "canary" not in (raised.value.diag.message_detail or "")
        assert "run_id must match" in str(raised.value)
        seal(wh, "ok_run-1")  # control: a valid id seals


def test_runner_reads_but_cannot_write_runs_directly(db):
    with db.connect("warehouse_runner") as wh:
        for statement in ("INSERT INTO ops.run (run_id, mode, manifest_hash, ledger_rows, dimension_rows, fee_rows) "
                          "VALUES ('r', 'full', repeat('0', 64), 0, 0, 0)",
                          "INSERT INTO ops.manifest_fee VALUES ('r', 1, repeat('0', 64))",
                          # the M4 review's hijack: an operator planted in ops for seal_manifest to pick up
                          "CREATE FUNCTION ops.f(bigint, bigint) RETURNS text LANGUAGE sql AS 'SELECT NULL::text'"):
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                wh.execute(statement)
        assert wh.execute("SELECT count(*) FROM ops.run").fetchone() == (0,)


@pytest.mark.parametrize("table", MANIFESTS)
def test_manifests_are_append_only(db, table):
    add_inputs(db)
    with db.connect("warehouse_runner") as wh:
        seal(wh, "run-1")
    with db.connect() as su:
        su.execute("SET ROLE srp_owner")
        for statement in (f"UPDATE {table} SET run_id = run_id", f"DELETE FROM {table}", f"TRUNCATE {table}"):
            with pytest.raises(psycopg.errors.InsufficientPrivilege, match="append-only"):
                with su.transaction():
                    su.execute(statement)


def test_the_hash_is_chunked_and_matches_an_independent_recomputation_at_every_boundary(db):
    """KTD75: with a chunk of 2 lines, 1 to 5 ledger rows cross the chunk boundary (a partial last
    chunk, an exact multiple, two full chunks); the database and Python agree on every count, and
    the default chunk agrees too."""
    seen = set()
    with db.connect() as su:
        for n in range(1, 6):
            with db.connect("loader") as conn:
                apply(conn, envelope(f"e-chunk-{n}", f"B-chunk-{n}", 1, event_type="booking_created"))
            got = su.execute("SELECT ops.manifest_digest(2), ops.manifest_digest()").fetchone()
            assert got == (expected_hash(su, 2), expected_hash(su)), n
            seen.add(got[0])
        with pytest.raises(psycopg.errors.InvalidParameterValue):
            su.execute("SELECT ops.manifest_digest(0)")
    assert len(seen) == 5


def test_the_digest_helpers_are_not_callable_by_login_roles(db):
    with db.connect() as su:
        for role in ("warehouse_runner", "loader", "observer", "dashboard_reader", "ingest_writer"):
            for fn in ("ops.manifest_digest(integer)", "ops.manifest_part(text[], integer)",
                       "ops.manifest_stream_part(text, integer)"):
                assert su.execute("SELECT has_function_privilege(%s, %s, 'EXECUTE')", (role, fn)).fetchone()[0] is False
