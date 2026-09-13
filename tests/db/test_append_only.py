"""Append-only tables reject UPDATE, DELETE and TRUNCATE, even for their owner."""

import psycopg
import pytest

from ingest_helpers import apply, envelope

APPEND_ONLY = ["ingest.ledger", "ingest.rejection", "ingest.ingest_attempt",
               "source.dimension_revision", "source.fee_entry"]


@pytest.mark.parametrize("table", APPEND_ONLY)
def test_update_delete_and_truncate_raise(db, table):
    with db.connect("loader") as conn:
        apply(conn, envelope("e1", "B", 1, event_type="booking_created"))
        apply(conn, b"{}")
        conn.execute("INSERT INTO source.dimension_revision (dimension_name, natural_key, revision, valid_from, "
                     "recorded_at, attributes, content_hash) VALUES ('customer', 'C1', 1, now(), now(), jsonb_build_object('segment', 'leisure'), %s)",
                     ("0" * 64,))
        conn.execute("INSERT INTO source.fee_entry (fee_entry_id, booking_id, property_id, entry_type, fee_minor, "
                     "currency, effective_at, content_hash) VALUES ('F1', 'B', 'P1', 'earned', 1, 'EUR', now(), %s)",
                     ("0" * 64,))
    with db.connect() as su:
        su.execute("SET ROLE srp_owner")
        column = "loaded_at" if table.startswith("source") else "source"
        for statement in (f"UPDATE {table} SET {column} = {column}", f"DELETE FROM {table}",
                          f"TRUNCATE {table} CASCADE"):
            with pytest.raises(psycopg.errors.InsufficientPrivilege, match="append-only"):
                with su.transaction():
                    su.execute(statement)
