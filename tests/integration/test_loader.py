"""The fixture loader (U6): every scenario loads to exactly its oracle, and a second load is a
no-op for business state."""

import pytest

from loader import load
from producer import scenarios
from tests.oracle import assert_matches

ALL = scenarios.names()


@pytest.mark.parametrize("name", ALL)
def test_loading_matches_the_oracle_and_reloading_changes_nothing(db, name):
    s = scenarios.load(name)
    with db.connect("loader") as conn, db.connect() as su:
        load.load(conn, name)
        digests = assert_matches(su, name)
        source = su.execute("SELECT (SELECT count(*) FROM source.dimension_revision), "
                            "(SELECT count(*) FROM source.fee_entry)").fetchone()
        second = load.load(conn, name)
        assert {outcome for _, outcome, _, _ in second} <= {"noop_retry", "noop_rejected"}
        assert su.execute("SELECT ledger_digest, rejection_digest, state_digest FROM ingest.digests()").fetchone() \
            == digests
        assert su.execute("SELECT (SELECT count(*) FROM source.dimension_revision), "
                          "(SELECT count(*) FROM source.fee_entry)").fetchone() == source
        assert su.execute("SELECT count(*) FROM ingest.ingest_attempt").fetchone()[0] == 2 * len(s["emissions"])


def test_source_rows_follow_the_fixture_in_commit_order(db):
    with db.connect("loader") as conn, db.connect() as su:
        load.load(conn, "fee-reversal")
        rows = su.execute("SELECT fee_entry_id, fee_minor FROM source.fee_entry ORDER BY load_seq").fetchall()
    # fr-F1's identical re-delivery (entry 7) is a no-op; the conflicting fr-F3 (entry 5) is kept
    # for the warehouse to reject in commit order.
    assert rows == [("fr-F2", -200), ("fr-F1", 1000), ("fr-F3", -300), ("fr-F4", -600), ("fr-F5", -100),
                    ("fr-F3", -350), ("fr-F6", -500)]
