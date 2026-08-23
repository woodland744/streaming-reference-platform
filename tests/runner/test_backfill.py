"""Interval backfill (U14; R32, AE12): over the published manifest, recompute [FROM, TO) and its
dependency closure, copy every other row of the published generation unchanged."""

import json
from datetime import date

from tests.analytics import compare
from tests.runner.support import load_phase, pointer


def full_rebuild_of(db, run_id, tmp_path, name="rebuilt"):
    """A full build over run_id's manifest: the reference a backfill must match in its interval."""
    with db.connect("warehouse_runner") as wh:
        wh.execute("SELECT ops.seal_manifest_copy(%s, %s)", (name, run_id))
    assert compare.dbt("build", db.name, name, tmp_path).success
    return name


def rows(db, table, run_id, where="true"):
    with db.connect() as su:
        return sorted(json.dumps(r, sort_keys=True) for (r,) in su.execute(
            f"SELECT to_jsonb(t) - 'run_id' FROM wh.{table} t WHERE run_id = %s AND {where}", (run_id,)))


def test_a_backfill_keeps_the_published_manifest_and_matches_its_full_rebuild(db, make_runner, tmp_path):
    """AE12: run P is published, then new events arrive; the backfill [2026-05-01, 2026-05-02)
    publishes a generation with P's manifest hash whose interval rows equal a full rebuild of it."""
    load_phase(db, "date-region-move", 1)
    runner = make_runner()
    published, _ = runner.one_shot()
    load_phase(db, "date-region-move", 2)                       # dm-e3 arrives after P
    runner.input_mode = "live"
    backfill, state = runner.one_shot("backfill", (date(2026, 5, 1), date(2026, 5, 2)))
    assert state == "published" and pointer(db) == backfill
    reference = full_rebuild_of(db, published, tmp_path)
    with db.connect() as su:
        hashes = dict(su.execute("SELECT run_id, manifest_hash FROM ops.run WHERE run_id IN (%s, %s)", (published, backfill)))
    assert hashes[backfill] == hashes[published]
    day = "(booked_at AT TIME ZONE 'UTC')::date = '2026-05-01'"
    assert rows(db, "fct_booking", backfill, day) == rows(db, "fct_booking", reference, day) and rows(db, "fct_booking", backfill, day)
    assert rows(db, "mart_booking_daily", backfill, "date = '2026-05-01'") == rows(db, "mart_booking_daily", reference, "date = '2026-05-01'")
    assert "dm-e3" not in {json.loads(r)["event_id"] for r in rows(db, "fct_booking_event", backfill)}


def test_a_backfill_recomputes_its_interval_and_copies_the_rest_of_a_perturbed_base(db, make_runner, tmp_path):
    """The published base comes from a test-only variant: every booking's segment and every mart
    count perturbed before publication. A backfill of [2026-01-01, 2026-02-01) recomputes RC1 and
    its day; RC2 (2025-12-20) and RC3 (2026-02-10) stay byte-identical to the perturbed base."""
    load_phase(db, "retro-correction", 1)
    load_phase(db, "retro-correction", 2)

    def perturb(run_id, attempt):
        with db.connect("warehouse_runner") as wh:
            wh.execute("UPDATE wh.fct_booking SET customer_segment = 'perturbed' WHERE run_id = %s", (run_id,))
            wh.execute("UPDATE wh.mart_booking_daily SET bookings = bookings + 100 WHERE run_id = %s", (run_id,))

    runner = make_runner(hooks={"publish": perturb})
    base, state = runner.one_shot()
    assert state == "published"
    runner.hooks = {}
    backfill, state = runner.one_shot("backfill", (date(2026, 1, 1), date(2026, 2, 1)))
    assert state == "published"
    reference = full_rebuild_of(db, base, tmp_path)
    inside = "booking_id = 'RC1'"
    outside = "booking_id <> 'RC1'"
    assert rows(db, "fct_booking", backfill, inside) == rows(db, "fct_booking", reference, inside)
    assert rows(db, "fct_booking", backfill, outside) == rows(db, "fct_booking", base, outside)
    assert {json.loads(r)["customer_segment"] for r in rows(db, "fct_booking", backfill, outside)} == {"perturbed"}
    assert rows(db, "mart_booking_daily", backfill, "date = '2026-01-05'") == rows(db, "mart_booking_daily", reference, "date = '2026-01-05'")
    assert rows(db, "mart_booking_daily", backfill, "date <> '2026-01-05'") == rows(db, "mart_booking_daily", base, "date <> '2026-01-05'")
    assert {json.loads(r)["bookings"] for r in rows(db, "mart_booking_daily", backfill, "date <> '2026-01-05'")} == {101}


def test_a_backfill_takes_a_half_open_utc_date_interval(make_runner):
    runner = make_runner()
    for interval in ((date(2026, 1, 2), date(2026, 1, 2)), (date(2026, 1, 3), date(2026, 1, 2))):
        try:
            runner.one_shot("backfill", interval)
        except ValueError as exc:
            assert "FROM < TO" in str(exc)
        else:
            raise AssertionError(f"{interval} was accepted")
