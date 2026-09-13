"""The idle pre-check (KTD68, the M6 review's decision on KTD66): before sealing, a gated run
reads freshness and the three input counts in one REPEATABLE READ snapshot. A stale live source
records blocked_stale, and inputs equal to the published base's record no_change, each as the
tick's one record, unsealed (no ops.run, no manifest). Rebuild, backfill and check runs bypass
it. Every sealed run's manifest must contain its base's (P3)."""

from datetime import timedelta

import pytest

from tests.runner.support import core, load_batch, load_phase, pointer, states


def counts(db):
    with db.connect() as su:
        return su.execute("SELECT (SELECT count(*) FROM ops.run), (SELECT count(*) FROM ops.manifest_ledger), "
                          "(SELECT count(*) FROM ops.tick)").fetchone()


def last_tick(db):
    with db.connect() as su:
        return su.execute("SELECT outcome, reason, run_id, base_run_id FROM ops.tick ORDER BY tick_id DESC LIMIT 1").fetchone()


def status_of(db):
    with db.connect() as su:
        return su.execute("SELECT run_id, last_run_id, last_state FROM published.status").fetchone()


def test_an_idle_tick_records_no_change_without_sealing(db, make_runner):
    load_phase(db, "fee-reversal", 1)
    runner = make_runner(input_mode="live")
    base, state = runner.tick()
    assert state == "published"
    runs, manifest, ticks = counts(db)
    calls = len(runner.dbt_calls)
    assert runner.tick() == (None, "no_change")
    assert counts(db) == (runs, manifest, ticks + 1)                    # one record, nothing sealed
    assert last_tick(db) == ("no_change", None, None, base) and len(runner.dbt_calls) == calls
    assert status_of(db) == (base, None, "no_change")
    assert runner.one_shot("incremental") == (None, "no_change")       # one-shot runs are prechecked too
    assert counts(db) == (runs, manifest, ticks + 2)


@pytest.mark.parametrize("source", ["ledger", "dimension", "fee"])
def test_a_new_row_in_any_input_seals_and_publishes(db, make_runner, source):
    """Control for each of the three counts: one new row in that input alone makes the tick seal."""
    load_phase(db, "fee-reversal", 1)
    runner = make_runner(input_mode="live")
    base, _ = runner.tick()
    assert runner.tick() == (None, "no_change")
    rows = {"ledger": ([{"ref": "x1", "partition": 0, "event": {
                "event_id": "idle-x1", "event_type": "booking_created", "booking_id": "IX1", "booking_version": 1,
                "event_time": "2026-02-01T10:00:00.000000Z", "emitted_at": "2026-02-01T10:00:01.000000Z",
                "schema_version": 1, "booked_at": "2026-02-01T10:00:00.000000Z", "customer_id": "C1",
                "property_id": "P1", "status": "confirmed", "amount_minor": 100, "currency": "EUR"}}], [], []),
            "dimension": ([], [{"dimension_name": "customer", "natural_key": "C9", "revision": 1,
                                "valid_from": "2025-01-01T00:00:00.000000Z", "recorded_at": "2025-01-01T00:00:00.000000Z",
                                "attributes": {"segment": "leisure"}}], []),
            "fee": ([], [], [{"fee_entry_id": "idle-F9", "booking_id": "FB1", "property_id": "P1",
                              "entry_type": "earned", "fee_minor": 5, "currency": "EUR",
                              "effective_at": "2026-02-05T00:00:00.000000Z", "reversed_entry_id": None}])}[source]
    load_batch(db, rows)
    run_id, state = runner.tick()
    assert state == "published" and run_id and pointer(db) == run_id != base
    assert last_tick(db)[:3] == ("ran", None, run_id)


def test_a_stale_source_is_blocked_stale_before_any_seal_even_with_new_rows(db, make_runner):
    """Freshness is evaluated first: with the ledger older than the limit, a tick records
    blocked_stale unsealed although a new fee entry arrived (so the counts differ)."""
    load_phase(db, "fee-reversal", 1)
    runner = make_runner(input_mode="live")
    base, _ = runner.tick()
    load_batch(db, ([], [], [{"fee_entry_id": "idle-F8", "booking_id": "FB1", "property_id": "P1",
                              "entry_type": "earned", "fee_minor": 5, "currency": "EUR",
                              "effective_at": "2026-02-05T00:00:00.000000Z", "reversed_entry_id": None}]))
    later = runner.now() + timedelta(seconds=core.FRESHNESS_S + 60)
    runner.now = lambda: later
    runs, manifest, ticks = counts(db)
    assert runner.tick() == (None, "blocked_stale")
    assert counts(db) == (runs, manifest, ticks + 1)
    assert last_tick(db) == ("blocked_stale", None, None, base) and status_of(db) == (base, None, "blocked_stale")


def test_rebuild_backfill_and_check_runs_bypass_the_precheck(db, make_runner):
    """Unchanged inputs: an operator's rebuild, a backfill and a check still seal and build."""
    load_phase(db, "fee-reversal", 1)
    runner = make_runner(input_mode="live")
    runner.tick()
    runs = counts(db)[0]
    rebuilt, state = runner.one_shot("full", rebuild=True)
    assert state == "published"
    with db.connect() as su:
        first_day = su.execute("SELECT min((booked_at AT TIME ZONE 'UTC')::date) FROM wh.fct_booking WHERE run_id = %s",
                               (rebuilt,)).fetchone()[0]
    backfill, state = runner.one_shot("backfill", (first_day, first_day + timedelta(days=1)))
    assert state == "published"
    checked, state = runner.check()
    assert state == "checked" and counts(db)[0] == runs + 3


def test_a_manifest_that_lost_a_base_row_fails_the_run(db, make_runner):
    """P3: each sealed run's manifest must contain its base's. A row planted in the base's
    manifest that the source tables do not hold is missing from the next manifest, so that run
    fails as a contract error before building anything."""
    load_phase(db, "date-region-move", 1)
    runner = make_runner(input_mode="live")
    base, _ = runner.tick()
    with db.connect() as su:
        su.execute("INSERT INTO ops.manifest_ledger (run_id, event_id, envelope_hash) VALUES (%s, 'planted', %s)",
                   (base, "0" * 64))
    load_phase(db, "date-region-move", 2)
    calls = len(runner.dbt_calls)
    run_id, state = runner.tick()
    assert state == "failed" and states(db, run_id)[-1] == ("failed", "contract")
    assert len(runner.dbt_calls) == calls and pointer(db) == base
    with db.connect() as su:
        detail = su.execute("SELECT detail FROM ops.run_event WHERE run_id = %s ORDER BY event_id DESC LIMIT 1",
                            (run_id,)).fetchone()[0]
    assert detail == "the manifest does not contain its base's (ledger)"
