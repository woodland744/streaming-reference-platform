"""The schedule, live freshness and the dashboard status (U15; R26, R34, KTD10, AE4, AE6)."""

import sys
from datetime import datetime, timedelta, timezone

from tests.runner.support import REPO, core, load_phase, pointer

sys.path.insert(0, str(REPO / "booking-analytics" / "dashboard"))
import status  # noqa: E402
from runner import schedule  # noqa: E402


class Clock:
    def __init__(self, start):
        self.t = start

    def now(self):
        return self.t

    def sleep(self, seconds):
        self.t += timedelta(seconds=seconds)


def test_ticks_are_minute_aligned_and_each_missed_tick_is_one_skip(db, make_runner):
    """A run that takes 150 s from the 12:01 tick: the 12:02 and 12:03 ticks fell due while it held
    the lock, so each is recorded skipped/lock_held, and the next tick runs at 12:04."""
    load_phase(db, "fee-reversal", 1)
    clock = Clock(datetime(2026, 10, 13, 12, 0, 20, tzinfo=timezone.utc))
    runner = make_runner(now=clock.now, sleep=clock.sleep)
    real_tick = runner.tick

    def slow_tick(scheduled_at=None, build_mode="incremental"):
        result = real_tick(scheduled_at, build_mode)
        clock.sleep(150)
        return result
    runner.tick = slow_tick
    ticks = schedule.Scheduler(runner).run_ticks(4)
    minute = lambda m: datetime(2026, 10, 13, 12, m, tzinfo=timezone.utc)  # noqa: E731
    assert [t for t, _ in ticks] == [minute(1), minute(2), minute(3), minute(4)]
    assert [o for _, o in ticks][1:3] == ["skipped", "skipped"] and ticks[0][1] == "published"
    with db.connect() as su:
        rows = su.execute("SELECT scheduled_at, outcome, reason FROM ops.tick ORDER BY scheduled_at").fetchall()
    assert [(r[0], r[1], r[2]) for r in rows[:3]] == [(minute(1), "ran", None), (minute(2), "skipped", "lock_held"),
                                                       (minute(3), "skipped", "lock_held")]


def test_a_stalled_live_source_is_blocked_stale_not_no_change(db, make_runner):
    """KTD10: with no new events and the clock past the freshness limit, the next live tick
    records blocked_stale even though its manifest equals the published one; the pointer stays and
    the dashboard's input age keeps rising. Both outcomes are the tick's record, unsealed (KTD68)."""
    load_phase(db, "fee-reversal", 1)
    clock = Clock(datetime.now(timezone.utc))
    runner = make_runner(input_mode="live", now=clock.now, sleep=clock.sleep)
    published, state = runner.tick()
    assert state == "published"
    with db.connect("dashboard_reader") as dash:
        before = status.status(dash, clock.now())
    clock.sleep(core.FRESHNESS_S + 60)
    stale, state = runner.tick()
    assert (stale, state) == (None, "blocked_stale") and pointer(db) == published
    with db.connect("dashboard_reader") as dash:
        after = status.status(dash, clock.now())
    assert after["run_id"] == published and after["age_s"] > before["age_s"] + core.FRESHNESS_S
    assert after["blocked"] == "blocked_stale" and after["last_run_id"] is None
    assert "last tick: blocked_stale" in status.line(after)
    clock.t = datetime.now(timezone.utc)                       # control: fresh again, unchanged manifest
    _, state = runner.tick()
    assert state == "no_change"


def test_a_fixture_run_is_labelled_closed_input_not_stale(db, make_runner):
    load_phase(db, "fee-reversal", 1)
    run_id, _ = make_runner().one_shot()
    later = datetime.now(timezone.utc) + timedelta(hours=5)
    with db.connect("dashboard_reader") as dash:
        s = status.status(dash, later)
    assert s["input_label"] == "closed input, not live" and s["blocked"] is None and s["run_id"] == run_id


def test_a_blocked_fixture_run_shows_on_the_prior_generation(db, make_runner):
    """AE6: the missing fee parent blocks the fixture run; the dashboard still shows phase 1's run,
    with the blocked run and its reason."""
    load_phase(db, "missing-parent", 1)
    runner = make_runner()
    first, _ = runner.one_shot()
    load_phase(db, "missing-parent", 2)
    blocked, state = runner.one_shot()
    with db.connect("dashboard_reader") as dash:
        s = status.status(dash)
    assert state == "blocked_unresolved" and s["run_id"] == first and s["last_run_id"] == blocked
    assert s["blocked"] == "blocked_unresolved"


def test_late_events_reconcile_once_published_and_a_rejected_one_never_pends(db, make_runner):
    """AE4: late1 was routed late; it is pending until a published run includes it, then reconciled
    and in the booking mart. late2 was rejected (restore_after_delete): rejected, not pending."""
    load_phase(db, "late", 1)
    with db.connect() as su:
        for ref_event, booking in (("lt-late1", "LB1"), ("lt-late2", "LB7")):
            su.execute("INSERT INTO ingest.late_route (event_id, envelope_hash, booking_id, event_time, window_start) "
                       "SELECT %s, envelope_hash, %s, event_time, date_trunc('minute', event_time) "
                       "FROM ingest.ledger WHERE event_id = %s "
                       "UNION ALL SELECT %s, envelope_hash, %s, now(), date_trunc('minute', now()) "
                       "FROM ingest.rejection WHERE identity = %s",
                       (ref_event, booking, ref_event, ref_event, booking, ref_event))
    reconciliation = lambda: dict(db.connect("dashboard_reader").execute(  # noqa: E731
        "SELECT event_id, status FROM published.reconciliation ORDER BY event_id").fetchall())
    assert reconciliation() == {"lt-late1": "pending", "lt-late2": "rejected"}
    run_id, state = make_runner(input_mode="live").one_shot()
    assert state == "published"
    assert reconciliation() == {"lt-late1": "reconciled", "lt-late2": "rejected"}
    with db.connect() as su:
        lb1 = su.execute("SELECT booking_version, amount_minor, status FROM wh.fct_booking WHERE run_id = %s "
                         "AND booking_id = 'LB1'", (run_id,)).fetchone()
        confirmed = su.execute("SELECT sum(amount_minor) FROM wh.fct_booking WHERE run_id = %s AND status = 'confirmed'",
                               (run_id,)).fetchone()[0]
        mart = su.execute("SELECT sum(active_booking_value_minor) FROM published.mart_booking_daily WHERE run_id = %s",
                          (run_id,)).fetchone()[0]
    # the late version of LB1 is the confirmed fact, and the published mart is exactly the run's
    # confirmed facts, LB1's 11500 included
    assert lb1 == (2, 11500, "confirmed") and mart == confirmed


def test_the_schedule_command_runs_its_bounded_ticks(db, monkeypatch, capsys):
    """`python -m runner.cli schedule --ticks 2` (the compose service and the scheduled scenario):
    two ticks, each recorded, then exit 0. Ticks fall due at once here (next_tick and the sleep
    patched), and without input both are blocked_stale, unsealed (KTD68)."""
    from runner import cli

    made = cli.runner_from_env

    def no_sleep(input_mode):
        r = made(input_mode)
        r.sleep = lambda s: None
        return r

    monkeypatch.setenv("SRP_DBNAME", db.name)
    monkeypatch.setattr(cli, "runner_from_env", no_sleep)
    monkeypatch.setattr(schedule.Scheduler, "next_tick", lambda self, after: after)
    assert cli.main(["schedule", "--ticks", "2"]) == 0
    with db.connect() as su:
        ticks = su.execute("SELECT outcome, run_id FROM ops.tick ORDER BY tick_id").fetchall()
        runs = su.execute("SELECT count(*) FROM ops.run").fetchone()[0]
    assert ticks == [("blocked_stale", None), ("blocked_stale", None)] and runs == 0
