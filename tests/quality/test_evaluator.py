"""The SLO evaluator and sampler (U17; R35, R37, KTD72). The first tests are controlled-clock
SIMULATIONS: their samples are written by the test, not observed, and say nothing about a real
run. The database tests check the shared freshness view and the data checks on a migrated
database; the sampler test takes real samples on a controlled clock."""

import json
from datetime import datetime, timedelta, timezone

import pytest

from quality import evaluator, sampler
from tests.runner.support import core, dsn, load_batch, load_phase, pointer

T0 = datetime(2026, 10, 13, 12, 0, tzinfo=timezone.utc)
WINDOW = {"kind": "reference", "period_s": 60, "samples": 30, "sample_tolerance_s": 30,
          "first_sample_at": T0.isoformat(),
          "objectives": {"source_freshness_s": 30, "analytical_freshness_s": 120, "good": [29, 30]},
          "exclusions": [], "rolling_alert": {"slots": 5, "bad": 2}}


def samples(source_age=5, analytical_age=60, skip=(), overrides=None):
    """Simulated samples: one per slot, taken 1 s after schedule, ages as given."""
    out = []
    for slot in range(30):
        if slot in skip:
            continue
        at = T0 + timedelta(seconds=60 * slot + 1)
        s = {"slot": slot, "scheduled_at": at - timedelta(seconds=1), "sampled_at": at,
             "source_newest": at - timedelta(seconds=source_age), "analytical_newest": at - timedelta(seconds=analytical_age)}
        s.update((overrides or {}).get(slot, {}))
        out.append(s)
    return out


def result(window, rows, indicator="source_freshness"):
    return evaluator.evaluate_freshness(window, rows)[indicator]


def test_simulation_thirty_good_samples_pass():
    r = result(WINDOW, samples())
    assert (r["numerator"], r["denominator"], r["missed"], r["passed"]) == (30, 30, 0, True)
    assert result(WINDOW, samples(), "analytical_freshness")["passed"]


def test_simulation_one_missing_sample_still_passes_and_is_reported():
    r = result(WINDOW, samples(skip={7}))
    assert (r["numerator"], r["denominator"], r["missed"], r["passed"]) == (29, 30, 1, True)
    assert r["slots"][7]["reason"] == "missed"


def test_simulation_a_late_sample_is_a_missed_one():
    late = {3: {"sampled_at": T0 + timedelta(seconds=60 * 3 + 31)}}
    r = result(WINDOW, samples(overrides=late))
    assert r["slots"][3]["reason"] == "missed" and r["numerator"] == 29


def test_simulation_two_bad_samples_fail():
    stale = {4: {"source_newest": T0}, 9: {"source_newest": T0}}
    r = result(WINDOW, samples(overrides=stale))
    assert (r["numerator"], r["denominator"], r["bad"]["stale"], r["passed"]) == (28, 30, 2, False)


def test_simulation_an_empty_ledger_is_bad():
    empty = {s: {"source_newest": None, "analytical_newest": None} for s in range(30)}
    r = result(WINDOW, samples(overrides=empty))
    assert (r["numerator"], r["bad"]["empty"], r["passed"]) == (0, 30, False)


def test_simulation_a_declared_pause_counts_its_slots_bad_even_when_their_ages_are_fresh():
    """A declared, injected 150 s pause from 12:10:00 covers the slots at 12:10, 12:11 and 12:12:
    they count bad (paused) whatever their ages, so the objective fails. An exclusion of 12:11 to
    12:13 removes two of them from the count; the third is still charged."""
    window = {**WINDOW, "pause": {"from": (T0 + timedelta(minutes=10)).isoformat(), "seconds": 150}}
    pause = evaluator.pause_interval(window)
    r = evaluator.evaluate_freshness(window, samples(), pause=pause)["source_freshness"]
    assert [s["slot"] for s in r["slots"] if s.get("reason") == "paused"] == [10, 11, 12]
    assert (r["numerator"], r["denominator"], r["bad"]["paused"], r["passed"]) == (27, 30, 3, False)
    assert r["rolling_alerts"] == [{"raised_at_slot": 11, "bad_in_last": [2, 5]}]
    excluded = {**window, "exclusions": [{"from": (T0 + timedelta(minutes=11)).isoformat(),
                                          "to": (T0 + timedelta(minutes=13)).isoformat(), "reason": "planned idle"}]}
    r = evaluator.evaluate_freshness(excluded, samples(), pause=pause)["source_freshness"]
    assert (r["numerator"], r["denominator"], r["excluded"], r["bad"]["paused"]) == (27, 28, 2, 1)
    assert evaluator.evaluate_freshness(window, samples())["source_freshness"]["numerator"] == 30   # control: no pause given


def test_simulation_the_pause_comes_from_the_producer_manifest():
    """The reference window declares the pause by event index; its time is the producer's start plus
    index × 200 ms. Without a manifest saying when the stream started, the evaluation refuses."""
    window = {**WINDOW, "pause": {"after_event_index": 4500, "seconds": 90}}
    manifest = {"generated": {"start": (T0 - timedelta(minutes=2)).isoformat(), "pause": {"at": 4500, "seconds": 90}}}
    begin, end = evaluator.pause_interval(window, [manifest])
    assert (begin, end) == (T0 + timedelta(minutes=13), T0 + timedelta(minutes=14, seconds=30))
    with pytest.raises(ValueError, match="no producer manifest"):
        evaluator.pause_interval(window, [])
    saved = {"definition": window, "checks": {"c": {"passed": True}},
             "samples": [{**s, "scheduled_at": s["scheduled_at"].isoformat(), "sampled_at": s["sampled_at"].isoformat(),
                          "source_newest": s["source_newest"].isoformat(),
                          "analytical_newest": s["analytical_newest"].isoformat()} for s in samples()]}
    out = evaluator.recompute(saved, [manifest])
    paused = [s["slot"] for s in out["freshness"]["analytical_freshness"]["slots"] if s.get("reason") == "paused"]
    assert paused == [13, 14] and out["freshness"]["analytical_freshness"]["numerator"] == 28 and out["recomputed"]


def test_simulation_an_open_ended_window_charges_a_gap_and_counts_to_its_last_slot():
    """An open-ended window has no declared count: it is evaluated up to its highest recorded slot,
    so slot 2 missing between slots 1 and 3 is a missed sample, not left out."""
    window = {**WINDOW, "samples": None}
    rows = [s for s in samples() if s["slot"] in (0, 1, 3)]
    assert evaluator.slot_count(window, rows) == 4 and evaluator.slot_count(window, []) == 0
    r = evaluator.evaluate_freshness(window, rows, evaluator.slot_count(window, rows))["source_freshness"]
    assert (r["numerator"], r["denominator"], r["missed"]) == (3, 4, 1) and r["slots"][2]["reason"] == "missed"


def test_a_rebuild_of_old_input_does_not_raise_analytical_freshness(db, make_runner):
    """published.freshness takes the newest emitted_at of the published manifest: a rebuild
    published a minute later has the same input and the same analytical input age, while its
    seal time (the old status source_cutoff) moved."""
    load_phase(db, "fee-reversal", 1)
    runner = make_runner()
    first, _ = runner.one_shot()
    with db.connect() as su:
        before = su.execute("SELECT analytical_newest, source_newest FROM published.freshness").fetchone()
        sealed_before = su.execute("SELECT source_cutoff FROM published.status").fetchone()[0]
    rebuilt, state = runner.one_shot("full", rebuild=True)
    assert state == "published" and pointer(db) == rebuilt != first
    with db.connect() as su:
        after = su.execute("SELECT analytical_newest, source_newest FROM published.freshness").fetchone()
        sealed_after, cutoff = su.execute("SELECT source_cutoff, input_cutoff FROM published.status").fetchone()
        newest = su.execute("SELECT max(emitted_at) FROM ingest.ledger").fetchone()[0]
    assert after == before and after[0] == newest == cutoff
    assert sealed_after > sealed_before


def test_completeness_flags_a_withheld_event_and_ignores_declared_invalid_ones(db, make_runner):
    events = [{"ref": f"x{i}", "partition": 0, "event": {
        "event_id": f"cp-{i}", "event_type": "booking_created", "booking_id": f"CP{i}", "booking_version": 1,
        "event_time": "2026-09-01T10:00:00.000000Z", "emitted_at": "2026-09-01T10:00:01.000000Z", "schema_version": 1,
        "booked_at": "2026-09-01T10:00:00.000000Z", "customer_id": "C1", "property_id": "P1", "status": "confirmed",
        "amount_minor": 100, "currency": "EUR"}} for i in range(4)]
    load_batch(db, (events[:3], [], []))                               # cp-3 is withheld
    assert make_runner(input_mode="live").one_shot()[1] == "published"
    manifest = {"final_emission_at": datetime.now(timezone.utc).isoformat(),
                "emissions": [{"event_id": f"cp-{i}"} for i in range(4)] + [{"event_id": "cp-bad"}]}
    eligible, closure = evaluator.eligible_events([manifest], {"cp-bad"})
    with db.connect() as su:
        checks = evaluator.data_checks(su, eligible, closure + timedelta(seconds=60))
    assert checks["completeness"] == {**checks["completeness"], "numerator": 3, "denominator": 4,
                                      "missing": ["cp-3"], "passed": False}
    with db.connect() as su:                                            # control: nothing withheld
        assert evaluator.data_checks(su, eligible[:3], closure + timedelta(seconds=60))["completeness"]["passed"]


def test_the_sampler_freezes_the_window_before_sampling_and_records_raw_inputs(db, make_runner):
    load_phase(db, "fee-reversal", 1)
    make_runner(input_mode="live").one_shot()
    clock = [datetime.now(timezone.utc) + timedelta(seconds=5)]          # slot 0 falls after the freeze
    window = {**WINDOW, "samples": 3, "first_sample_at": clock[0].isoformat()}

    def sleep(seconds):
        clock[0] += timedelta(seconds=seconds)

    import psycopg

    taken = sampler.run(lambda: psycopg.connect(dsn(db), autocommit=True), "w1", window,
                        now=lambda: clock[0], sleep=sleep)
    with db.connect() as su:
        frozen = su.execute("SELECT definition, definition_sha256, frozen_at FROM ops.slo_window").fetchone()
        rows = su.execute("SELECT slot, scheduled_at, source_newest FROM ops.slo_sample ORDER BY slot").fetchall()
        newest = su.execute("SELECT max(emitted_at) FROM ingest.ledger").fetchone()[0]
    assert frozen[0] == window and frozen[1] == sampler.digest(window)
    assert [r[0] for r in rows] == [0, 1, 2] and all(r[2] == newest for r in rows) and len(taken) == 3
    with pytest.raises(Exception):                                      # a window is frozen once
        with psycopg.connect(dsn(db), autocommit=True) as conn:
            sampler.freeze(conn, "w1", {**window, "samples": 30})
    report = evaluator.report(db.connect(), "w1")
    assert report["first_sample_after_freeze"] and report["definition_sha256"] == frozen[1]
    assert json.loads(json.dumps(report, default=str))["window_id"] == "w1"
