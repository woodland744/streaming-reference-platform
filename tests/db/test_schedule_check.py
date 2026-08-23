"""The live scheduled run's judgment (U15, KTD62): each rule of recovery_steps.judge_schedule is
reached on its own with facts that break only that rule, so the multi-minute scheduled scenario
is not its only test."""

import copy
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO / "scripts"))

import recovery_steps  # noqa: E402


def tick(minute, state, mode="incremental", run=None, outcome="ran", reason=None):
    return {"scheduled_at": f"2026-10-13T12:{minute:02d}:00+00:00", "outcome": outcome, "reason": reason,
            "run_id": run or (f"r{minute}" if outcome == "ran" else None), "state": state if outcome == "ran" else None,
            "build_mode": mode if outcome == "ran" else None}


GOOD = {
    "ticks": [tick(1, "published", "full"), tick(2, "published"), tick(3, "no_change"),
              tick(4, "blocked_stale"), tick(5, "blocked_stale"), tick(6, "blocked_stale")],
    "pointer": "r2", "pointer_events": 400, "ledger_events": 400,
    "status": {"run_id": "r2", "last_state": "blocked_stale", "input_mode": "live", "age_s": 250},
}


def broken(change):
    facts = copy.deepcopy(GOOD)
    change(facts)
    return facts


def test_a_good_scheduled_run_passes():
    out = recovery_steps.judge_schedule(GOOD, 400, 6)
    assert out["states"] == ["published", "published", "no_change", "blocked_stale", "blocked_stale", "blocked_stale"]


def test_a_skip_for_an_overrun_tick_is_allowed():
    facts = broken(lambda f: f["ticks"].__setitem__(2, tick(3, None, outcome="skipped", reason="lock_held")))
    assert recovery_steps.judge_schedule(facts, 400, 6)["states"][2] == "skipped"


@pytest.mark.parametrize(("change", "message"), [
    (lambda f: f["ticks"].pop(), "5 ticks recorded, not 6"),
    (lambda f: f["ticks"][3].update(scheduled_at="2026-10-13T12:04:30+00:00"), "not minute-aligned"),
    (lambda f: [t.update(scheduled_at=f"2026-10-13T12:{2 * i + 1:02d}:00+00:00") for i, t in enumerate(f["ticks"])],
     "ticks are not 60 s apart"),
    (lambda f: f["ticks"].__setitem__(2, tick(3, None, outcome="skipped", reason="held")), "skipped for held"),
    (lambda f: f["ticks"][0].update(build_mode="incremental"), "the first tick did not publish a full run"),
    (lambda f: f["ticks"][2].update(state="failed"), "unexpected state failed"),
    (lambda f: f["ticks"][1].update(state="no_change"), "no incremental run was published"),
    (lambda f: f["ticks"][5].update(state="no_change"), "the last tick is no_change, not blocked_stale"),
    (lambda f: f["ticks"][4].update(state="no_change"), "no_change after blocked_stale"),
    (lambda f: f.update(pointer="r1"), "the pointer is r1, not the last published run r2"),
    (lambda f: f.update(pointer_events=200), "the published manifest holds 200 events, the ledger 400, the stream 400"),
    (lambda f: f["status"].update(last_state=None), "the status line shows no blocked run"),
    (lambda f: f["status"].update(age_s=100), "the input age 100 s is not past"),
], ids=["count", "aligned", "spacing", "held", "first-full", "state", "incremental", "last-stale",
        "stale-then-no-change", "pointer", "manifest", "status-blocked", "status-age"])
def test_each_rule_fails_on_its_own(change, message):
    with pytest.raises(AssertionError, match=message):
        recovery_steps.judge_schedule(broken(change), 400, 6)


def test_the_freshness_limit_is_the_runners():
    sys.path.insert(0, str(REPO / "warehouse-runner"))
    from runner import core

    assert recovery_steps.FRESHNESS_S == core.FRESHNESS_S
