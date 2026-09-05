"""Rollback with a publication hold, and pruning (U14; R29, KTD10)."""

import json
from datetime import timedelta

import pytest

from tests.runner.support import core, load_phase, pointer, states


def test_a_rollback_holds_publication_until_cleared(db, make_runner):
    load_phase(db, "date-region-move", 1)
    runner = make_runner()
    good, _ = runner.one_shot()
    load_phase(db, "date-region-move", 2)
    bad, state = runner.one_shot("incremental")
    assert state == "published"
    runner.rollback(good, "bad region move")
    assert pointer(db) == good and states(db, bad)[-1] == ("rolled_back", None)
    with db.connect() as su:
        assert su.execute("SELECT run_id, previous_run_id FROM ops.publication_event ORDER BY event_id DESC LIMIT 1").fetchone() \
            == (good, bad)
        assert su.execute("SELECT held FROM ops.publication_hold").fetchone() == (True,)
    assert runner.tick() == (None, "skipped")                       # held: the bad output is not republished
    with db.connect() as su:
        assert su.execute("SELECT outcome, reason FROM ops.tick ORDER BY tick_id DESC LIMIT 1").fetchone() == ("skipped", "held")
    assert pointer(db) == good
    runner.clear_hold()
    following, state = runner.tick()
    assert state == "published" and pointer(db) == following


def test_pruning_refuses_protected_generations(db, make_runner):
    """The plan's rules (M6 review; bases narrowed in KTD71): never the published generation, its
    base, one of the `keep` most recently published, or one published in the last 15 minutes.
    Each refusal names its rule; with the clock 16 minutes on, the unprotected run is pruned."""
    load_phase(db, "date-region-move", 1)
    runner = make_runner()
    first, _ = runner.one_shot()
    load_phase(db, "date-region-move", 2)
    second, _ = runner.one_shot("incremental")
    runner.rollback(first)
    runner.clear_hold()
    third, state = runner.one_shot("incremental")                    # published on base `first`
    assert state == "published"
    for run_id, keep, rule in ((third, 0, "the published generation"), (first, 0, "the published generation's base"),
                               (second, 3, "one of the 3 most recently published"),
                               (second, 2, "published in the last 15 minutes")):
        with pytest.raises(ValueError, match=f"^refusing to prune: {rule}$"):
            runner.prune(run_id, keep)
    later = runner.now() + timedelta(minutes=16)
    runner.now = lambda: later
    rows = runner.prune(second, keep=2)
    assert rows > 0
    with db.connect() as su:
        assert su.execute("SELECT count(*) FROM wh.fct_booking WHERE run_id = %s", (second,)).fetchone() == (0,)
        assert su.execute("SELECT run_id, rows FROM ops.prune_event").fetchall() == [(second, rows)]
    with pytest.raises(ValueError, match="pruned"):
        runner.rollback(second)


def test_a_running_run_or_an_unfinished_replays_baseline_is_never_pruned(db, make_runner):
    """A check run is never published and no run's base, so it is prunable, except while it is
    running or while an unfinished replay names it as its mart baseline."""
    load_phase(db, "date-region-move", 1)
    runner = make_runner()
    runner.one_shot()
    checked, state = runner.check()
    assert state == "checked"
    with db.connect() as su:
        su.execute("INSERT INTO ops.run_event (run_id, state) VALUES (%s, 'running')", (checked,))
    with pytest.raises(ValueError, match="^refusing to prune: a running run$"):
        runner.prune(checked)
    with db.connect() as su:
        su.execute("INSERT INTO ops.run_event (run_id, state) VALUES (%s, 'checked')", (checked,))
        su.execute("INSERT INTO ops.replay (replay_id, topic, start_offsets, stop_offsets, contract_version, "
                   "input_manifest, expected_boundary) VALUES ('r1', 't', '{}', '{}', 1, %s, %s)",
                   ("0" * 64, json.dumps({"marts": {"run_id": checked}})))
    with pytest.raises(ValueError, match="^refusing to prune: the mart baseline of an unfinished replay$"):
        runner.prune(checked)
    with db.connect() as su:
        su.execute("UPDATE ops.replay SET outcome = '{\"status\": \"failed\"}' WHERE replay_id = 'r1'")
    assert runner.prune(checked) > 0


def test_an_old_generation_of_a_finished_incremental_chain_can_be_pruned(db, make_runner):
    """KTD71: being a finished run's base no longer protects a run. In the chain A <- B <- C <- D
    with D published and 16 minutes passed, A and B are pruned, while D's base C is refused. A
    finished run's base becomes protected again while that run is running."""
    load_phase(db, "date-region-move", 1)
    runner = make_runner()
    a, _ = runner.one_shot()
    load_phase(db, "date-region-move", 2)
    b, _ = runner.one_shot("incremental")
    c, _ = runner.one_shot("full", rebuild=True)
    d, state = runner.one_shot("full", rebuild=True)
    assert state == "published" and pointer(db) == d
    with db.connect() as su:
        bases = dict(su.execute("SELECT run_id, base_run_id FROM ops.run_meta").fetchall())
    assert (bases[b], bases[c], bases[d]) == (a, b, c)
    later = runner.now() + timedelta(minutes=16)
    runner.now = lambda: later
    with pytest.raises(ValueError, match="^refusing to prune: the published generation's base$"):
        runner.prune(c, keep=0)
    with db.connect() as su:
        su.execute("INSERT INTO ops.run_event (run_id, state) VALUES (%s, 'running')", (c,))
    with pytest.raises(ValueError, match="^refusing to prune: the base of a running run$"):
        runner.prune(b, keep=0)
    with db.connect() as su:
        su.execute("INSERT INTO ops.run_event (run_id, state) VALUES (%s, 'published')", (c,))
    assert runner.prune(b, keep=0) > 0 and runner.prune(a, keep=0) > 0
    with db.connect() as su:
        assert [r for (r,) in su.execute("SELECT run_id FROM ops.prune_event ORDER BY event_id")] == [b, a]


def test_a_failed_run_is_kept_for_seven_days(db, make_runner):
    """The plan's retention decision: a failed run's outputs stay at least 7 days for diagnosis."""
    load_phase(db, "date-region-move", 1)
    runner = make_runner()
    runner.one_shot()

    def fail(run_id, attempt):
        raise core.StageError("contract", "planted")

    runner.hooks = {"marts": fail}
    failed, state = runner.one_shot("full", rebuild=True)
    assert state == "failed"
    runner.hooks = {}
    with pytest.raises(ValueError, match="^refusing to prune: a failed run younger than 7 days$"):
        runner.prune(failed)
    later = runner.now() + timedelta(days=7, minutes=1)
    runner.now = lambda: later
    assert runner.prune(failed) > 0
