"""Rollback with a publication hold, and pruning (U14; R29, KTD10)."""

import pytest

from tests.runner.support import load_phase, pointer, states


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
    load_phase(db, "date-region-move", 1)
    runner = make_runner()
    first, _ = runner.one_shot()
    load_phase(db, "date-region-move", 2)
    second, _ = runner.one_shot("incremental")
    runner.rollback(first)
    runner.clear_hold()
    third, state = runner.one_shot("incremental")                    # published on base `first`
    assert state == "published"
    for run_id, keep in ((third, 1), (first, 1), (second, 3)):         # published, base, recently published
        with pytest.raises(ValueError, match="refusing to prune"):
            runner.prune(run_id, keep)
    rows = runner.prune(second, keep=2)
    assert rows > 0
    with db.connect() as su:
        assert su.execute("SELECT count(*) FROM wh.fct_booking WHERE run_id = %s", (second,)).fetchone() == (0,)
        assert su.execute("SELECT run_id, rows FROM ops.prune_event").fetchall() == [(second, rows)]
    with pytest.raises(ValueError, match="pruned"):
        runner.rollback(second)
