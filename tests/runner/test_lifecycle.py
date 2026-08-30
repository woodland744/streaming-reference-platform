"""The run lifecycle (U13; KTD10, R26-R29): one writer, sealed manifests reused on retry, nothing
published by a failed run, a moved pointer ends superseded, an unchanged manifest is no_change."""

import pytest

from tests.runner.support import core, load_phase, pointer, states


def test_a_tick_while_another_writer_holds_the_lock_is_skipped_and_starts_nothing(db, make_runner):
    """AE8: a lock-holder connection holds the writer lock; the tick records skipped/lock_held, seals
    no manifest and starts no dbt process. Control: once released, the next tick runs."""
    load_phase(db, "fee-reversal", 1)
    runner = make_runner()
    holder = db.connect()
    holder.execute("SELECT pg_advisory_lock(%s)", (core.LOCK_KEY,))
    try:
        assert runner.tick() == (None, "skipped")
        with db.connect() as su:
            assert su.execute("SELECT outcome, reason, run_id FROM ops.tick").fetchall() == [("skipped", "lock_held", None)]
            assert su.execute("SELECT count(*) FROM ops.run").fetchone() == (0,)
        assert runner.dbt_calls == []
    finally:
        holder.close()
    run_id, state = runner.tick()
    assert state == "published" and pointer(db) == run_id and len(runner.dbt_calls) == 2


def test_a_retried_stage_reuses_the_sealed_manifest(db, make_runner):
    """R27: facts fails transiently on attempt 1 while new events arrive; attempt 2 builds the
    sealed manifest, not the moving source: the new events are in the ledger, not in the run."""
    load_phase(db, "date-region-move", 1)

    def flaky(run_id, attempt):
        if attempt == 1:
            load_phase(db, "date-region-move", 2)
            raise core.StageError("transient", "terminating connection due to administrator command")

    runner = make_runner(input_mode="live", hooks={"facts": flaky}, sleep=lambda s: None)
    assert runner.acquire()
    run_id, state = runner.run("full")
    assert state == "published"
    with db.connect() as su:
        stages = su.execute("SELECT stage, attempt, status, error_category FROM ops.stage WHERE run_id = %s "
                            "ORDER BY stage_id", (run_id,)).fetchall()
        assert stages[:3] == [("seal", 1, "succeeded", None), ("facts", 1, "failed", "transient"),
                              ("facts", 2, "succeeded", None)]
        events = {e for (e,) in su.execute("SELECT event_id FROM wh.fct_booking_event WHERE run_id = %s", (run_id,))}
        ledger = {e for (e,) in su.execute("SELECT event_id FROM ingest.ledger")}
        assert events == {"dm-e1", "dm-e2"} and ledger == {"dm-e1", "dm-e2", "dm-e3"}
        assert su.execute("SELECT ledger_rows FROM ops.run WHERE run_id = %s", (run_id,)).fetchone() == (2,)


def test_a_failure_between_facts_and_marts_publishes_nothing(db, make_runner):
    """R29, M6 exit: the marts stage fails (a contract error, so no retry); the prior generation
    stays published, the failed run has no published row, and its facts stay for diagnosis."""
    load_phase(db, "date-region-move", 1)
    runner = make_runner()
    first, state = runner.one_shot()
    assert state == "published"
    load_phase(db, "date-region-move", 2)

    def broken(run_id, attempt):
        raise core.StageError("contract", "injected contract error")

    runner.hooks = {"marts": broken}
    failed, state = runner.one_shot()
    assert state == "failed" and states(db, failed)[-1] == ("failed", "contract")
    assert pointer(db) == first
    with db.connect() as su:
        attempts = su.execute("SELECT count(*) FROM ops.stage WHERE run_id = %s AND stage = 'marts'", (failed,)).fetchone()
        assert attempts == (1,)                                       # a contract error is not retried
        published = su.execute("SELECT count(*) FROM published.mart_booking_daily WHERE run_id = %s", (failed,)).fetchone()
        facts = su.execute("SELECT count(*) FROM wh.fct_booking WHERE run_id = %s", (failed,)).fetchone()
        assert published == (0,) and facts == (2,)
        assert su.execute("SELECT count(*) FROM wh.mart_booking_daily WHERE run_id = %s", (failed,)).fetchone() == (0,)


def test_a_publication_against_a_moved_pointer_ends_superseded(db, make_runner):
    load_phase(db, "fee-reversal", 1)
    runner = make_runner()
    from tests.analytics import compare

    def move_pointer(run_id, attempt):
        with db.connect("warehouse_runner") as wh:
            compare.seal(wh, "elsewhere")
            assert compare.publish_clean(wh, "elsewhere")

    runner.hooks = {"publish": move_pointer}
    run_id, state = runner.one_shot()
    assert state == "superseded" and pointer(db) == "elsewhere"
    assert states(db, run_id) == [("running", None), ("superseded", None)]


def test_an_unchanged_manifest_records_no_change_and_no_generation(db, make_runner):
    load_phase(db, "fee-reversal", 1)
    runner = make_runner()
    first, _ = runner.one_shot()
    calls = len(runner.dbt_calls)
    second, state = runner.one_shot("incremental")
    assert (second, state) == (None, "no_change") and pointer(db) == first and len(runner.dbt_calls) == calls
    with db.connect() as su:
        assert su.execute("SELECT count(*) FROM ops.publication").fetchone() == (1,)
        assert su.execute("SELECT count(*) FROM ops.run").fetchone() == (1,)              # unsealed (KTD68)


@pytest.mark.parametrize("abort_state", ["blocked_unresolved"])
def test_a_fixture_run_with_unresolved_keys_is_blocked_and_the_prior_generation_stays(db, make_runner, abort_state):
    """AE6: missing-parent phase 2 leaves a fee without its booking; the fixture run is blocked
    and phase 1's generation stays published."""
    load_phase(db, "missing-parent", 1)
    runner = make_runner()
    first, _ = runner.one_shot()
    load_phase(db, "missing-parent", 2)
    blocked, state = runner.one_shot()
    assert state == abort_state and pointer(db) == first
    with db.connect() as su:
        assert su.execute("SELECT count(*) FROM wh.unresolved_keys WHERE run_id = %s", (blocked,)).fetchone()[0] == 2


def test_a_runner_without_a_work_dir_leaves_no_temporary_directory(db, make_runner, tmp_path, monkeypatch):
    """The service runs with no work_dir: each run's dbt target and logs go to one temporary
    directory that is removed when the run ends, failed runs included. Control: with a work_dir,
    the caller's directory is used and kept."""
    import tempfile

    temp = tmp_path / "temp"
    temp.mkdir()
    monkeypatch.setattr(tempfile, "tempdir", str(temp))
    load_phase(db, "fee-reversal", 1)
    runner = make_runner()
    runner.work_dir = None
    seen = []

    def look(run_id, attempt):
        seen.append(sorted(p.name for p in temp.iterdir()))

    runner.hooks = {"marts": look}
    first, state = runner.one_shot()
    assert state == "published"

    def fail(run_id, attempt):
        raise core.StageError("contract", "planted")

    runner.hooks = {"marts": fail}
    _, state = runner.one_shot("full", rebuild=True)
    assert state == "failed"
    assert len(seen) == 1 and len(seen[0]) == 1 and seen[0][0].startswith("srp-runner-")
    assert list(temp.iterdir()) == []
    kept = tmp_path / "kept"
    runner.work_dir, runner.hooks = kept, {}
    _, state = runner.one_shot("full", rebuild=True)
    assert state == "published" and (kept / "target").is_dir() and list(temp.iterdir()) == []


def test_every_run_scoped_table_is_indexed_by_run(db, make_runner):
    """KTD67: each wh table holds every retained generation and is read and replaced by run_id, so
    the materialization indexes run_id once; a second build of the same tables adds none."""
    load_phase(db, "fee-reversal", 1)
    runner = make_runner()
    runner.one_shot()

    def indexes():
        with db.connect() as su:
            return sorted(su.execute(
                "SELECT tablename, indexdef FROM pg_indexes WHERE schemaname = 'wh'").fetchall())

    first = indexes()
    with db.connect() as su:
        tables = core.run_tables(su)
    assert [t for t, _ in first] == tables and len(tables) > 10
    assert all(d.endswith(f"wh.{t} USING btree (run_id)") for t, d in first), first
    runner.one_shot("full", rebuild=True)
    assert indexes() == first
