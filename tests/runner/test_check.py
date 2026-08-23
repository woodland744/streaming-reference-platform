"""The build-only check run and the replay record's mart check (U15; R11, KTD64): a check run
builds and validates like any run, publishes nothing and ends `checked`; a replay is complete only
when a check run over the replayed ledger has the baseline's manifest and logical marts."""

import json
import sys
from datetime import timedelta

import pytest

from tests.runner.support import REPO, core, load_batch, logical, pointer, states

sys.path.insert(0, str(REPO / "scripts"))
import recovery_steps  # noqa: E402

from producer import scenarios  # noqa: E402


def emissions_only(db, name="fee-reversal"):
    """A stream scenario's input: the ledger only, no source revisions or fee entries."""
    load_batch(db, (scenarios.load(name)["emissions"], [], []))


def test_a_check_run_builds_and_validates_but_never_publishes(db, make_runner):
    """A check over a stale live source still builds (freshness gates publication, and a check
    publishes nothing), skips the no_change shortcut, records no publish stage, and does not show
    as a blocked run on the dashboard. Control: a tick on the same stale source is blocked_stale."""
    emissions_only(db)
    runner = make_runner(input_mode="live")
    base, state = runner.one_shot("full")
    assert state == "published"
    later = runner.now() + timedelta(seconds=core.FRESHNESS_S + 60)
    runner.now = lambda: later
    checked, state = runner.check()
    assert state == "checked" and pointer(db) == base
    assert states(db, checked) == [("running", None), ("checked", None)]
    with db.connect() as su:
        stages = [r for (r,) in su.execute("SELECT stage FROM ops.stage WHERE run_id = %s ORDER BY stage_id", (checked,))]
        hashes = {h for (h,) in su.execute("SELECT manifest_hash FROM ops.run WHERE run_id IN (%s, %s)", (base, checked))}
        status = su.execute("SELECT run_id, last_state FROM published.status").fetchone()
    assert stages == ["seal", "facts", "marts", "validate"]
    assert len(hashes) == 1 and logical(db, checked) == logical(db, base)
    assert status == (base, None)
    stale, state = runner.tick()
    assert state == "blocked_stale" and pointer(db) == base, (stale, state)


def seed_replay(db, boundary):
    with db.connect() as su:
        su.execute("INSERT INTO ops.replay (replay_id, topic, start_offsets, stop_offsets, contract_version, "
                   "input_manifest, expected_boundary) VALUES ('r1', 't', '{\"0\": 0}', '{\"0\": 0}', 1, %s, %s)",
                   ("0" * 64, json.dumps(boundary)))


def boundary_of(db):
    with db.connect() as su:
        return su.execute("SELECT expected_boundary FROM ops.replay WHERE replay_id = 'r1'").fetchone()[0]


def verify(db, tmp_path):
    report = tmp_path / "replay.json"
    status = recovery_steps.replay_verify(db.name, "r1", "replay-job", str(report))
    with db.connect() as su:
        completed = su.execute("SELECT completed_at IS NOT NULL FROM ops.replay").fetchone()[0]
    return status, json.loads(report.read_bytes()), completed


def boundary(db):
    with db.connect() as su:
        digests = dict(zip(("ledger", "rejection", "state"), su.execute(recovery_steps.DIGESTS).fetchone()))
    return {**digests, "marts": recovery_steps.mart_boundary(db.name)}


def test_the_replay_mart_check_completes_a_replay_whose_marts_are_unchanged(db, tmp_path):
    emissions_only(db)
    seed_replay(db, boundary(db))
    status, report, completed = verify(db, tmp_path)
    assert (status, report["status"], completed) == (0, "passed", True), report["failures"]
    marts = report["marts"]
    assert marts["check_run"] != marts["base_run"] and states(db, marts["check_run"])[-1] == ("checked", None)
    assert pointer(db) == marts["base_run"] and marts["differ"] == []
    recorded = json.loads(json.dumps(boundary_of(db)["marts"]["tables"]))
    assert {t: v["checksum"] for t, v in marts["tables"].items()} == recorded and "fct_booking" in recorded


@pytest.mark.parametrize("plant", ["published_row", "recorded_checksum"])
def test_a_changed_mart_fails_the_replay_mart_check(db, tmp_path, plant):
    """Planted errors, with the ledger untouched so only the mart comparison can see them: the
    published baseline's fct_booking row is altered after the record was made, or the record's
    fct_booking checksum is not what the baseline built."""
    emissions_only(db)
    recorded = boundary(db)
    if plant == "recorded_checksum":
        recorded["marts"]["tables"]["fct_booking"] = "0" * 64
    seed_replay(db, recorded)
    if plant == "published_row":
        with db.connect() as su:
            n = su.execute("UPDATE wh.fct_booking SET amount_minor = amount_minor + 1 WHERE run_id = %s "
                           "AND booking_id = (SELECT min(booking_id) FROM wh.fct_booking WHERE run_id = %s)",
                           (pointer(db), pointer(db))).rowcount
        assert n == 1
    status, report, completed = verify(db, tmp_path)
    assert (status, report["status"], completed) == (1, "failed", False)
    assert report["failures"] == ["marts differ from the baseline in: fct_booking"], report["failures"]


def test_a_moved_manifest_fails_the_replay_mart_check(db, tmp_path):
    """A record whose recorded manifest hash is not the check run's (as after a replay that
    applied something) fails on the manifest, whatever the marts show."""
    emissions_only(db)
    recorded = boundary(db)
    recorded["marts"]["manifest_hash"] = "0" * 64
    seed_replay(db, recorded)
    status, report, completed = verify(db, tmp_path)
    assert (status, report["status"], completed) == (1, "failed", False)
    assert report["failures"] == ["the check run's manifest is not the baseline's"], report["failures"]


def test_a_replay_record_without_a_mart_baseline_is_never_complete(db, tmp_path):
    emissions_only(db)
    recorded = boundary(db)
    del recorded["marts"]
    seed_replay(db, recorded)
    status, report, completed = verify(db, tmp_path)
    assert (status, report["status"], completed) == (1, "failed", False)
    assert report["failures"] == ["the replay record has no mart baseline"], report["failures"]
