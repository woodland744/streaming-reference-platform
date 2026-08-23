"""The recovery assertions (U8, KTD48, KTD50) on seeded databases: each failure branch is reached
on its own, so the multi-minute stream runs are not their only test."""

import json
import sys
from pathlib import Path

import psycopg
import pytest

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO / "scripts"))

import recovery_steps  # noqa: E402

CRASH = {"expected": {"recovery": {"kind": "taskmanager_halt", "halt_after_commits": 15, "min_noop_reapplications": 5}}}
JM = {"expected": {"recovery": {"kind": "jobmanager_restart", "min_noop_reapplications": 5}}}


def attempts(conn, job, attempt, outcome, offsets, partition=0):
    conn.execute("SELECT set_config('srp.job_id', %s, false), set_config('srp.job_attempt', %s, false)",
                 (job, str(attempt)))
    for off in offsets:
        conn.execute("INSERT INTO ingest.ingest_attempt (identity, envelope_hash, outcome, source, kafka_partition, "
                     "kafka_offset) VALUES (%s, %s, %s, 'stream', %s, %s)", (f"e{off}", "0" * 64, outcome, partition, off))


def now_ms(conn):
    return int(conn.execute("SELECT extract(epoch FROM clock_timestamp()) * 1000").fetchone()[0])


def seed_crash(conn, later_offsets=range(10, 15), later_attempt=1, fault=True):
    """Attempt 0 applies offsets 0-9, a checkpoint is triggered and acknowledged, attempt 0
    applies 10-14 and halts; attempt `later_attempt` re-applies `later_offsets`."""
    attempts(conn, "job", 0, "applied", range(0, 10))
    mark = now_ms(conn) + 1
    conn.execute("SELECT pg_sleep(0.01)")
    attempts(conn, "job", 0, "applied", range(10, 15))
    if fault:
        conn.execute("INSERT INTO ingest.fault_log (fault, job_id, job_attempt, commits, kafka_partition, kafka_offset) "
                     "VALUES ('halt_after_commits', 'job', 0, 15, 0, 14)")
    if later_offsets:
        attempts(conn, "job", later_attempt, "noop_retry", later_offsets)
    return {"checkpoint": {"id": 1, "trigger_timestamp_ms": mark, "latest_ack_timestamp_ms": mark},
            "taskmanager_restarts": 1 if fault else 0, "jobs": ["job"]}


def test_a_restart_resuming_at_the_checkpoint_passes(db):
    with db.connect() as conn:
        facts = seed_crash(conn)
        out = recovery_steps.recovery_checks(conn, CRASH, facts, "on")
    assert (out["applied_after_checkpoint"], out["reapplied_as_noops"]) == (5, 5)


@pytest.mark.parametrize(("seed", "facts_change", "message"), [
    (dict(later_offsets=range(0, 15)), {}, "before the resume point"),
    (dict(later_offsets=range(10, 13)), {}, "were not re-applied"),
    (dict(), {"taskmanager_restarts": 2}, "not once"),
    (dict(fault=False), {"taskmanager_restarts": 1}, "expected one halt"),
], ids=["replay-from-earliest", "missing-reapplication", "two-restarts", "no-fault-logged"])
def test_crash_check_failures(db, seed, facts_change, message):
    with db.connect() as conn:
        facts = {**seed_crash(conn, **seed), **facts_change}
        with pytest.raises(AssertionError, match=message):
            recovery_steps.recovery_checks(conn, CRASH, facts, "on")


def test_negative_control_fails_at_the_resume_assertion(db):
    with db.connect() as conn:
        facts = seed_crash(conn, later_offsets=(), fault=False)
        out = recovery_steps.recovery_checks(conn, CRASH, facts, "off")
    assert "were not re-applied" in out["resume_assertion_fails_as_expected"]


def test_negative_control_fails_if_a_restart_happened(db):
    with db.connect() as conn:
        facts = seed_crash(conn, fault=False)
        with pytest.raises(AssertionError, match="no-op re-applications without a fault"):
            recovery_steps.recovery_checks(conn, CRASH, {**facts, "taskmanager_restarts": 0}, "off")


def seed_jobmanager(conn, second_offsets):
    attempts(conn, "first", 0, "applied", range(0, 10))
    mark = now_ms(conn) + 1
    conn.execute("SELECT pg_sleep(0.01)")
    attempts(conn, "first", 0, "applied", range(10, 15))
    attempts(conn, "second", 0, "noop_retry", second_offsets)
    return {"checkpoint": {"id": 1, "trigger_timestamp_ms": mark, "latest_ack_timestamp_ms": mark},
            "jobs": ["first", "second"], "committed_offsets": {"0": 10}}


def test_a_resubmit_starting_at_the_committed_offsets_passes(db):
    with db.connect() as conn:
        out = recovery_steps.recovery_checks(conn, JM, seed_jobmanager(conn, range(10, 15)), "on")
    assert out["committed_offsets"] == {0: 10}


def test_a_resubmit_from_earliest_fails(db):
    with db.connect() as conn:
        with pytest.raises(AssertionError, match="did not start at the committed offsets"):
            recovery_steps.recovery_checks(conn, JM, seed_jobmanager(conn, range(0, 15)), "on")


def seed_replay(db, outcomes):
    with db.connect() as conn:
        digests = conn.execute(recovery_steps.DIGESTS).fetchone()
        conn.execute("INSERT INTO ops.replay (replay_id, topic, start_offsets, stop_offsets, contract_version, "
                     "input_manifest, expected_boundary) VALUES ('r1', 't', '{\"0\": 0}', '{\"0\": 3}', 1, %s, %s)",
                     ("0" * 64, json.dumps({**dict(zip(("ledger", "rejection", "state"), digests)), "marts": {}})))
        for i, outcome in enumerate(outcomes):
            attempts(conn, "replay-job", 0, outcome, [i])


@pytest.mark.parametrize(("outcomes", "move_digest", "failure"), [
    (["noop_retry", "noop_retry", "noop_rejected"], False, None),
    (["noop_retry", "applied", "noop_retry"], False, "not all no-ops"),
    (["noop_retry", "noop_retry"], False, "2 attempts for 3 records"),
    (["noop_retry", "noop_retry", "noop_retry"], True, "digests moved"),
], ids=["complete", "not-a-noop", "missing-record", "moved-digest"])
def test_replay_verify(db, tmp_path, outcomes, move_digest, failure):
    seed_replay(db, outcomes)
    if move_digest:
        from loader import load
        from producer import scenarios

        with db.connect("loader") as conn:
            load.load_emissions(conn, scenarios.load("uncancel")["emissions"][:1])
    report = tmp_path / "replay.json"
    # the ledger and state branches; the mart check has its own tests (tests/runner/test_check.py)
    status = recovery_steps.replay_verify(db.name, "r1", "replay-job", str(report),
                                          mart_check=lambda db_name, marts: ([], {"stub": True}))
    result = json.loads(report.read_bytes())
    with db.connect() as conn:
        completed = conn.execute("SELECT completed_at IS NOT NULL FROM ops.replay").fetchone()[0]
    if failure is None:
        assert (status, result["status"], completed) == (0, "passed", True)
    else:
        assert (status, result["status"], completed) == (1, "failed", False)
        assert any(failure in f for f in result["failures"]), result["failures"]


# ------------------------------------------------- branches added after the M4 review (KTD50)
def test_a_halt_that_left_too_few_events_after_the_checkpoint_fails(db):
    rec = {"expected": {"recovery": {**CRASH["expected"]["recovery"], "min_noop_reapplications": 6}}}
    with db.connect() as conn:
        facts = seed_crash(conn)
        with pytest.raises(AssertionError, match="only 5 events applied after the checkpoint"):
            recovery_steps.recovery_checks(conn, rec, facts, "on")


@pytest.mark.parametrize(("seed", "facts_change", "min_noops", "message"), [
    (dict(later_offsets=(), fault=True), {"taskmanager_restarts": 0}, 5, "fault log not empty"),
    (dict(later_offsets=(), fault=False), {"taskmanager_restarts": 1}, 5, "TaskManager restarted 1 time"),
    (dict(later_offsets=(), fault=False), {}, 6, "only 5 events applied after the checkpoint"),
    (dict(later_offsets=(), fault=False), {"_ack_after_all": True}, 0, "passed on a run without a restart"),
], ids=["fault-logged", "restarted", "too-few-events", "nothing-to-reapply"])
def test_negative_control_fails_before_or_instead_of_the_resume_assertion(db, seed, facts_change, min_noops, message):
    """FAULT=off: a failed precondition is re-raised, never taken for the expected resume failure."""
    rec = {"expected": {"recovery": {**CRASH["expected"]["recovery"], "min_noop_reapplications": min_noops}}}
    with db.connect() as conn:
        facts = seed_crash(conn, **seed)
        if facts_change.pop("_ack_after_all", False):
            late = now_ms(conn) + 1000
            facts["checkpoint"] = {**facts["checkpoint"], "latest_ack_timestamp_ms": late}
        facts.update(facts_change)
        with pytest.raises(AssertionError, match=message):
            recovery_steps.recovery_checks(conn, rec, facts, "off")


def test_a_later_attempt_writing_without_a_fault_fails_the_negative_control(db):
    with db.connect() as conn:
        attempts(conn, "job", 0, "applied", range(0, 10))
        mark = now_ms(conn) + 1
        conn.execute("SELECT pg_sleep(0.01)")
        attempts(conn, "job", 0, "applied", range(10, 15))
        attempts(conn, "job", 1, "applied", range(15, 16))
        facts = {"checkpoint": {"id": 1, "trigger_timestamp_ms": mark, "latest_ack_timestamp_ms": mark},
                 "taskmanager_restarts": 0, "jobs": ["job"]}
        with pytest.raises(AssertionError, match="a task attempt other than 0 wrote"):
            recovery_steps.recovery_checks(conn, CRASH, facts, "off")


@pytest.mark.parametrize(("second_offsets", "message"), [
    (range(12, 15), "did not start at the committed offsets"),
    (range(10, 13), "were not re-applied"),
], ids=["started-above-committed", "missing-reapplication"])
def test_jobmanager_check_failures(db, second_offsets, message):
    with db.connect() as conn:
        with pytest.raises(AssertionError, match=message):
            recovery_steps.recovery_checks(conn, JM, seed_jobmanager(conn, second_offsets), "on")


def test_a_resubmit_is_checked_in_every_partition(db):
    with db.connect() as conn:
        facts = seed_jobmanager(conn, range(10, 15))
        attempts(conn, "second", 0, "noop_retry", range(0, 3), partition=1)  # partition 1 from earliest
        facts["committed_offsets"] = {"0": 10, "1": 2}
        with pytest.raises(AssertionError, match=r"did not start at the committed offsets: \{1: \(0, 2\)\}"):
            recovery_steps.recovery_checks(conn, JM, facts, "on")


REPLAY = {"expected": {"recovery": {"kind": "full_replay", "min_noop_reapplications": 9}}}


@pytest.mark.parametrize(("replay", "message"), [
    ({"status": "failed", "failures": ["digests moved"], "attempts": {"noop_retry": 9}, "replay_job": "r"},
     "replay failed"),
    ({"status": "passed", "failures": [], "attempts": {"noop_retry": 8}, "replay_job": "r"},
     "only 8 replayed no-ops"),
], ids=["replay-failed", "too-few-noops"])
def test_full_replay_check_failures(db, replay, message):
    with db.connect() as conn:
        with pytest.raises(AssertionError, match=message):
            recovery_steps.recovery_checks(conn, REPLAY, {"replay": replay}, "on")


def sample(at_ms, pressure, retries, state="RUNNING"):
    return {"at_ms": at_ms, "source_back_pressured_ms_per_s": pressure, "ledger_retries": retries, "job_state": state}


@pytest.mark.parametrize(("pre", "during", "message"), [
    ([], [sample(5, 900, 3)], "no sample before the stop request"),
    ([sample(1, 10, 0)], [], "no sample during the outage"),
    ([sample(1, 10, 4)], [sample(5, 900, 4)], "ledgerRetries did not rise"),
    ([sample(1, 10, 4)], [sample(5, 900, 2)], "ledgerRetries did not rise"),  # counter reset by a restart
    ([sample(1, 500, 0)], [sample(5, 500, 3)], "is not above the pre-stop 500"),
    ([sample(1, 10, 0), sample(2, 20, 1)], [sample(5, 900, 4, "RESTARTING")], None),
], ids=["no-baseline", "no-outage-sample", "retries-flat", "retries-reset", "pressure-at-baseline", "passes"])
def test_outage_evidence(pre, during, message):
    """The outage check against its pre-stop baseline (KTD50), on synthetic samples."""
    if message is None:
        out = recovery_steps.outage_evidence(pre, during)
        assert (out["ledger_retries_delta"], out["max_back_pressured_ms_per_s"], out["restarting_samples"]) == (3, 900, 1)
    else:
        with pytest.raises(AssertionError, match=message):
            recovery_steps.outage_evidence(pre, during)


def test_the_steps_import_with_only_the_producer_containers_mounts(tmp_path):
    """The producer container mounts the code and data below only (compose.yaml, KTD58) and runs
    most steps; the runner and migration code are imported on use, in dev."""
    import shutil
    import subprocess

    for tree in ("producer", "scenarios", "booking-analytics/fixtures", "contracts"):
        shutil.copytree(REPO / tree, tmp_path / tree)
    (tmp_path / "scripts").mkdir()
    for name in ("stream_scenario.py", "recovery_steps.py"):
        shutil.copy(REPO / "scripts" / name, tmp_path / "scripts" / name)
    proc = subprocess.run([sys.executable, "-c", "import recovery_steps; print(recovery_steps.manifest_offsets("
                           "{'emissions': []})[0])"], cwd=tmp_path / "scripts", capture_output=True, text=True,
                          env={"PATH": "/usr/bin:/bin", "PYTHONPATH": str(tmp_path / "scripts")})
    assert (proc.returncode, proc.stdout.strip()) == (0, "{0: 0, 1: 0, 2: 0}"), proc.stderr[-2000:]
