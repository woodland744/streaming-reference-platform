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
                     ("0" * 64, json.dumps(dict(zip(("ledger", "rejection", "state"), digests)))))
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
    status = recovery_steps.replay_verify(db.name, "r1", "replay-job", str(report))
    result = json.loads(report.read_bytes())
    with db.connect() as conn:
        completed = conn.execute("SELECT completed_at IS NOT NULL FROM ops.replay").fetchone()[0]
    if failure is None:
        assert (status, result["status"], completed) == (0, "passed", True)
    else:
        assert (status, result["status"], completed) == (1, "failed", False)
        assert any(failure in f for f in result["failures"]), result["failures"]
