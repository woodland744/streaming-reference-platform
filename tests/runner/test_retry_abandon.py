"""Transient retry and recovery (U14; R30, KTD10): a connection terminated during the marts stage
is retried under the same run and manifest; a runner killed mid-build leaves its run to be marked
failed/abandoned on the next start, with its manifest kept, and the next run publishes."""

import os
import signal
import subprocess
import sys
import threading
import time

import psycopg

from tests.runner.support import REPO, load_phase, logical, pointer, states


def test_a_terminated_connection_during_marts_succeeds_on_attempt_2(db, make_runner):
    load_phase(db, "fee-reversal", 1)
    terminated, stop = [], threading.Event()

    def terminate_dbt(run_id, attempt):
        """Attempt 1: keep terminating every dbt backend of this database until attempt 2 begins."""
        if attempt != 1:
            stop.set()
            return

        def killer():
            deadline = time.monotonic() + 120
            with db.connect() as su:
                while time.monotonic() < deadline and not stop.is_set():
                    try:
                        hit = su.execute("SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity WHERE "
                                         "usename = 'warehouse_runner' AND application_name <> 'srp-runner' "
                                         "AND datname = current_database()").fetchone()[0]
                    except psycopg.OperationalError:
                        return                     # the test ended and its database is being dropped
                    if hit:
                        terminated.append(hit)
                    time.sleep(0.02)
        threading.Thread(target=killer, daemon=True).start()

    runner = make_runner(hooks={"marts": terminate_dbt}, sleep=lambda s: None)
    run_id, state = runner.one_shot()
    stop.set()
    with db.connect() as su:
        stages = su.execute("SELECT stage, attempt, status, error_category, error_detail FROM ops.stage "
                            "WHERE run_id = %s ORDER BY stage_id", (run_id,)).fetchall()
    assert terminated and state == "published", (terminated, state, stages)
    with db.connect() as su:
        marts = su.execute("SELECT attempt, status, error_category FROM ops.stage WHERE run_id = %s AND stage = 'marts' "
                           "ORDER BY attempt", (run_id,)).fetchall()
    assert marts == [(1, "failed", "transient"), (2, "succeeded", None)]
    single, state = make_runner().one_shot("full", rebuild=True)                    # control: one attempt
    assert state == "published"
    counts = lambda run: {t: len(r) for t, r in logical(db, run).items()}  # noqa: E731
    assert counts(run_id) == counts(single) and logical(db, run_id) == logical(db, single)


def test_a_killed_runner_leaves_an_abandoned_run_and_the_next_one_publishes(db, make_runner):
    load_phase(db, "fee-reversal", 1)
    env = {**os.environ, "SRP_DBNAME": db.name, "PYTHONPATH": f"{REPO / 'warehouse-runner'}:{REPO}",
           "SRP_RUNNER_TEST_PAUSE": "marts:120"}
    proc = subprocess.Popen([sys.executable, "-m", "runner.cli", "run", "--input", "fixture"], env=env,
                            stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    run_id = None
    with db.connect() as su:
        for _ in range(600):
            row = su.execute("SELECT run_id FROM ops.stage WHERE stage = 'facts' AND status = 'succeeded'").fetchone()
            if row:
                run_id = row[0]
                break
            time.sleep(0.2)
    assert run_id, proc.stdout.read() if proc.poll() is not None else "facts never finished"
    proc.send_signal(signal.SIGKILL)
    proc.wait(30)
    assert states(db, run_id) == [("running", None)]
    runner = make_runner()
    assert runner.acquire(30)
    with runner.connect() as conn:
        assert runner.abandon_unfinished(conn) == [run_id]
    runner.release()
    assert states(db, run_id) == [("running", None), ("failed", "abandoned")]
    with db.connect() as su:
        assert su.execute("SELECT count(*) FROM ops.manifest_ledger WHERE run_id = %s", (run_id,)).fetchone() == (1,)
    fresh, state = runner.one_shot()
    assert state == "published" and fresh != run_id and pointer(db) == fresh


def test_database_errors_are_transient_by_sqlstate_class(db):
    """KTD10: connection loss (08), serialization (40001), deadlock (40P01) and shutdown (57P0x)
    are transient; anything else, here a unique violation raised by the server, is a contract error."""
    import psycopg

    from tests.runner.support import core

    class Diag:
        def __init__(self, sqlstate):
            self.diag = type("D", (), {"sqlstate": sqlstate})()

    got = {code: core.classify(Diag(code)) for code in ("08006", "40001", "40P01", "57P01", "57P03", "23505", "42P01")}
    assert got == {"08006": "transient", "40001": "transient", "40P01": "transient", "57P01": "transient",
                   "57P03": "transient", "23505": "contract", "42P01": "contract"}
    with db.connect() as su:
        try:
            su.execute("SELECT 1/0")
        except psycopg.Error as exc:
            assert core.classify(exc) == "contract" and exc.diag.sqlstate == "22012"
        else:
            raise AssertionError("1/0 did not fail")


def test_dbt_failures_are_transient_by_their_text():
    """A dbt failure is classified by its text: a connection the server terminated, whether dbt
    reports it from the statement or as "connection already closed" when it reuses the connection
    (seen in the M6 timing runs, 1 in about 20), is transient; a failing test or a compile error
    is semantic."""
    from tests.runner.support import core

    esc = chr(27)
    texts = [f"{esc}[0m04:23:01  [{esc}[31mERROR{esc}[0m]: Encountered an error:\nRuntime Error\n  connection already closed",
             "Database Error in model fct_booking\n  terminating connection due to administrator command",
             "server closed the connection unexpectedly",
             "Got 2 results, configured to fail if != 0",
             "Compilation Error in model mart_booking_daily"]
    got = [core.classify_text(t) for t in texts]
    assert got == ["transient", "transient", "transient", "semantic", "semantic"]
