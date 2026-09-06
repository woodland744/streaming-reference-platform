"""The warehouse runner (U13, U14; KTD9, KTD10, KTD61, KTD68).

One writer at a time: the runner holds a session advisory lock on a dedicated connection, so a
crash releases it. A run first passes the idle pre-check (a stale source or unchanged inputs end
it unsealed), then seals its manifest, builds the facts and then the marts with dbt (one attempt
per stage, up to three for transient database errors), validates, and publishes with the
compare-and-swap of ops.publish. Every outcome is recorded: each tick as one ops.tick row (ran,
skipped for lock_held or held, or an unsealed no_change or blocked_stale), a sealed run's states
as ops.run_event rows (running, blocked_unresolved, failed with a category, superseded,
published, rolled_back, and checked for a build-only check run), and every finished stage attempt
as an ops.stage row.

Tests drive the runner in process and inject faults through `hooks` (stage name -> callable run
before each attempt of that stage) and the clock through `now`.
"""

import hashlib
import json
import os
import secrets
import shutil
import subprocess
import tempfile
import time
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path

import psycopg
import psycopg.conninfo
import psycopg.sql

REPO = Path(__file__).resolve().parents[2]
PROJECT = REPO / "booking-analytics" / "dbt"
LOCK_KEY = 0x5352505F52554E  # "SRP_RUN": the one advisory lock of the warehouse writer
TRANSIENT_SQLSTATE_CLASSES = ("08", "40001", "40P01", "57P0")
# A dbt failure reaches the runner only as text. "connection already closed" is psycopg2's error
# when dbt reuses a connection the server terminated between statements.
TRANSIENT_TEXT = ("terminating connection", "server closed the connection", "connection to server",
                  "could not connect", "deadlock detected", "could not serialize", "connection refused",
                  "the database system is shutting down", "the database system is starting up",
                  "connection already closed")
MAX_ATTEMPTS = 3
BACKOFF_S = (1, 2)            # before attempts 2 and 3
WALL_CLOCK_S = 600            # a run that has not finished after 10 minutes is aborted
LOCK_WAIT_S = 120             # one-shot and backfill modes wait this long for the lock
FRESHNESS_S = 120             # live mode: the newest accepted event must be at most this old
PRUNE_RECENT_MIN = 15         # a generation published this recently is never pruned
FAILED_KEEP_DAYS = 7          # a failed run's outputs are kept this long for diagnosis
# Every outcome a tick or a run reports: a sealed run's final state, or the tick's own record.
OUTCOMES = ("published", "no_change", "blocked_stale", "blocked_unresolved", "failed", "superseded", "skipped",
            "checked")
FACTS = "path:models/staging path:models/history path:models/facts path:models/runner/affected.sql"
MARTS = "path:models/runner/affected_group.sql path:models/marts path:models/published"


class StageError(Exception):
    """A failed stage attempt. category: transient, contract or semantic."""

    def __init__(self, category, detail):
        super().__init__(detail)
        self.category = category
        self.detail = detail


class Abort(Exception):
    """The run stops with a recorded state (not an error of the runner itself)."""

    def __init__(self, state, category=None, detail=None):
        super().__init__(detail or state)
        self.state, self.category, self.detail = state, category, detail


def classify(exc):
    """transient for SQLSTATE classes 08, 40001, 40P01, 57P0x (KTD10), else contract."""
    code = getattr(getattr(exc, "diag", None), "sqlstate", None) or getattr(exc, "sqlstate", None) or ""
    return "transient" if code.startswith(TRANSIENT_SQLSTATE_CLASSES) else "contract"


def dsn(dbname):
    """libpq conninfo of the warehouse_runner role on dbname (password SRP_WAREHOUSE_RUNNER_PASSWORD,
    the migrator's local default otherwise)."""
    return (f"host={os.environ.get('PGHOST', 'postgres')} dbname={dbname} user=warehouse_runner "
            f"password={os.environ.get('SRP_WAREHOUSE_RUNNER_PASSWORD', 'warehouse_runner-local')}")


def manifest_hash(conn, run_id):
    return conn.execute("SELECT manifest_hash FROM ops.run WHERE run_id = %s", (run_id,)).fetchone()[0]


def pointer(conn):
    """The published run, or None before the first publication."""
    return conn.execute("SELECT run_id FROM ops.published_pointer").fetchone()[0]


def latest_state(conn, run_id):
    """(state, at) of the run's latest ops.run_event, or None for a run with no event."""
    return conn.execute("SELECT state, at FROM ops.run_event WHERE run_id = %s ORDER BY event_id DESC LIMIT 1",
                        (run_id,)).fetchone()


def running_runs(conn):
    """Runs whose latest recorded state is running."""
    return [r for (r,) in conn.execute(
        "SELECT run_id FROM (SELECT DISTINCT ON (run_id) run_id, state FROM ops.run_event "
        "ORDER BY run_id, event_id DESC) AS l WHERE state = 'running'")]


def run_tables(conn):
    """The run-scoped warehouse tables: every wh base table with a run_id column, by name."""
    return [t for (t,) in conn.execute(
        "SELECT c.table_name FROM information_schema.columns c JOIN information_schema.tables t "
        "USING (table_schema, table_name) WHERE c.table_schema = 'wh' AND c.column_name = 'run_id' "
        "AND t.table_type = 'BASE TABLE' ORDER BY 1")]


def classify_text(text):
    """transient when a dbt failure's text names a lost connection, a conflict or a restart, else
    semantic."""
    return "transient" if any(t in text.lower() for t in TRANSIENT_TEXT) else "semantic"


def logical_output(conn, run_id):
    """Every run-scoped warehouse table's rows for run_id, without run_id, as sorted JSON: the
    logical output of R33, execution metadata excluded (KTD61). The runner's own affected sets
    are not output."""
    out = {}
    for table in run_tables(conn):
        if table in ("affected", "affected_group"):
            continue
        rows = conn.execute(psycopg.sql.SQL("SELECT to_jsonb(t) - 'run_id' FROM wh.{} t WHERE run_id = %s").format(
            psycopg.sql.Identifier(table)), (run_id,)).fetchall()
        out[table] = sorted(json.dumps(r, sort_keys=True) for (r,) in rows)
    return out


def checksum(rows):
    return hashlib.sha256(json.dumps(rows, sort_keys=True).encode()).hexdigest()


def new_run_id(kind):
    return f"{kind}-{datetime.now(timezone.utc):%Y%m%dt%H%M%S}-{secrets.token_hex(3)}"


@dataclass
class Runner:
    dsn: str                                     # libpq conninfo of the warehouse_runner role
    input_mode: str = "live"                     # fixture or live (KTD59)
    hooks: dict = field(default_factory=dict)    # stage -> callable(run_id, attempt) (tests)
    now: callable = lambda: datetime.now(timezone.utc)
    sleep: callable = time.sleep
    work_dir: Path | None = None
    lock_conn: psycopg.Connection | None = None
    dbt_calls: list = field(default_factory=list)

    # ------------------------------------------------------------------ connections and lock
    def connect(self):
        """The runner's own connections are named, so they can be told from dbt's."""
        return psycopg.connect(self.dsn, autocommit=True, application_name="srp-runner")

    def acquire(self, wait_s=0.0):
        """Take the writer lock on a dedicated connection; False if another writer holds it."""
        if self.lock_conn is None or self.lock_conn.closed:
            self.lock_conn = self.connect()
        deadline = time.monotonic() + wait_s
        while True:
            if self.lock_conn.execute("SELECT pg_try_advisory_lock(%s)", (LOCK_KEY,)).fetchone()[0]:
                return True
            if time.monotonic() >= deadline:
                return False
            self.sleep(1)

    def release(self):
        if self.lock_conn is not None and not self.lock_conn.closed:
            self.lock_conn.execute("SELECT pg_advisory_unlock_all()")

    def close(self):
        if self.lock_conn is not None:
            self.lock_conn.close()
            self.lock_conn = None

    # ------------------------------------------------------------------------ records
    def record_tick(self, conn, scheduled_at, outcome, reason=None, run_id=None, base_run_id=None, detail=None):
        """A tick's one record (KTD68): ran (with its sealed run), skipped (with a reason), or an
        unsealed no_change or blocked_stale (with the published base it compared with)."""
        conn.execute("INSERT INTO ops.tick (scheduled_at, outcome, reason, run_id, base_run_id, detail) "
                     "VALUES (%s, %s, %s, %s, %s, %s)", (scheduled_at, outcome, reason, run_id, base_run_id, detail))

    def record_state(self, conn, run_id, state, category=None, detail=None):
        conn.execute("INSERT INTO ops.run_event (run_id, state, category, detail) VALUES (%s, %s, %s, %s)",
                     (run_id, state, category, detail))

    def abandon_unfinished(self, conn):
        """On start (KTD10): every run whose latest state is running is failed/abandoned; its
        manifest and partial outputs stay for diagnosis."""
        stale = running_runs(conn)
        for run_id in stale:
            self.record_state(conn, run_id, "failed", "abandoned", "the runner restarted while the run was running")
        return stale

    def held(self, conn):
        return conn.execute("SELECT held FROM ops.publication_hold").fetchone()[0]

    # ------------------------------------------------------------------------- stages
    def record_stage(self, conn, run_id, name, attempt, started, input_hash, failure=None):
        """One finished stage attempt: succeeded, or failed with the failure's category."""
        conn.execute("INSERT INTO ops.stage (run_id, stage, attempt, started_at, ended_at, status, input_hash, "
                     "error_category, error_detail) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)",
                     (run_id, name, attempt, started, self.now(), "failed" if failure else "succeeded", input_hash,
                      failure and failure.category, failure and failure.detail[:500]))

    def stage(self, conn, run_id, name, input_hash, action):
        """Run one stage with up to MAX_ATTEMPTS for transient errors, recording each attempt."""
        for attempt in range(1, MAX_ATTEMPTS + 1):
            started = self.now()
            try:
                if name in self.hooks:
                    self.hooks[name](run_id, attempt)
                result = action()
            except StageError as exc:
                failure = exc
            except psycopg.Error as exc:
                failure = StageError(classify(exc), f"{type(exc).__name__}")
            else:
                self.record_stage(conn, run_id, name, attempt, started, input_hash)
                return result
            self.record_stage(conn, run_id, name, attempt, started, input_hash, failure)
            if failure.category != "transient":
                raise Abort("failed", failure.category, f"{name}: {failure.detail[:200]}")
            if attempt < MAX_ATTEMPTS:
                self.sleep(BACKOFF_S[attempt - 1])
        raise Abort("failed", "transient_exhausted", f"{name}: {failure.detail[:200]}")

    @contextmanager
    def work_space(self):
        """dbt's target and log directory for one run: the caller's work_dir, or a temporary
        directory removed when the run ends (a service would otherwise leave one per tick)."""
        if self.work_dir:
            yield Path(self.work_dir)
            return
        work = Path(tempfile.mkdtemp(prefix="srp-runner-"))
        try:
            yield work
        finally:
            shutil.rmtree(work, ignore_errors=True)

    def dbt(self, run_id, select, work, base_run_id=None, build_mode="full", interval=None, deadline=None):
        """dbt build of `select` for the run, as a subprocess bounded by the run's wall clock."""
        dbt_vars = {"run_id": run_id, "build_mode": build_mode}
        if base_run_id:
            dbt_vars["base_run_id"] = base_run_id
        if interval:
            dbt_vars["interval_from"], dbt_vars["interval_to"] = (d.isoformat() for d in interval)
        args = ["dbt", "build", "--project-dir", str(PROJECT), "--profiles-dir", str(PROJECT / "profiles"),
                "--target-path", str(work / "target"), "--log-path", str(work / "logs"),
                "--vars", json.dumps(dbt_vars), "--select", *select.split(), "--indirect-selection", "cautious",
                "--quiet"]
        self.dbt_calls.append((run_id, select, build_mode))
        timeout = None if deadline is None else max(1.0, deadline - time.monotonic())
        env = {**os.environ, "SRP_DBNAME": psycopg.conninfo.conninfo_to_dict(self.dsn).get("dbname", "booking")}
        try:
            proc = subprocess.run(args, capture_output=True, text=True, timeout=timeout, env=env)
        except subprocess.TimeoutExpired:
            raise Abort("failed", "abandoned", "the run passed its 10-minute wall clock") from None
        if proc.returncode == 0:
            return
        text = (proc.stdout + proc.stderr)
        results = work / "target" / "run_results.json"
        if results.exists():
            data = json.loads(results.read_bytes())
            text = " ".join(str(r.get("message")) for r in data.get("results", ()) if r.get("status") not in ("success", "pass")) or text
        raise StageError(classify_text(text), text.strip()[:500] or f"dbt exited {proc.returncode}")

    # --------------------------------------------------------------------------- a run
    def precheck(self, conn, base, rebuild):
        """The idle pre-check (KTD68), before any seal: freshness first, then the three input
        counts against the published base's, read in one REPEATABLE READ snapshot. Returns
        (blocked_stale or no_change, detail), or None when the run must seal. The inputs are
        append-only and every manifest must contain its base's (missing_base_rows), so equal
        counts mean an equal manifest."""
        with conn.transaction():
            conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            newest, *now_counts = conn.execute(
                "SELECT (SELECT max(accepted_at) FROM ingest.ledger), (SELECT count(*) FROM ingest.ledger), "
                "(SELECT count(*) FROM source.dimension_revision), (SELECT count(*) FROM source.fee_entry)").fetchone()
            base_counts = None if base is None else conn.execute(
                "SELECT ledger_rows, dimension_rows, fee_rows FROM ops.run WHERE run_id = %s", (base,)).fetchone()
        if self.input_mode == "live" and (newest is None or (self.now() - newest).total_seconds() > FRESHNESS_S):
            return "blocked_stale", f"no event accepted in the last {FRESHNESS_S} s"
        if not rebuild and base_counts is not None and tuple(now_counts) == tuple(base_counts):
            return "no_change", "the ledger, dimension and fee counts equal the base's"
        return None

    def missing_base_rows(self, conn, run_id, base):
        """The first manifest table (ledger, dimension, fee) holding a row of the base's manifest
        that run_id's manifest lacks, or None (P3: the inputs only grow)."""
        for table, columns in (("ledger", "event_id, envelope_hash"), ("dimension", "load_seq, content_hash"),
                               ("fee", "load_seq, content_hash")):
            query = psycopg.sql.SQL(
                "SELECT EXISTS (SELECT {c} FROM ops.{t} WHERE run_id = %(base)s EXCEPT "
                "SELECT {c} FROM ops.{t} WHERE run_id = %(run)s)").format(
                c=psycopg.sql.SQL(columns), t=psycopg.sql.Identifier(f"manifest_{table}"))
            if conn.execute(query, {"base": base, "run": run_id}).fetchone()[0]:
                return table
        return None

    def seal(self, conn, run_id, build_mode, base_run_id, interval):
        with conn.transaction():
            conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            if build_mode == "backfill":
                digest = conn.execute("SELECT ops.seal_manifest_copy(%s, %s)", (run_id, base_run_id)).fetchone()[0]
            else:
                digest = conn.execute("SELECT ops.seal_manifest(%s, %s)", (run_id, build_mode)).fetchone()[0]
            conn.execute("INSERT INTO ops.run_meta (run_id, base_run_id, build_mode, input_mode, interval_from, interval_to) "
                         "VALUES (%s, %s, %s, %s, %s, %s)",
                         (run_id, base_run_id, build_mode, self.input_mode, *(interval or (None, None))))
            self.record_state(conn, run_id, "running")
        return digest

    def validate(self, conn, run_id):
        """Reconciliation (R29): grains and intervals are dbt tests in the build; here fixture
        mode requires every manifest booking's fact to equal current state, and no unresolved key."""
        if self.input_mode != "fixture":
            return
        differing = conn.execute(
            "SELECT count(*) FROM wh.fct_booking AS b JOIN ingest.booking_current AS c USING (booking_id) "
            "WHERE b.run_id = %s AND (b.booking_version, b.status, b.amount_minor, b.event_id) "
            "IS DISTINCT FROM (c.booking_version, c.status, c.amount_minor, c.event_id)", (run_id,)).fetchone()[0]
        if differing:
            raise StageError("semantic", f"{differing} bookings differ from current state")
        if conn.execute("SELECT count(*) FROM wh.unresolved_keys WHERE run_id = %s", (run_id,)).fetchone()[0]:
            raise Abort("blocked_unresolved", detail="unresolved keys in a fixture run")

    def run(self, build_mode="full", interval=None, run_id=None, scheduled_at=None, rebuild=False, publish=True):
        """One run under the lock (the caller holds it). Returns (run_id, final state). rebuild
        builds even when the inputs equal the base's (an operator's full rebuild). Without
        publish it is a check run (KTD64): it builds and validates and ends checked. A gated run
        (publishing, not a backfill) first passes the idle pre-check (KTD68): a stale source or
        unchanged inputs end it unsealed, as the tick's record, and it returns (None, state)."""
        deadline = time.monotonic() + WALL_CLOCK_S
        with self.connect() as conn, self.work_space() as work:
            base = pointer(conn)
            if build_mode != "full" and base is None:
                raise ValueError(f"a {build_mode} run needs a published base")
            if run_id is None:
                # run IDs name what the run is: check-, incremental-, backfill-, or fixture-/live- for full
                kind = "check" if not publish else self.input_mode if build_mode == "full" else build_mode
                run_id = new_run_id(kind)
            if publish and build_mode != "backfill":
                idle = self.precheck(conn, base, rebuild)
                if idle is not None:
                    state, detail = idle
                    self.record_tick(conn, scheduled_at or self.now(), state, base_run_id=base, detail=detail)
                    return None, state
            started = self.now()
            digest = self.seal(conn, run_id, build_mode, base, interval)
            self.record_stage(conn, run_id, "seal", 1, started, digest)
            if scheduled_at is not None:
                self.record_tick(conn, scheduled_at, "ran", run_id=run_id)
            try:
                missing = self.missing_base_rows(conn, run_id, base) if base else None
                if missing:
                    raise Abort("failed", "contract", f"the manifest does not contain its base's ({missing})")
                dbt_base = base if build_mode != "full" else None
                self.stage(conn, run_id, "facts", digest,
                           lambda: self.dbt(run_id, FACTS, work, dbt_base, build_mode, interval, deadline))
                self.stage(conn, run_id, "marts", digest,
                           lambda: self.dbt(run_id, MARTS, work, dbt_base, build_mode, interval, deadline))
                self.stage(conn, run_id, "validate", digest, lambda: self.validate(conn, run_id))
                if not publish:
                    self.record_state(conn, run_id, "checked")
                    return run_id, "checked"
                published = self.stage(conn, run_id, "publish", digest, lambda: conn.execute(
                    "SELECT ops.publish(%s, %s)", (run_id, base)).fetchone()[0])
                if not published:
                    raise Abort("superseded", detail="the pointer moved after the run's base was read")
                self.record_state(conn, run_id, "published")
                return run_id, "published"
            except Abort as abort:
                self.record_state(conn, run_id, abort.state, abort.category, abort.detail)
                return run_id, abort.state

    # ----------------------------------------------------------------- entry points
    def tick(self, scheduled_at=None, build_mode="incremental"):
        """A scheduled tick: skip if another writer holds the lock or publication is held."""
        scheduled_at = scheduled_at or self.now()
        with self.connect() as conn:
            if not self.acquire():
                self.record_tick(conn, scheduled_at, "skipped", "lock_held")
                return None, "skipped"
            if self.held(conn):
                self.release()
                self.record_tick(conn, scheduled_at, "skipped", "held")
                return None, "skipped"
            base = pointer(conn)
        try:
            return self.run("full" if base is None else build_mode, scheduled_at=scheduled_at)
        finally:
            self.release()

    def one_shot(self, build_mode="full", interval=None, wait_s=LOCK_WAIT_S, rebuild=False):
        """make warehouse-run / warehouse-backfill: wait for the lock, else record a skip."""
        if interval is not None:
            from_, to = interval
            if build_mode != "backfill" or not from_ < to:
                raise ValueError("a backfill takes FROM < TO (UTC dates, half-open)")
        with self.connect() as conn:
            if not self.acquire(wait_s):
                self.record_tick(conn, self.now(), "skipped", "lock_held")
                return None, "skipped"
        try:
            return self.run(build_mode, interval, rebuild=rebuild)
        finally:
            self.release()

    def check(self, wait_s=LOCK_WAIT_S):
        """A full build of the current ledger that publishes nothing (KTD64); the replay record's
        mart check compares its logical output with the published baseline. A held publication
        does not stop it."""
        with self.connect() as conn:
            if not self.acquire(wait_s):
                self.record_tick(conn, self.now(), "skipped", "lock_held")
                return None, "skipped"
        try:
            return self.run("full", rebuild=True, publish=False)
        finally:
            self.release()

    # ---------------------------------------------------- rollback, hold and pruning
    def set_hold(self, conn, held, reason):
        conn.execute("UPDATE ops.publication_hold SET held = %s, reason = %s, changed_at = clock_timestamp(), "
                     "changed_by = session_user", (held, reason))
        conn.execute("INSERT INTO ops.hold_event (held, reason, actor) VALUES (%s, %s, session_user)", (held, reason))

    def rollback(self, target, reason="rollback", wait_s=LOCK_WAIT_S):
        """R29, KTD10: under the lock, point back at a retained published generation with the
        same compare-and-swap (its publication_event records the move), mark the current run
        rolled_back, and hold publication so the next scheduled tick cannot republish it."""
        if not self.acquire(wait_s):
            raise RuntimeError("another writer holds the lock")
        try:
            with self.connect() as conn, conn.transaction():
                current = pointer(conn)
                if not conn.execute("SELECT 1 FROM ops.publication WHERE run_id = %s", (target,)).fetchone():
                    raise ValueError("only a published generation can be rolled back to")
                if conn.execute("SELECT 1 FROM ops.prune_event WHERE run_id = %s", (target,)).fetchone():
                    raise ValueError("that generation is pruned")
                if not conn.execute("SELECT ops.publish(%s, %s)", (target, current)).fetchone()[0]:
                    raise RuntimeError("the pointer moved during the rollback")
                self.record_state(conn, current, "rolled_back", detail=f"rolled back to {target}: {reason}")
                self.set_hold(conn, True, f"rolled back from {current} to {target}: {reason}")
        finally:
            self.release()

    def clear_hold(self, reason="cleared by operator"):
        with self.connect() as conn, conn.transaction():
            self.set_hold(conn, False, reason)

    def protection(self, conn, run_id, keep):
        """Why pruning must keep run_id (KTD10, the plan's retention rules, KTD69, KTD71), or None:
        the published generation or its base, a running run or a running run's base, a failed run
        younger than 7 days, the mart baseline of an unfinished replay, one of the `keep` most
        recently published, or one published in the last 15 minutes. A finished run's base is not
        kept for that alone."""
        current = pointer(conn)
        if run_id == current:
            return "the published generation"
        if conn.execute("SELECT 1 FROM ops.run_meta WHERE run_id = %s AND base_run_id = %s",
                        (current, run_id)).fetchone():
            return "the published generation's base"
        running = running_runs(conn)
        if run_id in running:
            return "a running run"
        if conn.execute("SELECT 1 FROM ops.run_meta WHERE base_run_id = %s AND run_id = ANY(%s)",
                        (run_id, running)).fetchone():
            return "the base of a running run"
        state, at = latest_state(conn, run_id) or (None, None)
        if state == "failed" and at > self.now() - timedelta(days=FAILED_KEEP_DAYS):
            return f"a failed run younger than {FAILED_KEEP_DAYS} days"
        if conn.execute("SELECT 1 FROM ops.replay WHERE outcome IS NULL "
                        "AND expected_boundary -> 'marts' ->> 'run_id' = %s", (run_id,)).fetchone():
            return "the mart baseline of an unfinished replay"
        recent = [r for (r,) in conn.execute(
            "SELECT run_id FROM (SELECT DISTINCT ON (run_id) run_id, moved_at FROM ops.publication_event "
            "ORDER BY run_id, moved_at DESC) AS e ORDER BY moved_at DESC LIMIT %s", (keep,))]
        if run_id in recent:
            return f"one of the {keep} most recently published"
        if conn.execute("SELECT 1 FROM ops.publication_event WHERE run_id = %s AND moved_at > %s",
                        (run_id, self.now() - timedelta(minutes=PRUNE_RECENT_MIN))).fetchone():
            return f"published in the last {PRUNE_RECENT_MIN} minutes"
        return None

    def prune(self, run_id, keep=3, wait_s=LOCK_WAIT_S):
        """Delete one generation's warehouse rows, under the lock; refuses a protected one."""
        if not self.acquire(wait_s):
            raise RuntimeError("another writer holds the lock")
        try:
            with self.connect() as conn, conn.transaction():
                reason = self.protection(conn, run_id, keep)
                if reason:
                    raise ValueError(f"refusing to prune: {reason}")
                rows = 0
                for table in run_tables(conn):
                    rows += conn.execute(psycopg.sql.SQL("DELETE FROM wh.{} WHERE run_id = %s").format(
                        psycopg.sql.Identifier(table)), (run_id,)).rowcount
                conn.execute("INSERT INTO ops.prune_event (run_id, rows) VALUES (%s, %s)", (run_id, rows))
                return rows
        finally:
            self.release()


