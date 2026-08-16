"""Build one analytics run and compare its model rows with the hand-written oracle (U10, KTD15).

A run is sealed (ops.seal_manifest in one REPEATABLE READ transaction, as U13's runner will do),
built with `dbt build` as warehouse_runner, and read back row for row. Comparison is exact on keys,
assignments, counts and integer sums, and ignores row order. Metrics and the publication state
belong to M5 and M6 and are not compared here.
"""

import json
import os
from collections import Counter
from datetime import date, datetime, timezone
from pathlib import Path

from dbt.cli.main import dbtRunner

from loader.load import content_hash
from producer import scenarios

PROJECT = Path(__file__).resolve().parents[2] / "booking-analytics" / "dbt"

# Expected key -> the query that yields its rows for one run (%(run)s), column names as in the oracle.
QUERIES = {
    "fct_booking_event": "SELECT event_id FROM wh.fct_booking_event WHERE run_id = %(run)s",
    "fct_booking": """SELECT booking_id, booking_version, status, amount_minor, currency, booked_at, customer_id,
                             property_id, customer_segment, property_region
                      FROM wh.fct_booking WHERE run_id = %(run)s""",
    "dim_customer_history": """SELECT natural_key, revision, valid_from, valid_to, is_current, segment
                               FROM wh.dim_customer_history WHERE run_id = %(run)s""",
    "dim_property_history": """SELECT natural_key, revision, valid_from, valid_to, is_current, region
                               FROM wh.dim_property_history WHERE run_id = %(run)s""",
    "dimension_conflicts": """SELECT dimension_name, natural_key, revision, load_seq FROM wh.dimension_conflict
                              WHERE run_id = %(run)s""",
    "fct_booking_fee": """SELECT fee_entry_id, booking_id, property_id, entry_type, fee_minor, currency, effective_at,
                                 reversed_entry_id, property_region, booking_resolved
                          FROM wh.fct_booking_fee WHERE run_id = %(run)s""",
    "fee_rejections": "SELECT fee_entry_id, load_seq, reason FROM wh.fee_rejection WHERE run_id = %(run)s",
    "staged_reversals": """SELECT fee_entry_id, reversed_entry_id FROM wh.fee_decision
                           WHERE run_id = %(run)s AND decision = 'staged'""",
    "unresolved": "SELECT kind, key, as_of, referenced_by FROM wh.unresolved_keys WHERE run_id = %(run)s",
    "mart_booking_daily": """SELECT date, region, currency, bookings, cancelled_bookings, active_booking_value_minor
                             FROM wh.mart_booking_daily WHERE run_id = %(run)s""",
    "mart_fee_daily": "SELECT date, region, currency, net_fee_minor FROM wh.mart_fee_daily WHERE run_id = %(run)s",
}
NOT_COMPARED = ("metrics", "publication", "published_phase")  # M5, M6
# Model columns the oracle has no field for, and why leaving them out hides nothing.
COLUMNS_NOT_COMPARED = {
    "fct_booking.event_id": "compared with ingest.booking_current (whose event matches the scenario oracle) "
                            "after the last phase",
    "fct_booking.customer_resolved, fct_booking.property_resolved, fct_booking_fee.property_resolved":
        "flags behind the unknown members and unresolved keys, which are compared",
    "fct_booking_fee.load_seq, fee_rejection.load_seq, dimension_conflict.load_seq":
        "source sequence numbers; rejections and conflicts are compared by fixture entry index instead",
    "dim_*_history.recorded_at": "source knowledge time copied from the input, never a boundary (R19)",
    "fct_booking_event (all columns but event_id)": "copies of ledger columns, which the loader tests compare",
    "fee_decision": "compared through its outputs: fct_booking_fee, fee_rejections and staged_reversals",
}


def seal(conn, run_id, mode="fixture"):
    """Seal the current inputs as run_id; returns the manifest hash."""
    with conn.transaction():
        conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        return conn.execute("SELECT ops.seal_manifest(%s, %s)", (run_id, mode)).fetchone()[0]


def pointer(conn):
    """The run the publication pointer names, or None."""
    return conn.execute("SELECT run_id FROM ops.published_pointer").fetchone()[0]


def publish_clean(conn, run_id, mode="fixture"):
    """The M5 stand-in for U13's validation (KTD59): publish run_id over the current pointer, in
    fixture mode only when its build left no unresolved key (R18); live mode publishes with the
    unknown member and the unresolved keys visible. Returns whether it published."""
    if mode == "fixture" and conn.execute("SELECT count(*) FROM wh.unresolved_keys WHERE run_id = %s",
                                          (run_id,)).fetchone()[0]:
        return False
    return conn.execute("SELECT ops.publish(%s, %s)", (run_id, pointer(conn))).fetchone()[0]


def dbt(command, dbname, run_id, work_dir, *args):
    """Run one dbt command for run_id against dbname; returns dbt's result."""
    before = os.environ.get("SRP_DBNAME")
    os.environ["SRP_DBNAME"] = dbname  # read by profiles.yml
    try:
        return dbtRunner().invoke([
            command, "--project-dir", str(PROJECT), "--profiles-dir", str(PROJECT / "profiles"),
            "--target-path", str(work_dir / "target"), "--log-path", str(work_dir / "logs"),
            "--vars", json.dumps({"run_id": run_id}), "--quiet", *args])
    finally:
        if before is None:
            del os.environ["SRP_DBNAME"]
        else:
            os.environ["SRP_DBNAME"] = before


def _plain(value):
    if isinstance(value, datetime):
        return value.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    if isinstance(value, date):
        return value.isoformat()
    return value


SOURCES = {  # fixture kind -> (list key, source table, identity columns)
    "fees": ("entries", "source.fee_entry", ("fee_entry_id",)),
    "dimensions": ("revisions", "source.dimension_revision", ("dimension_name", "natural_key", "revision")),
}


def positions(name, kind, phase, conn):
    """Map source rows to their fixture entry index. Walks the fixture entries loaded up to
    `phase` (phase order, then file order) beside the source rows in load_seq order: an entry
    that stored a row maps to that row's load_seq, and one that stored nothing is a retry.
    Returns ({load_seq: entry_index}, [(entry_index, entry) retried])."""
    key, table, identity = SOURCES[kind]
    entries = sorted(enumerate(scenarios.load_analytics(name, kind)[key]), key=lambda e: e[1]["phase"])
    stored = conn.execute(f"SELECT load_seq, {', '.join(identity)}, content_hash FROM {table} "
                          "ORDER BY load_seq").fetchall()
    found, retries, at = {}, [], 0
    for index, entry in entries:
        if entry["phase"] > phase:
            continue
        if at < len(stored) and stored[at][1:] == (*(entry[c] for c in identity), content_hash(entry)):
            found[stored[at][0]] = index
            at += 1
        else:
            retries.append((index, entry))
    assert at == len(stored), f"{table} rows that no fixture entry explains"
    return found, retries


def actual(conn, name, phase, run_id):
    """The run's rows under the oracle's keys."""
    out = {}
    for key, query in QUERIES.items():
        cur = conn.execute(query, {"run": run_id})
        names = [c.name for c in cur.description]
        out[key] = [dict(zip(names, map(_plain, row))) for row in cur.fetchall()]
    out["fct_booking_event"] = [r["event_id"] for r in out["fct_booking_event"]]
    out["unresolved"] = [{k: v for k, v in r.items() if not (k == "as_of" and v is None)} for r in out["unresolved"]]
    fees, retried = positions(name, "fees", phase, conn)
    out["fee_retries"] = [{"fee_entry_id": e["fee_entry_id"], "entry_index": i} for i, e in retried]
    out["fee_rejections"] = [{"fee_entry_id": r["fee_entry_id"], "entry_index": fees[r["load_seq"]],
                              "reason": r["reason"]} for r in out["fee_rejections"]]
    dims, _ = positions(name, "dimensions", phase, conn)
    out["dimension_conflicts"] = [{**{k: v for k, v in r.items() if k != "load_seq"}, "entry_index": dims[r["load_seq"]]}
                                  for r in out["dimension_conflicts"]]
    return out


def bag(rows):
    """Rows as a sorted list of canonical JSON strings: equal bags mean equal multisets."""
    return sorted(json.dumps(r, sort_keys=True) for r in rows)


def diff(expected_phase, actual_rows):
    """{key: {"missing": [...], "unexpected": [...]}} for every key whose rows differ."""
    out = {}
    for key, want in expected_phase.items():
        if key in NOT_COMPARED or key == "phase":
            continue
        want_bag, got_bag = Counter(bag(want)), Counter(bag(actual_rows[key]))
        missing = [json.loads(r) for r in sorted((want_bag - got_bag).elements())]
        unexpected = [json.loads(r) for r in sorted((got_bag - want_bag).elements())]
        if missing or unexpected:
            out[key] = {"missing": missing, "unexpected": unexpected}
    return out
