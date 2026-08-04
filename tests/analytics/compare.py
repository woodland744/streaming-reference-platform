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
    "fct_booking_fee": """SELECT fee_entry_id, booking_id, property_id, entry_type, fee_minor, currency, effective_at,
                                 property_region, booking_resolved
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


def seal(conn, run_id, mode="fixture"):
    """Seal the current inputs as run_id; returns the manifest hash."""
    with conn.transaction():
        conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        return conn.execute("SELECT ops.seal_manifest(%s, %s)", (run_id, mode)).fetchone()[0]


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


def fee_positions(name, phase, conn):
    """Map source fee rows to their fixture entry index. Walks the fixture entries loaded up to
    `phase` (phase order, then file order) beside the source rows in load_seq order: an entry
    that stored a row maps to that row's load_seq, and one that stored nothing is a retry.
    Returns ({load_seq: entry_index}, [retry entries])."""
    entries = sorted(enumerate(scenarios.load_analytics(name, "fees")["entries"]), key=lambda e: e[1]["phase"])
    stored = conn.execute("SELECT load_seq, fee_entry_id, content_hash FROM source.fee_entry ORDER BY load_seq").fetchall()
    positions, retries, at = {}, [], 0
    for index, entry in entries:
        if entry["phase"] > phase:
            continue
        key = (entry["fee_entry_id"], content_hash(entry))
        if at < len(stored) and stored[at][1:] == key:
            positions[stored[at][0]] = index
            at += 1
        else:
            retries.append({"fee_entry_id": entry["fee_entry_id"], "entry_index": index})
    assert at == len(stored), "source fee rows that no fixture entry explains"
    return positions, retries


def actual(conn, name, phase, run_id):
    """The run's rows under the oracle's keys."""
    out = {}
    for key, query in QUERIES.items():
        cur = conn.execute(query, {"run": run_id})
        names = [c.name for c in cur.description]
        out[key] = [dict(zip(names, map(_plain, row))) for row in cur.fetchall()]
    out["fct_booking_event"] = [r["event_id"] for r in out["fct_booking_event"]]
    out["unresolved"] = [{k: v for k, v in r.items() if not (k == "as_of" and v is None)} for r in out["unresolved"]]
    positions, out["fee_retries"] = fee_positions(name, phase, conn)
    out["fee_rejections"] = [{"fee_entry_id": r["fee_entry_id"], "entry_index": positions[r["load_seq"]],
                              "reason": r["reason"]} for r in out["fee_rejections"]]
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
