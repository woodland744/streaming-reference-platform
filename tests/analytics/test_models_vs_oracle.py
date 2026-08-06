"""dbt models against the hand-written oracle (U9, U10): every analytics scenario, phase by phase,
in full mode. Each phase loads its inputs, seals a run and builds it; rows, schema tests and
singular tests must all hold."""

import json
import os
from pathlib import Path

import pytest

from loader import load
from producer import scenarios
from tests.analytics import compare

ANALYTICS = [n for n in scenarios.names() if scenarios.load(n)["analytics"]]
REPORT_DIR = os.environ.get("SRP_M4_COMPARE_DIR")  # set by `make test-py` to keep the evidence


def build_phase(db, name, phase, work_dir):
    run_id = f"{name}-p{phase}"
    with db.connect("loader") as loader_conn:
        load.load(loader_conn, name, phase)
    with db.connect("warehouse_runner") as wh:
        compare.seal(wh, run_id)
    result = compare.dbt("build", db.name, run_id, work_dir)
    assert result.success, [(r.node.name, r.status, r.message) for r in result.result or ()
                            if r.status not in ("success", "pass")]
    return run_id


@pytest.mark.parametrize("name", ANALYTICS)
def test_every_phase_matches_the_oracle(db, name, tmp_path):
    report = []
    for expected in scenarios.load_analytics(name, "expected")["phases"]:
        run_id = build_phase(db, name, expected["phase"], tmp_path)
        with db.connect("warehouse_runner") as wh:
            differences = compare.diff(expected, compare.actual(wh, name, expected["phase"], run_id))
        report.append({"phase": expected["phase"], "run_id": run_id, "differences": differences,
                       "rows_compared": {k: len(v) for k, v in expected.items()
                                         if k not in compare.NOT_COMPARED + ("phase",)},
                       "not_compared": list(compare.NOT_COMPARED)})
    if REPORT_DIR:
        Path(REPORT_DIR).mkdir(parents=True, exist_ok=True)
        (Path(REPORT_DIR) / f"{name}.json").write_text(json.dumps(report, indent=2, sort_keys=True) + "\n")
    assert [r["differences"] for r in report] == [{} for _ in report]


def test_fct_booking_equals_current_state_in_fixture_mode(db, tmp_path):
    """KTD9: fct_booking comes from the ledger's highest revision, never from booking_current;
    with a complete fixture manifest the two agree."""
    for phase in (1, 2):
        run_id = build_phase(db, "date-region-move", phase, tmp_path)
    with db.connect() as su:
        query = """SELECT booking_id, booking_version, status, amount_minor, currency, booked_at, customer_id,
                          property_id, event_id FROM {} ORDER BY booking_id"""
        fact = su.execute(query.format("wh.fct_booking WHERE run_id = %s"), (run_id,)).fetchall()
        assert fact == su.execute(query.format("ingest.booking_current")).fetchall() and len(fact) == 2


def test_the_comparison_fails_on_a_changed_expectation(db, tmp_path):
    """Negative control: the oracle comparison reports exactly the row that was changed."""
    expected = scenarios.load_analytics("fee-reversal", "expected")["phases"][0]
    run_id = build_phase(db, "fee-reversal", 1, tmp_path)
    with db.connect("warehouse_runner") as wh:
        rows = compare.actual(wh, "fee-reversal", 1, run_id)
    assert compare.diff(expected, rows) == {}
    changed = json.loads(json.dumps(expected))
    changed["fee_rejections"][0]["reason"] = "reversal_mismatch"
    assert compare.diff(changed, rows) == {"fee_rejections": {
        "missing": [{"entry_index": 3, "fee_entry_id": "fr-F4", "reason": "reversal_mismatch"}],
        "unexpected": [{"entry_index": 3, "fee_entry_id": "fr-F4", "reason": "over_reversal"}]}}


def test_rebuilding_a_run_replaces_its_rows_and_keeps_other_runs(db, tmp_path):
    """KTD9: a second attempt of a run replaces that run's rows; another run's rows stay."""
    first = build_phase(db, "missing-parent", 1, tmp_path)
    second = build_phase(db, "missing-parent", 2, tmp_path)
    with db.connect("warehouse_runner") as wh:
        def snapshot():
            return {run: {key: compare.bag(rows) for key, rows in compare.actual(wh, "missing-parent", 2, run).items()}
                    for run in (first, second)}
        before = snapshot()
        assert compare.dbt("build", db.name, first, tmp_path).success
        assert snapshot() == before
        counts = wh.execute("SELECT run_id, count(*) FROM wh.fct_booking_fee GROUP BY run_id ORDER BY run_id").fetchall()
        assert counts == [(first, 1), (second, 2)]


@pytest.mark.parametrize("test_name, corrupt", [
    ("dim_history_intervals",
     "INSERT INTO wh.dim_property_history (run_id, natural_key, revision, valid_from, valid_to, is_current, "
     "recorded_at, region) VALUES (%(run)s, 'P1', 9, '2025-06-01', '2025-07-01', false, '2025-06-01', 'x')"),
    ("marts_reconcile",
     "UPDATE wh.mart_fee_daily SET net_fee_minor = net_fee_minor + 1 WHERE run_id = %(run)s"),
    ("fee_rules",
     "UPDATE wh.fct_booking_fee SET fee_minor = -900 WHERE run_id = %(run)s AND fee_entry_id = 'fr-F6'"),
    ("unique_grain_per_run",
     "INSERT INTO wh.fct_booking SELECT * FROM wh.fct_booking WHERE run_id = %(run)s"),
])
def test_singular_tests_fail_on_broken_rows(db, tmp_path, test_name, corrupt):
    """Negative controls: each singular test passes on the built run and fails once its rule is
    broken in that run's rows."""
    run_id = build_phase(db, "fee-reversal", 1, tmp_path)
    assert compare.dbt("test", db.name, run_id, tmp_path, "--select", test_name).success
    with db.connect("warehouse_runner") as wh:
        wh.execute(corrupt, {"run": run_id})
    result = compare.dbt("test", db.name, run_id, tmp_path, "--select", test_name)
    assert not result.success and [(r.node.name, r.status) for r in result.result] == [(test_name, "fail")]


def test_an_invalid_run_id_fails_before_any_sql_without_echoing_it(db, tmp_path):
    canary = "x'; select 1; --canary"
    result = compare.dbt("build", db.name, canary, tmp_path)
    messages = " ".join([str(result.exception)] + [str(r.message) for r in result.result or ()])
    assert not result.success and "run_id must match" in messages and "canary" not in messages
    with db.connect() as su:
        assert su.execute("SELECT count(*) FROM pg_tables WHERE schemaname = 'wh'").fetchone() == (0,)
