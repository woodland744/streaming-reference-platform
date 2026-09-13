"""dbt models against the hand-written oracle (U9, U10): every analytics scenario, phase by phase,
in full mode. Each phase loads its inputs, seals a run and builds it; rows, schema tests and
singular tests must all hold. The rest are negative controls: each check below is shown to fail
when the rule it guards is broken."""

import json
import os
from pathlib import Path

import pytest

from loader import load
from producer import scenarios
from tests.analytics import compare

ANALYTICS = [n for n in scenarios.names() if scenarios.load(n)["analytics"]]
REPORT_DIR = os.environ.get("SRP_M4_COMPARE_DIR")  # set by `make analytics-oracle` to keep the evidence
BOOKING_COLUMNS = ("booking_id, booking_version, status, amount_minor, currency, booked_at, customer_id, "
                   "property_id, event_id")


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


def failed_nodes(result):
    return sorted(r.node.name for r in result.result or () if r.status not in ("success", "pass", "skipped"))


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
                       "not_compared": list(compare.NOT_COMPARED),
                       "columns_not_compared": compare.COLUMNS_NOT_COMPARED})
    # KTD9: fct_booking comes from the ledger's highest revision in the manifest, never from
    # booking_current; after the last phase the manifest holds every event, so the two agree,
    # event_id included.
    with db.connect() as su:
        fact = su.execute(f"SELECT {BOOKING_COLUMNS} FROM wh.fct_booking WHERE run_id = %s ORDER BY booking_id",
                          (run_id,)).fetchall()
        current = su.execute(f"SELECT {BOOKING_COLUMNS} FROM ingest.booking_current ORDER BY booking_id").fetchall()
    report[-1]["fct_booking_equals_booking_current"] = fact == current
    if REPORT_DIR:
        Path(REPORT_DIR).mkdir(parents=True, exist_ok=True)
        (Path(REPORT_DIR) / f"{name}.json").write_text(json.dumps(report, indent=2, sort_keys=True) + "\n")
    assert [r["differences"] for r in report] == [{} for _ in report]
    assert fact == current and fact


def test_the_comparison_fails_on_a_changed_expectation(db, tmp_path):
    """Negative control: the oracle comparison reports exactly the row that was changed."""
    expected = scenarios.load_analytics("fee-reversal", "expected")["phases"][0]
    run_id = build_phase(db, "fee-reversal", 1, tmp_path)
    with db.connect("warehouse_runner") as wh:
        rows = compare.actual(wh, "fee-reversal", 1, run_id)
    assert compare.diff(expected, rows) == {}
    changed = json.loads(json.dumps(expected))
    changed["fee_rejections"][0]["reason"] = "reversal_mismatch"
    changed["fct_booking_fee"][1]["reversed_entry_id"] = "fr-F9"
    assert compare.diff(changed, rows) == {
        "fee_rejections": {
            "missing": [{"entry_index": 3, "fee_entry_id": "fr-F4", "reason": "reversal_mismatch"}],
            "unexpected": [{"entry_index": 3, "fee_entry_id": "fr-F4", "reason": "over_reversal"}]},
        "fct_booking_fee": {
            "missing": [{**expected["fct_booking_fee"][1], "reversed_entry_id": "fr-F9"}],
            "unexpected": [expected["fct_booking_fee"][1]]}}


def test_rebuilding_a_run_replaces_its_rows_and_keeps_other_runs(db, tmp_path):
    """KTD9, KTD52: a second attempt of a run deletes that run's rows, stale ones included, and
    inserts them again; another run's rows stay."""
    first = build_phase(db, "missing-parent", 1, tmp_path)
    second = build_phase(db, "missing-parent", 2, tmp_path)
    with db.connect("warehouse_runner") as wh:
        def snapshot():
            return {run: {key: compare.bag(rows) for key, rows in compare.actual(wh, "missing-parent", 2, run).items()}
                    for run in (first, second)}
        before = snapshot()
        # a lost row and a stale row of the first run, and a stale row of the second
        wh.execute("DELETE FROM wh.fct_booking_fee WHERE run_id = %s", (first,))
        wh.execute("INSERT INTO wh.mart_fee_daily VALUES (%s, '2000-01-01', 'stale', 'EUR', 1)", (first,))
        wh.execute("INSERT INTO wh.mart_fee_daily VALUES (%s, '2000-01-01', 'stale', 'EUR', 1)", (second,))
        assert snapshot() != before
        assert compare.dbt("build", db.name, first, tmp_path).success
        after = snapshot()
        assert after[first] == before[first]
        assert wh.execute("SELECT count(*) FROM wh.mart_fee_daily WHERE run_id = %s AND region = 'stale'",
                          (second,)).fetchone() == (1,)


@pytest.mark.parametrize("table, change", [
    # a table no published view reads: PostgreSQL itself refuses to retype a column a view uses
    ("fee_rejection", "ALTER COLUMN reason TYPE varchar(64)"),
    ("fct_booking_event", "ADD COLUMN extra integer"),
])
def test_a_changed_column_fails_the_rebuild_and_keeps_the_rows(db, tmp_path, table, change):
    """KTD52: run_scoped compares names and types; an INSERT would otherwise cast silently."""
    run_id = build_phase(db, "fee-reversal", 1, tmp_path)
    with db.connect("warehouse_runner") as wh:
        wh.execute(f"ALTER TABLE wh.{table} {change}")
        before = wh.execute(f"SELECT * FROM wh.{table} ORDER BY 2, 3, 4").fetchall()
        result = compare.dbt("build", db.name, run_id, tmp_path)
        assert not result.success and failed_nodes(result) == [table]
        message = next(str(r.message) for r in result.result if r.node.name == table)
        assert "changed (names or types)" in message
        assert wh.execute(f"SELECT * FROM wh.{table} ORDER BY 2, 3, 4").fetchall() == before and before
        assert wh.execute("SELECT count(*) FROM pg_views WHERE schemaname = 'wh'").fetchone() == (0,)


def test_an_unsealed_run_fails_before_writing(db, tmp_path):
    """KTD51: a run_id with no ops.run row (a typo, a seal that rolled back) builds nothing."""
    build_phase(db, "fee-reversal", 1, tmp_path)
    result = compare.dbt("build", db.name, "never-sealed", tmp_path)
    messages = " ".join(str(r.message) for r in result.result or ())
    assert not result.success and "this run is not sealed" in messages
    with db.connect("warehouse_runner") as wh:
        tables = [t for (t,) in wh.execute("SELECT tablename FROM pg_tables WHERE schemaname = 'wh'")]
        assert len(tables) >= 14
        for table in tables:
            assert wh.execute(f"SELECT count(*) FROM wh.{table} WHERE run_id = 'never-sealed'").fetchone() == (0,)


# (singular test, corruption of the built run's rows, the problems the test must then report)
BROKEN_RULES = [
    ("dim_history_intervals", "INSERT INTO wh.dim_property_history (run_id, natural_key, revision, valid_from, "
     "valid_to, is_current, recorded_at, region) VALUES (%(run)s, 'P1', 9, '2025-06-01', '2025-07-01', false, "
     "'2025-06-01', 'x')", {"overlap or empty", "as-of match count is not one"}),
    ("dim_history_intervals", "INSERT INTO wh.dim_property_history (run_id, natural_key, revision, valid_from, "
     "valid_to, is_current, recorded_at, region) VALUES (%(run)s, 'P2', 9, '2024-01-01', '2024-01-01', false, "
     "'2024-01-01', 'x')", {"overlap or empty"}),
    ("dim_history_intervals", "UPDATE wh.dim_property_history SET is_current = false "
     "WHERE run_id = %(run)s AND natural_key = 'P2'", {"not exactly one current row ending at the sentinel"}),
    ("dim_history_intervals", "UPDATE wh.dim_property_history SET valid_to = '2030-01-01' "
     "WHERE run_id = %(run)s AND natural_key = 'P2'", {"not exactly one current row ending at the sentinel"}),
    ("marts_reconcile", "UPDATE wh.mart_booking_daily SET bookings = bookings + 1 WHERE run_id = %(run)s",
     {"booking mart differs from fct_booking"}),
    ("marts_reconcile", "UPDATE wh.mart_booking_daily SET active_booking_value_minor = active_booking_value_minor + 1 "
     "WHERE run_id = %(run)s", {"booking mart differs from fct_booking"}),
    ("marts_reconcile", "UPDATE wh.mart_fee_daily SET net_fee_minor = net_fee_minor + 1 WHERE run_id = %(run)s",
     {"fee mart differs from fct_booking_fee"}),
    ("fee_rules", "UPDATE wh.fct_booking_fee SET fee_minor = -900 WHERE run_id = %(run)s AND fee_entry_id = 'fr-F6'",
     {"reversals exceed parent"}),
    ("fee_rules", "DELETE FROM wh.fee_decision WHERE run_id = %(run)s AND fee_entry_id = 'fr-F4'",
     {"decision count differs from staged entries"}),
    ("fee_rules", "DELETE FROM wh.fct_booking_fee WHERE run_id = %(run)s AND fee_entry_id = 'fr-F6'",
     {"fee fact differs from accepted decisions"}),
    ("manifest_counts", "UPDATE ops.run SET fee_rows = fee_rows + 1 WHERE run_id = %(run)s",
     {"staging differs from the sealed counts"}),
    *[("unique_grain_per_run", f"INSERT INTO wh.{model} SELECT * FROM wh.{model} WHERE run_id = %(run)s LIMIT 1",
       {model}) for model in ("fct_booking_event", "fct_booking", "dim_customer_history", "dim_property_history",
                              "fee_decision", "fct_booking_fee", "mart_booking_daily", "mart_fee_daily")],
    ("unique_grain_per_run", "INSERT INTO wh.dimension_conflict SELECT %(run)s, 999, 'property', 'P1', 2, "
     "repeat('0', 64), 'dimension_conflict' FROM generate_series(1, 2)", {"dimension_conflict"}),
]


@pytest.mark.parametrize("test_name, corrupt, problems", BROKEN_RULES,
                         ids=[f"{t}-{i}" for i, (t, _, _) in enumerate(BROKEN_RULES)])
def test_singular_tests_fail_on_each_broken_rule(db, tmp_path, test_name, corrupt, problems):
    """Negative controls, one per branch: the singular test passes on the built run, then fails
    once that branch's rule is broken, and the rows it returns name exactly that branch."""
    run_id = build_phase(db, "fee-reversal", 1, tmp_path)
    assert compare.dbt("test", db.name, run_id, tmp_path, "--select", test_name).success
    with db.connect() as su:
        su.execute(corrupt, {"run": run_id})
    result = compare.dbt("test", db.name, run_id, tmp_path, "--select", test_name)
    assert not result.success and [(r.node.name, r.status) for r in result.result] == [(test_name, "fail")]
    with db.connect("warehouse_runner") as wh:
        cur = wh.execute(result.result[0].node.compiled_code)
        column = "problem" if "problem" in [c.name for c in cur.description] else "model"
        index = [c.name for c in cur.description].index(column)
        assert {row[index] for row in cur.fetchall()} == problems


def test_an_invalid_run_id_fails_before_any_sql_without_echoing_it(db, tmp_path):
    canary = "x'; select 1; --canary"
    result = compare.dbt("build", db.name, canary, tmp_path)
    messages = " ".join([str(result.exception)] + [str(r.message) for r in result.result or ()])
    assert not result.success and "run_id must match" in messages and "canary" not in messages
    with db.connect() as su:
        assert su.execute("SELECT count(*) FROM pg_tables WHERE schemaname = 'wh'").fetchone() == (0,)
